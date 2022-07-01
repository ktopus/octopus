/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <net_io.h>
#import <iproto.h>
#import <say.h>

#import <log_io_puller.h>

/**
 * @brief Проверить, что заданный буфер содержит полную строку версии 12
 */
static bool
contains_full_row_v12 (const struct tbuf* _b)
{
	return (tbuf_len (_b) >= sizeof (struct row_v12)) && (tbuf_len (_b) >= (sizeof (struct row_v12) + row_v12 (_b)->len));
}

/**
 * @brief Проверить, что заданный буфер содержит полную строку версии 11
 */
static bool
contains_full_row_v11 (const struct tbuf* _b)
{
	return (tbuf_len (_b) >= sizeof (struct _row_v11)) && (tbuf_len (_b) >= (sizeof (struct _row_v11) + row_v11 (_b)->len));
}

/**
 * @brief Дополнительный набор методов для XLogPuller
 */
@interface XLogPuller (Helpers)
	/**
	 * @brief Ожидание ответа от мастера с заданным таймаутом
	 */
	-(ssize_t) recv_with_timeout:(ev_tstamp)_timeout;

	/**
	 * @brief Синхронное установление соединения с мастером
	 */
	-(int) establish_connection;

	/**
	 * @brief Отправка мастеру @a _scn и получение версии протокола
	 *        репликации
	 */
	-(int) replication_compat:(i64)_scn;

	-(int) replication_handshake:(void*)_hshake len:(size_t)_len;
@end

@implementation XLogPuller
-(u32)
version
{
	return version;
}

-(bool)
eof
{
	return false;
}

-(struct palloc_pool*)
pool
{
	return NULL;
}

-(id)
init
{
	[super init];

	fd = -1;
	rbuf = TBUF(NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);

	return self;
}

-(id)
init:(struct feeder_param*)_feeder
{
	[self init];
	[self feeder_param: _feeder];

	return self;
}

- (void)
feeder_param:(struct feeder_param*)_feeder
{
	feeder = _feeder;
}

-(int)
establish_connection
{
	assert (feeder != NULL);

	//
	// Необходимо установить перед попыткой соединения
	//
	abort = 0;

	say_debug2 ("%s: connect", __func__);

	struct tac_state s ={.daddr = feeder->addr, .ev = {.fd = -1}};
	ev_watcher* w = NULL;

	//
	// Устанавливаем соединение с мастером
	//
	do
	{
		fd = tcp_async_connect (&s, w, NULL, 5);
		switch (fd)
		{
			case tac_wait:
				//
				// Настраиваемся на ожидание соединения с мастером
				//
				in_recv = fiber;
				w = yield ();
				in_recv = NULL;

				//
				// Если запрошена остановка соединения
				//
				if (abort)
				{
					fiber_cancel_wake (fiber);
					snprintf (errbuf, sizeof (errbuf), "connect aborted");

					return -1;
				}
				break;

			//
			// Ошибка соединения с мастером
			//
			case tac_error:
				snprintf (errbuf, sizeof (errbuf), "can't connect, %s", strerror_o (errno));
				return -1;

			//
			// Непонятный сбой соединения
			//
			case tac_alien_event:
				assert (false);

			default:
				break;
		}
	}
	while (fd < 0);

	//
	// Настраиваем сохранение соединения после обмена данными
	//
	int one = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof (one)) < 0)
		say_syserror ("setsockopt");

	//
	// Настраиваем размер буфера для приёма данных
	//
	int bufsize = 256*1024;
	if (setsockopt (fd, SOL_SOCKET, SO_RCVBUF, (char*)&bufsize, sizeof (bufsize)) < 0)
		say_syserror ("setsockopt");

#ifdef HAVE_TCP_KEEPIDLE
	int keepidle = 20;
	if (setsockopt (fd, IPPROTO_TCP, TCP_KEEPIDLE, &keepidle, sizeof (keepidle)) < 0)
		say_syserror("setsockopt");

	int keepcnt = 3;
	if (setsockopt (fd, IPPROTO_TCP, TCP_KEEPCNT, &keepcnt, sizeof (keepcnt)) < 0)
		say_syserror ("setsockopt");
#endif

	return 0;
}

-(int)
replication_compat:(i64)_scn
{
	say_debug ("%s: compat send scn", __func__);
	if (fiber_write (fd, &_scn, sizeof (_scn)) != sizeof (_scn))
	{
		snprintf (errbuf, sizeof (errbuf), "can't write initial lsn, %s", strerror_o (errno));
		return -1;
	}

	say_debug ("%s: compat recv scn", __func__);
	if (fiber_read (fd, &version, sizeof (version)) != sizeof (version))
	{
		snprintf (errbuf, sizeof (errbuf), "can't read initial lsn, %s", strerror_o (errno));
		return -1;
	}

	return 0;
}

-(int)
replication_handshake:(void*)_hshake len:(size_t)_hsize
{
	//
	// Буфер для формирования запроса
	//
	struct tbuf* req = tbuf_alloc (fiber->pool);

	//
	// Формируем запрос к мастеру
	//
	struct iproto ireq = { .msg_code = MSG_REPLICA, .sync = 0, .data_len = _hsize };
	tbuf_add_dup (req, &ireq);
	tbuf_append (req, _hshake, _hsize);

	say_debug ("%s: send handshake, %u bytes", __func__, tbuf_len (req));

	//
	// Отправляем запрос мастеру
	//
	if (fiber_write (fd, req->ptr, tbuf_len (req)) != tbuf_len (req))
	{
		snprintf (errbuf, sizeof (errbuf), "can't write initial handshake, %s", strerror_o (errno));
		return -1;
	}

	//
	// Обработка ответа от мастера пока не будет получены как
	// минимум ответ о результате обработки запроса и версия
	// протокола репликации
	//
	do
	{
		//
		// Ожидаем ответ от мастера в течении 5 секунд
		//
		tbuf_ensure (&rbuf, 16*1024);
		ssize_t r = [self recv_with_timeout:5];

		//
		// При ошибке
		//
		if (r < 0)
		{
			//
			// Необходимо ещё подождать
			//
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				continue;

			//
			// Остальные ошибки считаем фатальными
			//
			switch (r)
			{
				case -2:
					snprintf (errbuf, sizeof (errbuf), "handshake timeout");
					break;

				case -3:
					snprintf (errbuf, sizeof (errbuf), "handshake aborted");
					break;

				default:
					snprintf (errbuf, sizeof (errbuf), "can't read initial handshake, %s", strerror_o (errno));
					break;
			}

			return -1;
		}

		//
		// Если данных нет
		//
		if (r == 0)
		{
			snprintf (errbuf, sizeof (errbuf), "can't read initial handshake, eof");

			return -1;
		}

		say_debug ("%s: recv handshake part, %u bytes", __func__, tbuf_len (&rbuf));
	}
	while (tbuf_len (&rbuf) < (sizeof (struct iproto_retcode) + sizeof (version)));

	//
	// Разбираем и проверяем ответ мастера
	//
	struct iproto_retcode* reply = (void*)iproto_parse (&rbuf);
	if ((reply == NULL) ||
		(reply->ret_code != 0) ||
		(reply->sync != iproto (req)->sync) ||
		(reply->msg_code != iproto (req)->msg_code) ||
		(reply->data_len != (sizeof (reply->ret_code) + sizeof (version))))
	{
		snprintf (errbuf, sizeof (errbuf), "can't parse reply: bad iproto packet");

		return -1;
	}

	say_debug ("%s: iproto_reply data_len:%i, rest rbuf len:%i, version = %i",
			   __func__, reply->data_len, tbuf_len (&rbuf), *(u32*)reply->data);

	//
	// Запоминаем поддерживаемую мастером версию протокола репликации
	//
	memcpy (&version, reply->data, sizeof (version));
	return 0;
}

-(int)
handshake:(i64)_scn
{
	assert (_scn >= 0);

	//
	// Выполняем соединение с мастером
	//
	if ([self establish_connection] < 0)
		goto err;

	//
	// Если требуется определить версию протокола репликации, поддерживаемую
	// мастером
	//
	if (feeder->ver == 0)
	{
		//
		// Запрашиваем версию протокола репликации
		//
		if ([self replication_compat:_scn] < 0)
			goto err;
	}
	//
	// Если задана первая версия протокола
	//
	else if (feeder->ver == 1)
	{
		struct replication_handshake_v1 hshake = {1, _scn, {0}};
		if (feeder->filter.name)
			strncpy (hshake.filter, feeder->filter.name, sizeof (hshake.filter));

		if ([self replication_handshake:&hshake len:sizeof (hshake)] < 0)
			goto err;
	}
	//
	// Если задана вторая версия протокола
	//
	else if (feeder->ver == 2)
	{
		struct tbuf* hbuf = tbuf_alloc (fiber->pool);
		struct replication_handshake_v2 hshake = {
					.ver = 2,
					.scn = _scn,
					.filter = {0},
					.filter_type = feeder->filter.type,
					.filter_arglen = feeder->filter.arglen
		};
		if (feeder->filter.name)
			strncpy (hshake.filter, feeder->filter.name, sizeof (hshake.filter));
		tbuf_add_dup (hbuf, &hshake);
		tbuf_append (hbuf, feeder->filter.arg, feeder->filter.arglen);

		if ([self replication_handshake:hbuf->ptr len:tbuf_len (hbuf)] < 0)
			goto err;
	}

	if ((version != g_default_version) && (version != g_version_11))
	{
		snprintf (errbuf, sizeof (errbuf), "unknown remote version");
		goto err;
	}

	say_info ("succefully connected to feeder/%s, version:%i", sintoa (&feeder->addr), version);
	say_info ("starting remote recovery from scn:%" PRIi64, _scn);

	return 1;

err:
	tbuf_reset (&rbuf);
	if (fd >= 0)
	{
		close (fd);
		fd = -1;
	}

	return -1;
}

-(ssize_t)
recv_with_timeout:(ev_tstamp)_timeout
{
	ssize_t r = tbuf_recv (&rbuf, fd);
	if ((r > 0) || (_timeout == 0))
		return r;

	ev_io io = {.coro = 1};
	ev_io_init  (&io, (void*)fiber, fd, EV_READ);
	ev_io_start (&io);

	ev_now_update ();
	ev_timer timer = {.coro = 1};
	ev_timer_init  (&timer, (void*)fiber, _timeout, 0);
	ev_timer_start (&timer);

	in_recv = fiber;
	void* w = yield ();
	in_recv = NULL;

	ev_timer_stop (&timer);
	ev_io_stop    (&io);

	if (unlikely (abort))
	{
		//
		// Cause we could awake by io or timer
		//
		fiber_cancel_wake (fiber);
		errno = 0;
		return -3;
	}

	if (unlikely (w == &timer))
		return -2;

	assert (w == &io);
	return tbuf_recv (&rbuf, fd);
}

-(ssize_t)
recv
{
	if (abort)
		raise_fmt ("recv aborted");

	tbuf_ensure (&rbuf, 256*1024);
	ssize_t r = [self recv_with_timeout:cfg.wal_feeder_keepalive_timeout];
	if (r <= 0)
	{
		switch (r)
		{
			case 0:
				raise_fmt ("unexpected EOF");

			case -2:
				raise_fmt ("timeout");

			case -3:
				raise_fmt ("recv aborted");

			default:
				raise_fmt ("unknown error: %s", strerror_o (errno));
		}
	}

	return r;
}

-(void)
abort_recv
{
	abort = 1;
	if (in_recv)
		fiber_wake (in_recv, NULL);
}

-(struct row_v12*)
fetch_row
{
	struct tbuf* buf = NULL;
	switch (version)
	{
		case 12:
		{
			//
			// Если полная запись ещё не загружена в буфер
			//
			if (!contains_full_row_v12 (&rbuf))
				return NULL;

			//
			// Отрезаем полную запись из буфера в отдельный буфер
			//
			buf = tbuf_split (&rbuf, sizeof (struct row_v12) + row_v12 (&rbuf)->len);

			//
			// Подсчитываем и проверяем контрольную сумму записи
			//
			u32 data_crc = crc32c (0, row_v12 (buf)->data, row_v12 (buf)->len);
			if (row_v12 (buf)->data_crc32c != data_crc)
				raise_fmt ("data crc32c mismatch");

			fixup_row_v12 (row_v12 (buf));
			break;
		}

		case 11:
		{
			//
			// Если полная запись ещё не загружена в буфер
			//
			if (!contains_full_row_v11 (&rbuf))
					return NULL;

			//
			// Отрезаем полную запись из буфера в отдельный буфер
			//
			buf = tbuf_split (&rbuf, sizeof (struct _row_v11) + row_v11 (&rbuf)->len);

			//
			// Подсчитываем и проверяем контрольную сумму записи
			//
			u32 data_crc = crc32c (0, row_v11 (buf)->data, row_v11 (buf)->len);
			if (row_v11 (buf)->data_crc32c != data_crc)
				raise_fmt ("data crc32c mismatch");

			buf = convert_row_v11_to_v12 (buf);
			break;
		}

		default:
			assert (false);
	}

	struct row_v12* row = buf->ptr;
	say_debug ("%s: LSN:%"PRIi64" SCN:%"PRIi64" tag:%s", __func__, row->lsn, row->scn, xlog_tag_to_a (row->tag));

	//
	// Feeder на мастере, если сконфигурирован, сам может отсылать команды
	// NOP для поддержки соединения в активном режиме. Эти команды отличаются
	// от команд NOP, отправляемых в nop_hb_writer, которые пишутся в журнал,
	// тем, что у них всегда LSN и SCN равны нулю. Команды от Feeder'а мы
	// просто игнорируем
	//
	// FIXME: я вообще не понял, зачем понадобилось два параллельных механизма
	//        поддержки активности соединения - через Feeder и через журнал
	//
	if ((row->lsn == 0) && (row->scn == 0) && (row->tag == (nop|TAG_SYS)))
		return NULL;

	return row;
}

-(ssize_t)
recv_row
{
	switch (version)
	{
		case 12:
			while (!contains_full_row_v12(&rbuf))
				[self recv];
			break;

		case 11:
			while (!contains_full_row_v11(&rbuf))
				[self recv];
			break;

		default:
			assert (false);
	}

	return tbuf_len (&rbuf);
}

-(int)
close
{
	return (fd < 0) ? 0 : close (fd);
}

-(id)
free
{
	assert (!in_recv);

	[self close];
	palloc_unregister_gc_root (fiber->pool, &rbuf);

	return [super free];
}

-(const char *)
error
{
	return errbuf;
}
@end

bool
feeder_param_eq (struct feeder_param* _this, struct feeder_param* _that)
{
	bool equal =
		(_this->ver == _that->ver) &&
		(_this->addr.sin_family == _that->addr.sin_family) &&
		(_this->addr.sin_addr.s_addr == _that->addr.sin_addr.s_addr) &&
		(_this->addr.sin_port == _that->addr.sin_port) &&
		(_this->filter.type == _that->filter.type) &&
		(_this->filter.arglen == _that->filter.arglen);
	if (!equal)
		return false;

	bool this_name_empty = (_this->filter.name == NULL) || (strlen(_this->filter.name) == 0);
	bool that_name_empty = (_that->filter.name == NULL) || (strlen(_that->filter.name) == 0);

	equal = (this_name_empty && that_name_empty) ||
			(!this_name_empty && !that_name_empty && (strcmp(_this->filter.name, _that->filter.name) == 0));
	if (!equal)
		return false;

	equal = (_this->filter.arglen == 0) || (memcmp(_this->filter.arg, _that->filter.arg, _this->filter.arglen) == 0);

	return equal;
}

bool
feeder_param_set_addr (struct feeder_param* _feeder, const char* _addr)
{
	_feeder->addr.sin_family      = AF_UNSPEC;
	_feeder->addr.sin_addr.s_addr = INADDR_ANY;

	//
	// Пустой адрес мастера допустим
	//
	if ((_addr == NULL) || (*_addr == '\0'))
		return true;

	//
	// Преобразуем строковое представление адреса во внутренний
	// формат
	//
	if (strnlen (_addr, 23) <= 22)
	{
		if (atosin (_addr, &_feeder->addr) == 0)
			return true;
	}

	say_error ("invalid feeder address '%.*s'", 23, _addr);
	return false;
}

enum feeder_cfg_e
feeder_param_fill_from_cfg (struct feeder_param* _param, struct octopus_cfg* _cfg)
{
	if (_cfg == NULL)
		_cfg = &cfg;

	memset (_param, 0, sizeof (*_param));

	enum feeder_cfg_e e = 0;
	if (!feeder_param_set_addr (_param, _cfg->wal_feeder_addr))
	{
		say_error ("replication feeder address wrong");
		e |= FEEDER_CFG_BAD_ADDR;
	}

	if ((_cfg->wal_feeder_filter == NULL) || (*(_cfg->wal_feeder_filter) == 0))
	{
		_param->filter.name = NULL;
	}
	else if (strnlen (_cfg->wal_feeder_filter, REPLICATION_FILTER_NAME_LEN + 2) >= REPLICATION_FILTER_NAME_LEN)
	{
		say_error ("replication filter name too long");
		e |= FEEDER_CFG_BAD_FILTER;
	}
	else
	{
		_param->filter.name = _cfg->wal_feeder_filter;
	}

	if (_cfg->replication_compat)
	{
		if (_param->filter.name != NULL)
		{
			say_error ("replication_compat is incompatible with wal_feeder_filter");
			e |= FEEDER_CFG_BAD_VERSION;
		}

		_param->ver = 0;
	}
	else
	{
		if (_cfg->wal_feeder_filter_type != NULL)
		{
			if (strncasecmp (_cfg->wal_feeder_filter_type, "id", 4) == 0)
				_param->filter.type = FILTER_TYPE_ID;
			else if (strncasecmp (_cfg->wal_feeder_filter_type, "lua", 4) == 0)
				_param->filter.type = FILTER_TYPE_LUA;
			else if (strncasecmp (_cfg->wal_feeder_filter_type, "c", 4) == 0)
				_param->filter.type = FILTER_TYPE_C;
		}
		else if (_param->filter.name == NULL)
		{
			_param->filter.type = FILTER_TYPE_ID;
		}
		else
		{
			_param->filter.type = FILTER_TYPE_LUA;
		}

		_param->filter.arg    = NULL;
		_param->filter.arglen = 0;
		if (_param->filter.type != FILTER_TYPE_ID)
		{
			if (_cfg->wal_feeder_filter_arg != NULL)
			{
				_param->filter.arg    = _cfg->wal_feeder_filter_arg;
				_param->filter.arglen = strlen(_cfg->wal_feeder_filter_arg);
			}
		}

		if ((_param->filter.type == FILTER_TYPE_ID) || (_param->filter.type == FILTER_TYPE_LUA && _param->filter.arg == NULL))
			_param->ver = 1;
		else
			_param->ver = 2;
	}

	return e;
}

register_source ();
