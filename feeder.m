/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017  Yuriy Vostrikov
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
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/ioctl.h>
#include <sys/types.h>

//#if CFG_lua_path
//#import <src-lua/octopus_lua.h>
//#endif

#include <third_party/crc32.h>

#import <objc.h>
#import <iproto.h>
#import <tbuf.h>
#import <pickle.h>
#import <say.h>
#import <util.h>
#import <fiber.h>

#import <log_io.h>
#import <log_io_reader.h>

#import "feeder_version.h"

static void
eof_monitor (void)
{
	say_info ("client gone, exiting");
	_exit (0);
}

/**
 * @brief Передать данные клиенту
 *
 * Посмотреть, нельзя ли заменить на fiber_write.
 */
static void
writef (int _fd, const void* _b, size_t _len)
{
	do
	{
		ssize_t r = write (_fd, _b, _len);

		if ((r < 0) && (errno == EINTR))
		{
			yield ();
			continue;
		}

		if (r <= 0)
		{
			say_syserror ("write");
			_exit (EXIT_SUCCESS);
		}

		_b += r;
		_len -= r;
	}
	while (_len > 0);
}

/**
 * @brief Отправить клиенту ответ
 */
static void
send_reply (int _fd, u16 _mcode, u32 _sync, u32 _code, u16 _shard_id, u32 _len, const void* _data)
{
	char buf[sizeof (iproto_retcode) + _len];
	void* p = buf;

	struct iproto_retcode* msg_head = p;
	msg_head->msg_code = _mcode;
	msg_head->shard_id = _shard_id;
	msg_head->data_len = field_sizeof (struct iproto_retcode, ret_code) + _len;
	msg_head->sync     = _sync;
	msg_head->ret_code = _code;
	p += sizeof (*msg_head);

	memcpy (p, _data, _len);
	p += _len;

	assert ((p - (void*)buf) == sizeof (buf));
	writef (_fd, buf, sizeof (buf));
}

/**
 * @brief Отправить заданную строку клиенту
 */
static inline void
send_row (int _fd, const struct row_v14* _row)
{
	send_reply (_fd, MSG_REPLICA, 0, 0, _row->shard_id, sizeof (*_row) + _row->len, _row);
}

/**
 * @brief Обработка начального запроса
 */
static id<XLogReader>
handshake (int _fd, const struct iproto* _req)
{
	id<XLogReader> reader = nil;

	//
	// Буфер для разбора данных запроса
	//
	struct tbuf req_data = TBUF (_req->data, _req->data_len, NULL);

	@try
	{
		//
		// Проверяем код запроса
		//
		if (_req->msg_code != MSG_REPLICA)
			@throw [Error with_format:"wrong request code:%"PRIu16, _req->msg_code];

		//
		// Версия запроса
		//
		u32 req_ver = read_u32 (&req_data);
		switch (req_ver)
		{
			case 3:
			{
				u8          feeder_name_len = read_u8 (&req_data);
				const char* feeder_name     = read_bytes (&req_data, feeder_name_len);
				if (feeder_name[feeder_name_len - 1] != '\0')
					@throw [Error with_format:"wrong feeder name:%*s", (int)feeder_name_len, feeder_name];

				if (strcmp (feeder_name, "snap_lsn") == 0)
				{
					u64 lsn = read_u64 (&req_data);
					u64 ssn = read_u64 (&req_data);

					reader = [[XLogReaderLocal alloc] init_snap_with_lsn:lsn shard:_req->shard_id ssn:ssn];
					break;
				}

				else if (strcmp (feeder_name, "wlog_lsn") == 0)
				{
					u64 lsn = read_u64 (&req_data);
					if (lsn == 0)
						@throw [Error with_reason:"lsn is undefined"];

					reader = [[XLogReaderLocal alloc] init_wlog_with_lsn:lsn shard:_req->shard_id];
					break;
				}

				else if (strcmp (feeder_name, "wlog_scn") == 0)
				{
					u64 scn = read_u64 (&req_data);
					if (_req->shard_id >= MAX_SHARDS)
						@throw [Error with_format:"shard id:%"PRIu16" out of range [0, %"PRIu16"[", _req->shard_id, MAX_SHARDS];

					reader = [[XLogReaderLocal alloc] init_wlog_with_scn:scn shard:_req->shard_id];
					break;
				}

				@throw [Error with_format:"unknown feeder name:%s", feeder_name];
				break;
			}

			default:
				@throw [Error with_format:"%s: bad replication version:%"PRIu32, __func__, req_ver];
				break;
		}
	}
	@catch (Error* e)
	{
		//
		// Отправляем ошибку
		//
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		send_reply (_fd, _req->msg_code, _req->sync, 0, _req->shard_id, reason_len, reason);

		[e release];
		return nil;
	}

	//
	// Формируем ответ на запрос. В качестве версии пока вне зависимости от
	// формата запроса возвращаем всегда 14-ю
	//
	send_reply (_fd, _req->msg_code, _req->sync, 0, _req->shard_id, sizeof (g_version_14), &g_version_14);

	//
	// Возвращаем настроенный загрузчик
	//
	assert (reader);
	return reader;
}

/**
 * @brief Основной цикл отправки записей
 */
static void
feeder_hot_standby (va_list _ap)
{
	//
	// Интерфейс загрузчика
	//
	id<XLogReader> reader = va_arg (_ap, id<XLogReader>);
	assert (reader);

	//
	// Интерфейс обработчика локальных данных
	//
	id<RecoverRow> recovr = va_arg (_ap, id<RecoverRow>);
	assert (recovr);

	//
	// Вычисляем таймаут
	//
	ev_tstamp timeout = (cfg.wal_feeder_write_timeout > 0.0) ? cfg.wal_feeder_write_timeout/3.0 : 0;

	//
	// Уходим в бесконечный цикл, пока не будет закрыто соединение с клиентом
	//
	for (;;)
	{
		//
		// Если в процессе загрузки записей нас прервали или возник таймаут
		// или ошибка обработки записей, то отправляем keepalive сообщение и
		// опять идём на ожидание появления записей
		//
		if ([reader load:recovr timeout:timeout] == 0)
			[recovr recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]];
		//
		// Иначе мы получили wlog_cut|TAG_SYS
		//
		// Это не прерывает нашу работу, но просто сообщаем клиенту, что очередной
		// пакет записей закончился и снова переходим к ожиданию и загрузке новых
		// данных
		//
		else
			[recovr recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]];

		//
		// Каждый цикл загрузки данных полностью подчищаем память нити
		// от мусора
		//
		fiber_gc ();
	}
}


/**
 * @brief Обработчик для загрузки локальных данных
 */
@interface Sender : Unknown<RecoverRow>
	{
		/**
		 * @brief Дескриптор соединения с клиентом
		 *
		 * Данный объект им не владеет и не управляет.
		 */
		int m_fd;
	}

	/**
	 * @brief Инициализация
	 */
	-(Sender*) init_with_fd:(int)_fd;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(int)_state;
	/** @}*/
@end

@implementation Sender
-(Sender*)
init_with_fd:(int)_fd
{
	[super init];

	assert (_fd > 0);
	m_fd = _fd;

	return self;
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(int)_state
{
	assert (_row);
	assert (_state == SHARD_ROW_LOCAL);

	send_row (m_fd, _row);
	return _row;
}
@end

/**
 * @brief Обработка запроса
 */
static void
recover_feed_slave (int _fd, const struct iproto* _req)
{
	//
	// Сообщаем о параметрах клиента
	//
	{
		struct sockaddr_in addr;
		socklen_t addrlen = sizeof (addr);
		const char* peer_name = "<unknown>";
		if (getpeername (_fd, (struct sockaddr *)&addr, &addrlen) != -1)
			peer_name = sintoa (&addr);
		say_info ("connect peer:%s", peer_name);
		title ("feeder_handler/%s", peer_name);
	}

//#if CFG_lua_path
//	luaO_require_or_panic ("feeder", false, NULL);
//	luaO_require_or_panic ("feeder_init", false, NULL);
//	luaO_require_or_panic ("init", false, NULL);
//#endif

	//
	// Настраиваем мониторинг соединения с клиентом
	//
	ev_io io = { .coro = 0 };
	ev_io_init (&io, (void*)eof_monitor, _fd, EV_READ);
	ev_io_start (&io);

	//
	// Создаём загрузчик данных
	//
	id<XLogReader> reader = handshake (_fd, _req);

	//
	// Создаём отправителя локальных данных клиенту
	//
	id<RecoverRow> sender = [[Sender alloc] init_with_fd:_fd];

	//
	// Запускаем нить отправки данных клиенту
	//
	fiber_create ("feeder/hot_standby", feeder_hot_standby, reader, sender);

	//
	// Запускаем отдельный цикл обработки событий
	//
	ev_run (0);
}

/**
 * @brief Получить полный запрос от клиента через заданное
 *        соединение
 */
static struct iproto*
recv_req (int fd)
{
	//
	// Буфер для накопления запроса от клиента
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	//
	// Сразу резервируем блок памяти в 4Кб
	//
	tbuf_ensure (&rbuf, 4096);

	for (;;)
	{
		//
		// Ожидаем прихода данных от клиента
		//
		ssize_t r = tbuf_recv (&rbuf, fd);

		//
		// Если просьба повторить приём данных
		//
		if ((r < 0) && (errno == EINTR))
			continue;

		//
		// Если ошибка, то закрываем процесс взаимодействия с клиентом
		//
		if (r <= 0)
		{
			say_syserror ("closing connection, recv");
			_exit (EXIT_SUCCESS);
		}

		//
		// Если получен корректный запрос, то его и возвращаем. Иначе
		// продолжаем ожидание данных от клиента
		//
		struct iproto* req = iproto_parse (&rbuf);
		if (req)
			return req;
	}
}

/**
 * @brief Обработчик запросов
 *
 * Запускается в отдельном пустом процессе.
 */
static int
feeder_worker (int _parent_fd, int _fd, void*, int)
{
	//
	// Закрываем свою сторону пары сокетов для взаимодействия с вызвавшим
	// нас процессом
	//
	close (_parent_fd);

	//
	// Запускаем взаимодействие с клиентом либо передавая ему полный запрос
	// который за нас приняла подсистема iproto, либо полученный от клиента
	// напрямую через сокет
	//
	recover_feed_slave (_fd, recv_req (_fd));

	return 0;
}

/**
 * @brief Запуск процесса-обработчика на основе пустого процесса-шаблона для
 *        обработки запросов от клиента
 *
 * Обрабатывать запросы к фидеру по одному соединению мы не можем, так как
 * запросы к feeder'у являются запросами с глобальным состоянием, которое
 * влияет на состав всех данных, передаваемых по одному соединению. Поэтому
 * на каждый запрос мы запускаем отдельный процесс. Поскольку никаких данных
 * кроме глобальных каталогов и дескриптора для взаимодействия с клиентом
 * этим процессам не нужно, то запускаем эти процессы на основе пустого
 * процесса-шаблона, запущенного в начале программы с минимумом данных.
 *
 * Для передачи нужна отдельная нить, т.к. spawn_child использует глобальные
 * блокировки wlock/wunlock и может заблокировать всю программу.
 */
static void
feeder_spawn_worker (va_list _ap)
{
	//
	// Сокет для работы с клиентом
	//
	int fd = va_arg (_ap, int);
	assert (fd > 0);

	//
	// Дополнительно настраиваем сокет
	//
	struct timeval tm = { .tv_sec = cfg.wal_feeder_write_timeout, .tv_usec = 0 };
	setsockopt (fd, SOL_SOCKET, SO_RCVTIMEO, &tm, sizeof (tm));
	setsockopt (fd, SOL_SOCKET, SO_SNDTIMEO, &tm, sizeof (tm));

	int opt = 0;
	if (ioctl (fd, FIONBIO, &opt) < 0)
		say_syserror ("ioctl");

	//
	// Передаём сокет для обработки процессу, созданному на основе пустого
	// процесса-шаблона. То есть здесь данный процесс сам не форкается а
	// просто запрашивает об этом процесс-шаблон
	//
	// Здесь мы можем подвиснуть на блокировке в ожидании запуска процесса-
	// обработчика
	//
	struct child child = spawn_child ("feeder/worker", feeder_worker, fd, NULL, 0);

	//
	// В любом случае закрываем свою копию дескриптора
	//
	close (fd);

	//
	// Если процесс-обработчик успешно запущен, то свою сторону переданной нам
	// для взаимодействия с ним пары сокетов можно закрывать
	//
	if (child.pid > 0)
	{
		say_info ("WLOG feedert started successfully");
		close (child.fd);
	}
}

static void
feeder_accept (int _fd, void*, struct tcp_server_state*)
{
	if (cfg.wal_feeder_debug_no_fork)
	{
		recover_feed_slave (_fd, recv_req (_fd));
		close (_fd);
		return;
	}

	fiber_create ("feeder_spawn_worker", feeder_spawn_worker, _fd);
}

static void
init (void)
{
	const struct sockaddr_in* wal_feeder = feeder_bind_addr ();
	if (!wal_feeder)
	{
		say_info ("WLOG feeder is disabled");
		return;
	}

	if ((cfg.wal_dir == NULL) || (cfg.snap_dir == NULL))
		panic ("can't start feeder without snap_dir or wal_dir");

	//
	// Приём соединений с feeder'ом на заданном порту
	//
	fiber_create ("feeder/acceptor", tcp_server, sintoa (wal_feeder), feeder_accept, NULL, NULL);
}

static struct tnt_module mod_feeder =
{
	.name = "Feeder",
	.version = feeder_version_string,
	.init = init
};

register_module (mod_feeder)
register_source ()
