/*
 * Copyright (C) 2010, 2011, 2012 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012 2014, 2016, 2017 Yuriy Vostrikov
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
#import <util.h>
#import <palloc.h>
#import <fiber.h>
#import <iproto.h>
#import <tbuf.h>
#import <say.h>
#import <assoc.h>
#import <salloc.h>
#import <index.h>
#import <objc.h>
#import <stat.h>

#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/tcp.h>

#if OCT_RECOVERY
#include <log_io_recovery.h>
#endif

static struct slab_cache g_future_cache;
static struct mh_u32_t* g_sync2future;

/**
 * @brief Сгенерировать уникальный в пределах инстанса идентификатор запроса
 */
static uint32_t
iproto_next_sync ()
{
	static uint32_t g_iproto_sync = 0;

	do
		++g_iproto_sync;
	while ((g_iproto_sync == 0) || mh_u32_exist (g_sync2future, g_iproto_sync));

	return g_iproto_sync;
}

/**
 * @brief Привязать запрос к заданному соединению и коллектору сообщений
 */
static void
mbox_future (struct iproto_egress* _dst, struct iproto_mbox* _mbox, const struct iproto* _msg, u32 _sync)
{
	assert (_dst);
	assert (_msg);
	assert (_sync > 0);

	struct iproto_future* future = slab_cache_alloc (&g_future_cache);
	memset (future, 0, sizeof (*future));

	future->dst     = _dst;
	future->sync    = _sync;
	future->tstamp  = ev_now ();
	future->req = *_msg;

	//
	// Помещаем регистратор в глобальный кэш для быстрого поиска при обработке
	// ответа
	//
	mh_u32_put (g_sync2future, _sync, future, NULL);

	//
	// Добавляем регистратор в конец (!!!) очереди сообщений, ожидающих ответа.
	// Таким образом у нас получается, что очередь упорядочена по возрастанию
	// времени отправки, что позволяет очень быстро чистить её от устаревших
	// данных
	//
	TAILQ_INSERT_TAIL (&_dst->future, future, link);

	//
	// mbox, который ждёт ответа на данное сообщение
	//
	future->mbox = _mbox;

	//
	// Если ответ ожидается на mbox
	//
	if (future->mbox)
	{
		future->type = IPROTO_FUTURE_MBOX;
		LIST_INSERT_HEAD (&_mbox->waiting, future, waiting_link);
		++_mbox->sent;
	}
	//
	// Иначе ответа никто не ждёт
	//
	else
	{
		future->type = IPROTO_FUTURE_BLACKHOLE;
	}
}

static void
proxy_future (struct iproto_egress* _dst, struct iproto_ingress* _src, const struct iproto* _msg, u32 _sync)
{
	assert (_dst);
	assert (_msg);
	assert (_sync > 0);

	struct iproto_future* future = slab_cache_alloc (&g_future_cache);
	memset (future, 0, sizeof (*future));

	future->dst     = _dst;
	future->sync    = _sync;
	future->tstamp  = ev_now ();
	future->req = *_msg;

	//
	// Помещаем регистратор в глобальный кэш для быстрого поиска при обработке
	// ответа
	//
	mh_u32_put (g_sync2future, _sync, future, NULL);

	//
	// Добавляем регистратор в конец (!!!) очереди сообщений, ожидающих ответа.
	// Таким образом у нас получается, что очередь упорядочена по возрастанию
	// времени отправки, что позволяет очень быстро чистить её от устаревших
	// данных
	//
	TAILQ_INSERT_TAIL (&_dst->future, future, link);

	//
	// Если ответ нужно перенаправить на входящее соединение
	//
	if (_src && (_src->fd >= 0))
	{
		future->type    = IPROTO_FUTURE_PROXY;
		future->ingress = _src;
		LIST_INSERT_HEAD (&_src->waiting, future, waiting_link);
	}
	//
	// Иначе ответа никто не ждёт
	//
	else
	{
		future->type = IPROTO_FUTURE_BLACKHOLE;
	}
}

void
iproto_mbox_release (struct iproto_mbox* _mbox)
{
	//
	// Помечаем все отправленные запросы, ожидающие ответов как ORPHAN и
	// отключаем их от mbox
	//
	iproto_future_collect_orphans (&_mbox->waiting);

	//
	// Очищаем список запросов, получивших ответы, но ещё не выбранных
	// из mbox
	//
	struct iproto_future* future;
	struct iproto_future* tmp;
	TAILQ_FOREACH_SAFE (future, &_mbox->msg_list, link, tmp)
	{
		mbox_remove (_mbox, future);
		slab_cache_free (&g_future_cache, future);
	}

	//
	// Проверяем, что mbox не содержит данных и сбрасываем число отправленных
	// запросов
	//
	assert (LIST_EMPTY (&_mbox->consumer_list));
	assert (LIST_EMPTY (&_mbox->waiting));
	assert (TAILQ_EMPTY (&_mbox->msg_list));
	_mbox->sent = 0;
}

/**
 * @brief Максимальное время ожидания ответа по умолчанию
 */
#define REPLIES_TIMEOUT_DEFAULT (2.0)

/**
 * @brief Максимальное время ожидания ответа
 *
 * Сейчас берём максимальный из трёх таймаутов:
 *     1. время ожидания всех ответов для RAFT
 *     2. время ожидания кворума для RAFT
 *     3. время ожидания ответа по умолчанию
 *
 * Формула такой и должна оставаться (иначе неправильной конфигурацией можно
 * полностью вывести инстанс из строя), однако возможно стоит вынести время
 * ожидания ответа по умолчанию в конфигурацию.
 */
#define REPLIES_TIMEOUT (MAX (cfg.all_replies_timeout, MAX (cfg.quorum_replies_timeout, REPLIES_TIMEOUT_DEFAULT)))

static void iproto_egress_future_err (struct iproto_egress* _c, ev_tstamp _timeout);

/**
 * @brief Подготовка соединения к отправке сообщений
 *
 * Данная функция гарантирует, что соединение будет иметь возможность
 * принимать для отправки новые сообщения даже если не может пока их
 * реально отправлять. На все неотправленные сообщения будет реакция
 * с ошибкой отправки (iproto_mbox_get вернёт NULL или будет ошибка
 * проксирования или сообщение будет просто выкинуто, если ответа
 * никто не ждёт).
 */
static void
prepare (struct iproto_egress* _peer)
{
	//
	// Безусловно чистим устаревшие запросы
	//
	iproto_egress_future_err (_peer, REPLIES_TIMEOUT);

	//
	// Если превышено ограничение на размер данных в выходном
	// буфере, то дочищаем все запросы и чистим буфер
	//
	if (_peer->wbuf.bytes > cfg.output_high_watermark)
	{
		say_error ("%s: cleanup wbuf %zu (%i) and requests queue", __func__,
					_peer->wbuf.bytes, cfg.output_high_watermark);

		iproto_egress_future_err (_peer, 0);
		netmsg_reset (&_peer->wbuf);
	}

	//
	// Если соединение корректно установлено, то запускаем отправку данных
	//
	// Запускаем оправку в любом случае, так как сразу после вызова этой
	// функции будет отправлено сообщение, а до его отправки буфер может
	// быть пуст
	//
	if (_peer->fd >= 0)
		ev_io_start (&_peer->out);
}

static uint32_t
msg_send_wrap (struct iproto_egress* _peer, u32 _wrap_code, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_peer);
	assert (_msg);

	//
	// Подготовка соединения к отправке запроса
	//
	prepare (_peer);

	//
	// Длина исходного сообщения без дополнительных данных
	//
	int mlen = sizeof (*_msg) + _msg->data_len;
	//
	// Распределяем в буфере для записи блок памяти под проксируемое сообщение
	// и исходное сообщение без дополнительных данных
	//
	struct iproto* wrap = net_add_alloc (&_peer->wbuf, sizeof (struct iproto) + mlen);
	//
	// Память для копирования исходного сообщения
	//
	struct iproto* msg = wrap + 1;

	//
	// Копируем исходное сообщение в новую область
	//
	memcpy (msg, _msg, mlen);
	//
	// Это сообщение выполняется всегда к оттранслированному идентификатору
	// шарда без необходимости трансляции ответа. Ответ мы оттранслируем
	// при передаче его клиенту
	//
	msg->shard_id_translated = 0;
	//
	// ... и имеет новый идентификатор синхронизации
	//
	msg->sync = iproto_next_sync ();
	//
	// Корректируем длину сообщения с учётом дополнительных данных
	//
	for (int i = 0; i < _iovcnt; ++i)
		msg->data_len += _iov[i].iov_len;

	//
	// Заголовок проксируемого сообщения полностью идентичен исходному
	// сообщению за исключением кода и размера данных
	//
	wrap->msg_code      = _wrap_code;
	wrap->shard_id_full = msg->shard_id_full; // not used at reciever
	wrap->sync          = msg->sync;
	wrap->data_len      = msg->data_len + sizeof (*wrap);

	//
	// Копируем дополнительные данные в буфер для записи
	//
	for (int i = 0; i < _iovcnt; ++i)
	{
		if (_iov[i].iov_len > 0)
			net_add_iov_dup (&_peer->wbuf, _iov[i].iov_base, _iov[i].iov_len);
	}

	return msg->sync;
}

static uint32_t
msg_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_peer);
	assert (_msg && !_msg->shard_id_translated);

	//
	// Подготовка соединения к отправке запроса
	//
	prepare (_peer);

	//
	// Запись отправляемого сообщения в выходной буфер
	//
	int msglen = sizeof (*_msg) + _msg->data_len;
	struct iproto* msg = net_add_alloc (&_peer->wbuf, msglen);
	memcpy (msg, _msg, msglen);
	msg->sync = iproto_next_sync ();
	for (int i = 0; i < _iovcnt; ++i)
	{
		if (_iov[i].iov_base && (_iov[i].iov_len > 0))
		{
			msg->data_len += _iov[i].iov_len;
			net_add_iov_dup (&_peer->wbuf, _iov[i].iov_base, _iov[i].iov_len);
		}
	}

	return msg->sync;
}

uint32_t
iproto_mbox_send (struct iproto_mbox* _mbox, struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_peer);
	assert (_msg);

	//
	// Отправляем запрос
	//
	uint32_t sync = msg_send (_peer, _msg, _iov, _iovcnt);
	//
	// Если запрос успешно записан в выходной буфер и задан @a _mbox,
	// то регистрируем @a _mbox для получения ответа
	//
	if (sync)
		mbox_future (_peer, _mbox, _msg, sync);

	return sync;
}

int
iproto_mbox_broadcast (struct iproto_mbox* _mbox, struct iproto_egress_list* _peers,
					   const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_peers);
	assert (_msg);

	int count = 0;
	struct iproto_egress* peer;
	SLIST_FOREACH (peer, _peers, link)
	{
		if (iproto_mbox_send (_mbox, peer, _msg, _iov, _iovcnt))
			++count;
	}

	return count;
}

int
iproto_mbox_broadcast2 (struct iproto_mbox* _mbox, struct iproto_egress* _peers[], int _peers_count,
						const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_peers);
	assert (_msg);

	int count = 0;
	for (int i = 0; i < _peers_count; ++i)
	{
		if (_peers[i])
		{
			if (iproto_mbox_send (_mbox, _peers[i], _msg, _iov, _iovcnt))
				++count;
		}
	}

	return count;
}

struct iproto*
iproto_mbox_wait (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	assert (_mbox);

	struct iproto_future* future = mbox_timedwait (_mbox, _mbox->sent, _timeout);
	return future ? future->msg : NULL;
}

struct iproto*
iproto_mbox_get (struct iproto_mbox* _mbox)
{
	assert (_mbox);

	struct iproto* msg = NULL;
	struct iproto_future* future = mbox_get (_mbox, link);
	if (future)
	{
		msg = future->msg;
		slab_cache_free (&g_future_cache, future);
	}

	return msg;
}

struct iproto*
iproto_mbox_peek (struct iproto_mbox* _mbox)
{
	assert (_mbox);

	struct iproto_future* future = mbox_peek (_mbox);

	return future ? future->msg : NULL;
}

void
iproto_mbox_put (struct iproto_mbox* _mbox, struct iproto* _msg)
{
	assert (_mbox);
	assert (_msg);

	struct iproto_future *future = slab_cache_alloc (&g_future_cache);
	future->msg = _msg;

	mbox_put (_mbox, future, link);
}

struct iproto*
iproto_sync_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_peer);
	assert (_msg);

	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	if (!iproto_mbox_send (&mbox, _peer, _msg, _iov, _iovcnt))
		return NULL;

	struct iproto* reply = iproto_mbox_wait (&mbox, 0);
	iproto_mbox_release (&mbox);
	return reply;
}

uint32_t
iproto_proxy_send (struct iproto_egress* _to, struct iproto_ingress* _from,
				   const struct stat_name* _name _unused_, u32 _wrap_code,
				   const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_to);
	assert (_from);
	assert (_msg);

	uint32_t sync = _wrap_code ? msg_send_wrap (_to, _wrap_code, _msg, _iov, _iovcnt) : msg_send (_to, _msg, _iov, _iovcnt);
	if (sync > 0)
		proxy_future (_to, _from, _msg, sync);

#if OCT_RECOVERY
	if ((sync > 0) && _name)
		rcvr_proxy_stat (_msg->shard_id, _name, sizeof (*_msg) + _msg->data_len);
#endif

	return sync;
}

void
iproto_pinger (va_list _ap)
{
	static struct iproto ping = { .msg_code = MSG_PING };

	struct iproto_egress_list* list = va_arg (_ap, struct iproto_egress_list*);
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	for (;;)
	{
		//
		// Рассылка раз в секунду
		//
		if (fiber_sleep (1) < 0)
			break;

		//
		// Рассылаем ping сообщение по заданному списку
		//
		ev_tstamp sent = ev_now ();
		iproto_mbox_broadcast (&mbox, list, &ping, NULL, 0);

		//
		// Ждём прихода ответов на все отправленные запросы или прерывания
		// нити (поскольку таймаут не задан, то NULL вернётся только при
		// прерывании). Ждать бесконечно здесь не будем, так как это гарантируется
		// подсистемой отправки запросов и приёма ответов. Тот или иной ответ
		// будет получен за конечное время
		//
		if (!iproto_mbox_wait (&mbox, 0))
		{
			iproto_mbox_release (&mbox);
			break;
		}

		//
		// Проверяем все полученные ответы
		//
		// В случае если истёк внутренний таймаут на ожидание ответа, то вернётся
		// сообщение об ошибке. Поэтому анализируем ответы
		//
		int quorum = 0;
		{
			while (mbox_count (&mbox) > 0)
			{
				struct iproto_retcode* reply = (struct iproto_retcode*)iproto_mbox_get (&mbox);
				if ((reply->data_len == sizeof (reply->ret_code)) && (reply->ret_code == ERR_CODE_OK))
				{
					++quorum;
				}
				else
				{
					if (reply->data_len < sizeof (reply->ret_code))
						say_error ("ping reply with wrong retcode size");
					else
						say_error ("ping error reply: %"PRIu32" [%*s]", reply->ret_code,
								   (int)(reply->data_len - 1), reply->data);
				}
			}
		}

		say_info ("ping q/c:%i:%i %.4f", quorum, mbox.sent, ev_now () - sent);
		iproto_mbox_release (&mbox);
		fiber_gc ();
	}
}

void
iproto_future_collect_orphans (struct iproto_future_list* _waiting)
{
	struct iproto_future* future;
	struct iproto_future* tmp;
	LIST_FOREACH_SAFE (future, _waiting, waiting_link, tmp)
	{
		future->type = IPROTO_FUTURE_ORPHAN;
		LIST_REMOVE (future, waiting_link);
	}
}

/**
 * @brief Очистка запроса с уведомлением клиента
 */
static void
iproto_future_err (struct iproto_future* _future)
{
	//
	// Сообщение об ошибке
	//
	static char mbox_error[] = "bad connection or reply timeout\0";

	//
	// Удаляем запрос из глобального списка
	//
	mh_u32_remove (g_sync2future, _future->sync, NULL);

	//
	// В зависимости от типа запроса либо сообщаем об ошибке либо просто
	// выбрасываем его
	//
	switch (_future->type)
	{
		case IPROTO_FUTURE_MBOX:
			//
			// Ответ на запрос получен
			//
			LIST_REMOVE (_future, waiting_link);

			//
			// Генерируем сообщение об ошибке
			//
			_future->msg = palloc (_future->mbox->pool, sizeof (struct iproto_retcode) + sizeof (mbox_error));
			memcpy (_future->msg, &_future->req, sizeof (_future->req));
			((struct iproto_retcode*)_future->msg)->ret_code = ERR_CODE_BAD_CONNECTION;
			memcpy (((struct iproto_retcode*)_future->msg)->data, mbox_error, sizeof (mbox_error));
			_future->msg->data_len = sizeof (struct iproto_retcode) - sizeof (struct iproto) + sizeof (mbox_error);

			//
			// И помещаем его в mbox
			//
			mbox_put (_future->mbox, _future, link);
			break;

		case IPROTO_FUTURE_PROXY:
		{
			//
			// Ответ на запрос получен
			//
			LIST_REMOVE (_future, waiting_link);

			//
			// Генерируем сообщение об ошибке сразу в выходном буфере
			// для отправки клиенту
			//
			struct iproto_retcode* reply = iproto_error (&_future->ingress->wbuf, &_future->req,
														 ERR_CODE_BAD_CONNECTION, "proxy connection failed or timeout");
#if OCT_RECOVERY
			if (reply->shard_id_translated)
			{
				reply->shard_id_translated = 0;
				reply->shard_id            = rcvr_shard_from (reply->shard_id);
			}
#endif

			//
			// Запускаем отправку данных клиенту
			//
			ev_io_start (&_future->ingress->out);
			slab_cache_free (&g_future_cache, _future);
			break;
		}

		//
		// Ответ на данный запрос никто не ждёт либо уже либо изначально
		//
		case IPROTO_FUTURE_ORPHAN:
			say_warn ("%s: orphan request:%"PRIu32" cleanup for peer:'%s'", __func__,
					  _future->sync, (_future->dst->fd < 0) ? "not connected" :
															  net_fd_name (_future->dst->fd));
		case IPROTO_FUTURE_BLACKHOLE:
			slab_cache_free (&g_future_cache, _future);
			break;
	}
}

/**
 * @brief Очистить очередь запросов данного соединения по заданному условию
 */
static void
iproto_egress_future_err (struct iproto_egress* _c, ev_tstamp _timeout)
{
	assert (_c);

	//
	// Проходим по всему списку запросов, которые ожидают ответы на данном
	// соединении
	//
	// Если период устаревания не задан, то будут удалены все запросы вне
	// зависимости от времени их отправки и статуса
	//
	struct iproto_future* future;
	struct iproto_future* tmp;
	TAILQ_FOREACH_SAFE (future, &_c->future, link, tmp)
	{
		//
		// Если задан период устаревания и он больше чем время ожидания
		// очередного ответа, то завершаем цикл. Больше проверять ничего
		// не надо, время ожидания остальных гарантировано меньше
		//
		if ((_timeout > 0.0) && ((ev_now () - future->tstamp) < _timeout))
			break;

		//
		// Иначе удаляем устаревший запрос
		//
		TAILQ_REMOVE (&_c->future, future, link);
		iproto_future_err (future);
	}
}

/**
 * @brief Периодическая очистка устаревших запросов
 */
static void
iproto_egress_cleanup (ev_timer* _ev, int _revents _unused_)
{
	struct iproto_egress* c = container_of (_ev, struct iproto_egress, timer);

	iproto_egress_future_err (c, REPLIES_TIMEOUT);
}

/**
 * @brief Диспетчеризация полученных ответов
 */
static void
iproto_future_resolve (struct iproto_egress* _peer, struct iproto* _msg)
{
	assert (_peer);
	assert (_msg);

	//
	// Ищем в списке запрос, соответствующий ответу
	//
	u32 k = mh_u32_get (g_sync2future, _msg->sync);

	//
	// Если запрос найден, то удаляем его из списков ожидающих ответа
	// на соединении
	//
	struct iproto_future* future = NULL;
	if (k != mh_end (g_sync2future))
	{
		future = mh_u32_value (g_sync2future, k);
		TAILQ_REMOVE (&_peer->future, future, link);
		mh_u32_del (g_sync2future, k);
	}

	//
	// Если запроса для данного ответа уже нет
	//
	if (!future)
	{
		say_warn ("martian reply from peer:%s op:0x%x sync:%u", net_fd_name (_peer->fd), _msg->msg_code, _msg->sync);
		return;
	}

	//
	// Если запрос отправлялся не по данному соединению (вообще-то это assert,
	// но чтобы не падать генерируем сообщение о внутренней ошибке)
	//
	if (future->dst != _peer)
	{
		say_error ("unexpected reply from peer:%s, sync:%u is expected to come from peer:%s",
					net_fd_name (_peer->fd), _msg->sync, net_fd_name (future->dst->fd));
		iproto_future_err (future);
		return;
	}

	//
	// Если для соединения установлен признак проверки кода ответа
	//
	if (_peer->reply_with_retcode && (_msg->data_len >= sizeof (u32)))
	{
		struct iproto_retcode* reply = (struct iproto_retcode*)_msg;
		if (reply->ret_code != ERR_CODE_OK)
			say_warn ("error from peer:%s op:0x%x sync:%u 0x%x %*s",
					  net_fd_name (_peer->fd), reply->msg_code, reply->sync, reply->ret_code,
					  (int)(reply->data_len - sizeof (reply->ret_code)), reply->data);
	}

	//
	// В зависимости от типа запроса
	//
	switch (future->type)
	{
		//
		// Данный ответ ожидает внутренний клиент на mbox
		//
		case IPROTO_FUTURE_MBOX:
			//
			// Ответ на запрос получен
			//
			LIST_REMOVE (future, waiting_link);

			//
			// Копируем ответ в пул памяти mbox
			//
			future->msg = palloc (future->mbox->pool, sizeof (*_msg) + _msg->data_len);
			memcpy (future->msg, _msg, sizeof (*_msg) + _msg->data_len);

			//
			// Помещаем ответ в mbox и уведомляем клиента
			//
			mbox_put (future->mbox, future, link);
			break;

		//
		// Данный ответ ожидает запрос, полученный от другого клиента
		//
		case IPROTO_FUTURE_PROXY:
			//
			// Ответ на запрос получен
			//
			LIST_REMOVE (future, waiting_link);

			//
			// На всякий случай проверяем, что есть входящее соединение
			// внешнего клиента
			//
			if (future->ingress)
			{
				//
				// Подменяем обратно данные ответа для пересылки клиенту
				//
				_msg->sync = future->req.sync;
#if OCT_RECOVERY
				if (future->req.shard_id_translated)
				{
					_msg->shard_id_translated = 0;
					_msg->shard_id            = rcvr_shard_from (_msg->shard_id);
				}
#endif
				net_add_iov_dup (&future->ingress->wbuf, _msg, sizeof (*_msg) + _msg->data_len);
				ev_io_start (&future->ingress->out);
			}

			slab_cache_free (&g_future_cache, future);
			break;

		//
		// Данный ответ никто не ждёт либо уже либо изначально
		//
		case IPROTO_FUTURE_ORPHAN:
			say_warn ("orphan reply from peer:%s op:0x%x sync:%u", net_fd_name (_peer->fd),
					  _msg->msg_code, _msg->sync);
		case IPROTO_FUTURE_BLACKHOLE:
			slab_cache_free (&g_future_cache, future);
			break;
	}
}

@implementation iproto_egress
-(iproto_egress*)
init
{
	[super init];

	TAILQ_INIT (&future);
	ev_timer_init (&timer, iproto_egress_cleanup, 0, 1/*раз в секунду*/);
	ev_timer_start (&timer);

	return self;
}

-(void)
data_ready
{
	//
	// При приходе данных разбираем все полученные ответы в соответствии
	// с исходными запросами
	//
	struct iproto* msg;
	while ((msg = iproto_rbuf_req (self)))
	{
		//
		// Вызываем диспетчер ответа
		//
		iproto_future_resolve (self, msg);

		//
		// Удаляем обработанный ответ из буфера
		//
		rbuf_ltrim (self, sizeof (*msg) + msg->data_len);
	}
}

-(void)
close
{
	iproto_egress_future_err (self, 0);
	[super close];
}

-(id)
free
{
	ev_timer_stop (&timer);
	iproto_egress_future_err (self, 0); /* [free] may be called before fd gets connected (no [close] it this case) */
	return [super free];
}
@end

static struct tac_list g_iproto_tac_list;

struct iproto_egress*
iproto_remote_add_peer (struct iproto_egress* _peer, const struct sockaddr_in* _daddr, struct netmsg_pool_ctx* _ctx)
{
	assert (_daddr);

	static Fiber* g_rendevouz_fiber = NULL;
	if (!g_rendevouz_fiber)
		g_rendevouz_fiber = fiber_create ("iproto/rendevouz", rendevouz, NULL, &g_iproto_tac_list);

	struct tac_state* ts;
	if (!_peer)
	{
		SLIST_FOREACH (ts, &g_iproto_tac_list, link)
		{
			_peer = container_of (ts, struct iproto_egress, ts);
			if ((memcmp (&ts->daddr, _daddr, sizeof (ts->daddr)) == 0) && (_peer->ctx == _ctx))
			{
				//
				// Увеличиваем число ссылок на соединение
				//
				netmsg_io_retain (_peer);
				return _peer;
			}
		}

		_peer = [[iproto_egress alloc] init];
	}

	//
	// Инициализируем соединение. Здесь же выполняется приращение счётчика
	// ссылок
	//
	netmsg_io_init (_peer, _ctx, -1);

	ts = &_peer->ts;
	ts->io = _peer;
	ts->io->fd = ts->ev.fd = -1;
	memcpy (&ts->daddr, _daddr, sizeof (ts->daddr));

	ts->flags |= TAC_RECONNECT;
	SLIST_INSERT_HEAD (&g_iproto_tac_list, ts, link);

	//
	// Пинаем нить установки соединения, чтобы она как можно скорее начала
	// обработку нового соединения. При массовом подсоединении сигналы могут
	// накладываться друг на друга, но поскольку нас интересует только факт
	// снятия нити с ожидания, то эти накладки игнорируем
	//
	fiber_wake (g_rendevouz_fiber, NULL);

	return _peer;
}

void
iproto_remote_stop_reconnect (struct iproto_egress* _peer)
{
	assert (_peer);

	//
	// Если число ссылок равно 1 (то есть это последняя ссылка на
	// соединение и оно будет удалено)
	//
	if (_peer->rc == 1)
	{
		struct tac_state* ts = &_peer->ts;
		if (ts->flags & TAC_RECONNECT)
		{
			abort_tcp_async_connect (ts);
			ts->flags &= ~TAC_RECONNECT;
		}

		SLIST_REMOVE (&g_iproto_tac_list, ts, tac_state, link);
	}

	//
	// Уменьшаем число ссылок и, если больше ссылок нет, то удаляем
	// содинение
	//
	netmsg_io_release (_peer);
}

static void __attribute__((constructor))
init_iproto_client (void)
{
	slab_cache_init (&g_future_cache, sizeof (struct iproto_future), SLAB_GROW, "net_io/iproto_future");
	g_sync2future = mh_u32_init (xrealloc);
}

register_source ()
