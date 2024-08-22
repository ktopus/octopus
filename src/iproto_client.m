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
static struct mh_i32_t* g_sync2future;

struct iproto_mbox* g_blackhole_mbox = (void*)(uintptr_t)1;
struct iproto_ingress* g_blackhole_ingress = (void*)(uintptr_t)1;

/**
 * @brief Сгенерировать уникальный в пределах инстанса идентификатор запроса
 */
static u32
iproto_next_sync ()
{
	static u32 g_iproto_sync = 0;

	do
		++g_iproto_sync;
	while ((g_iproto_sync == 0) || mh_i32_exist (g_sync2future, g_iproto_sync));

	return g_iproto_sync;
}

/**
 * @brief Привязать запрос к заданному соединению и коллектору сообщений
 */
static void
mbox_future (struct iproto_egress* _dst, struct iproto_mbox* _mbox, u32 _sync)
{
	struct iproto_future* future = slab_cache_alloc (&g_future_cache);
	memset (future, 0, sizeof (*future));
	future->dst  = _dst;
	future->sync = _sync;

	mh_i32_put (g_sync2future, _sync, future, NULL);
	TAILQ_INSERT_HEAD (&_dst->future, future, link);

	if (_mbox != g_blackhole_mbox)
	{
		future->type = IPROTO_FUTURE_MBOX;
		future->mbox = _mbox;
		LIST_INSERT_HEAD (&_mbox->waiting, future, waiting_link);
		++_mbox->sent;
	}
	else
	{
		future->type = IPROTO_FUTURE_BLACKHOLE;
		future->mbox = NULL;
	}
}

static void
proxy_future (struct iproto_egress* _dst, struct iproto_ingress* _src, const struct iproto* _msg, u32 _sync)
{
	struct iproto_future* future = slab_cache_alloc (&g_future_cache);
	memset (future, 0, sizeof (*future));
	future->dst  = _dst;
	future->sync = _sync;
	future->proxy_request.msg_code      = _msg->msg_code;
	future->proxy_request.shard_id_full = _msg->shard_id_full;
	future->proxy_request.sync          = _msg->sync;

	mh_i32_put (g_sync2future, _sync, future, NULL);
	TAILQ_INSERT_HEAD (&_dst->future, future, link);

	if ((_src != g_blackhole_ingress) && (_src->fd >= 0))
	{
		future->type    = IPROTO_FUTURE_PROXY;
		future->ingress = _src;
		LIST_INSERT_HEAD (&_src->waiting, future, waiting_link);
	}
	else
	{
		future->type    = IPROTO_FUTURE_BLACKHOLE;
		future->ingress = NULL;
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

static void iproto_egress_future_err (struct iproto_egress* _c);

static void
prepare (struct iproto_egress* _peer)
{
	//
	// Если соединение корректно установлено, то запускаем отправку
	// данных
	//
	if (_peer->fd >= 0)
	{
		ev_io_start (&_peer->out);
		return;
	}

	//
	// Если соединение не установлено и задан лимит на неотправленные
	// сообщения, то проверяем лимит. Если он не достигнут, то выходим
	//
	if (_peer->unsent_limit > 0)
	{
		int count = 0;
		{
			struct iproto_future* f;
			TAILQ_FOREACH (f, &_peer->future, link)
				++count;
		}

		if (count < _peer->unsent_limit)
			return;
	}

	//
	// Если соединение не установлено и не задан лимит на неотправленные
	// сообщения или он достигнут, то отменяем все запросы на соединении
	// с уведомлением клиентов в зависимости от текущего типа запроса
	//
	iproto_egress_future_err (_peer);
}

/*
 * TODO: что делать, если на коннекте будет толпа подвисших future в состоянии orphan?
 *       Если в них хранить таймстемп отправки, то можно переодически ходить таймером
 *       и удалять их, как только время их сиротства превысит нужно кол-во минут?
 */
static int
msg_send_wrap (struct iproto_egress* _peer, u32 _wrap_code, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_peer);
	assert (_msg);

	prepare (_peer);
	if (_peer->wbuf.bytes > cfg.output_high_watermark)
		return 0;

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
		net_add_iov_dup (&_peer->wbuf, _iov[i].iov_base, _iov[i].iov_len);

	return msg->sync;
}

static int
msg_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_peer);
	assert (_msg && !_msg->shard_id_translated);

	prepare (_peer);
	if (_peer->wbuf.bytes > cfg.output_high_watermark)
		return 0;

	int msglen = sizeof (*_msg) + _msg->data_len;

	struct iproto* msg = net_add_alloc (&_peer->wbuf, msglen);
	memcpy (msg, _msg, msglen);
	msg->sync = iproto_next_sync ();
	for (int i = 0; i < _iovcnt; ++i)
	{
		msg->data_len += _iov[i].iov_len;
		net_add_iov_dup (&_peer->wbuf, _iov[i].iov_base, _iov[i].iov_len);
	}

	return msg->sync;
}

int
iproto_mbox_send (struct iproto_mbox* _mbox, struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_peer);
	assert (_msg);

	int sync = msg_send (_peer, _msg, _iov, _iovcnt);
	if (sync > 0)
		mbox_future (_peer, _mbox, sync);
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
	{
		struct iproto_egress* peer;
		SLIST_FOREACH (peer, _peers, link)
		{
			int sync = msg_send (peer, _msg, _iov, _iovcnt);
			if (sync > 0)
			{
				if (_mbox)
					mbox_future (peer, _mbox, sync);
				++count;
			}
		}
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
			int sync = msg_send (_peers[i], _msg, _iov, _iovcnt);
			if (sync > 0)
			{
				if (_mbox)
					mbox_future (_peers[i], _mbox, sync);
				++count;
			}
		}
	}

	return count;
}

static struct iproto*
iproto_mbox_wait (struct iproto_mbox* _mbox)
{
	assert (_mbox);

	struct iproto_future* future = mbox_wait (_mbox);

	return future ? future->msg : NULL;
}

void
iproto_mbox_wait_all (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	assert (_mbox);

	while (_mbox->msg_count < _mbox->sent)
		mbox_timedwait (_mbox, _mbox->sent, _timeout);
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
	if (iproto_mbox_send (&mbox, _peer, _msg, _iov, _iovcnt) == 0)
		return NULL;

	struct iproto *future =  iproto_mbox_wait (&mbox);
	iproto_mbox_release (&mbox);
	return future;
}

int
iproto_proxy_send (struct iproto_egress* _to, struct iproto_ingress* _from,
				   const struct stat_name* _name _unused_, u32 _wrap_code,
				   const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	assert (_to);
	assert (_from);
	assert (_msg);

	int sync = _wrap_code ? msg_send_wrap (_to, _wrap_code, _msg, _iov, _iovcnt) : msg_send (_to, _msg, _iov, _iovcnt);
	if ((sync > 0) && _from)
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
	struct iproto_egress_list* list = va_arg (_ap, struct iproto_egress_list*);

	for (;;)
	{
		fiber_gc ();
		if (fiber_sleep (1) < 0)
			break;

		int quorum = 0;
		struct iproto_egress* p;
		SLIST_FOREACH (p, list, link)
			++quorum;

		ev_tstamp sent = ev_now ();

		struct iproto ping = { .msg_code = MSG_PING };
		struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
		iproto_mbox_broadcast (&mbox, list, &ping, NULL, 0);
		//
		// FIXME: таймаут здесь так же вызовет завершение работы нити, так как
		//        будет возвращён NULL
		//
		if (!mbox_timedwait (&mbox, quorum, 2.0))
		{
			iproto_mbox_release (&mbox);
			break;
		}
		iproto_mbox_release (&mbox);

		say_info ("ping q/c:%i:%i %.4f%s", quorum, mbox.msg_count, ev_now () - sent, mbox.msg_count ? "" : " [TIMEOUT]");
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

static void
iproto_future_err (struct iproto_future* _future)
{
	mh_i32_remove (g_sync2future, _future->sync, NULL);
	switch (_future->type)
	{
		case IPROTO_FUTURE_MBOX:
			LIST_REMOVE (_future, waiting_link);
			_future->msg = NULL;
			mbox_put (_future->mbox, _future, link);
			break;

		case IPROTO_FUTURE_PROXY:
			LIST_REMOVE (_future, waiting_link);
			iproto_error (&_future->ingress->wbuf, &_future->proxy_request, ERR_CODE_BAD_CONNECTION, "proxy connection failed");
			slab_cache_free (&g_future_cache, _future);
			ev_io_start (&_future->ingress->out);
			break;

		case IPROTO_FUTURE_ORPHAN:
			say_debug ("%s: orphan request:%"PRIu32" cleanup for peer:'%s'", __func__, _future->sync,
					   (_future->dst->fd < 0) ? "not connected" : net_fd_name (_future->dst->fd));
		case IPROTO_FUTURE_BLACKHOLE:
			slab_cache_free (&g_future_cache, _future);
			break;
	}
}

/**
 * @brief Очистить очередь запросов данного соединения с уведомлением клиентов
 *        при необходимости
 */
static void
iproto_egress_future_err (struct iproto_egress* _c)
{
	assert (_c);

	//
	// Мы не знаем, остановилась ли отправка пакетов ровно на границе запроса
	// или нет, поэтому для того, чтобы ибежать ошибок с частичной отправкой
	// пакетов удалим все исходящие пакеты
	//
	if (_c->wbuf.bytes > 0)
		netmsg_reset (&_c->wbuf);

	//
	// Удаляем все запросы соединения. В зависимости от текущего типа запроса
	// выполняется уведомление клиента или простое удаление запроса
	//
	struct iproto_future* future;
	struct iproto_future* tmp;
	TAILQ_FOREACH_SAFE (future, &_c->future, link, tmp)
	{
		TAILQ_REMOVE (&_c->future, future, link);
		iproto_future_err (future);
	}
}

void
iproto_future_resolve (struct iproto_egress* _peer, struct iproto* _msg)
{
	assert (_peer);
	assert (_msg);

	//
	// Ищем в списке запрос, соответствующий ответу
	//
	u32 k = mh_i32_get (g_sync2future, _msg->sync);

	//
	// Если запрос найден, то удаляем его из списков ожидающих ответа
	// на соединении
	//
	struct iproto_future* future = NULL;
	if (k != mh_end (g_sync2future))
	{
		future = mh_i32_value (g_sync2future, k);
		TAILQ_REMOVE (&_peer->future, future, link);
		mh_i32_del (g_sync2future, k);
	}

	//
	// Если запроса в списках нет
	//
	if (!future)
	{
		say_warn ("martian reply from peer:%s op:0x%x sync:%u", net_fd_name (_peer->fd), _msg->msg_code, _msg->sync);
		return;
	}

	//
	// Если запрос не отправлялся по данному соединению
	//
	if (future->dst != _peer)
	{
		say_warn ("unexpected reply from peer:%s, sync:%u is expected to come from peer:%s",
				  net_fd_name (_peer->fd), _msg->sync, net_fd_name (future->dst->fd));
		iproto_future_err (future);
		return;
	}

	//
	// Если для соединения установлен флаг ответов с кодом
	//
	if (_peer->reply_with_retcode)
	{
		struct iproto_retcode* rmsg = (struct iproto_retcode*)_msg;
		if (rmsg->ret_code != ERR_CODE_OK)
			say_warn ("error from peer:%s op:0x%x sync:%u 0x%x %.*s",
					  net_fd_name (_peer->fd), rmsg->msg_code, rmsg->sync,
					  rmsg->ret_code, (int)rmsg->data_len - 4, rmsg->data);
	}

	//
	// В зависимости от текущего состояния запроса
	//
	switch (future->type)
	{
		//
		// Данный ответ ожидает клиент на mbox
		//
		case IPROTO_FUTURE_MBOX:
			LIST_REMOVE (future, waiting_link);
			future->msg = palloc (future->mbox->pool, sizeof (*_msg) + _msg->data_len);
			memcpy (future->msg, _msg, sizeof (*_msg) + _msg->data_len);
			mbox_put (future->mbox, future, link);
			break;

		//
		// Данный ответ ожидает запрос, полученный от другого клиента
		//
		case IPROTO_FUTURE_PROXY:
			LIST_REMOVE (future, waiting_link);
			if (future->ingress)
			{
				_msg->sync = future->proxy_request.sync;
#if OCT_RECOVERY
				if (future->proxy_request.shard_id_translated)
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
		// Данный ответ никто не ждёт
		//
		case IPROTO_FUTURE_ORPHAN:
			say_debug ("orphan reply from peer:%s op:0x%x sync:%u", net_fd_name (_peer->fd), _msg->msg_code, _msg->sync);
		case IPROTO_FUTURE_BLACKHOLE:
			slab_cache_free (&g_future_cache, future);
			break;
	}
}

@implementation iproto_egress
-(void)
data_ready
{
	struct iproto* msg;
	while ((msg = iproto_rbuf_req (self)))
	{
		iproto_future_resolve (self, msg);
		rbuf_ltrim (self, sizeof (*msg) + msg->data_len);
	}
}

-(void)
close
{
	iproto_egress_future_err (self);
	[super close];
}

-(id)
free
{
	iproto_egress_future_err (self); /* [free] may be called before fd gets connected (no [close] it this case) */
	return [super free];
}
@end

static struct tac_list g_iproto_tac_list;

struct iproto_egress*
iproto_remote_add_peer (struct iproto_egress* _peer, const struct sockaddr_in* _daddr, struct netmsg_pool_ctx* _ctx)
{
	assert (_daddr);

	static struct Fiber* g_rendevouz_fiber = NULL;
	if (!g_rendevouz_fiber)
		g_rendevouz_fiber = fiber_create ("iproto_rendevouz", rendevouz, NULL, &g_iproto_tac_list);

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

		_peer = [iproto_egress alloc];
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
	// обработку нового соединения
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
	g_sync2future = mh_i32_init (xrealloc);
}

register_source ()
