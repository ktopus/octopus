/**
 * @brief Общие определения и функции протокола iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <salloc.h>
#include <pickle.h>
#include <say.h>

#include <log_io_recovery.h>
#include <iproto.h>

/**
 * @brief Аллокатор для дескрипторов запросов
 */
static struct slab_cache g_iproto_future_cache;

@implementation IProtoError
-(IProtoError*)
init_code:(u32)_code line:(unsigned)_line file:(const char*)_file
{
	[self init_line:_line file:_file];
	code = _code;

	return self;
}

-(u32)
code
{
	return code;
}
@end

int
iproto_size (const struct iproto* _msg)
{
	return _msg ? (sizeof (*_msg) + _msg->data_len) : 0;
}

struct iproto*
iproto_copy (const struct iproto* _msg, struct palloc_pool* _pool)
{
	if (!_pool)
		_pool = fiber->pool;

	int size = iproto_size (_msg);
	if (size > 0)
		return memcpy (palloc (_pool, size), _msg, size);
	return NULL;
}

struct iproto*
iproto_peek (struct tbuf* _b)
{
	assert (_b);

	int len = tbuf_len (_b);
	if (len < sizeof (struct iproto))
		return NULL;

	struct iproto* msg = _b->ptr;
	if (len < iproto_size (msg))
		return NULL;

	return msg;
}

struct iproto*
iproto_get (struct tbuf* _b)
{
	assert (_b);

	struct iproto* msg = iproto_peek (_b);
	return msg ? read_bytes (_b, iproto_size (msg)) : NULL;
}

struct iproto_retcode*
iproto_retcode_peek (struct tbuf* _b)
{
	assert (_b);

	struct iproto_retcode* msg = (struct iproto_retcode*)iproto_peek (_b);
	return (msg && (msg->data_len >= sizeof (msg->ret_code))) ? msg : NULL;
}

struct iproto_retcode*
iproto_retcode_get (struct tbuf* _b)
{
	assert (_b);

	struct iproto_retcode* msg = iproto_retcode_peek (_b);
	return msg ? read_bytes (_b, iproto_size ((struct iproto*)msg)) : NULL;
}

/**
 * @brief Обратная трансляция идентификатора шарда в ответе
 */
static void
iproto_reply_shard_translate (struct iproto_retcode* _reply)
{
	if (_reply->shard_id_translated)
	{
		_reply->shard_id = rcvr_shard_from (_reply->shard_id);

		//
		// Флаг трансляции сбрасываем только в случае, если идентификатор
		// шарда находится в заданном диапазоне. Иначе считаем, что нам
		// пришёл мусор и ничего не трогаем
		//
		// Такой подход позволяет корректно обрабатывать мусор вместо
		// идентификатора шарда в запросах
		//
		if (_reply->shard_id < MAX_SHARDS)
			_reply->shard_id_translated = 0;
	}
}

struct iproto_retcode*
iproto_reply (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	struct iproto_retcode* reply = net_wbuf_add_alloc (_wbuf, sizeof (*reply));
	reply->msg_code      = _req->msg_code;
	reply->shard_id_full = _req->shard_id_full;
	reply->data_len      = _wbuf->bytes;
	reply->sync          = _req->sync;
	reply->ret_code      = _rcode;

	return reply;
}

void
iproto_reply_fixup (struct net_wbuf* _wbuf, struct iproto_retcode* _reply)
{
	iproto_reply_shard_translate (_reply);

	_reply->data_len = _wbuf->bytes - _reply->data_len + sizeof (_reply->ret_code);
}

struct iproto_retcode*
iproto_reply_small (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	struct iproto_retcode* reply = net_wbuf_add_alloc (_wbuf, sizeof (*reply));
	reply->msg_code      = _req->msg_code;
	reply->shard_id_full = _req->shard_id_full;
	reply->data_len      = sizeof (_rcode);
	reply->sync          = _req->sync;
	reply->ret_code      = _rcode;

	iproto_reply_shard_translate (reply);
	return reply;
}

struct iproto_retcode*
iproto_error (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _msg)
{
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, _rcode);
	if (_msg && (strlen (_msg) > 0))
		net_wbuf_add_iov_dup (_wbuf, _msg, strlen (_msg));
	iproto_reply_fixup (_wbuf, reply);
	return reply;
}

struct iproto_retcode*
iproto_error_fmt (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _fmt, ...)
{
	static char msg[512];

	va_list ap;
	va_start (ap, _fmt);
	vsnprintf (msg, sizeof (msg), _fmt, ap);
	va_end (ap);

	return iproto_error (_wbuf, _req, _rcode, msg);
}

struct iproto_future*
iproto_future_new ()
{
	struct iproto_future* f = slab_cache_alloc (&g_iproto_future_cache);
	bzero (f, sizeof (*f));

	return f;
}

void
iproto_future_free (struct iproto_future* _f)
{
	assert (_f);
	assert (!_f->link.tqe_prev);
	assert (!_f->link_waiting.le_prev);

	slab_cache_free (&g_iproto_future_cache, _f);
}

void
iproto_future_orphans (iproto_future_list* _waiting)
{
	assert (_waiting);

	struct iproto_future* future;
	struct iproto_future* t;
	LIST_FOREACH_SAFE (future, _waiting, link_waiting, t)
	{
		future->type = IPROTO_FUTURE_ORPHAN;
		LIST_REMOVE (future, link_waiting);
		bzero (&future->link_waiting, sizeof (future->link_waiting));
	}
}

/**
 * @brief Инициализация конструктором
 */
static void __attribute__((constructor))
iproto_future_init (void)
{
	slab_cache_init (&g_iproto_future_cache, sizeof (struct iproto_future),
					 SLAB_GROW, "iproto/future");
}

register_source ()
