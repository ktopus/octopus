/**
 * @brief Общие определения и функции протокола iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <salloc.h>
#include <say.h>

#include <cfg/defs.h>
#include <cfg/octopus.h>

#include <iproto.h>

/**
 * @brief Аллокатор для дескрипторов запросов
 */
static struct salloc_cache g_iproto_future_cache;

/**
 * @brief Глобальная таблица трансляции идентификаторов шардов
 */
static struct iproto_shard_translate_t g_iproto_shards_translate[MAX_SHARDS] = {};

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

/**
 * @brief Обратная трансляция шарда
 */
static inline void
iproto_msg_shard_translate (struct iproto* _msg, const struct iproto_shard_translate_t* _ctx)
{
	assert (_msg);

	if (_msg->shard_id_translated)
	{
		_msg->shard_id = iproto_shard_from (_msg->shard_id, _ctx);
		_msg->shard_id_translated = 0;
	}
}

struct iproto*
iproto_fixup (struct net_wbuf* _wbuf, struct iproto* _msg)
{
	assert (_wbuf);
	assert (_msg);

	_msg->data_len = _wbuf->bytes - _msg->data_len;
	iproto_msg_shard_translate (_msg, _wbuf->ctx);
	return _msg;
}

struct iproto*
iproto_msg (struct net_wbuf* _wbuf, u16 _msg_code, u16 _sid_full, u32 _sync)
{
	assert (_wbuf);

	struct iproto* msg = net_wbuf_add_alloc (_wbuf, sizeof (struct iproto));
	msg->msg_code      = _msg_code;
	msg->shard_id_full = _sid_full;
	msg->sync          = _sync;
	//
	// В данном случае это не размер ответа, а маркер позиции в буфере,
	// по которому в дальнейшем будет вычисляться размер ответа
	//
	msg->data_len = _wbuf->bytes;

	return msg;
}

struct iproto_retcode*
iproto_reply (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	assert (_wbuf);
	assert (_req);

	//
	// Распределяем заголовок в непрерывной области памяти!!!
	//
	struct iproto_retcode* reply = net_wbuf_add_alloc (_wbuf, sizeof (struct iproto_retcode));
	reply->msg_code      = _req->msg_code;
	reply->shard_id_full = _req->shard_id_full;
	reply->sync          = _req->sync;
	reply->ret_code      = _rcode;
	//
	// В данном случае это не размер ответа, а маркер позиции в буфере,
	// по которому в дальнейшем будет вычисляться размер ответа. Учитываем,
	// что размер ret_code должен включаться в общий размер ответа а мы
	// его УЖЕ записали
	//
	reply->data_len = _wbuf->bytes - sizeof (reply->ret_code);

	return reply;
}

struct iproto_retcode*
iproto_reply_small (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	assert (_wbuf);
	assert (_req);

	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, _rcode);
	iproto_fixup (_wbuf, (struct iproto*)reply);
	return reply;
}

struct iproto_retcode*
iproto_nerror (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode,
			   const char* _msg, u32 _len)
{
	assert (_wbuf);
	assert (_req);

	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, _rcode);
	if (_msg && (_len > 0))
		net_wbuf_add_dup (_wbuf, _msg, _len);
	iproto_fixup (_wbuf, (struct iproto*)reply);
	return reply;
}

struct iproto_retcode*
iproto_error (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _msg)
{
	assert (_wbuf);
	assert (_req);

	return iproto_nerror (_wbuf, _req, _rcode, _msg, strlen (_msg));
}

struct iproto_retcode*
iproto_error_fmt (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _fmt, ...)
{
	static char msg[1024];

	//
	// В данном месте обрезаем сообщение, а не пытаемся отправить его полностью
	// так как это приведёт к сложному коду и управлению памятью ради отправки
	// большого сообщения об ошибке при том, что большое сообщение - это само
	// по себе ошибка в данном случае
	//
	va_list ap;
	va_start (ap, _fmt);
	int len = vsnprintf (msg, sizeof (msg), _fmt, ap);
	if (len < 0)
		len = 0;
	if (len > ((int)sizeof (msg) - 1))
		len = ((int)sizeof (msg) - 1);
	va_end (ap);

	return iproto_nerror (_wbuf, _req, _rcode, msg, len);
}

struct iproto_future*
iproto_future_new ()
{
	struct iproto_future* f = salloc_cache_alloc (&g_iproto_future_cache);
	bzero (f, sizeof (*f));

	return f;
}

void
iproto_future_free (struct iproto_future* _f)
{
	assert (_f);
	assert (!_f->link.tqe_prev);
	assert (!_f->link_waiting.le_prev);

	salloc_cache_free (&g_iproto_future_cache, _f);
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

void
iproto_shards_translate_init (struct iproto_shard_translate_t* _ctx)
{
	assert (_ctx);

	//
	// Сбрасываем таблицы трансляции в начальное состояние
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
		_ctx[i].to = _ctx[i].from = i;
}

/**
 * @brief Тип объекта
 */
#define IPROTO_SHARDS_TRANSLATE 1

struct iproto_shard_translate_t*
iproto_shards_translate_new ()
{
	struct tnt_object* o = object_alloc (IPROTO_SHARDS_TRANSLATE, 1/*USE REF CNT*/,
										 MAX_SHARDS*sizeof (struct iproto_shard_translate_t));
	struct iproto_shard_translate_t* ctx = (struct iproto_shard_translate_t*)o->data;
	iproto_shards_translate_retain (ctx);
	iproto_shards_translate_init (ctx);
	return ctx;
}

void
iproto_shards_translate_retain (const struct iproto_shard_translate_t* _ctx)
{
	if (_ctx)
	{
		struct tnt_object* o = container_of ((void*)_ctx, struct tnt_object, data);
		object_incr_ref (o);
	}
}

void
iproto_shards_translate_release (const struct iproto_shard_translate_t* _ctx)
{
	if (_ctx)
	{
		struct tnt_object* o = container_of ((void*)_ctx, struct tnt_object, data);
		object_decr_ref (o);
	}
}

u16
iproto_shard_to (u16 _sid, const struct iproto_shard_translate_t* _ctx)
{
	if (_sid < MAX_SHARDS)
	{
		if (_ctx)
			return _ctx[_sid].to;
		return g_iproto_shards_translate[_sid].to;
	}

	return _sid;
}

u16
iproto_shard_from (u16 _sid, const struct iproto_shard_translate_t* _ctx)
{
	if (_sid < MAX_SHARDS)
	{
		if (_ctx)
			return _ctx[_sid].from;
		return g_iproto_shards_translate[_sid].from;
	}

	return _sid;
}

/**
 * @brief Проверка новой конфигурации
 */
static int
iproto_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	int errors = 0;

	//
	// Проверяем корректность задания quorum_replies_timeout
	//
	if (_new->quorum_replies_timeout < (MAX (_new->all_replies_timeout, 0) + BACKEND_MINTIME))
	{
		say_error ("%s: quorum_replies_timeout must be not less than %f", __func__,
				   (MAX (_new->all_replies_timeout, 0) + BACKEND_MINTIME));
		++errors;
	}

	//
	// Проверяем корректность задания reply_timeout
	//
	if (_new->reply_timeout < (1.5*_new->quorum_replies_timeout))
	{
		say_error ("%s: reply_timeout must be not less than 1.5*quorum_replies_timeout",
				   __func__);
		++errors;
	}

	//
	// Проверяем ограничение на размер iproto-сообщений
	//
	if (_new->iproto_size_limit < 4096)
	{
		say_error ("%s: iproto size limit can't be less than %d", __func__, 4096);
		++errors;
	}

	//
	// Проверяем несогласованность конфигурации
	//
	if (_new->iproto_size_limit > _new->input_high_watermark)
		say_warn ("%s: iproto_size_limit (%d) is greater than input_high_watermark (%d)",
				  __func__, _new->iproto_size_limit, _new->input_high_watermark);

#ifdef CFG_shards_translate
	//
	// Проверяем корректность таблицы трансляции шардов
	//
	for (struct octopus_cfg_shards_translate** p = _new->shards_translate; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		i32 sid_from = (*p)->from;
		i32 sid_to   = (*p)->to;

		if ((sid_from < 0) || (sid_from >= MAX_SHARDS))
		{
			say_error ("%s: shards_translate from:%i, it is out of range [0, %i]",
					   __func__, sid_from, MAX_SHARDS - 1);
			++errors;
			continue;
		}

		if ((sid_to < 0) || (sid_to >= MAX_SHARDS))
		{
			say_error ("%s: shards_translate to:%i, it is out of range [0, %i]",
					   __func__, sid_from, MAX_SHARDS - 1);
			++errors;
			continue;
		}

		//
		// Проверяем, что нет повторных вхождений идентификаторов шардов
		//
		for (struct octopus_cfg_shards_translate** pp = p + 1; pp && *pp; ++pp)
		{
			if (!CNF_STRUCT_DEFINED (*pp))
				continue;

			if (sid_from == (*pp)->from)
			{
				say_error ("%s: shards_translate from shard:%i is duplicated", __func__, sid_from);
				++errors;
				break;
			}

			if (sid_to == (*pp)->to)
			{
				say_error ("%s: shards_translate to shard:%i is duplicated", __func__, sid_to);
				++errors;
				break;
			}
		}
	}
#endif

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Инициализация глобальной таблицы трансляции идентификаторов шардов
 */
static void
iproto_g_shards_translate_init (struct octopus_cfg* _cfg)
{
	iproto_shards_translate_init (g_iproto_shards_translate);

#ifdef CFG_shards_translate
	//
	// Инициализируем таблицы трансляции по конфигурации
	//
	for (struct octopus_cfg_shards_translate** p = _cfg->shards_translate; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		g_iproto_shards_translate[(*p)->from].to   = (*p)->to;
		g_iproto_shards_translate[(*p)->to  ].from = (*p)->from;
	}
#endif
}

/**
 * @brief Перезагрузка конфигурации
 *
 * При вызове данной функции в качестве глобальной конфигурации уже
 * установлена новая конфигурация, но всё равно лучше пользоваться
 * переданным в параметре указателем.
 *
 * @see octopus.m:reload_cfg
 */
static void
iproto_config_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Инициализация и загрузка таблицы трансляции идентификаторов шардов
	//
	iproto_g_shards_translate_init (_new);
}

/**
 * @brief Инициализация модуля
 *
 * Используем динамическую инициализацию, чтобы не распределять кэш тогда,
 * когда это не нужно.
 */
static void
iproto_module_init (void)
{
	salloc_cache_init (&g_iproto_future_cache, sizeof (struct iproto_future),
						SALLOC_ARENA_GROW, "iproto/future");

	//
	// Инициализация и загрузка таблицы трансляции идентификаторов шардов
	//
	iproto_g_shards_translate_init (&cfg);
}

static struct tnt_module g_iproto_module =
{
	.name          = "iproto",
	.init          = iproto_module_init,
	.check_config  = iproto_config_check,
	.reload_config = iproto_config_reload,
};

register_module (g_iproto_module)
register_source ()
