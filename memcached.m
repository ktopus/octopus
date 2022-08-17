/**
 * @file
 * @brief Модуль реализации объекта состояния Memcached
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <stat.h>
#include <sysexits.h>
#include <salloc.h>

#include <iproto.h>
#include <util.h>
#include <fiber.h>
#include <index.h>
#include <say.h>
#include <pickle.h>

#import <octopus.h>

#import <log_io_recovery.h>

#import "memcached.h"

#include "memcached_version.h"

/**
 * @brief Команды модификации данных для записи в журнал
 */
enum MC_Tag
{
	/**
	 * @brief Запись в снапшоте/журнале о добавлении/замене объектов
	 *
	 * В качестве параметра выступает список объектов в формате MC_Object.
	 */
	MC_ADD_OR_REPLACE = user_tag,

	/**
	 * @brief Запись в журнале об удалении объектов
	 *
	 * В качестве параметра выступает список ключей объектов, где каждый
	 * ключ завершается символом '\0'.
	 */
	MC_ERASE,

	/**
	 * @brief Запись в журнале о сбросе exptime всех объектов в 1, что
	 *        приведёт к их удалению при выполнении процедуры удаления
	 *        устаревших записей (memcached_expire)
	 *
	 * Введена специальная запись, так как писать в журнал команду удаления
	 * всех объектов даже в виде ключей может быть очень накладно и не всегда
	 * возможно. Поэтому записываем короткую команду. С учётом того, что
	 * функции удаления устаревших записей у нас работают независимо друг
	 * от друга на каждом инстансе (по тем же соображениям, чтобы не писать
	 * большие команды удаления устаревших записей в журнал), то данная
	 * реализация приведёт к более-менее идентичным результатам на всех
	 * инстансах.
	 */
	MC_FLUSH_ALL
};

/**
 * @brief Код объекта, заворачиваемого в структуру tnt_object
 */
enum MC_ObjectType
{
	MC_OBJECT = 1
};

/**
 * @brief Коды сообщений @a iproto для реализации протокола Memcached
 *
 * Команд GET и GAT нет, так как в ответе всегда выдаётся идентификатор
 * версии объекта.
 */
#define MEMCACHED_CODE(_)       \
	_(MEMCACHED_SET, 512) \
	_(MEMCACHED_ADD, 514) \
	_(MEMCACHED_REPLACE, 515) \
	_(MEMCACHED_APPEND, 516) \
	_(MEMCACHED_PREPEND, 517) \
	_(MEMCACHED_CAS, 518) \
	_(MEMCACHED_GETS, 519) \
	_(MEMCACHED_DEL, 520) \
	_(MEMCACHED_INCR, 521) \
	_(MEMCACHED_DECR, 522) \
	_(MEMCACHED_TOUCH, 523) \
	_(MEMCACHED_GATS, 524)

enum memcached_msg_code ENUM_INITIALIZER(MEMCACHED_CODE);

/**
 * @brief Ключ/значение с дополнительными параметрами для хранения в memcached
 *
 * Все данные хранятся в непрерывной области памяти с максимально возможной
 * упаковкой
 */
struct MC_Object
{
	/**
	 * @brief Время, после которого значение можно удалить
	 */
	u32 exptime;

	/**
	 * @brief Флаги, связанные со значением
	 */
	u32 flags;

	/**
	 * @brief Версия объекта
	 *
	 * Версия объекта начинается с 1 при его создании и увеличивается на 1
	 * при каждой модификации. Данная версия возврашается в командах GETS и
	 * GATS и используется в команде (C)heck (A)nd (S)et для контроля того,
	 * что с момента получения значения объекта клиентом по команде GETS/GATS
	 * никто значение данного объекта не модифицировал.
	 *
	 * @note Тип u64 великоват для такого значения, однако раньше использовался
	 *       глобальный счётчик версий на все объекты и тогда это было разумно.
	 *       Я же просто оставил предыдущий тип для совместимости данных.
	 */
	u64 cas;

	/**
	 * @brief Длина ключа объекта (вместе с завершающим '\0')
	 */
	u16 klen;

	/**
	 * @brief Длина суффикса объекта
	 *
	 * Суффикс представляет собой преформатированную строку для вывода в
	 * команде get. Сделано для ускорения ответа сервера на эту, наиболее
	 * часто использумую, команду. Суффикс включает в себя завершающие
	 * символы '\r''\n'
	 */
	u16 slen;

	/**
	 * @brief Размер значения
	 */
	u32 vlen;

	/**
	 * @brief Начало данных
	 *
	 * Данные представляют собой непрерывную область памяти в формате:
	 *    {key'\0'}{suffix'\r''\n'}{value}
	 */
	char data[0];
} __attribute__((packed));

/**
 * @brief Структура и переменная для хранения статистики
 */
static struct MC_Stats
{
	u64 total_items;
	u32 curr_connections;
	u32 total_connections;
	u64 cmd_get;
	u64 cmd_set;
	u64 get_hits;
	u64 get_misses;
	u64 evictions;
	u64 bytes_read;
	u64 bytes_written;
} g_mc_stats = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0};

/**
 * @brief Контекст управления памятью
 */
static struct netmsg_pool_ctx g_mc_ctx;

/**
 * @brief IProto-сервисы, которые нужны для взаимодействия внутренних
 *        служб octopus
 */
static struct iproto_service g_memcached_service;

/**
 * @brief Имя данного модуля
 */
static const char g_memcached_module_name[] = "Memcached";

/**
 * @brief Признак использования Garbage Collector при управлении памятью
 */
#define MC_USE_GC 1

/**
 * @brief Получить указатель на структуру MC_Object из структуры tnt_object
 */
static inline struct MC_Object*
mc_o_get (struct tnt_object* _o)
{
	assert (_o->type == MC_OBJECT);

	return (struct MC_Object*)_o->data;
}

/**
 * @brief Обшая длина объекта MC_Object вместе со всеми данными
 */
static inline int
mc_o_len (const struct MC_Object* _m)
{
	return sizeof (*_m) + _m->klen + _m->slen + _m->vlen;
}

/**
 * @brief Ключ (завершается '\0', так что можно использовать стандартные функции)
 */
static inline const char*
mc_o_key (const struct MC_Object* _m)
{
	return _m->data;
}

/**
 * @brief Суффикс (завершается '\r''\n', но лучше использовать slen)
 */
static inline const char*
mc_o_sfx (const struct MC_Object* _m)
{
	return _m->data + _m->klen;
}

/**
 * @brief Значение (ничем не завершается, необходимо использовать vlen)
 */
static inline const char*
mc_o_val (const struct MC_Object* _m)
{
	return _m->data + _m->klen + _m->slen;
}

/**
 * @brief Время жизни значения
 */
static inline bool
mc_o_expired (struct tnt_object* _o)
{
	if (cfg.memcached_no_expire)
		return false;

	struct MC_Object* m = mc_o_get (_o);

	return (m->exptime == 0) ? false : m->exptime < ev_now ();
}

/**
 * @brief Невалидность значения
 */
static inline bool
mc_o_missing (struct tnt_object* _o)
{
	return !_o || object_ghost (_o) || mc_o_expired (_o);
}

/**
 * @brief Упаковка параметров во вновь созданную структуру tnt_object{MC_Object}
 *
 * Объекты с распределением MC_USE_GC должны освобождаться только с использованием
 * object_decr_ref
 */
static struct tnt_object*
mc_o_new (const char* _key, u32 _exptime, u32 _flags, u32 _vlen, const char* _value, u64 _cas)
{
	char suffix[43] = {0};
	snprintf (suffix, sizeof (suffix) - 1, " %"PRIu32" %"PRIu32"\r\n", _flags, _vlen);

	int klen = strlen (_key) + 1;
	int slen = strlen (suffix);

	struct tnt_object* o = object_alloc (MC_OBJECT, MC_USE_GC, sizeof (struct MC_Object) + klen + slen + _vlen);

	struct MC_Object* m = mc_o_get (o);
	m->exptime = _exptime;
	m->flags   = _flags;
	m->cas     = _cas;
	m->klen    = klen;
	m->slen    = slen;
	m->vlen    = _vlen;

	memcpy (m->data, _key, klen);
	memcpy (m->data + klen, suffix, slen);
	memcpy (m->data + klen + slen, _value, _vlen);

	return o;
}

/**
 * @brief Проверка, является ли заданная строка беззнаковым целым числом
 */
static bool
memcached_is_numeric (const char* _field, u32 _flen)
{
	for (int i = 0; i < _flen; ++i)
	{
		if ((_field[i] < '0') || ('9' < _field[i]))
			return false;
	}

	return true;
}

/**
 * @brief Получить указатель на первый ключ в списке
 *
 * Каждый ключ завершается символом '\0', после возврата указатель @a _k указывает
 * на память за символом '\0' возвращённого ключа. Данная функция модифицирует как
 * параметр @a _k, так и память, на которую он указывает
 */
static char*
memcached_next_key (char** _k)
{
	char* r = *_k;
	char* p;
	char* s;

	if (!r)
		return NULL;

	//
	// Ищем первый пробельный символ
	//
	for (p = r; (*p != ' ') && (*p != '\r') && (*p != '\n'); ++p)
		;

	//
	// Начало анализируемой строки
	//
	s = p;

	//
	// Проматываем все пробелы
	//
	while (*p == ' ')
		++p;

	//
	// Если это не конец строки
	//
	if ((*p != '\r') && (*p != '\n'))
		*_k = p;
	else
		*_k = NULL;

	*s = '\0';

	return r;
}

/**
 * @brief Вывод записи в индексе в текстовом виде
 */
static void
memcached_printData (struct tbuf* _out, u16 _tag, struct tbuf* _op)
{
	switch(_tag)
	{
		case MC_ADD_OR_REPLACE|TAG_SNAP:
		case MC_ADD_OR_REPLACE|TAG_WLOG:
		{
			struct MC_Object* m = read_bytes (_op, sizeof (struct MC_Object));
			const char*       k = read_bytes (_op, m->klen);
			(void)read_bytes (_op, m->slen);
			const char*       v = read_bytes (_op, m->vlen);

			tbuf_printf (_out, "ADD_OR_REPLACE %u %s %.*s", m->exptime, k, (int)m->vlen, v);
			break;
		}

		case MC_ERASE:
			tbuf_printf (_out, "ERASE");
			while (tbuf_len (_op) > 0)
				tbuf_printf (_out, " %s", (const char*)read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		default:
			tbuf_printf (_out, "!!!UNKNOWN!!!");
			return;
	}
}

static struct index_node*
memcached_dtor (struct tnt_object* _o, struct index_node* _n, void* _arg __attribute__((unused)))
{
	_n->obj     = _o;
	_n->key.ptr = mc_o_get (_o)->data;

	return _n;
}

/**
 * @brief Имя загруженного файла конфигурации
 */
static inline const char*
cfgFileName ()
{
	return (cfg_filename_fullpath) ? cfg_filename_fullpath : cfg_filename;
}

u64
memcached_natoq (const char* _start, const char* _end)
{
	u64 num = 0;
	while (_start < _end)
		num = num*10 + (*_start++ - '0');
	return num;
}

void
memcached_paramInit (struct MC_Params* _params)
{
	assert (_params);

	_params->keys     = NULL;
	_params->noreply  = false;
	_params->value    = 0;
	_params->flags    = 0;
	_params->exptime  = 0;
	_params->delay    = 0;
	_params->bytes    = 0;
	_params->data     = NULL;
}

void
memcached_protoError (struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	say_warn ("%s, memcached proto error", __func__);
	MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "ERROR\r\n");
	g_mc_stats.bytes_written += 7;
}

void
memcached_statsAddRead (u64 _bytes)
{
	g_mc_stats.bytes_read += _bytes;
}

@implementation Memcached
/**
 * @brief Нить для сброса exptime для всех объектов так, чтобы они
 *        были гарантировано удалены в memcached_exptime
 *
 * Поскольку мы с объектами ничего не делаем, а только меняем параметр,
 * то блокировать их не надо.
 */
static void
memcached_exptime_reset (va_list _ap)
{
	Memcached* self = va_arg (_ap, Memcached*);

	ev_tstamp deadline = va_arg (_ap, ev_tstamp);
	if (deadline > ev_now ())
		fiber_sleep (deadline - ev_now ());

	u32 slots = [self->m_index slots];
	for (u32 i = 0; i < slots; ++i)
	{
		struct tnt_object* obj = [self->m_index get:i];
		if (!mc_o_missing (obj))
			mc_o_get (obj)->exptime = 1;
	}
}

/**
 * @brief Сохранение данных в кэше без записи в журнал и без блокировок
 *
 * Используется при восстановлении данных из журнала и/или снапшота
 */
static void
memcached_addOrReplaceOnly (Memcached* _self, const char* _key, u32 _exptime, u32 _flags, u32 _vlen, const char* _value, u64 _cas)
{
	assert (_self);

	struct tnt_object* o = mc_o_new (_key, _exptime, _flags, _vlen, _value, _cas);
	object_incr_ref (o);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [_self->m_index find:_key];
	if (oo)
	{
		if (oo->flags&(LOCKED|YIELD))
			panic ("%s: object with key %s is locked", __func__, _key);

		//
		// Проверка версии объекта
		//
		if ((!oo && (mc_o_get (o)->cas != 1)) || (oo && ((mc_o_get (oo)->cas + 1) != mc_o_get (o)->cas)))
			panic ("%s: object with key %s gap found %"PRIu64" -> %"PRIu64, __func__, _key, oo ? mc_o_get (oo)->cas : 0, mc_o_get (o)->cas);

		//
		// Добавляем или заменяем объект в кэше
		//
		[_self->m_index replace:o];

		//
		// Удаляем предыдущую версию объекта
		//
		object_decr_ref (oo);
	}
}

/**
 * @brief Удаление данных из кэша без записи в журнал и без блокировок
 *
 * Используется при восстановлении данных из журнала и/или снапшота.
 */
static void
memcached_eraseOnly (Memcached* _self, const char* _key)
{
	assert (_self);

	struct tnt_object* oo = [_self->m_index find:_key];
	if (!oo || (oo->flags&(LOCKED|YIELD)))
		panic ("%s: can't find object with key %s or it is locked", __func__, _key);

	[_self->m_index remove:oo];
	object_decr_ref (oo);
}

/**
 * @brief Восстановление данных из журнала и/или снапшота
 *
 * Используется при восстановлении данных из журнала и/или снапшота
 * сохранённых старой версией сервера
 */
static void
memcached_addOrReplaceTBUF (Memcached* _self, struct tbuf* _op)
{
	assert (_self);

	int   klen = read_varint32 (_op);
	char* key  = read_bytes (_op, klen);

	int meta_len = read_varint32 (_op);
	assert (meta_len == 16);

	u32 exptime = read_u32 (_op);
	u32 flags   = read_u32 (_op);
	u64 cas     = read_u64 (_op);

	int slen = read_varint32 (_op);
	read_bytes (_op, slen);

	int   vlen  = read_varint32 (_op);
	char* value = read_bytes (_op, vlen);

	memcached_addOrReplaceOnly (_self, key, exptime, flags, vlen, value, cas);
}

/**
 * @brief Восстановление данных из журнала и/или снапшота
 *
 * Используется при восстановлении данных из журнала и/или снапшота
 * сохранённых старой версией сервера
 */
static void
memcached_eraseTBUF (Memcached* _self, struct tbuf* _op)
{
	assert (_self);

	int klen = read_varint32 (_op);
	if (klen < 1024)
	{
		char key[klen + 1];
		memcpy (key, _op->ptr, klen);
		key[klen] = '\0';

		memcached_eraseOnly (_self, key);
	}
	else
	{
		char* key = palloc (fiber->pool, klen + 1);
		memcpy (key, _op->ptr, klen);
		key[klen] = '\0';

		memcached_eraseOnly (_self, key);
	}
}

/**
 * @brief Добавить или обновить объект в кэше с записью информации в журнал
 *        с блокировками объектов от параллельной модификации и выбросом
 *        исключения
 */
static int
memcached_addOrReplace (Memcached* _self, struct tnt_object* _oo, const char* _key, u32 _exptime, u32 _flags, u32 _vlen, const char* _value)
{
	assert (_self);
	assert (_key);
	assert (!_oo || (strcmp (mc_o_get (_oo)->data, _key) == 0));

	struct tnt_object* o = NULL;
	@try
	{
		//
		// В реплику ничего не добавляем и не меняем
		//
		if ([[_self shard] role] != SHARD_ROLE_LEADER)
			iproto_raise (ERR_CODE_NONMASTER, "not leader");

		//
		// Ищём в кэше объект с тем же ключём и если нашли, то блокируем
		// объект в кэше, чтобы он не мог быть удалён или изменён в
		// параллельных соединениях
		//
		// Если объект был заблокирован, то будет выброшено исключение и
		// мы дадим пользователю отказ в изменении объекта. С точки зрения
		// производительности это лучше, чем пытаться заблокировать шард
		// целиком на запись, чтобы гарантировать, что мы сможем выполнить
		// команду, так как здесь блокировка идёт на уровне одного объекта
		// а не всего шарда. Клиенты в memcache скорее всего будут работать
		// с разными объектами
		//
		if (_oo)
			object_lock (_oo);

		//
		// Создаём объект для сохранения в кэше
		//
		o = mc_o_new (_key, _exptime, _flags, _vlen, _value, (_oo ? mc_o_get (_oo)->cas : 0) + 1);
		object_incr_ref (o);

		//
		// Пишем данные о добавляемом объекте в лог
		//
		{
			struct MC_Object* m = mc_o_get (o);
			if ([[_self shard] submit:MC_ADD_OR_REPLACE|TAG_WLOG len:mc_o_len (m) data:m] == 0)
			{
				//
				// Если объект в кэше был заблокирован, то разблокируем его
				//
				if (_oo)
					object_unlock (_oo);

				//
				// Выбрасываем исключение о невозможности записи в журнал
				//
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't write WLOG record");
			}
		}

		//
		// Добавляем объект в кэш (блокировать его нет необходимости, так как
		// далее по коду он не используется и другие соединения могут его
		// модифицировать как угодно)
		//
		[_self->m_index replace:o];

		//
		// Если в кэше был объект с тем же ключом, то разблокируем его и
		// удаляем (в принципе разблокировка не нужна, так как объект уже
		// в кэше не находится и он в любом случае будет удалён. Но всё
		// равно для чистоты кода разблокируем)
		//
		if (_oo)
		{
			object_unlock (_oo);
			object_decr_ref (_oo);
		}
	}
	@catch (id e)
	{
		if (o)
			object_decr_ref (o);
		@throw e;
	}

	++g_mc_stats.cmd_set;
	if (!_oo)
		++g_mc_stats.total_items;
	return 1;
}

/**
 * @brief Удалить объект из кэша с записью информации в журнал с блокировками
 *        объекта от параллельной модификации
 *
 * Если хотя бы один объект не удалось заблокировать, то ни один объект удалён
 * не будет.
 */
static int
memcached_erase (Memcached* _self, struct tnt_object* _oos[], int _n)
{
	assert (_self);
	assert (_oos);
	assert (_n > 0);

	//
	// Число заблокированных объектов
	//
	int i = 0;
	@try
	{
		//
		// Из реплики ничего не удаляем
		//
		if ([[_self shard] role] != SHARD_ROLE_LEADER)
			iproto_raise (ERR_CODE_NONMASTER, "not leader");

		//
		// Пытаемся захватить блокировки для всех объектов
		//
		for (; i < _n; ++i)
			object_lock (_oos[i]);

		//
		// Пишем в буфер ключи всех объектов для записи информации в журнал
		//
		struct tbuf buf = TBUF (NULL, 0, fiber->pool);
		for (int j = 0; j < i; ++j)
		{
			struct MC_Object* m = mc_o_get (_oos[j]);
			tbuf_append (&buf, mc_o_key (m), m->klen);
		}

		//
		// Если данные об удаляемых объектах не удалось записать в журнал, то сбрасываем
		// число реально удалённых объектов
		//
		if ([[_self shard] submit:MC_ERASE|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit to wlog");

		//
		// Для всех удалённых объектов
		//
		for (int j = 0; j < i; ++j)
		{
			//
			// Удаляем объекты из кэша
			//
			[_self->m_index remove:_oos[j]];

			//
			// ... и из памяти
			//
			object_unlock (_oos[j]);
			object_decr_ref (_oos[j]);
		}
	}
	@catch (IProtoError* e)
	{
		for (int j = 0; j < i; ++j)
			object_unlock (_oos[j]);
		@throw e;
	}

	//
	// Число реально удалённых объектов
	//
	g_mc_stats.total_items -= i;
	return i;
}

/**
 * @brief Добавить или обновить объект в кэше
 */
static int
memcached_addOrReplaceNoThrow (Memcached* _self, struct tnt_object* _oo, const char* _key, u32 _exptime, u32 _flags, u32 _vlen, const char* _value)
{
	assert (_self);

	@try
	{
		return memcached_addOrReplace (_self, _oo, _key, _exptime, _flags, _vlen, _value);
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];
	}

	return 0;
}

/**
 * @brief Удалить объект из кэша
 */
static int
memcached_eraseNoThrow (Memcached* _self, struct tnt_object* _oos[], int _n)
{
	assert (_self);
	assert (_oos);
	assert (_n > 0);

	@try
	{
		return memcached_erase (_self, _oos, _n);
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];
	}

	return 0;
}

/**
 * @brief Запуск команды сброса exptime для всех объектов с записью
 *        в журнал
 */
void
memcached_flushAll (Memcached* _self, i32 _delay)
{
	ev_tstamp deadline = ev_now () + (ev_tstamp)_delay;

	//
	// В реплику ничего не добавляем и не меняем
	//
	if ([[_self shard] role] != SHARD_ROLE_LEADER)
		iproto_raise (ERR_CODE_NONMASTER, "not leader");

	if ([[_self shard] submit:MC_FLUSH_ALL|TAG_WLOG len:sizeof (deadline) data:&deadline] == 0)
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit to wlog");
}

/**
 * @brief Добавить или обновить объект в кэше с проверкой размера
 *        данных и выводом сообщения
 */
static void
memcached_addOrReplaceCommon (Memcached* _self, struct tnt_object* _oo, const char* _key, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_self);

	//
	// В идеале эту проверку надо бы поместить в парсер, чтобы не грузить
	// через сеть заведомо слишком большие объекты, однако поскольку клиент
	// может сначала пытаться всё пропихнуть на сервер и только потом
	// анализировать его ответы, то проверку выполняем здесь после полного
	// получения данных от клиента
	//
	if (_params->bytes > (1 << 20))
	{
		say_debug ("%s, object too large %u", __func__, _params->bytes);
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR object too large for cache\r\n");
		return;
	}

	if (memcached_addOrReplaceNoThrow (_self, _oo, _key, _params->exptime, _params->flags, _params->bytes, _params->data) > 0)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "STORED\r\n");
	}
	else
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
	}
}

void
memcached_set (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	const char* key = memcached_next_key (&_params->keys);

	memcached_addOrReplaceCommon (_self, [_self->m_index find:key], key, _params, _wbuf);
}

void
memcached_add (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (!mc_o_missing (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	else
		memcached_addOrReplaceCommon (_self, oo, key, _params, _wbuf);
}

void
memcached_replace (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	else
		memcached_addOrReplaceCommon (_self, oo, key, _params, _wbuf);
}

void
memcached_cas (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
	else if (mc_o_get (oo)->cas != _params->value)
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "EXISTS\r\n");
	else
		memcached_addOrReplaceCommon (_self, oo, key, _params, _wbuf);
}

void
memcached_append (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, bool _back)
{
	char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	}
	else
	{
		struct MC_Object* m = mc_o_get (oo);
		struct tbuf*      b = tbuf_alloc (fiber->pool);

		if (_back)
		{
			tbuf_append (b, mc_o_val (m), m->vlen);
			tbuf_append (b, _params->data, _params->bytes);
		}
		else
		{
			tbuf_append (b, _params->data, _params->bytes);
			tbuf_append (b, mc_o_val (m), m->vlen);
		}

		_params->bytes += m->vlen;
		_params->data   = (char*)b->ptr;

		memcached_addOrReplaceCommon (_self, oo, key, _params, _wbuf);
	}
}

void
memcached_inc (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, int _sign)
{
	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
	}
	else
	{
		struct MC_Object* m = mc_o_get (oo);

		if (memcached_is_numeric (mc_o_val (m), m->vlen))
		{
			u64 value = memcached_natoq (mc_o_val (m), mc_o_val (m) + m->vlen);

			if (_sign > 0)
			{
				value += _params->value;
			}
			else
			{
				if (_params->value > value)
					value = 0;
				else
					value -= _params->value;
			}

			struct tbuf* b = tbuf_alloc (fiber->pool);
			tbuf_printf (b, "%"PRIu64, value);

			if (memcached_addOrReplaceNoThrow (_self, oo, key, m->exptime, m->flags, tbuf_len(b), b->ptr))
			{
				if (!_params->noreply)
				{
					net_add_iov (_wbuf, b->ptr, tbuf_len (b));
					MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "\r\n");
				}
			}
			else
			{
				MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
			}
		}
		else
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "CLIENT_ERROR cannot increment or decrement non-numeric value\r\n");
		}
	}
}

void
memcached_delete (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
	}
	else
	{
		if (memcached_eraseNoThrow (_self, &oo, 1) > 0)
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "DELETED\r\n");
		else
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
	}
}

void
memcached_get (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas)
{
	++g_mc_stats.cmd_get;

	const char* key = NULL;
	while ((key = memcached_next_key (&_params->keys)))
	{
		struct tnt_object* o = [_self->m_index find:key];
		if (mc_o_missing (o))
		{
			++g_mc_stats.get_misses;
			continue;
		}

		++g_mc_stats.get_hits;

		struct MC_Object* m = mc_o_get (o);
		const char* suffix = mc_o_sfx (m);
		const char* value  = mc_o_val (m);

		if (_show_cas)
		{
			struct tbuf b = TBUF (NULL, 0, fiber->pool);
			tbuf_printf (&b, "VALUE %s %"PRIu32" %"PRIu32" %"PRIu64"\r\n", key, m->flags, m->vlen, m->cas);
			net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
			g_mc_stats.bytes_written += tbuf_len (&b);
		}
		else
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "VALUE ");
			net_add_iov (_wbuf, key, m->klen - 1);
			net_add_iov (_wbuf, suffix, m->slen);
		}

		//
		// Здесь будет захвачена ссылка на объект, которая будет отпущена,
		// когда вывод данных будет завершён
		//
		net_add_obj_iov (_wbuf, o, value, m->vlen);
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "\r\n");
		g_mc_stats.bytes_written += m->vlen + 2;
	}

	MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "END\r\n");
	g_mc_stats.bytes_written += 5;
}

void
memcached_touch (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_self);

	const char* key = memcached_next_key (&_params->keys);

	struct tnt_object* oo = [_self->m_index find:key];
	if (mc_o_missing (oo))
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
	}
	else
	{
		struct MC_Object* mc = mc_o_get (oo);
		if (memcached_addOrReplaceNoThrow (_self, oo, key, _params->exptime, mc->flags, mc->vlen, mc_o_val (mc)) > 0)
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "STORED\r\n");
		}
		else
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
		}
	}
}

void
memcached_flushAllNoThrow (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	@try
	{
		memcached_flushAll (_self, _params->delay);
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "OK\r\n");
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];

		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
	}
}

void
memcached_stats (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	(void)_params;

	u64 bytes_used, items;
	struct tbuf* out = tbuf_alloc (_wbuf->ctx->pool);

	slab_total_stat (&bytes_used, &items);

	tbuf_printf (out, "STAT config %s\r\n", cfgFileName ());
	tbuf_printf (out, "STAT pid %"PRIu32"\r\n", (u32)getpid ());
	tbuf_printf (out, "STAT uptime %"PRIu32"\r\n", (u32)tnt_uptime ());
	tbuf_printf (out, "STAT time %"PRIu32"\r\n", (u32)ev_now ());
	tbuf_printf (out, "STAT version %s\r\n", octopus_version ());
	tbuf_printf (out, "STAT pointer_size %zu\r\n", sizeof(void*)*8);
	tbuf_printf (out, "STAT curr_items %"PRIu64"\r\n", items);
	tbuf_printf (out, "STAT total_items %"PRIu64"\r\n", g_mc_stats.total_items);
	tbuf_printf (out, "STAT bytes %"PRIu64"\r\n", bytes_used);
	tbuf_printf (out, "STAT curr_connections %"PRIu32"\r\n", g_mc_stats.curr_connections);
	tbuf_printf (out, "STAT total_connections %"PRIu32"\r\n", g_mc_stats.total_connections);
	tbuf_printf (out, "STAT connection_structures %"PRIu32"\r\n", g_mc_stats.curr_connections); /* lie a bit */
	tbuf_printf (out, "STAT cmd_get %"PRIu64"\r\n", g_mc_stats.cmd_get);
	tbuf_printf (out, "STAT cmd_set %"PRIu64"\r\n", g_mc_stats.cmd_set);
	tbuf_printf (out, "STAT get_hits %"PRIu64"\r\n", g_mc_stats.get_hits);
	tbuf_printf (out, "STAT get_misses %"PRIu64"\r\n", g_mc_stats.get_misses);
	tbuf_printf (out, "STAT evictions %"PRIu64"\r\n", g_mc_stats.evictions);
	tbuf_printf (out, "STAT bytes_read %"PRIu64"\r\n", g_mc_stats.bytes_read);
	tbuf_printf (out, "STAT bytes_written %"PRIu64"\r\n", g_mc_stats.bytes_written);
	tbuf_printf (out, "STAT limit_maxbytes %"PRIu64"\r\n", (u64)(cfg.slab_alloc_arena * (1 << 30)));
	tbuf_printf (out, "STAT memcached_size %"PRIu32"\r\n", [_self->m_index size]);
	tbuf_printf (out, "STAT threads 1\r\n");
	tbuf_printf (out, "END\r\n");

	net_add_iov (_wbuf, out->ptr, tbuf_len (out));
	netmsg_pool_ctx_gc (_wbuf->ctx);
}

void
memcached_version (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	(void)_self;
	(void)_params;

	struct tbuf* out = tbuf_alloc (_wbuf->ctx->pool);
	tbuf_printf (out, "VERSION %s\r\n", octopus_version ());

	net_add_iov (_wbuf, out->ptr, tbuf_len (out));
	netmsg_pool_ctx_gc (_wbuf->ctx);
}

/**
 * @brief Нить обхода индекса для удаления устаревших записей
 *
 * Данная функция запускается при переходе объекта состояния в *VALID
 * и останавливается при переходе в любые другие состояния. Она очищает
 * не более чем cfg.memcached_expire_per_loop объектов за раз пытаясь
 * равномерно ходить по всему индексу.
 *
 * Данная нить запускается и на лидере и на фолловерах и удаляет
 * объекты только из индекса, без записи в журнал. Таким образом
 * нет задержки на приход записей с лидера на фолловеры и уменьшается
 * объём журнала. При этом могут наблюдаться некоторые расхождения
 * на фолловерах относительно лидера, однако поскольку все команды у
 * нас с проверкой наличия/отсутствия записей, то это на работу
 * инстансов не сильно влияет.
 */
static void
memcached_expire (va_list _ap)
{
	Memcached* self = va_arg (_ap, Memcached*);

	if (cfg.memcached_no_expire)
		return;

	self->m_expire = fiber;
	say_info ("%s, memcached expire fiber started", __func__);
	for (u32 i = 0;;)
	{
		assert (fiber != sched);

		//
		// Вычисляем временную задержку между итерациями
		//
		double delay = (double)cfg.memcached_expire_per_loop*cfg.memcached_expire_full_sweep/([self->m_index slots] + 1);
		if (delay > 1.0)
			delay = 1.0;

		//
		// Ждём заданное время или прерывания
		//
		ev_timer ws = { .coro = 1 };
		ev_timer_init (&ws, (void*)fiber, delay, 0.0);
		ev_timer_start (&ws);
		void* w = yield ();
		assert (!w || (w == &ws));
		ev_timer_stop (&ws);

		//
		// Если нас явно запросили о завершении
		//
		if (!w)
			break;

		say_debug ("%s, expire loop", __func__);
		//
		// Если мы обошли весь индекс, то снова начинаем с начала
		//
		if (i >= [self->m_index slots])
			i = 0;

		//
		// Обрабатываем новый участок индекса
		//
		for (int j = 0; (j < cfg.memcached_expire_per_loop) && (j < [self->m_index slots]); j++, i++)
		{
			struct tnt_object* o = [self->m_index get:i];
			if (!o)
				continue;

			if (!mc_o_expired (o))
				continue;

			//
			// Если объект заблокирован для модификации или его кто-то
			// ждёт, то пропускаем его, попробуем удалить в следующий
			// раз. Объекты "привидения" (GHOST) удаляем
			//
			if (o->flags&(LOCKED|YIELD))
				continue;

			memcached_eraseOnly (self, mc_o_key (mc_o_get (o)));
		}

		fiber_gc ();
	}

	self->m_expire = nil;
}

-(Memcached*)
init_with_shard:(id<Shard>)_shard
{
	[super init_with_shard:_shard];

	m_index       = [[CStringHash alloc] init:NULL dtor:NULL];
	m_index->dtor = memcached_dtor;

	return self;
}

-(const char*)
module
{
	return g_memcached_module_name;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	/*
	 * Для тэга MC_ADD_OR_REPLACE _op является объектом MC_Object
	 * Для тэга MC_ERASE _op является массивом ключей
	 */
	switch (_tag)
	{
		case shard_state|TAG_SYS:
			[super apply:_tag len:_len data:_data];

			if ([self state] == SHARD_STATE_VALID)
			{
				say_debug ("%s, set valid state of Memcached", __func__);
				if (!m_expire)
				{
					if (!fiber_create ("Memcached/expire", memcached_expire, self))
						panic ("%s: can't run Memcached/expire", __func__);
				}
			}
			else
			{
				say_debug ("%s, set state %"PRIi8" of Memcached", __func__, [self state]);
				if (m_expire)
					resume (m_expire, NULL);
			}
			break;

		case MC_ADD_OR_REPLACE|TAG_SNAP:
		case MC_ADD_OR_REPLACE|TAG_WLOG:
		{
			struct tbuf op = TBUF (_data, _len, NULL);
			while (tbuf_len (&op) > 0)
			{
				assert (tbuf_len (&op) > sizeof (struct MC_Object));
				struct MC_Object* m = read_bytes (&op, mc_o_len (_data));
				say_debug ("%s: ADD_OR_REPLACE %s", __func__, mc_o_key (m));

				memcached_addOrReplaceOnly (self, mc_o_key (m), m->exptime, m->flags, m->vlen, mc_o_val (m), m->cas);
			}
			break;
		}

		case MC_ERASE|TAG_WLOG:
		{
			struct tbuf op = TBUF (_data, _len, NULL);
			while (tbuf_len (&op) > 0)
			{
				const char* key = read_bytes (&op, strlen (op.ptr) + 1);
				say_debug ("%s, ERASE %s", __func__, key);

				memcached_eraseOnly (self, key);
			}
			break;
		}

		case MC_FLUSH_ALL|TAG_WLOG:
			assert (_len == sizeof (ev_tstamp));
			fiber_create ("memcached/exptime_reset", memcached_exptime_reset, self, *(ev_tstamp*)_data);
			break;

		//
		// compat with box emulation
		//
		case wlog_data|TAG_WLOG:
		{
			struct tbuf op = TBUF (_data, _len, NULL);

			u16 code = read_u16 (&op);
			read_u32 (&op); /* obj_space */

			switch (code)
			{
				case 13:
				{
					say_debug ("%s, ADD_OR_REPLACE(compat)", __func__);

					read_u32 (&op); /* flags */
					read_u32 (&op); /* cardinality */

					memcached_addOrReplaceTBUF (self, &op);
					break;
				}

				case 20:
				{
					say_debug ("%s, ERASE(compat)", __func__);

					read_u32 (&op); /* key cardinality */

					memcached_eraseTBUF (self, &op);
					break;
				}

				default:
					panic ("unknown operation:%"PRIu16, code);
					break;
			}

			assert (tbuf_len (&op) == 0);
			break;
		}

		case snap_data|TAG_SNAP:
		{
			struct tbuf op = TBUF (_data, _len, NULL);

			say_debug ("%s, SNAP(compat)", __func__);

			read_u32 (&op); /* obj_space */
			read_u32 (&op); /* cardinality */
			read_u32 (&op); /* data_size */

			memcached_addOrReplaceTBUF (self, &op);
			break;
		}

		default:
			break;
	}
}

-(void)
print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_out
{
	struct tbuf op = TBUF (_data, _len, NULL);

	memcached_printData (_out, _tag, &op);
}

-(int)
snapshot
{
	struct tnt_object* o = NULL;

	title ("dumper of pid %"PRIu32": dumping actions", getppid ());

	[m_index iterator_init];
	for (u64 i = 1; (o = [m_index iterator_next]); ++i)
	{
		struct MC_Object* m = mc_o_get (o);
		if ([[self shard] submit:MC_ADD_OR_REPLACE|TAG_SNAP len:mc_o_len (m) data:m] == 0)
			return -1;

		if (i%100000 == 0)
		{
			say_info ("%s, %.1fM rows written", __func__, i/1000000.0);
			title ("dumper of pid %"PRIu32": dumping actions (%.1fM  rows)", getppid (), i/1000000.0);
		}
	}

	return 0;
}

-(id)
free
{
	if (m_expire)
		resume (m_expire, NULL);

	[m_index free];

	return [super free];
}
@end

/**
 * @brief Основная нить взаимодействия с пользователем по протоколу
 *        memcached
 *
 * Нить работает пока пользователь явно не завершит взаимодействие или
 * не возникнет неустранимая проблема. Нить периодически отдаёт управление
 * на ожидании данных от пользователя или передаче ему ответов.
 */
static void
memcached_handler (va_list _ap)
{
	++g_mc_stats.total_connections;
	++g_mc_stats.curr_connections;

	int fd       = va_arg (_ap, int);
	u16 shard_id = va_arg (_ap, int);

	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, &g_mc_ctx);

	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (shard_id);
	if (!shard)
	{
		static const char NO_SHARD[] = "NO_SHARD\r\n";
		net_add_iov (&wbuf, NO_SHARD, sizeof (NO_SHARD) - 1);

		g_mc_stats.bytes_written += wbuf.bytes;
		fiber_writev (fd, &wbuf);
		return;
	}

	//
	// Захватываем шард, чтобы его не удалили в процессе работы
	//
	[shard retain];

	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);

	Memcached* memc = [shard executor];
	assert (memc);

	@try
	{
		for (;;)
		{
			int p;
			int r;
			int batch_count = 0;

			//
			// Ждём данные от пользователя
			//
			if (fiber_recv (fd, &rbuf) <= 0)
				return;

		dispatch:
			//
			// Перед выполнением команды проверяем состояние шарда
			//
			if ([memc state] != SHARD_STATE_VALID)
			{
				say_debug ("%s, shard in non valid state, closing connection", __func__);
				return;
			}

			//
			// Разбираем и выполняем команды из буфера
			//
			p = memcached_dispatch (memc, fd, &rbuf, &wbuf);
			if (p < 0)
			{
				say_debug ("%s, negative dispatch, closing connection", __func__);
				return;
			}

			//
			// Не удалось разобрать ни одной команды, переходим к ожиданию
			// данных от пользователя
			//
			if ((p == 0) && (batch_count == 0))
				continue;

			//
			// Команда успешно разобрана и успешно или не успешно, но выполнена
			//
			if (p == 1)
			{
				++batch_count;

				//
				// Осталось какое-то количество данных от пользователя и число
				// команд в пакете меньше 20
				//
				if ((tbuf_len (&rbuf) > 0) && (batch_count < 20))
					goto dispatch;
			}

			//
			// Если закончились команды или превышен лимит на количество выполненных
			// за раз команд то отправляем результат пользователю, а пока он отправляется
			// даём поработать другим нитям инстанса
			//
			g_mc_stats.bytes_written += wbuf.bytes;
			r = fiber_writev (fd, &wbuf);
			if (r < 0)
			{
				say_debug ("%s, flush_output failed, closing connection", __func__);
				return;
			}

			fiber_gc ();

			//
			// Если последняя команда была успешно выполнена и ещё не все данные
			// от пользователя разобраны, то продолжаем разбор входного буфера,
			// иначе ожидаем ввод пользователя
			//
			if ((p == 1) && (tbuf_len (&rbuf) > 0))
			{
				batch_count = 0;
				goto dispatch;
			}
		}
	}
	@catch (Error* e)
	{
		say_debug ("%s, got error %s", __func__, e->reason);
		[e release];
	}
	@finally
	{
		palloc_unregister_gc_root (fiber->pool, &rbuf);
		close (fd);

		--g_mc_stats.curr_connections;

		//
		// Отпускаем шард
		//
		[shard release];
	}
}

/**
 * @brief Принять входящее соединение по протоколу memcached
 */
static void
memcached_accept (int _fd, void* _data, struct tcp_server_state*)
{
	fiber_create ("memcached/handler", memcached_handler, _fd, *(int*)_data);
}

/**
 * @brief Завершение инициализации после загрузки локальных
 *        данных
 */
static void
memcached_finalize (struct iproto_service* _s)
{
	//
	// На первичном адресе инициализируем службы приёма и диспетчеризации
	// запросов по протоколу IProto
	//
	iproto_service (_s, cfg.primary_addr);
	_s->options = SERVICE_SHARDED;

	//
	// Регистрируем IProto-обработчики recovery
	//
	rcvr_services (_s);

	//
	// FIXME: зарегистрировать собственные IProto-обработчкики для команд
	//        сохранения/получения данных
	//
	// Получение данные - в режиме IPROTO_NONBLOCK, обновления данных -
	// в режиме IPROTO_ON_MASTER. Синхронизацию по записи сделать на
	// уровне отдельных записей, чтобы увеличить параллелизацию
	//
	// Запустить несколько iproto_worker, так как нити модификации данных
	// могут зависать на записи данных в журнал
	//
	// Это должны быть команды, аналогичные командам протокола memcached,
	// но работающие по протоколу iproto. Их достоинства:
	//     * скорость работы - за счёт отсутствия этапа разбора текста
	//       команд и запуска отдельных нитей на каждое входящее соединение
	//       даже для выполнения одной команды запроса данных;
	//     * параллельная работа с любыми шардами по одному соединению
	//     * автоматический роутинг команд модификации данных на лидер
	//       шарда
	//

	//
	// На вторичном адресе запускаем нить приёма запросов от клиентов
	// по протоколу memcached к нулевому шарду
	//
	// FIXME: в идеале эта нить должна ретранслировать запросы по протоколу
	//        memcached в запросы по протоколу IProto и передавать их для
	//        обработки в процедуру: process_request или что-то аналогично.
	//        Крайне желательно утилизировать те же iproto_worker, что и
	//        в протоколе IProto.
	//
	int shard_id = 0;
	if (!fiber_create ("memcached/acceptor", tcp_server, cfg.secondary_addr, memcached_accept, NULL, &shard_id))
		panic ("%s, can't start tcp_server on `%s'", __func__, cfg.secondary_addr);

	//
	// Разбираем конфигурацию и запускаем акцепторы на конкретных портах к
	// конкретны шардам
	//
	for (struct octopus_cfg_memcached** p = cfg.memcached; p && *p; ++p)
	{
		shard_id = (*p)->shard;

		if ((shard_id < 1) || (shard_id >= MAX_SHARDS))
			panic ("%s: can't accept requests to shard:%i", __func__, shard_id);

		if (!fiber_create ("memcached/acceptor", tcp_server, (*p)->addr, memcached_accept, NULL, &shard_id))
			panic ("%s, can't start tcp_server on `%s'", __func__, (*p)->addr);
	}

	say_info ("%s, memcached fully initialized", __func__);
}

/**
 * @brief Инициализация программы
 *
 * Выполняется, если memcached собирается первым модулем.
 */
static void
memcached_init ()
{
	say_info ("%s: start memcached initialization ...", __func__);

	//
	// Инициализируем контекст памяти, в котором будет работать
	// memcached
	//
	netmsg_pool_ctx_init (&g_mc_ctx, "stats_pool", 1024*1024);

	//
	// Запускаем модуль receiver, который обеспечивает загрузку и управление
	// локальными журналами и шардами
	//
	// Сейчас пока всегда запускаемся в режиме совместимости с версией 11,
	// так как у нас только один порт для приёма запросов от клиентов по
	// протоколу memcached и мы не можем развести их по разным шардам
	//
	// FIXME: в дальнейшем надо в конфигурации дать возможность распределять
	//        мемкэши, работающие на разных адресах, по шардам - в идеале
	//        придумать как можно привязывать порт к конфигурации, чтобы
	//        можно было его задавать как параметр при создании шардов
	//
	rcvr_run ((void*)memcached_finalize, &g_memcached_service);
}

/**
 * @brief Вывод в текстовом виде заданного файла журнала
 */
static int
memcached_cat (const char* _xlog)
{
	return read_log (_xlog, memcached_printData);
}

/**
 * @brief Вывод информации о сервисе
 */
static void
memcached_info (struct tbuf* _out, const char* _what)
{
	if (!_what)
	{
		tbuf_printf (_out, "info:" CRLF);
		tbuf_printf (_out, "  version: \"%s\"" CRLF, octopus_version ());
		tbuf_printf (_out, "  uptime: %i" CRLF, tnt_uptime ());
		tbuf_printf (_out, "  pid: %i" CRLF, getpid ());
		tbuf_printf (_out, "  config: \"%s\""CRLF, cfgFileName ());
	}
}

/**
 * @brief Создать блок управления состоянием для заданного
 *        шарда
 */
static id<Executor>
memcached_create (id<Shard> _shard)
{
	return [[Memcached alloc] init_with_shard:_shard];
}

static struct tnt_module memcached =
{
	.name    = g_memcached_module_name,
	.version = memcached_version_string,
	.init    = memcached_init,
	.cat     = memcached_cat,
	.info    = memcached_info,
	.create  = memcached_create
};

register_module (memcached)
register_source ()
