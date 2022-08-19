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
	MC_ADD_OR_REPLACE_TAG = user_tag,

	/**
	 * @brief Запись в журнале об удалении объектов
	 *
	 * В качестве параметра выступает список ключей объектов, где каждый
	 * ключ завершается символом '\0'.
	 */
	MC_ERASE_TAG,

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
	MC_FLUSH_ALL_TAG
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
 * Команд GET и GAT нет, так как в ответе всегда выдаётся версия объекта.
 */
#define MEMCACHED_CODE(_) \
	_(MEMCACHED_REQUEST_SET, 514) \
	_(MEMCACHED_REQUEST_ADD, 515) \
	_(MEMCACHED_REQUEST_REPLACE, 516) \
	_(MEMCACHED_REQUEST_CAS, 517) \
	_(MEMCACHED_REQUEST_APPEND, 518) \
	_(MEMCACHED_REQUEST_PREPEND, 519) \
	_(MEMCACHED_REQUEST_INCR, 520) \
	_(MEMCACHED_REQUEST_DECR, 521) \
	_(MEMCACHED_REQUEST_TOUCH, 522) \
	_(MEMCACHED_REQUEST_DEL, 523) \
	_(MEMCACHED_REQUEST_GETS, 524) \
	_(MEMCACHED_REQUEST_GATS, 525) \
	_(MEMCACHED_REQUEST_FLUSH_ALL, 526)

/**
 * @brief Генерация кодов сообщений
 */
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
	u64 version;

	/**
	 * @brief Длина ключа объекта (вместе с завершающим '\0')
	 */
	u16 klen;

	/**
	 * @brief Длина суффикса объекта
	 *
	 * Суффикс представляет собой преформатированную строку для вывода в
	 * командах GET/GETS/GAT/GATS. Сделано для ускорения ответа сервера на
	 * эти, наиболее часто используемые, команды. Суффикс не включает в себя
	 * завершающие символы '\r''\n'.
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
	 * @code
	 *    {key'\0'}{suffix}{value}.
	 * @endcode
	 *
	 * @a suffix и @a value не обязаны завершаться '\0'.
	 */
	char data[0];
} __attribute__((packed));

/**
 * @brief In Memory хранилище ключ/объект с возможностью восстановления состояния
 *        после перезапуска
 */
@interface Memcached : DefaultExecutor
	{
		/**
		 * @brief Индекс, в котором хранятся все данные
		 */
		CStringHash* m_index;

		/**
		 * @brief Нить для периодического обхода индекса и вычистки
		 *        устаревших данных
		 */
		Fiber* m_expire;
	}

	-(Memcached*) init_with_shard:(id<Shard>) _shard;

	/**
	 * @name Реализация интерфейса Executor
	 */
	/** @{*/
	-(const char*) module;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_buf;
	-(int) snapshot;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Структура и переменная для хранения статистики
 */
static struct MC_Stats
{
	/**
	 * @brief Текущее число обслуживаемых соединений
	 *
	 * Учитываются только соединения по протоколу Memcached.
	 */
	u32 curr_connections;

	/**
	 * @brief Текущее число обслуженных соединений
	 *
	 * Учитываются только соединения по протоколу Memcached.
	 */
	u32 total_connections;

	/**
	 * @brief Число команд получения объектов
	 */
	u64 cmd_get;

	/**
	 * @brief Число команд добавления/модификации объектов
	 */
	u64 cmd_set;

	/**
	 * @brief Число найденных ключей при выполнении команд
	 *        GET/GETS/GAT/GATS
	 */
	u64 get_hits;

	/**
	 * @brief Число не найденных ключей при выполнении команд
	 *        GET/GETS/GAT/GATS
	 */
	u64 get_misses;

	/**
	 * @brief Число объектов, удалённых до истечения времени жизни
	 *
	 * На данный момент не актуально, так как у нас пока нет удаления
	 * объектов по LRU.
	 */
	u64 evictions;

	/**
	 * @brief Объём полученных данных
	 */
	u64 bytes_read;

	/**
	 * @brief Объём отправленных данных
	 */
	u64 bytes_written;
} g_mc_stats = {0, 0, 0, 0, 0, 0, 0, 0, 0};

/**
 * @brief IProto-сервисы, которые нужны для взаимодействия внутренних
 *        служб octopus и команд управления Memcached по данному
 *        протоколу
 */
static struct iproto_service g_memcached_service;

/**
 * @brief Имя данного модуля
 */
static const char g_module_name[] = "Memcached";

/**
 * @brief Признак использования подсчёта ссылок при управлении памятью
 */
#define MC_USE_GC 1

/**
 * @brief Получить указатель на структуру MC_Object из структуры tnt_object
 */
static inline struct MC_Object*
mc_o_get (struct tnt_object* _o)
{
	assert (_o);
	assert (_o->type == MC_OBJECT);

	return (struct MC_Object*)_o->data;
}

/**
 * @brief Общая длина объекта MC_Object вместе со всеми данными
 *
 * Это именно длина объекта MC_Object без учёта данных для tnt_object.
 */
static inline int
mc_o_len (const struct MC_Object* _m)
{
	assert (_m);

	return sizeof (*_m) + _m->klen + _m->slen + _m->vlen;
}

/**
 * @brief Значение ключа (завершается '\0', так что можно использовать
 *        стандартные функции работы со строками)
 */
static inline const char*
mc_o_key (const struct MC_Object* _m)
{
	assert (_m);

	return _m->data;
}

/**
 * @brief Суффикс (ничем не завершается, необходимо использовать slen)
 */
static inline const char*
mc_o_sfx (const struct MC_Object* _m)
{
	assert (_m);

	return _m->data + _m->klen;
}

/**
 * @brief Значение (ничем не завершается, необходимо использовать vlen)
 */
static inline const char*
mc_o_val (const struct MC_Object* _m)
{
	assert (_m);

	return _m->data + _m->klen + _m->slen;
}

/**
 * @brief Является ли данный объект актуальным
 */
static inline bool
mc_o_expired (struct tnt_object* _o)
{
	assert (_o);

	if (cfg.memcached_no_expire)
		return false;

	struct MC_Object* m = mc_o_get (_o);

	return (m->exptime == 0) ? false : m->exptime < ev_now ();
}

/**
 * @brief Является ли данный объект "невалидным"
 *
 * Такие объекты не отдаются в командах GET/GETS/GAT/GATS и не учитываются
 * в командах модификации. При этом они могут присутствовать в индексах и
 * требуют блокировок при модификации на общих основаниях.
 */
static inline bool
mc_o_missed (struct tnt_object* _o)
{
	return !_o || object_ghost (_o) || mc_o_expired (_o);
}

/**
 * @brief Упаковка параметров во вновь созданную структуру tnt_object{MC_Object}
 *
 * Объекты с распределением MC_USE_GC должны освобождаться только с использованием
 * object_decr_ref. При создании объекта он сразу получает счётчик ссылок, равный
 * единице.
 */
static struct tnt_object*
mc_o_new (const char* _key, u32 _exptime, u32 _flags, u64 _version, u32 _vlen, const char* _value)
{
	char suffix[43] = {0};
	snprintf (suffix, sizeof (suffix) - 1, " %"PRIu32" %"PRIu32, _flags, _vlen);

	int klen = strlen (_key) + 1;
	int slen = strlen (suffix);

	struct tnt_object* o = object_alloc (MC_OBJECT, MC_USE_GC, sizeof (struct MC_Object) + klen + slen + _vlen);
	object_incr_ref (o);

	struct MC_Object* m = mc_o_get (o);
	m->exptime = _exptime;
	m->flags   = _flags;
	m->version = _version;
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
memcached_is_numeric (const char* _value, u32 _vlen)
{
	for (u32 i = 0; i < _vlen; ++i)
	{
		if ((_value[i] < '0') || ('9' < _value[i]))
			return false;
	}

	return true;
}

/**
 * @brief Длина строки ключей
 */
static int
keyslen (char* _k)
{
	int klen = 0;
	for (; (*_k != '\r') && (*_k != '\n'); ++_k, ++klen)
		;

	return klen;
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
 * @brief Вывод записи в буфере в текстовом виде
 */
static void
memcached_print (struct tbuf* _out, u16 _tag, struct tbuf* _op)
{
	switch(_tag)
	{
		case MC_ADD_OR_REPLACE_TAG|TAG_SNAP:
		case MC_ADD_OR_REPLACE_TAG|TAG_WLOG:
		{
			tbuf_printf (_out, "ADD_OR_REPLACE");
			while (tbuf_len (_op) > 0)
			{
				//
				// Заголовок объекта
				//
				struct MC_Object* m = read_bytes (_op, sizeof (struct MC_Object));
				//
				// Читаем ключ
				//
				const char* k = read_bytes (_op, m->klen);
				//
				// Пропускаем суффикс
				//
				(void)read_bytes (_op, m->slen);
				//
				// Читаем значение
				//
				const char* v = read_bytes (_op, m->vlen);

				tbuf_printf (_out, " [exp:%u key:%s value:%.*s]", m->exptime, k, (int)m->vlen, v);
			}
			break;
		}

		case MC_ERASE_TAG|TAG_WLOG:
			tbuf_printf (_out, "ERASE");
			while (tbuf_len (_op) > 0)
				tbuf_printf (_out, " key:%s", (const char*)read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		case MC_FLUSH_ALL_TAG|TAG_WLOG:
			tbuf_printf (_out, "FLUSH_ALL delay:%f", *(ev_tstamp*)read_bytes (_op, sizeof (ev_tstamp)));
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
memcached_parseError (const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	say_warn ("%s, memcached parse error", __func__);
	MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "ERROR\r\n");
}

void
memcached_statsAddRead (u64 _bytes)
{
	g_mc_stats.bytes_read += _bytes;
}

/**
 * @brief Получение указателя на объект состояния из сообщения с проверкой
 */
static Memcached*
memcached_getSelfBySID (u16 _sid)
{
	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "no such shard:%"PRIu16, _sid);

	//
	// Получаем указатель на объект состояния
	//
	id<Executor> self = [shard executor];

	//
	// Проверяем, что это действительно Memcached-шард
	//
	// Для C++ легко меняется на dynamic_cast<Memcached*>, поэтому оставляем
	//
	if (!self || ([(id)self class] != [Memcached class]))
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "not a Memcached shard:%"PRIu16, _sid);

	//
	// Проверяем статус
	//
	if ([self state] != SHARD_STATE_VALID)
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "shard:%"PRIu16" is not in calid state (%"PRIi8")", _sid, [self state]);

	return (Memcached*)self;
}

/**
 * @brief Получение указателя на объект состояния из сообщения с проверкой
 */
static inline Memcached*
memcached_getSelfBySIDNoThrow (u16 _sid)
{
	@try
	{
		return memcached_getSelfBySID (_sid);
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];
	}

	return nil;
}

/**
 * @brief Получение указателя на объект состояния из сообщения с проверкой
 */
static inline Memcached*
memcached_getSelf (struct iproto* _msg)
{
	assert (_msg);

	return memcached_getSelfBySID (_msg->shard_id);
}

@implementation Memcached
/**
 * @brief Проверить регистрацию шарда в глобальной таблице
 *
 * Данная проверка необходима, так как в начале работы соединения по протоколу
 * Memcached мы захватываем свою ссылку на шард. Если в дальнейшем шард будет
 * остановлен, то удалён из памяти он не будет и поэтому нам нужно проверять,
 * его регистрацию в глобальной таблице, чтобы не пытаться писать в журнал
 * данные по уже удалённому шарду или отправлять данные пользователю.
 *
 * Работа по протоколу IProto от таких неудобств избавлена, так как там наличие
 * шарда проверяется перед каждой командой, а перед остановкой шарда все ожидающие
 * подтверждения команды будут остановлены.
 */
//static bool
//memcached_checkShard (Memcached* _self)
//{
//	id<Shard> shard = [_self shard];
//	return shard == rcvr_shard ([shard id]);
//}

/**
 * @brief Сохранение данных в кэше без записи в журнал и без блокировок
 *
 * Используется при восстановлении данных из журнала/снапшота.
 */
static void
memcached_addOrReplaceOneOnly (Memcached* _self, const char* _key, u32 _exptime, u32 _flags, u64 _version, u32 _vlen, const char* _value)
{
	assert (_self);

	//
	// Новая версия объекта
	//
	struct tnt_object* o = mc_o_new (_key, _exptime, _flags, _version, _vlen, _value);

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
		if ((mc_o_missed (oo) && (mc_o_get (o)->version != 1)) ||
			(!mc_o_missed (oo) && ((mc_o_get (oo)->version + 1) != mc_o_get (o)->version)))
		{
			panic ("%s: object with key %s version gap found %"PRIu64" -> %"PRIu64, __func__, _key,
				   !mc_o_missed (oo) ? mc_o_get (oo)->version : 0, mc_o_get (o)->version);
		}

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
 * Используется при восстановлении данных из журнала.
 */
static void
memcached_eraseOneOnly (Memcached* _self, const char* _key)
{
	assert (_self);
	assert (_key);

	struct tnt_object* oo = [_self->m_index find:_key];

	//
	// Здесь проверяем на наличие объекта вне зависимости от статуса,
	// так как удаление при восстановлении данных из журнала должно
	// работать для объектов в любом состоянии
	//
	if (!oo || (oo->flags&(LOCKED|YIELD)))
		panic ("%s: can't find object with key %s or it is locked", __func__, _key);

	[_self->m_index remove:oo];
	object_decr_ref (oo);
}

/**
 * @brief Восстановление данных из журнала/снапшота
 *
 * Используется при восстановлении данных из журнала/снапшота
 * сохранённых старой версией сервера.
 */
static void
memcached_addOrReplaceOneTBUF (Memcached* _self, struct tbuf* _op)
{
	assert (_self);

	int   klen = read_varint32 (_op);
	char* key  = read_bytes (_op, klen);

	int meta_len = read_varint32 (_op);
	assert (meta_len == 16);

	u32 exptime = read_u32 (_op);
	u32 flags   = read_u32 (_op);
	u64 version = read_u64 (_op);

	int slen = read_varint32 (_op);
	read_bytes (_op, slen);

	int   vlen  = read_varint32 (_op);
	char* value = read_bytes (_op, vlen);

	memcached_addOrReplaceOneOnly (_self, key, exptime, flags, version, vlen, value);
}

/**
 * @brief Восстановление данных из журнала
 *
 * Используется при восстановлении данных из журнала сохранённых
 * старой версией сервера.
 */
static void
memcached_eraseOneTBUF (Memcached* _self, struct tbuf* _op)
{
	assert (_self);

	int klen = read_varint32 (_op);
	if (klen < 1024)
	{
		char key[klen + 1];
		memcpy (key, _op->ptr, klen);
		key[klen] = '\0';

		memcached_eraseOneOnly (_self, key);
	}
	else
	{
		char* key = palloc (fiber->pool, klen + 1);
		memcpy (key, _op->ptr, klen);
		key[klen] = '\0';

		memcached_eraseOneOnly (_self, key);
	}
}

/**
 * @brief Добавить или обновить объекты в кэше с записью информации в журнал
 *        с блокировками объектов от параллельной модификации и выбросом
 *        исключения
 *
 * @param[in] _oos массив указателей на предыдущие версии объектов. Если предыдущей
 *                 версии нет, то соответствующий указатель должен быть равен NULL
 * @param[in] _os массив указателей на новые версии объектов
 * @param[in] _n число указателей в массивах @a _oos и @a _os
 *
 * Объекты будут либо все успешно добавлены либо операция целиком не состоится.
 */
static int
memcached_addOrReplace (Memcached* _self, struct tnt_object* _oos[], struct tnt_object* _os[], int _n)
{
	assert (_self);

	//
	// Количество новых объектов
	//
	int i = 0;
	@try
	{
		//
		// В реплику ничего не добавляем
		//
		if ([[_self shard] role] != SHARD_ROLE_LEADER)
			iproto_raise (ERR_CODE_NONMASTER, "not leader");

		//
		// Пытаемся захватить блокировки для всех старых объектов, включая
		// GHOST и с истёкшим временем жизни, так как удаление должно
		// работать и для них тоже, иначе они будут потеряны после удаления
		// из индекса
		//
		for (; i < _n; ++i)
		{
			if (_oos[i])
				object_lock (_oos[i]);
		}

		//
		// Пишем в буфер все новые объекты для записи информации в журнал
		//
		struct tbuf b = TBUF (NULL, 0, fiber->pool);
		for (int j = 0; j < i; ++j)
		{
			struct MC_Object* m = mc_o_get (_os[j]);
			assert (!_oos[j] || (strcmp (mc_o_key (mc_o_get (_oos[j])), mc_o_key (m)) == 0));
			assert ((mc_o_missed (_oos[j]) && (m->version == 1)) ||
					(!mc_o_missed (_oos[j]) && ((mc_o_get (_oos[j])->version + 1) == m->version)));

			tbuf_append (&b, m, mc_o_len (m));
		}

		//
		// Пишем данные о новых объектах в лог
		//
		if ([[_self shard] submit:MC_ADD_OR_REPLACE_TAG|TAG_WLOG len:tbuf_len (&b) data:b.ptr] == 0)
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

		//
		// Для всех старых и новых объектов
		//
		for (int j = 0; j < i; ++j)
		{
			//
			// Добавляем объекты в кэш (блокировать его нет необходимости, так как
			// далее по коду он не используется и другие соединения могут его
			// модифицировать после добавления как угодно)
			//
			[_self->m_index replace:_os[j]];

			//
			// Если в кэше был объект с тем же ключом, то разблокируем его и
			// удаляем (в принципе разблокировка не нужна, так как объект уже
			// в кэше не находится и он в любом случае будет удалён. Но всё
			// равно для чистоты кода разблокируем)
			//
			if (_oos[j])
			{
				object_unlock (_oos[j]);
				object_decr_ref (_oos[j]);
			}
		}
	}
	@catch (id e)
	{
		//
		// При ошибке разблокируем все старые объекты, они остаются
		// в кэше (этот код нормально сработает и при выбросе исключения
		// при блокировке объектов, будут разблокированы только успешно
		// заблокированные объекты)
		//
		for (int j = 0; j < i; ++j)
		{
			if (_oos[j])
				object_unlock (_oos[j]);
		}

		//
		// ... и удаляем все новые объекты
		//
		for (int j = 0; j < _n; ++j)
			object_decr_ref (_os[j]);

		//
		// Пробрасываем ошибку дальше
		//
		@throw e;
	}

	//
	// Подсчитываем только успешно выполненные команды модификации
	//
	++g_mc_stats.cmd_set;

	//
	// Число добавленных/модифицированных объектов
	//
	return i;
}

/**
 * @brief Удалить объект из кэша с записью информации в журнал с блокировками
 *        объекта от параллельной модификации
 *
 * Объекты будут либо все удалены, либо ни один из них удалён не будет.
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
		{
			assert (_oos[i]);
			object_lock (_oos[i]);
		}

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
		// Пишем запись об удалении объектов в журнал
		//
		if ([[_self shard] submit:MC_ERASE_TAG|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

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
	return i;
}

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
	//
	// Здесь нельзя передавать @a sid, так как перед вызовом данной
	// процедуры мог быть сделан submit. Поэтому мы либо делаем операцию
	// с тем же шардом, либо не делаем вообще
	//
	Memcached* self = va_arg (_ap, Memcached*);

	//
	// Захватываем ссылку на шард, чтобы его не удалили, пока мы ждём
	//
	[[self shard] retain];

	//
	// Ждём заданное время
	//
	ev_tstamp deadline = va_arg (_ap, ev_tstamp);
	if (deadline > ev_now ())
		fiber_sleep (deadline - ev_now ());

	//
	// Из-за того, что метод выполняется с задержкой перед выполнением
	// действий надо убедиться, что шард ещё на месте и это наш шард
	//
	if ([self shard] == rcvr_shard ([[self shard] id]))
	{
		//
		// Для всех объектов устанавливаем exptime в 1
		//
		u32 slots = [self->m_index slots];
		for (u32 i = 0; i < slots; ++i)
		{
			struct tnt_object* obj = [self->m_index get:i];
			if (!mc_o_missed (obj))
				mc_o_get (obj)->exptime = 1;
		}
	}

	[[self shard] release];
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

	//
	// Пишем команду сброса exptime для всех объектов с указанием абсолютного
	// времени относительно получения команды
	//
	if ([[_self shard] submit:MC_FLUSH_ALL_TAG|TAG_WLOG len:sizeof (deadline) data:&deadline] == 0)
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

	//
	// Запускаем нить сброса exptime для всех объектов
	//
	fiber_create ("memcached/exptime_reset", memcached_exptime_reset, _self, deadline);
}

/**
 * @brief Добавить или обновить объект в кэше
 */
static int
memcached_addOrReplaceOneNoThrow (Memcached* _self, struct tnt_object* _oo, const char* _key, u32 _exptime, u32 _flags, u32 _vlen, const char* _value)
{
	assert (_self);

	@try
	{
		struct tnt_object* o = mc_o_new (_key, _exptime, _flags, (!mc_o_missed (_oo) ? mc_o_get (_oo)->version : 0) + 1,
										 _vlen, _value);

		return memcached_addOrReplace (_self, &_oo, &o, 1);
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
 * @brief Добавить или обновить объект в кэше с проверкой размера
 *        данных и выводом сообщения
 */
static void
memcached_addOrReplaceOneNoThrowCommon (Memcached* _self, struct tnt_object* _oo, const char* _key, const struct MC_Params* _params, struct netmsg_head* _wbuf)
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

	if (memcached_addOrReplaceOneNoThrow (_self, _oo, _key, _params->exptime, _params->flags, _params->bytes, _params->data))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "STORED\r\n");
	else
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
}

void
memcached_setNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	// Это надо делать при выполнении каждой команды, так как пока висит
	// соединение шард мог быть остановлен и удалён
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	const char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	memcached_addOrReplaceOneNoThrowCommon (self, [self->m_index find:key], key, _params, _wbuf);
}

/**
 * @brief Функция обработки SET запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_setp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Читаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u32 flags   = read_u32 (&req);
	u32 exptime = read_u32 (&req);

	//
	// Ищем предыдущую версию объекта и создаём новую
	//
	struct tnt_object* oo = [self->m_index find:key];
	struct tnt_object* o  = mc_o_new (key, exptime, flags, (!mc_o_missed (oo) ? mc_o_get (oo)->version : 0) + 1,
									  tbuf_len (&req), req.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_addNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	const char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (!mc_o_missed (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	else
		memcached_addOrReplaceOneNoThrowCommon (self, oo, key, _params, _wbuf);
}

/**
 * @brief Функция обработки ADD запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_addp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Получаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u32 flags   = read_u32 (&req);
	u32 exptime = read_u32 (&req);

	//
	// Ищем предыдущую версию объекта
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (!mc_o_missed (oo))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_STORED");

	//
	// Создаём новую
	//
	struct tnt_object* o = mc_o_new (key, exptime, flags, 1, tbuf_len (&req), req.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_replaceNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	const char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	else
		memcached_addOrReplaceOneNoThrowCommon (self, oo, key, _params, _wbuf);
}

/**
 * @brief Функция обработки REPLACE запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_replacep (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Получаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u32 flags   = read_u32 (&req);
	u32 exptime = read_u32 (&req);

	//
	// Ищем предыдущую версию объекта
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_STORED");

	//
	// Создаём новую
	//
	struct tnt_object* o = mc_o_new (key, exptime, flags, mc_o_get (oo)->version + 1, tbuf_len (&req), req.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_casNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	const char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
	else if (mc_o_get (oo)->version != _params->value)
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "EXISTS\r\n");
	else
		memcached_addOrReplaceOneNoThrowCommon (self, oo, key, _params, _wbuf);
}

/**
 * @brief Функция обработки (C)heck (A)nd (S)et запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u64 vesion - версия для проверки;
 *     * u8  value[до конца буфера].
 */
static void
memcached_casp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Получаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u32 flags   = read_u32 (&req);
	u32 exptime = read_u32 (&req);
	u64 version = read_u64 (&req);

	//
	// Ищем предыдущую версию объекта и проверяем условия замены
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_FOUND");
	if (mc_o_get (oo)->version != version)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "EXISTS");

	//
	// Создаём новую версию объекта
	//
	struct tnt_object* o = mc_o_new (key, exptime, flags, mc_o_get (oo)->version + 1, tbuf_len (&req), req.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_appendNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _back)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_STORED\r\n");
	}
	else
	{
		struct MC_Object* m = mc_o_get (oo);
		struct tbuf       b = TBUF (NULL, 0, fiber->pool);

		if (_back)
		{
			tbuf_append (&b, mc_o_val (m), m->vlen);
			tbuf_append (&b, _params->data, _params->bytes);
		}
		else
		{
			tbuf_append (&b, _params->data, _params->bytes);
			tbuf_append (&b, mc_o_val (m), m->vlen);
		}

		//
		// Новые данные команды
		//
		struct MC_Params new_params = *_params;
		new_params.bytes += m->vlen;
		new_params.data   = (char*)b.ptr;

		memcached_addOrReplaceOneNoThrowCommon (self, oo, key, &new_params, _wbuf);
	}
}

/**
 * @brief Обобщённая реализация IProto запросов APPEND/PREPEND
 */
static void
memcached_append (struct netmsg_head* _wbuf, struct iproto* _req, bool _back)
{
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Получаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u32 flags   = read_u32 (&req);
	u32 exptime = read_u32 (&req);

	//
	// Ищем предыдущую версию объекта
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_STORED");

	//
	// Получаем предыдущую версию и создаём буфер для формирования
	// нового значения из значения предыдущей версии и нового
	// значения
	//
	struct MC_Object* m = mc_o_get (oo);
	struct tbuf       b = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&b, m->vlen + tbuf_len (&req));

	//
	// Компонуем новое значение в зависимости от флага
	//
	if (_back)
	{
		tbuf_append (&b, mc_o_val (m), m->vlen);
		tbuf_append (&b, req.ptr, tbuf_len (&req));
	}
	else
	{
		tbuf_append (&b, req.ptr, tbuf_len (&req));
		tbuf_append (&b, mc_o_val (m), m->vlen);
	}

	//
	// Создаём новую версию объекта
	//
	struct tnt_object* o = mc_o_new (key, exptime, flags, mc_o_get (oo)->version + 1, tbuf_len (&b), b.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

/**
 * @brief Функция обработки APPEND запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_appendp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	memcached_append (_wbuf, _req, true);
}

/**
 * @brief Функция обработки PREPEND запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_prependp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	memcached_append (_wbuf, _req, false);
}

void
memcached_incNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf, int _sign)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Значение ключа
	//
	const char* key = memcached_next_key (&keysp);

	//
	// Выполнение команды
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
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

			struct tbuf b = TBUF (NULL, 0, fiber->pool);
			tbuf_printf (&b, "%"PRIu64, value);

			if (memcached_addOrReplaceOneNoThrow (self, oo, key, m->exptime, m->flags, tbuf_len (&b), b.ptr))
			{
				if (!_params->noreply)
				{
					net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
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

/**
 * @brief Обобщённая реализация IProto запросов INCR/DECR
 *
 * Поскольку мы должны поддерживать совместимость с протоколом
 * Memcached, то предполагаем, что все значения хранятся в виде
 * строк.
 */
static void
memcached_inc (struct netmsg_head* _wbuf, struct iproto* _req, int _sign)
{
	assert (_wbuf);
	assert (_req);

	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Получаем параметры запроса
	//
	const char* key = read_bytes (&req, read_u16 (&req));
	u64 diff = read_u64 (&req);

	//
	// Ищем предыдущую версию объекта
	//
	struct tnt_object* oo = [self->m_index find:key];
	if (mc_o_missed (oo))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_STORED");

	//
	// Проверяем, что объект имеет числовое значение
	//
	struct MC_Object* m = mc_o_get (oo);
	if (!memcached_is_numeric (mc_o_val (m), m->vlen))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "CLIENT_ERROR cannot increment or decrement non-numeric value");

	//
	// Меняем значение в соответствии с параметрами
	//
	u64 value = memcached_natoq (mc_o_val (m), mc_o_val (m) + m->vlen);
	if (_sign > 0)
	{
		value += diff;
	}
	else
	{
		if (diff > value)
			value = 0;
		else
			value -= diff;
	}

	//
	// Преобразуем новое значение обратно в строку
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&b, "%"PRIu64, value);

	//
	// Новая версия объекта
	//
	struct tnt_object* o = mc_o_new (key, m->exptime, m->flags, mc_o_get (oo)->version + 1, tbuf_len (&b), b.ptr);

	//
	// Пишем запись в журнал и модифицируем кэш
	//
	memcached_addOrReplace (self, &oo, &o, 1);

	//
	// В качестве ответа помимо кода возвращаем новое значение в
	// виде строки
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
	iproto_reply_fixup (_wbuf, reply);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

/**
 * @brief Функция обработки INCR запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u64 value - изменение значения.
 *
 * @return новое значение в виде строки.
 */
static void
memcached_incrp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	memcached_inc (_wbuf, _req, 1);
}

/**
 * @brief Функция обработки DECR запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'}
 *     * u64 value - изменение значения.
 *
 * @return новое значение в виде строки.
 */
static void
memcached_decrp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	memcached_inc (_wbuf, _req, -1);
}

/**
 * @brief Команда TOUCH без отправки ответа в случае успешного выполнения
 *        операции для протокола Memcached
 */
static int
memcached_touchNoThrow_noreply (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_self);
	assert (_params);
	assert (_wbuf);

	//
	// Буфер для хранения указателей на предыдущие версии объектов. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf bold = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&bold, sizeof (struct tnt_object*)*10);

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char keys[klen];
	memcpy (keys, _params->keys, klen);
	char* keysp = keys;

	//
	// Находим объекты для всех заданных ключей
	//
	const char* key = NULL;
	while ((key = memcached_next_key (&keysp)))
	{
		struct tnt_object* oo = [_self->m_index find:key];
		if (mc_o_missed (oo))
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
			return -1;
		}

		//
		// Пишем в буфер указатель на объект
		//
		tbuf_append (&bold, &oo, sizeof (oo));
	}

	@try
	{
		//
		// Буфер для хранения указателей на новые версии объектов. Сразу
		// резервируем место под 10 указателей
		//
		struct tbuf bnew = TBUF (NULL, 0, fiber->pool);
		tbuf_ensure (&bnew, sizeof (struct tnt_object*)*10);

		//
		// Заполняем буфер с новыми версиями объектов копиями старых с новым
		// значением exptime
		//
		for (struct tnt_object** oo = bold.ptr; oo < (struct tnt_object**)bold.end; ++oo)
		{
			struct MC_Object*  m = mc_o_get (*oo);
			struct tnt_object* o = mc_o_new (mc_o_key (m), m->exptime, m->flags, m->version + 1, m->vlen, mc_o_val (m));

			tbuf_append (&bnew, &o, sizeof (o));
		}

		memcached_addOrReplace (_self, bold.ptr, bnew.ptr, tbuf_len (&bnew)/sizeof (struct tnt_object*));
		return 0;
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];

		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
	}

	return -1;
}

void
memcached_touchNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Выполнение команды
	//
	if (memcached_touchNoThrow_noreply (self, _params, _wbuf) == 0)
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "STORED\r\n");
}

/**
 * @brief Команда TOUCH без отправки ответа в случае успешного выполнения
 *        операции для протокола IProto
 */
static void
memcached_touchp_noreply (struct iproto* _req)
{
	assert (_req);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Буфер для хранения указателей на предыдущие версии объектов. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf bold = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&bold, sizeof (struct tnt_object*)*10);
	//
	// Преобразуем список ключей в список объектов
	//
	while (tbuf_len (&req) > 0)
	{
		const char* key = read_bytes (&req, read_u16 (&req));

		struct tnt_object* oo = [self->m_index find:key];
		if (mc_o_missed (oo))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_FOUND");

		//
		// Пишем в буфер указатель на объект
		//
		tbuf_append (&bold, &oo, sizeof (oo));
	}

	//
	// Буфер для хранения указателей на новые версии объектов. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf bnew = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&bnew, sizeof (struct tnt_object*)*10);
	//
	// Заполняем буфер с новыми версиями объектов копиями старых с новым
	// значением exptime
	//
	for (struct tnt_object** oo = bold.ptr; oo < (struct tnt_object**)bold.end; ++oo)
	{
		struct MC_Object*  m = mc_o_get (*oo);
		struct tnt_object* o = mc_o_new (mc_o_key (m), m->exptime, m->flags, m->version + 1, m->vlen, mc_o_val (m));

		tbuf_append (&bnew, &o, sizeof (o));
	}

	//
	// Модифицируем кэш
	//
	memcached_addOrReplace (self, bold.ptr, bnew.ptr, tbuf_len (&bnew)/sizeof (struct tnt_object*));
}

/**
 * @brief Функция обработки TOUCH запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8 key[klen] {key[klen - 1] == '\0'}
 *     * u32 exptime { 0 - без устаревания }.
 */
static void
memcached_touchp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	memcached_touchp_noreply (_req);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_delNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	//
	// Буфер для хранения указателей на удаляемые объекты. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&b, sizeof (struct tnt_object*)*10);

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Находим объекты для всех заданных ключей
	//
	const char* key = NULL;
	while ((key = memcached_next_key (&keysp)))
	{
		struct tnt_object* oo = [self->m_index find:key];
		if (mc_o_missed (oo))
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NOT_FOUND\r\n");
			return;
		}

		//
		// Пишем в буфер указатель на объект
		//
		tbuf_append (&b, &oo, sizeof (oo));
	}

	//
	// Выполнение команды
	//
	if (memcached_eraseNoThrow (self, b.ptr, tbuf_len (&b)/sizeof (struct tnt_object*)) > 0)
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "DELETED\r\n");
	else
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
}

/**
 * @brief Функция обработки DELETE запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'};
 *     * ...
 */
static void
memcached_delp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Буфер для хранения указателей на удаляемые объекты. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&b, sizeof (struct tnt_object*)*10);

	//
	// Преобразуем список ключей в список объектов
	//
	while (tbuf_len (&b) > 0)
	{
		const char* key = read_bytes (&req, read_u16 (&req));

		struct tnt_object* oo = [self->m_index find:key];
		if (mc_o_missed (oo))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "NOT_FOUND");

		//
		// Пишем в буфер указатель на объект
		//
		tbuf_append (&b, &oo, sizeof (oo));
	}

	memcached_erase (self, b.ptr, tbuf_len (&b)/sizeof (struct tnt_object*));

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_getNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	++g_mc_stats.cmd_get;

	//
	// Копируем ключи из буфера, так как память будет модифицирована
	//
	int klen = keyslen (_params->keys) + 1;
	char* keysp = palloc (fiber->pool, klen);
	memcpy (keysp, _params->keys, klen);

	//
	// Выполнение команды для каждого ключа
	//
	const char* key = NULL;
	while ((key = memcached_next_key (&keysp)))
	{
		struct tnt_object* o = [self->m_index find:key];
		if (mc_o_missed (o))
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
			tbuf_printf (&b, "VALUE %s%.*s %"PRIu64"\r\n", key, m->slen, mc_o_sfx (m), m->version);
			net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
		}
		else
		{
			MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "VALUE ");
			net_add_iov (_wbuf, key, m->klen - 1);
			net_add_iov (_wbuf, suffix, m->slen);
			net_add_iov (_wbuf, "\r\n", 2);
		}

		//
		// Здесь будет захвачена ссылка на объект, которая будет отпущена,
		// когда вывод данных будет завершён
		//
		net_add_obj_iov (_wbuf, o, value, m->vlen);
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "\r\n");
	}

	MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "END\r\n");
}

/**
 * @brief Функция обработки GETS запроса к Memcached через IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'};
 *     * ...
 *
 * @return список объектов в виде:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'};
 *     * u32 flags;
 *     * u32 exptime;
 *     * u64 version;
 *     * u32 vlen;
 *     * u8  value[vlen];
 *     * ...
 */
static void
memcached_getsp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	++g_mc_stats.cmd_get;

	//
	// Сразу распределяем ответ. Далее в данной процедуре исключения
	// не выбрасываются
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
	while (tbuf_len (&req) > 0)
	{
		const char* key = read_bytes (&req, read_u16 (&req));
		struct tnt_object* o = [self->m_index find:key];
		if (mc_o_missed (o))
		{
			++g_mc_stats.get_misses;
			continue;
		}

		++g_mc_stats.get_hits;
		struct MC_Object* m = mc_o_get (o);
		const char* value  = mc_o_val (m);

		{
			struct tbuf bhead = TBUF (NULL, 0, fiber->pool);
			write_u16 (&bhead, m->klen);
			tbuf_append (&bhead, mc_o_key (m), m->klen);
			write_u32 (&bhead, m->flags);
			write_u32 (&bhead, m->exptime);
			write_u64 (&bhead, m->version);
			write_u32 (&bhead, m->vlen);

			net_add_iov (_wbuf, bhead.ptr, tbuf_len (&bhead));
		}

		//
		// Здесь будет захвачена ссылка на объект, которая будет отпущена,
		// когда вывод данных будет завершён
		//
		net_add_obj_iov (_wbuf, o, value, m->vlen);
	}

	iproto_reply_fixup (_wbuf, reply);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_gatNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	if (memcached_touchNoThrow_noreply (self, _params, _wbuf) == 0)
		memcached_getNoThrow (_sid, _params, _wbuf, _show_cas);
}

/**
 * @brief Реализация команды GATS для протокола IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 klen;
 *     * u8  key[klen] {key[klen - 1] == '\0'};
 *     * ...
 *
 * @return список объектов в виде:
 *     * u16 klen;
 *     * u8 key[klen] {key[klen - 1] == '\0'};
 *     * u32 flags;
 *     * u32 exptime;
 *     * u64 version;
 *     * u32 vlen;
 *     * u8 value[vlen];
 *     * ...
 */
static void
memcached_gatsp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_touchp_noreply (_req);
	memcached_getsp (_wbuf, _req);
}

void
memcached_flushAllNoThrow (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	@try
	{
		memcached_flushAll (self, _params->delay);
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "OK\r\n");
	}
	@catch (IProtoError* e)
	{
		say_warn ("%s, got exception [%"PRIu16":%s] %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];

		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "SERVER_ERROR\r\n");
	}
}

/**
 * @brief Реализация команды FLUSH_ALL для протокола IProto
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * i32 delay - задержка в секундах до реального сброса exptime всех
 *                   объектов
 */
static void
memcached_flushAllp (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	memcached_statsAddRead (sizeof (*_req) + _req->data_len);
	Memcached* self = memcached_getSelf (_req);

	//
	// Буфер для разбора запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
	i32 delay = read_i32 (&req);

	//
	// Запускаем сброс всех exptime для всех объектов с заданной
	// задержкой
	//
	memcached_flushAll (self, delay);

	struct iproto_retcode* reply = iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
	g_mc_stats.bytes_written += sizeof (*reply) + reply->data_len;
}

void
memcached_stats (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);
	(void)_params;

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	u64 bytes_used, items;
	struct tbuf* out = tbuf_alloc (_wbuf->ctx->pool);

	slab_total_stat (&bytes_used, &items);

	tbuf_printf (out, "STAT config %s\r\n", cfgFileName ());
	tbuf_printf (out, "STAT pid %"PRIu32"\r\n", (u32)getpid ());
	tbuf_printf (out, "STAT uptime %"PRIu32"\r\n", (u32)tnt_uptime ());
	tbuf_printf (out, "STAT time %"PRIu32"\r\n", (u32)ev_now ());
	tbuf_printf (out, "STAT version %s\r\n", octopus_version ());
	tbuf_printf (out, "STAT pointer_size %zu\r\n", sizeof (void*)*8/*bits*/);
	tbuf_printf (out, "STAT curr_items %"PRIu64"\r\n", items);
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
	tbuf_printf (out, "STAT memcached_size %"PRIu32"\r\n", [self->m_index size]);
	tbuf_printf (out, "STAT memcached_slots %"PRIu32"\r\n", [self->m_index slots]);
	tbuf_printf (out, "STAT threads 1\r\n");
	tbuf_printf (out, "END\r\n");

	net_add_iov (_wbuf, out->ptr, tbuf_len (out));
	netmsg_pool_ctx_gc (_wbuf->ctx);
}

void
memcached_version (u16 _sid, const struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_sid < MAX_SHARDS);
	assert (_params);
	assert (_wbuf);
	(void)_params;

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfBySIDNoThrow (_sid);
	if (!self)
	{
		MEMCACHED_ADD_IOV_LITERAL (_params->noreply, _wbuf, "NO_SHARD\r\n");
		return;
	}

	struct tbuf out = TBUF (NULL, 0, _wbuf->ctx->pool);
	tbuf_printf (&out, "VERSION %s\r\n", octopus_version ());

	net_add_iov (_wbuf, out.ptr, tbuf_len (&out));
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

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили
	//
	[[self shard] retain];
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

		//
		// Проверяем, что шард не поменялся. Из-за наличия ожидания мы обязаны это
		// сделать
		//
		if ([self shard] != rcvr_shard ([[self shard] id]))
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

			//
			// Удаляем объект из кэша
			//
			memcached_eraseOneOnly (self, mc_o_key (mc_o_get (o)));
		}

		fiber_gc ();
	}

	self->m_expire = nil;
	[[self shard] release];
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
	return g_module_name;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	//
	// * для тэга MC_ADD_OR_REPLACE _data содержит список объектов MC_Object
	// * для тэга MC_ERASE _data содержит список ключей
	// * для тэга MC_FLUSH_ALL _data содержит ev_tstamp когда нужно сбросить
	//   exptime для всех объектов кэша
	//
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

		case MC_ADD_OR_REPLACE_TAG|TAG_SNAP:
		case MC_ADD_OR_REPLACE_TAG|TAG_WLOG:
		{
			struct tbuf op = TBUF (_data, _len, NULL);
			while (tbuf_len (&op) > 0)
			{
				assert (tbuf_len (&op) > sizeof (struct MC_Object));
				struct MC_Object* m = read_bytes (&op, mc_o_len (op.ptr));
				say_debug ("%s: ADD_OR_REPLACE %s", __func__, mc_o_key (m));

				memcached_addOrReplaceOneOnly (self, mc_o_key (m), m->exptime, m->flags, m->version, m->vlen, mc_o_val (m));
			}
			break;
		}

		case MC_ERASE_TAG|TAG_WLOG:
		{
			struct tbuf op = TBUF (_data, _len, NULL);
			while (tbuf_len (&op) > 0)
			{
				const char* key = read_bytes (&op, strlen (op.ptr) + 1);
				say_debug ("%s, ERASE %s", __func__, key);

				memcached_eraseOneOnly (self, key);
			}
			break;
		}

		case MC_FLUSH_ALL_TAG|TAG_WLOG:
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

					memcached_addOrReplaceOneTBUF (self, &op);
					break;
				}

				case 20:
				{
					say_debug ("%s, ERASE(compat)", __func__);

					read_u32 (&op); /* key cardinality */

					memcached_eraseOneTBUF (self, &op);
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

			memcached_addOrReplaceOneTBUF (self, &op);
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

	memcached_print (_out, _tag, &op);
}

-(int)
snapshot
{
	title ("dumper of pid %"PRIu32": dumping actions", getppid ());

	struct tnt_object* o = NULL;
	[m_index iterator_init];
	for (u64 i = 1; (o = [m_index iterator_next]); ++i)
	{
		struct MC_Object* m = mc_o_get (o);
		if ([[self shard] submit:MC_ADD_OR_REPLACE_TAG|TAG_SNAP len:mc_o_len (m) data:m] == 0)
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

	//
	// Удаляем объекты, они не будут удалены при удалении кэша
	//
	// FIXME: проверить, как будет работать при выполнении параллельных
	//        запросов. По идее перед free шард должен быть остановлен,
	//        а все открытые с ним соединения - закрыты
	//
	struct tnt_object* o = NULL;
	[m_index iterator_init];
	while ((o = [m_index iterator_next]))
		object_decr_ref (o);

	//
	// Удаляем кэш
	//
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

	int fd  = va_arg (_ap, int);
	u16 sid = va_arg (_ap, int);

	//
	// Инициализируем контекст памяти, в котором будет работать
	// буфер для формирования ответов
	//
	static struct netmsg_pool_ctx wbuf_ctx;
	netmsg_pool_ctx_init (&wbuf_ctx, "Memcached/wbuf_ctx", 1024*1024);

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответов
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, &wbuf_ctx);

	//
	// Проверяем наличие шарда
	//
//	id<Shard> shard = rcvr_shard (shard_id);
//	if (!shard || ![shard executor] || ([(id)[shard executor] class] != [Memcached class]))
//	{
//		static const char NO_SHARD[] = "NO_SHARD\r\n";
//		net_add_iov (&wbuf, NO_SHARD, sizeof (NO_SHARD) - 1);

//		g_mc_stats.bytes_written += wbuf.bytes;
//		fiber_writev (fd, &wbuf);

//		netmsg_head_dealloc (&wbuf);
//		netmsg_pool_ctx_destroy (&wbuf_ctx);
//		close (fd);
//		return;
//	}

	//
	// Захватываем шард, чтобы его не удалили в процессе работы
	//
//	[shard retain];

	//
	// Указатель на объект состяния, с которым будет рабатать данное
	// соединение. Ранее всё было проверено, поэтому здесь ничего не
	// проверяем
	//
//	Memcached* self = [shard executor];
//	assert (self);

	//
	// Регистрируем функцию переноса необработанных данных буфера
	// в новый пул
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);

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
			// Разбираем и выполняем команды из буфера
			//
			p = memcached_dispatch (sid, fd, &rbuf, &wbuf);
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

			//
			// Чистим память от накопившегося мусора
			//
			netmsg_pool_ctx_gc (wbuf.ctx);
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
		netmsg_head_dealloc (&wbuf);
		netmsg_pool_ctx_destroy (&wbuf_ctx);
		close (fd);

		--g_mc_stats.curr_connections;

		//
		// Отпускаем шард
		//
//		[shard release];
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
	// Регистрируем собственные IProto-обработчкики для команд сохранения/
	// получения данных
	//
	// Получение данных - в режиме IPROTO_NONBLOCK, обновления данных -
	// в режиме IPROTO_ON_MASTER. Синхронизация по записи сделана на
	// уровне отдельных записей, чтобы увеличить параллелизацию за
	// счёт возможных отказов выполнения операций
	//
	// Это команды, аналогичные командам протокола memcached, но работающие
	// по протоколу iproto. Их достоинства:
	//     * скорость работы - за счёт отсутствия этапа разбора текста
	//       команд и запуска отдельных нитей на каждое входящее соединение
	//       даже для выполнения одной команды запроса данных;
	//     * параллельная работа с любыми шардами по одному соединению
	//     * автоматический роутинг команд модификации данных на лидер
	//       шарда
	//
	service_register_iproto (_s, MEMCACHED_REQUEST_SET, memcached_setp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_ADD, memcached_addp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_REPLACE, memcached_replacep, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_CAS, memcached_casp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_APPEND, memcached_appendp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_PREPEND, memcached_prependp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_INCR, memcached_incrp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_DECR, memcached_decrp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_TOUCH, memcached_touchp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_DEL, memcached_delp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_GETS, memcached_getsp, IPROTO_NONBLOCK);
	service_register_iproto (_s, MEMCACHED_REQUEST_GATS, memcached_gatsp, IPROTO_ON_MASTER);
	service_register_iproto (_s, MEMCACHED_REQUEST_FLUSH_ALL, memcached_flushAllp, IPROTO_ON_MASTER);

	//
	// На вторичном адресе запускаем акцептор запросов от клиентов по
	// протоколу memcached к нулевому шарду
	//
	int shard_id = 0;
	if (!fiber_create ("memcached/acceptor", tcp_server, cfg.secondary_addr, memcached_accept, NULL, &shard_id))
		panic ("%s, can't start tcp_server on `%s'", __func__, cfg.secondary_addr);

	//
	// Разбираем конфигурацию и запускаем акцепторы на конкретных портах
	// к конкретным шардам
	//
	for (struct octopus_cfg_memcached** p = cfg.memcached; p && *p; ++p)
	{
		shard_id = (*p)->shard;

		if ((shard_id < 1) || (shard_id >= MAX_SHARDS))
			panic ("%s: can't accept requests to shard:%i", __func__, shard_id);

		if (!fiber_create ("memcached/acceptor", tcp_server, (*p)->addr, memcached_accept, NULL, &shard_id))
			panic ("%s, can't start tcp_server on `%s'", __func__, (*p)->addr);
	}

	//
	// Запускаем нити обработки IProto-запросов от клиентов (используем
	// стандарный диспетчер запросов, предоставляемый iproto, он нас
	// вполне устраивает). Эти нити будут обрабатывать все запросы от
	// клиентов, включая служебные, регистрируемые в rcvr_services
	//
	say_info ("%s: %s (%"PRIi32" workers)", __func__, g_module_name, MAX (1, cfg.wal_writer_inbox_size));
	for (i32 i = 0; i < MAX (1, cfg.wal_writer_inbox_size); ++i)
		fiber_create ("Memcached/worker", iproto_worker, _s);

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
	return read_log (_xlog, memcached_print);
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
	.name    = g_module_name,
	.version = memcached_version_string,
	.init    = memcached_init,
	.cat     = memcached_cat,
	.info    = memcached_info,
	.create  = memcached_create
};

register_module (memcached)
register_source ()
