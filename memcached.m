/**
 * @file
 * @brief Модуль реализации объекта состояния шарда Memcached
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <iproto.h>
#include <fiber.h>
#include <index.h>
#include <say.h>
#include <pickle.h>
#include <salloc.h>

#include <log_io.h>
#include <log_io_reader.h>
#include <log_io_executor.h>
#include <log_io_recovery.h>

#include "memcached.h"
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
	mc_add_or_replace = user_tag,

	/**
	 * @brief Запись в журнале об удалении объектов
	 *
	 * В качестве параметра выступает список ключей объектов, где каждый
	 * ключ завершается символом '\0'.
	 *
	 * Это старый формат записи об удалении, он больше не используется, так
	 * как не позволяет универсальным образом контролировать выход за пределы
	 * буфера при вычислении длины ключа.
	 */
	mc_erase_v00 = user_tag + 1,

	/**
	 * @brief Запись в журнале об удалении объектов
	 *
	 * В качестве параметра выступает список ключей объектов в формате:
	 *     * {{u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0'), ..., {(u16)0}}.
	 * который позволяет контролировать выход за пределы буфера.
	 *
	 * Это новый вариант записи об удалении объектов.
	 */
	mc_erase = user_tag + 2,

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
	mc_flush_all = user_tag + 3
};

/**
 * @brief Коды сообщений @a iproto для реализации протокола Memcached
 *
 * @a iproto запросы играют вспомогательную роль для реализации проксирования
 * запросов к Memcached на лидер шарда. Поэтому они возвращают ровно такой же
 * результат, как и соответствующие команды Memcached. Это позволяет просто
 * копировать полученный результат пользователю без дополнительной обработки.
 */
#define MEMCACHED_CODE(_) \
	_(MC_REQ_SET, 514) \
	_(MC_REQ_ADD, 515) \
	_(MC_REQ_REPLACE, 516) \
	_(MC_REQ_CAS, 517) \
	_(MC_REQ_APPEND, 518) \
	_(MC_REQ_INC, 519) \
	_(MC_REQ_TOUCH, 520) \
	_(MC_REQ_DEL, 521) \
	_(MC_REQ_GET, 522) \
	_(MC_REQ_GAT, 523) \
	_(MC_REQ_FLUSH_ALL, 524) \
	_(MC_REQ_STATS, 525) \
	_(MC_REQ_STORE, 550)

/**
 * @brief Генерация кодов сообщений
 */
enum memcached_msg_code ENUM_INITIALIZER(MEMCACHED_CODE);

/**
 * @brief Типы объектов, хранимых в индексе
 */
enum MC_ObjectType
{
	/**
	 * @brief Объект ключ/данные
	 */
	MC_OBJECT = 1,

	/**
	 * @brief Список версий объекта с одним и тем же ключём
	 *
	 * Данный тип используется при обработке транзакций. Идея взята из
	 * модуля Box. Главной задачей является параллелизация выполнения
	 * запросов на чтение/изменение данных в предположении, что вероятность
	 * сбоя существенно ниже, чем вероятность корректной работы. Каждый
	 * следующий запрос может не дожидаться сохранения в журнале предыдущего,
	 * а выполнять свою работу, основываясь на той версии объекта, которая
	 * образовалась при работе предыдущей операции.
	 *
	 * FIXME: при реализации транзакций в рамках модуля Memcached попробовать
	 *        выделить общие с Box куски кода, чтобы вынести их в отдельную
	 *        библиотеку.
	 */
	MC_PHI = 2
};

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
	 * завершающие символы '\r''\n' и символ '\0'.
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
 * @brief Структура для хранения статистики по шарду
 */
struct MC_Shard_Stats
{
	/**
	 * @brief Число команд добавления/модификации объектов
	 */
	u64 cmd_set;

	/**
	 * @brief Число команд получения объектов
	 */
	u64 cmd_get;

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
	 * На данный момент всегда 0, так как у нас пока нет удаления
	 * объектов по LRU.
	 */
	u64 evictions;

	/**
	 * @brief Размер всех объектов в кэше
	 */
	size_t obj_bytes;

	/**
	 * @brief Размер памяти, распределённой под все объекты кэша
	 */
	size_t slab_bytes;
};

/**
 * @brief Структура и переменная для хранения общей статистики
 *        по инстансу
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
	 * @brief Объём полученных данных
	 */
	u64 bytes_read;

	/**
	 * @brief Объём отправленных данных
	 */
	u64 bytes_written;
} g_mc_stats = {0, 0, 0, 0};

/**
 * @brief In Memory хранилище ключ/объект
 */
@interface Memcached : DefaultExecutor
	{
		/**
		 * @brief Индекс, в котором хранятся все данные
		 */
		CStringHash* m_index;

		/**
		 * @brief Статистика по шарду
		 */
		struct MC_Shard_Stats m_stats;

		/**
		 * @brief Нить для периодического обхода индекса и вычистки
		 *        устаревших данных
		 */
		Fiber* m_expire;
	}

	/**
	 * @brief Инициализация с привязкой к шарду
	 */
	-(Memcached*) init_with_shard:(id<Shard>) _shard;

	/**
	 * @name Реализация интерфейса Executor
	 */
	/** @{*/
	-(const struct tnt_module*) module;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx;
	-(u64) snapshot:(XLog*)_snap ssn:(u64)_ssn;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Имя данного модуля
 */
static const char g_module_name[] = "Memcached";

/**
 * @brief Сообщение об отсутствии ответа от сервера
 */
static const char g_NO_REPLY[] = "no reply";

/**
 * @name Ответы Memcached
 */
/** @{*/
static const char g_STORED[] = "STORED"CRLF;
static const char g_TOUCHED[] = "TOUCHED"CRLF;
static const char g_DELETED[] = "DELETED"CRLF;
static const char g_END[] = "END"CRLF;
static const char g_OK[] = "OK"CRLF;
static const char g_SERVER_ERROR[] = "SERVER_ERROR"CRLF;
static const char g_CLIENT_ERROR[] = "CLIENT_ERROR"CRLF;
static const char g_NOT_STORED[] = "NOT_STORED"CRLF;
static const char g_NOT_FOUND[] = "NOT_FOUND"CRLF;
static const char g_EXISTS[] = "EXISTS"CRLF;
static const char g_VALUE[] = "VALUE ";
static const char g_CRLF[] = CRLF;
/** @}*/

/**
 * @brief Глобальный контекст памяти для работы буферов ввода/вывода
 */
static struct netmsg_pool_ctx g_memcached_wbuf_ctx;

/**
 * @brief Проверка ответа и генерация исключения из сообщения
 */
#define MC_IPROTO_REPLY_CHECK(__reply) \
	{ \
		const struct iproto_retcode* _0_reply = (__reply); \
		if (!_0_reply || (_0_reply->data_len < sizeof (_0_reply->ret_code)) || (_0_reply->ret_code != ERR_CODE_OK)) \
		{ \
			u32 _0_msg_code = ERR_CODE_BAD_CONNECTION; \
			int _0_msg_len  = sizeof (g_NO_REPLY) - 1; \
			const char* _0_msg = g_NO_REPLY; \
			\
			if (_0_reply && (_0_reply->data_len >= sizeof (_0_reply->ret_code))) \
			{ \
				_0_msg_code = _0_reply->ret_code; \
				_0_msg_len  = _0_reply->data_len - sizeof (_0_reply->ret_code); \
				_0_msg      = (const char*)_0_reply->data; \
			} \
			\
			iproto_raise_fmt (_0_msg_code, "%s: %.*s", __func__, _0_msg_len, _0_msg); \
		} \
	}

/**
 * @brief Переписать ответ в выходной буфер
 *
 * В буфер помещаются только указатель на ответ и его размер. Внешний
 * код должен гарантировать, что данная область памяти не будет удалена,
 * пока не будет завершена передача буфера. Это условие выполняется
 * автоматически для памяти, распределённой в пулах нити или самого
 * буфера.
 */
#define MC_ADD_IOV_FROM_REPLY(__noreply, __reply, __wbuf) \
	{ \
		if (!(__noreply)) \
		{ \
			const struct iproto_retcode* _0_reply = (__reply); \
			net_add_iov ((__wbuf), _0_reply->data, _0_reply->data_len - sizeof (_0_reply->ret_code)); \
		} \
	}

/**
 * @brief Перехват исключения с сообщением и очисткой
 */
#define MC_CATCH_SAY_AND_RELEASE_ERROR(__noreply, __msg, __wbuf) \
	@catch (IProtoError* e) \
	{ \
		say_error ("[%"PRIu16":%s]: %s", e->code, errcode_desc (e->code), e->reason); \
		[e release]; \
		\
		MC_ADD_IOV_LIT_NR ((__noreply), (__msg), (__wbuf)); \
	} \
	@catch (Error* e) \
	{ \
		say_error ("%s", e->reason); \
		[e release]; \
		\
		MC_ADD_IOV_LIT_NR ((__noreply), (__msg), (__wbuf)); \
	} \
	@catch (id e) \
	{ \
		say_error ("%s: %s", __func__, "unknown error"); \
		[e free]; \
		\
		MC_ADD_IOV_LIT_NR ((__noreply), (__msg), (__wbuf)); \
	}

/**
 * @brief Проверка размера значения
 */
#define CHECK_VLEN(_vlen) \
	{ \
		u32 vlen = (_vlen); \
		if (vlen > 1*1024*1024) \
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: value too large:%"PRIu32, __func__, vlen); \
	}

/**
 * @brief Имя загруженного файла конфигурации
 */
static inline const char*
cfgFileName ()
{
	return (cfg_filename_fullpath) ? cfg_filename_fullpath : cfg_filename;
}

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
 * @brief Общая длина объекта @a MC_Object вместе со всеми данными
 *
 * Это именно длина объекта @a MC_Object без учёта данных для @a tnt_object.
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
 * @brief Суффикс (ничем не завершается, необходимо использовать @a slen)
 */
static inline const char*
mc_o_sfx (const struct MC_Object* _m)
{
	assert (_m);

	return _m->data + _m->klen;
}

/**
 * @brief Значение (ничем не завершается, необходимо использовать @a vlen)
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
 * Такие объекты не отдаются в командах GET/GETS/GAT/GATS и не учитываются при
 * версионировании в командах модификации. При этом они могут присутствовать
 * в индексах и требуют блокировок и удаления из индекса на общих основаниях.
 */
static inline bool
mc_o_missed (struct tnt_object* _o)
{
	return !_o || object_ghost (_o) || mc_o_expired (_o);
}

/**
 * @brief Версия объекта
 */
static inline u64
mc_o_version (struct tnt_object* _oo)
{
	return mc_o_missed (_oo) ? 0 : mc_o_get (_oo)->version;
}

/**
 * @brief Записать объект в буфер для передачи ответа
 */
static void
mc_o_write (struct tnt_object* _o, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_o);
	assert (_wbuf);

	struct MC_Object* m = mc_o_get (_o);
	const char* key     = mc_o_key (m);
	const char* suffix  = mc_o_sfx (m);
	const char* value   = mc_o_val (m);

	if (_nover > 0)
	{
		MC_ADD_IOV_LIT (g_VALUE, _wbuf);
		net_add_iov (_wbuf, key, m->klen - 1);
		net_add_iov (_wbuf, suffix, m->slen);
		MC_ADD_IOV_LIT (g_CRLF, _wbuf);
	}
	else
	{
		struct tbuf b = TBUF (NULL, 0, fiber->pool);
		tbuf_printf (&b, "%s%s%.*s %"PRIu64 CRLF, g_VALUE, key, (int)m->slen, suffix, m->version);
		net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
	}

	//
	// Пишем в выходной буфер значение объекта с проверкой типа и захватом
	// ссылки на объект (ссылка будет освобождена в коде передачи данных
	// клиенту после отправки заданного блока данных)
	//
	switch (_o->type)
	{
		case MC_OBJECT:
			net_add_obj_iov (_wbuf, _o, value, m->vlen);
			break;

		default:
			panic ("%s: unknown tuple type:%"PRIu8, __func__, _o->type);
			break;
	}

	//
	// Пишем финальную строку
	//
	MC_ADD_IOV_LIT (g_CRLF, _wbuf);
}

/**
 * @brief Упаковка параметров во вновь созданную структуру @a tnt_object{MC_Object}
 *
 * Объекты с распределением 0 должны освобождаться только с использованием
 * mc_o_free.
 *
 * Мы всегда устанавливаем @a exptime, чтобы не копить мусор так как не можем
 * реализовать стратегию LRU из-за того, что в этом случае можем получить
 * непрогнозируемое расхождение лидера и фолловеров из-за разных конфигураций.
 */
static struct tnt_object*
mc_o_new (const char* _key, u32 _flags, u32 _exptime, u64 _version, u32 _vlen, const char* _value)
{
	if (_exptime == 0)
		_exptime = (cfg.memcached_expire_force > 0) ? cfg.memcached_expire_force*24*60*60 + ev_now () : 0;

	char suffix[43] = {0};
	snprintf (suffix, sizeof (suffix) - 1, " %"PRIu32" %"PRIu32, _flags, _vlen);

	int klen = strlen (_key) + 1;
	int slen = strlen (suffix);

	//
	// При сохранении объекта в выходном буфере с помощью mc_o_write всегда
	// используется вариант с подсчётом ссылок, поэтому всегда создаём объект
	// с поддержкой такого поведения (1)
	//
	struct tnt_object* o = object_alloc (MC_OBJECT, 1/*USE REF CNT*/, sizeof (struct MC_Object) + klen + slen + _vlen);
	object_incr_ref (o);

	struct MC_Object* m = mc_o_get (o);
	m->flags   = _flags;
	m->exptime = _exptime;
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
 * @brief Функция, обратная mc_o_new для удаления объекта
 *
 * Данная функция введена для того, чтобы обеспечить единую точку удаления
 * созданных объектов и иметь возможность быстро и без ошибок менять стратегию
 * создания/удаления объектов.
 */
static void
mc_o_free (struct tnt_object* _o)
{
	switch (_o->type)
	{
		case MC_OBJECT:
			object_decr_ref (_o);
			break;

		default:
			panic ("%s: unknown tuple type:%"PRIu8, __func__, _o->type);
			break;
	}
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
 * @brief Получить указатель на первый ключ в списке
 *
 * Каждый ключ завершается символом '\0', после возврата указатель @a _k указывает
 * на память за символом '\0' возвращённого ключа. Данная функция модифицирует как
 * параметр @a _k, так и память, на которую он указывает, поэтому повторно применить
 * данную функцию к уже обработанному списку ключей нельзя.
 */
static char*
memcached_keynext (char** _keys)
{
	char* r = *_keys;
	char* p;
	char* s;

	if (!r)
		return NULL;

	//
	// От начала ключа ищем первый пробельный символ
	//
	for (p = r; (*p != ' ') && (*p != '\r') && (*p != '\n'); ++p)
		;

	//
	// Конец ключа
	//
	s = p;

	//
	// Проматываем все пробелы после ключа
	//
	while (*p == ' ')
		++p;

	//
	// Если это не конец строки
	//
	if ((*p != '\r') && (*p != '\n'))
		*_keys = p;
	else
		*_keys = NULL;

	//
	// Отрезаем и возвращаем ключ
	//
	*s = '\0';
	return r;
}

/**
 * @brief Разобрать ключи из строки в список с ограничением на количество
 *
 * @return список ключей в формате:
 *     * {{u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0'), ..., {(u16)0}}.
 *
 * После выполнения данной функции @a _params->keys будет необратимо
 * разрушен и повторно разобран быть не может.
 */
static const u8*
memcached_keysparse (struct MC_Params* _params, int _keyscount)
{
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	const char* key = NULL;
	for (int i = 0; ((_keyscount == 0) || (i < _keyscount)) && (key = memcached_keynext (&_params->keys)); ++i)
	{
		u16 keylen = strlen (key) + 1;

		write_u16 (&b, keylen);
		tbuf_append (&b, key, keylen);
	}

	write_u16 (&b, 0);
	return b.ptr;
}


/**
 * @brief Длина списка ключей в байтах
 */
static int
memcached_keyslen (const u8* _keys)
{
	int keyslen = 0;
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
		keyslen += (sizeof (u16) + *(const u16*)_keys);

	keyslen += sizeof (u16);
	return keyslen;
}

/**
 * @brief Количество ключей в списке
 */
static int
memcached_keyscount (const u8* _keys)
{
	int kcount = 0;
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
		++kcount;

	return kcount;
}

/**
 * @brief Прочитать из буфера список ключей с проверкой соответствия формату
 *        и выхода за границы буфера
 */
static const u8*
memcached_keysread (struct tbuf* _b)
{
	assert (_b);

	//
	// Начало списка ключей
	//
	const u8* keys = _b->ptr;

	//
	// Проверяем список ключей и проматываем буфер
	//
	while (read_cstring_u16 (_b))
		;

	return keys;
}

/**
 * @brief Вывод записи в буфер @a _out из буфера @a _op в текстовом виде
 */
static void
memcached_print_row (struct tbuf* _out, u16 _tag, struct tbuf* _op)
{
	assert (_out);
	assert (_op);

	switch (_tag)
	{
		case mc_add_or_replace|TAG_SNAP:
		case mc_add_or_replace|TAG_WLOG:
			tbuf_append_lit (_out, "add_or_replace");
			while (tbuf_len (_op) > 0)
			{
				struct MC_Object* m = read_bytes (_op, sizeof (struct MC_Object));
				const char* key = read_bytes (_op, m->klen);
				if (key[m->klen - 1] != '\0')
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: key '%.*s' is not '\\0' terminated", __func__, (int)m->klen, key);
				(void)read_bytes (_op, m->slen);
				const char* v = read_bytes (_op, m->vlen);

				tbuf_printf (_out, " [exptime:%u key:%s value:%.*s]", m->exptime, key, (int)m->vlen, v);
			}
			break;

		case mc_erase_v00|TAG_WLOG:
			//
			// Проверяем, что последний ключ завершается '\0' чтобы гарантировать, что
			// дальнейший код не упадёт на strlen при выходе за границы буфера (это возможно,
			// так как целостность записи контролируется CRC32, который может иметь коллизии)
			//
			if (((const char*)_op->ptr)[tbuf_len (_op) - 1] != '\0')
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "%s: erase(v00) argument is not '\\0' terminated");

			tbuf_append_lit (_out, "erase(v00)");
			while (tbuf_len (_op) > 0)
				tbuf_printf (_out, " key:'%s'", (const char*)read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		case mc_erase|TAG_WLOG:
			tbuf_append_lit (_out, "erase");
			for (const u8* keys = memcached_keysread (_op); *(const u16*)keys; keys += (sizeof (u16) + *(const u16*)keys))
				tbuf_printf (_out, " key:'%s'", (const char*)(keys + sizeof (u16)));
			break;

		case mc_flush_all|TAG_WLOG:
			tbuf_printf (_out, "flush_all exptime:%f", *(ev_tstamp*)read_bytes (_op, sizeof (ev_tstamp)));
			break;

		default:
			tbuf_append_lit (_out, "!!!UNKNOWN!!!");
			return;
	}
}

/**
 * @brief Конструктор ключа индекса из заданного объекта
 */
static struct index_node*
memcached_dtor (struct tnt_object* _o, struct index_node* _n, void* _arg _unused_)
{
	assert (_o);
	assert (_n);

	_n->obj     = _o;
	_n->key.ptr = mc_o_key (mc_o_get (_o));

	return _n;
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
memcached_statsAddRead (u64 _bytes)
{
	g_mc_stats.bytes_read += _bytes;
}

void
memcached_statsAddWritten (u64 _bytes)
{
	g_mc_stats.bytes_written += _bytes;
}

/**
 * @brief Получение указателя на объект состояния по идентификатору
 *        шарда
 */
static Memcached*
memcached_getSelfByID (u16 _sid, bool _nothrow)
{
	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no such shard:%"PRIu16,
						  __func__, _sid);
	}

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
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no memcached shard:%"PRIu16,
						  __func__, _sid);
	}

	//
	// Проверяем статус
	//
	if ([self state] != SHARD_STATE_VALID_D)
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: shard:%"PRIu16" in invalid state:%"PRIi8,
						  __func__, _sid, [self state]);
	}

	return (Memcached*)self;
}

/**
 * @brief Полный размер @a iproto
 */
static inline size_t
iproto_size (const struct iproto* _req)
{
	return sizeof (*_req) + _req->data_len;
}

/**
 * @brief Полный размер @a iproto_reply
 */
static inline size_t
iproto_reply_size (const struct iproto_retcode* _reply)
{
	return sizeof (*_reply) + _reply->data_len - sizeof (_reply->ret_code);
}

/**
 * @brief Ожидание ответа либо прерывания либо таймаута
 */
static struct iproto*
memcached_mbox_timedwait (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	struct iproto_future* msg = mbox_timedwait (_mbox, 1, _timeout);
	return msg ? msg->msg : NULL;
}

/**
 * @brief Отправить @a iproto сообщение с ожиданием ответа
 */
static struct iproto*
memcached_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	if (iproto_mbox_send (&mbox, _peer, _msg, _iov, _iovcnt) == 0)
		return NULL;

	struct iproto* msg = memcached_mbox_timedwait (&mbox, cfg.memcached_iproto_timeout);
	iproto_mbox_release (&mbox);
	return msg;
}

static void memcached_init ();
static int memcached_config_check (struct octopus_cfg* _new);
static void memcached_config_reload (struct octopus_cfg* _old, struct octopus_cfg* _new);
static void memcached_print_row (struct tbuf* _out, u16 _tag, struct tbuf* _op);
static id<Executor> memcached_create (id<Shard> _shard);

//
// Гарантируем инициализацию модулей конфигурации и Recovery до данного
// модуля
//
static const char* g_module_depend_on[] = {"onlineconf", "recovery", NULL};
static struct tnt_module g_memcached_module =
{
	.name          = g_module_name,
	.version       = memcached_version_string,
	.depend_on     = g_module_depend_on,
	.init          = memcached_init,
	.check_config  = memcached_config_check,
	.reload_config = memcached_config_reload,
	.print_row     = memcached_print_row,
	.create        = memcached_create
};

/**
 * @brief Освобождение памяти кэша
 *
 * Данная функция выполняет очиску памяти блоками в фоновом режиме. Это
 * позволяет не блокировать инстанс на время выполнения очистки и максимально
 * быстро удалить объект состояния и связанный с ним шард, чтобы его можно
 * было использовать повторно.
 *
 * Того, что функция может не завершиться до завершения работы программы не
 * опасаемся, так как при завершении программы память будет освобождена
 * операционной системой и нам об этом беспокоиться уже не нужно. Однако
 * явное прерывание функции считаем программной ошибкой, освобождение памяти
 * не может быть прервано!
 *
 * Форк для выполнения снапшота с запущенной функцией не страшен, так как память
 * будет освобождена вместе с памятью всего процесса. Единственная неприятность
 * это сплит страниц памяти при её освобождении в основном процессе.
 */
static void
memcached_free_idx (CStringHash* _index, u32 _blimit)
{
	assert (_index);

	//
	// Выводим параметры запуска
	//
	say_debug ("%s: start %s(%"PRIu32") for cache size %"PRIu32" ...", __func__,
			   ((_blimit > 0) ? "async" : "sync"), _blimit, [_index size]);

	//
	// Удаляем объекты явно, так как они не будут удалены при удалении
	// индекса
	//
	for (u32 count = 0; [_index size] > 0; ++count)
	{
		//
		// Если задано асинхронное выполнение удаления, то каждые
		// _blimit записей отдаём управление
		//
		if ((_blimit > 0) && (count%_blimit == 0))
		{
			//
			// В случае прерывания операции паникуем, так как очистку
			// памяти прерывать нельзя
			//
			if (fiber_opdelay () < 0)
				panic ("%s: operation cancelled", __func__);
		}

		//
		// Берём любой объект и удаляем его из индекса и из памяти. Это
		// медленнее, чем сначала вычистить все объекты из памяти, а затем
		// удалить индекс, однако так мы получаем полный контроль над
		// асинхронностью очистки памяти, в том числе и индекса, для которого
		// контроль над очисткой не предусмотрен
		//
		// Здесь используется именно mc_o_free, а не memcached_oFree, так как
		// кэша к данному моменту уже нет и это просто отложенная чистка памяти
		//
		[_index iterator_init];
		struct tnt_object* o = [_index iterator_next];
		[_index remove:o];
		mc_o_free (o);
	}

	//
	// Удаляем сам индекс. Здесь он уже должен быть пуст
	//
	assert ([_index size] == 0);
	[_index free];

	say_debug ("%s: done", __func__);
}

/**
 * @brief Обёртка для вызова функции очистки кэша как нити
 */
static void
memcached_free_idx_fb (va_list _ap)
{
	say_debug ("%s", __func__);

	//
	// Кэш для очистки
	//
	CStringHash* index = va_arg (_ap, CStringHash*);
	//
	// Размер пакета обработки данных
	//
	u32 blimit = va_arg (_ap, u32);

	//
	// Выполняем удаление индекса
	//
	memcached_free_idx (index, blimit);

	say_debug ("%s: done", __func__);
}

/**
 * @brief Запускаем синхронное/асинхронное удаление кэша
 */
static void
memcached_free_idx_run (CStringHash* _index, int _blimit)
{
	say_debug ("%s", __func__);

	//
	// Если число записей в кэше больше лимита на выполнение длительной
	// операции, то удаление кэша будем делать асинхронно, чтобы не
	// блокировать работу инстанса
	//
	if ((_blimit > 0) && ([_index size] > (u32)_blimit))
	{
		//
		// Здесь обязательно должна быть создана нить, так как данных в кэше
		// больше, чем один блок освобождения памяти
		//
		if (!fiber_create ("memcached/free", memcached_free_idx_fb, _index, (u32)_blimit))
			panic ("%s: can't run memcached/free fiber", __func__);
	}
	//
	// Иначе очиску делаем синхронно в той же нити, что и вызов метода free
	// для Memcached
	//
	else
	{
		memcached_free_idx (_index, 0);
	}

	say_debug ("%s: done", __func__);
}

@implementation Memcached
/**
 * @brief Обновить объём используемой объектами оперативной памяти под данные
 */
static void
memcached_bytesUsage (Memcached* _self, struct tnt_object* _obj, int _sign)
{
	switch (_obj->type)
	{
		case MC_OBJECT:
			_self->m_stats.obj_bytes += _sign*(sizeof (struct tnt_object) +
												sizeof (struct MC_Object) +
												((struct MC_Object*)_obj->data)->klen +
												((struct MC_Object*)_obj->data)->slen +
												((struct MC_Object*)_obj->data)->vlen);
			break;

		default:
			panic ("%s: unknown object type:%"PRIu8, __func__, _obj->type);
			break;
	}

	_self->m_stats.slab_bytes += _sign*salloc_usable_size (_obj);
}

/**
 * @brief Создать новую запись в заданном кэше
 */
static struct tnt_object*
memcached_oNew (Memcached* _self, const char* _key, u32 _flags, u32 _exptime,
				u64 _version, u32 _vlen, const char* _value)
{
	struct tnt_object* o = mc_o_new (_key, _flags, _exptime, _version, _vlen, _value);

	memcached_bytesUsage (_self, o, +1);
	return o;
}

/**
 * @brief Удалить запись из заданного кэша
 */
static void
memcached_oFree (Memcached* _self, struct tnt_object* _o)
{
	memcached_bytesUsage (_self, _o, -1);
	mc_o_free (_o);
}

/**
 * @brief Восстановление данных в индексе
 */
static void
memcached_addOrReplaceOneOnly (Memcached* _self, struct MC_Object* _m)
{
	assert (_self);
	assert (_m);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [_self->m_index find:mc_o_key (_m)];
	if (oo && (oo->flags&(LOCKED|YIELD)))
		panic ("%s: object with key %s is locked", __func__, mc_o_key (_m));

	//
	// Добавляем или заменяем объект в индексе
	//
	[_self->m_index replace:memcached_oNew (_self, mc_o_key (_m), _m->flags, _m->exptime,
											_m->version, _m->vlen, mc_o_val (_m))];
	if (oo)
		memcached_oFree (_self, oo);
}

/**
 * @brief Удаление данных из индекса
 */
static void
memcached_eraseOneOnly (Memcached* _self, const char* _key)
{
	assert (_self);
	assert (_key);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [_self->m_index find:_key];
	if (oo && (oo->flags&(LOCKED|YIELD)))
		panic ("%s: can't find object with key %s or it is locked", __func__, _key);

	//
	// Удаляем объект
	//
	if (oo)
	{
		[_self->m_index remove:oo];
		memcached_oFree (_self, oo);
	}
}

/**
 * @brief Добавить или обновить объекты в индексе с записью информации в журнал
 *        с блокировками объектов от параллельной модификации
 *
 * @param[in] _oos массив указателей на предыдущие версии объектов. Если предыдущей
 *                 версии нет, то соответствующий указатель должен быть равен NULL
 * @param[in] _os массив указателей на новые версии объектов
 * @param[in] _n число указателей в массивах @a _oos и @a _os
 *
 * Объекты будут либо все успешно добавлены либо операция целиком не состоится.
 * При вызове данной функции принимается, что ей передаётся владение объектами
 * @a _os, так что вызывающая функция никакие ссылки чистить не должна, всё
 * буде очищено в данной функции есть ошибка или её нет.
 */
static int
memcached_addOrReplace (Memcached* _self, struct tnt_object* _oos[], struct tnt_object* _os[], int _n)
{
	assert (_self);
	assert (_oos);
	assert (_os);
	assert (_n > 0);

	//
	// Число объектов, для которых захвачены блокировки
	//
	int i = 0;
	@try
	{
		//
		// В реплику ничего не добавляем
		//
		if ([[_self shard] role] != SHARD_ROLE_LEADER)
			iproto_raise (ERR_CODE_NONMASTER, "is not a leader");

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
		if (![[_self shard] submit:mc_add_or_replace|TAG_WLOG len:tbuf_len (&b) data:b.ptr])
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

		//
		// Для всех старых и новых объектов
		//
		for (int j = 0; j < i; ++j)
		{
			//
			// Добавляем объект в индекс (блокировать его нет необходимости, так
			// как далее по коду он не используется и другие соединения могут его
			// модифицировать после добавления как угодно)
			//
			[_self->m_index replace:_os[j]];

			//
			// Если в индексе был объект с тем же ключом, то разблокируем его и
			// удаляем
			//
			if (_oos[j])
			{
				object_unlock (_oos[j]);
				memcached_oFree (_self, _oos[j]);
			}
		}
	}
	@catch (id e)
	{
		//
		// При ошибке разблокируем все старые объекты, они остаются
		// в индексе (этот код нормально сработает и при выбросе исключения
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
			memcached_oFree (_self, _os[j]);

		//
		// Пробрасываем ошибку дальше
		//
		@throw;
	}

	//
	// Подсчитываем только успешно выполненные команды модификации
	//
	++_self->m_stats.cmd_set;

	//
	// Число добавленных/модифицированных объектов
	//
	return i;
}

/**
 * @brief Удалить объекты из индекса с записью информации в журнал с блокировками
 *        объектов от параллельной модификации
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
	// Число объектов, для которых захвачены блокировки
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
		struct tbuf b = TBUF (NULL, 0, fiber->pool);
		for (int j = 0; j < i; ++j)
		{
			struct MC_Object* m = mc_o_get (_oos[j]);

			write_u16 (&b, m->klen);
			tbuf_append (&b, mc_o_key (m), m->klen);
		}
		write_u16 (&b, 0);

		//
		// Пишем запись об удалении объектов в журнал
		//
		if (![[_self shard] submit:mc_erase|TAG_WLOG len:tbuf_len (&b) data:b.ptr])
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

		//
		// Для всех удалённых объектов
		//
		for (int j = 0; j < i; ++j)
		{
			//
			// Удаляем объекты из индекса
			//
			[_self->m_index remove:_oos[j]];

			//
			// ... и из памяти
			//
			object_unlock (_oos[j]);
			memcached_oFree (_self, _oos[j]);
		}
	}
	@catch (id e)
	{
		//
		// При ошибке разблокируем все старые объекты, они остаются
		// в индексе (этот код нормально сработает и при выбросе исключения
		// при блокировке объектов, будут разблокированы только успешно
		// заблокированные объекты)
		//
		for (int j = 0; j < i; ++j)
			object_unlock (_oos[j]);

		//
		// Пробрасываем ошибку дальше
		//
		@throw;
	}

	//
	// Число реально удалённых объектов
	//
	return i;
}

/**
 * @brief Общая реализация команды SET
 */
static void
memcached_set_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime,
				  u32 _vlen, const char* _value, bool _noreply,
				  struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Проверяем размер значения
	//
	CHECK_VLEN (_vlen);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая и новая версии объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	struct tnt_object* o  = memcached_oNew (self, _key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Общая реализация команды ADD
 */
static void
memcached_add_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime,
				  u32 _vlen, const char* _value, bool _noreply,
				  struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Проверяем размер значения
	//
	CHECK_VLEN (_vlen);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (!mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_STORED, _wbuf);
		return;
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Общая реализация команды REPLACE
 */
static void
memcached_replace_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime,
					  u32 _vlen, const char* _value, bool _noreply,
					  struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Проверяем размер значения
	//
	CHECK_VLEN (_vlen);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_STORED, _wbuf);
		return;
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Общая реализация команды CAS
 */
static void
memcached_cas_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime, u64 _version,
				  u32 _vlen, const char* _value, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Проверяем размер значения
	//
	CHECK_VLEN (_vlen);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	//
	// Если такого объекта нет, то это ошибка, так как проверить версию
	// объекта невозможно
	//
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_FOUND, _wbuf);
		return;
	}
	//
	// Если версия, указанная для команды CAS не совпадает с версией объекта,
	// то это значит, что между его получением клиентом и попыткой его изменить
	// он был изменён другим клиентом. Это ошибка
	//
	if (mc_o_version (oo) != _version)
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_EXISTS, _wbuf);
		return;
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, _flags, _exptime, _version + 1, _vlen, _value);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Общая реализация команды APPEND
 */
static void
memcached_append_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime, i8 _back,
					 u32 _vlen, const char* _value, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_STORED, _wbuf);
		return;
	}

	//
	// Получаем предыдущую версию
	//
	struct MC_Object* m = mc_o_get (oo);

	//
	// Проверяем суммарный размер нового значения
	//
	CHECK_VLEN (m->vlen + _vlen);

	//
	// Компонуем новое значение в зависимости от флага @ _back
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&b, m->vlen + _vlen);
	if (_back > 0)
	{
		tbuf_append (&b, mc_o_val (m), m->vlen);
		tbuf_append (&b, _value, _vlen);
	}
	else
	{
		tbuf_append (&b, _value, _vlen);
		tbuf_append (&b, mc_o_val (m), m->vlen);
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, _flags, _exptime, mc_o_version (oo) + 1, tbuf_len (&b), b.ptr);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Общая реализация команды INC
 */
static void
memcached_inc_do (u16 _sid, const char* _key, i8 _sign, u64 _value, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_FOUND, _wbuf);
		return;
	}

	//
	// Получаем предыдущую версию и создаём буфер для формирования
	// нового значения из значения предыдущей версии и нового
	// значения
	//
	struct MC_Object* m = mc_o_get (oo);
	if (!memcached_is_numeric (mc_o_val (m), m->vlen))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_CLIENT_ERROR, _wbuf);
		return;
	}

	//
	// Преобразуем строку в значение
	//
	u64 value = memcached_natoq (mc_o_val (m), mc_o_val (m) + m->vlen);

	//
	// Меняем значение в соответствии с параметрами
	//
	if (_sign > 0)
	{
		value += _value;
	}
	else
	{
		if (_value > value)
			value = 0;
		else
			value -= _value;
	}

	//
	// Преобразуем новое значение обратно в строку
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&b, "%"PRIu64, value);

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, m->flags, m->exptime, mc_o_version (oo) + 1, tbuf_len (&b), b.ptr);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	//
	// Возвращаем новое значение
	//
	if (!_noreply)
	{
		net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
		MC_ADD_IOV_LIT (g_CRLF, _wbuf);
	}
}

/**
 * @brief Общая реализация команды TOUCH
 */
static void
memcached_touch_do (u16 _sid, const char* _key, u32 _exptime, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_FOUND, _wbuf);
		return;
	}

	//
	// Получаем предыдущую версию
	//
	struct MC_Object* m = mc_o_get (oo);

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, m->flags, _exptime, m->version + 1, m->vlen, mc_o_val (m));

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_TOUCHED, _wbuf);
}

/**
 * @brief Общая реализация команды DELETE
 */
static void
memcached_del_do (u16 _sid, const char* _key, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_FOUND, _wbuf);
		return;
	}

	//
	// Удаляем объект
	//
	memcached_erase (self, &oo, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_DELETED, _wbuf);
}

/**
 * @brief Общая реализация команды GET/GETS
 */
static void
memcached_get_do (u16 _sid, const u8* _keys, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_keys);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Число ненайденных объектов (для статистики)
	//
	u64 misses = 0;
	//
	// Число найденных объектов (для статистики)
	//
	u64 hits = 0;

	//
	// Находим объекты для всех заданных ключей
	//
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
	{
		struct tnt_object* o = [self->m_index find:(const char*)(_keys + sizeof (u16))];
		if (mc_o_missed (o))
		{
			++misses;
			continue;
		}

		++hits;
		mc_o_write (o, _nover, _wbuf);
	}

	//
	// Статистика
	//
	++self->m_stats.cmd_get;
	self->m_stats.get_misses += misses;
	self->m_stats.get_hits   += hits;

	//
	// Финишную строку выводим всегда
	//
	MC_ADD_IOV_LIT (g_END, _wbuf);
}

/**
 * @brief Общая реализация команды GAT/GATS
 *
 * Здесь нельзя использовать пару memcached_touch_do/memcached_get_do,
 * даже если сделать memcahced_touch_do многоключевой, так как в GAT/GATS
 * не требуется, чтобы обязательно присутствовали объекты для всех заданных
 * ключей, что может привести к следующей ситуации:
 *     1) какой-то из ключей отсутствует в индексе;
 *     2) мы его пропускаем и повисаем на сабмите для других ключей;
 *     3) пока мы висели на сабмите завершилась предыдущая команда,
 *        которая добавила отсутствующий ключ;
 *     4) после выхода из сабмита memcached_get_do выдаст данные для
 *        объекта, для которого touch не был сделал.
 *
 * Поэтому мы здесь выдаём данные только для тех объектов, для которых
 * ранее был сделан touch. Если какой-то ключ появился после того, как
 * мы повисли на сабмит, то данные по нему пользователю выданы не будут.
 */
static void
memcached_gat_do (u16 _sid, const u8* _keys, u32 _exptime, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_keys);
	assert (_wbuf);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Буфер для хранения указателей на предыдущие версии объектов. Сразу
	// резервируем место под 10 указателей
	//
	struct tbuf bold = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&bold, sizeof (struct tnt_object*)*10);

	//
	// Число ненайденных объектов (для статистики)
	//
	u64 misses = 0;
	//
	// Число найденных объектов (для статистики)
	//
	u64 hits = 0;

	//
	// Находим объекты для всех заданных ключей, если они есть
	//
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
	{
		struct tnt_object* oo = [self->m_index find:(const char*)(_keys + sizeof (u16))];
		if (mc_o_missed (oo))
		{
			++misses;
			continue;
		}

		//
		// Пишем в буфер указатель на найденный объект
		//
		++hits;
		tbuf_append (&bold, &oo, sizeof (oo));
	}

	//
	// Если есть объекты для touch/get
	//
	if (tbuf_len (&bold) > 0)
	{
		//
		// Буфер для хранения указателей на новые версии объектов. Сразу
		// резервируем место под все указатели
		//
		struct tbuf bnew = TBUF (NULL, 0, fiber->pool);
		tbuf_ensure (&bnew, tbuf_len (&bold));

		//
		// Заполняем буфер новыми версиями объектов (копиями старых с новым
		// значением exptime)
		//
		@try
		{
			for (struct tnt_object** oo = bold.ptr; oo < (struct tnt_object**)bold.end; ++oo)
			{
				struct MC_Object*  m = mc_o_get (*oo);
				struct tnt_object* o = memcached_oNew (self, mc_o_key (m), m->flags, _exptime, m->version + 1, m->vlen, mc_o_val (m));

				tbuf_append (&bnew, &o, sizeof (o));
			}
		}
		@catch (id e)
		{
			for (struct tnt_object** o = bnew.ptr; o < (struct tnt_object**)bnew.end; ++o)
				memcached_oFree (self, *o);
			@throw;
		}

		//
		// Выполняем замену объектов
		//
		memcached_addOrReplace (self, bold.ptr, bnew.ptr, tbuf_len (&bold)/sizeof (struct tnt_object*));

		//
		// Передаём данные по новым версиям объектов пользователю
		//
		for (struct tnt_object** o = bnew.ptr; o < (struct tnt_object**)bnew.end; ++o)
			mc_o_write (*o, _nover, _wbuf);
	}

	//
	// Статистика
	//
	++self->m_stats.cmd_get;
	self->m_stats.get_misses += misses;
	self->m_stats.get_hits   += hits;

	//
	// Финишную строку выводим всегда
	//
	MC_ADD_IOV_LIT (g_END, _wbuf);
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
	// Из-за того, что сброс @a exptime выполняется с задержкой перед
	// выполнением действий надо убедиться, что шард ещё на месте и
	// это наш шард
	//
	if (self == memcached_getSelfByID ([[self shard] id], true))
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
 * @brief Общая реализация команды FLUSH_ALL
 */
static void
memcached_flushAll_do (u16 _sid, i32 _delay, bool _noreply, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Проверяем параметр
	//
	if (_delay < 0)
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_CLIENT_ERROR, _wbuf);
		return;
	}

	//
	// Вычисляем время сброса параметров. Именно оно будет записано в журнал
	//
	ev_tstamp deadline = ev_now () + (ev_tstamp)_delay;

	//
	// В реплику ничего не добавляем и не меняем
	//
	if ([[self shard] role] != SHARD_ROLE_LEADER)
		iproto_raise (ERR_CODE_NONMASTER, "not leader");

	//
	// Пишем команду сброса exptime для всех объектов с указанием абсолютного
	// времени относительно получения команды
	//
	if (![[self shard] submit:mc_flush_all|TAG_WLOG len:sizeof (deadline) data:&deadline])
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%s: can't submit to WLOG", __func__);

	//
	// Запускаем нить сброса exptime для всех объектов
	//
	fiber_create ("memcached/exptime_reset", memcached_exptime_reset, self, deadline);
	MC_ADD_IOV_LIT_NR (_noreply, g_OK, _wbuf);
}

/**
 * @brief Общая реализация команды STATS
 */
static void
memcached_stats_do (u16 _sid, struct netmsg_head* _wbuf)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&out, "STAT config %s"CRLF, cfgFileName ());
	tbuf_printf (&out, "STAT pid %"PRIu32 CRLF, (u32)getpid ());
	tbuf_printf (&out, "STAT time %"PRIu32 CRLF, (u32)ev_now ());
	tbuf_printf (&out, "STAT uptime %"PRIu32 CRLF, (u32)tnt_uptime ());
	tbuf_printf (&out, "STAT pointer_size %zu"CRLF, sizeof (void*)*8/*bits*/);
	tbuf_printf (&out, "STAT threads 1"CRLF);
	[self info:&out pfx:"STAT " dlm:" " sfx:CRLF];
	tbuf_append_lit (&out, g_END);

	net_add_iov (_wbuf, out.ptr, tbuf_len (&out));
}

/**
 * @brief Команда для поддержки репликации записей между шардами
 *
 * По реализации это аналог команды CAS за исключением:
 *     * версия нового объекта берётся не из предыдущего запроса, а из данных
 *       того инстанса, который передаёт данную реплику;
 *     * добавление записи происходит в любом случае, даже если запись в данном
 *       шарде на данном инстансе отсутствовала;
 *     * изменение записи происходит только если локальная версия объекта
 *       строго меньше присланной версии.
 */
static void
memcached_store_do (u16 _sid, const char* _key, u32 _flags, u32 _exptime, u64 _version,
					u32 _vlen, const char* _value, bool _noreply, struct netmsg_head* _wbuf)
{
	assert (_key);
	assert (_wbuf);

	//
	// Проверяем размер значения
	//
	CHECK_VLEN (_vlen);

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Предыдущая версия объекта. Если объект отсутствует, то его версия
	// считается равной нулю
	//
	u64 version = 0;
	struct tnt_object* oo = [self->m_index find:_key];
	if (!mc_o_missed (oo))
		version = mc_o_version (oo);

	//
	// Если локальная версия объекта больше или равна присланной, то замена
	// не выполняется
	//
	if (version >= _version)
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_STORED, _wbuf);
		return;
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = memcached_oNew (self, _key, _flags, _exptime, _version, _vlen, _value);

	//
	// Выполняем замену объекта
	//
	memcached_addOrReplace (self, &oo, &o, 1);
	MC_ADD_IOV_LIT_NR (_noreply, g_STORED, _wbuf);
}

/**
 * @brief Нить обхода индекса для удаления устаревших записей
 *
 * Данная функция запускается при переходе объекта состояния в *VALID и
 * останавливается при переходе в любые другие состояния. Она очищает не более
 * чем cfg.memcached_expire_per_loop объектов за раз пытаясь равномерно ходить
 * по всему индексу.
 *
 * Данная нить запускается и на лидере и на фолловерах и удаляет объекты только
 * из индекса, без записи в журнал. Таким образом нет задержки на приход записей
 * с лидера на фолловеры и уменьшается объём журнала. При этом могут наблюдаться
 * некоторые расхождения на фолловерах относительно лидера. Однако поскольку все
 * команды у нас с проверкой наличия/отсутствия записей, то это на работу
 * инстансов не сильно влияет, при этом гарантируется постепенное схождение
 * состояния индекса на всех копиях шарда из-за одинакового алгоритма работы
 * данной нити.
 */
static void
memcached_expire (va_list _ap)
{
	Memcached* self = va_arg (_ap, Memcached*);
	assert (!self->m_expire);

	if (cfg.memcached_no_expire)
		return;

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили,
	// пока данная процедура не завершится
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
		// Ждём заданное время или прерывания, если нас явно попросили о прерывании,
		// то завершаем цикл
		//
		if (fiber_sleep (delay) < 0)
			break;

		//
		// Проверяем, что шард не поменялся. Из-за наличия ожидания мы обязаны это
		// сделать, чтобы предотвратить работу функции с удалённым шардом. Вообще-то
		// такого случиться не должно, так как шард должен перевести нас в состояние
		// SHARD_STATE_INITIAL и данная нить должна быть остановлена, поэтому ставим
		// assert, а не сообщение об ошибке
		//
		assert (self == memcached_getSelfByID ([[self shard] id], true));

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
			// раз. Объекты "привидения" (GHOST) тоже удаляем
			//
			if (o->flags&(LOCKED|YIELD))
				continue;

			//
			// Удаляем объект из индекса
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

	//
	// Создаём кэш. Чтобы не заморачиваться с настройкой конфигурации индекса
	// "вручную" настраиваем конструктор ключа индекса из объекта
	//
	m_index = [[CStringHash alloc] init:NULL dtor:NULL];
	m_index->dtor = memcached_dtor;

	memset (&m_stats, 0, sizeof (m_stats));
	m_expire = nil;

	return self;
}

-(const struct tnt_module*)
module
{
	return &g_memcached_module;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	@try
	{
		switch (_tag)
		{
			case shard_state|TAG_SYS:
				[super apply:_tag len:_len data:_data];

				if ([self state] == SHARD_STATE_VALID)
				{
					say_debug ("%s: set valid state of memcached", __func__);
					if (!m_expire)
						fiber_create ("memcached/expire", memcached_expire, self);
				}
				else
				{
					say_debug ("%s: set state %"PRIi8" of memcached", __func__, [self state]);
					if (m_expire)
						resume (m_expire, NULL);
				}
				break;

			//
			// Записи с истёкшим сроком действия не удаляем для того чтобы
			// корректно отрабатывали последующие команды удаления записей
			// из журнала. Записи с истёкшим сроком действия будут удалены
			// процедурой очистки кэша от устаревших записей после полного
			// запуска шарда
			//
			case mc_add_or_replace|TAG_SNAP:
			case mc_add_or_replace|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				while (tbuf_len (&op) > 0)
				{
					struct MC_Object* m = read_bytes (&op, sizeof (struct MC_Object));
					(void)read_bytes (&op, mc_o_len (m) - sizeof (*m));
					if (mc_o_key (m)[m->klen - 1] != '\0')
						iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: key '%.*s' is not '\\0' terminated",
										  __func__, (int)m->klen, mc_o_key (m));

					say_debug ("%s: ADD_OR_REPLACE key:'%s'", __func__, mc_o_key (m));
					memcached_addOrReplaceOneOnly (self, m);
				}
				break;
			}

			//
			// Предыдущая версия команды удаления, где ключи в списке разделены
			// символом '\0', что приводит к невозможности определить длину
			// ключа не попытавшись прочитать весь ключ до чтения ключа из
			// буфера. Что может привести к падению программы из-за выхода за
			// пределы буфера если список ключей сформирован некорректно
			//
			// Можно решить эту проблему посимвольным чтением, но это очень
			// неудобно
			//
			case mc_erase_v00|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				//
				// Проверяем, что последний ключ завершается '\0' чтобы гарантировать,
				// что дальнейший код не упадёт на strlen при выходе за границы буфера
				// (это возможно, так как целостность записи контролируется CRC32,
				// которая может иметь коллизии)
				//
				if (((const char*)op.ptr)[tbuf_len (&op) - 1] != '\0')
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "%s: ERASE(v00) argument is not '\\0' terminated");

				while (tbuf_len (&op) > 0)
				{
					const char* key = read_bytes (&op, strlen (op.ptr) + 1);

					say_debug3 ("%s: ERASE(v00) key:'%s'", __func__, key);
					memcached_eraseOneOnly (self, key);
				}
				break;
			}

			//
			// Новая версия команды удаления, в которой ключи записаны как
			// {u16 len, char data[len]}, data[len - 1] == '\0' с len == 0,
			// как признаком конца списка
			//
			// Этот вариант позволяет гарантировать безопасность разбивки
			// списка ключей на части с контролем их корректности
			//
			case mc_erase|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				for (const u8* keys = memcached_keysread (&op); *(const u16*)keys; keys += (sizeof (u16) + *(const u16*)keys))
				{
					if (((const char*)(keys + sizeof (u16)))[*(const u16*)keys - 1] != '\0')
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "ERASE key is not '\0' terminated");
					say_debug3 ("%s: ERASE key:'%s'", __func__, (const char*)(keys + sizeof (u16)));
					memcached_eraseOneOnly (self, (const char*)(keys + sizeof (u16)));
				}
				break;
			}

			case mc_flush_all|TAG_WLOG:
				if (_len != sizeof (ev_tstamp))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "FLUSH_ALL argument is not ev_tstamp");
				say_debug3 ("%s: FLUSH ALL at:%f", __func__, *(ev_tstamp*)_data);
				fiber_create ("memcached/exptime_reset", memcached_exptime_reset, self, *(ev_tstamp*)_data);
				break;

			default:
				break;
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s[%"PRIu16":%s]: %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];

		[self apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID];
	}
	@catch (Error* e)
	{
		say_error ("%s:%s", __func__, e->reason);
		[e release];

		[self apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID];
	}
	@catch (id e)
	{
		say_error ("%s:%s", __func__, "unknown error");
		[e free];

		[self apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID];
	}
}

-(void)
info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx
{
	assert (_out && _pfx && _dlm && _sfx);

	tbuf_printf (_out, "%slimit_maxbytes%s%"PRIu64"%s", _pfx, _dlm, (u64)(cfg.slab_alloc_arena*(1 << 30)), _sfx);
	tbuf_printf (_out, "%scurr_connections%s%"PRIu32"%s", _pfx, _dlm, g_mc_stats.curr_connections, _sfx);
	tbuf_printf (_out, "%stotal_connections%s%"PRIu32"%s", _pfx, _dlm, g_mc_stats.total_connections, _sfx);
	tbuf_printf (_out, "%sconnection_structures%s%"PRIu32"%s", _pfx, _dlm, g_mc_stats.curr_connections, _sfx); /* lie a bit */
	tbuf_printf (_out, "%sbytes_read%s%"PRIu64"%s", _pfx, _dlm, g_mc_stats.bytes_read, _sfx);
	tbuf_printf (_out, "%sbytes_written%s%"PRIu64"%s", _pfx, _dlm, g_mc_stats.bytes_written, _sfx);
	tbuf_printf (_out, "%scmd_set%s%"PRIu64"%s", _pfx, _dlm, m_stats.cmd_set, _sfx);
	tbuf_printf (_out, "%scmd_get%s%"PRIu64"%s", _pfx, _dlm, m_stats.cmd_get, _sfx);
	tbuf_printf (_out, "%sget_hits%s%"PRIu64"%s", _pfx, _dlm, m_stats.get_hits, _sfx);
	tbuf_printf (_out, "%sget_misses%s%"PRIu64"%s", _pfx, _dlm, m_stats.get_misses, _sfx);
	tbuf_printf (_out, "%sevictions%s%"PRIu64"%s", _pfx, _dlm, m_stats.evictions, _sfx);
	tbuf_printf (_out, "%smemcached_obj_bytes%s%"PRIu64"%s", _pfx, _dlm, m_stats.obj_bytes, _sfx);
	tbuf_printf (_out, "%smemcached_slab_bytes%s%"PRIu64"%s", _pfx, _dlm, m_stats.slab_bytes, _sfx);
	tbuf_printf (_out, "%smemcached_index_size%s%"PRIu32"%s", _pfx, _dlm, [m_index size], _sfx);
	tbuf_printf (_out, "%smemcached_index_slots%s%"PRIu32"%s", _pfx, _dlm, [m_index slots], _sfx);
	tbuf_printf (_out, "%smemcached_index_bytes%s%"PRIu64"%s", _pfx, _dlm, [m_index bytes], _sfx);
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn
{
	assert (_snap);
	assert (_ssn > 0);

	title ("dumper of pid %"PRIu32": dumping actions", getppid ());

	//
	// Идентификатор шарда
	//
	u16 sid = [[self shard] id];

	//
	// Номер состояния шарда
	//
	u64 scn = [[self shard] scn];
	if (!scn)
		return 0;

	[m_index iterator_init];
	struct tnt_object* o = NULL;
	for (u64 i = 1; (o = [m_index iterator_next]); ++i)
	{
		struct MC_Object* m = mc_o_get (o);
		if (!xlog_append (_snap, sid, scn, ++_ssn, mc_add_or_replace|TAG_SNAP, mc_o_len (m), m))
		{
			say_error ("%s: can't write data into WLOG", __func__);
			return 0;
		}

		if (i%100000 == 0)
		{
			say_info ("%s, %.1fM rows written", __func__, i/1000000.0);
			title ("dumper of pid %"PRIu32": dumping actions (%.1fM  rows)", getppid (), i/1000000.0);
		}
	}

	return _ssn;
}

-(id)
free
{
	//
	// Останавливаем нить чистки устаревших данных
	//
	if (m_expire)
		resume (m_expire, NULL);

	//
	// Запускаем освобождение памяти кэша
	//
	memcached_free_idx_run (m_index, cfg.long_op_batch_limit);

	//
	// Очищаем память объекта состояния вне зависимости от того, очищен уже
	// кэш или он передан для очистки в отдельную нить
	//
	return [super free];
}
@end

/**
 * @brief @a iproto обработчик команды SET
 *
 * Принимает следующие параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца запроса].
 */
static void
memcached_set_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем временный буфер, который будет использоваться для
	// формирования ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и передавать управление другим нитям, которые
	// могут работать с тем же самым буфером (в том числе и нитям отправки данных
	// из этого буфера). То есть мало того, что может возникнуть интерференция
	// с другими данными, так ещё и изначально в буфер записывается ответ с
	// некорректной длиной (так как реальная длина ещё не известна) и если в
	// этот момент данные отправить, то получатель будет ждать от нас то, чего
	// нет
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	// Все данные в буфер должны помещаться последовательно в том порядке, в каком
	// должны быть отправлены пользователю
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос с записью результата во временный буфер
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);

		memcached_set_do (_req->shard_id, key, flags, exptime, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	// Здесь будет выполнен пересчёт длины ответа и соответствующим образом
	// исправлен заголовок. Только после этого данный ответ можно переносить
	// в итоговый буфер для отправки
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер для отправки
	//
	// Здесь можно не чистить временный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё находится
	// в буфере для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_set (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	//
	// Выполняем данную секцию в режиме разделяемой блокировки шарда
	// для согласования с остальными операциями над шардом. Обработчики
	// протокола @a iproto так оборачивать не надо, это будет сделано
	// автоматически диспетчером @a iproto запросов
	//
	rlock (rcvr_lock (_sid));
	@try
	{
		//
		// Список ключей, который должен состоять из единственного ключа
		//
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		//
		// Локальный шард
		//
		id<Shard> shard = rcvr_shard (_sid);
		//
		// Соединение с лидером шарда
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_set_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
							  _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQ_SET, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа или таймаута соединения
			//
			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);

			//
			// Отдаём клиенту результат, который прислал сервер
			//
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		//
		// Иначе выполнить команду невозможно
		//
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды ADD
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_add_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);

		memcached_add_do (_req->shard_id, key, flags, exptime, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_add (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_add_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
							  _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_ADD, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды REPLACE
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u8  value[до конца буфера].
 */
static void
memcached_replace_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);

		memcached_replace_do (_req->shard_id, key, flags, exptime, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_replace (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_replace_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
								  _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_REPLACE, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды CAS
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u64 version - версия для проверки;
 *     * u8  value[до конца буфера].
 */
static void
memcached_cas_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);
		u64 version = read_u64 (&req);

		memcached_cas_do (_req->shard_id, key, flags, exptime, version, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_cas (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_cas_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
							  _params->value, _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_CAS, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{&_params->value  , sizeof (_params->value)         },
					{_params->data    , _params->bytes                  }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды APPEND
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * i8  back;
 *     * u8  value[до конца буфера].
 */
static void
memcached_append_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);
		i8  back    = read_i8  (&req);

		memcached_append_do (_req->shard_id, key, flags, exptime, back, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_append (u16 _sid, struct MC_Params* _params, i8 _back, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_append_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
								 _back, _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_APPEND, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{&_back           , sizeof (_back)                  },
					{_params->data    , _params->bytes                  }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды INC
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * i8  sign;
 *     * u64 value - изменение значения.
 *
 * @return новое значение в виде строки или сообщение об ошибке.
 */
static void
memcached_inc_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		i8  sign  = read_i8  (&req);
		u64 value = read_u32 (&req);

		memcached_inc_do (_req->shard_id, key, sign, value, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_inc (u16 _sid, struct MC_Params* _params, i8 _sign, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_inc_do (_sid, (const char*)(keys + sizeof (u16)), _sign, _params->value, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_INC, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys    , sizeof (u16) + *(const u16*)keys},
					{&_sign         , sizeof (_sign)                  },
					{&_params->value, sizeof (_params->value)         }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды TOUCH
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 exptime.
 */
static void
memcached_touch_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 exptime = read_u32 (&req);

		memcached_touch_do (_req->shard_id, key, exptime, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_touch (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_touch_do (_sid, (const char*)(keys + sizeof (u16)), _params->exptime, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_TOUCH, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->exptime, sizeof (_params->exptime)       }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды DELETE
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0').
 */
static void
memcached_del_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);

		memcached_del_do (_req->shard_id, key, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_del (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 1);
		if (memcached_keyscount (keys) != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be 1)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_del_do (_sid, (const char*)(keys + sizeof (u16)), _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_DEL, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys, sizeof (u16) + *(const u16*)keys}
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды GET/GETS
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {{u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0'), ..., {(u16)0}}.
 *     * i8 nover.
 */
static void
memcached_get_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));

	//
	// Поскольку данная процедура нигде не подвисает на блокировках, то
	// сразу пишем ответ в итоговый буфер. Пока мы сами не отдадим управление
	// по завершению работы процедуры никакие другие нити не вклинятся и
	// ничего не порушат и не отправят
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const u8* keys = memcached_keysread (&req);
		i8 nover = read_i8 (&req);

		memcached_get_do (_req->shard_id, keys, nover, _wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)

	iproto_reply_fixup (_wbuf, reply);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_get (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	//
	// Поскольку команда get выполняется в режиме NONBLOCK, то для неё
	// не нужно выполнять блокировку шарда
	//
	@try
	{
		const u8* keys = memcached_keysparse (_params, 0);
		if (memcached_keyscount (keys) == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be greater than 0)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		//
		// Команда будет отправлена лидеру шарда только в том случае, если
		// локальных данных у нас по нему нет, так как данную команду может
		// выполнить и фолловер
		//
		if (shard)
		{
			memcached_get_do (_sid, keys, _nover, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_GET, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys, memcached_keyslen (keys)},
					{&_nover    , sizeof (_nover)         }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (false, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @a iproto обработчик команды GAT/GATS
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {{u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0'), ..., {(u16)0}}.
 *     * u32 exptime;
 *     * i8 nover.
 */
static void
memcached_gat_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const u8* keys = memcached_keysread (&req);
		u32 exptime = read_u32 (&req);
		i8  nover   = read_i8  (&req);

		memcached_gat_do (_req->shard_id, keys, exptime, nover, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_gat (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		const u8* keys = memcached_keysparse (_params, 0);
		if (memcached_keyscount (keys) == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be greater than 0)",
							  __func__, memcached_keyscount (keys));

		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_gat_do (_sid, keys, _params->exptime, _nover, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_GAT, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , memcached_keyslen (keys) },
					{&_params->exptime, sizeof (_params->exptime)},
					{&_nover          , sizeof (_nover)          }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (false, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды FLUSH_ALL
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * i32 delay - задержка в секундах до реального сброса exptime всех
 *                   объектов.
 */
static void
memcached_flushAll_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		i32 delay = read_i32 (&req);

		memcached_flushAll_do (_req->shard_id, delay, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_flushAll (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	rlock (rcvr_lock (_sid));
	@try
	{
		id<Shard> shard = rcvr_shard (_sid);
		struct iproto_egress* proxy = rcvr_proxy (_sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_flushAll_do (_sid, _params->delay, _params->noreply, _wbuf);
		}
		else if (proxy)
		{
			struct iproto msg = {MC_REQ_FLUSH_ALL, {_sid}, 0, 0};
			struct iovec data[] =
				{
					{&_params->delay, sizeof (_params->delay)}
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);
			MC_ADD_IOV_FROM_REPLY (_params->noreply, reply, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf);
	runlock (rcvr_lock (_sid));
}

/**
 * @brief @a iproto обработчик команды STATS
 *
 * Никаких параметров не принимает. Данная команда как внутренняя
 * не используется, однако она реализована для возможных средств
 * контроля и сбора статистики о работе серверов.
 */
static void
memcached_stats_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	@try
	{
		memcached_stats_do (_req->shard_id, _wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)

	iproto_reply_fixup (_wbuf, reply);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_stats (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);
	(void)_params;

	@try
	{
		id<Shard> shard = rcvr_shard (_sid);
		if (shard)
		{
			memcached_stats_do (_sid, _wbuf);
		}
		else
		{
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16, _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)
}

void
memcached_version (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);
	(void)_sid;
	(void)_params;

	//
	// Команду может выполнить любой инстанс, даже если на нём нет шарда
	//
	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&out, "VERSION %s"CRLF, octopus_version ());

	net_add_iov (_wbuf, out.ptr, tbuf_len (&out));
}

/**
 * @brief @a iproto обработчик команды принудительного сохранения данных
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0');
 *     * u32 flags;
 *     * u32 exptime { 0 - без устаревания };
 *     * u64 version - версия для проверки;
 *     * u8  value[до конца буфера].
 *
 * Для данной команды существует только @a iproto версия.
 */
static void
memcached_store_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_statsAddRead (iproto_size (_req));
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);
		u64 version = read_u64 (&req);

		memcached_store_do (_req->shard_id, key, flags, exptime, version, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	iproto_reply_fixup (&wbuf, reply);
	netmsg_concat (_wbuf, &wbuf);
	memcached_statsAddWritten (iproto_reply_size (reply));
}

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

	//
	// Соединение с клиентом
	//
	int fd = va_arg (_ap, int);
	//
	// Шард для выполнения команд
	//
	u16 sid = (u16)va_arg (_ap, uintptr_t);

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответов
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, &g_memcached_wbuf_ctx);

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
				break;

			//
			// Проверяем закрытие соединения по Ctrl-D
			//
			if ((tbuf_len (&rbuf) > 0) && (*(char*)(rbuf.ptr) == 0x04)/*Ctrl-D*/)
			{
				say_debug ("%s, got Ctrl-D, closing connection", __func__);
				break;
			}

		dispatch:
			//
			// Разбираем и выполняем команды из буфера
			//
			p = memcached_dispatch (sid, fd, &rbuf, &wbuf);

			//
			// Не удалось разобрать ни одной команды, переходим к ожиданию
			// данных от пользователя
			//
			if ((p == 0) && (batch_count == 0))
				continue;

			//
			// Команда разобрана и успешно или не успешно, но выполнена
			//
			if (p > 0)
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
			memcached_statsAddWritten (wbuf.bytes);
			r = fiber_writev (fd, &wbuf);
			if (r < 0)
			{
				say_debug ("%s, flush_output failed, closing connection", __func__);
				break;
			}

			//
			// Если команду разобрать не удалось
			//
			if (p < 0)
			{
				say_debug ("%s, negative dispatch, closing connection", __func__);
				break;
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

			//
			// Чтобы избежать блокировки работы сервера постоянными неблокирующимися
			// запросами (типа show info) вводим принудительную передачу управления
			// после обработки каждого блока команд до появления данных на сокете
			//
			if (fiber_io_ready (fd, EV_READ, 0) < 0)
				break;
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s[%"PRIu16":%s]: %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];
	}
	@catch (Error* e)
	{
		say_warn ("%s:%s", __func__, e->reason);
		[e release];
	}
	@catch (id e)
	{
		say_warn ("%s:%s", __func__, "unknown error");
		[e free];
	}
	@finally
	{
		palloc_unregister_gc_root (fiber->pool, &rbuf);
		netmsg_head_dealloc (&wbuf);
		close (fd);

		--g_mc_stats.curr_connections;
	}
}

/**
 * @brief Принять входящее соединение по протоколу memcached
 */
static void
memcached_accept (int _fd, void* _data, struct tcp_server_state* _state _unused_)
{
	//
	// Здесь создание нити не проверяем, так как она может выполнить работу
	// за один проход и завершиться, что означает, что нить не была создана,
	// но не означает, что работа не выполнена
	//
	fiber_create ("memcached/handler", memcached_handler, _fd, _data);
}

/**
 * @brief Завершение инициализации после загрузки локальных данных
 */
static void
memcached_init_finalize (struct iproto_service* _primary, struct iproto_service* _secondary, void* _data _unused_)
{
	//
	// Регистрируем собственные @a iproto обработчики для команд
	// сохранения/получения данных
	//
	// Поскольку протокол @a iproto используется нами как вспомогательное
	// средство для переадресации запросов на лидер шарда, то регистрируем
	// его обработчики только для локального выполнения чтобы исключить
	// не нужную здесь повторную переадресацию
	//
	service_register_iproto (_primary, MC_REQ_SET      , memcached_set_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_ADD      , memcached_add_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_REPLACE  , memcached_replace_cb , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_CAS      , memcached_cas_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_APPEND   , memcached_append_cb  , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_INC      , memcached_inc_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_TOUCH    , memcached_touch_cb   , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_DEL      , memcached_del_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_GET      , memcached_get_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE|IPROTO_NONBLOCK);
	service_register_iproto (_primary, MC_REQ_GAT      , memcached_gat_cb     , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_FLUSH_ALL, memcached_flushAll_cb, IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_primary, MC_REQ_STATS    , memcached_stats_cb   , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE|IPROTO_NONBLOCK);
	service_register_iproto (_primary, MC_REQ_STORE    , memcached_store_cb   , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);

	//
	// На вторичном порту регистрируем только обработчики get и stats
	//
	if (_secondary)
	{
		service_register_iproto (_secondary, MC_REQ_GET  , memcached_get_cb  , IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE|IPROTO_NONBLOCK);
		service_register_iproto (_secondary, MC_REQ_STATS, memcached_stats_cb, IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE|IPROTO_NONBLOCK);
	}

	//
	// Разбираем конфигурацию и запускаем акцепторы на заданных портах
	// к другим шардам
	//
	for (struct octopus_cfg_memcached** p = cfg.memcached; p && *p; ++p)
	{
		u16 sid = (*p)->sid;
		if (sid >= MAX_SHARDS)
			panic ("%s: can't accept requests to shard:%i", __func__, sid);

		if (!fiber_create ("memcached/acceptor", tcp_server, (*p)->addr, memcached_accept, NULL, (uintptr_t)sid))
			panic ("%s: can't create memcached/acceptor, exit", __func__);
	}

	say_info ("%s: %s fully initialized", __func__, g_module_name);
}

/**
 * @brief Инициализация модуля
 */
static void
memcached_init ()
{
	say_info ("%s: %s start initialization ...", __func__, g_module_name);

	//
	// Инициализируем контекст памяти, в котором будут распределяться
	// буфера для нитей взаимодействия с клиентами по протоколу Memcached
	//
	netmsg_pool_ctx_init (&g_memcached_wbuf_ctx, "memcached/wbuf_ctx", MAX_SHARDS*1024);

	//
	// Запрашиваем модуль Recovery сделать начальный запуск и вызвать нас с
	// заданной функцией после запуска в работу
	//
	rcvr_run (memcached_init_finalize, NULL);
}

/**
 * @brief Проверка конфигурации
 */
static int
memcached_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	//
	// Разбираем конфигурацию и проверяем возможность запуска акцепторов на
	// заданных портах к другим шардам
	//
	// Не блокируем запуск, если не определён ни один порт для акцепторов протокола
	// Memcached, так как во-первых у нас остаётся возможность работы по служебному
	// протоколу @a iptoto, а во-вторых модуль может быть вкопилирован, но не
	// использоваться, а соответственно некорректно требовать от администраторов
	// обязательно задавать конфигурацию неиспользуемого модуля
	//
	for (struct octopus_cfg_memcached** p = _new->memcached; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		u16 sid = (*p)->sid;
		if (sid >= MAX_SHARDS)
		{
			say_error ("%s: can't accept requests to sid:%i, it is out of range [0, %"PRIu16"]", __func__, sid, MAX_SHARDS - 1);
			++errors;
			continue;
		}
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Перезагрузка конфигурации
 */
static void
memcached_config_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new _unused_)
{
	//
	// По идее здесь надо перестартовать акцепторы соединений, если
	// изменилась переменная конфигурации memcached, но пока данная
	// переменная конфигурации помечена как read only
	//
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

register_module (g_memcached_module)
register_source ()
