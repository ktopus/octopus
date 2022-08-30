/**
 * @file
 * @brief Модуль реализации объекта состояния шарда Memcached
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
#include <octopus.h>

#import <log_io.h>
#import <log_io_executor.h>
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
	mc_add_or_replace = user_tag,

	/**
	 * @brief Запись в журнале об удалении объектов
	 *
	 * В качестве параметра выступает список ключей объектов, где каждый
	 * ключ завершается символом '\0'.
	 *
	 * Это старый формат записи об удалении, он больше не используется, так
	 * как не позволяет просто контролировать выход за пределы буфера при
	 * вычислении длины ключа.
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
 * @brief Код объекта, заворачиваемого в структуру tnt_object
 */
static const u8 MC_OBJECT = 1;

/**
 * @brief Коды сообщений @a iproto для реализации протокола Memcached
 *
 * @a iproto запросы играют вспомогательную роль для реализации проксирования
 * запросов к Memcached на лидер шарда. Поэтому они возвращают ровно такой же
 * результат, как и соответствующие команды Memcached. Это позволяет просто
 * копировать полученный результат пользователю без дополнительной обработки.
 */
#define MEMCACHED_CODE(_) \
	_(MC_REQUEST_SET, 514) \
	_(MC_REQUEST_ADD, 515) \
	_(MC_REQUEST_REPLACE, 516) \
	_(MC_REQUEST_CAS, 517) \
	_(MC_REQUEST_APPEND, 518) \
	_(MC_REQUEST_INC, 519) \
	_(MC_REQUEST_TOUCH, 520) \
	_(MC_REQUEST_DEL, 521) \
	_(MC_REQUEST_GET, 522) \
	_(MC_REQUEST_GAT, 523) \
	_(MC_REQUEST_FLUSH_ALL, 524) \
	_(MC_REQUEST_STATS, 525)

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
 * @brief @a iproto сервисы, которые нужны для взаимодействия внутренних
 *        служб octopus и команд управления Memcached по данному протоколу
 */
static struct iproto_service g_memcached_services;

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
 * @brief Признак использования подсчёта ссылок при управлении памятью
 */
#define MC_USE_GC 1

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
 * @brief Вывести объект для передачи ответа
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
		tbuf_printf (&b, "%s%s%.*s %"PRIu64 CRLF, g_VALUE, key, m->slen, suffix, m->version);
		net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
	}

	//
	// Здесь будет захвачена ссылка на объект, которая будет отпущена,
	// когда вывод данных будет завершён
	//
	net_add_obj_iov (_wbuf, _o, value, m->vlen);
	MC_ADD_IOV_LIT (g_CRLF, _wbuf);
}

/**
 * @brief Упаковка параметров во вновь созданную структуру @a tnt_object{MC_Object}
 *
 * Объекты с распределением @a MC_USE_GC должны освобождаться только с использованием
 * object_decr_ref. При создании объекта он сразу получает счётчик ссылок, равный
 * единице.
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

	struct tnt_object* o = object_alloc (MC_OBJECT, MC_USE_GC, sizeof (struct MC_Object) + klen + slen + _vlen);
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
memcached_print (struct tbuf* _out, u16 _tag, struct tbuf* _op)
{
	assert (_out);
	assert (_op);

	switch (_tag)
	{
		case mc_add_or_replace|TAG_SNAP:
		case mc_add_or_replace|TAG_WLOG:
			tbuf_append_lit (_out, "ADD_OR_REPLACE");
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
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "%s: ERASE(v00) argument is not '\\0' terminated");

			tbuf_append_lit (_out, "ERASE(v00)");
			while (tbuf_len (_op) > 0)
				tbuf_printf (_out, " key:'%s'", (const char*)read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		case mc_erase|TAG_WLOG:
			tbuf_append_lit (_out, "ERASE");
			for (const u8* keys = memcached_keysread (_op); *(const u16*)keys; keys += (sizeof (u16) + *(const u16*)keys))
				tbuf_printf (_out, " key:'%s'", (const char*)(keys + sizeof (u16)));
			break;

		case mc_flush_all|TAG_WLOG:
			tbuf_printf (_out, "FLUSH_ALL exptime:%f", *(ev_tstamp*)read_bytes (_op, sizeof (ev_tstamp)));
			break;

		default:
			tbuf_append_lit (_out, "!!!UNKNOWN!!!");
			return;
	}
}

/**
 * @brief Конструирование узла индекса для объекта
 */
static struct index_node*
memcached_dtor (struct tnt_object* _o, struct index_node* _n, void*)
{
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
 * @brief Получение указателя на объект состояния по
 *        идентификатору шарда
 */
static Memcached*
memcached_getSelfByID (u16 _sid)
{
	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no such shard:%"PRIu16,
						  __func__, _sid);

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
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no memcached shard:%"PRIu16,
						  __func__, _sid);

	//
	// Проверяем статус
	//
	if ([self state] != SHARD_STATE_VALID)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: shard:%"PRIu16" in invalid state:%"PRIi8,
						  __func__, _sid, [self state]);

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
 * @brief Ожидание ответа либо бе
 */
static struct iproto*
memcached_mbox_wait (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	ev_timer timeout = { .coro = 1 };
	if (_timeout > 0)
	{
		ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	struct mbox_consumer consumer = { .fiber = fiber };
	LIST_INSERT_HEAD (&_mbox->consumer_list, &consumer, conslink);

	struct iproto* msg = NULL;
	for (;;)
	{
		void* w = yield ();
		if (!w || (w == &timeout))
			break;

		msg = iproto_mbox_get (_mbox);
		if (msg)
			break;
	}

	LIST_REMOVE (&consumer, conslink);
	if (_timeout > 0)
		ev_timer_stop (&timeout);

	return msg;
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

	struct iproto* msg =  memcached_mbox_wait (&mbox, cfg.memcached_iproto_timeout);
	iproto_mbox_release (&mbox);
	return msg;
}


@implementation Memcached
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
	[_self->m_index replace:mc_o_new (mc_o_key (_m), _m->flags, _m->exptime, _m->version, _m->vlen, mc_o_val (_m))];
	if (oo)
		object_decr_ref (oo);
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
		object_decr_ref (oo);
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
		if ([[_self shard] submit:mc_add_or_replace|TAG_WLOG len:tbuf_len (&b) data:b.ptr] == 0)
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
				object_decr_ref (_oos[j]);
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
			object_decr_ref (_os[j]);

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
		if ([[_self shard] submit:mc_erase|TAG_WLOG len:tbuf_len (&b) data:b.ptr] == 0)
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
			object_decr_ref (_oos[j]);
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
	Memcached* self = memcached_getSelfByID (_sid);

	//
	// Предыдущая и новая версии объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	struct tnt_object* o  = mc_o_new (_key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	struct tnt_object* o = mc_o_new (_key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	struct tnt_object* o = mc_o_new (_key, _flags, _exptime, mc_o_version (oo) + 1, _vlen, _value);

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
	Memcached* self = memcached_getSelfByID (_sid);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [self->m_index find:_key];
	if (mc_o_missed (oo))
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_NOT_FOUND, _wbuf);
		return;
	}
	if (mc_o_version (oo) != _version)
	{
		MC_ADD_IOV_LIT_NR (_noreply, g_EXISTS, _wbuf);
		return;
	}

	//
	// Новая версия объекта
	//
	struct tnt_object* o = mc_o_new (_key, _flags, _exptime, _version + 1, _vlen, _value);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	struct tnt_object* o = mc_o_new (_key, _flags, _exptime, mc_o_version (oo) + 1, tbuf_len (&b), b.ptr);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	struct tnt_object* o = mc_o_new (_key, m->flags, m->exptime, mc_o_version (oo) + 1, tbuf_len (&b), b.ptr);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	struct tnt_object* o = mc_o_new (_key, m->flags, _exptime, m->version + 1, m->vlen, mc_o_val (m));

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
	Memcached* self = memcached_getSelfByID (_sid);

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
				struct tnt_object* o = mc_o_new (mc_o_key (m), m->flags, _exptime, m->version + 1, m->vlen, mc_o_val (m));

				tbuf_append (&bnew, &o, sizeof (o));
			}
		}
		@catch (id e)
		{
			for (struct tnt_object** o = bnew.ptr; o < (struct tnt_object**)bnew.end; ++o)
				object_decr_ref (*o);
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
	if (self == memcached_getSelfByID ([[self shard] id]))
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
	Memcached* self = memcached_getSelfByID (_sid);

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
	if ([[self shard] submit:mc_flush_all|TAG_WLOG len:sizeof (deadline) data:&deadline] == 0)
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
	Memcached* self = memcached_getSelfByID (_sid);

	u64 bytes_used, items;
	slab_total_stat (&bytes_used, &items);

	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&out, "STAT config %s"CRLF, cfgFileName ());
	tbuf_printf (&out, "STAT pid %"PRIu32 CRLF, (u32)getpid ());
	tbuf_printf (&out, "STAT uptime %"PRIu32 CRLF, (u32)tnt_uptime ());
	tbuf_printf (&out, "STAT time %"PRIu32 CRLF, (u32)ev_now ());
	tbuf_printf (&out, "STAT threads 1"CRLF);
	tbuf_printf (&out, "STAT version %s"CRLF, octopus_version ());
	tbuf_printf (&out, "STAT pointer_size %zu"CRLF, sizeof (void*)*8/*bits*/);
	tbuf_printf (&out, "STAT curr_items %"PRIu64 CRLF, items);
	tbuf_printf (&out, "STAT bytes %"PRIu64 CRLF, bytes_used);
	tbuf_printf (&out, "STAT limit_maxbytes %"PRIu64 CRLF, (u64)(cfg.slab_alloc_arena*(1 << 30)));
	tbuf_printf (&out, "STAT curr_connections %"PRIu32 CRLF, g_mc_stats.curr_connections);
	tbuf_printf (&out, "STAT total_connections %"PRIu32 CRLF, g_mc_stats.total_connections);
	tbuf_printf (&out, "STAT connection_structures %"PRIu32 CRLF, g_mc_stats.curr_connections); /* lie a bit */
	tbuf_printf (&out, "STAT bytes_read %"PRIu64 CRLF, g_mc_stats.bytes_read);
	tbuf_printf (&out, "STAT bytes_written %"PRIu64 CRLF, g_mc_stats.bytes_written);
	tbuf_printf (&out, "STAT cmd_set %"PRIu64 CRLF, self->m_stats.cmd_set);
	tbuf_printf (&out, "STAT cmd_get %"PRIu64 CRLF, self->m_stats.cmd_get);
	tbuf_printf (&out, "STAT get_hits %"PRIu64 CRLF, self->m_stats.get_hits);
	tbuf_printf (&out, "STAT get_misses %"PRIu64 CRLF, self->m_stats.get_misses);
	tbuf_printf (&out, "STAT evictions %"PRIu64 CRLF, self->m_stats.evictions);
	tbuf_printf (&out, "STAT memcached_size %"PRIu32 CRLF, [self->m_index size]);
	tbuf_printf (&out, "STAT memcached_slots %"PRIu32 CRLF, [self->m_index slots]);
	tbuf_printf (&out, "%s", g_END);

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
	assert (!self->m_expire);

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
		// сделать, чтобы предотвратить работу функции с удалённым шардом. Вообще-то
		// такого случиться не должно, так как шард должен перевести нас в состояние
		// SHARD_STATE_INITIAL и данная нить должна быть остановлена, поэтому ставим
		// assert, а не сообщение об ошибке
		//
		assert (self == memcached_getSelfByID ([[self shard] id]));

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

	m_index       = [[CStringHash alloc] init:NULL dtor:NULL];
	m_index->dtor = memcached_dtor;

	memset (&m_stats, 0, sizeof (m_stats));
	m_expire = nil;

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
	@try
	{
		switch (_tag)
		{
			case shard_state|TAG_SYS:
				[super apply:_tag len:_len data:_data];

				if ([self state] == SHARD_STATE_VALID)
				{
					say_debug ("%s, set valid state of memcached", __func__);
					if (!m_expire)
					{
						if (!fiber_create ("memcached/expire", memcached_expire, self))
							panic ("%s: can't run memcached/expire", __func__);
					}
				}
				else
				{
					say_debug ("%s, set state %"PRIi8" of memcached", __func__, [self state]);
					if (m_expire)
						resume (m_expire, NULL);
				}
				break;

			case mc_add_or_replace|TAG_SNAP:
			case mc_add_or_replace|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				while (tbuf_len (&op) > 0)
				{
					struct MC_Object* m = read_bytes (&op, sizeof (struct MC_Object));
					(void)read_bytes (&op, mc_o_len (m) - sizeof (*m));
					if (mc_o_key (m)[m->klen - 1] != '\0')
						iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: key '%.*s' is not '\\0' terminated", __func__, (int)m->klen, mc_o_key (m));

					say_debug ("%s: ADD_OR_REPLACE key:'%s'", __func__, mc_o_key (m));
					memcached_addOrReplaceOneOnly (self, m);
				}
				break;
			}

			case mc_erase_v00|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				//
				// Проверяем, что последний ключ завершается '\0' чтобы гарантировать, что
				// дальнейший код не упадёт на strlen при выходе за границы буфера (это возможно,
				// так как целостность записи контролируется CRC32, который может иметь коллизии)
				//
				if (((const char*)op.ptr)[tbuf_len (&op) - 1] != '\0')
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "%s: ERASE(v00) argument is not '\\0' terminated");

				while (tbuf_len (&op) > 0)
				{
					const char* key = read_bytes (&op, strlen (op.ptr) + 1);

					say_debug ("%s: ERASE(v00) key:'%s'", __func__, key);
					memcached_eraseOneOnly (self, key);
				}
				break;
			}

			case mc_erase|TAG_WLOG:
			{
				struct tbuf op = TBUF (_data, _len, NULL);
				for (const u8* keys = memcached_keysread (&op); *(const u16*)keys; keys += (sizeof (u16) + *(const u16*)keys))
				{
					say_debug ("%s: ERASE key:'%s'", __func__, (const char*)(keys + sizeof (u16)));
					memcached_eraseOneOnly (self, (const char*)(keys + sizeof (u16)));
				}
				break;
			}

			case mc_flush_all|TAG_WLOG:
				if (_len != sizeof (ev_tstamp))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "%s: FLUSH_ALL argument is not ev_tstamp");
				say_debug ("%s: FLUSH ALL at:%f", __func__, *(ev_tstamp*)_data);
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
		say_warn ("%s:%s", __func__, e->reason);
		[e release];

		[self apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID];
	}
	@catch (id e)
	{
		say_warn ("%s:%s", __func__, "unknown error");
		[e free];

		[self apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID];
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
		if ([[self shard] submit:mc_add_or_replace|TAG_SNAP len:mc_o_len (m) data:m] == 0)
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
	// Удаляем объекты, они не будут удалены при удалении индекса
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
	// Удаляем сам индекс
	//
	[m_index free];

	return [super free];
}
@end

/**
 * @brief @ iproto обработчик команды SET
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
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
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_set (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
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
			struct iproto msg = {MC_REQUEST_SET, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды ADD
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);

		memcached_add_do (_req->shard_id, key, flags, exptime, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_add (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_add_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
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
			struct iproto msg = {MC_REQUEST_ADD, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды REPLACE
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 flags   = read_u32 (&req);
		u32 exptime = read_u32 (&req);

		memcached_replace_do (_req->shard_id, key, flags, exptime, tbuf_len (&req), req.ptr, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_replace (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_replace_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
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
			struct iproto msg = {MC_REQUEST_REPLACE, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды CAS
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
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

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_cas (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_cas_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
							  _params->value, _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_CAS, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{&_params->value  , sizeof (_params->value)         },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды APPEND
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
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

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_append (u16 _sid, struct MC_Params* _params, i8 _back, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_append_do (_sid, (const char*)(keys + sizeof (u16)), _params->flags, _params->exptime,
								 _back, _params->bytes, _params->data, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_APPEND, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->flags  , sizeof (_params->flags)         },
					{&_params->exptime, sizeof (_params->exptime)       },
					{&_back           , sizeof (_back)                  },
					{_params->data    , _params->bytes                  }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды INC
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		i8  sign  = read_i8  (&req);
		u64 value = read_u32 (&req);

		memcached_inc_do (_req->shard_id, key, sign, value, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_inc (u16 _sid, struct MC_Params* _params, i8 _sign, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_inc_do (_sid, (const char*)(keys + sizeof (u16)), _sign, _params->value, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_INC, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys    , sizeof (u16) + *(const u16*)keys},
					{&_sign         , sizeof (_sign)                  },
					{&_params->value, sizeof (_params->value)         }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды TOUCH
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);
		u32 exptime = read_u32 (&req);

		memcached_touch_do (_req->shard_id, key, exptime, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_touch (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_touch_do (_sid, (const char*)(keys + sizeof (u16)), _params->exptime, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_TOUCH, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , sizeof (u16) + *(const u16*)keys},
					{&_params->exptime, sizeof (_params->exptime)       }
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды DELETE
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * {u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0').
 */
static void
memcached_del_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const char* key = read_cstring_u16 (&req);

		memcached_del_do (_req->shard_id, key, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_del (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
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
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_del_do (_sid, (const char*)(keys + sizeof (u16)), _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_DEL, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys, sizeof (u16) + *(const u16*)keys}
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды GET/GETS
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Поскольку данная процедура нигде не подвисает на блокировках, то
	// сразу распределяем ответ в выходном буфере без использования
	// промежуточного
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const u8* keys = memcached_keysread (&req);
		i8 nover = read_i8 (&req);

		memcached_get_do (_req->shard_id, keys, nover, _wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (_wbuf, reply);

	//
	// Статистика по отправленным данным
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_get (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
		//
		const u8* keys = memcached_keysparse (_params, 0);
		if (memcached_keyscount (keys) == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be greater than 0)",
							  __func__, memcached_keyscount (keys));

		//
		// Локальный шард
		//
		id<Shard> shard = rcvr_shard (_sid);
		//
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Данную команду локально может выполнить любой шард
		// вне зависимости от роли
		//
		if (shard)
		{
			memcached_get_do (_sid, keys, _nover, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_GET, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys, memcached_keyslen (keys)},
					{&_nover    , sizeof (_nover)         }
				};

			//
			// Отправляем запрос с ожиданием ответа
			//
			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);

			//
			// Отдаём клиенту результат, который прислал сервер
			//
			MC_ADD_IOV_FROM_REPLY (false, reply, _wbuf);
		}
		//
		// Иначе выполнить команду невозможно
		//
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды GAT/GATS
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		const u8* keys = memcached_keysread (&req);
		u32 exptime = read_u32 (&req);
		i8  nover   = read_i8  (&req);

		memcached_gat_do (_req->shard_id, keys, exptime, nover, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_gat (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Список ключей
		//
		const u8* keys = memcached_keysparse (_params, 0);
		if (memcached_keyscount (keys) == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: wrong keys count:%i (must be greater than 0)",
							  __func__, memcached_keyscount (keys));

		//
		// Локальный шард
		//
		id<Shard> shard = rcvr_shard (_sid);
		//
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_gat_do (_sid, keys, _params->exptime, _nover, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_GAT, _sid, 0, 0};
			struct iovec data[] =
				{
					{(void*)keys      , memcached_keyslen (keys) },
					{&_params->exptime, sizeof (_params->exptime)},
					{&_nover          , sizeof (_nover)          }
				};

			//
			// Отправляем запрос с ожиданием ответа
			//
			struct iproto_retcode* reply = (struct iproto_retcode*)memcached_send (proxy, &msg, data, nelem (data));
			MC_IPROTO_REPLY_CHECK (reply);

			//
			// Отдаём клиенту результат, который прислал сервер
			//
			MC_ADD_IOV_FROM_REPLY (false, reply, _wbuf);
		}
		//
		// Иначе выполнить команду невозможно
		//
		else
		{
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);
		}
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды FLUSH_ALL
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Инициализируем буфер, который будет использоваться для формирования
	// ответа
	//
	// Здесь нельзя использовать @a _wbuf, так как процедура set будет подвисать
	// на ожидании записи в журнал и за это время всё, что мы поназаписывали в
	// выходной буфер до этого (например заголовок ответа) будет похерено
	// параллельно выполняющимися запросами по данному соединению
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Распределяем ответ в нашем локальном буфере
	//
	struct iproto_retcode* reply = iproto_reply (&wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
		i32 delay = read_i32 (&req);

		memcached_flushAll_do (_req->shard_id, delay, false, &wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, &wbuf);

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (&wbuf, reply);

	//
	// Переносим весь ответ в буфер вывода
	//
	// Здесь можно не чистить локальный буфер с помощью netmsg_head_dealloc,
	// так как в результате переноса все данные из wbuf будут удалены
	//
	netmsg_concat (_wbuf, &wbuf);

	//
	// Статистика по отправленным данным
	//
	// Учитываем только собственный ответ без того, что ещё записано
	// в буфер для передачи
	//
	memcached_statsAddWritten (iproto_reply_size (reply));
}

void
memcached_flushAll (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf)
{
	assert (_params);
	assert (_wbuf);

	@try
	{
		//
		// Локальный шард
		//
		id<Shard> shard = rcvr_shard (_sid);
		//
		// Соединение с лидером
		//
		struct iproto_egress* proxy = rcvr_proxy (_sid);

		//
		// Если данный инстанс является лидером шарда, то выполняем
		// команду локально
		//
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			memcached_flushAll_do (_sid, _params->delay, _params->noreply, _wbuf);
		}
		//
		// Если есть соединение с лидером
		//
		else if (proxy)
		{
			//
			// Формируем @a iproto запрос
			//
			struct iproto msg = {MC_REQUEST_FLUSH_ALL, _sid, 0, 0};
			struct iovec data[] =
				{
					{&_params->delay, sizeof (_params->delay)}
				};

			//
			// Отправляем запрос с ожиданием ответа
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
	MC_CATCH_SAY_AND_RELEASE_ERROR (_params->noreply, g_SERVER_ERROR, _wbuf)
}

/**
 * @brief @ iproto обработчик команды STATS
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

	//
	// Статистика по полученным данным
	//
	memcached_statsAddRead (iproto_size (_req));

	//
	// Поскольку данная процедура нигде не подвисает на блокировках, то
	// сразу распределяем ответ в выходном буфере без использования
	// промежуточного
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	//
	// Разбираем и выполняем запрос
	//
	@try
	{
		memcached_stats_do (_req->shard_id, _wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf)

	//
	// Корректируем размер ответа
	//
	iproto_reply_fixup (_wbuf, reply);

	//
	// Статистика по отправленным данным
	//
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
		//
		// Локальный шард
		//
		id<Shard> shard = rcvr_shard (_sid);

		//
		// Статистика выдаётся для конкретного инстанса шарда.
		// На лидер шарда команда не перенаправляется
		//
		if (shard)
		{
			memcached_stats_do (_sid, _wbuf);
		}
		//
		// Иначе выполнить команду невозможно
		//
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
memcached_accept (int _fd, void* _data, struct tcp_server_state*)
{
	fiber_create ("memcached/handler", memcached_handler, _fd, _data);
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
	// Регистрируем @a iproto обработчики модуля Recovery
	//
	rcvr_services (_s);

	//
	// Регистрируем собственные @a iproto обработчики для команд
	// сохранения/получения данных
	//
	// Поскольку протокол @a iproto используется нами как вспомогательное
	// средство для самостоятельной переадресации запросов на лидер шарда,
	// то регистрируем его обработчики только для локального выполнения
	// без возможности повторной переадресации
	//
	service_register_iproto (_s, MC_REQUEST_SET      , memcached_set_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_ADD      , memcached_add_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_REPLACE  , memcached_replace_cb , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_CAS      , memcached_cas_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_APPEND   , memcached_append_cb  , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_INC      , memcached_inc_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_TOUCH    , memcached_touch_cb   , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_DEL      , memcached_del_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_GET      , memcached_get_cb     , IPROTO_LOCAL|IPROTO_NONBLOCK);
	service_register_iproto (_s, MC_REQUEST_GAT      , memcached_gat_cb     , IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_FLUSH_ALL, memcached_flushAll_cb, IPROTO_LOCAL);
	service_register_iproto (_s, MC_REQUEST_STATS    , memcached_stats_cb   , IPROTO_LOCAL|IPROTO_NONBLOCK);

	//
	// На вторичном адресе запускаем акцептор запросов от клиентов по
	// протоколу memcached к нулевому шарду
	//
	if (cfg.secondary_addr)
	{
		if (!fiber_create ("memcached/acceptor", tcp_server, cfg.secondary_addr, memcached_accept, NULL, (uintptr_t)0))
			panic ("%s, can't start tcp_server on `%s'", __func__, cfg.secondary_addr);
	}

	//
	// Разбираем конфигурацию и запускаем акцепторы на конкретных портах
	// к конкретным шардам
	//
	for (struct octopus_cfg_memcached** p = cfg.memcached; p && *p; ++p)
	{
		u16 sid = (*p)->shard;

		if ((sid < 1) || (sid >= MAX_SHARDS))
			panic ("%s: can't accept requests to shard:%i", __func__, sid);

		if (!fiber_create ("memcached/acceptor", tcp_server, (*p)->addr, memcached_accept, NULL, (uintptr_t)sid))
			panic ("%s: can't start tcp_server on `%s'", __func__, (*p)->addr);
	}

	//
	// Запускаем нити обработки IProto-запросов от клиентов (используем
	// стандарный диспетчер запросов, предоставляемый iproto, он нас
	// вполне устраивает). Эти нити будут обрабатывать все запросы от
	// клиентов, включая служебные, регистрируемые в rcvr_services
	//
	say_info ("%s: %s (%"PRIi32" workers)", __func__, g_module_name, MAX (1, cfg.wal_writer_inbox_size));
	for (i32 i = 0; i < MAX (1, cfg.wal_writer_inbox_size); ++i)
		fiber_create ("memcached/worker", iproto_worker, _s);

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
	// Инициализируем контекст памяти, в котором будут распределяться
	// буфера для формирования ответов
	//
	netmsg_pool_ctx_init (&g_memcached_wbuf_ctx, "memcached/wbuf_ctx", MAX_SHARDS*1024);

	//
	// Запускаем модуль Recovery, который обеспечивает начальную
	// загрузку щардов и управление ими
	//
	// После загрузки локальных данных и запуска шардов в работу
	// будет вызвана наша функция memcached_finalize с параметром
	// &g_memcached_services
	//
	rcvr_run ((void*)memcached_finalize, &g_memcached_services);
}

/**
 * @brief Вывод в текстовом виде заданного файла снапшота/журнала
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
		tbuf_printf (_out, "info:"CRLF);
		tbuf_printf (_out, "  version: \"%s\""CRLF, octopus_version ());
		tbuf_printf (_out, "  uptime: %i"CRLF, tnt_uptime ());
		tbuf_printf (_out, "  pid: %i"CRLF, getpid ());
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
