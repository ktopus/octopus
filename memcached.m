/**
 * @file
 * @brief Модуль реализации Memcached
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <stdlib.h>

#include <iproto.h>
#include <fiber.h>
#include <index.h>
#include <say.h>
#include <pickle.h>
#include <salloc.h>
#include <stat.h>
#include <octopus_ev.h>

#include <third_party/crc32.h>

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
	 * Поскольку в новой версии Memcached флаги mflags выделены из флагов
	 * uflags (32-х битное поле разбито на две 16-битные части), то специальной
	 * новой версии команды не нужно.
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
	 * буфера при вычислении длины ключа. Тем не менее для загрузки данных
	 * предыдущей версии octopus3/memcached данная команда поддерживается.
	 *
	 * Новой версии команды удаления не нужно, так как для этого используется
	 * внутренний флаг *DELETED и удалённые объекты сохраняются с тем же тэгом
	 * mc_add_or_replace.
	 */
	mc_erase_v00,

	/**
	 * @brief Запись в журнале о полном удалении всех записей из шарда
	 *
	 * Введение специальной команды во первых позволяет минимизировать размер
	 * журнала (не записывать удаление каждой записи кэша), а во вторых
	 * позволяет реализовать удаление как очень быструю и транзакционно
	 * безопасную команду. В отличии от соответствующей стандартной команды
	 * протокола Memcached здесь нет возможности отложить её выполнение,
	 * она всегда отрабатывает в момент её появления.
	 */
	mc_flush_all
};

/**
 * @brief Коды сообщений @a iproto для внутреннего взаимодействия шардов
 *
 * Внутренние команды оптимизированы для упрощения работы внутренних процедур
 * объединения данных, полученных от разных шардов. Как то:
 *     * команды GETS и GETS_OP позволяют получить от разных шардов при одном
 *       и том же составе ключей ответы с одинаковым количеством объетов. Где
 *       каждой позиции ключа в запросе соответствует либо объект с этим ключём
 *       в шарде, либо NULL. Это позволяет максимально упростить и ускорить
 *       процедуру объединения результатов запроса из разных шардов. К тому
 *       же выделение отдельно запроса GETS_OP, в результате которого шард
 *       возвращает не весь объект, а только некоторые мета-данные по нему
 *       позволяет для многих команд сильно сократить трафик между инстансами;
 *
 *     * команда STORE так же возвращает массив результатов где в позиции для
 *       каждого объекта расположен статус сохранения данного объекта в шарде:
 *       0 - версия объекта не была сохранена, 1 - версия объека была добавлена,
 *       2 - версия объекта была заменена на новую. К тому же команда STORE
 *       допускает в качестве версии объекта задавать NULL, который просто
 *       пропускается, но для которого возвращается статус 0.
 */
#define MEMCACHED_CODE(_) \
	_(MC_REQ_FLUSH_ALL, 520) \
	_(MC_REQ_STATS, 521) \
	_(MC_REQ_GETS, 522) \
	_(MC_REQ_GETS_OP, 523) \
	_(MC_REQ_STORE, 524)

/**
 * @brief Генерация кодов сообщений
 */
enum memcached_msg_code ENUM_INITIALIZER(MEMCACHED_CODE);

/**
 * @brief Коды статистики для операций, связанных с шардом мемкэша
 */
#define MEMCACHED_STAT_SHARD(_)          \
	_(STAT_SHARD_OBJECTS           , 0 ) \
	_(STAT_SHARD_OBJECTS_BYTES     , 1 ) \
	_(STAT_SHARD_OBJECTS_SLAB_BYTES, 2 ) \
	_(STAT_SHARD_OBJECTS_IDX_BYTES , 3 ) \
	_(STAT_SHARD_GETS_TIME         , 4 ) \
	_(STAT_SHARD_GETS_HITS         , 5 ) \
	_(STAT_SHARD_GETS_MISSES       , 6 ) \
	_(STAT_SHARD_GETS_KEYS         , 7 ) \
	_(STAT_SHARD_STORE_TIME        , 8 ) \
	_(STAT_SHARD_STORE_HITS        , 9 ) \
	_(STAT_SHARD_STORE_MISSES      , 10)

/**
 * @brief Коды статистики для операций, связанных с мемкэшом в целом
 */
#define MEMCACHED_STAT(_)      \
	_(STAT_SET_TIME      , 0 ) \
	_(STAT_SET_HITS      , 1 ) \
	_(STAT_SET_MISSES    , 2 ) \
	_(STAT_ADD_TIME      , 3 ) \
	_(STAT_ADD_HITS      , 4 ) \
	_(STAT_ADD_MISSES    , 5 ) \
	_(STAT_REPLACE_TIME  , 6 ) \
	_(STAT_REPLACE_HITS  , 7 ) \
	_(STAT_REPLACE_MISSES, 8 ) \
	_(STAT_CAS_TIME      , 9 ) \
	_(STAT_CAS_HITS      , 10) \
	_(STAT_CAS_MISSES    , 11) \
	_(STAT_APPEND_TIME   , 12) \
	_(STAT_APPEND_HITS   , 13) \
	_(STAT_APPEND_MISSES , 14) \
	_(STAT_INC_TIME      , 15) \
	_(STAT_INC_HITS      , 16) \
	_(STAT_INC_MISSES    , 17) \
	_(STAT_TOUCH_TIME    , 18) \
	_(STAT_TOUCH_HITS    , 19) \
	_(STAT_TOUCH_MISSES  , 20) \
	_(STAT_DEL_TIME      , 21) \
	_(STAT_DEL_HITS      , 22) \
	_(STAT_DEL_MISSES    , 23) \
	_(STAT_GET_TIME      , 24) \
	_(STAT_GET_HITS      , 25) \
	_(STAT_GET_MISSES    , 26) \
	_(STAT_GET_KEYS      , 27) \
	_(STAT_GAT_TIME      , 28) \
	_(STAT_GAT_HITS      , 29) \
	_(STAT_GAT_MISSES    , 30) \
	_(STAT_GAT_KEYS      , 31)

/**
 * @name Определяем константы для статических переменных
 */
/** @{*/
enum memcached_stat_shard ENUM_INITIALIZER (MEMCACHED_STAT_SHARD);
enum memcached_stat       ENUM_INITIALIZER (MEMCACHED_STAT);
/** @}*/

/**
 * @brief Статистика для троек переменных _name_TIME, _name_HITS и _name_MISSES
 *        по времени выполнения и количеству объектов
 */
#define MEMCACHED_STAT_STOP(_statbase, _name, _hits, _misses)                   \
	{                                                                           \
		int __0_name_time   = _name##_TIME;                                     \
		int __0_name_hits   = _name##_HITS;                                     \
		int __0_name_misses = _name##_MISSES;                                   \
		STAT_STOP (_statbase, __0_name_time);                                   \
		{                                                                       \
			u32 __0_hits = (_hits);                                             \
			if (__0_hits > 0)                                                   \
				stat_aggregate_static (_statbase, __0_name_hits, __0_hits);     \
			u32 __0_misses = (_misses);                                         \
			if (__0_misses > 0)                                                 \
				stat_aggregate_static (_statbase, __0_name_misses, __0_misses); \
		}                                                                       \
	}

/**
 * @name Определение имён переменных
 */
/** @{*/
static const char* const g_memcached_shard_statnames[] = ENUM_STR_INITIALIZER (MEMCACHED_STAT_SHARD);
static const char* const g_memcached_statnames[]       = ENUM_STR_INITIALIZER (MEMCACHED_STAT);
/** @}*/

/**
 * @brief Типы объектов, хранимых в индексе
 */
enum MC_ObjectType
{
	/**
	 * @brief Версия объекта ключ/данные
	 */
	MC_OBJECT = 1,
};

/**
 * @name Внутренние флаги Memcached для версии объекта
 */
/** @{*/
/**
 * @brief Данная версия объекта отмечает его удаление
 *
 * Объект с данным флагом может удалить из кэша только тот шард, на котором
 * он в итоге должен находится. Остальные шарды должны его туда переместить,
 * чтобы заменить им возможно имеющуюся там версию и проставить флаг MOVED.
 * Удаление такой версии объекта не тем шардом может привести к тому, что
 * где-то останется более старая версия, которая не была удалена и она станет
 * вновь актуальной.
 */
#define MC_OBJECT_MFLAGS_DELETED (1 << 0)
/**
 * @brief Для данной версии объекта есть копия на другом шарде
 *
 * Объект с данным флагом можно удалить из кэша шарда, так как где-то точно
 * есть его актуальная копия.
 */
#define MC_OBJECT_MFLAGS_MOVED (1 << 1)
/** @}*/

/**
 * @brief Заголовок версии объекта для запроса GETS_OP (Object Param), чтобы
 *        не таскать через сеть не нужные для обработки команды данные
 */
struct MC_OP
{
	/**
	 * @brief Признак наличия информации об объекте
	 */
	u8 exists;

	/**
	 * @brief Время жизни версии объекта
	 */
	u32 exptime;

	/**
	 * @brief Набор флагов пользователя объекта
	 */
	u16 uflags;

	/**
	 * @brief Набор внутренних флагов объекта
	 */
	u16 mflags;

	/**
	 * @brief Версия объекта
	 */
	u64 version;
};

/**
 * @brief Версия объекта вида ключ/значение с дополнительными параметрами для
 *        хранения в memcached
 *
 * Все данные хранятся в непрерывной области памяти с максимально возможной
 * упаковкой.
 */
struct MC_Object
{
	/**
	 * @brief Время, после которого значение можно удалить
	 */
	u32 exptime;

	/**
	 * @brief Флаги клиента, связанные с записью
	 *
	 * Это флаги, которые присваивают записи сами клиенты. Они являются частью
	 * значения и никак внутри Memcached не обрабатываются. Под это поле
	 * выделены младшие 16 бит 32-битного поля flags предыдущей версии Memcached.
	 */
	u16 uflags;

	/**
	 * @brief Внутренние флаги Memcached, связанные с записью
	 *
	 * Данное поле расположено на месте старших 16-бит 32-х битного поля flags
	 * предыдущей версии. Это допустимо, поскольку в протоколе Memcached под
	 * пользовательское поле flags отведено 16 бит.
	 */
	u16 mflags;

	/**
	 * @brief Версия объекта
	 *
	 * Версия объекта начинается с 1 при его создании и увеличивается на 1
	 * при каждой модификации. Данная версия возврашается в командах GET(S)
	 * и GAT(S) и используется в команде (C)heck (A)nd (S)et для контроля
	 * того, что с момента получения значения объекта клиентом по команде
	 * GET(S)/GAT(S) никто значение данного объекта не модифицировал.
	 *
	 * В мультишардинговой конфигурации версия объекта имеет ещё большее
	 * значение и используется для мержинга объектов при их запросе и
	 * переносе версий объектов с шарда на шард.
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
	 * @brief Число транзакций добавления/модификации объектов
	 *
	 * В данный счётчик попадают все транзакции изменения данных вне
	 * зависимости от того, пришла ли команда от клиента или это запрос
	 * на внутреннее перемещение данных.
	 */
	u64 cmd_set;

	/**
	 * @brief Число запросов на получения объектов
	 *
	 * Сюда входят все запросы на получение объектов, даже те, которые
	 * выполняются в рамках транзакций на модификацию данных.
	 */
	u64 cmd_get;

	/**
	 * @brief Число найденных ключей при выполнении запросов на получение
	 *        данных
	 */
	u64 get_hits;

	/**
	 * @brief Число НЕ найденных ключей при выполнении запросов на получение
	 *        данных
	 */
	u64 get_misses;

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
	 * @brief Объём данных, полученных через Memcached протокол
	 */
	u64 bytes_read;

	/**
	 * @brief Объём данных, отправленных через Memcached протокол
	 */
	u64 bytes_written;
} g_mc_stats = {0, 0, 0, 0};

/**
 * @brief Массив конфигураций
 */
static struct MC_Config** g_mc_config = NULL;

/**
 * @brief Количество конфигураций в массиве
 */
static u16 g_mc_config_count = 0;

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
		 * @brief Внутренняя статистика по шарду
		 */
		struct MC_Shard_Stats m_stats;

		/**
		 * @brief Внешняя статистика по шарду
		 */
		int m_statbase;

		/**
		 * @brief Нить для периодического обхода индекса и перебалансировки
		 *        данных между шардами
		 */
		Fiber* m_balancer;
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
static const char g_NO_REPLY[] = "no reply or cancelled";

/**
 * @name Фиксированные стандартные ответы Memcached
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
 *        в обработчиках запросов по протоколу memcached
 */
static struct netmsg_pool_ctx g_memcached_wbuf_ctx;

/**
 * @brief Проверка ответа и генерация исключения из сообщения
 *
 * На вход можно подавать как struct iproto* так и struct iproto_retcode*,
 * всё будет работать корректно.
 */
#define MC_IPROTO_REPLY_CHECK(__reply) \
	{ \
		const struct iproto_retcode* _0_reply = (void*)(__reply); \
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
			iproto_raise_fmt (_0_msg_code, "%.*s", _0_msg_len, _0_msg); \
		} \
	}

/**
 * @brief Перехват исключений с сообщением и очисткой
 */
#define MC_CATCH_SAY_AND_RELEASE_ERROR(__noreply, __msg, __wbuf) \
	@catch (IProtoError* e) \
	{ \
		say_error ("%s: [%"PRIu16":%s]: %s", __func__, e->code, errcode_desc (e->code), e->reason); \
		[e release]; \
		\
		MC_ADD_IOV_LIT_NR ((__noreply), (__msg), (__wbuf)); \
	} \
	@catch (Error* e) \
	{ \
		say_error ("%s: %s", __func__, e->reason); \
		[e release]; \
		\
		MC_ADD_IOV_LIT_NR ((__noreply), (__msg), (__wbuf)); \
	} \
	@catch (id) \
	{ \
		say_error ("%s: %s", __func__, "unknown error"); \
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
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "value too large:%"PRIu32, vlen); \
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
 * @brief Получить указатель на структуру tnt_object, в которую завёрнута
 *        заданная версия объекта
 *
 * Вызывающий код должен гарантировать, что данная функция будет вызываться
 * только для версий объектов, завёрнутых в такую структуру.
 */
static inline struct tnt_object*
o_mc_get (struct MC_Object* _o)
{
	assert (_o);

	return container_of ((void*)_o, struct tnt_object, data);
}

/**
 * @brief Общая длина версии объекта @a MC_Object вместе со всеми данными
 *
 * Это именно длина @a MC_Object со всеми данными, но без учёта данных для
 * @a tnt_object.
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
 * @brief Имеется ли для данной версии объекта копия на другом шарде
 */
static inline bool
mc_moved (u16 _mflags)
{
	return _mflags&MC_OBJECT_MFLAGS_MOVED;
}

/**
 * @brief Имеется ли для данной версии объекта копия на другом шарде
 */
static inline bool
mc_o_moved (struct MC_Object* _m)
{
	assert (_m);

	return mc_moved (_m->mflags);
}

/**
 * @brief Удалена ли данная версия объекта
 */
static inline bool
mc_deleted (u16 _mflags)
{
	return _mflags&MC_OBJECT_MFLAGS_DELETED;
}

/**
 * @brief Удалена ли данная версия объекта
 */
static inline bool
mc_o_deleted (struct MC_Object* _m)
{
	assert (_m);

	return mc_deleted (_m->mflags);
}

/**
 * @brief Удалена ли данная версия объекта
 */
static inline bool
mc_op_deleted (const struct MC_OP* _op)
{
	assert (_op);

	return mc_deleted (_op->mflags);
}

/**
 * @brief Проверяем время жизни
 *
 * Такие объекты могут быть удалены из кэша только шардами, на которых они
 * в итоге должны быть размещены, по аналогии с флагом *_DELETED. Возможно
 * где-то есть более старая версия данного объекта, но с большим временем
 * жизни и удаление такого объекта может привести к тому, что та версия
 * вновь станет актуальной.
 */
static inline bool
mc_expired (u32 _exptime)
{
	return !cfg.memcached_no_expire && (_exptime > 0) && (_exptime < ev_now ());
}

/**
 * @brief Истёкло ли время жизни данной версии объекта
 */
static inline bool
mc_o_expired (struct MC_Object* _m)
{
	assert (_m);

	return mc_expired (_m->exptime);
}

/**
 * @brief Истёкло ли время жизни данной версии объекта
 */
static inline bool
mc_op_expired (const struct MC_OP* _op)
{
	assert (_op);

	return mc_expired (_op->exptime);
}

/**
 * @brief Записать версию объекта в заданный буфер в выходном формате для
 *        передачи ответа клиенту
 *
 * Предполагается, что объект хранится в пуле памяти данной нити. Это всегда
 * выполняется, если запрос объектов делается с помощью memcached_gets. Это
 * нужно, чтобы дополнительно не копировать данные.
 */
static void
mc_o_write (struct MC_Object* _o, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_o && !mc_o_moved (_o) && !mc_o_deleted (_o) && !mc_o_expired (_o));
	assert (_wbuf);

	MC_ADD_IOV_LIT (g_VALUE, _wbuf);
	net_add_iov (_wbuf, mc_o_key (_o), _o->klen - 1);
	net_add_iov (_wbuf, mc_o_sfx (_o), _o->slen);
	if (_nover < 0)
	{
		struct tbuf b = TBUF (NULL, 0, fiber->pool);
		tbuf_printf (&b, " %"PRIu64, _o->version);
		net_add_iov (_wbuf, b.ptr, tbuf_len (&b));
	}
	MC_ADD_IOV_LIT (g_CRLF, _wbuf);
	net_add_iov (_wbuf, mc_o_val (_o), _o->vlen);
	MC_ADD_IOV_LIT (g_CRLF, _wbuf);
}

/**
 * @brief Вывести заданную версию объекта в заданный буфер в текстовом виде
 *        для формирования читабельного сообщения
 */
static void
mc_o_print (struct tbuf* _out, struct MC_Object* _m)
{
	assert (_out);
	assert (_m);

	tbuf_printf (_out, " [key:'%s' exptime:%"PRIu32" uflags:0x%"PRIx16
					   " mflags:0x%"PRIx16" version:%"PRIu64" value:%.*s]",
				 mc_o_key (_m), _m->exptime, _m->uflags, _m->mflags, _m->version,
				 (int)_m->vlen, mc_o_val (_m));
}

/**
 * @brief Вывести заданную версию объекта в заданный буфер в текстовом виде
 *        для формирования читабельного сообщения
 */
static void
mc_op_print (struct tbuf* _out, struct MC_OP* _op)
{
	assert (_out);
	assert (_op);
	assert (_op->exists);

	tbuf_printf (_out, " [exptime:%"PRIu32" uflags:0x%"PRIx16
					   " mflags:0x%"PRIx16" version:%"PRIu64"]",
				 _op->exptime, _op->uflags, _op->mflags, _op->version);
}

/**
 * @brief Сконструировать новую версию объекта с заданными параметрами в
 *        заданном буфере
 */
static struct MC_Object*
mc_o_construct (struct tbuf* _out, const char* _key, u16 _uflags, u16 _mflags,
				u32 _exptime, u64 _version, u32 _vlen, const char* _value)
{
	assert (_out);
	assert (_key);

	//
	// Корректируем время устаревания версии объекта
	//
	if ((_exptime == 0) && !mc_deleted (_mflags) && (cfg.memcached_expire_force > 0))
		_exptime = ev_now () + cfg.memcached_expire_force*24*60*60;

	//
	// Формируем суффикс объекта для выдачи в командах get/gets
	//
	// Поскольку перемещённые объекты никуда из кэша не отдаются, то для
	// них (для экономии памяти) суффикс не вычисляем
	//
	char suffix[43] = {0};
	if (!mc_moved (_mflags))
		snprintf (suffix, sizeof (suffix) - 1, " %"PRIu16" %"PRIu32, _uflags, _vlen);

	//
	// Вычисляем длины данных переменного размера
	//
	int klen = strlen (_key) + 1/*завершающий '\0'*/;
	int slen = strlen (suffix);
	int vlen = ((_vlen > 0) && _value) ? _vlen : 0;

	//
	// Теперь можно зарезервировать достаточно памяти под версию объекта
	//
	tbuf_ensure (_out, sizeof (struct MC_Object) + klen + slen + vlen);

	//
	// Добавляем и инициализируем заголовок версии объекта
	//
	tbuf_append (_out, NULL, sizeof (struct MC_Object));
	{
		struct MC_Object* m = (struct MC_Object*)_out->ptr;
		m->exptime = _exptime;
		m->uflags  = _uflags;
		m->mflags  = _mflags;
		m->version = _version;
		m->klen    = klen;
		m->slen    = slen;
		m->vlen    = vlen;
	}

	//
	// Добавляем данные переменного размера
	//
	tbuf_append (_out, _key, klen);
	tbuf_append (_out, suffix, slen);
	tbuf_append (_out, _value, vlen);

	//
	// Возвращаем указатель на сформированную в буфере версию объект
	//
	return (struct MC_Object*)_out->ptr;
}

/**
 * @brief Создать копию объекта в заданном буфере
 */
static inline struct MC_Object*
mc_o_copy (struct tbuf* _out, const struct MC_Object* _m)
{
	return mc_o_construct (_out, mc_o_key (_m), _m->uflags, _m->mflags,
						   _m->exptime, _m->version, _m->vlen, mc_o_val (_m));
}

/**
 * @brief Упаковка версии объекта во вновь созданную структуру
 *        @a tnt_object{MC_Object}
 *
 * Рекомендуется всегда явно или неявно устанавливать @a exptime, чтобы не
 * копить мусор.
 *
 * Данная функция всегда создаёт объект в списке автоосвобождения нити. Так
 * что если нужно хранить ссылку дольше, то нужно её захватить дополнительно.
 */
static struct tnt_object*
mc_o_new (const char* _key, u16 _uflags, u16 _mflags, u32 _exptime, u64 _version,
		  u32 _vlen, const char* _value)
{
	//
	// Буфер для конструирования версии объекта
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	//
	// Конструируем версию объекта в буфере
	//
	mc_o_construct (&b, _key, _uflags, _mflags, _exptime, _version, _vlen, _value);

	//
	// Создаём локальную версию объекта и копируем туда данные из буфера. Всегда
	// используем для версий объектов подсчёт ссылок
	//
	struct tnt_object* o = object_alloc (MC_OBJECT, 1/*USE REF CNT*/, tbuf_len (&b));
	memcpy (o->data, b.ptr, tbuf_len (&b));
	object_incr_ref_autorelease (o);

	//
	// Созданная версия объекта
	//
	return o;
}

/**
 * @brief Сравнение двух указателей на имена для сортировки с использованием
 *        qsort и поиска с использованием bsearch
 */
static int
cmp_sids (const void* _a, const void* _b)
{
	u16 a = *(u16*)_a;
	u16 b = *(u16*)_b;

	if (a < b)
		return -1;
	if (a > b)
		return 1;
	return 0;
}

/**
 * @brief Указатель на обёртку tnt_object для конфигурации
 */
static inline struct tnt_object*
memcached_config_o (struct MC_Config* _config)
{
	assert (_config);

	return container_of ((void*)_config, struct tnt_object, data);
}

/**
 * @brief Создаём заданную конфигурацию мемкэша
 */
static struct MC_Config*
memcached_config_new (int _algo, int _read_only, int _leader_only, u16 _scount,
					  const u16* _sids, u16 _scount_ext, const u16* _sids_ext)
{
	assert ((((_algo == 0) && (_scount > 0)) || ((_algo == 1) && (_scount > 1))) && _sids);
	assert ((_scount_ext == 0) || _sids_ext);

	//
	// Общий размер памяти под конфигурацию
	//
	size_t size = sizeof (struct MC_Config) + (_scount + _scount_ext)*sizeof (u16);

	//
	// Распределяем новую конфигурацию
	//
	struct tnt_object* o = object_alloc (MC_OBJECT, 1/*USE REF CNT*/, size);
	object_incr_ref (o);

	//
	// Заполняем параметры конфигурации
	//
	struct MC_Config* config = (struct MC_Config*)o->data;
	config->statbase    = -1;
	config->algo        = _algo;
	config->read_only   = !!_read_only;
	config->leader_only = !!_leader_only;
	config->scount      = _scount;
	config->scount_all  = _scount + _scount_ext;

	//
	// Копируем списки идентификаторов
	//
	memcpy (config->sids, _sids, _scount*sizeof (u16));
	if (_scount_ext > 0)
		memcpy (config->sids + _scount, _sids_ext, _scount_ext*sizeof (u16));

	//
	// Сортировать идентификаторы активных шардов имеет смысл только если в
	// этом списке больше двух элементов (в 0-й позиции находится идентификатор
	// мастер-шарда, который не сортируется, а остальной список сортируется
	// только если в нём больше одного идентификатора)
	//
	if (_scount > 2)
		qsort (config->sids + 1, _scount - 1, sizeof (u16), cmp_sids);

	//
	// Сортировать идентификаторы дополнительного списка шардов имеет смысл
	// только если в нём больше одного элемента
	//
	if (_scount_ext > 1)
		qsort (config->sids + config->scount, _scount_ext, sizeof (u16), cmp_sids);

	return config;
}

/**
 * @brief Очистить список конфигураций
 */
static void
memcached_config_free ()
{
	if (g_mc_config && (g_mc_config_count > 0))
	{
		for (u16 i = 0; i < g_mc_config_count; ++i)
		{
			struct MC_Config* config = g_mc_config[i];
			if (config)
			{
				//
				// Останавливаем нить приёма запросов для данной конфигурации
				//
				if (config->acceptor)
					fiber_cancel (config->acceptor);
				//
				// Отключаем статистику
				//
				if (config->statbase > -1)
					stat_unregister (config->statbase);
				config->statbase = -1;

				//
				// Переводим конфигурацию в режим только-чтение для того, чтобы
				// имеющиеся соединения с клиентами не могли сохранять данные в
				// кэш с устаревшей конфигурацией и клиенты переоткрыли их заново
				//
				config->read_only = true;
				//
				// Освобождаем глобальную ссылку на конфигурацию
				//
				object_decr_ref (memcached_config_o (config));
			}
		}

		//
		// Очищаем конфигурации
		//
		sfree (g_mc_config);
		g_mc_config      = NULL;
		g_mc_config_count = 0;
	}
}

/**
 * @brief Найти конфигурацию, в которую входит шард с заданным идентификатором
 *
 * Поскольку изначально идентификаторы во всех конфигурациях проверяются на
 * глобальную уникальность, то конфигурация с заданным шардом может быть только
 * одна.
 */
static struct MC_Config*
memcached_config_find (u16 _sid)
{
	for (u16 i = 0; g_mc_config && (i < g_mc_config_count); ++i)
	{
		struct MC_Config* config = g_mc_config[i];
		if (config && (config->scount_all > 0))
		{
			//
			// Проверяем идентификатор мастер-шарда
			//
			if (config->sids[0] == _sid)
				return config;

			//
			// Ищем по списку активных шардов, если надо
			//
			if (config->scount > 1)
			{
				if (bsearch (&_sid, config->sids + 1, config->scount - 1, sizeof (u16), cmp_sids))
					return config;
			}

			//
			// Ищем по дополнительному списку шардов, если надо
			//
			if (config->scount < config->scount_all)
			{
				if (bsearch (&_sid, config->sids + config->scount, config->scount_all - config->scount,
							 sizeof (u16), cmp_sids))
					return config;
			}
		}
	}

	return NULL;
}

/**
 * @brief Вычисление индекса идентификатора шарда в списке идентификаторов
 *        шардов, на котором должна размещаться версия объекта с заданным
 *        ключем
 */
static u16
memcached_config_sidx (const struct MC_Config* _config, const struct MC_Object* _m)
{
	assert (_config);
	assert (((_config->algo == 0) && (_config->scount > 0)) ||
			((_config->algo == 1) && (_config->scount > 1)));
	assert (_m);

	u32 crc32 = crc32c (0, (void*)mc_o_key (_m), _m->klen);
	switch (_config->algo)
	{
		case 0:
			return crc32%_config->scount;

		case 1:
			return crc32%(_config->scount - 1) + 1;
	}

	assert (false);
	return UINT16_MAX;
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
 * @brief Получить указатель на первый ключ в заданном списке
 *
 * Каждый возвращённый ключ завершается символом '\0', а @a _keys после возврата
 * указывает на память за символом '\0' возвращённого ключа. Данная функция
 * модифицирует как параметр @a _keys, так и память, на которую он указывает,
 * поэтому повторно применить данную функцию к уже обработанному списку ключей
 * нельзя.
 */
static char*
memcached_keynext (char** _keys)
{
	assert (_keys);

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
 * @brief Разобрать ключи из строки в список
 *
 * Возвращает список ключей в формате:
 *     * {{u16 keylen, u8 key[keylen]} (key[keylen - 1] == '\0'), ..., {(u16)0}}.
 *
 * Память под итоговый список распределяется в пуле памяти текущей нити. После
 * выполнения данной функции @a _params->keys будет необратимо разрушен и повторно
 * разобран быть не может.
 */
static const u8*
memcached_keysparse (struct MC_Param* _params)
{
	assert (_params);
	assert (_params->keys);

	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	const char* key = NULL;
	for (u16 i = 0; (key = memcached_keynext (&_params->keys)); ++i)
	{
		u16 keylen = strlen (key) + 1;

		write_u16 (&b, keylen);
		tbuf_append (&b, key, keylen);
	}

	write_u16 (&b, 0);
	return b.ptr;
}

/**
 * @brief Общая длина списка ключей в байтах
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 */
static u16
memcached_keyslen (const u8* _keys)
{
	assert (_keys);

	u16 keyslen = 0;
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
		keyslen += (sizeof (u16) + *(const u16*)_keys);

	keyslen += sizeof (u16);
	return keyslen;
}

/**
 * @brief Количество ключей в списке
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 */
static u16
memcached_keyscount (const u8* _keys)
{
	assert (_keys);

	u16 kcount = 0;
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
		++kcount;

	return kcount;
}

/**
 * @brief Подсчитываем число ключей, которые находятся в заданном буфере,
 *        с проверкой выхода за его пределы и корректности записи ключа
 *
 * Ключи в буфере @a _b должны быть в формате, возвращаемом функцией
 * memcached_keysparse.
 */
static u16
memcached_keyscount_tbuf (struct tbuf* _b)
{
	assert (_b);

	u16 kcount = 0;

	const char* key = NULL;
	while ((key = read_cstring_u16 (_b)))
		++kcount;

	return kcount;
}

/**
 * @brief Разобрать ключи из списка в заданный массив
 *
 * Размер массива @a _akeys должен соответствовать количеству ключей в списке.
 */
static u16
memcached_keys (const u8* _keys, const char* _akeys[])
{
	assert (_keys);
	assert (_akeys);

	u16 kcount = 0;
	for (; *(const u16*)_keys; _keys += (sizeof (u16) + *(const u16*)_keys))
		_akeys[kcount++] = (const char*)(_keys + sizeof (u16));

	return kcount;
}

/**
 * @brief Расшифровка команд журнала транзакций из бинарного формата в текстовый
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
				(void)read_bytes (_op, mc_o_len (m) - sizeof (*m));
				if (mc_o_key (m)[m->klen - 1] != '\0')
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "key '%.*s' is not "
									  "'\\0' terminated", (int)m->klen, mc_o_key (m));

				mc_o_print (_out, m);
			}
			break;

		case mc_erase_v00|TAG_WLOG:
			//
			// Проверяем, что последний ключ завершается '\0' чтобы гарантировать,
			// что дальнейший код не упадёт на strlen при выходе за границы буфера
			//
			if (((const char*)_op->ptr)[tbuf_len (_op) - 1] != '\0')
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "erase(v00) argument is not '\\0' terminated");

			tbuf_append_lit (_out, "erase(v00)");
			while (tbuf_len (_op) > 0)
				tbuf_printf (_out, " key:'%s'", (const char*)read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		case mc_flush_all|TAG_WLOG:
			tbuf_printf (_out, "flush_all");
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
 * @brief Получение указателя на объект состояния по идентификатору шарда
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

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16, _sid);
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

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no memcached shard:%"PRIu16, _sid);
	}

	//
	// Проверяем статус
	//
	if ([self state] != SHARD_STATE_VALID_D)
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" in invalid state:%"PRIi8,
						  _sid, [self state]);
	}

	return (Memcached*)self;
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
 * @brief Отправить @a iproto сообщение и подождать ответ
 */
static struct iproto_retcode*
memcached_send (struct iproto_egress* _peer, const struct iproto* _msg,
				const struct iovec* _iov, int _iovcnt)
{
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	if (iproto_mbox_send (&mbox, _peer, _msg, _iov, _iovcnt) <= 0)
		return NULL;

	struct iproto* reply = memcached_mbox_timedwait (&mbox, cfg.memcached_iproto_timeout);
	iproto_mbox_release (&mbox);
	MC_IPROTO_REPLY_CHECK (reply);

	return (struct iproto_retcode*)reply;
}

/**
 * @brief Нужно ли посылать GET-запрос для данного шарда к другому инстансу
 *        или можно обойтись локальной копией
 */
static inline bool
memcached_remote_only (u16 _sid, bool _leader_only)
{
	id<Shard> s = rcvr_shard (_sid);
	return !s || (_leader_only && ([s role] != SHARD_ROLE_LEADER)) ||
			![s executor] || ([[s executor] state] != SHARD_STATE_VALID_D);
}

/**
 * @brief Разослать @iproto запрос по заданному списку шардов без ожидания
 *        ответов с пропуском шардов, для которых данный инстанс сам является
 *        лидером или которые расположены локально
 *
 * @param[in] _leader_only запрашивать данные только у лидеров шардов
 * @param[in] _mbox коллектор отправленных запросов для получения и разбора
 *                  ответов
 * @param[in] _scount число идентификаторов шардов в списке
 * @param[in] _sids список идентификаторов шардов, к лидерам которых должен быть
 *                  выполнен запрос
 * @param[in] _msgh шаблон заголовка запроса. По этому шаблону будет создаваться
 *                  реальный запрос. Должен быть именно заголовком без данных
 * @param[in] _iov вектор данных для запроса
 * @param[in] _iovcnt число элементов вектора данных
 *
 * @return число отправленных запросов.
 */
static u16
memcached_broadcast (bool _leader_only, struct iproto_mbox* _mbox,
					 u16 _scount, const u16 _sids[], const struct iproto* _msgh,
					 const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_sids);
	assert (_msgh && (_msgh->data_len == 0));

	for (u16 i = 0; i < _scount; ++i)
	{
		if (memcached_remote_only (_sids[i], _leader_only))
		{
			//
			// Лидер заданного шарда. Если лидера нет, то это ошибка. Нужно,
			// чтобы все лидеры были доступны иначе целостность данных временно
			// нарушена и нужно дождаться её восстановления. Запрос к реплике
			// делать нальзя, так как во первых к ним надо отдельно открывать
			// соединения, а во вторых до реплик данные могут приезжать с
			// небольшим, но всё же лагом, что не гарантирует целостность
			// данных на момент запроса
			//
			struct iproto_egress* peer = rcvr_proxy (_sids[i]);
			if (!peer)
				iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16
														  " is not available", _sids[i]);

			//
			// На основе заданного заголовка запроса формируем запрос к нужному
			// шарду
			//
			// Здесь можно было бы использовать и прямо сам заданный заголовок,
			// однако на мой взгляд это небезопасно, мало ли как его будет
			// использовать потом вызывающая функция, поэтому лучше его не менять,
			// а использовать как шаблон, благо размер копеечный
			//
			struct iproto msg = *_msgh;
			msg.shard_id = _sids[i];

			//
			// Отправляем запрос
			//
			// Запрос может быть не отправлен из-за переполнения буфера записи
			// для соединения с данным инстансом (например, если инстанс не
			// доступен и запросы отправить не удаётся)
			//
			int sync = iproto_mbox_send (_mbox, peer, &msg, _iov, _iovcnt);
			if (sync <= 0)
				iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "can't send request to leader "
														  "of shard:%"PRIu16, _sids[i]);
		}
	}

	return (u16)_mbox->sent;
}

/**
 * @brief Ожидание ответа, прерывания или таймаута
 */
static bool
memcached_wait4reply (ev_tstamp _deadline)
{
	//
	// Таймер для ожидания таймаута с переключением контекста на заданную
	// нить, а не вызовом коллбэка
	//
	ev_timer timeout = {.coro = 1};

	//
	// Если задан таймаут
	//
	if (_deadline > 0.0)
	{
		//
		// Принудительно обновляем время для вычисления точной задержки
		//
		ev_now_update ();

		//
		// Вычисляем новую задержку ожидания прихода ответов от инстанстов
		//
		ev_tstamp new_timeout = _deadline - ev_now ();

		//
		// Проверяем, что стоит взводить таймер
		//
		// Если задержка меньше данной величины, то при установке таймера
		// в libev она будет увеличена до неё и по факту ожидание будет
		// длиться дольше, чем необходимо. Поэтому в таком случае прерываем
		// ожидание ответов
		//
		if (new_timeout < BACKEND_MINTIME)
			return false;

		//
		// Перенастраиваем таймер на новый таймаут и запускаем его
		//
		assert (new_timeout >= BACKEND_MINTIME);
		ev_timer_init  (&timeout, (void*)fiber, new_timeout, 0);
		ev_timer_start (&timeout);
	}

	//
	// Переходим в режим ожидания ответов, прерывания или таймаута. Если
	// таймаут изначально не был задан, то здесь ждём бесконечно
	//
	void* w = yield ();

	//
	// В любом случае завершаем работу таймера ожидания ответов. Если таймер
	// не был запущен, то такой вызов всё равно корректен
	//
	ev_timer_stop (&timeout);

	//
	// Убираем себя из списка нитей, ожидающих асинхронной передачи
	// управления
	//
	// mbox передаёт управление консумерам с помощью fiber_wake, однако
	// мы можем получить управление от таймера или от другой нити через
	// resume (..., NULL) между постановкой в очередь на асинхронную
	// передачу результата и собственно передачей управление. В этом
	// случае нам нужно явно удалить себя из асинхронной очереди
	//
	fiber_wake_cancel (fiber);

	//
	// Если ожидание прервано или завершилось по таймауту, то возврашаем
	// false, иначе мы, возможно, получили ответ и возвращаем true
	//
	return w && (w != &timeout);
}

/**
 * @brief Объединить два списка объектов из которых @a _oos0 содержит один из
 *        исходных списков и результат объединения
 */
static u16
memcached_gets_merge (u16 _ocount, struct MC_Object** _oos0, struct MC_Object** _oos)
{
	for (u16 i = 0; i < _ocount; ++i)
	{
		//
		// Если во втором списке нет версии объекта, то оставляем то, что есть
		// в первом списке
		//
		if (!_oos[i])
			continue;

		//
		// Если в обоих списка есть версии объекта
		//
		if (_oos0[i])
		{
			//
			// Если версия объекта в первом списке более новая, то её и
			// оставляем
			//
			if (_oos0[i]->version > _oos[i]->version)
				continue;

			//
			// Если версии объектов равны, но их содержимое различается,то
			// выводим предупреждение. Это на всякий случай, вдруг такие
			// ситуации будут
			//
			// Здесь обламывать клиентов нельзя, так как это внутренняя
			// проблема мемкэша, которая может заблокировать всю работу
			// клиентов. В принципе самое страшное, что здесь может
			// произойти --- это потеряются данные от одной из версий
			// в командах append/prepend/inc/dec, что не очень страшно
			// по сравнению с полной блокировкой работы
			//
			if (_oos0[i]->version == _oos[i]->version)
			{
				//
				// Сравниваем размеры версий и если они различаются, то
				// выводим предупреждение
				//
				if (mc_o_len (_oos0[i]) != mc_o_len (_oos[i]))
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					struct tbuf bno = TBUF (NULL, 0, fiber->pool);

					mc_o_print (&boo, _oos0[i]);
					mc_o_print (&bno, _oos[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different size", __func__,
							  tbuf_len (&boo), (const char*)boo.ptr,
							  tbuf_len (&bno), (const char*)bno.ptr,
							  _oos0[i]->version);
				}
				//
				// Если длины равны, то сравниваем содержимое версий и если
				// версии не эквивалентны, то выводим предупреждение
				//
				else if (memcmp (_oos0[i], _oos[i], mc_o_len (_oos[i])) != 0)
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					struct tbuf bno = TBUF (NULL, 0, fiber->pool);

					mc_o_print (&boo, _oos0[i]);
					mc_o_print (&bno, _oos[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different content", __func__,
							  tbuf_len (&boo), (const char*)boo.ptr,
							  tbuf_len (&bno), (const char*)bno.ptr,
							  _oos0[i]->version);
				}

				//
				// Если версии объектов в обоих списках равны, но в первом списке
				// версия объекта живёт дольше или так же, то её и оставляем,
				// иначе заменяем на версию из второго списка
				//
				if (_oos0[i]->exptime >= _oos[i]->exptime)
					continue;
			}
		}

		//
		// Заменяем версию в первом списке на новую версию
		//
		_oos0[i] = _oos[i];
	}

	return _ocount;
}

/**
 * @brief Объединить два списка параметров объектов из которых @a _ops0 содержит
 *        один из исходных списков и результат объединения
 *
 * Алгоритм полностью аналогичен алгоритму из memcached_gets_merge. Все
 * пояснения смотри там.
 */
static u16
memcached_gets_op_merge (u16 _ocount, struct MC_OP* _ops0, struct MC_OP* _ops)
{
	for (u16 i = 0; i < _ocount; ++i)
	{
		if (!_ops[i].exists)
			continue;

		if (_ops0[i].exists)
		{
			if (_ops0[i].version > _ops[i].version)
				continue;

			if (_ops0[i].version == _ops[i].version)
			{
				//
				// Здесь длины не проверяем, так как они равны по определению
				//
				if (memcmp (&_ops0[i], &_ops[i], sizeof (_ops[i])) != 0)
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					struct tbuf bno = TBUF (NULL, 0, fiber->pool);

					mc_op_print (&boo, &_ops0[i]);
					mc_op_print (&bno, &_ops[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different content", __func__,
							  tbuf_len (&boo), (const char*)boo.ptr,
							  tbuf_len (&bno), (const char*)bno.ptr,
							  _ops0[i].version);
				}

				if (_ops0[i].exptime >= _ops[i].exptime)
					continue;
			}
		}

		_ops0[i] = _ops[i];
	}

	return _ocount;
}

static void memcached_init ();
static int memcached_config_check (struct octopus_cfg* _new);
static void memcached_config_reload (struct octopus_cfg* _old, struct octopus_cfg* _new);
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
 * @brief Освобождение памяти внутреннего индекса вместе с объектами
 *
 * Данная функция выполняет очистку памяти блоками в фоновом режиме. Это
 * позволяет не блокировать инстанс на время выполнения очистки и максимально
 * быстро удалить объект состояния и связанный с ним шард, чтобы его можно
 * было использовать повторно или почистить кэш командой flush all.
 *
 * Того, что функция может не завершиться до завершения работы программы не
 * опасаемся, так как при завершении программы память будет освобождена
 * операционной системой и нам об этом беспокоиться уже не нужно. Однако
 * явное прерывание функции считаем программной ошибкой, освобождение памяти
 * не может быть прервано!
 *
 * Форк для выполнения снапшота с запущенной функцией не страшен, так как
 * память будет освобождена вместе с памятью всего процесса.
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
		// В случае прерывания операции не паникуем, а продолжаем дальше. Нас
		// пытается остановить процедура принудительной остановки нитей, но нам
		// нужно сначала полностью очистить память
		//
		if ((_blimit > 0) && (count%_blimit == 0))
			fiber_opdelay ();

		//
		// Берём любой объект и удаляем его из индекса и из памяти. Это
		// медленнее, чем сначала вычистить все объекты из памяти, а затем
		// удалить индекс, однако так мы получаем полный контроль над
		// асинхронностью очистки памяти, в том числе и индекса, для которого
		// контроль над очисткой не предусмотрен
		//
		[_index iterator_init];
		struct tnt_object* o = [_index iterator_next];
		[_index remove:o];
		object_decr_ref (o);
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
	// Устанавливаем блокировку на принудительную остановку нити до
	// полной очистки памяти и её завершения
	//
	fiber_flags_add (fiber, FIBER_FLAGS_CRITICAL_D);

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
	assert (_index);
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
		if (!fiber_create ("memcached/free_idx", memcached_free_idx_fb, _index, (u32)_blimit))
			panic ("%s: can't run memcached/free_idx fiber", __func__);
	}
	//
	// Иначе очистку делаем синхронно в этой же нити
	//
	else
	{
		memcached_free_idx (_index, 0);
	}

	say_debug ("%s: done", __func__);
}

@implementation Memcached
/**
 * @brief Обновить объём используемой объектами оперативной памяти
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

			_self->m_stats.slab_bytes += _sign*salloc_usable_size (_obj);
			break;

		default:
			panic ("%s: unknown object type:%"PRIu8, __func__, _obj->type);
			break;
	}
}

/**
 * @brief Восстановление данных в кэше из журнала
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
		panic ("%s: object with key '%s' is locked", __func__, mc_o_key (_m));

	//
	// Новая версия объекта
	//
	struct tnt_object* no = mc_o_new (mc_o_key (_m), _m->uflags, _m->mflags,
									  _m->exptime, _m->version, _m->vlen,
									  mc_o_val (_m));

	//
	// Добавляем или заменяем объект в индексе
	//
	object_incr_ref (no);
	[_self->m_index replace:no];
	memcached_bytesUsage (_self, no, +1);

	//
	// Удаляем предыдущую версию объекта, если она была
	//
	if (oo)
	{
		memcached_bytesUsage (_self, oo, -1);
		object_decr_ref (oo);
	}
}

/**
 * @brief Удаление данных из кэша при восстановление из журнала
 *
 * Используется только при загрузке из журнала старых версий команды удаления.
 * В новых журналах используется только команда add_or_replace с использованием
 * флагов объекта.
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
	// Найденный объект
	//
	struct MC_Object* m = (oo) ? mc_o_get (oo) : NULL;
	u32 exptime = (m) ? m->exptime : 0;
	u16 uflags  = (m) ? m->uflags  : 0;
	u16 mflags  = MC_OBJECT_MFLAGS_DELETED;
	u64 version = (m) ? m->version : 0;

	//
	// Новая версия объекта
	//
	struct tnt_object* no = mc_o_new (mc_o_key (m), uflags, mflags,
									  exptime, version + 1, 0, NULL);

	//
	// Заменяем объект в индексе на новую версию с указанием, что объект
	// удалён
	//
	object_incr_ref (no);
	[_self->m_index replace:no];
	memcached_bytesUsage (_self, no, +1);

	//
	// Удаляем предыдущую версию объекта, если она была
	//
	if (oo)
	{
		memcached_bytesUsage (_self, oo, -1);
		object_decr_ref (oo);
	}
}

/**
 * @brief Выполнить команду очистки кэша в заданном шарде
 */
static void
memcached_flushAllOnly (Memcached* _self)
{
	//
	// Подменяем кэш на пустой
	//
	// Чтобы не заморачиваться с настройкой конфигурации индекса "вручную"
	// настраиваем конструктор ключа индекса из объекта
	//
	CStringHash* index = _self->m_index;
	_self->m_index = [[CStringHash alloc] init:NULL dtor:NULL];
	_self->m_index->dtor = memcached_dtor;

	//
	// Очищаем статистику
	//
	_self->m_stats.obj_bytes = 0;
	_self->m_stats.slab_bytes = 0;

	//
	// Запускаем синхронное или асинхронное освобождение памяти если есть
	// что освобождать
	//
	if (index)
		memcached_free_idx_run (index, cfg.long_op_batch_limit);
}

/**
 * @brief Заменить предыдущие версии объектов на новые с записью в журнал
 *
 * @param[in] _ocount число указателей в массивах @a _oos и @a _nos
 * @param[in] _oos массив указателей на предыдущие версии объектов. Если предыдущей
 *                 версии нет, то соответствующий указатель должен быть равен NULL
 * @param[in] _nos массив указателей на новые версии объектов. Если новой версии
 *                 нет, то соответствующий указатель должен быть равен NULL. В
 *                 этом случае для данного объекта никаких операций не
 *                 выполняется, а соответствующая предыдущая версия объекта из
 *                 кэша не удаляется (даже блокировка на предыдущую версию
 *                 объекта в этом случае не захватывается).
 *
 * Версии будут либо все успешно заменены либо операция целиком не состоится.
 * При успехе данная функция захватит ссылки для всех версий из @a _nos и
 * освободит ссылки для всех версий из @a _oos после их удаления из кэша.
 * Так же будет скорректирован объём используемой кэшем памяти.
 */
static void
memcached_addOrReplace (Memcached* _self, u16 _ocount, struct tnt_object* _oos[], struct tnt_object* _nos[])
{
	assert (_self);
	assert (_ocount > 0);
	assert (_oos);
	assert (_nos);

	//
	// Число обработанных объектов в массивах
	//
	int i = 0;
	@try
	{
		//
		// Данная функция вызывается только из внешних запросов, поэтому работает
		// только на лидере шарда
		//
		if ([[_self shard] role] != SHARD_ROLE_LEADER)
			iproto_raise_fmt (ERR_CODE_NONMASTER, "host:'%s' is not a leader of shard:%"PRIu16,
							  cfg.hostname, [[_self shard] id]);

		//
		// Пытаемся захватить блокировки для всех предыдущих версий объектов,
		// включая GHOST, перемещённые, удалённые и с истёкшим временем жизни,
		// для которых есть новые версии, так как замена версий должна работать
		// и для них тоже, иначе они будут потеряны после их замены в индексе
		//
		for (; i < _ocount; ++i)
		{
			if (_oos[i] && _nos[i])
				object_lock (_oos[i]);
		}

		//
		// Пишем в буфер все новые версии объектов для записи информации об
		// операции в журнал
		//
		struct tbuf b = TBUF (NULL, 0, fiber->pool);
		for (int j = 0; j < i; ++j)
		{
			if (_nos[j])
			{
				struct MC_Object* m = mc_o_get (_nos[j]);
				assert (!_oos[j] || (strcmp (mc_o_key (mc_o_get (_oos[j])), mc_o_key (m)) == 0));
				assert (!_oos[j] || (mc_o_get (_oos[j])->version < m->version));

				tbuf_append (&b, m, mc_o_len (m));
			}
		}

		//
		// Пишем данные о новых версиях объектов в журнал одной записью
		//
		if ((tbuf_len (&b) > 0) && ![[_self shard] submit:mc_add_or_replace|TAG_WLOG len:tbuf_len (&b) data:b.ptr])
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit to WLOG");

		//
		// Для всех предыдущих и новых версий объектов
		//
		for (int j = 0; j < i; ++j)
		{
			if (_nos[j])
			{
				//
				// Добавляем новую версию объекта в кэш (блокировать её нет
				// необходимости, так как далее по коду она не используется и
				// другие соединения могут её модифицировать сразу после
				// добавления как угодно). Предыдущая версия объекта будет
				// удалена из кэша автоматически, если она есть
				//
				object_incr_ref (_nos[j]);
				[_self->m_index replace:_nos[j]];
				memcached_bytesUsage (_self, _nos[j], +1);

				//
				// Если в кэше была предыдущая версия объекта, то разблокируем
				// её и удаляем из кэша, она больше не нужна
				//
				if (_oos[j])
				{
					object_unlock (_oos[j]);
					memcached_bytesUsage (_self, _oos[j], -1);
					object_decr_ref (_oos[j]);
				}
			}
		}
	}
	@catch (id)
	{
		//
		// При ошибке разблокируем все предыдущие версии объектов, которые были
		// заблокированы. При этом они остаются в индексе (этот код нормально
		// сработает и при выбросе исключения при блокировке объектов, будут
		// разблокированы только успешно заблокированные объекты)
		//
		// Память от новых объектов не чистим, они будут удалены автоматически
		// при сборке мусора, так как в кэш они не добавлены и ссылки на них не
		// захвачены
		//
		for (int j = 0; j < i; ++j)
		{
			if (_oos[j] && _nos[j])
				object_unlock (_oos[j]);
		}

		//
		// Пробрасываем ошибку дальше
		//
		@throw;
	}
}

/**
 * @brief Запросить список локальных версий объектов для заданного списка
 *        ключей
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 *
 * Возвращаются объекты из локального индекса, которые гарантировано обёрнуты
 * в структуры gc_oct_object/tnt_object, но без захвата дополнительных ссылок.
 * Вызывающая функция должна это учитывать при их дальнейшем использовании в
 * случае передачи управления другим нитям.
 *
 * Функция записывает указатели на объекты в массив _oos в соответствии с
 * позициями соответствующих ключей. Если для какого-либо ключа объект не
 * найден, то пишется NULL. Размер массива под объекты должен быть достаточен
 * для хранения количества объектов не меньшего, чем количество ключей.
 */
static u16
memcached_gets_local (u16 _sid, const u8* _keys, struct MC_Object* _oos[])
{
	//
	// Число ключей в запросе
	//
	u16 kcount = memcached_keyscount (_keys);
	if (kcount == 0)
		return 0;

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Начать замер времени
	//
	STAT_START (self->m_statbase, true);

	//
	// Разбираем список ключей в массив
	//
	const char* keys[kcount] = {};
	u16 k = memcached_keys (_keys, keys);
	assert (k == kcount);

	//
	// Находим все локальные версии объектов
	//
	u16 hits   = 0;
	u16 misses = 0;
	for (k = 0; k < kcount; ++k)
	{
		//
		// Объект по ключу из списка
		//
		struct tnt_object* o = [self->m_index find:keys[k]];
		struct MC_Object*  m = (o) ? mc_o_get (o) : NULL;

		//
		// Если найденная версия объекта не имеет копий на других шардах, то
		// возвращаем её
		//
		_oos[k] = (m && !mc_o_moved (m)) ? m : NULL;

		//
		// Подсчитываем число найденных и не найденных объектов
		//
		if (_oos[k])
			++hits;
		else
			++misses;
	}

	//
	// Завершаем замер времени и фиксируем статистику
	//
	stat_aggregate_static (self->m_statbase, STAT_SHARD_GETS_KEYS, kcount);
	MEMCACHED_STAT_STOP (self->m_statbase, STAT_SHARD_GETS, hits, misses);
	self->m_stats.cmd_get    += 1;
	self->m_stats.get_hits   += hits;
	self->m_stats.get_misses += misses;

	assert (kcount == (hits + misses));
	return kcount;
}

/**
 * @brief @a iproto обработчик команды получения объектов для заданного
 *        списка ключей
 *
 * Список ключей должен быть в формате, возвращаемом функцией memcached_keysparse.
 * По сути результат эквивалентен результату, возвращаемому memcached_gets_local,
 * за исключением того, что возвращаются не указатели, а заполненный данными
 * буфер.
 *
 * Возвращает:
 *     * u16 count, который должен быть равен числу ключей в запросе;
 *     * [count]{u8 found; если (found == 1) то дополнительно возвращается
 *       MC_Object}.
 */
static void
memcached_gets_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Ключи из запроса
	//
	struct tbuf keys = TBUF (_req->data, _req->data_len, NULL);

	//
	// Проверяем и подсчитываем число ключей, чтобы зарезервировать нужный
	// объем памяти под результаты
	//
	u16 kcount = memcached_keyscount_tbuf (&keys);
	if (kcount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_add_iov_dup (_wbuf, &kcount, sizeof (kcount));
		iproto_reply_fixup (_wbuf, reply);
		return;
	}

	//
	// Выполняем локальный поиск данных
	//
	// Локальная функция гарантировано возвращает указатели на объекты, память
	// которых управляется с помощью подсчёта ссылок. Поэтому далее можно
	// использовать вывод в буфер с помощью net_add_obj_iov
	//
	struct MC_Object* oos[kcount] = {};
	u16 ocount = memcached_gets_local (_req->shard_id, _req->data, oos);
	assert (ocount == kcount);

	//
	// Формируем ответ клиенту
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_add_iov_dup (_wbuf, &ocount, sizeof (ocount));
	for (u16 i = 0; i < ocount; ++i)
	{
		u8 exists = (oos[i]) ? 1 : 0;
		net_add_iov_dup (_wbuf, &exists, sizeof (exists));
		if (exists)
			net_add_obj_iov (_wbuf, o_mc_get (oos[i]), oos[i], mc_o_len (oos[i]));
	}
	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Запросить список параметров локальных версий объектов для заданного
 *        списка ключей
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 *
 * Функция записывает данные об объектах в массив _ops в соответствии с
 * позициями соответствующих ключей. Если для какого-либо ключа объект не
 * найден, то в качестве версии объекта пишется 0. Размер массива под данные
 * должен быть достаточен для хранения количества элементов не меньшего, чем
 * количество ключей.
 */
static u16
memcached_gets_op_local (u16 _sid, const u8* _keys, struct MC_OP _ops[])
{
	u16 kcount = memcached_keyscount (_keys);
	if (kcount == 0)
		return 0;

	struct MC_Object* oos[kcount] = {};
	u16 ocount = memcached_gets_local (_sid, _keys, oos);
	assert (ocount == kcount);

	for (u16 i = 0; i < ocount; ++i)
	{
		_ops[i].exists = oos[i] ? 1 : 0;
		if (_ops[i].exists)
		{
			_ops[i].exptime = oos[i]->exptime;
			_ops[i].uflags  = oos[i]->uflags;
			_ops[i].mflags  = oos[i]->mflags;
			_ops[i].version = oos[i]->version;
		}
	}

	return ocount;
}

/**
 * @brief @a iproto обработчик команды получения параметров объектов для
 *        заданного списка ключей
 *
 * Список ключей должен быть в формате, возвращаемом функцией memcached_keysparse.
 *
 * Возвращает:
 *     * u16 count, который должен быть равен count запроса;
 *     * [count]{found, если (found), то дополнительно передаются остальные
 *               данные из MC_OP в заданном там порядке}.
 */
static void
memcached_gets_op_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Ключи из запроса
	//
	struct tbuf keys = TBUF (_req->data, _req->data_len, NULL);

	//
	// Проверяем и подсчитываем число ключей, чтобы зарезервировать нужный
	// объем памяти под результаты
	//
	u16 kcount = memcached_keyscount_tbuf (&keys);
	if (kcount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_add_iov_dup (_wbuf, &kcount, sizeof (kcount));
		iproto_reply_fixup (_wbuf, reply);
		return;
	}

	//
	// Выполняем локальный поиск данных
	//
	struct MC_OP ops[kcount] = {};
	u16 ocount = memcached_gets_op_local (_req->shard_id, _req->data, ops);
	assert (ocount == kcount);

	//
	// Формируем ответ клиенту
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_add_iov_dup (_wbuf, &ocount, sizeof (ocount));
	for (u16 i = 0; i < ocount; ++i)
	{
		net_add_iov_dup (_wbuf, &ops[i].exists, sizeof (ops[i].exists));
		if (ops[i].exists)
		{
			net_add_iov_dup (_wbuf, &ops[i].exptime, sizeof (ops[i].exptime));
			net_add_iov_dup (_wbuf, &ops[i].uflags , sizeof (ops[i].uflags));
			net_add_iov_dup (_wbuf, &ops[i].mflags , sizeof (ops[i].mflags));
			net_add_iov_dup (_wbuf, &ops[i].version, sizeof (ops[i].version));
		}
	}
	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Сохранить локально заданный список новых версий объектов
 *
 * @param[out] _results u8[_count](0 - объект не сохранён, 1 - добавлен, 2 - заменён).
 */
static u16
memcached_store_local (u16 _sid, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
{
	assert (_nos);
	assert (_results);

	if (_ocount == 0)
		return 0;

	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Начать замер времени
	//
	STAT_START (self->m_statbase, true);

	//
	// Находим версии из кэша для всех новых версий объектов не заполняя
	// те позиции, для которых не заданы новые версии
	//
	struct tnt_object* oos[_ocount] = {};
	for (u16 i = 0; i < _ocount; ++i)
		oos[i] = _nos[i] ? [self->m_index find:mc_o_key (_nos[i])] : NULL;

	//
	// Создаём локальные версии объектов из объектов запроса
	//
	struct tnt_object* nos[_ocount] = {};
	for (u16 i = 0; i < _ocount; ++i)
	{
		//
		// Пропускаем позиции, для которых нет новых версий
		//
		if (!_nos[i])
			continue;

		//
		// Если новая версия объекта является записью о перемещении
		//
		if (mc_o_moved (_nos[i]))
		{
			//
			// В кэше должна существовать версия для данного объекта и она
			// не должна быть перемещённой версией, так как флаг MOVED
			// устанавливается только локально функцией балансировки и
			// только на лидере шарда
			//
			struct MC_Object* oo = mc_o_get (oos[i]);
			assert (!mc_o_moved (oo));

			//
			// Если версия о перемещении имеет меньший номер, чем версия из
			// кэша, то значит кто-то успел поменять данные пока мы копировали
			// версию на другой шард и сохраняли другие локальные версии. В
			// этом случае ничего делать не надо, просто пропускаем
			//
			if (oo->version > _nos[i]->version)
				continue;

			//
			// В остальных случаях версии обязаны быть равны, причём это
			// не ошибка времени выполнения, а программная, поэтому ставим
			// assert
			//
			assert (oo->version == _nos[i]->version);
		}

		//
		// Иначе если в кэше найдена версия объекта и она не перемещена на
		// другой шард, то нужно проверить дополнительные условия обновления
		// версий
		//
		// Разрешаем замену перемещённых версий, так как они не участвуют в
		// формировании цепочки версий и это может быть объект, который в итоге
		// был удалён и соответственно его версионирование началось заново
		//
		else if (oos[i] && !mc_o_moved (mc_o_get (oos[i])))
		{
			struct MC_Object* oo = mc_o_get (oos[i]);

			//
			// Если версия в кэше старше присланной, то ничего менять нельзя
			//
			// Здесь нельзя проверять, что новая версия имеет номер на единицу
			// больше чем версия в кэше, так как в мультишардинговой конфигурации
			// нет гарантии, что предыдущая версия находится на мастер-шарде (она
			// могла уже уехать на другой шард)
			//
			// FIXME: может выдавать исключение, а не просто предупреждение в
			//        лог? Вообще надо подумать, при каких сценариях возможна
			//        такая ситуация
			//
			if (oo->version > _nos[i]->version)
			{
				struct tbuf boo = TBUF (NULL, 0, fiber->pool);
				struct tbuf bno = TBUF (NULL, 0, fiber->pool);

				mc_o_print (&boo, oo);
				mc_o_print (&bno, _nos[i]);

				say_warn ("%s: shard:%"PRIu16" cached version%.*s are newer than "
						  "new version%.*s, new version are skipped", __func__,
						  [[self shard] id], tbuf_len (&boo), (const char*)boo.ptr,
											 tbuf_len (&bno), (const char*)bno.ptr);
				continue;
			}

			//
			// Если у версий объектов совпадают номера, то версии должны быть
			// эквивалентными по содержанию
			//
			// Объекты с равными ключами и версиями должны полностью совпадать.
			// Случаи несовпадения возможны если два клиента параллельно начали
			// менять одни и те же данные. Тогда им в gets может вернуться
			// одна и та же версия, они данные изменят по разному и затем
			// попытаются сохранить опять же с одинаковыми номерами версий (+1).
			// При сохранении они выстроятся в очередь и кто-то из них успеет
			// сохранить данные первым и его запрос завершится успешно, а кто-то
			// придёт на сохранение вторым с той же версией, но с другими данными
			// и уже он получит отлуп с сообщением об ошибке и ему придётся
			// запрос повторить, но при этом гарантируется, что целостность
			// данных не будет нарушена
			//
			if (oo->version == _nos[i]->version)
			{
				//
				// Сравниваем размеры версий
				//
				if (mc_o_len (oo) != mc_o_len (_nos[i]))
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					struct tbuf bno = TBUF (NULL, 0, fiber->pool);

					mc_o_print (&boo, oo);
					mc_o_print (&bno, _nos[i]);

					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "shard:%"PRIu16" cached version%.*s "
															  "and new version%.*s have equal "
															  "version number, but different size",
									  [[self shard] id], tbuf_len (&boo), (const char*)boo.ptr,
														 tbuf_len (&bno), (const char*)bno.ptr);
				}

				//
				// Сравниваем полное содержимое версий
				//
				if (memcmp (oo, _nos[i], mc_o_len (oo)) != 0)
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					struct tbuf bno = TBUF (NULL, 0, fiber->pool);

					mc_o_print (&boo, oo);
					mc_o_print (&bno, _nos[i]);

					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "shard:%"PRIu16" cached version%.*s "
															  "and new version%.*s have equal "
															  "version number, but different content",
									  [[self shard] id], tbuf_len (&boo), (const char*)boo.ptr,
														 tbuf_len (&bno), (const char*)bno.ptr);
				}

				//
				// Если версии полностью совпадают по содержанию, то что-либо
				// менять нет смысла, пропускаем
				//
				continue;
			}
		}

		//
		// Создаём локальную версию объекта
		//
		nos[i] = mc_o_new (mc_o_key (_nos[i]), _nos[i]->uflags, _nos[i]->mflags,
						   _nos[i]->exptime, _nos[i]->version, _nos[i]->vlen,
						   mc_o_val (_nos[i]));
	}

	//
	// Выполняем замену версий объектов одной транзакцией с записью
	// в журнал
	//
	memcached_addOrReplace (self, _ocount, oos, nos);

	//
	// Формируем ответ и подсчитываем количество реально сохранённых объектов
	//
	u32 hits   = 0;
	u32 misses = 0;
	for (u16 i = 0; i < _ocount; ++i)
	{
		_results[i] = nos[i] ? (oos[i] ? 2 : 1) : 0;
		if (_results[i] > 0)
			++hits;
		else
			++misses;
	}

	//
	// Время и количество сохранённых объектов
	//
	MEMCACHED_STAT_STOP (self->m_statbase, STAT_SHARD_STORE, hits, misses);

	assert (_ocount == (hits + misses));
	return _ocount;
}

/**
 * @brief @a iproto обработчик команды сохранения новый версий объектов
 *
 * Принимает следующие обязательные параметры в запросе:
 *     * u16 ocount;
 *     * список из ocount записей в начале которой идёт признак u8 found,
 *       а далее, если (found != 0), то идут данные MC_Object.
 *
 * Возвращаемый ответ:
 *     * ERR_CODE_OK:
 *         * u16 ocount, который должен быть равен ocount запроса;
 *         * u8[count](0 - объект не сохранён, 1 - добавлен, 2 - заменён).
 */
static void
memcached_store_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Буфер для чтения запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Число объектов в запросе
	//
	u16 ocount = read_u16 (&req);
	if (ocount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_add_iov_dup (_wbuf, &ocount, sizeof (ocount));
		iproto_reply_fixup (_wbuf, reply);
		return;
	}

	//
	// Размечаем объекты в запросе
	//
	struct MC_Object* nos[ocount] = {};
	for (u16 i = 0; i < ocount; ++i)
	{
		u8 exists = read_u8 (&req);
		if (exists)
		{
			struct MC_Object* m = read_bytes (&req, sizeof (struct MC_Object));
			(void)read_bytes (&req, mc_o_len (m) - sizeof (*m));

			nos[i] = m;
		}
	}

	//
	// Сохраняем полученные объекты локально
	//
	u8 results[ocount] = {};
	u16 rcount = memcached_store_local (_req->shard_id, ocount, nos, results);
	assert (rcount == ocount);

	//
	// Формируем ответ клиенту
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_add_iov_dup (_wbuf, &rcount, sizeof (rcount));
	net_add_iov_dup (_wbuf, results, rcount);
	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Сохранить заданный список новых версий объектов на лидере шарда
 *
 * Результат полностью аналогичен функции memcached_store_local.
 */
static u16
memcached_store_remote (u16 _sid, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
{
	assert (_nos);
	assert (_results);

	if (_ocount == 0)
		return 0;

	//
	// Соединение с лидером шарда
	//
	struct iproto_egress* proxy = rcvr_proxy (_sid);
	if (!proxy)
		iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);

	//
	// Буфер для упаковки новых версий объектов
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);
	//
	// Вычисляем и резервируем сразу нужный объём памяти под версии объектов
	//
	{
		u16 blen = 0;
		for (u16 i = 0; i < _ocount; ++i)
			blen += 1 + ((_nos[i]) ? mc_o_len (_nos[i]) : 0);

		if (!tbuf_enough (&b, blen))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't allocate buffer with "
													   "%"PRIu16" bytes long", blen);
		tbuf_ensure (&b, blen);
	}

	//
	// Пакуем новые версии объектов в буфер
	//
	for (u16 i = 0; i < _ocount; ++i)
	{
		u8 exists = (_nos[i]) ? 1 : 0;
		tbuf_append (&b, &exists, sizeof (exists));
		if (exists)
			tbuf_append (&b, _nos[i], mc_o_len (_nos[i]));
	}

	//
	// Формируем @a iproto запрос
	//
	struct iproto msg = {MC_REQ_STORE, {_sid}, 0, 0};
	struct iovec data[] =
		{
			{&_ocount, sizeof (_ocount)},
			{b.ptr   , tbuf_len (&b)   },
		};

	//
	// Отправляем запрос с ожиданием ответа или таймаута соединения
	//
	struct iproto_retcode* reply = memcached_send (proxy, &msg, data, nelem (data));

	//
	// Буфер для разбора ответа
	//
	struct tbuf rbuf = TBUF (reply->data, reply->data_len - sizeof (reply->ret_code), NULL);
	//
	// Читаем количество записей и копируем результат
	//
	u16 rcount = read_u16 (&rbuf);
	assert (_ocount == rcount);
	memcpy (_results, read_bytes (&rbuf, rcount), rcount);

	//
	// Размер сохранённых результатов _result
	//
	return rcount;
}

/**
 * @brief Сохранить заданный список новых версий объектов на лидере заданого
 *        шарда
 *
 * Данная функция не должна вызываться из обработчиков @a iproto, так как она
 * самостоятельно блокирует/разблокирует локальный шард.
 *
 * @param[out] _results u8[_count](0 - объект не сохранён, 1 - добавлен, 2 - заменён).
 */
static u16
memcached_store_on (u16 _sid, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
{
	assert (_nos);
	assert (_results);

	if (_ocount == 0)
		return 0;

	//
	// Если шард расположен на данном инстансе и данный инстанс является
	// его лидером, то сохраняем данные локально
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (shard && ([shard role] == SHARD_ROLE_LEADER))
	{
		//
		// Выполняем данную секцию в режиме разделяемой блокировки шарда
		// для согласования с остальными операциями над шардом
		//
		rlock (rcvr_lock (_sid));
		@try
		{
			return memcached_store_local (_sid, _ocount, _nos, _results);
		}
		@finally
		{
			runlock (rcvr_lock (_sid));
		}
	}

	//
	// Иначе пытаемся сохранить данные на лидере шарда через proxy
	//
	return memcached_store_remote (_sid, _ocount, _nos, _results);
}

/**
 * @brief Локальная реализация команды FLUSH_ALL
 */
static int
memcached_flushAll_local (u16 _sid)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// В реплику ничего не добавляем и не меняем
	//
	if ([[self shard] role] != SHARD_ROLE_LEADER)
		iproto_raise_fmt (ERR_CODE_NONMASTER, "host:'%s' is not a leader of shard:%"PRIu16,
						  cfg.hostname, [[self shard] id]);

	//
	// Пишем команду сброса exptime для всех объектов с указанием абсолютного
	// времени относительно получения команды
	//
	if (![[self shard] submit:mc_flush_all|TAG_WLOG len:sizeof (NO_DATA) data:&NO_DATA])
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit to WLOG");

	//
	// Выполняем очистку кэша
	//
	memcached_flushAllOnly (self);
	return 0;
}

/**
 * @brief @a iproto обработчик команды FLUSH_ALL
 *
 * Данный обработчик всегда выполняется для того шарда, к которому пришёл
 * запрос.
 */
static void
memcached_flushAll_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	memcached_flushAll_local (_req->shard_id);
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Запрос на выполнение команды FLUSH ALL на лидере заданного шарда
 */
static int
memcached_flushAll_remote (u16 _sid)
{
	struct iproto_egress* proxy = rcvr_proxy (_sid);
	if (!proxy)
		iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);

	//
	// Здесь ответ не важен, главное, чтобы он был ERR_CODE_OK
	//
	struct iproto msg = {MC_REQ_FLUSH_ALL, {_sid}, 0, 0};
	memcached_send (proxy, &msg, NULL, 0);

	return 0;
}

/**
 * @brief Локальная реализация команды STATS
 */
static int
memcached_stats_local (u16 _sid, struct tbuf* _out)
{
	//
	// Получаем указатель на Memcached, соответствующий заданному шарду
	//
	Memcached* self = memcached_getSelfByID (_sid, false);

	//
	// Выводим данные в заданный буфер
	//
	tbuf_printf (_out, "STAT config %s"CRLF, cfgFileName ());
	tbuf_printf (_out, "STAT pid %"PRIu32 CRLF, (u32)getpid ());
	tbuf_printf (_out, "STAT time %"PRIu32 CRLF, (u32)ev_now ());
	tbuf_printf (_out, "STAT uptime %"PRIu32 CRLF, (u32)tnt_uptime ());
	tbuf_printf (_out, "STAT pointer_size %zu"CRLF, sizeof (void*)*8/*bits*/);
	tbuf_printf (_out, "STAT threads 1"CRLF);
	tbuf_printf (_out, "STAT hostname %s"CRLF, (cfg.hostname ? cfg.hostname : ""));
	tbuf_printf (_out, "STAT shard %"PRIu16 CRLF, _sid);
	[self info:_out pfx:"STAT " dlm:" " sfx:CRLF];
	tbuf_append_lit (_out, g_END);

	return 0;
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

	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	memcached_stats_local (_req->shard_id, &out);

	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_add_iov (_wbuf, out.ptr, tbuf_len (&out));
	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Запрос на выполнение команды STATS на лидере заданного шарда
 */
static int
memcached_stats_remote (u16 _sid, struct tbuf* _out)
{
	struct iproto_egress* proxy = rcvr_proxy (_sid);
	if (!proxy)
		iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);

	//
	// Выполняем запрос к лидеру шарда
	//
	struct iproto msg = {MC_REQ_STATS, {_sid}, 0, 0};
	struct iproto_retcode* reply = memcached_send (proxy, &msg, NULL, 0);

	//
	// Переносим ответ в заданный буфер
	//
	tbuf_append (_out, reply->data, reply->data_len - sizeof (reply->ret_code));

	return 0;
}

/**
 * @brief Нить чистки кэша и балансировки данных между шардами
 *
 * Данная функция запускается при переходе объекта состояния в состояние
 * *VALID и останавливается при переходе в любые другие состояния. Она
 * обрабатывает не более чем cfg.memcached_balancer_per_loop объектов за
 * раз пытаясь равномерно ходить по всему индексу и сделать один проход по
 * нему приблизительно за cfg.memcached_balancer_full_sweep секунд.
 *
 * Данная нить запускается и на лидерах и на фолловерах и решает две задачи:
 *    1. чистит кэш от версий объектов, которые более не нужны и на лидерах
 *       и на фолловерах;
 *
 *    2. переносит версии объектов на другие шарды в соответствии с функцией
 *       шардирования (только для лидеров шардов). Не смотря на то, что обычно
 *       распределением данных по шардам занимается лидер мастер-шарда, в момент
 *       изменения списка шардов в конфигурации, переносить данные на другие
 *       шарды могут лидеры любых шардов. Фолловеры шардов будут получать
 *       сделанные изменения стандартным образом через репликацию логов.
 */
static void
memcached_balancer (va_list _ap)
{
	//
	// Данная функция не может вызываться из основной нити обработки событий
	//
	assert (fiber != sched);

	//
	// Мемкеш, для которого запущен балансир
	//
	Memcached* self = va_arg (_ap, Memcached*);
	//
	// Нельзя параллельно запустить несколько балансиров
	//
	assert (!self->m_balancer);

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили,
	// пока данная процедура не завершится
	//
	[[self shard] retain];
	self->m_balancer = fiber;

	say_info ("%s: memcached balancer of shard:%"PRIu16" started", __func__, [[self shard] id]);

	//
	// Продолжаем итерации пока данная нить не остановлена извне
	//
	for (u32 i = 0; !fiber_is_cancelled (self->m_balancer);)
	{
		//
		// Вычисляем временнУю задержку между итерациями
		//
		double delay = (double)cfg.memcached_balancer_per_loop*cfg.memcached_balancer_full_sweep/([self->m_index slots] + 1);
		if (delay > 1.0)
			delay = 1.0;
		if (delay < BACKEND_MINTIME)
			delay = BACKEND_MINTIME;

		//
		// Ждём заданное время или прерывания нити с помощью NULL. Если ожидание
		// прервали с помощью NULL, то завершаем цикл. Поскольку других вариантов
		// прерывания ожидания быть не должно, то исключения не обрабатываем
		//
		if (fiber_sleep (delay) < 0)
			break;

		//
		// Проверяем, что шард не поменялся. Из-за наличия ожидания мы обязаны
		// это сделать, чтобы предотвратить работу функции с удалённым шардом.
		// Вообще-то такого случиться не должно, так как шард должен перевести
		// нас в состояние SHARD_STATE_INITIAL и данная нить должна быть
		// остановлена, поэтому ставим assert, а не сообщение об ошибке
		//
		assert (self == memcached_getSelfByID ([[self shard] id], true));

		//
		// Ищем, к какой конфигурации принадлежит данный шард. Делаем это на
		// каждом проходе, так как конфигурация может быть перезагружена. Если
		// нужной конфигурации нет или она заблокировна, то идём на повторное
		// ожидание (шард может быть свежесозданным и ещё не подключённым к
		// мемкэшу)
		//
		struct MC_Config* config = memcached_config_find ([[self shard] id]);
		if (!config || config->read_only)
			continue;
		//
		// Захватываем ссылку на конфигурацию с последующим автоосвобождением
		// при сборке мусора. Это нужно сделать, так как конфигурация может
		// быть перезагружена пока данная функция будет работать
		//
		object_incr_ref_autorelease (memcached_config_o (config));

		//
		// Собственный идентификатор шарда
		//
		u16 self_id = [[self shard] id];
		//
		// Является ли данный инстанс его лидером
		//
		bool self_is_leader = ([[self shard] role] == SHARD_ROLE_LEADER);

		//
		// Резервируем список буферов для распределения объектов по шардам
		//
		// Используем @a scount, так как объекты будут всегда распределены
		// только среди активных шардов из-за используемой функции шардирования
		//
		struct tbuf sbufs[config->scount] = {};
		for (u16 i = 0; i < config->scount; ++i)
			sbufs[i] = TBUF (NULL, 0, fiber->pool);
		//
		// Счётчики актуальных версий объектов в буферах. Данные счётчики нужны,
		// так как некоторые указатели на версии объектов после прохождения
		// каких-то этапов могут стать равными NULL без исключения данных
		// указателей из буферов и в итоге так могут быть исключены все объекты
		// и такой буфер обрабатывать больше никак не нужно не смотря на то,
		// что он не пуст
		//
		int sbufs_count[config->scount] = {};

		//
		// Если мы обошли весь индекс, то снова начинаем с начала
		//
		if (i >= [self->m_index slots])
			i = 0;

		//
		// Разбираем версии объектов очередного участка индекса по шардам,
		// на которых они должны размещаться
		//
		// Индекс может меняться между итерациями, но нам это не важно, всё
		// равно бесконечно ходим блоками по всему индексу и так или иначе,
		// но все версии объектов в конце концов как-то обработаем, хотя
		// может получиться, что какие-то версии будем проходить чаще, а
		// какие-то реже
		//
		for (int j = 0; (j < cfg.memcached_balancer_per_loop) && (i < [self->m_index slots]); ++j, ++i)
		{
			struct tnt_object* o = [self->m_index get:i];
			//
			// Если версия объекта заблокирована для модификации или её кто-то
			// ждёт, то пропускаем её, попробуем в следующий раз. Нам в принципе
			// всё равно, когда именно мы эту версию обработаем, к тому же она
			// скорее всего потеряет актуальность из-за изменений
			//
			if (!o || (o->flags&(LOCKED|YIELD)))
				continue;

			//
			// Версия объекта для обработки
			//
			struct MC_Object* m = mc_o_get (o);

			//
			// Индекс идентификатора шарда, на котором должна располагаться
			// данная версия объекта
			//
			u16 sidx = memcached_config_sidx (config, m);

			//
			// Если объект был перемещён или данный инстанс является лидером
			// данного шарда или если объект должен располагаться на данном
			// шарде (только в этих случаях данный инстанс должен данный объект
			// как-то обрабатывать на следующих этапах)
			//
			if (mc_o_moved (m) || self_is_leader || (config->sids[sidx] == self_id))
			{
				//
				// Захватываем ссылку на объект с последующим автоматическим
				// освобождением при сборке мусора в fiber_gc
				//
				object_incr_ref_autorelease (o_mc_get (m));

				//
				// Запихиваем указатель на версию объекта в буфер, соответствующий
				// шарду, на котором должна храниться версия объекта
				//
				tbuf_append (&sbufs[sidx], &m, sizeof (m));
				++sbufs_count[sidx];
			}
		}

		//
		// Первым этапом очищаем кэш шарда от всех уже ненужных версий объектов
		//
		// Для фолловеров тоже нужна очистка, так как на них через репликацию
		// приезжают перемещённые, удалённые и с истёкшим временем жизни версии
		// объектов
		//
		for (u16 j = 0; j < config->scount; ++j)
		{
			//
			// Если буфер пуст, то ничего делать не нужно
			//
			if (sbufs_count[j] == 0)
				continue;

			//
			// Собранные для данного шарда версии объектов
			//
			struct MC_Object** oos = (struct MC_Object**)sbufs[j].ptr;
			//
			// ... и их количество
			//
			int ocount = tbuf_len (&sbufs[j])/sizeof (struct MC_Object*);

			//
			// Чистим список от всех уже ненужных версий объектов с удалением
			// их из кэша
			//
			for (u16 k = 0; k < ocount; ++k)
			{
				//
				// Указатель на очередной объект
				//
				struct MC_Object* m = oos[k];
				//
				// На этом этапе он обязан быть не NULL
				//
				assert (m);

				//
				// Проверяем необходимость удаления объекта из кэша (эта логика
				// работает вне зависимости от роли инстанса)
				//
				// Если объект был перемещён, то мы можем его смело удалять вне
				// зависимости от того, на каком шарде он должен находится. Где-то
				// есть его актуальная копия
				//
				// Или если данный шард является тем шардом, на котором в итоге
				// должна находиться данная версия объекта и объект удалён или
				// его время жизни истекло, то его так же нужно удалить
				//
				// На фолловеры могут приезжать версии объектов, которые в
				// дальнейшем будут перемещены на другие инстансы, однако пока
				// лидер их не переместит их удалять нельзя, а когда переместит,
				// то на фолловер приедет запись о перемещении и версия объекта
				// будет удалёна и с фолловера тоже
				//
				if (mc_o_moved (m) || ((config->sids[j] == self_id) && (mc_o_deleted (m) || mc_o_expired (m))))
				{
					struct tnt_object* o = o_mc_get (m);

					//
					// Удаляем версию объекта из кэша
					//
					[self->m_index remove:o];
					memcached_bytesUsage (self, o, -1);
					object_decr_ref (o);

					//
					// ... и удаляем её из буфера (из памяти вычистится при
					// сборке мусора)
					//
					--sbufs_count[j];
					oos[k] = NULL;
				}
			}
		}

		//
		// Перемещение версий объектов должен выполнять только лидер шарда
		//
		if (self_is_leader)
		{
			//
			// Здесь может вылететь исключение на попытке заблокировать
			// лок при прерывании данной нити, поэтому делаем внешний блок
			// @try, так как нужно корректно освободить захваченные версии
			// объектов
			//
			@try
			{
				//
				// Во первых нужно синхронизироваться с другими командами и
				// обработчиками
				//
				rlock (rcvr_lock (self_id));

				//
				// Опять идём по всем буферам пока данная нить не прервана и данный
				// инстанс не потерял роль лидера (например это может произойти на
				// захвате лока или параллельно сохранению данных в других шардах
				// или при сохранении данных локально, поэтому данное условие нужно
				// проверять после каждого шага заново)
				//
				for (u16 j = 0; (j < config->scount) && (self->m_balancer == fiber) && ([[self shard] role] == SHARD_ROLE_LEADER); ++j)
				{
					//
					// Если буфер пуст, то ничего делать не нужно
					//
					if (sbufs_count[j] == 0)
						continue;

					//
					// Версии объектов, которые должны храниться на данном шарде,
					// никуда перемещать не нужно (только освободить локальные
					// ссылки на последнем этапе)
					//
					// Заодно данная проверка гарантирует, что мы не попытаемся
					// дважды захватить лок на чтение (в memcached_store_on) для
					// данного шарда и в случае, если на локе в ожидании висит ещё
					// и нить, ожидающая исключительной блокировки, не повиснем
					// намертво
					//
					if (config->sids[j] == self_id)
						continue;

					//
					// Собранные для данного шарда объекты
					//
					struct MC_Object** oos = (struct MC_Object**)sbufs[j].ptr;
					//
					// ... и их количество (включая NULL)
					//
					int ocount = tbuf_len (&sbufs[j])/sizeof (struct MC_Object*);

					//
					// Пытаемся сохранить копии версий объектов на лидере другого
					// шарда
					//
					// Здесь нам нужно перехватить ошибку и вывести сообщение в лог.
					// Поскольку это проблемы с конкретным шардом, то после вывода
					// сообщения в лог идём на обработку данных следующего шарда, а
					// данные для этого шарда останутся пока в кэше до следующей
					// попытки их перемещения
					//
					// Проблемы с шардами могут возникать из-за сбоев или недоступности
					// их лидеров, однако они должны со временем устраняться либо
					// автоматически либо администраторами и это не повод останавливать
					// перенос данных на другие шарды
					//
					@try
					{
						u8 results[ocount] = {};
						u16 rcount = memcached_store_on (config->sids[j], ocount, oos, results);
						assert (rcount == ocount);
						(void)rcount;
						(void)results;
					}
					@catch (IProtoError* e)
					{
						say_warn ("%s: shard:%"PRIu16" store on shard:%"PRIu16" [%"PRIu16":%s]: '%s', retry later",
								  __func__, self_id, config->sids[j], e->code, errcode_desc (e->code),
								  e->reason);
						[e release];
						continue;
					}
					@catch (Error* e)
					{
						say_warn ("%s: shard:%"PRIu16" store on shard:%"PRIu16" '%s', retry later",
								  __func__, self_id, config->sids[j], e->reason);
						[e release];
						continue;
					}
					@catch (id)
					{
						say_warn ("%s: shard:%"PRIu16" store on shard:%"PRIu16" 'unknown error', retry later",
								  __func__, self_id, config->sids[j]);
						continue;
					}

					//
					// Здесь версии объектов другой шард как-то обработал и ошибок
					// не диагностировал. Осталось сохранить факт копирования в
					// журнале данного шарда (это приведёт и к передаче этих записей
					// на его фолловеры) и в кэше, что приведёт к удалению текущих
					// версий из кэша
					//
					// Здесь так же как и в предыдущем случае может произойти сбой
					// сохранения, поэтому перехватываем ошибку и выводим сообщение
					// в лог. Ошибка может относится к шарду, на который данные
					// перемещаются, когда какая-то версия объекта оказалась
					// заблокирована выполнением другой команды или относится к
					// шарду, для которого запущен балансировщик. В первом случае
					// роль лидера шарда не теряется и можно продолжать обработку
					// шардов дальше, во втором случае роль лидера может быть
					// потеряна и надо прервать обработку. Поскольку новая роль
					// устанавливается для шарда до того, как будут останавливаться
					// нити сохранения данных, то можно не прерывать цикл, а идти
					// на попытку сохранить данные для следующего шарда. Если роль
					// лидера была потеряна, то цикл автоматически прервётся при
					// проверке условия сохранения лидерства над шардом
					//
					@try
					{
						//
						// Сначала создаём новые версии объектов (без данных, только
						// с добавленным флагом MOVED). Новые версии будут размещены
						// в локальном пуле памяти нити. При этом номера этих версий
						// равны номерам версий старых объектов, так как это по сути
						// просто установка флага, хотя и таким вот сложным путём.
						// Такой путь нужен, так как пока мы висели на предыдущих
						// шардах кто-то что-то мог поменять уже локально и наши
						// данные стали неактуальны. За правильную обработку такой
						// ситуации отвечает функция memcached_store_local
						//
						struct MC_Object* nos[ocount] = {};
						for (u16 k = 0; k < ocount; ++k)
						{
							if (oos[k])
							{
								struct tbuf bno = TBUF (NULL, 0, fiber->pool);
								nos[k] = mc_o_construct (&bno, mc_o_key (oos[k]), oos[k]->uflags,
														 oos[k]->mflags|MC_OBJECT_MFLAGS_MOVED,
														 oos[k]->exptime, oos[k]->version,
														 0, NULL);
							}
						}
						//
						// Сохраняем версии с флагом MOVED локально
						//
						// Если по каким-то причинам этого сделать не получится, то
						// ничего страшного, будет две копии версии объекта на двух
						// шардах, не более. Такие коллизии устраняются в
						// memcached_gets при объединении результатов
						//
						// Получившиеся перемещённые версии объектов из кэша на
						// данном шаге не чистим, это будет сделано на следующем
						// проходе, если до этого они не будут замещены новыми
						// версиями
						//
						u8 results[ocount] = {};
						u16 rcount = memcached_store_local (self_id, ocount, nos, results);
						assert (rcount == ocount);
						(void)rcount;
						(void)results;
					}
					@catch (IProtoError* e)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" [%"PRIu16":%s]: '%s', retry later",
								   __func__, self_id, config->sids[j], e->code, errcode_desc (e->code), e->reason);
						[e release];
						continue;
					}
					@catch (Error* e)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" '%s', retry later",
								   __func__, self_id, config->sids[j], e->reason);
						[e release];
						continue;
					}
					@catch (id)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" 'unknown error', retry later",
								   __func__, self_id, config->sids[j]);
						continue;
					}
				}

				//
				// Всё так или иначе завершилось, разблокируем шард
				//
				runlock (rcvr_lock (self_id));
			}
			@catch (id)
			{
				//
				// При сбросе с ожидания блокировки ничего делать не надо,
				// поэтому перехватываем исключение и продолжаем работу данной
				// функции дальше. Надо освободить захваченные версии объектов,
				// а прервана функция или нет определим потом по значению
				// указателя @a self->m_balancer
				//
			}
		}

		//
		// Освобождаем захваченные ссылки и чистим использованную память. Если
		// версии объектов были заменены в кэше на новые или удалены из кэша,
		// то это приведёт к автоматическому удалению объектов из памяти
		//
		fiber_gc ();
	}

	say_info ("%s: memcached balancer of shard:%"PRIu16" stopped", __func__, [[self shard] id]);

	self->m_balancer = nil;
	[[self shard] release];
}

/**
 * @brief Статистика по объекту состояния шарда
 */
static void
memcached_shard_stat_cb (int _base, void* _data)
{
	Memcached* self = _data;
	assert (self && (self->m_statbase == _base));

	stat_gauge_static (self->m_statbase, STAT_SHARD_OBJECTS           , [self->m_index size]);
	stat_gauge_static (self->m_statbase, STAT_SHARD_OBJECTS_IDX_BYTES , [self->m_index bytes]);
	stat_gauge_static (self->m_statbase, STAT_SHARD_OBJECTS_BYTES     , self->m_stats.obj_bytes);
	stat_gauge_static (self->m_statbase, STAT_SHARD_OBJECTS_SLAB_BYTES, self->m_stats.slab_bytes);
}

-(Memcached*)
init_with_shard:(id<Shard>)_shard
{
	[super init_with_shard:_shard];

	m_statbase = -1;
	{
		char buf[128];
		snprintf (buf, sizeof (buf) - 1, "shard_%"PRIu16"_memcached", [_shard id]);
		m_statbase = stat_register_any (buf, memcached_shard_stat_cb, self, g_memcached_shard_statnames,
										nelem (g_memcached_shard_statnames));
	}

	memset (&m_stats, 0, sizeof (m_stats));
	m_balancer = nil;

	//
	// Инициализация пустого кэша делается так же, как и его очистка
	//
	memcached_flushAllOnly (self);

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

				//
				// Реагируем на смену статуса
				//
				say_debug ("%s: set state %"PRIi8" of memcached", __func__, [self state]);
				switch ([self state])
				{
					//
					// Запускаем балансир при переходе в рабочий режим, если он
					// ещё не запущен
					//
					case SHARD_STATE_VALID_D:
						if (!m_balancer)
						{
							if (!fiber_create ("memcached/balancer", memcached_balancer, self))
								panic ("%s: can't start balancer of shard:%"PRIu16, __func__, [[self shard] id]);
						}
						break;

					//
					// Во всех остальных режимах останавливаем балансир
					//
					default:
						if (m_balancer)
							fiber_cancel (m_balancer);
						break;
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
						iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "key '%.*s' is not '\\0' terminated",
										  (int)m->klen, mc_o_key (m));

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
			// Новая версия команды удаления отсутствует, так как используется
			// команда add_or_replace с указанием, что объект удалён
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
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "ERASE(v00) argument is not '\\0' terminated");

				while (tbuf_len (&op) > 0)
				{
					const char* key = read_bytes (&op, strlen (op.ptr) + 1);

					say_debug3 ("%s: ERASE(v00) key:'%s'", __func__, key);
					memcached_eraseOneOnly (self, key);
				}
				break;
			}

			case mc_flush_all|TAG_WLOG:
				say_debug3 ("%s: FLUSH ALL", __func__);
				memcached_flushAllOnly (self);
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
	@catch (id)
	{
		say_error ("%s:%s", __func__, "unknown error");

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
	tbuf_printf (_out, "%smemcached_state%s%s%s", _pfx, _dlm, shard_state_a ([self state]), _sfx);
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
	// Нить балансировки данных должна быть остановлена
	//
	assert (!m_balancer);

	//
	// Удаляем блок статистики
	//
	if (m_statbase > -1)
		stat_unregister (m_statbase);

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
 * @brief Отправить запрос для заданного списка ключей ко всем шардам, на
 *        которых размещён мемкэш и объединить результаты
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 *
 * Результат аналогичен результату функции memcached_gets_local, за исключением
 * того, что все итоговые объекты гарантировано распределены в пуле памяти нити
 * вне зависимости от источника их получения.
 */
static u16
memcached_gets (const struct MC_Config* _config, const u8* _keys, struct MC_Object* _oos[])
{
	assert (_config);
	assert (_keys);
	assert (_oos);

	//
	// Число ключей == количество объектов в результате
	//
	u16 kcount = memcached_keyscount (_keys);
	if (kcount == 0)
		return 0;

	//
	// Сбрасываем место под результат в известное начальное состояние
	//
	memset (_oos, 0, kcount*sizeof (_oos[0]));

	//
	// Остальной код выполняется в блоке try, чтобы гарантировать очистку mbox
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	@try
	{
		//
		// Шаблон заголовка запроса
		//
		static const struct iproto msgh = {MC_REQ_GETS, {0}, 0, 0};

		//
		// Данные запроса
		//
		struct iovec data[] =
			{
				{(void*)_keys, memcached_keyslen (_keys)},
			};

		//
		// Отправляем запрос к лидерам всех шардов (в том числе и заблокированных)
		// без ожидания ответа
		//
		// В ответ будет возвращено число отправленных запросов, ответы на которые
		// надо будет подождать
		//
		u16 sent = memcached_broadcast (_config->leader_only, &mbox, _config->scount_all,
										_config->sids, &msgh, data, nelem (data));
		//
		// Выше запросы были только записаны в выходные буфера, но реально в
		// сеть отправлены не были, поэтому при переходе к выборке локальных
		// данных они так и повиснут в буфере, пока все локальные данные не
		// будут выбраны и данная нить не перейдёт к ожиданию ответов. Поэтому
		// на несколько циклов обработки событий отдаём управление, чтобы
		// запустить реальную передачу запросов другим инстансам. Это позволит
		// увеличить параллелизацию выборки данных
		//
		if ((sent > 0) && (fiber_idle () < 0))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
													  "(sent:%"PRIu16"/all:%"PRIu16")",
							  sent, _config->scount_all);

		//
		// Если часть нужных шардов расположена локально
		//
		if (sent < _config->scount_all)
		{
			//
			// Поскольку запросы выше были отправлены только шардам, для которых
			// данный инстанс не является лидером (или для которых нет локальных
			// копий), то пока они формируют ответы и присылают их нам надо
			// запросить данные от локальных шардов
			//
			// С помощью переменной local контролируем число локально обработанных
			// шардов для того, чтобы гарантировать, что все шарды будут опрошены,
			// так как пока ждали на fiber_idle условия разделения шардов на
			// локальные и нелокальные могли измениться из-за изменения состояния
			// локальных шардов
			//
			u16 local = 0;
			for (u16 i = 0; i < _config->scount_all; ++i)
			{
				if (!memcached_remote_only (_config->sids[i], _config->leader_only))
				{
					struct MC_Object* oos[kcount] = {};
					u16 ocount = memcached_gets_local (_config->sids[i], _keys, oos);
					assert (ocount == kcount);

					u16 mcount = memcached_gets_merge (ocount, _oos, oos);
					assert (mcount == ocount);
					(void)mcount;

					++local;
				}
			}

			//
			// Проверяем, что мы так или иначе прошли все шарды из конфигурации
			// Memcached
			//
			if ((sent + local) != _config->scount_all)
				iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
														  "(sent:%"PRIu16"+local:%"PRIu16" != all:%"PRIu16")",
								  sent, local, _config->scount_all);

			//
			// На данный момент @a _oos содержит ссылки на локальные объекты
			// из локальных шардов (и гарантировано не содержит объектов,
			// распределённых в пуле памяти нити)
			//
			// Для того, чтобы вызывающая процедура не была связана обязательствами
			// по использованию возвращённого результата без передачи управления
			// другим нитям копируем все итоговые объекты в пул памяти нити
			//
			for (u16 i = 0; i < kcount; ++i)
			{
				if (_oos[i])
				{
					struct tbuf boo = TBUF (NULL, 0, fiber->pool);
					_oos[i] = mc_o_copy (&boo, _oos[i]);
				}
			}
		}

		//
		// Время, до которого будем ждать прихода ответов от всех инстансов
		// или 0, если таймаут не задан
		//
		ev_tstamp deadline = 0.0;
		if (cfg.memcached_iproto_timeout > 0.0)
			deadline = ev_now () + cfg.memcached_iproto_timeout;

		//
		// Ждём и объединяем ответы
		//
		for (u16 i = 0; i < sent; ++i)
		{
			//
			// Если ответов ещё нет, то надо подождать дав поработать другим
			// нитям
			//
			if (TAILQ_EMPTY (&mbox.msg_list))
			{
				//
				// Если всех ответов не дождались, то это ошибка
				//
				if (!memcached_wait4reply (deadline))
					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
															  "(got:%"PRIu16"/sent:%"PRIu16"/all:%"PRIu16")",
										i, sent, _config->scount_all);
			}

			//
			// Извлекаем очередной ответ и проверяем его
			//
			// Несмотря на то, что iproto_mbox_get возвращает iproto*, а не
			// iproto_retcode всё будет работать корректно из-за реализации
			// макроса MC_IPROTO_REPLY_CHECK, который аккуратно проверяет
			// размер ответа
			//
			struct iproto_retcode* reply = (void*)iproto_mbox_get (&mbox);
			MC_IPROTO_REPLY_CHECK (reply);

			//
			// Буфер для разбора ответа
			//
			struct tbuf rbuf = TBUF (reply->data, reply->data_len - sizeof (reply->ret_code), NULL);
			//
			// Читаем количество объектов в ответе
			//
			u16 ocount = read_u16 (&rbuf);
			assert (ocount == kcount);

			//
			// Разбираем ответ на объекты
			//
			struct MC_Object* oos[ocount] = {};
			for (u16 i = 0; i < ocount; ++i)
			{
				u8 exists = read_u8 (&rbuf);
				if (exists)
				{
					struct MC_Object* m = read_bytes (&rbuf, sizeof (struct MC_Object));
					(void)read_bytes (&rbuf, mc_o_len (m) - sizeof (*m));

					oos[i] = m;
				}
			}

			//
			// Присоединяем ответ к итогу
			//
			// Копии объектов не создаём, так как ответ уже расположен в пуле
			// памяти данной нити (обеспечивается iproto_future_resolve, которая
			// копирует ответ в связанный с mbox пул памяти)
			//
			u16 mcount = memcached_gets_merge (ocount, _oos, oos);
			assert (mcount == ocount);
			(void)mcount;
		}
	}
	@finally
	{
		iproto_mbox_release (&mbox);
	}

	//
	// Возвращаем количество полученных объектов
	//
	return kcount;
}

/**
 * @brief Отправить запрос для заданного списка ключей ко всем шардам, на
 *        которых размещён мемкэш и объединить результаты
 *
 * Параметр @a _keys должен быть в формате, возвращаемом функцией
 * memcached_keysparse.
 *
 * Алгоритм полностью аналогичен memcached_gets. Все пояснения смотри там.
 */
static u16
memcached_gets_op (const struct MC_Config* _config, const u8* _keys, struct MC_OP _ops[])
{
	assert (_config);
	assert (_keys);
	assert (_ops);

	u16 kcount = memcached_keyscount (_keys);
	if (kcount == 0)
		return 0;
	memset (_ops, 0, kcount*sizeof (_ops[0]));

	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	@try
	{
		static const struct iproto msgh = {MC_REQ_GETS_OP, {0}, 0, 0};
		struct iovec data[] =
			{
				{(void*)_keys, memcached_keyslen (_keys)},
			};

		u16 sent = memcached_broadcast (_config->leader_only, &mbox, _config->scount_all,
										_config->sids, &msgh, data, nelem (data));
		if ((sent > 0) && (fiber_idle () < 0))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
													  "(sent:%"PRIu16"/all:%"PRIu16")",
								sent, _config->scount_all);

		if (sent < _config->scount_all)
		{
			u16 local = 0;
			for (u16 i = 0; i < _config->scount_all; ++i)
			{
				if (!memcached_remote_only (_config->sids[i], _config->leader_only))
				{
					struct MC_OP ops[kcount] = {};
					u16 ocount = memcached_gets_op_local (_config->sids[i], _keys, ops);
					assert (ocount == kcount);
					u16 mcount = memcached_gets_op_merge (ocount, _ops, ops);
					assert (mcount == ocount);
					(void )mcount;
				}
			}

			if ((sent + local) < _config->scount_all)
				iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
														  "(sent:%"PRIu16"+local:%"PRIu16" < all:%"PRIu16")",
								  sent, local, _config->scount_all);
		}

		ev_tstamp deadline = 0.0;
		if (cfg.memcached_iproto_timeout > 0.0)
			deadline = ev_now () + cfg.memcached_iproto_timeout;

		for (u16 i = 0; i < sent; ++i)
		{
			if (TAILQ_EMPTY (&mbox.msg_list))
			{
				if (!memcached_wait4reply (deadline))
					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all shards data "
															  "(got:%"PRIu16"/sent:%"PRIu16"/all:%"PRIu16")",
										i, sent, _config->scount_all);
			}

			struct iproto_retcode* reply = (void*)iproto_mbox_get (&mbox);
			MC_IPROTO_REPLY_CHECK (reply);

			struct tbuf rbuf = TBUF (reply->data, reply->data_len - sizeof (reply->ret_code), NULL);
			u16 ocount = read_u16 (&rbuf);
			assert (ocount == kcount);

			struct MC_OP ops[ocount] = {};
			for (u16 i = 0; i < ocount; ++i)
			{
				ops[i].exists = read_u8 (&rbuf);
				if (ops[i].exists)
				{
					ops[i].exptime = read_u32 (&rbuf);
					ops[i].uflags  = read_u16 (&rbuf);
					ops[i].mflags  = read_u16 (&rbuf);
					ops[i].version = read_u64 (&rbuf);
				}
			}

			u16 mcount = memcached_gets_op_merge (ocount, _ops, ops);
			assert (mcount == ocount);
			(void)mcount;
		}
	}
	@finally
	{
		iproto_mbox_release (&mbox);
	}

	return kcount;
}

/**
 * @brief Сохранить заданный список новых версий объектов на лидере мастер-шарда
 *
 * Данная функция должна вызываться только из обработчиков протокола Memcached,
 * так как она самостоятельно блокирует/разблокирует локальный шард.
 *
 * @param[out] _results u8[_count](0 - объект не сохранён, 1 - добавлен, 2 - заменён).
 */
static u16
memcached_store (const struct MC_Config* _config, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
{
	assert (_config);
	assert (_nos);
	assert (_results);

	if (_config->read_only)
		iproto_raise (ERR_CODE_NODE_IS_RO, "memcached configuration is read only");

	//
	// Сохраняем данные на лидере мастер-шарда
	//
	return memcached_store_on (_config->sids[0], _ocount, _nos, _results);
}

void
memcached_set (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		//
		// Засекаем время
		//
		STAT_START (_config->statbase, true);

		//
		// Проверяем размер значения
		//
		CHECK_VLEN (_param->bytes);

		//
		// Список ключей, который по протоколу должен состоять из единственного
		// ключа
		//
		// Не смотря на то, что ключ по протоколу может быть только один всё
		// равно функцию делаем универсальной, так как это ничего не стоит
		//
		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		//
		// Запрашиваем параметры имеющихся версий объектов. Ни ключи ни суффиксы
		// ни значения нам не нужны, поэтому сокращаем объём трафика и используем
		// GETS_OP
		//
		struct MC_OP ops[kcount] = {};
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		//
		// Версии объектов
		//
		// Даже если объект помечен как удалённый или имеет истёкший срок жизни
		// всё равно нам нужно использовать его версию, чтобы гарантировать, что
		// новая версия корректно заменит имеющуюся откуда бы она не была получена.
		// И только если объекта нет, то это значит, что его нет ни на одном
		// шарде и можно начать отсчёт версий заново
		//
		u64 versions[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			if (ops[i].exists)
				versions[i] = ops[i].version;
		}

		//
		// Ключи из запроса для формирования новых версий объектов
		//
		const char* akeys[ocount] = {};
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		//
		// Конструируем новые версии объектов. От предыдущих версий объектов
		// используем только номера версий, так как по сути новая версия это
		// полностью новый объект
		//
		// Здесь нет смысла использовать mc_o_new, так как не известно будут
		// ли версии объектов сохраняться локально или отправляться на другой
		// инстанс, а mc_o_new требует аккуратного освобождения памяти
		//
		struct MC_Object* nos[akcount] = {};
		for (u16 i = 0; i < akcount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 versions[i] + 1, _param->bytes, _param->data);
		}

		//
		// Сохраняем новые версии объектов
		//
		u8 results[akcount] = {};
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		//
		// Формируем ответ клиенту
		//
		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_STORED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		//
		// Результат замеров
		//
		MEMCACHED_STAT_STOP (_config->statbase, STAT_SET, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_add (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP ops[kcount] = {};
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		u64 versions[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			if (ops[i].exists && !mc_op_deleted (&ops[i]) && !mc_op_expired (&ops[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				return;
			}

			if (ops[i].exists)
				versions[i] = ops[i].version;
		}

		const char* akeys[ocount] = {};
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object* nos[akcount] = {};
		for (u16 i = 0; i < akcount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 versions[i] + 1, _param->bytes, _param->data);
		}

		u8 results[akcount] = {};
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_STORED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_ADD, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_replace (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP ops[kcount] = {};
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				return;
			}
		}

		const char* akeys[ocount] = {};
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object* nos[akcount] = {};
		for (u16 i = 0; i < akcount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 ops[i].version + 1, _param->bytes, _param->data);
		}

		u8 results[akcount] = {};
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_STORED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_REPLACE, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_cas (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP ops[kcount] = {};
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_FOUND, _wbuf);
				return;
			}

			if (ops[i].version != _param->value)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_EXISTS, _wbuf);
				return;
			}
		}

		const char* akeys[ocount] = {};
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object* nos[akcount] = {};
		for (u16 i = 0; i < akcount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 ops[i].version + 1, _param->bytes, _param->data);
		}

		u8 results[akcount] = {};
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_STORED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_CAS, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_append (const struct MC_Config* _config, struct MC_Param* _param, i8 _back, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object* oos[kcount] = {};
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				return;
			}

			CHECK_VLEN (oos[i]->vlen + _param->bytes);
		}

		struct tbuf values[ocount];
		for (u16 i = 0; i < ocount; ++i)
		{
			values[i] = TBUF (NULL, 0, fiber->pool);

			tbuf_ensure (&values[i], oos[i]->vlen + _param->bytes);
			if (_back > 0)
			{
				tbuf_append (&values[i], mc_o_val (oos[i]), oos[i]->vlen);
				tbuf_append (&values[i], _param->data, _param->bytes);
			}
			else
			{
				tbuf_append (&values[i], _param->data, _param->bytes);
				tbuf_append (&values[i], mc_o_val (oos[i]), oos[i]->vlen);
			}
		}

		struct MC_Object* nos[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), _param->uflags, 0, _param->exptime,
									 oos[i]->version + 1, tbuf_len (&values[i]), values[i].ptr);
		}

		u8 results[ocount] = {};
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_STORED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_APPEND, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_inc (const struct MC_Config* _config, struct MC_Param* _param, i8 _sign, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object* oos[kcount] = {};
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_FOUND, _wbuf);
				return;
			}

			if (!memcached_is_numeric (mc_o_val (oos[i]), oos[i]->vlen))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_CLIENT_ERROR, _wbuf);
				return;
			}
		}

		struct tbuf values[ocount];
		for (u16 i = 0; i < ocount; ++i)
		{
			values[i] = TBUF (NULL, 0, fiber->pool);

			u64 value = memcached_natoq (mc_o_val (oos[i]), mc_o_val (oos[i]) + oos[i]->vlen);
			if (_sign > 0)
			{
				value += _param->value;
			}
			else
			{
				if (_param->value > value)
					value = 0;
				else
					value -= _param->value;
			}

			tbuf_printf (&values[i], "%"PRIu64, value);
		}

		struct MC_Object* nos[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0, oos[i]->exptime,
									 oos[i]->version + 1, tbuf_len (&values[i]), values[i].ptr);
		}

		u8 results[ocount] = {};
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				if (!_param->noreply)
					net_add_iov (_wbuf, values[i].ptr, tbuf_len (&values[i]));
				MC_ADD_IOV_LIT_NR (_param->noreply, g_CRLF, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_INC, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_touch (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object* oos[kcount] = {};
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_FOUND, _wbuf);
				return;
			}
		}

		struct MC_Object* nos[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0, _param->exptime,
									 oos[i]->version + 1, oos[i]->vlen, mc_o_val (oos[i]));
		}

		u8 results[ocount] = {};
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_TOUCHED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_TOUCH, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_del (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP ops[kcount] = {};
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_FOUND, _wbuf);
				return;
			}
		}

		const char* akeys[ocount] = {};
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object* nos[akcount] = {};
		for (u16 i = 0; i < akcount; ++i)
		{
			struct tbuf bno = TBUF (NULL, 0, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], ops[i].uflags, MC_OBJECT_MFLAGS_DELETED,
									 ops[i].exptime, ops[i].version + 1, 0, NULL);
		}

		u8 results[akcount] = {};
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_DELETED, _wbuf);
				++hits;
			}
			else
			{
				MC_ADD_IOV_LIT_NR (_param->noreply, g_NOT_STORED, _wbuf);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, STAT_DEL, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_get (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be greater than 0)",
							  kcount);

		struct MC_Object* oos[kcount] = {};
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < ocount; ++i)
		{
			if (oos[i] && !mc_o_deleted (oos[i]) && !mc_o_expired (oos[i]))
			{
				mc_o_write (oos[i], _nover, _wbuf);
				++hits;

				continue;
			}

			++misses;
		}

		MC_ADD_IOV_LIT (g_END, _wbuf);

		stat_aggregate_static (_config->statbase, STAT_GET_KEYS, kcount);
		MEMCACHED_STAT_STOP (_config->statbase, STAT_GET, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf);
}

void
memcached_gat (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param);
		u16 kcount = memcached_keyscount (keys);
		if (kcount == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be greater than 0)",
							  kcount);

		struct MC_Object* oos[kcount] = {};
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		struct MC_Object* nos[ocount] = {};
		for (u16 i = 0; i < ocount; ++i)
		{
			if (oos[i] && !mc_o_deleted (oos[i]) && !mc_o_expired (oos[i]))
			{
				struct tbuf bno = TBUF (NULL, 0, fiber->pool);
				nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0,
										 _param->exptime, oos[i]->version + 1,
										 oos[i]->vlen, mc_o_val (oos[i]));
			}
		}

		u8 results[ocount] = {};
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (nos[i] && (results[i] > 0))
			{
				mc_o_write (nos[i], _nover, _wbuf);
				++hits;

				continue;
			}

			++misses;
		}

		MC_ADD_IOV_LIT (g_END, _wbuf);

		stat_aggregate_static (_config->statbase, STAT_GAT_KEYS, kcount);
		MEMCACHED_STAT_STOP (_config->statbase, STAT_GAT, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf);
}

void
memcached_flushAll (const struct MC_Config* _config _unused_, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		if (_param->sid >= MAX_SHARDS)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
								_param->sid, MAX_SHARDS - 1);

		id<Shard> shard = rcvr_shard (_param->sid);
		if (shard && ([shard role] == SHARD_ROLE_LEADER))
		{
			//
			// Захватываем исключительную блокировку шарда, так как данная
			// команда влияет на все версии объектов и нужно гарантировать,
			// что все они свободны от изменений
			//
			wlock (rcvr_lock (_param->sid));
			@try
			{
				memcached_flushAll_local (_param->sid);
			}
			@finally
			{
				wunlock (rcvr_lock (_param->sid));
			}
		}
		else
		{
			memcached_flushAll_remote (_param->sid);
		}

		MC_ADD_IOV_LIT_NR (_param->noreply, g_OK, _wbuf);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_param->noreply, g_SERVER_ERROR, _wbuf);
}

void
memcached_stats (const struct MC_Config* _config _unused_, struct MC_Param* _param, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		if (_param->sid >= MAX_SHARDS)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
							  _param->sid, MAX_SHARDS - 1);

		struct tbuf out = TBUF (NULL, 0, fiber->pool);

		if (rcvr_shard (_param->sid))
			memcached_stats_local (_param->sid, &out);
		else
			memcached_stats_remote (_param->sid, &out);

		net_add_iov (_wbuf, out.ptr, tbuf_len (&out));
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (false, g_SERVER_ERROR, _wbuf);
}

void
memcached_version (const struct MC_Config* _config _unused_, struct MC_Param* _param _unused_, struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_wbuf);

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
	// Конфигурация мемкэша для выполнения команд
	//
	struct MC_Config* config = (struct MC_Config*)va_arg (_ap, struct MC_Config*);
	//
	// Захватываем собственную ссылку на конфигурацию, так как конфигурация
	// может быть перезагружена без сброса соединения с клиентом и ссылка
	// нужна, чтобы инстанс не упал когда конфигурация будет изменена
	//
	// Захват с помощью autorelease не делаем, так как нужно, чтобы данная
	// ссылка существовала вне завимимости от сборки мусора. Это конечно
	// потеря памяти при использовании fiber_destroy_all, но незначительная
	//
	object_incr_ref (memcached_config_o (config));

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
			// Если конфигурация переведена в режим read-only то отправляем
			// клиенту сообщение об ошибке сервера и закрываем соединение
			//
			// Это будет работать и при перезагрузке конфигурации и если
			// конфигурация переведена в режим read-only. В обоих случаях
			// нужно клиентов обламывать, так как шардирование может работать
			// некорректно
			//
			if (config->read_only)
			{
				MC_ADD_IOV_LIT_NR (false, g_SERVER_ERROR, &wbuf);
				p = -1;
			}
			//
			// Иначе разбираем и выполняем команды из буфера
			//
			else
			{
				p = memcached_dispatch (config, fd, &rbuf, &wbuf);
			}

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
			// Если закончились команды или превышен лимит на количество
			// выполненных за раз команд то отправляем результат пользователю,
			// а пока он отправляется даём поработать другим нитям инстанса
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
			// Чтобы избежать блокировки работы сервера постоянными запросами
			// (типа get/gets, которые могут выполняться только к локальным
			// шардам без передачи управления другим нитям) вводим принудительную
			// передачу управления после обработки каждого блока команд до
			// появления данных на сокете или его готовности для записи
			//
			@try
			{
				if (fiber_io_ready (fd, EV_READ|EV_WRITE, 0) < 0)
					break;
			}
			@catch (id w)
			{
				//
				// При возникновении непонятного события закрываем соединение
				//
				// Здесь нельзя полагаться на обработку исключений внешним
				// блоком try, так как там для исключений типа id предусмотрено
				// использование free, что для событий не подходит
				//
				say_warn ("%s: unknown event %p on fiber_io_ready", __func__, w);
				break;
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
	@catch (id)
	{
		say_warn ("%s:%s", __func__, "unknown error");
	}
	@finally
	{
		palloc_unregister_gc_root (fiber->pool, &rbuf);
		netmsg_head_dealloc (&wbuf);
		close (fd);

		object_decr_ref (memcached_config_o (config));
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
 * @brief Проверка конфигурации
 */
static int
memcached_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Общий счётчик ошибок
	//
	int errors = 0;

	//
	// Пул памяти для разбора конфигурации
	//
	struct palloc_config config = { .name = __func__ };
	struct palloc_pool* config_pool = palloc_create_pool (config);

	//
	// Общий список шардов всех конфигураций мемкэшей для проверки глобальной
	// уникальности идентификаторов
	//
	struct tbuf sids = TBUF (NULL, 0, config_pool);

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

		//
		// Проверяем адрес
		//
		{
			struct sockaddr_in addr = {};
			if (atosin ((*p)->addr, &addr) < 0)
			{
				say_error ("%s: you must define valid address of memcache '%s'", __func__,
						   (((*p)->addr) ? (*p)->addr : "NULL"));
				++errors;
				continue;
			}
		}

		//
		// Число активных шардов, отмеченных как мастер-шард, для заданной
		// конфигурации мемкэша
		//
		int shards_master = 0;

		//
		// Общее число активных шардов
		//
		int shards_active = 0;

		//
		// Проходим по всем идентификаторам шардов и проверяем сразу все условия
		// не пропуская какие-либо из них из-за предыдущих ошибок
		//
		for (struct octopus_cfg_memcached_shards** sp = (*p)->shards; sp && *sp; ++sp)
		{
			if (!CNF_STRUCT_DEFINED (*sp))
				continue;

			//
			// Проверяем само значение конфигурации
			//
			u16 sid = (*sp)->sid;
			if (sid >= MAX_SHARDS)
			{
				say_error ("%s: sid:%i of memcache '%s' is out of range [0, %i]",
						   __func__, sid, (*p)->addr, MAX_SHARDS - 1);
				++errors;
			}

			//
			// Проверяем, что заданный идентификатор шарда уникален в пределах
			// всех сконфигурированных мемкэшей
			//
			if ((tbuf_len (&sids)/sizeof (sid)) > 0)
			{
				if (bsearch (&sid, sids.ptr, tbuf_len (&sids)/sizeof (sid), sizeof (sid), cmp_sids))
				{
					say_error ("%s: sid:%i of memcache '%s' allready in use",
							   __func__, sid, (*p)->addr);
					++errors;
				}
			}

			//
			// Добавляем идентификатор шарда в общий список и досортируем его
			// для быстрого поиска
			//
			tbuf_append (&sids, &sid, sizeof (sid));
			if ((tbuf_len (&sids)/sizeof (sid)) > 1)
				qsort (sids.ptr, tbuf_len (&sids)/sizeof (sid), sizeof (sid), cmp_sids);

			//
			// Подсчитываем число активных шардов
			//
			if ((*sp)->enabled != 0)
			{
				++shards_active;

				//
				// Подсчитываем число активных мастер-шардов
				//
				if ((*sp)->master != 0)
					++shards_master;
			}
		}

		//
		// Число мастер-шардов должно быть равно 1
		//
		if (shards_master != 1)
		{
			say_error ("%s: only one enabled master-shard must be defined for memcache '%s' (got %i)",
					   __func__, (*p)->addr, shards_master);
			++errors;
		}

		//
		// Проверяем число активных шардов в зависимости от алгоритма и сам
		// алгоритм
		//
		switch ((*p)->algo)
		{
			case 0:
				if (shards_active < 1)
				{
					say_error ("%s: enabled shards %i of algorithm:%i of memcache '%s' must be more than 0",
							   __func__, shards_active, (*p)->algo, (*p)->addr);
					++errors;
				}
				break;

			case 1:
				if (shards_active < 2)
				{
					say_error ("%s: enabled shards %i of algorithm:%i of memcache '%s' must be more than 1",
							   __func__, shards_active, (*p)->algo, (*p)->addr);
					++errors;
				}
				break;

			default:
				say_error ("%s: algorithm:%i is out of range [0, 1] of memcache '%s'",
						   __func__, (*p)->algo, (*p)->addr);
				++errors;
				break;
		}
	}

	palloc_destroy_pool (config_pool);
	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Перезагрузка конфигурации
 *
 * Предполагается, что конфигурация предварительно проверена и гарантировано
 * не содержит ошибок
 */
static void
memcached_config_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Останавливаем акцепторы, отключаем статистику и очищаем предыдущую
	// конфигурацию, если нужно
	//
	memcached_config_free ();

	//
	// Подсчитываем общее число конфигураций
	//
	g_mc_config_count = 0;
	for (struct octopus_cfg_memcached** p = _new->memcached; p && *p; ++p)
	{
		if (CNF_STRUCT_DEFINED (*p))
			++g_mc_config_count;
	}

	//
	// Если определена хоть одна конфигурация
	//
	if (g_mc_config_count > 0)
	{
		//
		// Распределяем память под указатели на конфигурации
		//
		g_mc_config = salloc (sizeof (struct MC_Config*)*g_mc_config_count);

		//
		// Пул памяти для временных буферов под идентификаторы шардов
		//
		struct palloc_config config = { .name = __func__ };
		struct palloc_pool* config_pool = palloc_create_pool (config);

		//
		// Для всех конфигураций используем одни и те же буфера, чтобы не
		// занимать много памяти и меньше её перераспределять
		//
		struct tbuf sids     = TBUF (NULL, 0, config_pool);
		struct tbuf sids_ext = TBUF (NULL, 0, config_pool);

		//
		// Снова идём по всем конфигурациям
		//
		int i = 0;
		for (struct octopus_cfg_memcached** p = _new->memcached; p && *p; ++i, ++p)
		{
			if (!CNF_STRUCT_DEFINED (*p))
				continue;

			//
			// Очищаем буфера
			//
			tbuf_reset (&sids);
			tbuf_reset (&sids_ext);

			//
			// Снова заполняем списки шардов
			//
			for (struct octopus_cfg_memcached_shards** sp = (*p)->shards; sp && *sp; ++sp)
			{
				if (!CNF_STRUCT_DEFINED (*sp))
					continue;

				//
				// Очередной идентификатор шарда
				//
				u16 sid = (*sp)->sid;

				//
				// Если шард не заблокирован
				//
				if ((*sp)->enabled != 0)
				{
					//
					// Добавляем идентификатор в список активных шардов
					//
					tbuf_append (&sids, &sid, sizeof (sid));

					//
					// Если это ещё и мастер-шард, то при необходимости перемещаем
					// этот идентификатор в начальную позицию
					//
					if (((*sp)->master != 0) && ((tbuf_len (&sids)/sizeof (sid)) > 1))
					{
						((u16*)sids.ptr)[(tbuf_len (&sids)/sizeof (sid)) - 1] = ((u16*)sids.ptr)[0];
						((u16*)sids.ptr)[0] = sid;
					}
				}
				//
				// Если шард заблокирован, то добавляем его в дополнительный
				// список
				//
				else
				{
					tbuf_append (&sids_ext, &sid, sizeof (sid));
				}
			}

			//
			// Создаём конфигурацию
			//
			g_mc_config[i] = memcached_config_new ((*p)->algo, (*p)->read_only, (*p)->leader_only,
													tbuf_len (&sids)/sizeof (u16), (u16*)sids.ptr,
													tbuf_len (&sids_ext)/sizeof (u16), (u16*)sids_ext.ptr);

			//
			// Статистика по мемкэшу всегда привязана к идентификатору мастер-шарда
			//
			{
				char buf[128];
				snprintf (buf, sizeof (buf) - 1, "memcached_%"PRIu16, g_mc_config[i]->sids[0]);
				g_mc_config[i]->statbase = stat_register_static (buf, g_memcached_statnames, nelem (g_memcached_statnames));
			}

			//
			// Запускаем нить приёма входящих соединений для данной конфигурации
			//
			g_mc_config[i]->acceptor = fiber_create ("memcached/acceptor", tcp_server, (*p)->addr,
														memcached_accept, NULL, &g_mc_config[i]);
			if (!g_mc_config[i]->acceptor)
				panic ("%s: can't create memcached/acceptor of %s, exit", __func__, (*p)->addr);
		}

		palloc_destroy_pool (config_pool);
	}
}

/**
 * @brief Для сокращения длинных строк
 */
#define MC_COMMON_FLAGS (IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE)

/**
 * @brief Завершение инициализации после загрузки локальных данных
 */
static void
memcached_init_finalize (struct iproto_service* _primary, struct iproto_service* _secondary, void* _data _unused_)
{
	//
	// Регистрируем собственные @a iproto обработчики для команд
	//
	// Поскольку протокол @a iproto используется нами как вспомогательное,
	// то регистрируем его обработчики только для локального выполнения чтобы
	// исключить не нужную здесь переадресацию
	//
	service_register_iproto (_primary, MC_REQ_FLUSH_ALL, memcached_flushAll_cb, MC_COMMON_FLAGS|IPROTO_WLOCK);
	service_register_iproto (_primary, MC_REQ_STATS    , memcached_stats_cb   , MC_COMMON_FLAGS|IPROTO_NONBLOCK);
	service_register_iproto (_primary, MC_REQ_GETS     , memcached_gets_cb    , MC_COMMON_FLAGS|IPROTO_NONBLOCK);
	service_register_iproto (_primary, MC_REQ_GETS_OP  , memcached_gets_op_cb , MC_COMMON_FLAGS|IPROTO_NONBLOCK);
	service_register_iproto (_primary, MC_REQ_STORE    , memcached_store_cb   , MC_COMMON_FLAGS);

	//
	// На вторичном порту регистрируем только обработчики stats и gets*
	//
	if (_secondary)
	{
		service_register_iproto (_secondary, MC_REQ_STATS  , memcached_stats_cb  , MC_COMMON_FLAGS|IPROTO_NONBLOCK);
		service_register_iproto (_secondary, MC_REQ_GETS   , memcached_gets_cb   , MC_COMMON_FLAGS|IPROTO_NONBLOCK);
		service_register_iproto (_secondary, MC_REQ_GETS_OP, memcached_gets_op_cb, MC_COMMON_FLAGS|IPROTO_NONBLOCK);
	}

	//
	// Разбираем конфигурацию и запускаем акцепторы на заданных портах в
	// привязке к конфигурации
	//
	memcached_config_reload (NULL, &cfg);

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
