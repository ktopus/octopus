/**
 * @file
 * @brief Модуль реализации Memcached
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <alloca.h>
#include <features.h>
#include <ctype.h>
#include <math.h>
#include <stdlib.h>

#include <fiber.h>
#include <index.h>
#include <say.h>
#include <vbuf.h>
#include <salloc.h>
#include <stat.h>
#include <util.h>
#include <octopus_ev.h>
#include <iproto.h>
#include <iproto_mbox.h>
#include <net.h>
#include <net_service.h>
#include <net_egress_iproto.h>
#include <net_service_iproto_sharded.h>

#include <third_party/crc32.h>
#include <third_party/murmur_hash2.h>
#include <third_party/murmur_hash3.h>

#include <log_io.h>
#include <log_io_reader.h>
#include <log_io_executor.h>
#include <log_io_raft.h>
#include <log_io_recovery.h>
#include <onlineconf.h>

#include "memcached.h"
#include "memcached_version.h"

/**
 * @brief Максимальный размер памяти для распределения на стеке
 *
 * Размер стека fiber ограничен, так как их может быть очень много и большинство
 * не требует большого размера стека. Поскольку размер некоторых массивов при
 * работе memcached не ограничен, то введён данный лимит. Если размер памяти,
 * который занимает массив меньше этого лимита, то массив распределяется на стеке
 * с помощью alloca. Если больше, то во временной памяти с помощью palloc.
 */
#define MC_ALLOCA_LIMIT 1024

/**
 * @brief Распределить временный массив для заданного типа объектов
 *
 * Гарантируется существование массива только в пределах вызвавшей функции.
 */
#define MC_ALLOC_TMP(_type, _count, _pool) \
	({ \
		size_t __0_size  = (_count)*sizeof (_type); \
		(__0_size < MC_ALLOCA_LIMIT) ? alloca (__0_size) : palloc (_pool, __0_size); \
	})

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
#define MEMCACHED_STAT_SHARD(_)     \
	_(SHARD_OBJECTS           , 0 ) \
	_(SHARD_OBJECTS_BYTES     , 1 ) \
	_(SHARD_OBJECTS_SLAB_BYTES, 2 ) \
	_(SHARD_OBJECTS_IDX_SLOTS , 3 ) \
	_(SHARD_OBJECTS_IDX_BYTES , 4 ) \
	_(SHARD_GETS_TIME         , 5 ) \
	_(SHARD_GETS_HITS         , 6 ) \
	_(SHARD_GETS_MISSES       , 7 ) \
	_(SHARD_GETS_KEYS         , 8 ) \
	_(SHARD_STORE_TIME        , 9 ) \
	_(SHARD_STORE_HITS        , 10) \
	_(SHARD_STORE_MISSES      , 11)

/**
 * @brief Коды статистики для операций, связанных с мемкэшом в целом
 */
#define MEMCACHED_STAT(_)  \
	_(CONNECTIONS    , 0 ) \
	_(CONNECTION_TIME, 1 ) \
	_(BYTES_READ     , 2 ) \
	_(BYTES_WRITTEN  , 3 ) \
	_(SET_TIME       , 4 ) \
	_(SET_HITS       , 5 ) \
	_(SET_MISSES     , 6 ) \
	_(ADD_TIME       , 7 ) \
	_(ADD_HITS       , 8 ) \
	_(ADD_MISSES     , 9 ) \
	_(REPLACE_TIME   , 10) \
	_(REPLACE_HITS   , 11) \
	_(REPLACE_MISSES , 12) \
	_(CAS_TIME       , 13) \
	_(CAS_HITS       , 14) \
	_(CAS_MISSES     , 15) \
	_(APPEND_TIME    , 16) \
	_(APPEND_HITS    , 17) \
	_(APPEND_MISSES  , 18) \
	_(INC_TIME       , 19) \
	_(INC_HITS       , 20) \
	_(INC_MISSES     , 21) \
	_(TOUCH_TIME     , 22) \
	_(TOUCH_HITS     , 23) \
	_(TOUCH_MISSES   , 24) \
	_(DEL_TIME       , 25) \
	_(DEL_HITS       , 26) \
	_(DEL_MISSES     , 27) \
	_(GET_TIME       , 28) \
	_(GET_HITS       , 29) \
	_(GET_MISSES     , 30) \
	_(GET_KEYS       , 31) \
	_(GAT_TIME       , 32) \
	_(GAT_HITS       , 33) \
	_(GAT_MISSES     , 34) \
	_(GAT_KEYS       , 35)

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
 *
 * @todo Скорее всего придётся делать транзакции как в Box, чтобы запросы
 *       пользователей на модификацию данных к мастер-шарду не обламывались
 *       на блокировке объектов в его функции перебалансировки. Это может
 *       происходить, когда функция перебалансировки будет ожидать сохранения
 *       результатов в журнал. Дополнительным условием является частое
 *       изменение клиентами данных с одними и теми же ключами. При этом
 *       облом самой функции перебалансировки для нас не страшен, но её
 *       так же придётся модифицировать, чтобы она открывала транзакции
 *       только в момент сохранения данных с предварительной проверкой
 *       имеющихся объектов на возможность замены.
 *
 *       Замечание актуально и для Memcached и может быть актуально для
 *       opengraph, если там тоже есть частая модификация одних и тех же
 *       данных.
 *
 *       При этом в старой версии Memcached делались такие же блокировки и
 *       удаление устаревших данных писалось в журнал, то есть если там это
 *       прокатывало, то может прокатить и здесь и делать транзакции не нужно.
 *       Но с транзакциями должно быть гораздо красивее. С ними в тестах,
 *       например 01_test_errors.rb, не нужно будет вообще делать задержки
 *       на перебалансировки при выполнении команды set через все инстансы
 *       после каждой итерации, а только итоговую :-). К тому же транзакции
 *       на параллельное изменение данных должно работать намного эффективнее
 *       и с меньшим количеством отказов.
 */
enum MC_ObjectType
{
	/**
	 * @brief Версия объекта ключ/данные
	 */
	MC_OBJECT = 1,

	/**
	 * @brief Конфигурация сервиса
	 */
	MC_CONFIG = 2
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
} __attribute__((packed));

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
	 *
	 * FIXME: не слишком ли маленькое значение, может лучше u64? Правда это
	 *        нарушит совместимость с предыдущим кодом.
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
 * @brief Структура для хранения дополнительной статистики по шарду
 */
struct MC_Shard_Stats
{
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
 * @brief Массив сервисов Memcached
 */
static net_service** g_mc_services = NULL;

/**
 * @brief Количество сервисов в массиве
 */
static u16 g_mc_service_count = 0;

/**
 * @brief Таймаут ожидания данных от клиента (в секундах)
 */
static ev_tstamp g_mc_client_timeout = 1.0;

/**
 * @brief Расширенная информация об ошибках разбора запросов
 */
static bool g_mc_parse_adv = false;

/**
 * @brief Блокировка удаления данных по истечению времени жизни
 */
static bool g_mc_no_expire = false;

/**
 * @brief Время жизни для объектов, для которых явно не указано время жизни
 */
static ev_tstamp g_mc_expire_force = 30.0;

/**
 * @brief Максимальное количество записей, которые будут обработаны за один
 *        раз функцией балансировки
 */
static int g_mc_balancer_per_loop = 1000;

/**
 * @brief Время, за которое функция балансировки должна обойти все записи
 */
static ev_tstamp g_mc_balancer_full_sweep = 3600;

/**
 * @brief In Memory хранилище ключ/объект
 */
@interface Memcached : DefaultExecutor
	{
		/**
		 * @brief Индекс, в котором хранятся все данные
		 *
		 * @todo На текущий момент в качестве ключей могут быть использованы
		 *       только C-строки. Это наследие прошлы реализаций. Для того,
		 *       чтобы можно было использовать в качестве ключей произвольные
		 *       данные (при реализации бинарного протокола).
		 */
		Index<HashIndex>* m_index;

		/**
		 * @brief Дополнительная статистика по шарду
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
	-(id) init_with_shard:(id<Shard>) _shard;

	/**
	 * @name Реализация интерфейса Executor
	 */
	/** @{*/
	-(const struct tnt_module*) module;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source;
	-(void) info:(struct vbuf*)_out ind:(u8)_ind;
	-(u64) snapshot:(XLog*)_snap ssn:(u64)_ssn;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Наименование модуля
 */
static const char g_MEMCACHED_NAME[] = "memcached";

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
 * @brief Проверка ответа и генерация исключения из сообщения
 *
 * На вход можно подавать как struct iproto* так и struct iproto_retcode*,
 * всё будет работать корректно.
 */
#define MC_IPROTO_REPLY_CHECK(__reply)                                                                              \
	{                                                                                                               \
		const struct iproto_retcode* _0_reply = (void*)(__reply);                                                   \
		if (!_0_reply || (_0_reply->data_len < sizeof (_0_reply->ret_code)) || (_0_reply->ret_code != ERR_CODE_OK)) \
		{                                                                                                           \
			u32 _0_msg_code = ERR_CODE_BAD_CONNECTION;                                                              \
			int _0_msg_len  = sizeof (g_NO_REPLY) - 1;                                                              \
			const char* _0_msg = g_NO_REPLY;                                                                        \
			if (_0_reply && (_0_reply->data_len >= sizeof (_0_reply->ret_code)))                                    \
			{                                                                                                       \
				_0_msg_code = _0_reply->ret_code;                                                                   \
				_0_msg_len  = _0_reply->data_len - sizeof (_0_reply->ret_code);                                     \
				_0_msg      = (const char*)_0_reply->data;                                                          \
			}                                                                                                       \
			iproto_raise_fmt (_0_msg_code, "%.*s", _0_msg_len, _0_msg);                                             \
		}                                                                                                           \
	}

/**
 * @brief Перехват исключений с сообщением и очисткой
 */
#define MC_CATCH_SAY_AND_RELEASE_ERROR(__config, __param, __msg, __wbuf)                               \
	@catch (IProtoError* e)                                                                            \
	{                                                                                                  \
		say_error ("%s: [%"PRIu16":%s]: %s", __func__, [e code], errcode_desc ([e code]), [e reason]); \
		[e release];                                                                                   \
		MC_ADD_LIT ((__config), (__param), (__wbuf), (__msg));                                         \
	}                                                                                                  \
	@catch (Error* e)                                                                                  \
	{                                                                                                  \
		say_error ("%s: %s", __func__, [e reason]);                                                    \
		[e release];                                                                                   \
		MC_ADD_LIT ((__config), (__param), (__wbuf), (__msg));                                         \
	}                                                                                                  \
	@catch (...)                                                                                       \
	{                                                                                                  \
		say_error ("%s: %s", __func__, "unknown error");                                               \
		MC_ADD_LIT ((__config), (__param), (__wbuf), (__msg));                                         \
	}

/**
 * @brief Проверка размера значения
 */
#define CHECK_VLEN(_vlen)                                                                \
	{                                                                                    \
		u32 vlen = (_vlen);                                                              \
		if (vlen > 1*1024*1024)                                                          \
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "value too large:%"PRIu32, vlen); \
	}

//
// Предварительное объявление функций для определения модуля
//
static void memcached_init ();
static void memcached_restart ();
static void* memcached_print_row (struct vbuf* _out, u16 _tag, struct vbuf* _op);
static id<Executor> memcached_create (id<Shard> _shard);

//
// Гарантируем инициализацию модулей конфигурации и Recovery до данного
// модуля
//
static const char* g_module_depend[] = {"onlineconf", "recovery", NULL};
static struct tnt_module g_memcached_module =
{
	.name      = g_MEMCACHED_NAME,
	.version   = memcached_version_string,
	.depend    = g_module_depend,
	.init      = memcached_init,
	.restart   = memcached_restart,
	.print_row = memcached_print_row,
	.create    = memcached_create
};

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
	return !g_mc_no_expire && (_exptime > 0) && (_exptime < (u32)floor (ev_now ()));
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
 * @brief Вывести заданную версию объекта в заданный буфер в текстовом виде
 *        для формирования читабельного сообщения
 */
static void
mc_o_print (struct vbuf* _out, struct MC_Object* _m)
{
	assert (_out);
	assert (_m);

	vbuf_printf (_out, " [key:'%s' exptime:%"PRIu32" uflags:0x%"PRIx16
					   " mflags:0x%"PRIx16" version:%"PRIu64" value:%s]",
				 mc_o_key (_m), _m->exptime, _m->uflags, _m->mflags, _m->version,
				 buf2prn (_m->vlen, (const u8*)mc_o_val (_m), NULL));
}

/**
 * @brief Вывести заданную версию объекта в заданный буфер в текстовом виде
 *        для формирования читабельного сообщения
 */
static void
mc_op_print (struct vbuf* _out, struct MC_OP* _op)
{
	assert (_out);
	assert (_op);
	assert (_op->exists);

	vbuf_printf (_out, " [exptime:%"PRIu32" uflags:0x%"PRIx16
					   " mflags:0x%"PRIx16" version:%"PRIu64"]",
				 _op->exptime, _op->uflags, _op->mflags, _op->version);
}

/**
 * @brief Сконструировать новую версию объекта с заданными параметрами в
 *        заданном буфере
 */
static struct MC_Object*
mc_o_construct (struct vbuf* _out, const char* _key, u16 _uflags, u16 _mflags,
				u32 _exptime, u64 _version, u32 _vlen, const char* _value)
{
	assert (_out);
	assert (_key);

	//
	// Корректируем время устаревания версии объекта, если она не помечена
	// как удалённая или перемещённая
	//
	if (!mc_deleted (_mflags) && !mc_moved (_mflags))
	{
		//
		// Если время не задано, но задано использование принудительной
		// установки времени устаревания, то устанавливаем его в заданное
		// в конфигурации значение
		//
		if ((_exptime == 0) && (g_mc_expire_force > 0))
			_exptime = (u32)floor (ev_now () + g_mc_expire_force*24*60*60);

		//
		// Если время задано, но оно меньше 30 дней, то считаем его заданным
		// относительно текущего времени и преобразуем в абсолютное
		//
		if ((_exptime > 0) && (_exptime < 30*24*60*60))
			_exptime += (u32)floor (ev_now ());
	}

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
	vbuf_ensure (_out, sizeof (struct MC_Object) + klen + slen + vlen + 1);

	//
	// Добавляем и инициализируем заголовок версии объекта
	//
	vbuf_append (_out, NULL, sizeof (struct MC_Object));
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
	vbuf_append (_out, _key, klen);
	vbuf_append (_out, suffix, slen);
	vbuf_append (_out, _value, vlen);

	//
	// Возвращаем указатель на сформированную в буфере версию объект
	//
	return (struct MC_Object*)_out->ptr;
}

/**
 * @brief Создать копию объекта в заданном буфере
 */
static inline struct MC_Object*
mc_o_copy (struct vbuf* _out, const struct MC_Object* _m)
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
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);
	//
	// Конструируем версию объекта в буфере
	//
	mc_o_construct (&b, _key, _uflags, _mflags, _exptime, _version, _vlen, _value);

	//
	// Создаём локальную версию объекта и копируем туда данные из буфера. Всегда
	// используем для версий объектов подсчёт ссылок
	//
	struct tnt_object* o = object_alloc (MC_OBJECT, 1/*USE REF CNT*/, vbuf_len (&b));
	memcpy (o->data, b.ptr, vbuf_len (&b));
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
memcached_cfg2tnt (struct MC_Config* _config)
{
	return _config ? container_of ((void*)_config, struct tnt_object, data) : NULL;
}

/**
 * @brief Преобразовать объект в указатель на конфигурацию
 */
static inline struct MC_Config*
memcached_tnt2cfg (struct tnt_object* _o)
{
	return _o ? (struct MC_Config*)_o->data : NULL;
}

/**
 * @brief Создаём заданную конфигурацию мемкэша
 */
static struct MC_Config*
memcached_config_new (const char* _addr, const char* _name, int _nlen, int _climit,
					  int _wlimit, enum PortType _ptype, int _hashing, int _sharding,
					  bool _onmaster, bool _read_only, bool _leader_only, bool _query_all,
					  u16 _master, u16 _scount, const u16* _sids, u16 _scounte,
					  const u16* _sidse)
{
	assert (_addr);
	assert (_name && (_nlen > 0) && (_nlen < (int)field_sizeof (struct MC_Config, name)));
	assert ((_hashing == 0) || (_hashing == 1) || (_hashing == 2) || (_hashing == 3));
	assert ((_sharding == 0) || (_sharding == 1));
	assert (_onmaster || (_scount > 0));
	assert (_master < MAX_SHARDS);
	assert ((_scount == 0) || _sids);
	assert ((_scounte == 0) || _sidse);

	//
	// Общий размер памяти под конфигурацию
	//
	size_t size = sizeof (struct MC_Config) + (1 + _scount + _scounte)*sizeof (u16);

	//
	// Распределяем новую конфигурацию
	//
	struct tnt_object* o = object_alloc (MC_CONFIG, 1/*USE REF CNT*/, size);
	object_incr_ref (o);

	//
	// Заполняем параметры конфигурации
	//
	struct MC_Config* config = (struct MC_Config*)o->data;
	config->addr[sizeof (config->addr) - 1] = '\0';
	strncpy (config->addr, _addr, sizeof (config->addr) - 1);
	memcpy (config->name, _name, _nlen);
	config->name[_nlen] = '\0';
	config->statbase    = -1;
	config->climit      = _climit;
	config->wlimit      = _wlimit;
	config->ptype       = _ptype;
	config->hashing     = _hashing;
	config->sharding    = _sharding;
	config->onmaster    = _onmaster;
	config->read_only   = _read_only;
	config->leader_only = _leader_only;
	config->query_all   = _query_all;
	config->scount      = 1 + _scount;
	config->scount_all  = 1 + _scount + _scounte;
	//
	// Копируем списки идентификаторов
	//
	config->sids[0] = _master;
	if (_scount > 0)
		memcpy (config->sids + 1, _sids, _scount*sizeof (u16));
	if (_scounte > 0)
		memcpy (config->sids + 1 + _scount, _sidse, _scounte*sizeof (u16));
	//
	// Сортируем списки идентификаторов
	//
	if (_scount > 1)
		qsort (config->sids + 1, _scount, sizeof (u16), cmp_sids);
	if (_scounte > 1)
		qsort (config->sids + 1 + _scount, _scounte, sizeof (u16), cmp_sids);

	return config;
}

/**
 * @brief Проверка двух конфигураций на равенство
 */
static bool
memcached_config_eq (struct MC_Config* _c1, struct MC_Config* _c2)
{
	assert (_c1);
	assert (_c2);

	if (_c1 == _c2)
		return true;

	if (strncmp (_c1->name, _c2->name, field_sizeof (struct MC_Config, name)) != 0)
		return false;

	if (strncmp (_c1->addr, _c2->addr, field_sizeof (struct MC_Config, addr)) != 0)
		return false;

	if (_c1->climit != _c2->climit)
		return false;

	if (_c1->wlimit != _c2->wlimit)
		return false;

	if (_c1->ptype != _c2->ptype)
		return false;

	if (_c1->hashing != _c2->hashing)
		return false;

	if (_c1->sharding != _c2->sharding)
		return false;

	if (_c1->onmaster != _c2->onmaster)
		return false;

	if (_c1->read_only != _c2->read_only)
		return false;

	if (_c1->leader_only != _c2->leader_only)
		return false;

	if (_c1->query_all != _c2->query_all)
		return false;

	if (_c1->scount != _c2->scount)
		return false;

	if (_c1->scount_all != _c2->scount_all)
		return false;

	if (memcmp (_c1->sids, _c2->sids, _c1->scount_all*sizeof (u16)) != 0)
		return false;

	return true;
}

static bool
memcached_config_contains (struct MC_Config* _config, u16 _sid)
{
	assert (_config);
	assert (_sid < MAX_SHARDS);

	if (_config->scount_all > 0)
	{
		//
		// Проверяем идентификатор мастер-шарда
		//
		if (_config->sids[0] == _sid)
			return true;

		//
		// Ищем по списку шардов хранения, если надо
		//
		if (_config->scount > 1)
		{
			if (bsearch (&_sid, _config->sids + 1, _config->scount - 1, sizeof (u16), cmp_sids))
				return true;
		}

		//
		// Ищем по дополнительному списку шардов, если надо
		//
		if (_config->scount < _config->scount_all)
		{
			if (bsearch (&_sid, _config->sids + _config->scount, _config->scount_all - _config->scount,
						 sizeof (u16), cmp_sids))
				return true;
		}
	}

	return false;
}

/**
 * @brief Очистить список сервисов
 */
static void
memcached_services_free ()
{
	for (u16 i = 0; i < g_mc_service_count; ++i)
	{
		if (g_mc_services[i])
		{
			//
			// Отключаем статистику
			//
			struct MC_Config* config = memcached_tnt2cfg (net_service_state_get (g_mc_services[i]));
			if (config)
			{
				if (config->statbase > -1)
					stat_unregister (config->statbase);
				config->statbase = -1;
			}

			//
			// Останавливаем работу сервиса
			//
			net_service_stop (g_mc_services[i]);
			//
			// ... и удаляем сервис из памяти
			//
			[g_mc_services[i] release];
		}
	}

	//
	// Очищаем массив сервисов
	//
	free (g_mc_services);
	g_mc_services      = NULL;
	g_mc_service_count = 0;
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
	for (u16 i = 0; g_mc_services && (i < g_mc_service_count); ++i)
	{
		assert (g_mc_services[i]);

		//
		// Конфигурация сервиса
		//
		struct MC_Config* config = memcached_tnt2cfg (net_service_state_get (g_mc_services[i]));
		if (config && memcached_config_contains (config, _sid))
			return config;
	}

	return NULL;
}

/**
 * @brief Вычисление индекса идентификатора шарда в списке идентификаторов
 *        шардов, на котором должна размещаться версия объекта с заданным
 *        ключем
 */
static u16
memcached_config_sidx0 (const struct MC_Config* _config, u16 _klen, const char* _key, u64* _hsh)
{
	assert (_config);
	assert ((_config->hashing == 0) || (_config->hashing == 1) || (_config->hashing == 2) || (_config->hashing == 3));
	assert ((_config->sharding == 0) || (_config->sharding == 1));
	assert ((_klen > 0) && _key);
	assert (sizeof (unsigned int) == sizeof (u32));

	switch (_config->hashing)
	{
		case 0:
		{
			u32 hsh = crc32c (0, (void*)_key, _klen);
			if (_hsh)
				*_hsh = hsh;

			switch (_config->sharding)
			{
				case 0:
					return (_config->onmaster) ? hsh%_config->scount : hsh%(_config->scount - 1) + 1;

				case 1:
					return (_config->onmaster) ? sumbur32 (hsh, _config->scount) : sumbur32 (hsh, (_config->scount - 1)) + 1;
			}
		}

		case 1:
		{
			u64 hsh = hash_name (_key, _klen);
			if (_hsh)
				*_hsh = hsh;

			switch (_config->sharding)
			{
				case 0:
					return (_config->onmaster) ? hsh%_config->scount : hsh%(_config->scount - 1) + 1;

				case 1:
					return (_config->onmaster) ? sumbur64 (hsh, _config->scount) : sumbur64 (hsh, (_config->scount - 1)) + 1;
			}
		}

		case 2:
		{
				u32 hsh = MurmurHash2 ((void*)_key, _klen, 13);
				if (_hsh)
					*_hsh = hsh;

				switch (_config->sharding)
				{
					case 0:
						return (_config->onmaster) ? hsh%_config->scount : hsh%(_config->scount - 1) + 1;

					case 1:
						return (_config->onmaster) ? sumbur32 (hsh, _config->scount) : sumbur32 (hsh, (_config->scount - 1)) + 1;
				}
		}

		case 3:
		{
				u32 hsh = MurmurHash3 ((void*)_key, _klen, 13);
				if (_hsh)
					*_hsh = hsh;

				switch (_config->sharding)
				{
					case 0:
						return (_config->onmaster) ? hsh%_config->scount : hsh%(_config->scount - 1) + 1;

					case 1:
						return (_config->onmaster) ? sumbur32 (hsh, _config->scount) : sumbur32 (hsh, (_config->scount - 1)) + 1;
				}
		}
	}

	assert (false && "unknown hashing or sharding algorithm");
	return 0;
}

/**
 * @brief Вычисление индекса идентификатора шарда в списке идентификаторов
 *        шардов, на котором должна размещаться версия объекта с заданным
 *        ключем
 */
static inline u16
memcached_config_sidx (const struct MC_Config* _config, const struct MC_Object* _m, u64* _hsh)
{
	return memcached_config_sidx0 (_config, _m->klen - 1, mc_o_key (_m), _hsh);
}

/**
 * @brief Записать версию объекта в заданный буфер в выходном формате для
 *        передачи ответа клиенту
 *
 * Всегда копируем данные в буфер так как в общем случае нет возможности
 * гарантировать, что их не поменяет или удалит параллельная нить. Заодно
 * по максимуму используем слияние памяти в буфере.
 */
static void
memcached_write (const struct MC_Config* _config, struct MC_Object* _o, i8 _nover, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_o && !mc_o_moved (_o) && !mc_o_deleted (_o) && !mc_o_expired (_o));
	assert (_wbuf);

	MC_ADD_LIT (_config, NULL, _wbuf, g_VALUE);
	MC_ADD_DUP (_config, NULL, _wbuf, mc_o_key (_o), _o->klen - 1);
	MC_ADD_DUP (_config, NULL, _wbuf, mc_o_sfx (_o), _o->slen);
	if (_nover < 0)
	{
		char bmem[512];
		struct vbuf b;
		vbuf_rwfixed (&b, bmem, sizeof (bmem));
		vbuf_printf (&b, " %"PRIu64, _o->version);

		//
		// Если _nover < -1, то выводим дополнительную отладочную информацию
		// по объекту
		//
		if (_nover < -1)
		{
			u64 hsh;
			u16 six = memcached_config_sidx (_config, _o, &hsh);

			vbuf_printf (&b, " hashing=%i sharding=%i onmaster=%s scount=%"PRIu16" hsh=%020"PRIu64" sid=%04"PRIu16,
						 _config->hashing, _config->sharding, _config->onmaster ? "t" : "f", _config->scount, hsh,
						 _config->sids[six]);
		}

		MC_ADD_DUP (_config, NULL, _wbuf, b.ptr, vbuf_len (&b));
	}
	MC_ADD_LIT (_config, NULL, _wbuf, g_CRLF);
	MC_ADD_DUP (_config, NULL, _wbuf, mc_o_val (_o), _o->vlen);
	MC_ADD_LIT (_config, NULL, _wbuf, g_CRLF);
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
	for (p = r; !isblank (*p) && (*p != '\r') && (*p != '\n'); ++p)
		;

	//
	// Конец ключа
	//
	s = p;

	//
	// Проматываем все пробелы после ключа
	//
	while (isblank (*p))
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
 *
 * @a param[in] _kcount - ожидаемое количество ключей, если 0, то количество
 *                        ключей не ограничено
 */
static const u8*
memcached_keysparse (struct MC_Param* _params, u16 _kcount)
{
	assert (_params);
	assert (_params->keys);

	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);

	const char* key = NULL;
	for (u16 i = 0; ((_kcount == 0) || (i < _kcount)) && (key = memcached_keynext (&_params->keys)); ++i)
	{
		u16 keylen = strlen (key) + 1;

		vbuf_write_u16 (&b, keylen);
		vbuf_append (&b, key, keylen);
	}

	vbuf_write_u16 (&b, 0);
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
memcached_keyscount_buf (struct vbuf* _b)
{
	assert (_b);

	u16 kcount = 0;

	const char* key = NULL;
	while ((key = vbuf_read_u16cstring (_b)))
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
static void*
memcached_print_row (struct vbuf* _out, u16 _tag, struct vbuf* _op)
{
	assert (_out);
	assert (_op);

	switch (_tag)
	{
		case mc_add_or_replace|TAG_TYPE_SNAP:
		case mc_add_or_replace|TAG_TYPE_XLOG:
			vbuf_append_lit (_out, "add_or_replace");
			while (vbuf_len (_op) > 0)
			{
				struct MC_Object* m = vbuf_read_bytes (_op, sizeof (struct MC_Object));
				vbuf_read_bytes (_op, mc_o_len (m) - sizeof (*m));
				if (mc_o_key (m)[m->klen - 1] != '\0')
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "key '%.*s' is not "
									  "'\\0' terminated", (int)m->klen, mc_o_key (m));

				mc_o_print (_out, m);
			}
			break;

		case mc_erase_v00|TAG_TYPE_XLOG:
			//
			// Проверяем, что последний ключ завершается '\0' чтобы гарантировать,
			// что дальнейший код не упадёт на strlen при выходе за границы буфера
			//
			if (((const char*)_op->ptr)[vbuf_len (_op) - 1] != '\0')
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "erase(v00) argument is not '\\0' terminated");

			vbuf_append_lit (_out, "erase(v00)");
			while (vbuf_len (_op) > 0)
				vbuf_printf (_out, " key:'%s'", (const char*)vbuf_read_bytes (_op, strlen (_op->ptr) + 1));
			break;

		case mc_flush_all|TAG_TYPE_XLOG:
			vbuf_printf (_out, "flush_all");
			break;

		default:
			vbuf_append_lit (_out, "!!!UNKNOWN!!!");
			break;
	}

	return _out->ptr;
}

/**
 * @brief Конструктор ключа индекса из заданного объекта
 */
static struct index_node*
memcached_dtor (struct tnt_object* _o, struct index_node* _n, void* _arg _unused_)
{
	assert (_o);
	assert (_n);
	assert ((uintptr_t)_arg == 0);

	//
	// Индексируемый объект
	//
	_n->obj = _o;

	//
	// Индексируемый объект мемкэша
	//
	struct MC_Object* m = mc_o_get (_o);

	//
	// Устанавливаем значение ключа
	//
	// Длину ключа задаём без завершающего '\0', только значащие символы!!!
	// Это связано с тем, что при поиске с использованием метода find индекса
	// при конструировании ключа будет использована строка без завершающего
	// '\0' и если здесь сгенерировать ключ с '\0' то ни один объект найден
	// не будет
	//
	set_str_field (&_n->key, m->klen - 1, (const u8*)mc_o_key (m));

	//
	// Сгенерированный ключ
	//
	return _n;
}

bool
memcached_parseAdv ()
{
	return g_mc_parse_adv;
}

void
memcached_statsAddRead (const struct MC_Config* _config, u64 _bytes _unused_)
{
	assert (_config);

	if (_config->statbase > -1)
		stat_sum_static (_config->statbase, BYTES_READ, _bytes);
}

void
memcached_statsAddWritten (const struct MC_Config* _config, u64 _bytes)
{
	assert (_config);

	if (_config->statbase > -1)
		stat_sum_static (_config->statbase, BYTES_WRITTEN, _bytes);
}

/**
 * @brief Для быстрого доступа к классу кэшируем его при первом вызове
 */
static inline Class
memcached_getClass ()
{
	static Class memcached_class = nil;
	if (!memcached_class)
		memcached_class = [Memcached class];

	return memcached_class;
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
	// FIXME: прибито к Raft реализации шарда. Благо у нас пока других
	//        реализаций нет
	//
	id<Executor> self = raft_getExecutor (shard);

	//
	// Проверяем, что это действительно Memcached-шард
	//
	// Для C++ легко меняется на dynamic_cast<Memcached*>, поэтому оставляем
	//
	if (!self || (object_getClass (self) != memcached_getClass ()))
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no memcached shard:%"PRIu16, _sid);
	}

	//
	// Проверяем статус
	//
	if (!executor_is_valid (self))
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" in invalid state:%"PRIi8,
						  _sid, [self state]);
	}

	return (Memcached*)self;
}

/**
 * @brief Можно ли сделать локальный запос данных шарда или нужно посылать
 *        GETS-запрос к другому инстансу
 */
static inline bool
memcached_gets_do_local (u16 _sid, bool _leader_only)
{
	id<Shard> s = rcvr_shard (_sid);
	return s && (!_leader_only || ([s role] == SHARD_ROLE_LEADER)) &&
			[s executor] && ([[s executor] state] == SHARD_STATE_VALID_D);
}

/**
 * @brief Разослать @iproto запрос по всем шардам мемкэша без ожидания
 *        ответов с пропуском шардов, для которых данный инстанс сам является
 *        лидером или которые расположены локально
 *
 * @param[in] _config конфигурация мемкэша
 * @param[in] _mbox коллектор отправленных запросов для получения и разбора
 *                  ответов
 * @param[in] _from список флагов для каких шардов должен отправляться запрос
 *                  (размером @a _config->scount_all)
 * @param[in] _msgh шаблон заголовка запроса. По этому шаблону будет создаваться
 *                  реальный запрос. Должен быть именно заголовком без данных
 * @param[in] _iov вектор данных для запроса
 * @param[in] _iovcnt число элементов вектора данных
 *
 * @return число отправленных запросов.
 */
static u16
memcached_broadcast (const struct MC_Config* _config, struct iproto_mbox* _mbox,
					 const u8* _from, const struct iproto* _msgh,
					 const struct iovec* _iov, int _iovcnt)
{
	assert (_mbox);
	assert (_config);
	assert (_from);
	assert (_msgh && (_msgh->data_len == 0));

	for (u16 i = 0; i < _config->scount_all; ++i)
	{
		if (bits_is (_from, i) && !memcached_gets_do_local (_config->sids[i], _config->leader_only))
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
			net_egress_iproto* to = rcvr_leader_egress (_config->sids[i], _config->ptype);
			if (!to)
				iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16
														  " is not available", _config->sids[i]);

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
			msg.shard_id = _config->sids[i];

			//
			// Отправляем запрос
			//
			if (!net_egress_iproto_send_mbox (to, _mbox, &msg, _iov, _iovcnt))
				iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "can't send request to leader "
														  "of shard:%"PRIu16, _config->sids[i]);
		}
	}

	return (u16)_mbox->sent;
}

/**
 * @brief Ожидание заданного числа ответов, прерывания или таймаута
 */
static bool
memcached_wait4replies (struct iproto_mbox* _mbox, ev_tstamp _timeout, u16 _sent)
{
	if (iproto_mbox_wait (_mbox, _sent, _timeout) < 0)
		return false;

	return mbox_count (_mbox) == _sent;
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
					struct vbuf boo;
					struct vbuf bno;
					vbuf_rwpool (&boo, fiber->pool);
					vbuf_rwpool (&bno, fiber->pool);

					mc_o_print (&boo, _oos0[i]);
					mc_o_print (&bno, _oos[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different size", __func__,
							  vbuf_len (&boo), (const char*)boo.ptr,
							  vbuf_len (&bno), (const char*)bno.ptr,
							  _oos0[i]->version);
				}
				//
				// Если длины равны, то сравниваем содержимое версий и если
				// версии не эквивалентны, то выводим предупреждение
				//
				else if (memcmp (_oos0[i], _oos[i], mc_o_len (_oos[i])) != 0)
				{
					struct vbuf boo;
					struct vbuf bno;
					vbuf_rwpool (&boo, fiber->pool);
					vbuf_rwpool (&bno, fiber->pool);

					mc_o_print (&boo, _oos0[i]);
					mc_o_print (&bno, _oos[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different content", __func__,
							  vbuf_len (&boo), (const char*)boo.ptr,
							  vbuf_len (&bno), (const char*)bno.ptr,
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
					struct vbuf boo;
					struct vbuf bno;
					vbuf_rwpool (&boo, fiber->pool);
					vbuf_rwpool (&bno, fiber->pool);

					mc_op_print (&boo, &_ops0[i]);
					mc_op_print (&bno, &_ops[i]);

					say_warn ("%s: object%.*s and%.*s have equal version %"PRIu64
							  ", but different content", __func__,
							  vbuf_len (&boo), (const char*)boo.ptr,
							  vbuf_len (&bno), (const char*)bno.ptr,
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
memcached_free_idx (Index<HashIndex>* _idx, u32 _blimit)
{
	assert (_idx);

	//
	// Исходный размер индекса
	//
	u32 total = [_idx size];
	//
	// Счётчик удалённых записей
	//
	u32 count = 0;

	//
	// Выводим параметры запуска
	//
	say_debug ("%s: start %s(%"PRIu32") for cache size %"PRIu32" ...", __func__,
			   ((_blimit > 0) ? "async" : "sync"), _blimit, total);

	//
	// Удаляем объекты явно, так как они не будут удалены при удалении
	// самого индекса
	//
	[_idx iterator_init];
	struct tnt_object* o = NULL;
	while ((o = [_idx iterator_next]))
	{
		//
		// Каждые _blimit объектов отдаём управление
		//
		if ((_blimit > 0) && ((++count%_blimit) == 0))
			fiber_opdelay ();

		//
		// Трек удаления объектов в лог
		//
		if (count%1000000 == 0)
			say_info ("%s: fiber %"PRIu32" drop cache %.1fM/%.2f%%)", __func__,
					  fiber->fid, count/1000000.0, (100.0*count)/total);

		//
		// Запись не должна быть заблокирована
		//
		assert (o && !(o->flags&(LOCKED|YIELD)));

		//
		// Удаляем объект из памяти
		//
		object_decr_ref (o);
	}

	//
	// Удаляем сам индекс вместе со всеми внутренними данными
	//
	[_idx free];

	say_debug ("%s: done", __func__);
}

/**
 * @brief Обёртка для вызова функции очистки кэша как нити
 */
static void
memcached_free_idx_fb (va_list _ap)
{
	say_debug ("%s", __func__);

	Index<HashIndex>* idx = va_arg (_ap, Index<HashIndex>*);
	u32 blimit = va_arg (_ap, u32);
	memcached_free_idx (idx, blimit);

	say_debug ("%s: done", __func__);
}

/**
 * @brief Запускаем синхронное/асинхронное удаление кэша
 */
static void
memcached_free_idx_run (Index<HashIndex>* _idx, int _blimit)
{
	assert (_idx);
	say_debug ("%s", __func__);

	//
	// Если число записей в кэше больше лимита на выполнение длительной
	// операции, то удаление кэша будем делать асинхронно, чтобы не
	// блокировать работу инстанса
	//
	if ((_blimit > 0) && ([_idx size] > (u32)_blimit))
	{
		//
		// Здесь обязательно должна быть создана нить, так как данных в кэше
		// больше, чем один блок освобождения памяти
		//
		if (!fiber_create ("memcached/free_idx", memcached_free_idx_fb, _idx, (u32)_blimit))
			panic ("%s: can't run memcached/free_idx fiber", __func__);
	}
	//
	// Иначе очистку делаем синхронно в этой же нити
	//
	else
	{
		memcached_free_idx (_idx, 0);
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
memcached_addOrReplaceOne_do (Memcached* _self, struct MC_Object* _m)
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
	// Добавляем или заменяем объект в индексе. Версию объекта не проверяем,
	// чтобы корректно работала замена данных с истёкшим сроком действия на
	// новые с меньшей версией при загрузке данных из журналов, так как там
	// данные идут подряд по времени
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
 *
 * В данном случае если объекта не нашлось, то всё равно создаём его новую
 * версию с флагом удаления полностью аналогично действию при удалении
 * объекта с помощью функции memcached_addOrReplaceOne_do.
 */
static void
memcached_eraseOne_do (Memcached* _self, const char* _key)
{
	assert (_self);
	assert (_key);

	//
	// Предыдущая версия объекта
	//
	struct tnt_object* oo = [_self->m_index find:_key];
	if (oo && (oo->flags&(LOCKED|YIELD)))
		panic ("%s: object with key %s is locked", __func__, _key);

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
	struct tnt_object* no = mc_o_new (_key, uflags, mflags, exptime, version + 1,
									  0, NULL);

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
memcached_flushAll_do (Memcached* _self)
{
	//
	// Конфигурация индекса для хранения данных мемкэша
	//
	// Индекс должен быть обязательно хэш-индексом!!! На это полагается
	// алгоритм обхода индекса при балансировке данных мемкэша между
	// шардами для ускорения обхода. Поскольку данных в мемкэше может
	// храниться очень много и их количество может сильно меняться
	// во времени, то используем PHASH
	//
	static struct index_conf ic = {
		.min_tuple_cardinality = 1,
		.cardinality = 1,
		.type        = PHASH,
		.unique      = true,
		.notnull     = false,
		.n           = 0,
		.fill_order  = {0},
		.field       = {{
			.offset     = -1,
			.index      = 0,
			.sort_order = ASC,
			.type       = STRING
		}}
	};

	//
	// Конструкторы ключа
	//
	// Заполняем только для типа STRING, остальные варианты не нужны
	//
	static struct dtor_conf dc = {
		.str = memcached_dtor
	};

	//
	// Запоминаем текущий кэш
	//
	Index<HashIndex>* idx = _self->m_index;

	//
	// Заменяем его на пустой
	//
	_self->m_index = [Index new_conf:&ic dtor:&dc];

	//
	// Очищаем статистику
	//
	_self->m_stats.obj_bytes  = 0;
	_self->m_stats.slab_bytes = 0;

	//
	// Запускаем синхронное или асинхронное удаление предыдущего кэша
	//
	if (idx)
		memcached_free_idx_run (idx, cfg.long_op_batch_limit);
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
		// FIXME: из-за того, что здесь используются ранее переданные объекты,
		//        то нельзя ожидать их разблокировки, поскольку после разблокировки
		//        в индексе может быть новая версия объекта и блокировку нужно
		//        захватывать уже для неё, а не для переданной сюда версии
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
		struct vbuf b;
		vbuf_rwpool (&b, fiber->pool);
		for (int j = 0; j < i; ++j)
		{
			if (_nos[j])
			{
				struct MC_Object* m = mc_o_get (_nos[j]);
				assert (!_oos[j] || (strcmp (mc_o_key (mc_o_get (_oos[j])), mc_o_key (m)) == 0));
				assert (!_oos[j] ||  mc_o_moved (m) || (mc_o_get (_oos[j])->version <  m->version));
				assert (!_oos[j] || !mc_o_moved (m) || (mc_o_get (_oos[j])->version == m->version));

				vbuf_append (&b, m, mc_o_len (m));
			}
		}

		//
		// Пишем данные о новых версиях объектов в журнал одной записью
		//
		if ((vbuf_len (&b) > 0) && ![[_self shard] submit:mc_add_or_replace|TAG_TYPE_XLOG len:vbuf_len (&b) data:b.ptr])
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
	@catch (...)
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
	const char** keys = MC_ALLOC_TMP (const char*, kcount, fiber->pool);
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
	stat_aggregate_static (self->m_statbase, SHARD_GETS_KEYS, kcount);
	MEMCACHED_STAT_STOP (self->m_statbase, SHARD_GETS, hits, misses);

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
memcached_gets_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Ключи из запроса
	//
	struct vbuf keys;
	vbuf_ro (&keys, _req->data, _req->data_len);

	//
	// Проверяем и подсчитываем число ключей, чтобы зарезервировать нужный
	// объем памяти под результаты
	//
	u16 kcount = memcached_keyscount_buf (&keys);
	if (kcount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_wbuf_add_dup (_wbuf, &kcount, sizeof (kcount));
		iproto_fixup (_wbuf, (struct iproto*)reply);
		return;
	}

	//
	// Выполняем локальный поиск данных
	//
	struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
	u16 ocount = memcached_gets_local (_req->shard_id, _req->data, oos);
	assert (ocount == kcount);

	//
	// Формируем ответ клиенту
	//
	// Всегда копируем объекты в буфер, так как возможно параллельное
	// изменение или удаление версии (в Memcached нет MVC)
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_wbuf_add_dup (_wbuf, &ocount, sizeof (ocount));
	for (u16 i = 0; i < ocount; ++i)
	{
		u8 exists = (oos[i]) ? 1 : 0;
		net_wbuf_add_dup (_wbuf, &exists, sizeof (exists));
		if (exists)
			net_wbuf_add_dup (_wbuf, oos[i], mc_o_len (oos[i]));
	}
	iproto_fixup (_wbuf, (struct iproto*)reply);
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

	struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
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
memcached_gets_op_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _date _unused_)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Ключи из запроса
	//
	struct vbuf keys;
	vbuf_ro (&keys, _req->data, _req->data_len);

	//
	// Проверяем и подсчитываем число ключей, чтобы зарезервировать нужный
	// объем памяти под результаты
	//
	u16 kcount = memcached_keyscount_buf (&keys);
	if (kcount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_wbuf_add_dup (_wbuf, &kcount, sizeof (kcount));
		iproto_fixup (_wbuf, (struct iproto*)reply);
		return;
	}

	//
	// Выполняем локальный поиск данных
	//
	struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
	u16 ocount = memcached_gets_op_local (_req->shard_id, _req->data, ops);
	assert (ocount == kcount);

	//
	// Формируем ответ клиенту
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_wbuf_add_dup (_wbuf, &ocount, sizeof (ocount));
	for (u16 i = 0; i < ocount; ++i)
	{
		net_wbuf_add_dup (_wbuf, &ops[i].exists, sizeof (ops[i].exists));
		if (ops[i].exists)
		{
			net_wbuf_add_dup (_wbuf, &ops[i].exptime, sizeof (ops[i].exptime));
			net_wbuf_add_dup (_wbuf, &ops[i].uflags , sizeof (ops[i].uflags));
			net_wbuf_add_dup (_wbuf, &ops[i].mflags , sizeof (ops[i].mflags));
			net_wbuf_add_dup (_wbuf, &ops[i].version, sizeof (ops[i].version));
		}
	}
	iproto_fixup (_wbuf, (struct iproto*)reply);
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
	struct tnt_object** oos = MC_ALLOC_TMP (struct tnt_object*, _ocount, fiber->pool);
	for (u16 i = 0; i < _ocount; ++i)
		oos[i] = _nos[i] ? [self->m_index find:mc_o_key (_nos[i])] : NULL;

	//
	// Создаём локальные версии объектов из объектов запроса
	//
	struct tnt_object** nos = MC_ALLOC_TMP (struct tnt_object*, _ocount, fiber->pool);
	for (u16 i = 0; i < _ocount; ++i)
	{
		nos[i] = NULL;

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
			assert (oos[i]);
			assert (!mc_o_moved (mc_o_get (oos[i])));

			//
			// Объект мемкэша
			//
			struct MC_Object* oo = mc_o_get (oos[i]);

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
			//        такая ситуация: например -- в команде cas мы получили
			//        версию объекта, проверили её и отправили для сохранения
			//        новую версию, но в этом время параллельно шло сохранение
			//        другой новой версии объекта и наша версия пришла уже позже.
			//        В этом случае необходимо прервать сохранение нашей новой
			//        версии и сообщить пользователю об ошибке а не просто отказаться
			//        от сохранения новой версии (хотя в этом случае скорее всего
			//        номера версий окажутся равными и исключение будет выброшено
			//        на следующих шагах проверки. В общем пока не очевидно)
			//
			if (oo->version > _nos[i]->version)
			{
				struct vbuf boo;
				struct vbuf bno;
				vbuf_rwpool (&boo, fiber->pool);
				vbuf_rwpool (&bno, fiber->pool);

				mc_o_print (&boo, oo);
				mc_o_print (&bno, _nos[i]);

				say_warn ("%s: shard:%"PRIu16" cached version%.*s is newer than "
						  "new version%.*s, new version skipped", __func__,
						  [[self shard] id], vbuf_len (&boo), (const char*)boo.ptr,
											 vbuf_len (&bno), (const char*)bno.ptr);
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
					struct vbuf boo;
					struct vbuf bno;
					vbuf_rwpool (&boo, fiber->pool);
					vbuf_rwpool (&bno, fiber->pool);

					mc_o_print (&boo, oo);
					mc_o_print (&bno, _nos[i]);

					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "shard:%"PRIu16" cached version%.*s "
															  "and new version%.*s have equal "
															  "version number, but different size",
									  [[self shard] id], vbuf_len (&boo), (const char*)boo.ptr,
														 vbuf_len (&bno), (const char*)bno.ptr);
				}

				//
				// Сравниваем полное содержимое версий
				//
				if (memcmp (oo, _nos[i], mc_o_len (oo)) != 0)
				{
					struct vbuf boo;
					struct vbuf bno;
					vbuf_rwpool (&boo, fiber->pool);
					vbuf_rwpool (&bno, fiber->pool);

					mc_o_print (&boo, oo);
					mc_o_print (&bno, _nos[i]);

					iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "shard:%"PRIu16" cached version%.*s "
															  "and new version%.*s have equal "
															  "version number, but different content",
									  [[self shard] id], vbuf_len (&boo), (const char*)boo.ptr,
														 vbuf_len (&bno), (const char*)bno.ptr);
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
	MEMCACHED_STAT_STOP (self->m_statbase, SHARD_STORE, hits, misses);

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
memcached_store_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	assert (_wbuf);
	assert (_req);
	assert (!_req->shard_id_translated);

	//
	// Буфер для чтения запроса
	//
	struct vbuf req;
	vbuf_ro (&req, _req->data, _req->data_len);

	//
	// Число объектов в запросе
	//
	u16 ocount = vbuf_read_u16 (&req);
	if (ocount == 0)
	{
		struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
		net_wbuf_add_dup (_wbuf, &ocount, sizeof (ocount));
		iproto_fixup (_wbuf, (struct iproto*)reply);
		return;
	}

	//
	// Размечаем объекты в запросе
	//
	struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, ocount, fiber->pool);
	for (u16 i = 0; i < ocount; ++i)
	{
		nos[i] = NULL;
		if (vbuf_read_u8 (&req))
		{
			nos[i] = vbuf_read_bytes (&req, sizeof (struct MC_Object));
			vbuf_read_bytes (&req, mc_o_len (nos[i]) - sizeof (*nos[i]));
		}
	}

	//
	// Сохраняем полученные объекты локально
	//
	u8* results = MC_ALLOC_TMP (u8, ocount, fiber->pool);
	u16 rcount = memcached_store_local (_req->shard_id, ocount, nos, results);
	assert (rcount == ocount);

	//
	// Формируем ответ клиенту
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);
	net_wbuf_add_dup (_wbuf, &rcount, sizeof (rcount));
	net_wbuf_add_dup (_wbuf, results, rcount);
	iproto_fixup (_wbuf, (struct iproto*)reply);
}

/**
 * @brief Сохранить заданный список новых версий объектов на лидере шарда
 *
 * Результат полностью аналогичен функции memcached_store_local.
 */
static u16
memcached_store_remote (const struct MC_Config* _config, u16 _sid, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
{
	assert (_config);
	assert (_nos);
	assert (_results);

	if (_ocount == 0)
		return 0;

	//
	// Соединение с лидером шарда
	//
	net_egress_iproto* to = rcvr_leader_egress (_sid, _config->ptype);
	if (!to)
		iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);

	//
	// Буфер для упаковки новых версий объектов
	//
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);
	//
	// Вычисляем и резервируем сразу нужный объём памяти под версии объектов
	//
	{
		u16 blen = 0;
		for (u16 i = 0; i < _ocount; ++i)
			blen += 1 + ((_nos[i]) ? mc_o_len (_nos[i]) : 0);

		if (!vbuf_enough (&b, blen + 1))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't allocate buffer with "
													   "%"PRIu16" bytes long", blen + 1);
		vbuf_ensure (&b, blen + 1);
	}

	//
	// Пакуем новые версии объектов в буфер
	//
	for (u16 i = 0; i < _ocount; ++i)
	{
		u8 exists = (_nos[i]) ? 1 : 0;
		vbuf_append (&b, &exists, sizeof (exists));
		if (exists)
			vbuf_append (&b, _nos[i], mc_o_len (_nos[i]));
	}

	//
	// Формируем @a iproto запрос
	//
	struct iproto msg = {MC_REQ_STORE, {_sid}, 0, 0};
	struct iovec data[] =
		{
			{&_ocount, sizeof (_ocount)},
			{b.ptr   , vbuf_len (&b)   },
		};

	//
	// Отправляем запрос с ожиданием ответа или таймаута соединения
	//
	struct iproto_retcode* reply = (struct iproto_retcode*)net_egress_iproto_send (to, &msg, data, nelem (data));
	MC_IPROTO_REPLY_CHECK (reply);

	//
	// Буфер для разбора ответа
	//
	struct vbuf rbuf;
	vbuf_ro (&rbuf, reply->data, reply->data_len - sizeof (reply->ret_code));
	//
	// Читаем количество записей и копируем результат
	//
	u16 rcount = vbuf_read_u16 (&rbuf);
	assert (_ocount == rcount);
	memcpy (_results, vbuf_read_bytes (&rbuf, rcount), rcount);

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
 * самостоятельно блокирует/разблокирует локальный шард (если лидером шарда
 * является данный инстанс).
 *
 * @param[out] _results u8[_count](0 - объект не сохранён, 1 - добавлен, 2 - заменён).
 */
static u16
memcached_store_on (const struct MC_Config* _config, u16 _sid, u16 _ocount, struct MC_Object* _nos[], u8 _results[])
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
	return memcached_store_remote (_config, _sid, _ocount, _nos, _results);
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
	// Пишем команду сброса данных в шард
	//
	if (![[self shard] submit:mc_flush_all|TAG_TYPE_XLOG len:sizeof (NO_DATA) data:&NO_DATA])
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit to WLOG");

	//
	// Выполняем очистку кэша
	//
	memcached_flushAll_do (self);
	return 0;
}

/**
 * @brief @a iproto обработчик команды FLUSH_ALL
 *
 * Данный обработчик всегда выполняется для того шарда, к которому пришёл
 * запрос.
 */
static void
memcached_flushAll_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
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
memcached_flushAll_remote (const struct MC_Config* _config, u16 _sid)
{
	assert (_config);

	net_egress_iproto* to = rcvr_leader_egress (_sid, _config->ptype);
	if (!to)
		iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "leader of shard:%"PRIu16" is unknown", _sid);

	//
	// Здесь ответ не важен, главное, чтобы он был ERR_CODE_OK
	//
	struct iproto msg = {MC_REQ_FLUSH_ALL, {_sid}, 0, 0};
	struct iproto_retcode* reply = (struct iproto_retcode*)net_egress_iproto_send (to, &msg, NULL, 0);
	MC_IPROTO_REPLY_CHECK (reply);

	return 0;
}

/**
 * @brief Нить чистки кэша и балансировки данных между шардами
 *
 * Данная нить запускается при переходе объекта состояния в состояние
 * *VALID и останавливается при переходе в любые другие состояния. Она
 * обрабатывает не более чем g_mc_balancer_per_loop объектов за раз
 * пытаясь равномерно ходить по всему индексу и сделать один проход по
 * нему приблизительно за g_mc_balancer_full_sweep секунд. Если на
 * предыдущем проходе по всему индексу не было затронуто ни одного
 * объекта, то делается максимально возможный перерыв между итерациями
 * в одну секунду (это позволяет разгрузить инстанс от "бессмысленной"
 * работы при большом количестве данных и/или малых значениях параметра
 * g_mc_balancer_full_sweep).
 *
 * Данная нить запускается и на лидерах и на фолловерах и решает две задачи:
 *    1. чистит кэш от версий объектов, которые более не нужны и на лидерах
 *       и на фолловерах. Это позволяет отказаться от специальной команды
 *       удаления записей при истечении времени жизни и уменьшить размер
 *       журнала;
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
	assert (!fiber_is_sched ());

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
	for (u32 i = 0, a = 0; !fiber_is_cancelled (fiber);)
	{
		//
		// Задержка на очередном шаге
		//
		ev_tstamp delay = 1.0;
		//
		// Если ещё не завершён полный обход индекса или на предыдущей итерации
		// были затронуты какие-то объекты, то рассчитываем задержку исходя из
		// общего количества объектов и заданных параметров итерирования
		//
		if ((i < [self->m_index slots]) || (a > 0))
		{
			//
			// Число блоков полного индекса, округлённое в большую сторону
			//
			u32 blocks = [self->m_index slots]/(u32)g_mc_balancer_per_loop + 1;

			//
			// Вычисляем временнУю задержку между итерациями в секундах исходя
			// из числа блоков и того, за какое время надо обойти весь индекс
			//
			delay = g_mc_balancer_full_sweep/blocks;

			//
			// Ограничиваем задержку снизу
			//
			if (delay < 5*BACKEND_MINTIME)
				delay = 5*BACKEND_MINTIME;

			//
			// Ограничиваем задержку сверху
			//
			if (delay > 1.0)
				delay = 1.0;
		}

		//
		// Ждём заданное время или прерывания нити с помощью NULL. Если ожидание
		// прервали с помощью NULL, то завершаем цикл. Поскольку других вариантов
		// прерывания ожидания быть не должно, то исключения не обрабатываем
		//
		if (fiber_sleep (delay) < 0)
			break;

		//
		// Если мы обошли весь индекс, то начинаем обход сначала
		//
		if (i >= [self->m_index slots])
		{
			i = 0;
			a = 0;
		}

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
		object_incr_ref_autorelease (memcached_cfg2tnt (config));

		//
		// Собственный идентификатор шарда
		//
		u16 self_id = [[self shard] id];
		//
		// Является ли данный инстанс его лидером
		//
		bool self_is_leader = ([[self shard] role] == SHARD_ROLE_LEADER);

		//
		// Резервируем список буферов для распределения объектов по шардам и
		// счётчики объектов в них
		//
		// Используем @a scount, так как объекты будут всегда распределены
		// только среди активных шардов из-за используемой функции шардирования
		//
		// Счётчики нужны, так как некоторые указатели на версии объектов после
		// прохождения каких-то этапов могут стать равными NULL без исключения
		// данных указателей из буферов и в итоге так могут быть исключены все
		// объекты и такой буфер обрабатывать больше никак не нужно не смотря
		// на то, что формально он не пуст
		//
		struct vbuf sbufs      [config->scount];
		int         sbufs_count[config->scount];
		for (u16 s = 0; s < config->scount; ++s)
		{
			vbuf_rwpool (&sbufs[s], fiber->pool);
			sbufs_count[s] = 0;
		}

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
		for (int j = 0; (j < g_mc_balancer_per_loop) && (i < [self->m_index slots]); ++j, ++i)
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
			u16 sidx = memcached_config_sidx (config, m, NULL);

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
				vbuf_append (&sbufs[sidx], &m, sizeof (m));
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
			int ocount = vbuf_len (&sbufs[j])/sizeof (struct MC_Object*);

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

					//
					// Увеличиваем число обработанных объектов
					//
					++a;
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
					int ocount = vbuf_len (&sbufs[j])/sizeof (struct MC_Object*);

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
						u8 results[ocount];
						u16 rcount = memcached_store_on (config, config->sids[j], ocount, oos, results);
						assert (rcount == ocount);
						(void)rcount;
						(void)results;
					}
					@catch (IProtoError* e)
					{
						say_warn ("%s: shard:%"PRIu16" store on shard:%"PRIu16" [%"PRIu16":%s]: '%s', retry later",
								  __func__, self_id, config->sids[j], [e code], errcode_desc ([e code]),
								  [e reason]);
						[e release];
						continue;
					}
					@catch (Error* e)
					{
						say_warn ("%s: shard:%"PRIu16" store on shard:%"PRIu16" '%s', retry later",
								  __func__, self_id, config->sids[j], [e reason]);
						[e release];
						continue;
					}
					@catch (...)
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
						struct MC_Object* nos[ocount];
						for (u16 k = 0; k < ocount; ++k)
						{
							nos[k] = NULL;
							if (oos[k])
							{
								struct vbuf bno;
								vbuf_rwpool (&bno, fiber->pool);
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
						u8 results[ocount];
						u16 rcount = memcached_store_local (self_id, ocount, nos, results);
						assert (rcount == ocount);
						(void)rcount;
						(void)results;
					}
					@catch (IProtoError* e)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" [%"PRIu16":%s]: '%s', retry later",
								   __func__, self_id, config->sids[j], [e code], errcode_desc ([e code]), [e reason]);
						[e release];
						continue;
					}
					@catch (Error* e)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" '%s', retry later",
								   __func__, self_id, config->sids[j], [e reason]);
						[e release];
						continue;
					}
					@catch (...)
					{
						say_error ("%s: local store on shard:%"PRIu16" for shard:%"PRIu16" 'unknown error', retry later",
								   __func__, self_id, config->sids[j]);
						continue;
					}

					//
					// Увеличиваем число обработанных объектов на число объектов
					// в буфере
					//
					a += sbufs_count[j];
				}

				//
				// Всё так или иначе завершилось, разблокируем шард
				//
				runlock (rcvr_lock (self_id));
			}
			@catch (...)
			{
				//
				// При сбросе с ожидания блокировки ничего делать не надо,
				// поэтому перехватываем исключение и продолжаем работу данной
				// функции дальше. Надо освободить захваченные версии объектов,
				// а прервана функция или нет определим потом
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

	if (self->m_balancer == fiber)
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

	stat_gauge_static (self->m_statbase, SHARD_OBJECTS           , [self->m_index size]);
	stat_gauge_static (self->m_statbase, SHARD_OBJECTS_BYTES     , self->m_stats.obj_bytes);
	stat_gauge_static (self->m_statbase, SHARD_OBJECTS_SLAB_BYTES, self->m_stats.slab_bytes);
	stat_gauge_static (self->m_statbase, SHARD_OBJECTS_IDX_SLOTS , [self->m_index slots]);
	stat_gauge_static (self->m_statbase, SHARD_OBJECTS_IDX_BYTES , [self->m_index bytes]);
}

-(id)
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
	memcached_flushAll_do (self);

	return self;
}

-(const struct tnt_module*)
module
{
	return &g_memcached_module;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source
{
	@try
	{
		switch (_tag)
		{
			case shard_state|TAG_TYPE_SYS:
				[super apply:_tag len:_len data:_data source:_source];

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
			case mc_add_or_replace|TAG_TYPE_SNAP:
			case mc_add_or_replace|TAG_TYPE_XLOG:
			{
				struct vbuf op;
				vbuf_ro (&op, _data, _len);
				while (vbuf_len (&op) > 0)
				{
					struct MC_Object* m = vbuf_read_bytes (&op, sizeof (struct MC_Object));
					vbuf_read_bytes (&op, mc_o_len (m) - sizeof (*m));
					if (mc_o_key (m)[m->klen - 1] != '\0')
						iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "key '%.*s' is not '\\0' terminated",
										  (int)m->klen, mc_o_key (m));

					say_debug ("%s: ADD_OR_REPLACE key:'%s'", __func__, mc_o_key (m));
					memcached_addOrReplaceOne_do (self, m);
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
			case mc_erase_v00|TAG_TYPE_XLOG:
			{
				struct vbuf op;
				vbuf_ro (&op, _data, _len);
				//
				// Проверяем, что последний ключ завершается '\0' чтобы гарантировать,
				// что дальнейший код не упадёт на strlen при выходе за границы буфера
				//
				if (((const char*)op.ptr)[vbuf_len (&op) - 1] != '\0')
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "ERASE(v00) argument is not '\\0' terminated");

				while (vbuf_len (&op) > 0)
				{
					const char* key = vbuf_read_bytes (&op, strlen (op.ptr) + 1);

					say_debug3 ("%s: ERASE(v00) key:'%s'", __func__, key);
					memcached_eraseOne_do (self, key);
				}
				break;
			}

			case mc_flush_all|TAG_TYPE_XLOG:
				say_debug3 ("%s: FLUSH ALL", __func__);
				memcached_flushAll_do (self);
				break;

			default:
				break;
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s[%"PRIu16":%s]: %s", __func__, [e code], errcode_desc ([e code]), [e reason]);
		[e release];

		[self apply:shard_state|TAG_TYPE_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID source:_source];
	}
	@catch (Error* e)
	{
		say_error ("%s:%s", __func__, [e reason]);
		[e release];

		[self apply:shard_state|TAG_TYPE_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID source:_source];
	}
	@catch (...)
	{
		say_error ("%s:%s", __func__, "unknown error");

		[self apply:shard_state|TAG_TYPE_SYS len:sizeof (SHARD_STATE_INVALID) data:&SHARD_STATE_INVALID source:_source];
	}
}

-(void)
info:(struct vbuf*)_out ind:(u8)_ind
{
	assert (_out);
	(void)_out;
	(void)_ind;

	const char* ind = indent (_ind, IFMT_YAML);

	vbuf_printf (_out, "%smemcached:" CRLF, ind);
	vbuf_printf (_out, "%s  objects: %"PRIu32   CRLF, ind, [m_index size]);
	vbuf_printf (_out, "%s  obj_bytes: %zu"     CRLF, ind, m_stats.obj_bytes);
	vbuf_printf (_out, "%s  slab_bytes: %zu"    CRLF, ind, m_stats.slab_bytes);
	vbuf_printf (_out, "%s  idx_slots: %"PRIu32 CRLF, ind, [m_index slots]);
	vbuf_printf (_out, "%s  idx_bytes: %zu"     CRLF, ind, [m_index bytes]);
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn
{
	assert (_snap);
	assert (_ssn > 0);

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

	//
	// Трек операции в заголовке процесса и в логе
	//
	title ("parent[%"PRIu32"] shard[%"PRIu16"] action[counting rows]",
			getppid (), sid);
	say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[counting rows]",
				getppid (), sid);

	//
	// Общее количество записей в кэше
	//
	u32 total_rows = [m_index size];

	//
	// Сохраняем записи в снапшоте
	//
	[m_index iterator_init];
	struct tnt_object* o = NULL;
	for (u32 rows = 1; (o = [m_index iterator_next]); ++rows)
	{
		struct MC_Object* m = mc_o_get (o);
		if (!xlog_append (_snap, sid, scn, ++_ssn, mc_add_or_replace|TAG_TYPE_SNAP, mc_o_len (m), m))
		{
			say_error ("%s: can't write data into WLOG", __func__);
			title (NULL);
			return 0;
		}

		//
		// Трек операции в заголовке процесса и в логе
		//
		if (rows%1000000 == 0)
		{
			float pct = 100.0*rows/total_rows;

			title ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
					getppid (), sid, rows/1000000.0, pct);
			say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
						getppid (), sid, rows/1000000.0, pct);
		}
	}

	title (NULL);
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
 * @brief Определить шарды, к которым должен выполняться запрос в зависимости
 *        от конфигурации и ключей в запросе
 *
 * @param[out] _from представляет собой битовый массив размером
 *                   @a bits_size (_config->scount_all) байт
 */
static u16
memcached_from (const struct MC_Config* _config, u16 _kcount, const u8* _keys,
				u8* _from)
{
	assert (_config);
	assert (_kcount > 0);
	assert (_keys);
	assert (_from);

	//
	// В конфигурации установлен запрос со всех шардов вне зависимости от
	// значений ключей
	//
	if (_config->query_all)
	{
		//
		// Устанавливаем признаки отправки запроса ко всем шардам
		//
		bits_setall (_from, _config->scount_all, true);

		//
		// Число шардов для запроса равно общему числу шардов
		//
		return _config->scount_all;
	}

	//
	// Распаковываем ключи из списка в массив
	//
	const char** akeys = MC_ALLOC_TMP (const char*, _kcount, fiber->pool);
	u16 acount = memcached_keys (_keys, akeys);
	assert (acount == _kcount);

	//
	// Число шардов, к которым выполняется запрос
	//
	u16 fcount = 0;

	//
	// Устанавливаем для запроса только те шарды, на которых может
	// находиться объект хотя бы с одним из заданных ключей
	//
	bits_setall (_from, _config->scount_all, false);
	for (u16 i = 0; i < acount; ++i)
	{
		//
		// Если ранее бит не был установлен, то включаем установленный
		// шард в общее число шардов, к которым выполняется запрос
		//
		if (!bits_set (_from, memcached_config_sidx0 (_config, strlen (akeys[i]), akeys[i], NULL), true))
			++fcount;
	}

	//
	// Мастер-шард запрашиваем всегда, так как на нём может находиться
	// актуальная версия объекта с любым ключом, которую ещё не отправили
	// на шард хранения
	//
	if (!bits_set (_from, 0, true))
		++fcount;

	return fcount;
}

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
	// Сразу распределяем память под временные объекты, чтобы не делать этого
	// в цикле. alloca распределяет на стеке память, которая будет жить до
	// возврата из функции и в циклах будет накапливаться
	//
	struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);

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
		// Определяем шарды, к которым нужно выполнять запрос для данного
		// списка ключей с подсчётом их общего числа
		//
		u8 from[bits_size (_config->scount_all)];
		u16 fcount = memcached_from (_config, kcount, _keys, from);

		//
		// Отправляем запрос к заданным шардам (в том числе, возможно, и
		// заблокированным) без ожидания ответа
		//
		// В ответ будет возвращено число отправленных запросов, ответы на
		// которые надо будет подождать
		//
		u16 sent = memcached_broadcast (_config, &mbox, from, &msgh, data, nelem (data));
		//
		// Выше запросы были только записаны в выходные буфера, но реально в
		// сеть отправлены не были, поэтому при переходе к выборке локальных
		// данных они так и повиснут в буфере, пока все локальные данные не
		// будут выбраны и данная нить не перейдёт к ожиданию ответов. Поэтому
		// временно отдаём управление, чтобы реально отправить запросы другим
		// инстансам. Это позволит увеличить параллелизацию выборки данных
		//
		if ((sent > 0) && (fiber_idle () < 0))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
													  "(sent:%"PRIu16"/all:%"PRIu16")",
							  sent, fcount);

		//
		// Если часть нужных шардов расположена локально
		//
		if (sent < fcount)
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
				if (bits_is (from, i) && memcached_gets_do_local (_config->sids[i], _config->leader_only))
				{
					u16 ocount = memcached_gets_local (_config->sids[i], _keys, oos);
					assert (ocount == kcount);

					u16 mcount = memcached_gets_merge (ocount, _oos, oos);
					assert (mcount == ocount);
					(void)mcount;

					++local;
				}
			}

			//
			// Проверяем, что мы так или иначе прошли все нужные шарды
			//
			if ((sent + local) != fcount)
				iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
														  "(sent:%"PRIu16"+local:%"PRIu16" != all:%"PRIu16")",
								  sent, local, fcount);

			//
			// На данный момент @a _oos содержит указатели на локальные объекты
			// из локальных шардов (и гарантировано не содержит объектов,
			// распределённых в пуле памяти нити). При этом ссылки на данные
			// объекты не захвачены
			//
			// Для того, чтобы вызывающая процедура не была связана обязательствами
			// по использованию возвращённого результата без передачи управления
			// другим нитям копируем все итоговые объекты в пул памяти нити
			//
			for (u16 i = 0; i < kcount; ++i)
			{
				if (_oos[i])
				{
					struct vbuf boo;
					vbuf_rwpool (&boo, fiber->pool);
					_oos[i] = mc_o_copy (&boo, _oos[i]);
				}
			}
		}

		//
		// Ждём, пока не придут все ответы и если не дождались, то это ошибка
		//
		// В данном случае кворум это и есть все ответы
		//
		if ((sent > 0) && !memcached_wait4replies (&mbox, cfg.quorum_replies_timeout, sent))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
													  "(got:%"PRIu16"/sent:%"PRIu16"/all:%"PRIu16")",
							  mbox.msg_count, sent, fcount);

		//
		// Объединяем ответы
		//
		while (mbox_count (&mbox) > 0)
		{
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
			struct vbuf rbuf;
			vbuf_ro (&rbuf, reply->data, reply->data_len - sizeof (reply->ret_code));
			//
			// Читаем количество объектов в ответе
			//
			u16 ocount = vbuf_read_u16 (&rbuf);
			assert (ocount == kcount);

			//
			// Разбираем ответ на объекты
			//
			for (u16 i = 0; i < ocount; ++i)
			{
				oos[i] = NULL;
				if (vbuf_read_u8 (&rbuf))
				{
					oos[i] = vbuf_read_bytes (&rbuf, sizeof (struct MC_Object));
					vbuf_read_bytes (&rbuf, mc_o_len (oos[i]) - sizeof (*oos[i]));
				}
			}

			//
			// Присоединяем ответ к итогу
			//
			// Копии объектов не создаём, так как ответ уже расположен в пуле
			// памяти данной нити (обеспечивается iproto_future_resolve, которая
			// копирует ответ в связанный с mbox пул памяти, который является
			// пулом памяти данной нити)
			//
			u16 mcount = memcached_gets_merge (ocount, _oos, oos);
			assert (mcount == ocount);
			(void)mcount;
		}
	}
	@finally
	{
		iproto_mbox_reset (&mbox);
	}

	//
	// Возвращаем количество объектов в массиве @a _oos, которое всегда
	// равно числу ключей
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
	struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
	memset (_ops, 0, kcount*sizeof (_ops[0]));

	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	@try
	{
		static const struct iproto msgh = {MC_REQ_GETS_OP, {0}, 0, 0};
		struct iovec data[] =
			{
				{(void*)_keys, memcached_keyslen (_keys)},
			};

		u8 from[bits_size (_config->scount_all)];
		u16 fcount = memcached_from (_config, kcount, _keys, from);

		u16 sent = memcached_broadcast (_config, &mbox, from, &msgh, data, nelem (data));
		if ((sent > 0) && (fiber_idle () < 0))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
													  "(sent:%"PRIu16"/all:%"PRIu16")",
								sent, fcount);

		if (sent < fcount)
		{
			u16 local = 0;
			for (u16 i = 0; i < _config->scount_all; ++i)
			{
				if (bits_is (from, i) && memcached_gets_do_local (_config->sids[i], _config->leader_only))
				{
					u16 ocount = memcached_gets_op_local (_config->sids[i], _keys, ops);
					assert (ocount == kcount);

					u16 mcount = memcached_gets_op_merge (ocount, _ops, ops);
					assert (mcount == ocount);
					(void )mcount;

					++local;
				}
			}

			if ((sent + local) < fcount)
				iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
														  "(sent:%"PRIu16"+local:%"PRIu16" < all:%"PRIu16")",
								  sent, local, fcount);
		}

		if ((sent > 0) && !memcached_wait4replies (&mbox, cfg.quorum_replies_timeout, sent))
			iproto_raise_fmt (ERR_CODE_BAD_INTEGRITY, "can't get all needed shards data "
													  "(got:%"PRIu16"/sent:%"PRIu16"/all:%"PRIu16")",
							  mbox.msg_count, sent, fcount);

		while (mbox_count (&mbox) > 0)
		{
			struct iproto_retcode* reply = (void*)iproto_mbox_get (&mbox);
			MC_IPROTO_REPLY_CHECK (reply);

			struct vbuf rbuf;
			vbuf_ro (&rbuf, reply->data, reply->data_len - sizeof (reply->ret_code));
			u16 ocount = vbuf_read_u16 (&rbuf);
			assert (ocount == kcount);

			for (u16 i = 0; i < ocount; ++i)
			{
				ops[i].exists = vbuf_read_u8 (&rbuf);
				if (ops[i].exists)
				{
					ops[i].exptime = vbuf_read_u32 (&rbuf);
					ops[i].uflags  = vbuf_read_u16 (&rbuf);
					ops[i].mflags  = vbuf_read_u16 (&rbuf);
					ops[i].version = vbuf_read_u64 (&rbuf);
				}
			}

			u16 mcount = memcached_gets_op_merge (ocount, _ops, ops);
			assert (mcount == ocount);
			(void)mcount;
		}
	}
	@finally
	{
		iproto_mbox_reset (&mbox);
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
	assert (_ocount > 0);
	assert (_nos);
	assert (_results);

	if (_config->read_only)
		iproto_raise (ERR_CODE_NODE_IS_RO, "memcached configuration is read only");

	//
	// Объекты сохраняем всегда на мастер-шарде, который обеспечивает атомарность
	// многообъектных транзакций и защиту от конкурентных модификаций одного и
	// того же объекта несколькими клиентами
	//
	return memcached_store_on (_config, _config->sids[0], _ocount, _nos, _results);
}

void
memcached_set (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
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
		// равно функцию делаем универсальной, так как это ничего не стоит. Тем
		// не менее ограничение на количество ключей всё равно задавать приходится,
		// так как ключ идёт первым в списке параметров команды и если функцию
		// разбора ключей не ограничивать, то в качестве ключей распарсятся все
		// параметры команды
		//
		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		//
		// Запрашиваем параметры имеющихся версий объектов. Ни ключи ни суффиксы
		// ни значения нам не нужны, поэтому сокращаем объём трафика и используем
		// GETS_OP
		//
		struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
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
		u64* versions = MC_ALLOC_TMP (u64, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
			versions[i] = ops[i].exists ? ops[i].version : 0;

		//
		// Ключи из запроса для формирования новых версий объектов
		//
		const char** akeys = MC_ALLOC_TMP (const char*, ocount, fiber->pool);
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
		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, akcount, fiber->pool);
		for (u16 i = 0; i < akcount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 versions[i] + 1, _param->bytes, _param->data);
		}

		//
		// Сохраняем новые версии объектов
		//
		u8* results = MC_ALLOC_TMP (u8, akcount, fiber->pool);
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
				MC_ADD_LIT (_config, _param, _wbuf, g_STORED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		//
		// Результат замеров
		//
		MEMCACHED_STAT_STOP (_config->statbase, SET, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_add (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		u64* versions = MC_ALLOC_TMP (u64, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			if (ops[i].exists && !mc_op_deleted (&ops[i]) && !mc_op_expired (&ops[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				return;
			}

			versions[i] = ops[i].exists ? ops[i].version : 0;
		}

		const char** akeys = MC_ALLOC_TMP (const char*, ocount, fiber->pool);
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, akcount, fiber->pool);
		for (u16 i = 0; i < akcount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 versions[i] + 1, _param->bytes, _param->data);
		}

		u8* results = MC_ALLOC_TMP (u8, akcount, fiber->pool);
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_STORED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, ADD, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_replace (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				return;
			}
		}

		const char** akeys = MC_ALLOC_TMP (const char*, ocount, fiber->pool);
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, akcount, fiber->pool);
		for (u16 i = 0; i < akcount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 ops[i].version + 1, _param->bytes, _param->data);
		}

		u8* results = MC_ALLOC_TMP (u8, akcount, fiber->pool);
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_STORED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, REPLACE, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_cas (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_FOUND);
				return;
			}

			if (ops[i].version != _param->value)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_EXISTS);
				return;
			}
		}

		const char** akeys = MC_ALLOC_TMP (const char*, ocount, fiber->pool);
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, akcount, fiber->pool);
		for (u16 i = 0; i < akcount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], _param->uflags, 0, _param->exptime,
									 ops[i].version + 1, _param->bytes, _param->data);
		}

		u8* results = MC_ALLOC_TMP (u8, akcount, fiber->pool);
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_STORED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, CAS, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_append (const struct MC_Config* _config, struct MC_Param* _param, i8 _back, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);
		CHECK_VLEN (_param->bytes);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				return;
			}

			CHECK_VLEN (oos[i]->vlen + _param->bytes);
		}

		struct vbuf* values = MC_ALLOC_TMP (struct vbuf, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			vbuf_rwpool (&values[i], fiber->pool);
			vbuf_ensure (&values[i], oos[i]->vlen + _param->bytes);
			if (_back > 0)
			{
				vbuf_append (&values[i], mc_o_val (oos[i]), oos[i]->vlen);
				vbuf_append (&values[i], _param->data, _param->bytes);
			}
			else
			{
				vbuf_append (&values[i], _param->data, _param->bytes);
				vbuf_append (&values[i], mc_o_val (oos[i]), oos[i]->vlen);
			}
		}

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), _param->uflags, 0, _param->exptime,
									 oos[i]->version + 1, vbuf_len (&values[i]), values[i].ptr);
		}

		u8* results = MC_ALLOC_TMP (u8, ocount, fiber->pool);
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_STORED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, APPEND, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_inc (const struct MC_Config* _config, struct MC_Param* _param, i8 _sign, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_FOUND);
				return;
			}

			if (!is_numeric (mc_o_val (oos[i]), oos[i]->vlen))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_CLIENT_ERROR);
				return;
			}
		}

		struct vbuf* values = MC_ALLOC_TMP (struct vbuf, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			vbuf_rwpool (&values[i], fiber->pool);

			u64 value;
			if (!na2u64 (mc_o_val (oos[i]), mc_o_val (oos[i]) + oos[i]->vlen, &value))
			{
				say_warn ("%s: can't convert value %.*s into u64 type due result overflow",
						  __func__, (int)oos[i]->vlen, mc_o_val (oos[i]));
				MC_ADD_LIT (_config, _param, _wbuf, g_CLIENT_ERROR);
				return;
			}

			if (_sign > 0)
			{
				if (!inc_u64 (&value, _param->value))
				{
					say_warn ("%s: can't add %"PRIu64" to %"PRIu64" due result overflow",
							  __func__, _param->value, value);
					MC_ADD_LIT (_config, _param, _wbuf, g_CLIENT_ERROR);
					return;
				}
			}
			else
			{
				//
				// Из-за контроля исходных данных здесь переполнения быть не
				// может, поэтому обходимся обычными операторами
				//
				if (_param->value > value)
					value = 0;
				else
					value -= _param->value;
			}

			vbuf_printf (&values[i], "%"PRIu64, value);
		}

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0, oos[i]->exptime,
									 oos[i]->version + 1, vbuf_len (&values[i]), values[i].ptr);
		}

		u8* results = MC_ALLOC_TMP (u8, ocount, fiber->pool);
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_DUP (_config, _param, _wbuf, values[i].ptr, vbuf_len (&values[i]));
				MC_ADD_LIT (_config, _param, _wbuf, g_CRLF);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, INC, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_touch (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!oos[i] || mc_o_deleted (oos[i]) || mc_o_expired (oos[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_FOUND);
				return;
			}
		}

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0, _param->exptime,
									 oos[i]->version + 1, oos[i]->vlen, mc_o_val (oos[i]));
		}

		u8* results = MC_ALLOC_TMP (u8, ocount, fiber->pool);
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_TOUCHED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, TOUCH, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_del (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param, 1);
		u16 kcount = memcached_keyscount (keys);
		if (kcount != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be 1)",
							  kcount);

		struct MC_OP* ops = MC_ALLOC_TMP (struct MC_OP, kcount, fiber->pool);
		u16 ocount = memcached_gets_op (_config, keys, ops);
		assert (ocount == kcount);

		for (u16 i = 0; i < ocount; ++i)
		{
			if (!ops[i].exists || mc_op_deleted (&ops[i]) || mc_op_expired (&ops[i]))
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_FOUND);
				return;
			}
		}

		const char** akeys = MC_ALLOC_TMP (const char*, ocount, fiber->pool);
		u16 akcount = memcached_keys (keys, akeys);
		assert (akcount == ocount);

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, akcount, fiber->pool);
		for (u16 i = 0; i < akcount; ++i)
		{
			struct vbuf bno;
			vbuf_rwpool (&bno, fiber->pool);
			nos[i] = mc_o_construct (&bno, akeys[i], ops[i].uflags, MC_OBJECT_MFLAGS_DELETED,
									 ops[i].exptime, ops[i].version + 1, 0, NULL);
		}

		u8* results = MC_ALLOC_TMP (u8, akcount, fiber->pool);
		u16 rcount = memcached_store (_config, akcount, nos, results);
		assert (rcount == akcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (results[i] > 0)
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_DELETED);
				++hits;
			}
			else
			{
				MC_ADD_LIT (_config, _param, _wbuf, g_NOT_STORED);
				++misses;
			}
		}

		MEMCACHED_STAT_STOP (_config->statbase, DEL, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

void
memcached_get (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param, 0);
		u16 kcount = memcached_keyscount (keys);
		if (kcount == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be greater than 0)",
							  kcount);

		struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < ocount; ++i)
		{
			if (oos[i] && !mc_o_deleted (oos[i]) && !mc_o_expired (oos[i]))
			{
				memcached_write (_config, oos[i], _nover, _wbuf);
				++hits;

				continue;
			}

			++misses;
		}

		MC_ADD_LIT (_config, NULL, _wbuf, g_END);

		stat_aggregate_static (_config->statbase, GET_KEYS, kcount);
		MEMCACHED_STAT_STOP (_config->statbase, GET, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, NULL, g_SERVER_ERROR, _wbuf);
}

void
memcached_gat (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		STAT_START (_config->statbase, true);

		const u8* keys = memcached_keysparse (_param, 0);
		u16 kcount = memcached_keyscount (keys);
		if (kcount == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be greater than 0)",
							  kcount);

		struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
		u16 ocount = memcached_gets (_config, keys, oos);
		assert (ocount == kcount);

		struct MC_Object** nos = MC_ALLOC_TMP (struct MC_Object*, ocount, fiber->pool);
		for (u16 i = 0; i < ocount; ++i)
		{
			nos[i] = NULL;
			if (oos[i] && !mc_o_deleted (oos[i]) && !mc_o_expired (oos[i]))
			{
				struct vbuf bno;
				vbuf_rwpool (&bno, fiber->pool);
				nos[i] = mc_o_construct (&bno, mc_o_key (oos[i]), oos[i]->uflags, 0,
										 _param->exptime, oos[i]->version + 1,
										 oos[i]->vlen, mc_o_val (oos[i]));
			}
		}

		u8* results = MC_ALLOC_TMP (u8, ocount, fiber->pool);
		u16 rcount = memcached_store (_config, ocount, nos, results);
		assert (rcount == ocount);

		u32 hits   = 0;
		u32 misses = 0;
		for (u16 i = 0; i < rcount; ++i)
		{
			if (nos[i] && (results[i] > 0))
			{
				memcached_write (_config, nos[i], _nover, _wbuf);
				++hits;

				continue;
			}

			++misses;
		}

		MC_ADD_LIT (_config, NULL, _wbuf, g_END);

		stat_aggregate_static (_config->statbase, GAT_KEYS, kcount);
		MEMCACHED_STAT_STOP (_config->statbase, GAT, hits, misses);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, NULL, g_SERVER_ERROR, _wbuf);
}

void
memcached_flushAll (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	//
	// Команду FLUSH ALL нельзя делать без шарда, так как опять упрёмся в
	// распределённую транзакцию
	//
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
			memcached_flushAll_remote (_config, _param->sid);
		}

		MC_ADD_LIT (_config, _param, _wbuf, g_OK);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, _param, g_SERVER_ERROR, _wbuf);
}

static void
memcached_stats_cb (int _base, void* _data)
{
	assert (_data);

	stat_gauge_static (_base, CONNECTIONS, net_service_clients (_data));
}

void
memcached_stats (const struct MC_Config* _config _unused_, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);
	(void)_param;

	struct vbuf out;
	vbuf_rwpool (&out, fiber->pool);

	//
	// Выводим данные в заданный буфер
	//
	vbuf_printf (&out, "STAT config %s"       CRLF, cfgFileName ());
	vbuf_printf (&out, "STAT pid %"PRIu32     CRLF, (u32)getpid ());
	vbuf_printf (&out, "STAT time %"PRIu32    CRLF, (u32)ev_now ());
	vbuf_printf (&out, "STAT uptime %"PRIu32  CRLF, (u32)tnt_uptime ());
	vbuf_printf (&out, "STAT pointer_size %zu"CRLF, sizeof (void*)*8/*bits*/);
	vbuf_printf (&out, "STAT threads 1"       CRLF);
	vbuf_printf (&out, "STAT hostname %s"     CRLF, (cfg.hostname ? cfg.hostname : ""));

	vbuf_printf (&out, "STAT shards {");
	for (u16 i = 0; i < _config->scount_all; ++i)
	{
		if (i > 0)
			vbuf_append_lit (&out, ", ");
		vbuf_printf (&out, "%"PRIu16, _config->sids[i]);
	}
	vbuf_append_lit (&out, "}"CRLF);

	//
	// Статистика по мемкэшу в целом на данном инстансе
	//
	{
		char buf[128];
		snprintf (buf, sizeof (buf) - 1, "memcached_%"PRIu16, _config->sids[0]);
		for (int batch = 0; batch >= 0;)
		{
			batch = stat_info (&out, batch, 0, IFMT_STAT, buf);
			if ((batch >= 0) && (vbuf_len (&out) > 1*1024*1024))
			{
				MC_ADD_DUP (_config, NULL, _wbuf, out.ptr, vbuf_len (&out));
				vbuf_reset (&out);

				fiber_sleep (cfg.batch_delay);
			}
		}
	}

	vbuf_append_lit (&out, g_END);
	MC_ADD_DUP (_config, NULL, _wbuf, out.ptr, vbuf_len (&out));
}

void
memcached_version (const struct MC_Config* _config _unused_, struct MC_Param* _param _unused_, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_wbuf);

	struct vbuf out;
	vbuf_rwpool (&out, fiber->pool);
	vbuf_printf (&out, "VERSION %s"CRLF, octopus_version ());
	MC_ADD_DUP (_config, NULL, _wbuf, out.ptr, vbuf_len (&out));
}

void
memcached_getsid (const struct MC_Config* _config, struct MC_Param* _param, struct net_wbuf* _wbuf)
{
	assert (_config);
	assert (_param);
	assert (_wbuf);

	@try
	{
		if (_param->sid >= MAX_SHARDS)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
							  _param->sid, MAX_SHARDS - 1);

		//
		// Функция memcached_gets_local выбрасывает исключение, если шарда нет
		// локально или он не тот или не в том состоянии, поэтому предварительно
		// всё это проверяем без выброса исключения. Считаем, что в этом случае
		// просто возвращается пустой список. Для тестирования так удобнее
		//
		if (memcached_getSelfByID (_param->sid, true))
		{
			const u8* keys = memcached_keysparse (_param, 0);
			u16 kcount = memcached_keyscount (keys);
			if (kcount == 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong keys count:%"PRIu16" (must be greater than 0)",
								  kcount);

			struct MC_Object** oos = MC_ALLOC_TMP (struct MC_Object*, kcount, fiber->pool);
			u16 ocount = memcached_gets_local (_param->sid, keys, oos);
			assert (ocount == kcount);

			for (u16 i = 0; i < ocount; ++i)
			{
				if (oos[i] && !mc_o_deleted (oos[i]) && !mc_o_expired (oos[i]))
					memcached_write (_config, oos[i], -2, _wbuf);
			}
		}

		MC_ADD_LIT (_config, NULL, _wbuf, g_END);
	}
	MC_CATCH_SAY_AND_RELEASE_ERROR (_config, NULL, g_SERVER_ERROR, _wbuf);
}

/**
 * @brief Состояние, связанное с входящим соединением клиента
 */
struct memcached_ingress_state
{
	/**
	 * @brief Соединение к которому привязано данное состояние
	 */
	net_io* io;

	/**
	 * @brief Таймер для отслеживания неактивности клиента
	 */
	ev_timer timeout;

	/**
	 * @brief Время подключения клиента
	 *
	 * Замеряем время работы клиентов с сервисом только при нормальном
	 * отключении клиентов. При остановке сервиса время не замеряем, так
	 * как оно не имеет смысла и только будет портить статистику.
	 */
	ev_tstamp connected;
};

/**
 * @brief Удаление состояния клиента
 *
 * Заодно замеряем время соединения с клиентом.
 */
static void
memcached_ingress_state_release (void* _s)
{
	assert (_s);

	struct memcached_ingress_state* s = _s;

	//
	// Останавливаем таймер бездействия
	//
	ev_timer_stop  (&s->timeout);

	//
	// Статистика по продолжительности рабочей сессии клиента
	//
	net_service* srv = net_ingress_service ((net_ingress*)s->io);
	if (srv)
	{
		struct MC_Config* config = memcached_tnt2cfg (net_service_state_get (srv));
		assert (config);

		stat_aggregate_static (config->statbase, CONNECTION_TIME, 1000.0*(ev_time () - s->connected));
	}

	free (s);
}

/**
 * @brief Реакция на таймаут соединения
 *
 * При закрытии соединения связанное с ним состояние будет автоматически
 * удалено с помощью admin_ingress_state_release.
 */
static void
memcached_ingress_timeout (ev_timer* _ev, int _events _unused_)
{
	assert (_ev);

	say_info ("%s: memcached connection timeout, close it", __func__);

	struct memcached_ingress_state* s = container_of (_ev, struct memcached_ingress_state, timeout);
	net_io_flush (s->io);
	[s->io close];
}

/**
 * @brief Получить текущее состояние клиента
 *
 * При необходимости с клиентом будет связано новое состояние.
 */
static struct memcached_ingress_state*
memcached_ingress_state_get (net_io* _io)
{
	assert (_io);

	struct memcached_ingress_state* s = net_ingress_state_get ((net_ingress*)_io);
	if (!s)
	{
		s = xmalloc (sizeof (struct memcached_ingress_state));
		bzero (s, sizeof (*s));

		s->io = _io;
		ev_init (&s->timeout, memcached_ingress_timeout);
		s->connected = ev_time ();

		net_ingress_state_set ((net_ingress*)_io, s, memcached_ingress_state_release);
	}

	//
	// Всегда перезапускаем таймер на новый период
	//
	ev_timer_stop  (&s->timeout);
	ev_timer_set   (&s->timeout, g_mc_client_timeout, 0);
	ev_timer_start (&s->timeout);

	return s;
}

/**
 * @brief Максимально быстро проверяем наличие данных для обработки и
 *        подключаем и настраиваем дополнительные таймауты
 */
static u16
memcached_preprocess (net_service* _s _unused_, net_io* _io)
{
	assert (_io);

	//
	// Текущее состояние соединения с клиентом (либо получаем текущее либо
	// инициализируем новое)
	//
	memcached_ingress_state_get (_io);

	//
	// В зависимости от наличия данных отправляем соединение на постпроцессинг.
	// То есть приём входящего соединения (без данных) будет обработан максимально
	// быстро и воркеры без необходимости запускаться не будут
	//
	return (vbuf_len (net_io_rbuf (_io)) > 0) ? NET_SERVICE_POSTPROCESS : 0;
}

/**
 * @brief Функция взаимодействия с клиентом
 *
 * Данная функция запускается для заданного клиента (при этом поскольку клиент
 * может находиться в очереди на обработку только в единственном экземпляре и
 * мы останавливаем получение новых данных от клиента, то по сути гарантируется
 * что с одним клиентом в один момент времени будет работать только один воркер).
 *
 * Данная функция разбирает полученные от клиента запросы последовательно по
 * одному и формирует ответы в соответствии с порядком получения запросов.
 * Обработанные тем или иным образом запросы убираются из буфера. После
 * окончания обработки в буфере может остаться частично полученный запрос.
 * После этого функция завершает работу и для данного клиента запускается
 * ожидание новых данных.
 */
static void
memcached_postprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);
	assert (vbuf_len (net_io_rbuf (_io)) > 0);

	//
	// Останавливаем приём данных от клиента чтобы пока мы обрабатываем
	// пришедшие запросы новые данные от клиента во входной буфер не
	// поступали и его память не перераспределялась. Это нужно чтобы
	// оставались валидными указатели, которыми оперирует memcached_dispatch
	// даже если в процессе обработки команды будет отдано управление на
	// время ожидания завершения операции
	//
	net_io_stop (_io, EV_READ);

	//
	// Проверяем признак закрытия соединения Ctrl-D
	//
	if (*(char*)(net_io_rbuf (_io)->ptr) == 0x04/*Ctrl-D*/)
	{
		say_info ("%s: got Ctrl-D, closing connection", __func__);

		net_io_flush (_io);
		[_io close];
		return;
	}

	//
	// Пока соединение подключено к сервису (проверка на равно -- это так,
	// чисто на всякий случай чтобы потом можно было использовать _s как
	// указатель на сервис а не вызывать каждый раз функцию)
	//
	while (net_ingress_service ((net_ingress*)_io) == _s)
	{
		//
		// Конфигурация сервиса
		//
		struct MC_Config* config = memcached_tnt2cfg (net_service_state_get (_s));
		assert (config);
		//
		// Захватываем собственную ссылку на конфигурацию с автоматическим
		// освобождением её при сборке мусора. Это нужно, так как пока мы
		// ждём завершения обработки команды сервис может быть остановлен а
		// конфигурация удалена
		//
		object_incr_ref_autorelease (memcached_cfg2tnt (config));

		//
		// Пытаемся разобрать и выполнить очередную команду
		//
		int r = memcached_dispatch (config, net_io_rbuf (_io), net_io_wbuf (_io));
		//
		// Пришла команда закрытия соединения с клиентом, отправляем все данные
		// из буфера и закрываем соединение
		//
		if (r < 0)
		{
			say_info ("%s: got QUIT command, closing connection", __func__);

			net_io_flush (_io);
			[_io close];
			return;
		}

		//
		// Если в буфере закончились запросы то завершаем цикл и идём
		// на ожидание новых данных от клиента
		//
		if (r == 0)
			break;

		//
		// В остальных случаях продолжаем разбор буфера и выполнение запросов
		//
		// Если есть данные для отправки клиенту, то запускаем её чтобы пока
		// данная нить ждёт завершения очередной операции уже подготовленные
		// данные максимально быстро отправлялись клиенту
		//
		net_io_start (_io, EV_WRITE);

		//
		// Чистим мусор перед каждым новым запросом, чтобы при обработке потока
		// запросов не копить его
		//
		fiber_gc ();
	}

	//
	// Снова запускаем приём данных от клиента
	//
	net_io_start (_io, EV_READ);
}

/**
 * @brief Перезагрузить конфигурацию memcached
 */
static void
memcached_config_reload (const char* _name)
{
	assert (_name);

	struct ckv_str r;

	//
	// Если изменилась нужная конфигурация (нас будут вызывать при изменении
	// любой динамической конфигурации и мы сами отбираем нужную)
	//
	if (strcasecmp (_name, g_MEMCACHED_NAME) == 0)
	{
		//
		// В любом случае сбрасываем глобальные параметры в значения по
		// умолчанию
		//
		g_mc_client_timeout      = 1.0;
		g_mc_balancer_per_loop   = 1000;
		g_mc_balancer_full_sweep = 3600.0;
		g_mc_parse_adv           = false;
		g_mc_no_expire           = false;
		g_mc_expire_force        = 30.0;

		//
		// Запуск мемкэшей возможен только для основного процесса, чтобы
		// startup и standby/* режимы не засирали логи и не перехватывали
		// сокеты)
		//
		if (rcvr_mode () != RCVR_MODE_PRIMARY)
		{
			memcached_services_free ();
			return;
		}

		say_info ("%s(%s): ...", __func__, _name);

		//
		// Проверяем загрузку конфигурации. Делаем это явно, так как данная
		// функция может вызываться и из reset, а конфигурации при этом не
		// быть
		//
		if (!onlineconf_is_loaded (_name))
		{
			say_info ("%s: no namespace %s is loaded, wait it ...", __func__, _name);
			memcached_services_free ();
			say_info ("%s(%s): done", __func__, _name);
			return;
		}

		//
		// Проверяем глобальные параметры
		//
		ev_tstamp mc_client_timeout = onlineconf_getf (_name, "client_timeout", 1.0);
		if ((mc_client_timeout < 1.0) || (mc_client_timeout > 3600.0))
		{
			say_error ("%s: %s.client_timeout = %f must be between %f and %f seconds, break reloading",
					   __func__, _name, mc_client_timeout, 1.0, 3600.0);
			return;
		}

		int mc_balancer_per_loop = onlineconf_geti (_name, "balancer_per_loop", 1000);
		if ((mc_balancer_per_loop < 10) || (mc_balancer_per_loop > 5000))
		{
			say_error ("%s: %s.balancer_per_loop = %i must be between %i and %i, break reloading",
					   __func__, _name, mc_balancer_per_loop, 10, 5000);
			return;
		}

		ev_tstamp mc_balancer_full_sweep = onlineconf_getf (_name, "balancer_full_sweep", 3600.0);
		if ((mc_balancer_full_sweep < 1.0) || (mc_balancer_full_sweep > 3600.0))
		{
			say_error ("%s: %s.balancer_full_sweep = %f must be between %f and %f seconds, break reloading",
					   __func__, _name, mc_balancer_full_sweep, 1.0, 3600.0);
			return;
		}

		//
		// Устанавливаем глобальные параметры
		//
		g_mc_client_timeout      = mc_client_timeout;
		g_mc_balancer_per_loop   = mc_balancer_per_loop;
		g_mc_balancer_full_sweep = mc_balancer_full_sweep;
		g_mc_parse_adv           = onlineconf_getb (_name, "parse_adv", false);
		g_mc_no_expire           = onlineconf_getb (_name, "no_expire", false);
		g_mc_expire_force        = onlineconf_getf (_name, "expire_force", 30.0);

		//
		// Сообщаем что глобальные параметры загружены
		//
		say_info ("%s: global parameters loaded", __func__);

		//
		// Проверяем разрешение на запуск сервисов
		//
		if (!onlineconf_getb (_name, "enabled", false))
		{
			say_info ("%s: %s services is blocked, wait until unblock ...", __func__, _name);
			memcached_services_free ();
			say_info ("%s(%s): done", __func__, _name);
			return;
		}

		//
		// Строка наименований мемкэшей
		//
		if (!onlineconf_get (_name, "services", &r))
		{
			say_error ("%s: no %s.services is defined, break reloading",
					   __func__, _name);
			return;
		}

		//
		// Разбираем строку наименований мемкэшей на список
		//
		struct vbuf names;
		vbuf_rwpool (&names, fiber->pool);
		int names_n = vbuf_parsenames (&names, r.str, r.len, field_sizeof (struct MC_Config, name));
		if (names_n < 0)
		{
			say_error ("%s: can't parse %s.services, break reloading",
					   __func__, _name);
			return;
		}
		if (names_n == 0)
		{
			say_error ("%s: no names in %s.services found, break reloading. "
					   "To disable memcached set %s.enabled to false or remove "
					   "memcached configuration from onlineconf_additional",
					   __func__, _name, _name);
			return;
		}

		//
		// Проверяем уникальность наименований. Проверка более жёсткая чем
		// можно было бы сделать, но я решил, что лучше игнорировать разницу
		// в регистре имён при проверке на дубликаты чтобы было меньше проблем
		// при конфигурировании
		//
		{
			const u8* inext = names.ptr;
			for (int i = 0; i < (names_n - 1); ++i)
			{
				const u8* jnext = inext + 1 + *inext;
				for (int j = i + 1; j < names_n; ++j)
				{
					if ((*inext == *jnext) && (strncasecmp ((char*)(inext + 1), (char*)(jnext + 1), *inext) == 0))
					{
						say_error ("%s: duplicates found in %s.services '%.*s', break reloading",
								   __func__, _name, *jnext, (char*)(jnext + 1));
						return;
					}

					jnext = jnext + 1 + *jnext;
				}

				inext = inext + 1 +*inext;
			}
		}

		//
		// Буфер для генерации имён параметров конфигурации
		//
		struct vbuf keyname;
		vbuf_rwpool (&keyname, fiber->pool);
		//
		// Буфер для адреса
		//
		struct vbuf addr;
		vbuf_rwpool (&addr, fiber->pool);
		//
		// Буфер для формирования списка шардов хранения
		//
		struct vbuf storages;
		vbuf_rwpool (&storages, fiber->pool);
		//
		// Буфер для формирования списка дополнительных шардов
		//
		struct vbuf externs;
		vbuf_rwpool (&externs, fiber->pool);

		//
		// Список конфигураций
		//
		int mconfigs_n = 0;
		struct MC_Config* mconfigs[names_n];
		bzero (mconfigs, sizeof (mconfigs));

		//
		// Проверяем и создаём конфигурации мемкэшей
		//
		const u8* next = names.ptr;
		for (int n = 0; n < names_n; ++n)
		{
			//
			// Наименование мемкэша и его длина
			//
			int namelen = *next;
			const char* name = (const char*)(next + 1);

			//
			// Получаем адрес мемкэша
			//
			if (!onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.addr", namelen, name), &r))
			{
				say_error ("%s: no %s.%s is defined, break reloading", __func__, _name,
						   (char*)keyname.ptr);
				return;
			}
			//
			// Проверяем адрес
			//
			if (!net_addr_is_valid (VBUF_PRINTF (&addr, "%.*s", r.len, r.str)))
			{
				say_error ("%s: invalid address '%s' in %s.%s, break reloading", __func__,
						   (char*)addr.ptr, _name, (char*)keyname.ptr);
				return;
			}

			//
			// Идентификатор мастер-шарда
			//
			int master = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.master", namelen, name), -1);
			if ((master < 0) || (master >= MAX_SHARDS))
			{
				say_error ("%s: wrong master shard %i of %s.%s, break reloading",
						   __func__, master, _name, (char*)keyname.ptr);
				return;
			}

			//
			// Использование мастер-шарда для хранения данных
			//
			bool onmaster = onlineconf_getb (_name, VBUF_PRINTF (&keyname, "%.*s.onmaster", namelen, name), true);

			//
			// Список шардов хранения
			//
			int storages_n = 0;
			vbuf_reset (&storages);
			if (onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.storages", namelen, name), &r))
			{
				//
				// Разбираем список шардов хранения
				//
				storages_n = vbuf_parseshards (&storages, r.str, r.len, MAX_SHARDS);
				if (storages_n < 0)
				{
					say_error ("%s: can't parse %s.%s, break reloading",
							   __func__, _name, (char*)keyname.ptr);
					return;
				}
			}

			//
			// Шарды хранения можно не задавать только если данные могут храниться
			// на мастер-шарде. В другом случае должен быть задан хотя бы один шард
			// хранения
			//
			if ((storages_n == 0) && !onmaster)
			{
				say_error ("%s: no shards in %s.%s found, break reloading",
						   __func__, _name, (char*)keyname.ptr);
				return;
			}

			//
			// Список дополнительных шардов
			//
			int externs_n = 0;
			vbuf_reset (&externs);
			if (onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.externs", namelen, name), &r))
			{
				//
				// Разбираем список дополнительных шардов
				//
				externs_n = vbuf_parseshards (&externs, r.str, r.len, MAX_SHARDS);
				if (externs_n < 0)
				{
					say_error ("%s: can't parse %s.%s, break reloading",
							   __func__, _name, (char*)keyname.ptr);
					return;
				}
			}

			//
			// Сортируем списки
			//
			if (storages_n > 1)
				qsort (storages.ptr, storages_n, sizeof (u16), cmp_sids);
			if (externs_n > 1)
				qsort (externs.ptr, externs_n, sizeof (u16), cmp_sids);

			//
			// Проверяем дубликаты шардов
			//
			{
				//
				// Ищем дубликаты мастер-шарда в storages и externs
				//
				{
					u16 msid = (u16)master;
					if (bsearch (&msid, storages.ptr, storages_n, sizeof (u16), cmp_sids))
					{
						say_error ("%s: master %i found in %s.%.*s.storages, break reloading",
								   __func__, master, _name, namelen, name);
						return;
					}
					if (bsearch (&msid, externs.ptr, externs_n, sizeof (u16), cmp_sids))
					{
						say_error ("%s: master %i found in %s.%.*s.externs, break reloading",
								   __func__, master, _name, namelen, name);
						return;
					}
				}

				//
				// Ищем дубликаты из storages в самом себе и в externs
				//
				const u16* storages_a = (u16*)storages.ptr;
				for (int i = 0; i < storages_n; ++i)
				{
					if ((i > 0) && (storages_a[i - 1] == storages_a[i]))
					{
						say_error ("%s: duplicates of %"PRIu16" in %s.%.*s.storages found. break reloading",
								   __func__, storages_a[i], _name, namelen, name);
						return;
					}
					if (bsearch (&storages_a[i], externs.ptr, externs_n, sizeof (u16), cmp_sids))
					{
						say_error ("%s: duplicates of %"PRIu16" from %s.%.*s.storages found in %s.%.*s.externs, "
								   "break reloading", __func__, storages_a[i], _name, namelen, name, _name,
								   namelen, name);
						return;
					}
				}

				//
				// Ищем дубликаты из externs в самом себе
				//
				const u16* externs_a = (u16*)externs.ptr;
				for (int i = 0; i < externs_n; ++i)
				{
					if ((i > 0) && (externs_a[i - 1] == externs_a[i]))
					{
						say_error ("%s: duplicates of %"PRIu16" in %s.%.*s.externs found, break reloading",
								   __func__, externs_a[i], _name, namelen, name);
						return;
					}
				}
			}

			//
			// Грузим и проверяем дополнительные параметры мемкэшей
			//
			int hashing = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.hashing", namelen, name), 3);
			if ((hashing != 0) && (hashing != 1) && (hashing != 2) && (hashing != 3))
			{
				say_error ("%s: invalid %s.%s value %i, break reloading",
						   __func__, _name, (char*)keyname.ptr, hashing);
				return;
			}
			int sharding = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.sharding", namelen, name), 0);
			if ((sharding != 0) && (sharding != 1))
			{
				say_error ("%s: invalid %s.%s value %i, break reloading",
						   __func__, _name, (char*)keyname.ptr, sharding);
				return;
			}
			int wlimit = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.wlimit", namelen, name), 1024);
			if (wlimit < 1)
			{
				say_error ("%s: invalid %s.%s value %i, break reloading. "
						   " You can't serve requests with no workers",
						   __func__, _name, (char*)keyname.ptr, sharding);
				return;
			}
			int ptype = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.ptype", namelen, name), PORT_PRIMARY);
			if ((ptype != PORT_PRIMARY) && (ptype != PORT_SECONDARY) && (ptype != PORT_TERTIARY))
			{
				say_error ("%s: invalid %s.%s value %i, break reloading. "
						   " You can't serve requests with no valid port type",
						   __func__, _name, (char*)keyname.ptr, ptype);
				return;
			}
			int  climit      = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.climit", namelen, name), 0);
			bool read_only   = onlineconf_getb (_name, VBUF_PRINTF (&keyname, "%.*s.read_only", namelen, name), false);
			bool leader_only = onlineconf_getb (_name, VBUF_PRINTF (&keyname, "%.*s.leader_only", namelen, name), false);
			bool query_all   = onlineconf_getb (_name, VBUF_PRINTF (&keyname, "%.*s.query_all", namelen, name), false);

			//
			// Проверяем простой случай ошибки админа: список дополнительных
			// шардов, с которых будут переноситься данные, есть, а query_all
			// не установлен. Устанавливаем принудительно и предупреждаем об
			// ошибке конфигурации
			//
			// Здесь защита только для случая уменьшения количества шардов.
			// Защиты при увеличении количества шардов или изменении алгоритма
			// шардирования без изменения количества шардов здесь нет
			//
			if ((externs_n > 0) && !query_all)
			{
				say_warn ("%s: %s.%.*s.externs set without %s.%.*s.query_all, "
						  "force it to true", __func__, _name, namelen, name,
						  _name, namelen, name);
				query_all = true;
			}

			//
			// Создаём конфигурацию
			//
			mconfigs[mconfigs_n++] = memcached_config_new (addr.ptr, name, namelen, climit, wlimit, ptype, hashing,
														   sharding, onmaster, read_only, leader_only, query_all, master,
														   storages_n, storages.ptr, externs_n, externs.ptr);
			//
			// Добавляем ссылку на конфигурацию в список автоосвобождаемых
			// объектов
			//
			object_incr_ref_autorelease (memcached_cfg2tnt (mconfigs[mconfigs_n - 1]));
			//
			// Свою локальную ссылку освобождаем, чтобы в случае выхода по ошибке
			// уже созданные конфигурации были удалены при сборке мусора
			//
			object_decr_ref (memcached_cfg2tnt (mconfigs[mconfigs_n - 1]));

			//
			// Переходим к следующей конфигурации
			//
			next = (const u8*)(name + namelen);
		}

		//
		// Проверяем дубликаты шардов между конфигурациями мемкэшей
		//
		for (int i = 0; i < (mconfigs_n - 1); ++i)
		{
			for (int j = i + 1; j < mconfigs_n; ++j)
			{
				for (u16 s = 0; s < mconfigs[i]->scount_all; ++s)
				{
					if (memcached_config_contains (mconfigs[j], mconfigs[i]->sids[s]))
					{
						say_error ("%s: shard %"PRIu16" is duplicated in %s and %s, break reloading",
								   __func__, mconfigs[i]->sids[s], mconfigs[i]->name, mconfigs[j]->name);
						return;
					}
				}
			}
		}

		//
		// Распределяем память под новый список сервисов
		//
		u16 mc_service_count = mconfigs_n;
		net_service** mc_services = xcalloc (mc_service_count, sizeof (net_service*));

		//
		// Переносим сервисы с неизменившейся конфигурацией в новый список,
		// что позволяет не отключать лишний раз клиентов от сервисов,
		// конфигурация которых не изменилась
		//
		for (int i = 0; i < mconfigs_n; ++i)
		{
			//
			// Ищем уже запущенный сервис с такой же конфигурацией
			//
			for (int j = 0; j < g_mc_service_count; ++j)
			{
				if (g_mc_services[j])
				{
					//
					// Если такой сервис найден, то просто переносим его в
					// новый список. Новая конфигурация при этом будет удалена
					// при сборке мусора
					//
					if (memcached_config_eq (mconfigs[i], memcached_tnt2cfg (net_service_state_get (g_mc_services[j]))))
					{
						mc_services[i]   = g_mc_services[j];
						g_mc_services[j] = NULL;
						break;
					}
				}
			}
		}

		//
		// Останавливаем запущенные сервисы, которые не были перенесены
		// в новый список и удаляем текущий список сервисов
		//
		memcached_services_free ();

		//
		// Запускаем новые сервисы, которые ещё не были запущены
		//
		// Такие сложности с несколькими проходами нужны для того, чтобы
		// в логах не появлялось ложных сообщений о занятых портах если
		// на порту, который занимал один сервис вместо него запускается
		// другой либо тот же но с немного изменённой конфигурацией. То есть
		// запуск новых сервисов выполняем только после остановки ненужных.
		// Таким образом сообщения в лог о занятых портах действительно
		// сообщают о каких-то проблемах с общей конфигурацией всей системы
		//
		for (int i = 0; i < mconfigs_n; ++i)
		{
			if (!mc_services[i])
			{
				//
				// Конфигурация мемкэша
				//
				struct MC_Config* config = mconfigs[i];

				//
				// Захватываем ссылку на конфигурацию (она будет удалена при
				// удалении сервиса)
				//
				object_incr_ref (memcached_cfg2tnt (config));

				//
				// Запускаем сервис
				//
				mc_services[i] = [[net_service alloc] init_with_addr:config->addr clients:config->climit workers:config->wlimit];
				//
				// Привязываем к сервису обработчик запросов клиентов
				//
				net_service_set (mc_services[i], memcached_preprocess, memcached_postprocess);
				//
				// Привязываем к сервису конфигурацию
				//
				net_service_state_set (mc_services[i], memcached_cfg2tnt (config), (void*)object_decr_ref);
				//
				// Статистика в целом по мемкэшу всегда привязана к его имени и
				// находится под общим префиксом apps.memcached.*
				//
				{
					char buf[15 + 16 + 1];
					buf[sizeof (buf) - 1] = '\0';
					snprintf (buf, sizeof (buf) - 1, "apps.memcached.%s", config->name);
					config->statbase = stat_register_any (buf, memcached_stats_cb, mc_services[i],
														  g_memcached_statnames, nelem (g_memcached_statnames));
				}
			}
		}

		//
		// Устанавливаем новый список сервисов
		//
		g_mc_service_count = mc_service_count;
		g_mc_services      = mc_services;

		say_info ("%s(%s): done", __func__, _name);
	}
}

/**
 * @brief Для сокращения длинных строк
 */
#define MC_COMMON_FLAGS (NET_SERVICE_IPROTO_SHARDED_LOCAL|NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE)

/**
 * @brief Запуск модуля
 */
static void
memcached_init ()
{
	onlineconf_register (memcached_config_reload);
}

/**
 * @brief Регистрация обработчиков для сервиса
 */
static void
memcached_init_service (net_service_iproto_sharded* _s)
{
	if (!_s)
		return;

	//
	// Регистрируем собственные iproto обработчики для команд
	//
	// Поскольку протокол iproto используется только как внутренний, то
	// регистрируем его обработчики только для локального выполнения без
	// трансляции шардов
	//
	// С проверкой того, были ли уже зарегистрированы обработчики не
	// заморачиваемся, просто регистрируем их повторно
	//
	net_service_iproto_register (_s, MC_REQ_FLUSH_ALL, memcached_flushAll_cb,
								 MC_COMMON_FLAGS|NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register (_s, MC_REQ_GETS, memcached_gets_cb,
								 MC_COMMON_FLAGS|NET_SERVICE_IPROTO_NONBLOCK);
	net_service_iproto_register (_s, MC_REQ_GETS_OP, memcached_gets_op_cb,
								 MC_COMMON_FLAGS|NET_SERVICE_IPROTO_NONBLOCK);
	net_service_iproto_register (_s, MC_REQ_STORE, memcached_store_cb,
								 MC_COMMON_FLAGS);
}

/**
 * @brief Перезапуск модуля
 */
static void
memcached_restart ()
{
	//
	// Перезапускаем все мемкэши из конфигурации
	//
	memcached_config_reload (g_MEMCACHED_NAME);

	//
	// Регистрируем обработчики для всех доступных сервисов
	//
	memcached_init_service (rcvr_primary ());
	memcached_init_service (rcvr_secondary ());
	memcached_init_service (rcvr_tertiary ());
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
