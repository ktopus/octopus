/**
 * @file
 * @brief Реализация репликации POR/RAFT между копиями шарда
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @note Оставлю пока здесь. В связи с тем, что в Objective-C методы объёктов
 *       всегда вызываются через таблицу трансляции, что медленнее, чем обычный
 *       вызов, при описании объекта объявляем только данные и полиморфные методы.
 *       Все остальные методы по возможности реализуем как обычные функции C. В
 *       C++ таких проблем нет, так как невиртуальные методы классов там вызываются
 *       как обычные функции C с неявной передачей в качестве первого параметра
 *       указателя this. Такой подход дополнительно позволяет чётко разграничить
 *       публичные и приватные методы класса.
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <time.h>

#include <assoc.h>
#include <salloc.h>
#include <net_io.h>
#include <palloc.h>
#include <mbox.h>
#include <say.h>
#include <stat.h>

#include <net_egress_iproto.h>

#include <log_io.h>
#include <log_io_wlog.h>
#include <log_io_rpool.h>
#include <log_io_recovery.h>

#include "log_io_raft.h"

/**
 * @brief Определение кодов имён для slab-статистики
 */
#define RAFT_MEM_STAT(_)      \
	_(RAFT_LOG_ENTRIES   , 0) \
	_(RAFT_LOG_ENTRY_REFS, 1)

/**
 * @brief Символические имена для кодов статистических переменных
 */
enum raft_slab_stat ENUM_INITIALIZER(RAFT_MEM_STAT);

/**
 * @brief Имена для кодов статистических переменных
 */
static const char* const g_raft_mem_stat[] = ENUM_STR_INITIALIZER(RAFT_MEM_STAT);

/**
 * @brief Общее число распределённых данных для записей лога
 */
static size_t g_raft_log_entries = 0;

/**
 * @brief Общее число ссылок на записи лога
 */
static size_t g_raft_log_entry_refs = 0;

/**
 * @brief Статистика по использованию slab-памяти
 */
static void
raft_mem_cb (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, RAFT_LOG_ENTRIES   , g_raft_log_entries   );
	stat_gauge_static (_base, RAFT_LOG_ENTRY_REFS, g_raft_log_entry_refs);
}

/**
 * @brief Определение кодов имён для статистики
 */
#define RAFT_STAT(_)       \
	_(RAFT_APPLY_LAG     , 0) \
	_(RAFT_APPLY_LAG_ALL , 1) \
	_(RAFT_COMMIT_LAG    , 2) \
	_(RAFT_COMMIT_LAG_ALL, 3) \
	_(RAFT_RUN_CRC_LAG   , 4) \
	_(RAFT_LOG_SIZE      , 5)

/**
 * @brief Символические имена для кодов статистических переменных
 */
enum raft_stat ENUM_INITIALIZER(RAFT_STAT);

/**
 * @brief Массив имён для статистических переменных
 *
 * Из-за того, что хочется дать статистическим переменным имена, отличные от
 * наименований констант определяем массив имён вручную без использования
 * ENUM_STR_INITIALIZER. Надо следить за соответствием констант из RAFT_STAT
 * позициям имён в этом массиве.
 */
static const char* const g_raft_stat_ops[] =
	{
		"apply_lag",
		"apply_lag_all",
		"commit_lag",
		"commit_lag_all",
		"run_crc_lag",
		"log_size",
	};

/**
 * @brief Определение кодов сообщений @a iproto для реализации алгоритма RAFT
 */
#define RAFT_CODE(_)            \
	_(RAFT_REQ_PREVOTE, 0xffa0) \
	_(RAFT_REQ_VOTE   , 0xffa1) \
	_(RAFT_REQ_APPEND , 0xffa2)

/**
 * @brief Коды сообщений @a iproto для реализации алгоритма RAFT
 */
enum raft_msg_code ENUM_INITIALIZER(RAFT_CODE);

/**
 * @brief Флаг передачи ожидания перехода к процедуре перевыборов
 */
#define RAFT_FLAGS_SET_DEADLINE (1 << (FIBER_FLAGS_UNUSED + 0))

/**
 * @brief Флаг передачи ожидания перехода к процедуре перевыборов в
 *        автоматическом режиме
 */
#define RAFT_FLAGS_SET_DEADLINE_AUTO (1 << (FIBER_FLAGS_UNUSED + 1))

/**
 * @brief Текущая внутренняя версия протокола
 *
 * Используется для контроля, что инстансы разговаривают на одном языке.
 * Пока 0, так как данный код ещё никогда не использовался в продакшене.
 * В дальнейшем при любых изменениях протокола необходимо увеличивать
 * данное значение на 1.
 */
static const u8 g_proto_version = 0;

/**
 * @brief Общий заголовок RAFT-сообщений
 */
struct raft_msg
{
	/**
	 * @brief Версия протокола
	 */
	u8 version;

	/**
	 * @brief Идентификатор инстанса, отправившего сообщение
	 */
	u8 peer;

	/**
	 * @brief Контрольная сумма конфигурации инстанса
	 *
	 * Совместно с @a peer данные поля всегда занимают 5 байт при этом никак
	 * не ограничивая размер имён и ограничивая общий размер кластера в 255
	 * инстансов, что, как мне кажется, пока более чем достаточно.
	 */
	u32 cfg_peers_crc;

	/**
	 * @brief Выборный цикл, в котором находится отправитель сообщения
	 */
	u64 term;
} __attribute__((packed));

/**
 * @brief Запрос от кандидата при голосовании в новом выборном цикле
 *
 * Отправляем информацию о последней записи лога. Это не обязательно закоммиченная
 * запись и даже не обязательно запись, сохранённая на диске. Таким образом мы
 * выбираем нового лидера чтобы сохранить максимальное количество записей, полученных
 * от предыдущего лидера. После голосования перед тем как выбранный кандидат станет
 * лидером, он должен будет сохранить все записи у себя в журнале и получить кворум
 * на все неподтверждённые записи своего лога и новую конфигурацию у остальных
 * инстансов чтобы закоммитить их у себя. Если это удалось, то он становится лидером
 * с полностью определённым состоянием. Если что-то из этого сделать не получилось,
 * то кандидат лидером не становится, а становится фолловером и через какое-то
 * время состоятся новые перевыборы. Таким образом никаких новых подтверждённых
 * записей не появится и общий лог нарушен не будет.
 */
struct raft_msg_vote
{
	/**
	 * @brief Общий заголовок протокола @a iproto
	 */
	struct iproto iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg header;

	/**
	 * @brief Выборный цикл, в котором была создана последняя запись в логе/
	 *        журнале кандидата
	 */
	u64 last_term;

	/**
	 * @brief Серийный номер последней записи в логе/журнале кандидата
	 */
	u64 last_ssn;
} __attribute__((packed));

/**
 * @brief Запрос от лидера на подтверждение записи
 *
 * Для простоты реализации в текущей версии протокола не предусмотрена пересылка
 * нескольких записей в одном сообщении, как это разрешается алгоритмом RAFT.
 *
 * В алгоритме RAFT предусмотрена пересылка @a prev_ssn - то есть серийного номера
 * предыдущей записи, однако мне удобнее пересылать @a ssn добавленной записи, а
 * поскольку они связаны простым соотношением @a ssn = @a prev_ssn + 1, то это
 * эквивалентная замена.
 *
 * Поскольку это всегда записи журнала и только о добавлении данных, то служебные
 * поля включены в заголовок, в отличии от записей в файлах, заголовки которых
 * минимизированы для снижения оверхэда при хранении данных разных типов - записей
 * журналов, записей снапшотов, записей о голосовании.
 */
struct raft_msg_append
{
	/**
	 * @brief Общий заголовок протокола @a iproto
	 */
	struct iproto iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg header;

	/**
	 * @brief Серийный номер записи, которой соответствовало состояние шарда на
	 *        лидере на момент создания данной записи
	 *
	 * (S)hard (C)ommited (N)umber
	 */
	u64 scn;

	/**
	 * @brief Выборный цикл, в котором была создана предыдущая запись на лидере
	 *        относительно добавляемой
	 *
	 * Поле @a prev_term используется для контроля непрерывности последовательности
	 * записей и поиска точки схождения журналов лидера и фолловера вместе с полем
	 * @a ssn. @a prev_term и @a term не обязаны отличаться ровно на 1, но @a
	 * prev_term обязан быть меньше или равен @a term.
	 */
	u64 prev_term;

	/**
	 * @brief Серийный номер записи
	 *
	 * (S)hard (S)erial (N)umber
	 */
	u64 ssn;

	/**
	 * @brief Выборный цикл, в котором была создана данная запись на лидере
	 *
	 * Может отличаться от @a header.term, так как лидер/кандидат может пересылать
	 * фолловерам записи, созданные в предыдущих выборных циклах другими лидерами.
	 */
	u64 term;

	/**
	 * @brief Тэг записи, который определяет содержание @a data
	 */
	u16 tag;

	/**
	 * @brief Время создания записи
	 */
	double tm;

	/**
	 * @brief Размер данных записи
	 */
	u32 len;

	/**
	 * @brief Данные записи
	 */
	char data[];
} __attribute__((packed));

/**
 * @brief Общий ответ на все виды RAFT-запросов
 */
struct raft_msg_reply
{
	/**
	 * @brief Общий заголовок ответа @a iproto
	 *
	 * @warning Это именно struct iproto_retcode, а не struct iproto, так как
	 *          нужен код возврата!!!
	 */
	struct iproto_retcode iproto_reply;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg header;

	/**
	 * @brief Результат выполнения запрошенной операции
	 *
	 * * 1 - успех добавления записи/голосования;
	 * * 0 - шард находится в рабочем состоянии, но присланная запись не может
	 *       быть добавлена в журнал (при запросе добавления записи) или голос
	 *       не может быть отдан запросившему его инстансу при голосовании в
	 *       новом выборном цикле;
	 * * <0 - шард находится в состоянии, которое не позволяет ему отвечать на
	 *        запросы (загружается, невалиден, находится в большем выборном
	 *        цикле и т.д.). Код ответа показывает причину, по которой другой
	 *        ответ невозможен (см, коды SHARD_STATE_*).
	 */
	i8 result;
} __attribute__((packed));

/**
 * @name Флаги состояния записи лога
 *
 * Не смотря на то, что флаги ожидания (LOG_ENTRY_FLAG_WAIT_*) не являются
 * флагами записи, а флагами нитей, которые ожидают завершения выполнения
 * какой-либо операции с записью тем не менее они включены в общий список
 * флагов записи для простоты, чтобы не заводиться с отдельными списками
 * флагов.
 */
/** @{*/
/**
 * @brief Данная запись создаётся при инициализации шарда, чтобы обеспечить
 *        возможность проверить связность лога и упрощения кода
 *
 * Плюс она используется для контроля загрузки снапшота. При загрузке снапшота
 * тэг и параметры записи проходят состояния:
 *     * initial:
 *           ssn = scn;
 *           tag = TAG_INVALID;
 *     * shard_create: (tag == TAG_INITIAL) && (scn == _row->scn);
 *           ssn = _row->ssn;
 *           tag = TAG_SNAP;
 *     * snap_data: (tag == TAG_SNAP) && (scn == _row->scn) && (ssn + 1 == _row->ssn);
 *           ssn = _row->ssn;
 *     * shard_final: (tag == TAG_SNAP) && (scn == _row->scn) && (ssn + 1 == _row->ssn);
 *           ssn = scn;
 *           tag = TAG_XLOG.
 *
 * При этом при всей загрузке снапшота запись должна содержать этот флаг.
 */
#define LOG_ENTRY_FLAG_DUMMY (1 << 0)
/**
 * @brief Запись находится в процессе сохранения в журнале
 *
 * Данный флаг нужен, чтобы можно было повторно подключаться к ожиданию
 * сохранения записи на диск.
 */
#define LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS (1 << 1)
/**
 * @brief Ожидание завершения сохранения записи в локальном журнале
 */
#define LOG_ENTRY_FLAG_WAIT_SUBMIT (1 << 2)
/**
 * @brief Запись сохранена в журнале
 */
#define LOG_ENTRY_FLAG_PERSIST (1 << 3)
/**
 * @brief Запись не удалось сохранить в журнале по причине сбоя записи
 */
#define LOG_ENTRY_FLAG_PERSIST_FAILED (1 << 4)
/**
 * @brief Данную запись надо автоматически применить к состоянию шарда при
 *        коммите лога
 *
 * Если данный флаг не установлен, то это значит, что запись будет применена
 * к состоянию шарда внешним кодом. Например, после возврата соответствующего
 * результата из submit.
 */
#define LOG_ENTRY_FLAG_AUTO_APPLY (1 << 5)
/**
 * @brief Если данный флаг установлен, то запись получена из локального
 *        журнала
 *
 * Используем именно флаг LOCAL, так как такой флаг нужно устанавливать только
 * в recover_row. Во всех остальных случаях записи получены из других источников,
 * либо загружены либо из генерируют запросы клиентов.
 */
#define LOG_ENTRY_FLAG_SOURCE_LOCAL (1 << 6)
/**
 * @brief Ожидание сохранения в журнале дополнительной подтверждающей записи
 *        для данной
 */
#define LOG_ENTRY_FLAG_WAIT_COMMIT (1 << 7)
/**
 * @brief Ожидание сбора кворума для данной записи
 *
 * Данное ожидание выполняется параллельно с сохранением записи в локальном
 * журнале, но не должно прерываться сообщением о сохранении записи. Факт
 * сохранения записи как и возможное прерываемое ожидание будет проверен
 * позже, после получения кворума.
 */
#define LOG_ENTRY_FLAG_WAIT_QUORUM (1 << 8)
/**
 * @brief Маска для полного набора флагов
 */
#define LOG_ENTRY_FLAGS_ANY 0xFFFF
/** @}*/

/**
 * @brief Структура для связывания нитей в список ожидания операций над
 *        записью
 */
typedef struct log_entry_waiter
{
	/**
	 * @brief Поле для связывания нитей в очередь
	 */
	TAILQ_ENTRY(log_entry_waiter) link;

	/**
	 * @brief Флаги, показывающие чего именно ждёт данный fiber
	 *
	 * На текущий момент это флаги:
	 *     * LOG_ENTRY_FLAG_WAIT_SUBMIT;
	 *     * LOG_ENTRY_FLAG_WAIT_COMMIT;
	 *     * LOG_ENTRY_FLAG_WAIT_QUORUM.
	 */
	u32 flags;

	/**
	 * @name Точка, в которой выполняется ожидание
	 *
	 * Здесь запоминаем имя функции, в которой fiber @a waiter ожидает
	 * результата выполнения какой-либо операции с записью. Данная информация
	 * используется при отладке, чтобы понять, из какой точки была запущена
	 * проблемная операция, так как сам стек вызовов функций в точке сбоя
	 * данную информацию не содержит.
	 */
	/** @{*/
	const char* waitat;
	unsigned    waitln;
	/** @}*/

	/**
	 * @brief Нить, ожидающая завершения операции над записью
	 */
	struct Fiber* waiter;
} fiber_consumer;


/**
 * @brief Запись в логе
 *
 * Всегда по одному @a log_entry на одну запись, вне зависимости от того, как
 * были присланы данные от лидера.
 */
struct log_entry
{
	/**
	 * @brief Все записи управляются с помощью подсчёта ссылок
	 */
	i32 refs;

	/**
	 * @brief Все записи в логе связаны в очередь
	 */
	TAILQ_ENTRY(log_entry) link;

	/**
	 * @brief Запись может находиться так же в очереди на запись
	 *        в журнал
	 */
	TAILQ_ENTRY(log_entry) wlink;

	/**
	 * @brief Флаги состояния записи
	 */
	u32 flags;

	/**
	 * @brief Очередь fibers, которые ожидают завершения какой-либо операции
	 *        с данной записью
	 *
	 * На одной записи может оказаться несколько ожидающих fibers. Например на
	 * быстрых дисках при переключении в режим RAFT мы можем успеть получить
	 * запись и через feeder и одновременно через append_cb. Прерывать в этом
	 * случае ни тот ни тот fiber нельзя, так как ошибки нет и нет причины ни
	 * отказать в записи через recovery_row ни отказать лидеру на append_cb.
	 * Поэтому оба fibers будут ждать подтверждения одной и той же записи.
	 *
	 * Причём это не обязательно сохранения записи на диск, но и сохранение
	 * дополнительной подтверждающей записи или получения кворума от других
	 * инстансов. Запись в этих случаях выступает как объект синхронизации
	 * например для возможности прерывания операций при каких-либо условиях.
	 */
	TAILQ_HEAD(log_entry_waiters, log_entry_waiter) waiters;

	/**
	 * @brief Серийный номер записи, которой соответствовало состояние шарда на
	 *        лидере на момент создания данной записи
	 *
	 * (S)hard (C)ommited (N)umber
	 */
	u64 scn;

	/**
	 * @brief Выборный цикл, в котором была создана предыдущая запись на лидере
	 *        относительно добавляемой
	 *
	 * Поля @a ssn (@a prev_ssn = @a ssn - 1) и @a prev_term используются для
	 * контроля непрерывности лога и поиска точки отрезания незакоммиченной
	 * части лога фолловера.
	 */
	u64 prev_term;

	/**
	 * @brief Серийный номер данной записи (присваивается лидером)
	 *
	 * По аналогии с сообщением @a raft_msg_append @a prev_ssn не храним, так
	 * как он всегда равен @a ssn - 1.
	 *
	 * (S)hard (S)erial (N)umber
	 */
	u64 ssn;

	/**
	 * @brief Выборный цикл, в котором была создана данная запись на лидере
	 */
	u64 term;

	/**
	 * @brief Тэг записи
	 */
	u16 tag;

	/**
	 * @brief Время создания записи
	 */
	double tm;

	/**
	 * @brief Размер данных записи
	 */
	u32 len;

	/**
	 * @brief Данные записи
	 */
	u8 data[];
};

/**
 * @brief Чуть упрощаем запись часто встречающейся установки состояния шарда
 */
#define RAFT_APPLY_STATE(__self, __flags, __state) \
	raft_apply (__self, __flags, 0, shard_state|TAG_TYPE_SYS, sizeof (__state), &(__state))

/**
 * @brief Общая реализация перехвата исключений и их обработки
 */
#define RAFT_CATCH_SAY_AND_RELEASE_ERROR(__self, __flags) \
	@catch (IProtoError* e) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: shard:%"PRIu16" invalid with reason[%"PRIu32": %s]: '%s'", __func__, \
				   _0_self->m_id, [e code], errcode_desc ([e code]), [e reason]); \
		RAFT_APPLY_STATE (_0_self, _0_flags, SHARD_STATE_INVALID); \
		[e release]; \
		return; \
	} \
	@catch (Error* e) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: shard:%"PRIu16" invalid with reason: '%s'", __func__, _0_self->m_id, \
				   [e reason]); \
		RAFT_APPLY_STATE (_0_self, _0_flags, SHARD_STATE_INVALID); \
		[e release]; \
		return; \
	} \
	@catch (...) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: shard:%"PRIu16" invalid with reason: '%s'", __func__, _0_self->m_id, \
				   "unknown error"); \
		RAFT_APPLY_STATE (_0_self, _0_flags, SHARD_STATE_INVALID); \
		return; \
	}

/**
 * @brief Увеличить счётчик ссылок на запись в логе
 */
struct log_entry*
log_entry_ref (struct log_entry* _o)
{
	assert (_o);
	assert (_o->refs > 0);

	++g_raft_log_entry_refs;
	++_o->refs;
	return _o;
}

/**
 * @brief Уменьшить счётчик ссылок на запись в логе. Если ссылок больше нет,
 *        то удалить запись
 */
struct log_entry*
log_entry_unref (struct log_entry* _o)
{
	assert (_o);
	assert (_o->refs > 0);

	--g_raft_log_entry_refs;
	if (--_o->refs == 0)
	{
		assert (TAILQ_EMPTY (&_o->waiters));

		--g_raft_log_entries;
		sfree (_o);
		return NULL;
	}

	return _o;
}

/**
 * @brief Проверить полное совпадение записи по заданным параметрам
 *
 * Для "пустышки" проверяем только @a _prev_term, @a _term и @a ssn. Поскольку
 * "пустышка" всегда является закоммиченной записью, то такое поведение допустимо,
 * так как закоммиченность записи означает, что лидер смог сохранить эту запись
 * на большинстве инстансов шарда и её никто и никогда не будет модифицировать.
 *
 * Проверка на эквавалентность делается только при том или ином нарушении
 * нормальной работы, а поскольку мы разрабатываем код исходя из того, что
 * такие ситуации всё же довольно редки, то неторопливость данной процедуры на
 * больших записях нас не очень волнует, тем более, что memcmp, которая тратит
 * основное время, как правило оптимизирована под процессор и выполняется с
 * максимально возможной скоростью.
 */
static bool
log_entry_equal_to (struct log_entry* _le, u64 _scn, u64 _prev_term, u64 _ssn,
						 u64 _term, u16 _tag, u32 _len, const void* _data)
{
	assert (_le);

	bool is_dummy = (_le->flags&LOG_ENTRY_FLAG_DUMMY);

	if (!is_dummy && (_le->scn != _scn))
		return false;

	if (_le->prev_term != _prev_term)
		return false;

	if (_le->ssn != _ssn)
		return false;

	if (_le->term != _term)
		return false;

	if (!is_dummy && (_le->tag != _tag))
		return false;

	if (!is_dummy && (_le->len != _len))
		return false;

	if (!is_dummy && (memcmp (_le->data, _data, _len) != 0))
		return false;

	return true;
}

/**
 * @brief Сообщить о результате нитям, ожидающим завершения операции над
 *        записью
 *
 * Сообщение отправляется только нитям, для которых установлены только
 * заданные флаги.
 *
 * Здесь нельзя использовать cond, так как рассылка сообщений должна
 * выполняться синхронно (то есть тот fiber, который запустил рассылку
 * должен дождаться её завершения). Это важно для тех, кому нужно
 * продолжить работу только после полного завершения работы всех
 * ожидающих fibers (например для прерывания всех операций над
 * записью).
 */
static void
log_entry_resume (struct log_entry* _le, u32 _flags, void* _w, bool _rv)
{
	assert (_le);

	//
	// Если сохранение записи кто-то ждёт, и для него установлены
	// все заданные флаги то сообщаем о результате
	//
	struct log_entry_waiter* w;
	struct log_entry_waiter* t;
	if (_rv)
	{
		TAILQ_FOREACH_REVERSE_SAFE (w, &_le->waiters, log_entry_waiters, link, t)
		{
			assert (w->waiter);
			if ((w->flags&_flags) == w->flags)
			{
				say_debug3 ("%s: reverse resume %s with f = %"PRIu32" at %s:%d of "
							"ssn:%"PRIu64, __func__, w->waiter->name, w->flags,
							w->waitat, w->waitln, _le->ssn);

				//
				// Нить, которая ожидает результат
				//
				// Даже если fiber при обработке результата завершится, то
				// он не будет удалена, а перейдёт в разряд zombie и у
				// него будет имя, которое можно безопасно использовать.
				// Пусть это будет и не так информативно, но зато
				// программа гарантировано не упадёт
				//
				// w после возврата из fiber может быть уже недоступен
				//
				Fiber* f = w->waiter;


				//
				// Засекаем время начала обработки результата сохранения
				// данных в журнале
				//
#if CFG_warn_ev_time
				ev_tstamp a = 0.0;
				if (cfg.warn_ev_time > BACKEND_MINTIME)
					a = ev_time ();
#endif

				fiber_resume (f, _w);

				//
				// Если засекли начало обработки
				//
#if CFG_warn_ev_time
				if (a > 0.0)
				{
					ev_tstamp dtime = ev_time () - a;
					if (dtime > cfg.warn_ev_time)
						say_warn ("%s: too long log entry resume reverse processing %s %.3f sec",
								  __func__, f->name, dtime);
				}
#endif
			}
		}
	}
	else
	{
		TAILQ_FOREACH_SAFE (w, &_le->waiters, link, t)
		{
			assert (w->waiter);
			if ((w->flags&_flags) == w->flags)
			{
				say_debug3 ("%s: resume %s with f = %"PRIu32" at %s:%d of ssn:%"PRIu64,
							__func__, w->waiter->name, w->flags, w->waitat, w->waitln,
							_le->ssn);

				//
				// Нить, которая ожидает результат
				//
				// Даже если fiber при обработке результата завершится, то
				// он не будет удалён, а перейдёт в разряд zombie и у
				// него будет имя, которое можно безопасно использовать.
				// Пусть это будет и не так информативно, но зато
				// программа гарантировано не упадёт
				//
				// w после возврата из fiber может быть уже недоступен
				//
				Fiber* f = w->waiter;

				//
				// Засекаем время начала обработки результата сохранения
				// данных в журнале
				//
#if CFG_warn_ev_time
				ev_tstamp a = 0.0;
				if (cfg.warn_ev_time > BACKEND_MINTIME)
					a = ev_time ();
#endif

				fiber_resume (f, _w);

				//
				// Если засекли начало обработки
				//
#if CFG_warn_ev_time
				if (a > 0.0)
				{
					ev_tstamp dtime = ev_time () - a;
					if (dtime > cfg.warn_ev_time)
						say_warn ("%s: too long log entry resume processing %s %.3f sec",
								  __func__, f->name, dtime);
				}
#endif
			}
		}
	}
}

/**
 * @brief Инициализация данных для ожидания для заданной записи
 *
 * Введение данной функции понадобилось чтобы задать одну точку контроля над
 * количеством ожидающих при отладке.
 */
static inline void
log_entry_wait_init (struct log_entry_waiter* _we, struct log_entry* _le,
					 u32 _flags, const char* _func, unsigned _line)
{
	assert (_we);
	assert (_le);
	assert (_flags != 0);

	_we->flags  = _flags;
	_we->waitat = _func;
	_we->waitln = _line;
	_we->waiter = fiber;
	TAILQ_INSERT_TAIL (&_le->waiters, _we, link);
}

/**
 * @brief Отключение от записи по завершению ожидания
 */
static inline void
log_entry_wait_done (struct log_entry_waiter* _we, struct log_entry* _le)
{
	assert (_we);
	assert (_le);

	TAILQ_REMOVE (&_le->waiters, _we, link);
	bzero (&_we->link, sizeof (_we->link));
}

/**
 * @brief Вывести запись в заданный буфер в читабельном виде для вывода в лог
 *
 * Производительность данной процедуры не критична, так как она вызывается
 * только при ошибках.
 */
static void
raft_print_row (struct vbuf* _out, const struct tnt_module* _m,
				u32 _sid, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term,
				u16 _tag, double _tm, u32 _len, const void* _data)
{
	assert (_out);
	assert (_m);

	//
	// Буфер для упаковки заданных параметров в запись
	//
	struct vbuf brow;
	vbuf_rwpool (&brow, fiber->pool);

	//
	// Сразу распределям всю необходимую память
	//
	vbuf_ensure (&brow, sizeof (struct row_v14) + 2*sizeof (u64) + _len + 1);

	//
	// Заполняем заголовок записи
	//
	vbuf_append (&brow, NULL, sizeof (struct row_v14));
	struct row_v14* row = _row_v14 (&brow);
	memset (row, 0, sizeof (*row));
	row->shard_id = _sid;
	row->scn      = _scn;
	row->ssn      = _ssn;
	row->tag      = _tag;
	row->tm       = _tm;

	//
	// Дополнительные параметры записи в журнале
	//
	if ((_prev_term > 0) && (_term > 0))
	{
		vbuf_write_u64 (&brow, _prev_term);
		vbuf_write_u64 (&brow, _term);
	}

	//
	// Собственно данные записи
	//
	if (_len > 0)
		vbuf_append (&brow, _data, _len);

	//
	// Итоговый размер данных записи
	//
	_row_v14 (&brow)->len = vbuf_len (&brow) - sizeof (struct row_v14);

	//
	// Выводим запись в текстовом виде в буфер
	//
	print_row (_out, _row_v14 (&brow), NULL, _m);
}

/**
 * @brief Инициализация общего заголовка сообщения
 */
static void
raft_msg_header_init (struct raft_msg* _h, u64 _term)
{
	assert (_h);

	_h->version       = g_proto_version;
	_h->cfg_peers_crc = cfg_peers_crc ();
	_h->peer          = cfg_hostname_id ();
	_h->term          = _term;
}

/**
 * @brief Проверка RAFT-заголовка сообщения
 */
static bool
raft_msg_header_is_valid (struct raft_msg* _h)
{
	assert (_h);

	//
	// Проверяем версию сообщения
	//
	if (_h->version != g_proto_version)
	{
		say_warn ("%s: got version %"PRIu8" instead %"PRIu8, __func__, _h->version, g_proto_version);
		return false;
	}

	//
	// Проверку @a peer делаем только если совпадают конфигурации
	//
	// От жёсткой проверки совпадения конфигураций здесь я отказался, так как
	// @a peer используется довольно редко, а расхождение конфигураций может
	// быть вполне обычным событием, когда администраторы по кругу меняют
	// конфигурацию добавляя или удаляя инстансы
	//
	// Так что жёсткую проверку конфигурации делаем только там, где будет
	// использоваться @a peer
	//
	if (_h->cfg_peers_crc == cfg_peers_crc ())
	{
		//
		// Проверяем присланный идентификатор инстанса
		//
		if (!cfg_peer_name (_h->peer))
		{
			say_warn ("%s: can't find peer: %"PRIu8" in local configuration",
					  __func__, _h->peer);
			return false;
		}
	}

	return true;
}

/**
 * @brief Распаковать RAFT-ответ из сообщения @a iproto с полной проверкой
 *        его корректности
 */
static struct raft_msg_reply*
raft_msg_reply_get (struct iproto* _msg)
{
	if (!_msg)
		return NULL;

	//
	// Проверяем что размер ответа не меньше, чем минимально возможный (то
	// есть как минимум включает в себя код ответа)
	//
	if (_msg->data_len < (sizeof (struct iproto_retcode) - sizeof (struct iproto)))
	{
		say_warn ("%s: got reply with wrong size %"PRIu32" but must be greater "
				  "or equal to %"PRIu32, __func__, _msg->data_len,
				  (u32)(sizeof (struct iproto_retcode) - sizeof (struct iproto)));
		return NULL;
	}

	//
	// После проверки длины мы можем использовать поле ret_code
	//
	struct iproto_retcode* msg = (struct iproto_retcode*)_msg;

	//
	// Если в поле ret_code вернулся код ошибки
	//
	// В случае ошибки в блоке данных возвращается её текстовое описание. В
	// данном случае @a ret_code - это код ошибки протокола @a iproto, а не
	// результат выполнения запрошенной по протоколу RAFT операции, который
	// передаётся в поле @a raft_msg_reply::result!!!
	//
	if (msg->ret_code != ERR_CODE_OK)
	{
		//
		// Специальный случай для совместимости, когда инстанс не умеет
		// обрабатывать запросы RAFT_REQ_PREVOTE считаем что на этот запрос
		// он всегда отвечает положительно
		//
		// Так то мы всегда обновляем инстансы сразу для всего кластера,
		// но во избежании проблем реализуем режим совместимости
		//
		if ((msg->msg_code == RAFT_REQ_PREVOTE) && (msg->ret_code == ERR_CODE_UNSUPPORTED_COMMAND))
		{
			struct raft_msg_reply* reply = p0alloc (fiber->pool, sizeof (struct raft_msg_reply));
			reply->iproto_reply.msg_code      = msg->msg_code;
			reply->iproto_reply.shard_id_full = msg->shard_id_full;
			reply->iproto_reply.data_len      = sizeof (struct raft_msg_reply) - sizeof (struct iproto);
			reply->iproto_reply.sync          = msg->sync;
			reply->iproto_reply.ret_code      = ERR_CODE_OK;
			reply->header.version             = g_proto_version;
			reply->result                     = 1;
			msg = (struct iproto_retcode*)reply;
		}
		//
		// Стандартная реакция на ошибку
		//
		else
		{
			say_warn ("%s: error reply from peer [0x%x %s] %.*s", __func__,
					  msg->ret_code, errcode_desc (msg->ret_code),
					  (int)(msg->data_len - (u32)sizeof (msg->ret_code)),
					  msg->data);
			return NULL;
		}
	}

	//
	// Если получен корректный ответ, то его размер должен в точности
	// соответствовать размеру структуры @a raft_msg_reply
	//
	if (msg->data_len != (sizeof (struct raft_msg_reply) - sizeof (struct iproto)))
	{
		say_warn ("%s: got reply with wrong size %"PRIu32" instead %"PRIu32,
				  __func__, msg->data_len,
				  (u32)(sizeof (struct raft_msg_reply) - sizeof (struct iproto)));
		return NULL;
	}

	//
	// Корректность размеров проверена, можем получить нужный нам указатель
	//
	struct raft_msg_reply* reply = (struct raft_msg_reply*)msg;

	//
	// Проверяем согласованность ответа с нашим собственным состоянием
	//
	if (!raft_msg_header_is_valid (&reply->header))
		return NULL;

	//
	// Ответ полностью корректен, его можно вернуть
	//
	return reply;
}

/**
 * @brief Подождать ответы о выполнении запроса
 *
 * @param[in] _mbox список рассылки на котором ждём ответы
 * @param[in] _sid идентификатор шарда для которого ожидаем ответы
 * @param[in] _votes число уже имеющихся положительных ответов на момент вызова
 *                   данной функции
 * @param[in] _quorum минимально необходимое количество положительных ответов
 * @param[inout] _max_term максимальный выборный срок ответивших инстансов,
 *                         может быть NULL, если данный параметр не интересен
 *                         в точке вызова
 *
 * @return общее число положительно проголосовавших за запрос (включая
 *         начальное значение @a _votes)
 */
static int
raft_wait4replies (struct iproto_mbox* _mbox, u16 _sid, int _votes, int _quorum, u64* _max_term)
{
	assert (_mbox);
	assert (_sid < MAX_SHARDS);

	//
	// Итоговое время завершения ожидания ответов
	//
	ev_tstamp deadline = ev_now () + cfg.quorum_replies_timeout;

	//
	// Если задано время ожидания всех ответов
	//
	if (cfg.all_replies_timeout >= BACKEND_MINTIME)
	{
		//
		// Ждём ответы на все отправленные запросы заданное время. Если
		// ожидание было прервано, то завершаемся с нулевым количеством
		// голосов
		//
		if (iproto_mbox_wait (_mbox, 0, cfg.all_replies_timeout) < 0)
			return 0;
	}

	//
	// Начинаем проверку принятых ответов и набор кворума
	//
	// Продолжаем пока есть шанс дождаться каких-то ответов и кворум пока
	// не собран
	//
	// Проверять на возможное количество ответов (iproto_mbox_sent) нужно
	// обязательно, так как иначе при отсутствии кворума iproto_mbox_wait
	// будет всегда возвращать 1 без ухода в цикл обработки событий и,
	// соответственно, обновления ev_now. А поскольку ev_now не обновляется,
	// то проверка на исчерпание времени всегда будет отрицательна и снова
	// будет уход на wait. То есть возникнет бесконечный цикл со 100%
	// загрузкой CPU
	//
	do
	{
		//
		// Если на _mbox нет ни одного ответа, то придётся подождать, так
		// как либо вообще ни одного ответа не было принято либо кворум
		// пока не собран
		//
		if (mbox_count (_mbox) == 0)
		{
			//
			// Если время ожидания исчерпано
			//
			if ((deadline - ev_now ()) < BACKEND_MINTIME)
				break;

			//
			// Все ответы обрабатываем как только они получены, так как
			// здесь нам нужно как можно быстрее набрать кворум
			//
			if (iproto_mbox_wait (_mbox, 1, deadline - ev_now ()) < 0)
				return 0;
		}

		//
		// Обрабатываем все полученные ответы
		//
		while (mbox_count (_mbox) > 0)
		{
			//
			// Извлекаем очередной ответ и декодируем его
			//
			struct raft_msg_reply* reply = raft_msg_reply_get (iproto_mbox_get (_mbox));
			//
			// Если пришёл валидный ответ
			//
			if (reply && (!reply->header.cfg_peers_crc || (reply->header.cfg_peers_crc == cfg_peers_crc ())))
			{
				//
				// Если задано, то собираем максимальный выборный срок для всех
				// ответивших инстансов
				//
				if (_max_term && (*_max_term < reply->header.term))
					*_max_term = reply->header.term;

				//
				// Если инстанс положительно ответил на запрос, то увеличиваем
				// количество проголосовавших за результат
				//
				if (reply->result > 0)
				{
					++_votes;
				}
				else
				{
					if (reply->header.peer)
						say_warn ("%s: shard:%"PRIu16" got nonpositive answer %"PRIi8" from: %s",
								  __func__, _sid, reply->result, cfg_peer_name (reply->header.peer));
					else
						say_warn ("%s: shard:%"PRIu16" got nonpositive answer %"PRIi8" from: undef",
								  __func__, _sid, reply->result);
				}
			}
			else
			{
				say_warn ("%s: shard:%"PRIu16" got invalid reply: %p%s", __func__,
						  _sid, reply, reply ? " (none or mismatch cfg_peers_crc)" : "");
			}
		}
	}
	while ((_votes < _quorum) && (iproto_mbox_sent (_mbox) > 0));

	//
	// Возвращаем общее число положительно проголосовавших
	//
	return _votes;
}

/**
 * @brief Выполнить набор операций при удалении шарда с данного инстанса
 */
static void
raft_wlog_remove (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	//
	// Если работает журнал, то это значит, что мы получили команду удаления
	// шарда либо от клиента либо от другого инстанса и нам надо сбросить
	// @a scn шарда, разорвать журнал (для сохранения @a scn в заголовке) и
	// запросить сохранение снапшота, чтобы в дальнейшем не грузить лишний раз
	// удалённый шард в память
	//
	// Связано это с тем, что журнал запускается только после полной загрузки
	// локальных данных
	//
	if (rcvr_wlog ())
	{
		//
		// Сбрасываем @a scn для данного снапшота в 0 и разрываем журнал одним
		// пакетом
		//
		struct wlog_pack pack;
		[rcvr_wlog () pack_prepare:&pack];
		[rcvr_wlog () pack_append:&pack row:control_row (_sid, wlog_scn|TAG_TYPE_SYS,
														 0, NULL, fiber->pool) len:0 data:NULL];
		[rcvr_wlog () pack_append:&pack row:control_row (SHARD_ID_UNDEFINED,
														 wlog_cut|TAG_TYPE_SYS, 0,
														 NULL, fiber->pool) len:0 data:NULL];
		const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

		//
		// FIXME: если запись не успешна, то пока паникуем, так как я не придумал,
		//        что здесь лучше сделать. По сути невозможность выполнить системные
		//        команды означает полную неработоспособность системы
		//
		if (!reply || (reply->row_count != 2))
			panic ("%s: shard:%"PRIu16" can't reset scn and cut wlog", __func__, _sid);

		//
		// Если всё ок, то запрашиваем сохранение снапшота с задержкой, чтобы за
		// это время в новом файле журнала сохранились записи для всех активных
		// шардов (как минимум nop|TAG_XLOG, сгенерированные локально для тех
		// шардов, для которых данный инстанс является лидером, либо полученные
		// с лидеров шардов для тех шардов, для которых он лидером не является,
		// но в состав инстансов которых он входит)
		//
		if (!rcvr_snapshot_request ())
			say_warn ("%s: shard:%"PRIu16" can't requrest snapshot, check mode, shards "
					  "state and request it manually", __func__, _sid);
	}
}

/**
 * @brief Сохранить в журнале заданную запись с возможным присоединением
 *        к ней дополнительных данных
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - ошибка сохранения записи;
 *             * -1 - сохранение записи было прервано.
 *
 * В параметрах @a _cnt и @a _iov передаются <i>дополнительные</i> данные,
 * которые должны быть присоединены к записи. Помимо них в записи могут быть
 * свои собственные данные.
 */
static int
raft_wlog_row (const struct row_v14* _row, const struct iovec* _iov, int _cnt)
{
	assert (rcvr_wlog ());
	assert (_row);
	assert ((_cnt == 0) || _iov);

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];
	//
	// Присоединяем запись с данными к пакету
	//
	[rcvr_wlog () pack_append:&pack row:_row cnt:_cnt iov:_iov];

	//
	// Отправляем запись на сохранение и ждём ответа о результате или
	// прерывания
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->row_count == 0) ||
			((reply->row_count == 1) &&
			 (reply->scn == _row->scn) &&
			 (reply->ssn == _row->ssn)));

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief Получение указателя на RAFT-шард из сообщения с проверкой
 */
static Raft*
raft_getSelf (const struct iproto* _msg)
{
	assert (_msg);
	assert (!_msg->shard_id_translated);

	//
	// Проверяем наличие шарда с зданным идентификатором на инстансе
	//
	id<Shard> shard = rcvr_shard (_msg->shard_id);
	if (!shard)
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "no such shard:%"PRIu16,
						  _msg->shard_id);

	//
	// Проверяем, что это действительно RAFT-шард
	//
	// Для C++ легко меняется на dynamic_cast<Raft*>, поэтому оставляем эту
	// проверку здесь
	//
	if ([(id)shard class] != [Raft class])
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "is not a RAFT shard:%"PRIu16,
						  _msg->shard_id);

	return (Raft*)shard;
}

/**
 * @brief Преобразование сообщения к заданному типу
 */
#define MSG_CAST(_type, _msg) container_of ((_msg), _type, iproto)

/**
 * @name Флаги перезапуска инстанса в режиме фолловера
 */
/** @{*/
/**
 * @brief Перезапустить все соединения с другими инстансами
 */
#define RAFT_RESTART_CONNECTIONS  (1 << 0)

/**
 * @brief Полная остановка всех соединений и нитей
 */
#define RAFT_RESTART_NOTHING (0)
/**
 * @brief Полный перезапуск всех соединений и нитей
 */
#define RAFT_RESTART_ALL (RAFT_RESTART_CONNECTIONS)
/** @}*/

@implementation Raft
//
// Предварительные объявления некоторых функций
//
static Raft* raft_init_with_sop (Raft* _self, const struct ShardOp* _sop);
static void raft_apply (Raft* _self, u32 _flags, u64 _ssn, u16 _tag, u32 _len, const void* _data);
static void raft_as_follower (Raft* _self, u64 _term, int _restart);
static void raft_watch (va_list _ap);

/**
 * @brief Пользовательская функция для сбора статистики
 */
static void
raft_stat_cb (int _base, void* _data)
{
	Raft* self = _data;
	assert (self && (self->m_statbase == _base));

	if (!cfg.ignore_run_crc)
		stat_gauge_static (_base, RAFT_RUN_CRC_LAG, run_crc_lag (&self->m_run_crc_log));

	stat_gauge_static (_base, RAFT_LOG_SIZE, self->m_log_size);
}

/**
 * @brief Инициализация сообщения @a raft_msg_vote
 *
 * Два варианта команды:
 *     * RAFT_REQ_PREVOTE - голосование за необходимость перевыборов. Подробности
 *                          @see raft_prevote_cb;
 *     * RAFT_REQ_VOTE - собственно реализация голосования по алгоритму RAFT. При
 *                       запуске данное голосование обязательно так или иначе состоится
 *                       вне зависимости от ответа на предыдущий запрос. Это позволяет
 *                       выполнять принудительную передачу лидерства или голосование в
 *                       кластере, где работаю и инстансы поддерживающие RAFT_REQ_PREVOTE
 *                       и не поддерживающие его.
 */
static void
raft_msg_vote_init (Raft* _self, struct raft_msg_vote* _msg, bool _prevote)
{
	assert (_self && _msg);
	assert (!TAILQ_EMPTY (&_self->m_log));

	//
	// Очищаем память, чтобы у нас всегда было известно начальное состояние
	// сообщения
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// Инициализация заголовка @a iproto
	//
	_msg->iproto.msg_code = (_prevote) ? RAFT_REQ_PREVOTE : RAFT_REQ_VOTE;
	_msg->iproto.shard_id = _self->m_id;
	_msg->iproto.data_len = sizeof (*_msg) - sizeof (_msg->iproto);

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&_msg->header, _self->m_term);

	//
	// Заполняем данные для голосования по последней записи в логе, не важно,
	// подтверждённой или нет. Перед тем как станем лидером, попытаемся подтвердить
	// все неподтверждённые записи в нашем логе
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_queue);
	_msg->last_term = last_le->term;
	_msg->last_ssn  = last_le->ssn;
}

/**
 * @brief Инициализация заголовка сообщения @a raft_msg_append
 *
 * Заголовок инициализируется полностью без копирования данных сообщения.
 * Ожидается, что данные будут присоединены к сообщению как @a iovec.
 */
static void
raft_msg_append_init (Raft* _self, const struct log_entry* _le, struct raft_msg_append* _msg)
{
	assert (_self && _le && _msg);
	assert ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0);

	//
	// Очищаем память, чтобы у нас всегда было известно начальное состояние
	// сообщения
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// Инициализация заголовка @a iproto
	//
	// В качестве размера сообщения указываем только размер заголовка. Размер
	// сообщения будет скорректирован при отправке с учётом дополнительных
	// данных
	//
	_msg->iproto.msg_code = RAFT_REQ_APPEND;
	_msg->iproto.shard_id = _self->m_id;
	_msg->iproto.data_len = sizeof (*_msg) - sizeof (_msg->iproto);

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&_msg->header, _self->m_term);

	//
	// Данные сообщения за исключением собственно данных, они присоединяются
	// к сообщению как @a iovec
	//
	_msg->scn       = _le->scn;
	_msg->prev_term = _le->prev_term;
	_msg->ssn       = _le->ssn;
	_msg->term      = _le->term;
	_msg->tag       = _le->tag;
	_msg->tm        = _le->tm;
	_msg->len       = _le->len;
}

/**
 * @brief Отправить ответ на RAFT-запрос
 *
 * К неинициализированному шарду так же могут приходить запросы и он должен на
 * них корректно отвечать, а не валиться в корку на assert.
 *
 * @note Следует учитывать, что между вызовом raft_reply и возвратом из функции
 *       обработчика запроса, которая её вызвала, не должно быть передачи
 *       управления через yield, иначе ответ может быть искорёжен другими
 *       функциями, которые будут что-то писать в буфер отправки данных. Если
 *       всё же такой функционал требуется, то необходимо создавать ответ в
 *       отдельном буфере netmsg_head, а потом уже перед возвратом переносить
 *       его в исходный будет с помощью netmsg_concat. Как это реализовать можно
 *       посмотреть, например, в memcached.m:memcached_set_cb.
 */
static void
raft_reply (Raft* _self, struct net_wbuf* _wbuf, const struct iproto* _msg, i8 _result)
{
	assert (_self && _wbuf && _msg);

	//
	// Распределяем память под ответ в пуле @a netmsg_head. Она будет потом
	// удалена при освобождении связанной с ним памяти
	//
	struct raft_msg_reply* reply = net_wbuf_add_alloc (_wbuf, sizeof (struct raft_msg_reply));

	//
	// Инициализация заголовка iproto
	//
	// Длину указываем с учётом того, что поле ret_code входит в эту длину
	//
	// Поскольку это внутренний протокол, то идентификатор шарда никогда не
	// транслируется даже если задан параметр shards_translate для данного
	// шарда
	//
	reply->iproto_reply.msg_code            = _msg->msg_code;
	reply->iproto_reply.shard_id            = _msg->shard_id;
	reply->iproto_reply.shard_id_translated = 0;
	reply->iproto_reply.data_len            = sizeof (*reply) - sizeof (struct iproto);
	reply->iproto_reply.sync                = _msg->sync;
	//
	// iproto_retcode заголовок сообщения
	//
	reply->iproto_reply.ret_code = ERR_CODE_OK;

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&reply->header, _self->m_term);

	//
	// Собственно результат
	//
	reply->result = _result;
}

/**
 * @brief Необходимый кворум для подтверждения записи в зависимости от
 *        конфигурации
 */
static int
raft_quorum (Raft* _self)
{
	assert (_self);
	assert ((_self->m_mode == SHARD_MODE_POR) || (_self->m_mode == SHARD_MODE_RAFT));
	assert ((0 < _self->m_peers_count) && (_self->m_peers_count <= MAX_SHARD_PEERS));

	//
	// В режиме POR нам достаточно сохранить запись у себя
	//
	if (_self->m_mode == SHARD_MODE_POR)
		return 1;

	//
	// В остальных случаях запись должна быть сохранена на простом большинстве
	// инстансов шарда
	//
	return _self->m_peers_count/2 + 1;
}

#ifndef NDEBUG
/**
 * @brief Индекс заданного инстанса в текущей конфигурации шарда
 *
 * Если инстанс с заданным идентификатором не найден в текущей конфигурации, то
 * возвращаем -1.
 */
static int
raft_peer_idx (Raft* _self, u8 _peer)
{
	assert (_self);
	assert (_peer > 0);

	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		if (_self->m_peers[i] == _peer)
			return i;
	}

	return -1;
}
#endif

/**
 * @brief Обновить собственное смещение для голосования
 *
 * Относительным недостатком такого подхода является то, что часы на машинах
 * кластера должны быть достаточно точно синхронизированы. Но не сверхточно,
 * этого не требуется. Достаточно иметь расхождение в пределах секунды.
 * То, что обновляться время будет тоже не одновременно (из-за того, что
 * скорость дохода записей не синхронизирована) тоже не страшно, так как
 * отставание инстансов друг от друга не слишком велико (менее 0.5 секунды).
 *
 * В оригинальном RAFT данное смещение выбирается случайно, но это приводит
 * к периодическим повторным циклам перевыборов. В варианте жёсткого выбора
 * смещения такого не будет. Более того, в данном случае текущий лидер всегда
 * имеет преимущество при перевыборах, что в принципе не плохо при случайных
 * сбоях.
 *
 * Такой способ разбросать инстансы при перевыборах гарантирует, что они всегда
 * будут завершаться за один цикл. Например при дефолтном значении nop_hb_delay
 * и максимальном числе инстансов шарда временной зазор составит: 0.5*30/7 = 2.14
 * секунды, что более чем достаточно чтобы выиграть любые выборы (они обычно
 * завершаются в пределах секунды).
 *
 * Добавляем один мини-период (i + 1), смещая начало выборов относительно времени,
 * когда лидер начинает считаться отсутствующим для того, чтобы гарантировать,
 * что когда любой из инстансов начнёт перевыборы и перейдёт в фазу предварительного
 * голосования, то все инстансы будут считать, что лидер утрачен, если это
 * действительно так. Если этого не сделать, то бывший лидер может оказаться
 * в невыгодной ситуации, когда часть инстансов на запрос PREVOTE ответят
 * отрицательно из-за того, что по их мнению время отсутствия лидера ещё не
 * вышло (см. raft_prevote_cb).
 *
 * P.S. в настоящий момент лидер при PREVOTE всегда получает подтверждение
 *      вне зависимости от того, считают ли другие инстансы его живым или
 *      нет. Это нужно для быстрых перевыборов в случае потери лидерства
 *      из-за технических фризов, чтобы отличить их от реальных проблем со
 *      связью. Но детерминированность времени начала перевыборов всё равно
 *      удобна для того, чтобы гарантировать выборы за один цикл с
 *      предсказуемым порядком получения лидерства. Так что исправлять
 *      что-либо в данном месте я не стал.
 */
static void
raft_deadline_tail_update (Raft* _self)
{
	assert (_self);

	_self->m_deadline_tail = 0.0;
	if (_self->m_peers_count > 0)
	{
		int i = [_self peer_idx:cfg_hostname_id ()];
		if (i < 0)
			i = _self->m_peers_count;
		_self->m_deadline_tail = (0.5*cfg.nop_hb_delay/_self->m_peers_count)*(i + 1);
	}
}

/**
 * @brief Обновить время начала перевыборов при отсутствии лидера
 *
 * Это время обновляется при любой активности лидера/кандидата.
 */
static inline void
raft_deadline_update (Raft* _self)
{
	assert (_self);

	//
	// Новая временнАя отсечка до которой лидер должен прислать сообщение,
	// подтверждающее его активность для начала перевыборов ДАННЫМ инстансом
	//
	_self->m_deadline = ev_now () + leader_timeout () + _self->m_deadline_tail;
}

/**
 * @brief Чистка очереди записей для сохранения
 *
 * Выполняется аккуратно в обратном порядке.
 */
static void
raft_wlog_queue_cleanup (struct log_queue* _queue)
{
	struct log_entry* le  = NULL;
	struct log_entry* tmp = NULL;
	TAILQ_FOREACH_REVERSE_SAFE (le, _queue, log_queue, wlink, tmp)
	{
		//
		// Извлекаем очередную запись из очереди
		//
		TAILQ_REMOVE (_queue, le, wlink);
		bzero (&le->wlink, sizeof (le->wlink));

		//
		// Отмечаем, что завершился процесс сохранения записи на диск
		//
		le->flags &= ~LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS;

		//
		// Отмечаем неуспех сохранения записи в журнале, так как
		// сохранение ещё и не началось если запись находится в
		// очереди либо завершилось с ошибкой
		//
		le->flags |= LOG_ENTRY_FLAG_PERSIST_FAILED;

		//
		// Если запись кто-то ждёт не важно с каким флагом, то "возвращаем"
		// ошибку прерывая таким образом любое ожидание
		//
		log_entry_resume (le, LOG_ENTRY_FLAGS_ANY, (void*)false, true);

		//
		// Удаляем переданную нам ссылку на запись
		//
		log_entry_unref (le);
	}
}

/**
 * @brief Нить сохранения записей из очереди на диск
 */
static void
raft_wlog_queue_worker (va_list _ap)
{
	Raft* self = va_arg (_ap, Raft*);

	assert (rcvr_wlog ());
	assert (self);

	//
	// Крутимся пока fiber не будет прерван
	//
	while (!fiber_is_cancelled (fiber))
	{
		//
		// Если записей для сохранения в очереди нет, то повисаем на
		// ожидании пинка
		//
		if (TAILQ_EMPTY (&self->m_wlog_queue))
		{
			cond_wait (&self->m_wlog_queue_sync, 0);
			continue;
		}

		//
		// Внутренняя очередь для записей пакета чтобы потом можно было
		// расставить флаги и уведомить ожидающие нити
		//
		struct log_queue pack_queue = TAILQ_HEAD_INITIALIZER (pack_queue);

		//
		// Резервируем место для записи данных в журнал
		//
		struct wlog_pack pack;
		[rcvr_wlog () pack_prepare:&pack];

		//
		// Набираем из очереди очередной пакет записей с подсчётом их
		// количества
		//
		u32 row_count = 0;
		while (!TAILQ_EMPTY (&self->m_wlog_queue) && ((int)row_count < cfg.log_pack_limit))
		{
			//
			// Извлекаем очередную запись из очереди
			//
			struct log_entry* le = TAILQ_FIRST (&self->m_wlog_queue);
			TAILQ_REMOVE (&self->m_wlog_queue, le, wlink);
			bzero (&le->wlink, sizeof (le->wlink));

			//
			// И перекладываем её во внутреннюю очередь пакета
			//
			TAILQ_INSERT_TAIL (&pack_queue, le, wlink);
			++row_count;

			//
			// Создаём заголовок записи прямо на стеке, при помещении в пакет
			// он будет скопирован в буфер журнала
			//
			struct row_v14 row;
			bzero (&row, sizeof (row));
			row.shard_id = self->m_id;
			row.scn      = le->scn;
			row.ssn      = le->ssn;
			row.tag      = le->tag;
			row.tm       = le->tm;

			//
			// Данные записи
			//
			struct iovec iov[] =
				{
					{&le->prev_term, sizeof (le->prev_term)},
					{&le->term     , sizeof (le->term)     },
					{le->data      , le->len               }
				};

			//
			// Упаковываем запись в пакет. Если это была последняя запись,
			// которую можно было добавить в пакет, то завершаем цикл
			//
			if ([rcvr_wlog () pack_append:&pack row:&row cnt:nelem (iov) iov:iov] == 0)
				break;
		}

		//
		// Отправляем пакет на сохранение и ждём ответа о результате или
		// прерывания
		//
		const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

		//
		// Расставляем флаги для записей из очереди пакета, которые удалось
		// сохранить на диске и уведомляем ожидающие их нити
		//
		for (u32 i = 0; reply && (i < reply->row_count); ++i, --row_count)
		{
			//
			// Извлекаем очередную запись из очереди пакета
			//
			struct log_entry* le = TAILQ_FIRST (&pack_queue);
			TAILQ_REMOVE (&pack_queue, le, wlink);
			bzero (&le->wlink, sizeof (le->wlink));

			//
			// Отмечаем, что завершился процесс сохранения записи на диск
			//
			le->flags &= ~LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS;

			//
			// Отмечаем успех сохранения записи в журнале
			//
			le->flags |= LOG_ENTRY_FLAG_PERSIST;

			//
			// Если сохранение записи кто-то ждёт, то "возвращаем" результат
			//
			log_entry_resume (le, LOG_ENTRY_FLAG_WAIT_SUBMIT, (void*)true, false);

			//
			// Освобождаем переданную нам ссылку на запись
			//
			log_entry_unref (le);
		}

		say_debug ("%s: row_count = %"PRIu32" reply = %p reply->row_count = %"PRIu32,
				   __func__, row_count, reply, reply ? reply->row_count : UINT32_MAX);

		//
		// Если какие-то записи пакета сохранить не удалось, то это ошибка,
		// которая влияет на всю очередь
		//
		if (row_count > 0)
		{
			//
			// Чистим записи, которые у нас есть в очереди, так как их
			// сохранять не имеет смысла поскольку последовательность
			// всё равно нарушена
			//
			// Делаем это в начале чтобы сохранить обратный порядок
			// прихода уведомлений о неуспехе сохранения записей на
			// диске
			//
			raft_wlog_queue_cleanup (&self->m_wlog_queue);

			//
			// А теперь чистим оставшуюся внутреннюю очередь пакета
			//
			raft_wlog_queue_cleanup (&pack_queue);
		}
	}
}

/**
 * @brief Поместить запись в очередь сохранения на диске и запустить
 *        процесс
 */
static void
raft_wlog_queue_submit (Raft* _self, struct log_entry* _le)
{
	assert (_self);
	assert (_le);
	assert ((_le->flags&(LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS|LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_PERSIST_FAILED)) == 0);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);

	//
	// Отмечаем, что начался процесс сохранения записи на диск
	//
	// Флаг ставим сразу, так как процесс начинается как только запись
	// помещена в очередь даже если само сохранение начнётся позже
	//
	_le->flags |= LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS;

	//
	// Через очередь передаём дополнительную ссылку на запись
	//
	log_entry_ref (_le);

	//
	// Помещаем запись в очередь
	//
	TAILQ_INSERT_TAIL (&_self->m_wlog_queue, _le, wlink);

	//
	// Пинаем первый воркер в очереди
	//
	cond_signal (&_self->m_wlog_queue_sync, NULL);
}

/**
 * @brief Сохранение одной записи в журнал с ожиданием результата
 *
 * Данная функция используется, когда не запущено сохранение через очередь.
 * Это может быть в случаях либо если журнал синхронный либо при создании
 * шарда, когда шард ещё не запущен и очередь не работает.
 */
static void
raft_wlog_entry_submit (Raft* _self, struct log_entry* _le)
{
	assert (rcvr_wlog ());
	assert (_self);
	assert (_le);
	assert ((_le->flags&(LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS|LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_PERSIST_FAILED)) == 0);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);

	//
	// Отмечаем, что начался процесс сохранения записи на диск
	//
	_le->flags |= LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS;

	//
	// Инициализируем заголовок записи
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _le->scn;
	row.ssn      = _le->ssn;
	row.tag      = _le->tag;
	row.tm       = _le->tm;

	//
	// Дополнительные данные
	//
	struct iovec iov[] =
		{
			{&_le->prev_term, sizeof (_le->prev_term)},
			{&_le->term     , sizeof (_le->term)     },
			{_le->data      , _le->len               }
		};

	//
	// Сохраняем запись в журнале с ожиданием
	//
	struct log_entry_waiter waiter;
	log_entry_wait_init (&waiter, _le, LOG_ENTRY_FLAG_WAIT_SUBMIT, __func__, __LINE__);
	int r = raft_wlog_row (&row, iov, nelem (iov));
	log_entry_wait_done (&waiter, _le);

	//
	// Отмечаем, что завершился процесс сохранения записи на диск
	//
	_le->flags &= ~LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS;

	//
	// Анализируем результат и устанавливаем флаги
	//
	switch (r)
	{
		//
		// При ошибке сохранения записи
		//
		case 0:
			_le->flags |= LOG_ENTRY_FLAG_PERSIST_FAILED;
			break;

		//
		// При успехе сохранения записи
		//
		case 1:
			_le->flags |= LOG_ENTRY_FLAG_PERSIST;
			break;

		//
		// При прерывании сохранения записи ничего не ставим
		//
		default:
			break;
	}
}

/**
 * @brief Сохранить в журнале запись из лога
 *
 * @return Результат сохранения записи в журнале или результат запуска этого
 *         сохранения.
 *
 * Если запущен fiber сохранения данных в журнал, то всегда делаем сохранение
 * записи через очередь, так как само сохранение записи может быть отменено
 * только при ошибке или удалении шарда, но при этом ожидание сохранения
 * записи может быть прервано независимо от результатов сохранения записи.
 *
 * Параметр @a _wait указывает надо ли повисать на ожидании сохранения записи
 * в журнале или надо только запустить fiber сохранения и выйти для запуска
 * параллельных операций.
 */
static bool
raft_wlog_entry (Raft* _self, struct log_entry* _le, bool _wait)
{
	assert (_self);
	assert (_le);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);
	assert ((_le->flags&(LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_PERSIST_FAILED)) == 0);

	//
	// Если запись уже находится в процессе сохранения в журнале, то повисаем
	// на ожидании уже ранее запущенного сохранения (причём сама запись может
	// быть запущена и ожидаться другой нитью)
	//
	struct log_entry_waiter waiter = { .waiter = NULL };
	if (_le->flags&LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS)
	{
		//
		// Если ожидание результата сохранения записи в журнале не задано, то
		// сразу же выходим
		//
		if (!_wait)
			return true;

		//
		// Иначе настраиваемся на ожидание
		//
		log_entry_wait_init (&waiter, _le, LOG_ENTRY_FLAG_WAIT_SUBMIT,
							 __func__, __LINE__);
	}
	//
	// Если сохранение записи ещё не запущено
	//
	else
	{
		//
		// Если запущен fiber сохранения записей через очередь, то используем
		// его. Такой fiber запускается только если сохранение записей в журнал
		// требует ожидания
		//
		if (_self->m_wlog_queue_workers[0])
		{
			//
			// Настраиваемся на ожидание сохранения записи
			//
			if (_wait)
				log_entry_wait_init (&waiter, _le, LOG_ENTRY_FLAG_WAIT_SUBMIT,
									 __func__, __LINE__);

			//
			// Помещаем запись в очередь
			//
			// Поскольку при помещении в очередь записи сразу ставится флаг
			// LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS, то запись помещается в
			// очередь только один раз и роста числа ссылок не происходит
			//
			raft_wlog_queue_submit (_self, _le);
		}
		//
		// Иначе выполняем синхронное сохранение записи в рамках текущей нити
		//
		else
		{
			raft_wlog_entry_submit (_self, _le);
		}
	}

	//
	// Если было настроено ожидание сохранения записи
	//
	if (waiter.waiter)
	{
		//
		// Повисаем на ожидании
		//
		fiber_yield ();
		fiber_wake_cancel (fiber);

		//
		// Отключаемся от ожидания записи
		//
		log_entry_wait_done (&waiter, _le);
	}

	//
	// Возвращаем успех/неуспех сохранения записи на диск. Здесь
	// неуспехом будет и прерывание ожидания сохранения
	//
	if (_wait)
		return _le->flags&LOG_ENTRY_FLAG_PERSIST;

	//
	// Если ожидания не было, то возвращаем успех/неуспех постановки
	// записи в очередь на сохранение или сохранения (если использовался
	// raft_wlog_entry_submit, который всегда работает с ожиданием)
	//
	return _le->flags&(LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS|LOG_ENTRY_FLAG_PERSIST);
}

/**
 * @brief Сохранить в журнале коммит для заданной записи
 *
 * Данные записи пишет только лидер шарда, чтобы сохранить информацию
 * о записях, для которых он собрал кворум и которые должны быть применены
 * к состоянию шарда при загрузке данных с диска. Это позволяет полностью
 * восстановить состояние лидера после перезагрузки. Если данной записи не
 * будет, то шард восстановится в состоянии фолловера и будет участвовать
 * в торговле за лидерство вместо того, чтобы сразу стартовать как лидер.
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - ошибка сохранения записи;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_commit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _le);
	assert (!TAILQ_EMPTY (&_self->m_log));
	assert (TAILQ_EMPTY (&_le->waiters));
	assert (_le->flags&LOG_ENTRY_FLAG_PERSIST);
	assert (rcvr_wlog ());

	//
	// Инициализируем заголовок записи
	//
	// scn в данном случае нужен, чтобы данная запись корректно фильтровалась
	// загрузчиком журнала
	//
	// ssn данной записи не трогаем, оставляем его равным нулю, так как на этом
	// завязан расчёт накопленной контрольной суммы журнала по шарду, а данную
	// запись включать в этот расчёт мы не можем, так как она видна только лидеру
	// и не может быть учтена фолловерами
	//
	// Ну а в качестве данных коммита мы пишем _le->ssn, так как именно она
	// подтверждается данным коммитом
	//
	// Поскольку исходная запись уже сохранена (иначе нет смысла для неё писать
	// commit), то с порядком появления данной записи в журнале не заморачиваемся,
	// она гарантировано будет идти после подтверждаемой
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = TAILQ_LAST (&_self->m_log, log_queue)->scn;
	row.tag      = shard_commit|TAG_TYPE_XLOG;
	row.tm       = ev_now ();

	//
	// Дополнительные данные
	//
	struct iovec iov[] =
		{
			{&_le->ssn, sizeof (_le->ssn)},
		};

	//
	// Сохраняем запись о коммите в журнале
	//
	// Идёт как часть сохранения заданной записи и поэтому может быть
	// прервана как в результате ошибки сохранения записи на диск, так
	// и в результате прерывания обработки запроса, который сохраняет
	// исходную запись. Поэтому данный fiber вешается как waiter на _le
	//
	struct log_entry_waiter waiter;
	log_entry_wait_init (&waiter, _le, LOG_ENTRY_FLAG_WAIT_COMMIT, __func__, __LINE__);
	int r = raft_wlog_row (&row, iov, nelem (iov));
	log_entry_wait_done (&waiter, _le);

	return r;
}

/**
 * @brief Сохранить в журнале результат голосования данного инстанса
 *        шарда
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - ошибка сохранения записи;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_vote (Raft* _self, u64 _term, u8 _vote)
{
	assert (rcvr_wlog ());
	assert (_self);
	assert (!TAILQ_EMPTY (&_self->m_log));
	assert (_term > 0);
	assert (_vote > 0);

	//
	// Имя инстанса, за которого отдан наш голос
	//
	// Нам нужно сохранить именно имя, а не идентификатор, так как между
	// загрузками конфигурация может поменяться и идентификаторы изменятся
	//
	const char* vote = cfg_peer_name (_vote);
	assert (vote && (strlen (vote) < UINT8_MAX));
	u8 vote_len = (u8)strlen (vote) + 1;

	//
	// Инициализируем заголовок записи
	//
	// scn и ssn выставляются по тем же соображениям, что и для commit
	// записи
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = TAILQ_LAST (&_self->m_log, log_queue)->scn;
	row.tag      = shard_vote|TAG_TYPE_XLOG;
	row.tm       = ev_now ();

	//
	// Дополнительные данные
	//
	struct iovec iov[] =
		{
			{&_term     , sizeof (_term)   },
			{&vote_len  , sizeof (vote_len)},
			{(void*)vote, vote_len         }
		};

	//
	// Сохраняем запись о голосовании в журнале
	//
	// Данное сохранение не привязано ни к какой записи и может быть
	// прервано как часть нити, которая выполняет сохранение голоса
	//
	return raft_wlog_row (&row, iov, nelem (iov));
}

/**
 * @brief Пересчитать накопленную контрольную сумму и сохранить её в
 *        циклическом буфере шарда
 *
 * Записи, которые участвуют в расчёте контрольной суммы, должны быть ранее
 * закоммичены. @a ssn всех закоммиченных записей должны представлять собой
 * монотонно возрастающую последовательность с шагом 1 (за исключением первой
 * записи последовательности).
 */
static void
raft_run_crc_update (Raft* _self, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	assert (_self);
	assert ((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);
	assert ((_len > 0) && _data);
	assert ((_self->m_last_crc_ssn == 0) || (_self->m_last_crc_ssn + 1) == _ssn);

	//
	// Запоминаем новый _ssn
	//
	_self->m_last_crc_ssn = _ssn;

	//
	// Пересчитываем накопленную контрольную сумму с учётом новых данных
	//
	// Расчёт контрольной суммы выполняется по алгоритму НЕ совместимому
	// с предыдущей версией octopus. Разница заключается в том, что в
	// octopus3 при расчёте контрольных сумм не учитывается тэг tlv, что
	// отключает учёт транзакций со множественными изменениями, что характерно
	// для lua-скриптов. Для того, чтобы запустить octopus4 на данных octopus3,
	// при использовании lua-скриптов необходимо установить в ненулевое значение
	// параметр ignore_run_crc. После загрузки данных, переключения на octopus4
	// и сброса снапшота следует данный параметр переключить обратно в 0 и
	// перезагрузить конфигурацию. Рестарт инстанса не требуется
	//
	switch (_tag)
	{
		//
		// Команды журнала, которые не меняют контрольную сумму, так как не
		// меняют состояние шарда
		//
		case nop|TAG_TYPE_XLOG:
		case run_crc|TAG_TYPE_XLOG:
			break;

		//
		// Все остальные команды журнала, включая пользовательские тэги меняют
		// состояние шарда и поэтому учитываются в контрольной сумме
		//
		default:
			run_crc_calc (&_self->m_run_crc, _len, _data);
			break;
	}

	//
	// Сохраняем контрольную сумму в циклическом буфере для сверки
	//
	// Причём сохраняем её и для nop|TAG_WXLOG и для run_crc|TAG_XLOG, так
	// как хотя эти команды и не участвуют в расчёте контрольной суммы, но
	// для них (для их ssn) контрольные суммы на общих основаниях могут
	// сбрасываться в журнал (так как они являются его частью) и приходить
	// с других инстансов, в том числе и от предыдущих версий и нам надо
	// их корректно проверять
	//
	struct run_crc_entry entry = {.ssn = _ssn, .value = _self->m_run_crc};
	run_crc_record (&_self->m_run_crc_log, &entry);
}

/**
 * @brief Переустановить соединения с фолловерами
 */
static void
raft_reconnect (Raft* _self, bool _reconn)
{
	assert (_self);

	//
	// Новый пустой список соединений на стеке для скорости
	//
	net_egress_iproto* cpeers[nelem (_self->m_cpeers)] = {nil};

	//
	// Если задан реконнект, шард в режиме RAFT и находится в роли лидера
	// или кандидата, то открываем соединения со всеми своими фолловерами.
	//
	if (_reconn)
	{
		if ((_self->m_mode == SHARD_MODE_RAFT) && (_self->m_role != SHARD_ROLE_FOLLOWER))
		{
			//
			// Пересоединяемся со всеми инстансами в конфигурации кроме себя
			//
			for (int i = 0; i < _self->m_peers_count; ++i)
			{
				if (_self->m_peers[i] != cfg_hostname_id ())
					cpeers[i] = net_egress_iproto_connect (peer_addr (cfg_peer_name (_self->m_peers[i]), cfg.iproto_ptype));
			}
		}
	}

	//
	// Закрываем все текущие соединения
	//
	// Поскольку у нас реализован подсчёт ссылок для соединений, распределённых
	// в одном и том же контексте, и вместо открытия нового соединения мы получаем
	// дополнительную ссылку на уже имеющееся соединение если заданы те же
	// параметры, то здесь происходит отключение только тех соединений, которые
	// отсутствуют в новом списке. Остальные соединения не прерываются, просто
	// меняются их счётчики ссылок
	//
	// Проходим по всему списку соединений, чтобы гарантировать независимость
	// процедуры закрытия соединений от текущего числа инстансов шарда
	//
	for (int i = 0; i < nelem (_self->m_cpeers); ++i)
	{
		if (_self->m_cpeers[i])
			[_self->m_cpeers[i] release];
	}

	//
	// Запоминаем новый список соединений
	//
	memmove (_self->m_cpeers, cpeers, sizeof (cpeers));
}

/**
 * @brief Прервать fibers, ожидающие завершения операций над записями лога
 *
 * @param[in] _ssn запись, которая вызвала отмену операций. Отменяются все
 *                 записи после неё или все незакоммиченные записи если
 *                 @a _ssn равен 0
 *
 * Ситуация когда начинается откат не с начала пачки запросов, ожидающих
 * подтверждения, а с её середины связана с тем, что когда истекает таймаут
 * для всей пачки на сбор кворума (а он у всех вставших в одно и то же время
 * на ожидание одинаковый) порядок вызова по таймерам не гарантирован и
 * прерываться ожидающие нити могут начать в любом порядке. Поэтому аккуратно
 * отменяем только те нити, которые находятся до отменяемой по таймеру.
 * Остальные нити отменятся позже, когда им самим придёт отмена.
 *
 * К таким fibers относятся fibers обработки входящих запросов, fibers параллелизации
 * загрузки данных через ShardLocker и fiber сохранения контрольной суммы. Данные
 * fibers могут висеть как на ожидании сохранения записей в журнале, так и на
 * ожидании ответа от других инстансов при сборе кворума.
 */
static void
raft_waiters_break (Raft* _self, u64 _ssn)
{
	assert (_self);
	assert ((_ssn == 0) || (_ssn > _self->m_committed->ssn));

	//
	// Прерываем все нити, которые ждали завершения каких-либо операций над
	// записями в логе
	//
	// Параллельные нити у нас могут появиться на инстансе в любой роли, как
	// лидера, так и фолловера, так как при работе лидера в режиме RAFT он
	// будет отправлять из своих воркеров запросы к фолловерам параллельно
	// и на фолловерах эти запросы так же будут обрабатываться параллельно,
	// а при работе лидера в режиме POR данные сохраняются параллельно через
	// синхронизатор доступа к шарду ShardLocker
	//
	// Для того, чтобы объекты состояния на лидере могли отменять запущенные
	// операции в порядке, строго обратном их запуску необходимо, чтобы отмена
	// здесь так же выполнялась в обратном порядке
	//
	struct log_entry* le;
	struct log_entry* t;
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_queue, link, t)
	{
		//
		// Проходим только до закоммиченной записи, так как до неё никаких
		// нитей, ждущих завершения операция над записями, быть не должно
		//
		// Поскольку le->ssn не может быть равно 0, то специально _ssn на
		// ноль здесь не проверяем
		//
		if ((_ssn >= le->ssn) || (le->ssn <= _self->m_committed->ssn))
			break;

		//
		// Прерываем ждущие нити. Если нити ждали сохранения записи на диск или
		// кворума, то они сами вернут результат клиенту. Поэтому прерываем нити
		// с конца лога, чтобы возврат результатов выполнялся в порядке, обратном
		// добавлению записей в журнал и правильно откатывались сделанные изменения
		//
		// При этом прерывание делается в синхронном режиме, чтобы гарантировать
		// что после завершения данной процедуры все обработчики будут прерваны
		//
		// Здесь прерывание делаем именно с помощью fiber_resume (..., NULL), так
		// как завершаться нити или нет она должна решать сама
		//
		log_entry_resume (le, LOG_ENTRY_FLAGS_ANY, NULL, true);
	}
}

/**
 * @brief Запустить загрузку данных с лидера
 */
static void
raft_load_start (Raft* _self, u8 _peer)
{
	assert (_self);
	assert (_peer > 0);

	if (!rpool_set (_self->m_id, _peer, [_self scn]))
	{
		say_error ("%s: can't start loading from %s, check and reload config",
				   __func__, cfg_peer_name (_peer));
		_self->m_load_from = 0;
		return;
	}

	_self->m_load_from = rpool_load_from (_self->m_id);
	assert (_self->m_load_from == _peer);
}

/**
 * @brief Остановить загрузку данных с лидера
 */
static inline void
raft_load_stop (Raft* _self)
{
	assert (_self);

	rpool_set (_self->m_id, 0, UINT64_MAX);
	_self->m_load_from = rpool_load_from (_self->m_id);
	assert (_self->m_load_from == 0);
}

/**
 * @brief Остановить fiber наблюдения за лидером
 *
 * Может вызываться из любого fiber, в том числе из самого fiber наблюдения за
 * лидером.
 */
static void
raft_watch_stop (Raft* _self)
{
	assert (_self);

	//
	// Если ведётся наблюдение за лидером и оно ещё не завершено,
	// то останавливаем его
	//
	if (_self->m_watch && !fiber_is_cancelled (_self->m_watch))
		fiber_cancel (_self->m_watch);
}

/**
 * @brief Проверить, что шард инициализирован
 */
static bool
raft_is_inited (Raft* _self)
{
	assert (_self);

	return _self->m_executor && _self->m_committed && _self->m_applied && !TAILQ_EMPTY (&_self->m_log);
}

/**
 * @brief Должен ли данный шард находится локально на данном инстансе
 */
static inline bool
raft_is_local (Raft* _self)
{
	assert (_self);

	return sop_is_local_by_peers (_self->m_peers_count, _self->m_peers);
}

/**
 * @brief Проверить текущую конфигурацию шарда на валидность
 *
 * @warning Конфигурация проверяется именно на валидность, а не на локальность.
 *          Это две разные проверки!
 */
static bool
raft_is_valid (Raft* _self)
{
	assert (_self);

	//
	// Проверяем валидность всех идентификаторов инстансов и отсутствие
	// дубликатов
	//
	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		if (!_self->m_peers[i])
			return false;

		for (int j = 0; j < i; ++j)
		{
			if (_self->m_peers[j] == _self->m_peers[i])
				return false;
		}
	}

	//
	// С отключённым журналом можно запустить шард только если в его
	// конфигурации данный инстанс является единственным
	//
	if (_self->m_peers_count > 0)
	{
		//
		// Проверяем через MAX, чтобы застраховаться от отрицательных значений
		// wal_writer_inbox_size
		//
		if ((MAX (0, cfg.wal_writer_inbox_size) == 0) && (_self->m_peers_count > 1))
		{
			say_error ("%s: max shard instance count exceded: %"PRIu8"/%i", __func__, _self->m_peers_count, 1);
			return false;
		}
	}

	//
	// Конфигурация корректна
	//
	return true;
}

/**
 * @brief Перейти в новый выборный срок
 *
 * Данный метод может вызываться и с текущим выборным сроком. В этом случае
 * ничего делать не надо.
 */
static void
raft_set_term (Raft* _self, u64 _term)
{
	assert (_self);
	assert (_term > 0);

	//
	// Если задан новый выборный срок, то сбрасываем свой голос
	//
	if (_self->m_term < _term)
	{
		_self->m_vote = 0;
		_self->m_term = _term;
	}
}

/**
 * @brief Сменить свою роль на роль лидера текущего выборного цикла
 */
static void
raft_as_leader (Raft* _self)
{
	assert (_self);
	assert (raft_is_valid (_self) && raft_is_local (_self));
	assert (rcvr_mode () == RCVR_MODE_PRIMARY);
	assert (raft_peer_idx (_self, cfg_hostname_id ()) == 0);

	//
	// При переходе к роли лидера лог должен быть полностью сохранён и
	// подтверждён (применение всех записей не обязательно, так как
	// лидер обязан только гарантировать подтверждение записей, но не
	// их применение, которое может произойти позже)
	//
#ifndef NDEBUG
	assert (_self->m_committed == TAILQ_LAST (&_self->m_log, log_queue));
	{
		struct log_entry* le;
		TAILQ_FOREACH (le, &_self->m_log, link)
		{
			assert (TAILQ_EMPTY (&le->waiters) && ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0));
		}
	}
#endif

	//
	// Останавливаем загрузку данных с другого инстанса (к этому моменту
	// все данные с друго инстанса должны были быть уже загружены)
	//
	raft_load_stop (_self);

	//
	// Останавливаем наблюдение за лидером
	//
	raft_watch_stop (_self);

	//
	// Устанавливаем новую роль. Делаем это до реконнекта!
	//
	_self->m_role = SHARD_ROLE_LEADER;

	//
	// Переустанавливаем соединения с другими инстансами в соответствии с
	// новой ролью
	//
	raft_reconnect (_self, true);

	//
	// Закрываем прокси соединение с лидером, если оно было открыто
	//
	rcvr_leader_close (_self->m_id);

	//
	// Запрашиваем рассылку уведомлений о конфигурации для данного шарда
	//
	// При переключении режима RAFT -> POR нужно, чтобы данная рассылка
	// выполнялась с задержкой в 2*nop_submit_delay для того, чтобы
	// гарантировать появление в журнале подтверждающего NOP. Это обеспечит
	// применение конфигурации к фолловерам, которые даже скачав новую
	// конфигурацию останутся в режиме RAFT (поскольку конфигурация не
	// является самоподтверждаемой) пока не скачают подтверждающий
	// NOP. Лидер им в этом уже не поможет, так как уже перешёл в режим
	// POR и сохраняет записи только локально
	//
	// При переключении POR -> RAFT форсировать данную рассылку не
	// обязательно, так как там инстансы загрузят новую конфигурацию
	// самостоятельно и применят её к себе автоматически, поскольку
	// она является самоподтверждаемой. Однако и не повредит, поэтому
	// просто всегда её рассылаем
	//
	rcvr_notify_force_delayed (_self->m_id, MSG_PING, 2*cfg.nop_submit_delay);

	//
	// Сообщаем о том, что мы являемся лидером
	//
	say_info ("%s: shard:%"PRIu16" now I am a leader in term:%"PRIu64" with mode:%s",
			  __func__, _self->m_id, _self->m_term, shard_mode_a (_self->m_mode));
}

/**
 * @brief Сменить свою роль на роль кандидата заданного выборного цикла
 *
 * Это может сделать только fiber слежения за активностью лидера на фолловере.
 */
static void
raft_as_candidate (Raft* _self, u64 _term)
{
	assert (!fiber_is_cancelled (fiber));

	assert (_self);
	assert (rcvr_mode () == RCVR_MODE_PRIMARY);
	assert (raft_is_valid (_self) && raft_is_local (_self));
	assert (((_self->m_term <= _term) && (_self->m_role == SHARD_ROLE_FOLLOWER)) ||
			((_self->m_term <  _term) && (_self->m_role == SHARD_ROLE_CANDIDATE)));

	//
	// При переходе к роли кандидата все закоммиченные записи должны
	// быть применены к объекту состояния, а все fiber работы с логом
	// остановлены. Требовать полный коммит нельзя, так как кандидат
	// как раз и должен сначала весь лог закоммитить
	//
	assert (_self->m_applied == _self->m_committed);
#ifndef NDEBUG
	{
		struct log_entry* le;
		TAILQ_FOREACH (le, &_self->m_log, link)
		{
			assert (TAILQ_EMPTY (&le->waiters) && ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0));
		}
	}
#endif

	//
	// Останавливаем загрузку с другого лидера. Она может работать при
	// принудительном переключении фолловера в режиме POR в роль лидера
	//
	raft_load_stop (_self);

	//
	// Переходим в новый выборный срок (работу нити watch не останавливаем,
	// так как эта функция оттуда и вызывается)
	//
	raft_set_term (_self, _term);

	//
	// Устанавливаем новую роль. Делаем это до реконнекта!
	//
	_self->m_role = SHARD_ROLE_CANDIDATE;

	//
	// Переустанавливаем соединения с другими инстансами в соответствии с
	// новой ролью
	//
	raft_reconnect (_self, true);

	//
	// Закрываем прокси соединение с лидером, если оно было открыто
	//
	rcvr_leader_close (_self->m_id);

	//
	// Сообщаем о том, что мы являемся кандидатом
	//
	say_info ("%s: shard:%"PRIu16" now I am a candidate to leader in term:%"PRIu64" with mode:%s",
			  __func__, _self->m_id, _self->m_term, shard_mode_a (_self->m_mode));
}

/**
 * @brief Сменить свою роль на роль фолловера заданного выборного цикла
 *
 * Это единственная роль, которую можно выполнять не в нормальном режиме
 * работы или с невалидной конфигурацией. При это всё необходимое будет
 * корректно запущено.
 *
 * Данную функцию можно вызывать много раз подряд, все остановки и реконнекты
 * реализованы аккуратно и эффективно и повторно не срабатывают.
 */
static void
raft_as_follower (Raft* _self, u64 _term, int _restart)
{
	assert (_self);
	assert (_self->m_term <= _term);

	say_debug ("%s: shard:%"PRIu16", self->m_term:%"PRIu64" _term:%"PRIu64", _restart:%i",
			   __func__, _self->m_id, _self->m_term, _term, _restart);

	//
	// В режиме, отличном от NORMAL, все соединения всегда закрываются.
	// Загрузкой данных в шард занимается код в log_io_recovery
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		_restart = RAFT_RESTART_NOTHING;

	//
	// Запоминаем роль из которой выполняется переход к роли фолловера. Это
	// нужно, чтобы понимать следует ли останавливать обработчики входящих
	// запросов или нет (то есть произошла ли реальная смена роли или нет)
	//
	u8 from_role = _self->m_role;

	//
	// Устанавливаем новую роль. Нужно это сделать до того, как будут
	// останавливаться обработчики, чтобы они могли правильно отреагировать
	// на возможную потерю роли лидера
	//
	// Рассылку уведомления MSG_PING_NL не делаем, так как переход в режим
	// фолловера мог быть вызван вручную передачей лидерства и новый лидер
	// уже назначен
	//
	_self->m_role = SHARD_ROLE_FOLLOWER;

	//
	// Если переходим в новый выборный срок
	//
	if (_self->m_term < _term)
	{
		raft_set_term (_self, _term);

		//
		// При переходе в новый выборный срок останавливаем fiber наблюдения
		// за лидером, чтобы он полностью перезапустился (отменив таким
		// образом, если что, текущие перевыборы)
		//
		raft_watch_stop (_self);
	}

	//
	// Если конфигурация невалидна, то полностью останавливаем работу
	//
	if (!raft_is_valid (_self))
	{
		RAFT_APPLY_STATE (_self, 0, SHARD_STATE_INVALID);
		return;
	}

	//
	// Если задана остановка соединений или по конфигурации мы вдруг
	// оказались лидером, то останавливаем загрузку если она шла
	//
	if (((_restart&RAFT_RESTART_CONNECTIONS) == 0) || (_self->m_peers[0] == cfg_hostname_id ()))
	{
		if (_self->m_load_from != 0)
		{
			say_info ("%s: stop loading from: %s", __func__,
					  cfg_peer_name (_self->m_load_from));
			raft_load_stop (_self);
		}
	}
	//
	// В остальных случаях
	//
	else
	{
		//
		// Если загрузка не выполняется или выполняется, но не с того инстанса
		// и при этом инстанс находится в режиме POR, то запускаем загрузку с
		// лидера
		//
		// При перезагрузке конфигурации будут остановлены все загрузки для
		// всех шардов, однако m_load_from сброшен не будет, поэтому нужно
		// проверить, что загрузка идёт с нужного инстанса (и вообще идёт)
		//
		if ((_self->m_mode == SHARD_MODE_POR) && ((_self->m_load_from == 0) || (_self->m_load_from != rpool_load_from (_self->m_id))))
		{
			raft_load_start (_self, _self->m_peers[0]);
			say_info ("%s: start loading from: %s", __func__,
					  cfg_peer_name (_self->m_load_from));
		}

		//
		// ВНИМАНИЕ!!! В режиме RAFT при переходе к роли фолловера загрузка
		//             с лидера не останавливается, если она работала, но и
		//             не запускается, если её не было. Если загрузка была,
		//             то она будет остановлена только когда придёт запрос
		//             от лидера на добавление записи. Это нужно, чтобы
		//             гарантировать, что все записи будут загружены с лидера
		//             до прихода от него APPEND-запроса и фолловер так или
		//             иначе лидера догонит, если это в принципе возможно.
		//
		//             Если здесь загрузку остановить, то при каждом приходе
		//             wlog_cut загрузка будет останавливаться и возобновляться
		//             только при приходе APPEND-запроса. Таким образом у нас
		//             иногда загрузка зацикливается и фолловер никак не может
		//             догнать лидера
		//
	}

	//
	// Останавливаем соединения с фолловерами при необходимости
	//
	raft_reconnect (_self, _restart&RAFT_RESTART_CONNECTIONS);

	//
	// Если fiber слежения за лидером ещё не запущен или находится в процессе
	// остановки, то запускаем новый
	//
	if (!_self->m_watch || fiber_is_cancelled (_self->m_watch))
		fiber_create ("raft/watch", raft_watch, _self);

	//
	// Сообщаем в лог о том, что мы являемся фолловером только один раз
	// при смене роли
	//
	if (from_role != _self->m_role)
		say_info ("%s: shard:%"PRIu16" now I am a follower in term:%"PRIu64" with mode:%s",
				  __func__, _self->m_id, _self->m_term, shard_mode_a (_self->m_mode));
}

/**
 * @brief Создать пустую запись в логе
 *
 * Данная запись используется так же для контроля загрузки снапшота.
 */
static struct log_entry*
raft_log_entry_alloc_dummy (Raft* _self, u64 _prev_term, u64 _scn, u64 _term)
{
	assert (_self);
	assert (TAILQ_EMPTY (&_self->m_log));

	//
	// Создаём запись в условно-постоянной памяти, а не в пуле нити
	//
	// Пустышка всегда отражает ранее закоммиченное и сохранённое состояние шарда,
	// поэтому помимо флага LOG_ENTRY_DUMMY она имеет флаг LOG_ENTRY_PERSIST
	//
	struct log_entry* le = salloc (sizeof (struct log_entry));
	bzero (le, sizeof (*le));
	le->refs      = 1;
	le->flags     = LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_DUMMY;
	TAILQ_INIT (&le->waiters);
	le->scn       = _scn;
	le->prev_term = _prev_term;
	le->ssn       = _scn;
	le->term      = _term;
	le->tag       = TAG_TYPE_SNAP;

	say_debug3 ("%s: shard:%"PRIu16" create dummy log entry with prev "
				"term:%"PRIu64", scn/ssn:%"PRIu64", term:%"PRIu64, __func__,
				_self->m_id, le->prev_term, le->ssn, le->term);

	//
	// Время занесения записи в лог
	//
	_self->m_last_tm = ev_now ();

	//
	// Добавляем новую запись в лог. Установка данной записи в качестве
	// закоммиченной обеспечивается вызывающим кодом
	//
	TAILQ_INSERT_TAIL (&_self->m_log, le, link);
	++_self->m_log_size;

	//
	// Глобальная статистика
	//
	++g_raft_log_entries;
	++g_raft_log_entry_refs;

	return le;
}

/**
 * @brief Создать новую запись в логе с заданным состоянием и данными
 *
 * Мы не можем здесь полагаться на локальные данные, так как нам нужно как
 * создавать записи в логе на основе локальных данных (на лидере при получении
 * запроса от пользователя), так и на фолловере на основе данных, пришедших от
 * лидера. Поэтому мы передаём полный набор данных для создания записи только
 * контролируя, что они согласуются с имеющимися локальными данными.
 */
static struct log_entry*
raft_log_entry_alloc (Raft* _self, int _state, u64 _scn, u64 _prev_term, u64 _ssn,
					  u64 _term, u16 _tag, double _tm, u32 _len, const void* _data)
{
	assert (_self);
	assert (!TAILQ_EMPTY (&_self->m_log));
	assert ((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);
	assert ((_ssn > 0) && (_term > 0));
	assert (_scn <= _ssn);

	//
	// Последняя запись в журнале (не важно, сохранённая на диске и подтверждённая
	// кворумом или нет)
	//
#ifndef NDEBUG
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_queue);

	//
	// Проверяем связность лога
	//
	// Для перехода от снапшота к журналу scn новой записи может быть меньше чем
	// текущий scn, а для записей журнала не может
	//
	assert ((last_le->flags&LOG_ENTRY_FLAG_DUMMY) || ((last_le->tag&TAG_TYPE_XLOG) && (last_le->scn <= _scn)));
	assert (last_le->ssn == (_ssn - 1));
	assert (last_le->term == _prev_term);
#endif

	//
	// Создаём новую запись в условно-постоянной памяти, а не в пуле нити
	//
	struct log_entry* le = salloc (sizeof (struct log_entry) + _len);
	if (!le)
		iproto_raise (ERR_CODE_MEMORY_ISSUE,
						(salloc_error == ESALLOC_NOCACHE) ?
							"bad object size" : "can't allocate object");

	bzero (le, sizeof (*le));
	le->refs      = 1;
	le->flags     = _state;
	TAILQ_INIT (&le->waiters);
	le->scn       = _scn;
	le->prev_term = _prev_term;
	le->ssn       = _ssn;
	le->term      = _term;
	le->tag       = _tag;
	le->tm        = _tm;
	le->len       = _len;
	if (_len > 0)
		memcpy (le->data, _data, _len);
	say_debug3 ("%s: shard:%"PRIu16" create log entry with scn:%"PRIu64
				", prev term:%"PRIu64", ssn:%"PRIu64", term:%"PRIu64", tag:%s",
				__func__, _self->m_id, le->scn, le->prev_term, le->ssn, le->term,
				xlog_tag_to_a (le->tag, NULL));

	//
	// Время занесения записи в лог
	//
	_self->m_last_tm = ev_now ();

	//
	// Добавляем новую запись в лог
	//
	TAILQ_INSERT_TAIL (&_self->m_log, le, link);
	++_self->m_log_size;

	//
	// Глобальная статистика
	//
	++g_raft_log_entries;
	++g_raft_log_entry_refs;

	return le;
}

/**
 * @brief Сохранить запись из лога в памяти на диск
 *
 * @return Признак успешности сохранения записи в журнале или успешности
 *         запуска сохранения записи в журнал.
 */
static bool
raft_log_entry_persist (Raft* _self, struct log_entry* _le, bool _wait)
{
	assert (_self && _le);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);

	//
	// Если запись ранее уже была сохранена (например получена из локального
	// источника или это этап распространения лога кандидатом)
	//
	if (_le->flags&LOG_ENTRY_FLAG_PERSIST)
		return true;

	//
	// Если запись не была удачно сохранена, то сразу возвращаем false. Это
	// возможно в крайне маловероятном случае, когда ошибка записи возникла
	// уже после того, как мы начали распространять лог в режиме кандидата,
	// но ещё до того, как мы дошли до данной записи и повисли на ожидании
	// её сохранения. В этом случае кандидат должен отказаться от роли лидера,
	// так как торговался на неверном логе
	//
	if (_le->flags&LOG_ENTRY_FLAG_PERSIST_FAILED)
		return false;

	//
	// Сохраняем запись в журнале. В случае, если запись на этот момент уже
	// сохраняется в журнале, но ещё не сохранена, то здесь мы подвиснем на
	// ожидании завершения ранее запущенного сохранения
	//
	return raft_wlog_entry (_self, _le, _wait);
}

/**
 * @name Для лучшего понимания что именно ожидается в точке вызова функции
 *       raft_log_entry_remove определяем макро-константы
 */
/** @{*/
#define LOG_ENTRY_TAIL (false)
#define LOG_ENTRY_HEAD (true)
/** @}*/

/**
 * @brief Удалить запись из головы или хвоста лога
 *
 * param[in] _head показывает из начала или из хвоста лога будет удаляться
 *                 запись. Используется только для контроля, поэтому для
 *                 сборки без ассертов используем макро _unused_
 */
static void
raft_log_entry_remove (Raft *_self, struct log_entry *_le, bool _head _unused_)
{
	assert (_self);
	assert (_self->m_log_size > 0);
	assert (( _head && (_le == TAILQ_FIRST (&_self->m_log))) ||
			(!_head && (_le == TAILQ_LAST  (&_self->m_log, log_queue))));

	//
	// Собственно удаляем запись из лога и из памяти
	//
	TAILQ_REMOVE (&_self->m_log, _le, link);
	bzero (&_le->link, sizeof (_le->link));
	--_self->m_log_size;

	log_entry_unref (_le);
}

/**
 * @brief "Обрезать" хвост лога в памяти вместе с заданной записью
 */
static void
raft_log_truncate (Raft* _self, u64 _needle)
{
	assert (_self);
	assert (_needle > 0);

	//
	// FIXME: отдадочный вывод. Для удаления
	//
	say_debug3 ("%s: shard:%"PRIu16" ssn:%"PRIu64, __func__, _self->m_id, _needle);

	struct log_entry* le;
	struct log_entry* t;

	//
	// Первый проход по списку записей с отменой нитей, ожидающих завершения
	// операций над записями начиная с последней и до заданной
	//
	// При первом проходе удаление не делаем, так как прерванные нити могут
	// сами удалять записи из лога в зависимости от локальных условий
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_queue, link, t)
	{
		//
		// Останавливаемся, как только ушли за удаляемую запись
		//
		if (le->ssn < _needle)
			break;

		//
		// Закоммиченные записи не могут быть удалены
		//
		assert (_self->m_committed->ssn < le->ssn);

		//
		// Прерываем нити, ждущие сохранения записи в журнал или получения
		// кворума
		//
		// Здесь прерывание делаем именно с помощью fiber_resume (..., NULL),
		// так как завершаться нити или нет она должна решать сама
		//
		log_entry_resume (le, LOG_ENTRY_FLAGS_ANY, NULL, true);

		//
		// Здесь запись уже никто не может держать
		//
		assert (TAILQ_EMPTY (&le->waiters));
	}

	//
	// Здесь записи начиная от заданной больше ничего не должно "держать",
	// поэтому их можно удалять из лога. Удаляем с конца, чтобы обеспечить
	// контроль за порядком удаления
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_queue, link, t)
	{
		//
		// Останавливаемся, как только ушли за удаляемую запись
		//
		if (le->ssn < _needle)
			break;

		//
		// Здесь запись не должен держать никакой ожидающий fiber
		//
		assert (TAILQ_EMPTY (&le->waiters));

		//
		// Выводим сообщение об удалении в лог
		//
		say_warn ("%s: shard:%"PRIu16" remove log entry with ssn:%"PRIu64,
				  __func__, _self->m_id, le->ssn);

		//
		// Удаляем запись из хвоста лога
		//
		raft_log_entry_remove (_self, le, LOG_ENTRY_TAIL);
	}
}

/**
 * @brief Применить запись к шарду
 */
static void
raft_log_entry_apply (Raft* _self, struct log_entry* _le)
{
	assert (_self && _le);
	//
	// Все записи должны применяться строго последовательно и только
	// один раз
	//
	assert (_self->m_applied->term == _le->prev_term);
	assert ((_self->m_applied->ssn + 1) == _le->ssn);
	//
	// Применяемая запись находится либо до либо совпадает с закоммиченной
	//
	assert (_le->ssn <= _self->m_committed->ssn);

	//
	// Если задано, то применяем запись к шарду (в этой точке окончательно
	// и необратимо будет изменено состояние шарда в соответствии с командой)
	// и пересчитана накопленная контрольная сумма
	//
	if (_le->flags&LOG_ENTRY_FLAG_AUTO_APPLY)
		raft_apply (_self, _le->flags, _le->ssn, _le->tag, _le->len, _le->data);

	//
	// Статистика по задержке между созданием записи и её применением к шарду
	// в миллисекундах
	//
	if (_self->m_statbase > -1)
	{
		if (_le->tag != (nop|TAG_TYPE_XLOG))
			stat_aggregate_static (_self->m_statbase, RAFT_APPLY_LAG, 1000.0*(ev_now () - _le->tm));
		stat_aggregate_static (_self->m_statbase, RAFT_APPLY_LAG_ALL, 1000.0*(ev_now () - _le->tm));
	}

	//
	// Сдвигаем указатель применённых записей лога
	//
	_self->m_applied = _le;
	//
	// И фиксируем время данного события
	//
	_self->m_applied_tm = ev_now ();
}

/**
 * @brief Попытаться применить все записи до закоммиченной
 *
 * Записи будут применяться до тех пор, пока не будут применены все записи
 * до заданного @a _ssn или не будет обнаружен запуск длительной операции.
 * В в случае обнаружения запуска длительной операции процесс применения
 * записей будет прерван и управление возвращено вызывающей процедуре.
 */
static void
raft_log_apply_to (Raft* _self)
{
	assert (_self);
	assert (_self->m_applied);
	assert (_self->m_committed);

	//
	// Идём по всему списку записей, начиная от следующей за последней
	// применённой и до закоммиченной включительно. Таким образом все
	// записи мы применяем только один
	//
	// Если в процессе применения была запущена длительная операция, то
	// процесс пприменения прерывается, так как сначала объект состояния
	// должен завершить выполнения операции
	//
	for (struct log_entry* le = TAILQ_NEXT (_self->m_applied, link);
		 le && (le->ssn <= _self->m_committed->ssn) && ([_self->m_executor opstate] == 0);
		 le = TAILQ_NEXT (le, link))
	{
		//
		// Все применяемые записи должны быть сохранены в журнале и не могут
		// быть заглушкой (поскольку заглушка всегда "применена")
		//
		assert ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);
		assert ((le->flags&LOG_ENTRY_FLAG_DUMMY) == 0);

		//
		// Здесь у записи не должно быть ждущих нитей
		//
		assert (TAILQ_EMPTY (&le->waiters));

		//
		// Применяем запись к шарду и сдвигаем указатель на последнюю
		// применённую запись
		//
		raft_log_entry_apply (_self, le);
	}

	//
	// Удаляем все применённые записи из памяти кроме последней, они
	// больше не понадобятся
	//
	struct log_entry* le;
	struct log_entry* t;
	TAILQ_FOREACH_SAFE (le, &_self->m_log, link, t)
	{
		//
		// Заканчиваем, как только добрались до последней применённой записи.
		// Её саму оставляем в логе для того, чтобы с неё начинать следующую
		// итерацию
		//
		if (le == _self->m_applied)
			break;

		//
		// Удаляем только применённые записи
		//
		assert (le->ssn < _self->m_applied->ssn);

		//
		// Здесь у записи не должно быть ждущих нитей
		//
		assert (TAILQ_EMPTY (&le->waiters));

		//
		// Удаляем запись с головы лога
		//
		raft_log_entry_remove (_self, le, LOG_ENTRY_HEAD);
	}
}

/**
 * @brief Установить запись как закоммиченную
 */
static void
raft_log_entry_commit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _le);
	assert (_self->m_committed);
	//
	// Все записи должны подтверждаться строго последовательно и только
	// один раз
	//
	assert (_self->m_committed->term == _le->prev_term);
	assert ((_self->m_committed->ssn + 1) == _le->ssn);

	//
	// Статистика по задержке между созданием записи и запуском её применения
	// к шарду в миллисекундах
	//
	if (_self->m_statbase > -1)
	{
		if (_le->tag != (nop|TAG_TYPE_XLOG))
			stat_aggregate_static (_self->m_statbase, RAFT_COMMIT_LAG, 1000.0*(ev_now () - _le->tm));
		stat_aggregate_static (_self->m_statbase, RAFT_COMMIT_LAG_ALL, 1000.0*(ev_now () - _le->tm));
	}

	//
	// Сдвигаем указатель закоммиченных записей лога
	//
	_self->m_committed = _le;
	//
	// И фиксируем время данного события
	//
	_self->m_committed_tm = ev_now ();
}

/**
 * @brief Закоммитить все записи до заданного @a _ssn
 *
 * Записи будут коммититься до тех пор, пока не будут закоммичены все записи
 * до заданного @a _ssn.
 *
 * Для всех закоммиченных записей, для которых обнаружены ожидающие нити, эти
 * нити будут прерваны. Поскольку перед прерыванием запись подтверждается, то
 * их эти нити могут обнаружить этот факт и соответствующим образом его
 * обработать.
 *
 * После коммита записей будет выполнена попытка применить все закоммиченные
 * записи к шарду, как новые, так и те, что остались в очереди не применёнными.
 */
static void
raft_log_commit_to (Raft* _self, u64 _ssn)
{
	assert (_self);
	assert (_ssn > 0);

	//
	// Идём по всему списку записей, начиная от следующей за последней
	// закоммиченной. Таким образом все записи мы подтверждаем только один
	// раз, даже если нам повторно приходит один и тот же _ssn
	//
	for (struct log_entry* le = TAILQ_NEXT (_self->m_committed, link);
		 le && (le->ssn <= _ssn);
		 le = TAILQ_NEXT (le, link))
	{
		//
		// Все подтверждаемые записи должны быть сохранены в журнале и не могут
		// быть заглушкой (поскольку заглушка всегда "закоммичена")
		//
		assert ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);
		assert ((le->flags&LOG_ENTRY_FLAG_DUMMY) == 0);

		//
		// Маркируем запись лога как закоммиченную
		//
		raft_log_entry_commit (_self, le);

		//
		// Если запись находится в ожидании завершения какой-либо операции
		//
		// Воможность для следующей записи собрать кворум раньше, чем для
		// предыдущей записи есть, так как у нас кворум собирается с таймаутами
		// и может оказаться так, что одна из последующих записей не была
		// поставлена на ожидание прихода сообщений от фолловеров и в итоге
		// получа подтверждение раньше, чем предыдущие записи, которые зависли
		// на ожидании. Это подтверждается тем, что если выставить
		// all_replies_timeout в 0, чтобы отключить данную задержку, то такие
		// прерывания пропадают
		//
		// Здесь сначала будет передано управление ожидающей нити, а уже затем
		// вернётся сюда обратно, поэтому маркируем запись как закоммиченную
		// до передачи управления ждущей нити, так как она должна в этом случае
		// просто вернуть соответствующий результат вызывающему коду и больше
		// ничего не делать
		//
		// Очень важно, чтобы все записи подтверждались строго в порядке
		// постановки записей в лог, чтобы гарантировать правильный порядок
		// их применения к объекту состояния
		//
		// Здесь прерывание делаем именно с помощью fiber_resume (..., NULL),
		// так как завершаться нити или нет она должна решать сама
		//
		// FIXME: а что если сейчас ждёт запись процесс recover_row, он
		//        обломается?
		//
		log_entry_resume (le, LOG_ENTRY_FLAGS_ANY, NULL, false);

		//
		// Больше fiber никто не должен ждать
		//
		assert (TAILQ_EMPTY (&le->waiters));
	}

	//
	// Всё, что задано закоммичено. Пытаемся применить закоммиченные записи
	// к шарду и почистить лог
	//
	raft_log_apply_to (_self);
}

/**
 * @brief Применить запись к состоянию шарда
 *
 * @param[in] _ssn серийный номер записи. Если данный параметр равен 0, то
 *                 запись не учитывается при расчёте контрольной суммы
 *
 * Для обнаружения завершения загрузки реагируем на смену состояния шарда,
 * записи wlog_cut|TAG_SYS сюда не доходят.
 *
 * Данный метод вызывается при коммите записи, а так же при загрузке записей
 * с помощью метода recover_row (если это служебные записи) и при смене состояния
 * шарда.
 *
 * При выполнении длительных операций коммиты записей и обработка записей через
 * recover_row приостанавливаются на всё время выполнения операции, при этом
 * в случае режима RAFT получение записей от лидера не блокируется и внутренний
 * лог продолжает накапливать записи, что позволяет не выключать инстанс из
 * работы в составе шарда.
 *
 * Однако изменения статуса шарда могут приходить и параллельно выполнению
 * длительных операций и объект состояния может на них реагировать в том числе
 * и досрочным прерыванием длительной операции (например при переходе шарда в
 * невалидное состояние).
 */
static void
raft_apply (Raft* _self, u32 _flags, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	assert (_self);
	//
	// Применять к шарду можно только управляющие или ранее сохранённые записи
	//
	assert (((_tag&TAG_TYPE_MASK) == TAG_TYPE_SYS) || ((_flags&LOG_ENTRY_FLAG_PERSIST) != 0));
	//
	// Для всех команд кроме команд инициализации шарда и смены он должен быть
	// уже инициализирован
	//
	assert (raft_is_inited (_self) ||
			(_tag == (shard_create|TAG_TYPE_SNAP)) ||
			(_tag == (shard_create|TAG_TYPE_XLOG)));

	//
	// Текущее состояние шарда
	//
	i8 state = SHARD_STATE_INITIAL;
	if (_self->m_executor)
		state = [_self->m_executor state];

	//
	// Если шард находится в невалидном состоянии, то ничего не делаем
	//
	if (shard_state_invalid (state))
		return;

	//
	// Источник записи
	//
	u8 source = (_flags&LOG_ENTRY_FLAG_SOURCE_LOCAL) ? SHARD_ROW_LOCAL : SHARD_ROW_REMOTE;

	//
	// В зависимости от команды
	//
	switch (_tag)
	{
		//
		// Записи о создании шарда выполняют его начальную инициализацию. Они
		// должны быть самыми первыми записями, загружаемыми в шард всегда через
		// метод recovery_row:source:, даже при создании шарда локально
		//
		case shard_create|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_XLOG:
		{
			@try
			{
				//
				// Проверяем валидность заданной конфигурации
				//
				struct ShardOp* sop = sop_validate (_len, _data, 0);
				if (!sop)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "invalid sop");
				//
				// Конфигурация для создания шарда должна быть в независимом
				// формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)",
									  sop->peers_crc);

				//
				// Загружаем конфигурацию в шард и больше ничего не делаем.
				// Остальное будет сделано при получении wlog_cut|TAG_SYS
				// сообщения и переводе шарда в валидное состояние
				//
				raft_init_with_sop (_self, sop);
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
		}

		//
		// Устанавливаем новую конфигурацию шарда
		//
		case shard_alter|TAG_TYPE_XLOG:
		{
			@try
			{
				//
				// Проверяем валидность заданной конфигурации
				//
				struct ShardOp* sop = sop_validate (_len, _data, 0);
				if (!sop)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "invalid sop");
				//
				// Данная конфигурация должна быть в независимом формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)", sop->peers_crc);
				//
				// Сохранённые в конфигурации prev_term и term не проверяем, так
				// как к моменту её применения лог уже мог измениться и вычислять
				// запись, на базе которой была создана конфигурация слишком сложно,
				// да и бессмысленно, корректность лога в данном месте проверяется
				// другими методами
				//

				//
				// Проверяем на корректность имя модуля
				//
				if (strcasecmp (sop_module (sop), [_self->m_executor module]->name) != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong module name %s", sop_module (sop));

				//
				// Сверка контрольных сумм
				//
				if (!cfg.ignore_run_crc)
				{
					//
					// Сверяем контрольную сумму не с текущей контрольной суммой
					// шарда, а с суммой последней подтверждённой записи на момент
					// создания записи о конфигурации
					//
					run_crc_verify (&_self->m_run_crc_log, _self->m_id, sop->scn, sop->run_crc, 0);

					//
					// При обнаружении несовпадения накопленных контрольных сумм
					// устанавливаем соответствующее состояние шарда (делаем это через
					// рекурсивный вызов, чтобы можно было прописать так же и реакцию
					// самого шарда, если понадобится)
					//
					if (_self->m_run_crc_log.mismatch)
						RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID_RUN_CRC);
				}

				//
				// Загружаем конфигурацию в шард
				//
				_self->m_mode        = sop->mode;
				_self->m_sterm       = sop->sterm;
				_self->m_peers_count = sop_peers_count (sop);
				if (_self->m_peers_count > MAX_SHARD_PEERS)
					panic ("%s: shard:%"PRIu16" peer count of sop:%i exceeded limit: %i",
							__func__, _self->m_id, _self->m_peers_count, MAX_SHARD_PEERS);

				//
				// Здесь не обязательно все инстансы будут соответствовать нашей
				// локальной конфигурации и корректно преобразовываться в
				// идентификаторы. Это нормально, так как мы можем грузить
				// устаревшие конфигурации шарда. Итоговая проверка валидности
				// конфигурации будет сделана позже, при переходе в новый статус
				//
				memset (_self->m_peers, 0, sizeof (_self->m_peers));
				{
					struct vbuf peers;
					vbuf_ro (&peers, sop_peers (sop), sop_peers_size (sop));
					for (int i = 0; i < _self->m_peers_count; ++i)
						_self->m_peers[i] = cfg_peer_id (vbuf_read_u8cstring (&peers));
				}

				//
				// Вычисляем собственное смещение для голосования
				//
				raft_deadline_tail_update (_self);
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			//
			// Если мы находимся в валидном режиме, то сразу применяем конфигурацию,
			// иначе откладываем примерение конфигурации до перехода в валидный
			// режим
			//
			if (state == SHARD_STATE_VALID_D)
			{
				RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_VALID);
			}
			break;
		}

		//
		// Данные снапшота, сохранённые в журнале
		//
		case snap_data|TAG_TYPE_XLOG:
		{
			@try
			{
				//
				// Данные записи
				//
				struct vbuf sdata;
				vbuf_ro (&sdata, _data, _len);

				//
				// Тэг внутренней записи
				//
				u16 tag = vbuf_read_u16 (&sdata);

				//
				// Запускаем применение извлечённых из записи данных к состоянию
				// шарда. Эти данные в расчёте контрольной суммы участия не
				// принимают, так как здесь @ _ssn равен 0
				//
				raft_apply (_self, _flags, _ssn, tag, vbuf_len (&sdata), sdata.ptr);
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
		}

		//
		// Изменение состояния шарда
		//
		case shard_state|TAG_TYPE_SYS:
		{
			assert (_len == sizeof (i8));

			//
			// Перед переводом шарда в валидное состояние из режима загрузки
			// нужно проверить, кто является текущим лидером конфигурации и
			// если не тот, с кого идёт загрузка, то её нужно продолжить с
			// нового лидера пока конфигурация не придёт в такое состояние,
			// что новые данные просто не от куда получить
			//
			// Все самостоятельные решения шард может принимать только в
			// нормальном режиме работы инстанса. В других режимах им
			// управляют извне
			//
			if ((rcvr_mode () == RCVR_MODE_PRIMARY) && (_self->m_load_from != 0))
			{
				if ((*(i8*)_data == SHARD_STATE_VALID_D) && (source == SHARD_ROW_REMOTE))
				{
					if ((_self->m_peers_count > 0) && (_self->m_peers[0] != 0) &&
						(_self->m_peers[0] != _self->m_load_from) &&
						(_self->m_peers[0] != cfg_hostname_id ()))
					{
						raft_load_start (_self, _self->m_peers[0]);
						break;
					}
				}
			}

			//
			// Передаём новое состояние объекту управления состоянием шарда
			// в любом случае. Делаем это до последующего анализа, поскольку
			// шард может как поменять состояние на валидное, так и не поменять
			// или поменять на какое-нибудь другое
			//
			@try
			{
				[_self->m_executor apply:_tag len:_len data:_data source:source];
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			//
			// Новое состояние шарда. Шард не обязательно должен перейти в
			// заданное состояние, поэтому после отправки команды запрашиваем
			// состояние объекта и обрабатываем его
			//
			state = [_self->m_executor state];
			switch (state)
			{
				//
				// Если шард поменял состояние на валидное
				//
				case SHARD_STATE_VALID_D:
					//
					// Если конфигурация невалидна, то полностью закукливаемся,
					// но при этом шард не удаляем. Пусть админы разбираются
					// и, если что, удаляют самостоятельно
					//
					if (!raft_is_valid (_self))
					{
						RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID);
						return;
					}

					//
					// Если данный инстанс не присутствует в конфигурации шарда,
					// то останавливаем шард и удаляем его из журнала и памяти
					//
					if (!raft_is_local (_self))
					{
						[_self remove];
						return;
					}

					//
					// Предыдущая роль инстанса
					//
					u8 from_role = _self->m_role;

					//
					// Данный инстанс является лидером шарда, если:
					//     1) инстанс работает в нормальном режиме;
					//     2) выборный срок создания конфигурации равен текущему
					//        выборному сроку инстанса (конфигурация не устарела)
					//     3) данный инстанс либо ни за кого не голосовал (может
					//        быть при загрузке инстанса из локальных данных при
					//        старте) либо проголосовал сам за себя (в процессе
					//        выборов)
					//     4) лог шарда на инстансе до конца закоммичен
					//     5) данный инстанс является лидером конфигурации
					//
					bool is_a_leader = (rcvr_mode () == RCVR_MODE_PRIMARY) &&
									   (_self->m_sterm == _self->m_term) &&
									   ((_self->m_vote == 0) || (_self->m_vote == cfg_hostname_id ())) &&
									   (_self->m_committed == TAILQ_LAST (&_self->m_log, log_queue)) &&
									   (_self->m_peers[0] == cfg_hostname_id ());

					//
					// Запускаем инстанс либо в роли лидера либо в роли фолловера
					// в текущем выборном цикле
					//
					if (is_a_leader)
						raft_as_leader (_self);
					else
						raft_as_follower (_self, _self->m_term, RAFT_RESTART_ALL);

					//
					// Если инстанс сменил роль, то ещё раз вызываем объект состояния
					// уже с новым статусом, чтобы он учёл уже смену роли инстансом
					// если это ему необходимо (например Box в этом случае может
					// выполнить создание начальных таблиц и индексов из конфига)
					//
					if (from_role != _self->m_role)
					{
						@try
						{
							[_self->m_executor apply:_tag len:sizeof (state) data:&state source:source];
						}
						RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
					}
					break;

				//
				// Если шард перешёл в невалидное состояние, то останавливаем
				// его работу
				//
				case SHARD_STATE_INVALID_D:
				case SHARD_STATE_INVALID_RUN_CRC_D:
				case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
					rcvr_shard_log (_self->m_id, "stopped due invalid state");
					[_self stop];
					break;

				//
				// Остальные состояния дополнительных действий не требуют
				//
				default:
					break;
			}
			break;
		}

		//
		// Применяем все записи в логе до заданной. Учитываем, что записи о
		// коммите локально пишутся только для данного инстанса. Все подобные
		// записи от других инстансов фильтруются либо на самих этих инстансах
		// кодом feeder'а либо кодом recovery_row:source:
		//
		case shard_commit|TAG_TYPE_XLOG:
			assert (_len == sizeof (u64));

			raft_log_commit_to (_self, *(u64*)_data);
			break;

		//
		// Запись о голосовании. Учитываем, что записи о голосовании локально
		// пишутся только для данного инстанса. Все подобные записи от других
		// инстансов фильтруются либо на самих этих инстансах кодом feeder'а
		// либо кодом recovery_row:source:
		//
		case shard_vote|TAG_TYPE_XLOG:
		{
			@try
			{
				//
				// Обрабатываем данные о голосовании
				//
				struct vbuf data;
				vbuf_ro (&data, _data, _len);

				//
				// Выборный цикл, в котором был отдан голос
				//
				u64 term = vbuf_read_u64 (&data);
				//
				// За кого был отдан голос
				//
				u8 vote = cfg_peer_id (vbuf_read_u8cstring (&data));

				//
				// Если инстанс отсутствует в нашей конфигурации или текущий
				// выборный срок шарда больше или равен выборному сроку голосования,
				// то это значит, что голосование слишком старое и его просто
				// пропускаем
				//
				if ((vote != 0) && (_self->m_term < term))
				{
					//
					// Восстанавливаем, за кого голосовали и выборный цикл
					// голосования. При этом свою роль не меняем, остаёмся в
					// роли фолловера до конца загрузки, когда пойдёт финализация
					// состояния
					//
					_self->m_term = term;
					_self->m_vote = vote;
				}
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			break;
		}

		//
		// Запись о контрольной сумме из журнала
		//
		case run_crc|TAG_TYPE_XLOG:
			//
			// Если проверка накопленных контрольных сумм не отключена в
			// конфигурации
			//
			if (!cfg.ignore_run_crc)
			{
				@try
				{
					//
					// Сверяем контрольную сумму по данным, сохранённым в записи
					//
					run_crc_verify_by_data (&_self->m_run_crc_log, _self->m_id, _len, _data);
					//
					// При обнаружении несовпадения накопленных контрольных сумм
					// устанавливаем соответствующее состояние шарда (делаем это
					// через рекурсивный вызов, чтобы можно было прописать так же
					// и реакцию самого шарда, если понадобится)
					//
					if (_self->m_run_crc_log.mismatch)
						RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID_RUN_CRC);
				}
				RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			}
			//
			// Иначе предупреждаем, что контрольная сумма не проверяется
			//
			else
			{
				say_warn ("%s: shard:%"PRIu16" cfg.ignore_run_crc is set, be "
						  "careful that it is what you want", __func__, _self->m_id);
			}
			break;

		//
		// NOP-команда на шард не влияет
		//
		case nop|TAG_TYPE_XLOG:
			break;

		//
		// Все остальные команды отправляем для обработки объекту, управляющему
		// состоянием шарда
		//
		default:
			@try
			{
				[_self->m_executor apply:_tag len:_len data:_data source:source];
			}
			RAFT_CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
	}

	//
	// Накопленную контрольную сумму пересчитываем только для записей из журнала
	// если задан ssn больше нуля, так как только такие записи гарантировано
	// будут распространяться по всем журналам и могут быть выстроены в чёткую
	// последовательность
	//
	if (((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG) && (_ssn > 0))
		raft_run_crc_update (_self, _ssn, _tag, _len, _data);
}

/**
 * @brief Ищем запись с заданным @a _ssn в нашем логе
 */
static struct log_entry*
raft_log_find (struct Raft* _self, u64 _ssn)
{
	//
	// Начинаем с последней записи в нашем логе
	//
	struct log_entry* le = TAILQ_LAST (&_self->m_log, log_queue);

	//
	// Ищем запись в нашем логе, серийный номер которой либо совпадает либо
	// меньше заданного
	//
	while (le && (_ssn < le->ssn))
		le = TAILQ_PREV (le, log_queue, link);

	//
	// Если такая запись есть и её серийный номер совпадает с заданным, то мы
	// нашли заданную запись
	//
	if (le && (le->ssn == _ssn))
		return le;

	//
	// Запись с заданным серийным номером отсутствует в логе
	//
	return NULL;
}

/**
 * @brief Добавить запись в лог после заданной с отрезанием "хвоста" лога при
 *        необходимости
 */
static struct log_entry*
raft_log_entry_append (Raft* _self, struct log_entry* _after_le, u8 _flags,
					   u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag,
					   double _tm, u32 _len, const void* _data)
{
	assert (_self);
	assert (_after_le);
	assert (_after_le->ssn == (_ssn - 1));
	assert (_after_le->term == _prev_term);
	assert (_self->m_committed->ssn <= _after_le->ssn);

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug3 ("%s: shard:%"PRIu16" append log entry [scn:%"PRIu64", prev term:%"PRIu64", "
				"ssn:%"PRIu64", term:%"PRIu64", tm:%f, tag:%s and len:%i]", __func__, _self->m_id,
				_scn, _prev_term, _ssn, _term, _tm, xlog_tag_to_a (_tag, NULL), _len);

	//
	// Следующая за _after_le запись в нашем логе, которая вместе со всем
	// "хвостом" должна быть заменена на присланную запись
	//
	struct log_entry* replaced_le = TAILQ_NEXT (_after_le, link);

	//
	// Если такая запись есть
	//
	if (replaced_le)
	{
		//
		// На всякий случай гарантируем совпадение серийных номеров заменяемой и
		// присланной записи
		//
		assert (replaced_le->ssn == _ssn);

		//
		// Если присланная и заменяемая записи созданы в одном и том же выборном
		// цикле и при этом они разные, то это несхождение нашего лога и лога
		// лидера
		//
		if ((replaced_le->term == _term) && !log_entry_equal_to (replaced_le, _scn, _prev_term,
																	  _ssn, _term, _tag, _len, _data))
		{
			const struct tnt_module* m = [_self->m_executor module];
			assert (m);

			struct vbuf out_local;
			vbuf_rwpool (&out_local, fiber->pool);
			raft_print_row (&out_local, m, _self->m_id, replaced_le->scn,
							replaced_le->prev_term, replaced_le->ssn,
							replaced_le->term, replaced_le->tag, replaced_le->tm,
							replaced_le->len, replaced_le->data);

			struct vbuf out_remote;
			vbuf_rwpool (&out_remote, fiber->pool);
			raft_print_row (&out_remote, m, _self->m_id, _scn, _prev_term, _ssn,
							_term, _tag, _tm, _len, _data);

			say_error ("%s: shard:%"PRIu16" local log entry [%.*s] is not the same"
					   " as remote log entry [%.*s], switch into invalid wlog state",
					   __func__, _self->m_id,
					   vbuf_len (&out_local), (char*)out_local.ptr,
					   vbuf_len (&out_remote), (char*)out_remote.ptr);
			return NULL;
		}

		//
		// Если присланная запись эквиалентна заменяемой, то ничего не делаем,
		// просто возвращаем заменяемую запись как результат добавления записи
		// в лог. Следующий за записью "хвост" не удаляем, так как присылаемые
		// нам записи могут просто повторять его (например при рассылке лога
		// кандидатом)
		//
		// Повторно проверять полное совпадение записей не нужно. Если совпадают
		// термы, то здесь это гарантия полного совпадения записей, так как
		// другой случай мы уже проверили выше
		//
		if (_term == replaced_le->term)
			return replaced_le;

		//
		// Записи в нашем логе и логе лидера различаются, поэтому отрезаем
		// "хвост" нашего лога вместе с заменяемой записью
		//
		raft_log_truncate (_self, replaced_le->ssn);
	}

	//
	// Здесь _after_le должна быть в любом случае последней записью в нашем
	// логе, так как последующих записей либо изначально не было, либо они
	// были отрезаны
	//
	assert (_after_le == TAILQ_LAST (&_self->m_log, log_queue));

	//
	// Добавляем новую запись в конец лога
	//
	return raft_log_entry_alloc (_self, _flags, _scn, _prev_term, _ssn, _term,
								 _tag, _tm, _len, _data);
}

/**
 * @name Статусы добавления записи в локальный журнал
 */
/** @{*/
/**
 * @brief Запись успешно добавлена в журнал
 */
#define RAFT_APPEND_SUCCESS 1
/**
 * @brief Запись не добавлена, так как она в прошлом относительно лога
 *
 * Это означает, что в принципе можно продолжать присылать новые записи,
 * хотя и подтвердить сохранение присланной мы не можем. Может дальше
 * журналы сойдутся, а может и нет, но сейчас ничего сказать нельзя.
 */
#define RAFT_APPEND_IN_PAST 0
/**
 * @brief Запись не добавлена, так как она в будущем относительно лога
 *
 * Обнаружена "дырка" в журнале и нужна повторная синхронизация. Можно
 * это сделать или нет решает вызывающая функция.
 */
#define RAFT_APPEND_IN_FUTURE -1
/**
 * @brief Ошибка сохранения записи на диск
 *
 * Что с этим делать решает вызывающая функция.
 */
#define RAFT_APPEND_WLOG_FAIL -2
/**
 * @brief Ожидание сохранения записи на диск было прервано
 *
 * Что с этим делать решает вызывающая функция.
 */
#define RAFT_APPEND_ABORT -3
/**
 * @brief Фатальное расхождение присланной записи и локального журнала
 *
 * Установлен невалидный статус копии шарда.
 */
#define RAFT_APPEND_FATAL -4
/** @}*/

/**
 * @brief Добавить новую запись в лог
 *
 * В этой функции учитывается, что запись может одновременно придти и начать
 * сохраняться и через append_cb и через recovery_row (например при переключении
 * в RAFT режим на быстрых дисках).
 *
 * @return Статус добавления записи в журнал (RAFT_APPEND_*).
 */
static i8
raft_append (Raft* _self, u8 _flags, u64 _scn, u64 _prev_term, u64 _ssn,
			 u64 _term, u16 _tag, double _tm, u32 _len, const void* _data)
{
	assert (_self);
	assert (_self->m_role == SHARD_ROLE_FOLLOWER);
	assert (_prev_term > 0);
	assert (_ssn > 0);
	assert (_term > 0);
	assert ((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);
	assert (_tag != (shard_create|TAG_TYPE_XLOG));

	//
	// Если шард вообще ещё не инициализирован, то любая запись является
	// записью из будущего (такой могла бы не быть shard_create, но она
	// сюла попасть не может)
	//
	if (!raft_is_inited (_self))
		return RAFT_APPEND_IN_FUTURE;

	//
	// Проверяем случай, когда присланная запись находится в прошлом и можно
	// продолжать присылать следующие записи, возможно где-то логи сойдутся
	//
	if (_ssn < _self->m_committed->ssn)
	{
		say_info ("%s: shard:%"PRIu16" skip log entry [ssn:%"PRIu64", "
				  "prev term:%"PRIu64", term:%"PRIu64"] due local commited "
				  "ssn:%"PRIu64, __func__, _self->m_id, _ssn, _prev_term,
				  _term, _self->m_committed->ssn);
		return RAFT_APPEND_IN_PAST;
	}

	//
	// Проверяем совпадение присланной записи с закоммиченной записью. В
	// отличии от предыдущего случая проверить такую запись уже возможно,
	// так как она всегда есть в нашем логе
	//
	if (_ssn == _self->m_committed->ssn)
	{
		//
		// Если закоммиченная запись не совпадает с присланной, то переводим
		// данную копию в невалидный режим
		//
		if (!log_entry_equal_to (_self->m_committed, _scn, _prev_term, _ssn,
								 _term, _tag, _len, _data))
		{
			char tag_s[32];
			xlog_tag_to_a (_tag, tag_s);
			char replaced_tag_s[32];
			xlog_tag_to_a (_self->m_committed->tag, replaced_tag_s);

			say_error ("%s: shard:%"PRIu16" commited local log entry [scn:%"PRIu64", "
					   "prev term:%"PRIu64", ssn:%"PRIu64", term:%"PRIu64", tm:%f, tag:%s] "
					   "is not the same as remote log entry [scn:%"PRIu64", prev_term:%"PRIu64", "
					   "ssn:%"PRIu64", term:%"PRIu64", tm:%f, tag:%s], switch into invalid wlog state",
					   __func__, _self->m_id, _self->m_committed->scn, _self->m_committed->prev_term,
					   _self->m_committed->ssn, _self->m_committed->term, _self->m_committed->tm,
					   replaced_tag_s, _scn, _prev_term, _ssn, _term, _tm, tag_s);

			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID_WLOG_MISMATCH);
			return RAFT_APPEND_FATAL;
		}

		//
		// Присланная запись полностью совпала с нашей, считаем её
		// успешно добавленной
		//
		return RAFT_APPEND_SUCCESS;
	}

	//
	// Проверяем случай, когда добавляемая запись находится в будущем,
	// то есть не является непосредственным продолжением текущего лога.
	// Это "дырка" в логе, которую можно заполнить скачав недостающую
	// часть журнала с лидера
	//
	if (TAILQ_LAST (&_self->m_log, log_queue)->ssn < (_ssn - 1))
	{
		say_info ("%s: shard:%"PRIu16" gap in ssn found %"PRIu64"->%"PRIu64,
				  __func__, _self->m_id, TAILQ_LAST (&_self->m_log, log_queue)->ssn,
				  _ssn);
		return RAFT_APPEND_IN_FUTURE;
	}

	//
	// Ищем в нашем логе запись, после которой будет добавляться присланная
	// запись
	//
	// Такая запись обязательно должна быть, так как все возможные случаи при
	// которых такой записи в нашем логе нет рассмотрены ранее
	//
	struct log_entry* after_le = raft_log_find (_self, _ssn - 1);
	assert (after_le && (after_le->ssn == (_ssn - 1)));

	//
	// Если term предыдущей записи из лога не совпадает с prev_term присланной
	// записи, то присланная запись не может быть добавлена в наш лог, так как
	// на лидере она следует за другой записью, нежели та, которая есть у нас
	//
	if (after_le->term != _prev_term)
	{
		//
		// Если найденная локальная запись, после которой мы пытаемся добавить
		// новую, является закоммиченной, то что-либо делать бесполезно. Журналы
		// необратимо разъехались
		//
		if (after_le->ssn <= _self->m_committed->ssn)
		{
			say_error ("%s: shard:%"PRIu16" commited local log entry has not equal "
					   "term:%"PRIu64" than remote prev_term:%"PRIu64" of log entry "
					   "with ssn:%"PRIu64", switch into invalid wlog state", __func__,
					   _self->m_id, after_le->term, _prev_term, _ssn);

			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID_WLOG_MISMATCH);
			return RAFT_APPEND_FATAL;
		}

		//
		// В случае, если найденная локальная запись ещё не закоммичена, то
		// если её term больше, чем prev_term присланной, то присланная запись
		// находится в прошлом и можно продолжать присылать следующие записи,
		// возможно где-то дальше логи сойдутся
		//
		if (after_le->term > _prev_term)
		{
			say_info ("%s: shard:%"PRIu16" ssn:%"PRIu64" term:%"PRIu64
					  " in future relative remote ssn:%"PRIu64" term:%"PRIu64,
					  __func__, _self->m_id, after_le->ssn, after_le->term,
					  _ssn - 1, _prev_term);
			return RAFT_APPEND_IN_PAST;
		}

		//
		// Если term найденной локальной записи меньше, чем prev_term
		// присланной, то необходимо заново синхронизироваться с лидером
		// начиная с закоммиченного состояния. То есть это аналог "дырки",
		// присланная запись находится в будущем
		//
		say_info ("%s: shard:%"PRIu16" ssn:%"PRIu64" term:%"PRIu64
				  " in past relative remote ssn:%"PRIu64" term:%"PRIu64
				  " (gap detected)", __func__, _self->m_id, after_le->ssn,
				  after_le->term, _ssn - 1, _prev_term);
		return RAFT_APPEND_IN_FUTURE;
	}

	//
	// Если предыдущая запись найдена и она эквивалентна той, которая есть на
	// лидере, то мы можем попробовать добавить присланную им запись в наш лог
	// после найденной записи
	//
	struct log_entry* le = raft_log_entry_append (_self, after_le, _flags,
												  _scn, _prev_term, _ssn, _term,
												  _tag, _tm, _len, _data);
	//
	// Если запись не удалось добавить в лог, то переводим шард в невалидное
	// состояние (причина ошибки уже выведена в лог, поэтому здесь ничего
	// выводить не надо)
	//
	if (!le)
	{
		RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID_WLOG_MISMATCH);
		return RAFT_APPEND_FATAL;
	}

	//
	// Данная функция может запуститься параллельно из recover_row и append_cb
	// с одной и той же записью, когда у нас запись догружается через feeder и
	// одновременно приходит от лидера через append запрос. Кто-то из них
	// подтвердит запись и она будет удалена из внутреннего лога. Соответственно
	// второй в конце функции при вызове raft_log_commit_to обратится к уже
	// отсутствующему в памяти объекту, что может привести к падению программы.
	//
	// Чтобы этого не произошло перед сохранением записи на диск захватываем
	// дополнительную ссылку. Теперь кто бы запись не подтвердил она останется
	// в памяти пока не исчезнет последняя ссылка на неё
	//
	log_entry_ref (le);
	@try
	{
		//
		// Если запись добавлена в лог, то пытаемся её сохранить в журнале на
		// диске. Делаем это в рамках обработки запроса от лидера так как только
		// в случае сохранения записи на диске мы можем отправить лидеру ok
		//
		if (!raft_log_entry_persist (_self, le, true))
		{
			//
			// Если запись сохранить не удалось в результате ошибки записи
			// на диск
			//
			if (le->flags&LOG_ENTRY_FLAG_PERSIST_FAILED)
			{
				//
				// Выводим в лог диагностику, чтобы админы разбирались, почему
				// записи не сохраняются
				//
				say_error ("%s: shard:%"PRIu16" record with ssn:%"PRIu64" can't be stored",
						   __func__, _self->m_id, le->ssn);

				//
				// Удаляем запись из лога
				//
				raft_log_entry_remove (_self, le, LOG_ENTRY_TAIL);
				return RAFT_APPEND_WLOG_FAIL;
			}

			//
			// Ожидание сохранения записи на диск было прервано
			//
			return RAFT_APPEND_ABORT;
		}

		//
		// Если запись успешно сохранена, то запускаем коммит всех записей
		// до той, которая в ней указана как закоммиченная на лидере
		//
		// Это можно делать только если мы смогли сохранить запись в логе, так
		// как этот факт собственно и есть подтверждение коммита для фолловера
		//
		raft_log_commit_to (_self, le->scn);
		return RAFT_APPEND_SUCCESS;
	}
	@finally
	{
		log_entry_unref (le);
	}
}

/**
 * @brief Сохранить запись на минимально необходимом числе инстансов,
 *        определяемым конфигурацией
 *
 * @note Данная функция вызывается только на лидере или кандидате.
 *
 * Здесь нам очень важно, чтобы запросы на добавление записей, отправляемые к
 * фолловерам, запускались ровно в том же порядке, что и запросы на добавление
 * этих записей к нам, так как от этого зависит правильный порядок применения
 * записей на фолловерах. При этом нам нужен правильный порядок только по
 * "началу", завершаться добавление записей может в произвольном порядке.
 * Сейчас это гарантируется тем, что у нас в принципе однопоточный сервер
 * и пока fiber не встал на yield его никто опередить не может. Поэтому
 * поскольку у нас между началом обработки запроса лидером и его отправкой
 * фолловеру (включая постановку в очередь на запись в журнал) никакой
 * передачи управления по yield не происходит, то это условие выполняется
 * автоматически. Только после запуска записи в журнал и отправки данных
 * фолловеру данный fiber переходит в режим ожидания на yield и даёт работать
 * другим fibers. А здесь уже нас порядок возврата нам управления не сильно
 * волнует, так как для этого случая у нас уже есть механизм реакции на
 * изменение порядка по "завершению".
 *
 * @return число голосов, которые подтвердили запись. Если запись не
 *         подтверждена, то возвращается 0
 */
static int
raft_log_entry_store (Raft* _self, struct log_entry* _le, u64* _new_term)
{
	assert (_self);
	assert (raft_is_inited (_self));
	assert (_self->m_role != SHARD_ROLE_FOLLOWER);
	assert (_le && ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0));

	//
	// Заранее предполагаем, что свой голос у нас уже есть
	//
	int votes = 1;

	//
	// Общее число голосов для обеспечения простого большинства или 1 в режиме
	// POR
	//
	int quorum = raft_quorum (_self);

	//
	// Пытаемся запустить сохранение записи в локальном журнале, если её там
	// ещё нет. Если это не удалось, то и кворум собирать бессмысленно
	//
	if (!raft_log_entry_persist (_self, _le, false))
		return 0;

	//
	// Здесь запись обязательно должна быть успешно сохранена в журнале или
	// должен запуститься процесс её сохранения
	//
	assert (_le->flags&(LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS));

	//
	// Если локального сохранения записи не достаточно
	//
	if (votes < quorum)
	{
		//
		// Список рассылки для подтверждения записи
		//
		struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

		//
		// Сообщение для фолловеров
		//
		struct raft_msg_append msg;
		raft_msg_append_init (_self, _le, &msg);

		//
		// Присоединяем к сообщению данные записи
		//
		struct iovec iov = { .iov_base = _le->data, .iov_len = _le->len };

		//
		// Рассылаем сообщение фолловерам (себе мы здесь его не отправим, так
		// как с самим собой соединение не устанавливается, а неустановленные
		// соединения данная функция игнорирует)
		//
		int count = net_egress_iproto_broadcast2 (_self->m_cpeers, _self->m_peers_count, &mbox,
													&msg.iproto, &iov, 1);

		//
		// Ждём дополнительных голосов от фолловеров, если конечно есть шанс их
		// дождаться
		//
		if ((quorum - votes) <= count)
		{
			//
			// Максимальный выборный срок для всех ответивших инстансов
			//
			u64 max_term = 0;

			//
			// Ждём ответы от фолловеров. Здесь регистрируемся на ожидании
			// записи, чтобы нас могли сбросить при прерывании данной нити
			// (например при ошибке на параллельном сохранении в журнал
			// предыдущей записи)
			//
			struct log_entry_waiter waiter;
			log_entry_wait_init (&waiter, _le, LOG_ENTRY_FLAG_WAIT_QUORUM, __func__, __LINE__);
			votes = raft_wait4replies (&mbox, _self->m_id, votes, quorum, &max_term);
			log_entry_wait_done (&waiter, _le);

			//
			// Если при запросе кворума пришёл ответ от инстанса из будущего, то
			// считаем, что кворум не собран. Это приведёт к переходу данного
			// инстанса к роли фолловера
			//
			// Запускать fiber загрузки данных с приславшего ответ инстанса здесь
			// бессмысленно, так как мы не знаем является ли этот инстанс лидером
			// из будущего или это просто ранее отвалившимся фолловером, который
			// подключился обратно набрав при этом кучу неподтверждённых выборных
			// сроков. Нужно дождаться либо подтверждение от лидера, либо запуска
			// перевыборов
			//
			// Если приславший ответ инстанс является лидером, работающим в режиме
			// POR, то после перехода к роли фолловера сообщений от лидера никогда
			// не дождёмся (поскольку fiber загрузки данных с него не запущена).
			// В этом случае загрузка данных с нового лидера будет запущена при
			// приходе от него UDP-сообщения в log_io_recovery.m(rcvr_udp_notify_cb)
			//
			if (_self->m_term < max_term)
			{
				say_warn ("%s: shard:%"PRIu16" got a new term:%"PRIu64" (current term:%"PRIu64"), "
						  "record is not stored", __func__, _self->m_id, max_term, _self->m_term);

				//
				// Возвращаем новый выборный срок
				//
				if (_new_term)
					*_new_term = max_term;
				votes = 0;
			}
		}

		//
		// Вычищаем список рассылки, он больше не нужен
		//
		iproto_mbox_reset (&mbox);
	}

	//
	// Возвращаем результат подтверждения записи кворумом (включая сохранение
	// записи в нашем локальном журнале). Если кворум собрать не удалось, то
	// и сохранения записи не ждём!
	//
	// FIXME: диск может втуплять так, что таймаут на сбор кворума окажется
	//        превышен. По идее в этом случае данный инстанс должен сваливаться
	//        в фолловера. Однако пока так не делаем и учитываем здесь только
	//        ошибки сохранения но не таймауты
	//
	return ((quorum <= votes) && raft_log_entry_persist (_self, _le, true)) ? votes : 0;
}

/**
 * @brief Подтвердить запись
 *
 * @note Данная функция вызывается только на лидере или кандидате (на кандидате
 *       для подтверждения новой конфигурации).
 *
 * @return число голосов, подтвердивших запись или 0 если запись не подтверждена
 */
static int
raft_log_entry_approve (Raft* _self, struct log_entry* _le, u64* _new_term)
{
	assert (_self);
	assert ((_self->m_role == SHARD_ROLE_LEADER) || (_self->m_role == SHARD_ROLE_CANDIDATE));
	assert (_le && ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0));
	assert (_self->m_committed);

	//
	// Число голосов, которые подтвердили запись
	//
	int votes = raft_log_entry_store (_self, _le, _new_term);

	//
	// Если запись удалось сохранить на заданном минимально необходимом числе
	// инстансов шарда
	//
	if (votes > 0)
	{
		//
		// Если запись является самоподтверждаемой, то ничего больше писать не
		// надо, иначе для лидера пишем в журнал специальную запись о подтверждении.
		// Нам желательно писать такую дополнительную запись, так как на лидере в
		// режиме RAFT коммит подтверждается кворумом, а не следующей записью и
		// только лидер знает собрал он его или нет и нужно этот факт где-то
		// сохранить, чтобы затем при рестарте корректно восстановить состояние
		// лидера
		//
		// Как оказалось сохранение подтверждающей записи в дополнение к основной
		// сильно замедляет обработку запросов. Если здесь сохранять коммит на
		// каждую запись, то скорость обработки запросов падает с 123-163 kRPS
		// до 15-20 kRPS на моём ноутбуке. Для сравнения в POR режиме скорость
		// выполнения запросов в той же конфигурации составляет 175-187 kRPS
		//
		// Для ускорения работы реализована следующая идея: поскольку мы работаем
		// в предположении, что ошибок всё же относительно немного, то в режиме
		// RAFT не пытаемся сохранить shard_commit на каждую запись, а делаем это
		// только тогда, когда закоммиченная запись является последней в логе.
		// Таким образом под большой нагрузкой записи shard_commit будут
		// появляться в логе относительно нечасто
		//
		// В случае если лидер так неудачно упал, что такая запись сохраниться
		// не успела, ну что же, он при рестарте запустится не в режиме лидера,
		// а в режиме фолловера (это гарантирует код raft_apply) и прежде чем
		// стать лидером пройдёт голосование. А для режима POR он так и так
		// стартанёт как лидер, так как там все записи являются самоподтверждаемыми
		// и дополнительные записи shard_commit не сохраняются вообще
		//
		// Бонусом получаем сокращения размера файлов журнала на лидере
		//
		// Недостатком такого решения является увеличение количества записей
		// shard_commit по мере снижения нагрузки вплоть до shard_commit на
		// каждую запись
		//
		int r = 1;
		if ((_le->scn < _le->ssn) && (_le == TAILQ_LAST (&_self->m_log, log_queue)))
			r = raft_wlog_commit (_self, _le);

		//
		// Если запись shard_commit не сохранялась или она успешно сохранена
		//
		// Здесь сохранение подтверждения может быть прервано последующей записью
		// и нас это устраивает, так как ждать нет смысла, всё равно она уже ни
		// на что не влияет
		//
		if (r > 0)
		{
			//
			// Запускаем подтверждение всех записей до текущей включительно
			//
			raft_log_commit_to (_self, _le->ssn);
			return votes;
		}
	}

	//
	// Одна из следующих записей собрала кворум и прервала данный fiber от ожидания
	// кворума или сохранения подтверждающей записи. В этом случае себя мы тоже
	// подтверждаем, так как все записи перед подтверждённой тоже должны быть
	// подтверждены (пусть даже они сами ещё не собрали кворум - это уже не важно).
	// Однако все подтверждаемые записи должны быть успешно сохранены на диске
	//
	// На самом деле здесь _le->ssn всегда будет равно закоммиченному ssn,
	// так как функция коммита передаёт нам управление зразу же как только нас
	// закоммитит, но ещё до того, как закоммитит тех, кто идёт после нас. Но
	// для общности оставляем проверку на <= а не только на ==
	//
	if (_le->ssn <= _self->m_committed->ssn)
	{
		assert (_le->flags&LOG_ENTRY_FLAG_PERSIST);

		say_debug3 ("%s: shard:%"PRIu16" commit entry ssn:%"PRIu64" by followed entry",
					__func__, _self->m_id, _le->ssn);

		//
		// Здесь raft_deadline_update не вызываем, так как сюда мы попадаем,
		// если уже есть запись, для которой будет вызвана данная функция.
		// Маленькая, но экономия
		//
		// votes здесь может быть 0: запись была прервана на ожидании кворума
		// (raft_wait4replies возвращает 0 при прерывании) после того, как
		// следующая запись собрала кворум. Если votes здесь равен 0, то раз
		// запись закоммичена, считаем, что она собрала минимальный кворум.
		// В противном случае возвращаем тот votes, который реально собрала
		// запись. Это нужно, чтобы raft_submit получил корректный признак того,
		// что запись подтверждена
		//
		return (votes > 0) ? votes : raft_quorum (_self);
	}

	//
	// Если запись не удалось сохранить на диске, то это означает что мы в
	// любом случае её должны удалить из своей памяти, даже если эта запись
	// успела разойтись по фолловерам. Вот те, кто её у себя сохранил и будут
	// учитывать её при голосовании
	//
	// Если данный fiber был прерван при сохранении записи на диске, то мы
	// её не удаляем, так как неизвестно, будет ли запись в итоге сохранена
	// или нет. Если она будет сохранена, то нам нужно будет учитывать её при
	// торговле за лидерство
	//
	if (_le->flags&LOG_ENTRY_FLAG_PERSIST_FAILED)
	{
		say_warn ("%s: shard:%"PRIu16" can't persist ssn:%"PRIu64", "
				  "remove it", __func__, _self->m_id, _le->ssn);

		raft_log_entry_remove (_self, _le, LOG_ENTRY_TAIL);
		return 0;
	}

	//
	// Если мы начали распространение записи на фолловеры, но не смогли получить
	// на неё кворум или нам пришёл ответ от инстанса с большим выборным сроком,
	// то мы не можем больше быть лидером, так как не можем гарантировать клиентам,
	// что все последующие запросы будут выполнены на известном состоянии шарда
	// (из-за того, что текущая запись то ли будет, то ли не будет применена к
	// его состоянию). Поэтому возвращаем клиенту отказ. Запись при этом мы не
	// удаляем, так как она всё равно могла уехать на часть фолловеров и будет
	// участвовать в торговле за лидерство, поэтому сохраняем для данного инстанса
	// шансы на выигрыш в выборах в автоматическом режиме (в режиме POR успешное
	// сохранение записи на диск автоматически означает сбор кворума. Поэтому в
	// режиме POR данный код никогда не сработает)
	//
	// Помечаем данную запись признаком автоприменения, так как изменения,
	// сделанные объектом состояния по запросу клиента будут откачены при
	// возврате 0. Но поскольку данная запись будет участвовать в торговле
	// за лидерство, то она должна быть применена к состоянию шарда если данный
	// инстанс сможет выиграть выборы и получит кворум на данную запись при
	// распространении лога (если этого не сделать, то при повторном получении
	// лидерства запись не будет автоматически применена к шарду и мы получим
	// неконсистентное состояние шарда на разных инстансах)
	//
	// В оригинальном алгоритме RAFT лидер не переходит в режим фолловера при
	// невозможности сохранить запись, а продолжает попытки отправить её
	// фолловерам даже после отправки ответа клиенту (кстати, в оригинальном
	// документе не говорится о том, какой ответ отправлять клиенту - ok или
	// error и что делать, если отправили ok, но затем запись была перезаписана
	// другим лидером или если отправили error, а запись была успешно
	// распространена на другие инстансы и применена к состоянию шарда). Мы же
	// не можем себе этого позволить, так как, как уже указывалось ранее, запросы
	// клиентов должны выполняться на однозначном состоянии шарда, которое не
	// может быть изменено задним числом
	//
	// Все эти сложности возникают из-за того, что объект состояния прежде чем
	// отправить сабмит должен проверить возможность применения операции к
	// самому себе с учётом ранее выполненных, но ещё окончательно не засабмиченных
	// операций. Это позволяет распараллелить обработку запросов в предположении,
	// что отказы системы всё же достаточно редки. Правда при отказе это приводит
	// к тому, что откатываются все операции, начиная с засбоившей, так как мы
	// всегда должны начинать операцию с полностью определённого состояния
	//
	_le->flags |= LOG_ENTRY_FLAG_AUTO_APPLY;
	say_warn ("%s: shard:%"PRIu16" can't got enought votes for ssn:%"PRIu64
			  " but keep it in internal log for later use", __func__, _self->m_id,
			  _le->ssn);

	return 0;
}

/**
 * @brief Сабмит данных с заданным набором флагов
 *
 * С помощью данной функции сабмитить данные может как лидер, так и кандидат,
 * который должен засабмитить свой лог и новую конфигурацию прежде чем стать
 * лидером.
 */
static u64
raft_submit (Raft* _self, int _state, u16 _tag, u32 _len, const void* _data)
{
	assert (fiber != sched);
	assert (_self);
	assert (!TAILQ_EMPTY (&_self->m_log));
	assert (((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG) && rcvr_wlog ());

	//
	// Сабмитить данные может только лидер шарда или кандидат в соответствующих
	// состояниях
	//
	assert (((_self->m_role == SHARD_ROLE_LEADER   ) && ([_self->m_executor state] == SHARD_STATE_VALID_D)) ||
			((_self->m_role == SHARD_ROLE_CANDIDATE) && ([_self->m_executor state] == SHARD_STATE_INITIAL_D)));

	//
	// Последняя запись в логе
	//
	// Здесь это не обязательно закоммиченная запись. При обычных сабмитах мы
	// исходим из оптимистичного сценария, что вероятность подтверждения записей
	// гораздо выше, чем неподтверждения, поэтому выстраиваем записи для сабмита
	// в цепочку не дожидаясь пока предыдущая запись получит либо подтверждение
	// либо отказ. Если возникнет проблема при подтверждении какой-то записи, то
	// откатывать придётся всю цепочку начиная от засбоившей записи. Но с учётом
	// предполагаемой редкости сбоев это позволяет распараллелить обработку
	// запросов от клиентов
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_queue);

	//
	// ssn новой записи всегда следует за ssn последней записи в логе
	//
	u64 ssn = last_le->ssn + 1;

	//
	// Для кворума, равного 1, требуется только локальное сохранение записей,
	// поэтому генерируем самоподтверждаемые записи (это будет работать всегда
	// для режима синхронизации POR и в случае одного инстанса в шарде для режима
	// синхронизации RAFT). Мы можем так сделать, так как при получении таких
	// записей на фолловерах сам факт того, что мы их получили с диска лидера
	// достаточен для того, чтобы утверждать, что они применены к состоянию
	// шарда на лидере (причём это не зависит от того, когда мы эту запись
	// получили, даже если это старая запись и лидер уже давно находится в режиме
	// RAFT и у него больше одного инстанса в конфигурации шарда, то всё равно раз
	// запись самоподтверждаемая, то это значит, что она уже применена к состоянию
	// на лидере). С другим значением кворума нам не достаточно знать, что запись
	// сохранена на диске лидера, нужно ещё подтверждение того, что она есть на
	// большинстве фолловеров, тогда нам гарантируется, что она применена к
	// состоянию шарда на лидере
	//
	u64 scn = 0;
	switch (raft_quorum (_self))
	{
		case 1:
			scn = ssn;
			break;

		default:
			scn = _self->m_committed->ssn;
			break;
	}

	//
	// Создаём новую запись в логе как продолжение предыдущей с заданным набором
	// состояний
	//
	struct log_entry* le = raft_log_entry_alloc (_self, _state, scn, last_le->term,
												 ssn, _self->m_term, _tag, ev_now (),
												 _len, _data);

	//
	// Отправляем запись на сохранение и подтверждение
	//
	u64 new_term = 0;
	int votes = raft_log_entry_approve (_self, le, &new_term);

	//
	// Устанавливаем необходимость генерации подтверждающего NOP через
	// nop_submit_delay секунд. Заодно это блокирует генерацию NOP HB
	// для данного шарда
	//
	if ((votes > 0) && ([_self availability] == SHARD_AVAILABILITY_NO))
		rcvr_shard_faf (_self->m_id, le->tm + cfg.nop_submit_delay);
	else
		rcvr_shard_faf (_self->m_id, 0.0);

	//
	// Если запись подтверждена, то ставим соответствующую отметку для
	// шарда. Поскольку записи подтверждаются последовательно, то и votes
	// устанавливаются в глобальную таблицу последовательно. То есть
	// в таблице Routes всегда содержится число голосов, подтвердивших
	// последнюю закоммиченную запись
	//
	if (votes > 0)
	{
		rcvr_shard_tm (_self->m_id, le->tm);
		rcvr_leader_votes (_self->m_id, (u8)votes);
	}
	//
	// Если запись подтвердить не удалось, то переходим в режим фолловера
	//
	else
	{
		say_error ("%s: shard:%"PRIu16" can't submit record, fallback into "
				  "follower role", __func__, _self->m_id);

		//
		// Здесь всегда выполняется переход из роли лидера/кандидата, так как
		// фолловер записи не сабмитит а пишет через recover_row, поэтому
		// останавливаем все нити сохранения данных в лог
		//
		// При этом в обратном порядке отменяются только записи, которые следуют
		// после текущей, потом здесь возвращаем отмену, а все предшествующие
		// записи оставляем как есть, они будут отменяться или подтверждаться
		// отдельно в зависимости от результата уже их выполнения. Текущая
		// отменяемая запись на них не влияет
		//
		// Поскольку для всех отменённых записей их уже никто не ждёт, то можно
		// спокойно каждый раз пробегать каждый раз с конца лога по новой.
		// Повторных отмен не будет
		//
		raft_waiters_break (_self, ssn);

		//
		// Переходим в режим фолловера в максимальном выборном сроке. Это
		// блокирует постановку в очереди новых запросов и таким образом
		// работа лидера/кандидата постепенно завершиться
		//
		raft_as_follower (_self, MAX (_self->m_term, new_term), RAFT_RESTART_ALL);
	}

	//
	// Возвращаем результат сохранения и подтверждения записи
	//
	return (votes > 0) ? le->ssn : 0;
}

/**
 * @brief Сабмит конфигурации без принудительного перевода инстанса в роль
 *        фолловера при ошибке
 *
 * Перед вызовом данной функции нужно захватить ссылку на шард, так как он
 * может быть удалён в процессе её выполнения.
 */
static u64
raft_submit_sop (Raft* _self, struct ShardOp* _sop)
{
	assert (_sop && (_sop->peers_crc == 0));
	//
	// Проверяем, что конфигурацию меняет либо лидер шарда, либо кандидат,
	// но только если он собирается стать лидером
	//
	assert ((sop_peers_count (_sop) == 0) || (cfg_hostname_id () == cfg_peer_id ((const char*)(sop_peers (_sop) + sizeof (u8)))));
	//
	// Если шард не находится в рабочем состоянии или состоянии отложенного
	// применения конфигурации, то сабмитить конфигурацию нельзя
	//
	assert (((_self->m_role == SHARD_ROLE_LEADER   ) && ([_self->m_executor state] == SHARD_STATE_VALID_D)) ||
			((_self->m_role == SHARD_ROLE_CANDIDATE) && ([_self->m_executor state] == SHARD_STATE_INITIAL_D)));

	//
	// Выполняем реальный сабмит конфигурации в журнал
	//
	// Здесь обязательно ставим флаг автоматического подтверждения конфигурации,
	// чтобы отработал метод raft_apply и конфигурация была реально применена
	// на данном инстансе, который засабмитил кофигурацию
	//
	// Проблемы и решения:
	//     * при удалении инстанса из конфигурации шарда в режиме RAFT он
	//       перестаёт получать данные от лидера и, следовательно, не сможет
	//       применить присланную ему конфигурацию к себе, так как коммит придёт
	//       только со следующей записью (такая схема необходима так как мы на
	//       фолловере не знаем смог ли лидер закоммитить запись у себя или нет).
	//       При этом в режиме POR фолловер продолжит грузить данные с лидера и
	//       при приходе первой же записи применит к себе конфигурацию и удалит
	//       шард. Для того, чтобы шард был удалён с инстанса и в режиме RAFT
	//       при обработке UDP-сообщений от лидера шарду явно будет отправлен
	//       сигнал об удалении его с данного инстанса, если он больше не является
	//       частью шарда. При этом для режима POR это не приведёт к проблемам так
	//       как нам не важно какое из условий сработает первым - будет загружена
	//       запись с лидера, либо придёт UDP-сообщение от него (UDP-сообщения
	//       рассылаются по всем инстансам кластера, а не только по инстансам
	//       шарда);
	//
	//     * ещё одна проблема - это когда происходит полное удаление шарда. В
	//       этом случае в лог пишется конфигурация с пустым списком инстансов.
	//       Поскольку при этом лидера больше нет, то в режиме RAFT фолловеры
	//       никак не получат информацию о том, что лидера больше нет и выберут
	//       между собой нового лидера и шард возродится. Данную проблему можно
	//       решить разрешив удалять шард только если у него остался один только
	//       лидер, а все фолловеры удалены. Это необходимо и в режиме POR, так
	//       как если удалить шард с лидера без подтверждающей записи, то
	//       фолловеры никогда не получат подтверждение того, что конфигурация
	//       изменена, так как шарда на лидере больше нет и новые записи писать
	//       больше некуда. Здесь возникает небольшая проблема, что если сразу
	//       за удалением последнего фолловера удалить и шард, то возможно на
	//       последний фолловер не успеет придти UDP-сообщение о том, что
	//       шарда нет и фолловер шард не удалит. Данную проблему предлагается
	//       решать организационно: администраторы должны удалять шард только
	//       убедившись, что он был удалён со всех фолловеров. В этом им может
	//       помочь утилита управления кластером, в которой удаление шарда будет
	//       разрешено только в случае если он был реально удалён со всех
	//       фолловеров;
	//
	//     * и ещё одна проблема - при смене режима синхронизации с режима RAFT
	//       на режим POR лидер не будет рассылать новые записи по фолловерам, а
	//       те не будут загружать данные с лидера поскольку всё ещё находятся в
	//       режиме RAFT. В качестве решения опять привязал перевод шарда в режим
	//       POR к приходу UDP-сообщений. Переход будет полноценный без применения
	//       конфигурации. Как только с лидера будет загружена подтверждающая
	//       запись конфигурация будет применена заново (FIXME: нужно проследить
	//       чтобы не перезапускался fiber загрузки данных с лидера).
	//
	// Эти решения не слишком красивы с точки зрения локализации применения
	// конфигурации (применение конфигурации выполняется из нескольких мест)
	// и с той точки зрения, что требуется некоторая аккуратность от
	// администраторов кластера, однако с точки зрения количества кода и его
	// простоты оно наиболее оптимально. А с учётом того, что удаление шарда
	// вещь вообще достаточно редкая, то не стоит и огород городить
	//
	return raft_submit (_self, LOG_ENTRY_FLAG_AUTO_APPLY, shard_alter|TAG_TYPE_XLOG,
						sop_size (_sop), _sop);
}

/**
 * @brief Запросить голос у других инстансов шарда
 *
 * @param[in] _votes число уже имеющихся голосов
 * @param[in] _quorum число необходимых голосов
 * @param[in] _prevote показывает тип запроса (предварительное или фактическое
 *                     голосование)
 * @param[in] _max_term максимальный выборный срок ответивших инстансов
 *
 * @return число проголосовавших
 *
 * Запрос голосов всегда выполняется в роли кандидата. В этой роли соединения
 * с фолловерами устанавливаются всегда вне зависимости от режима работы
 * шарда POR/RAFT, поэтому отдельно соединения не устанавливаем. Такая
 * схема работы несколько оптимизирует использование внешних подключений.
 */
static int
raft_request_votes (Raft* _self, int _votes, int _quorum, bool _prevote, u64* _max_term)
{
	assert (_self);
	assert (_self->m_role == SHARD_ROLE_CANDIDATE);
	assert (_votes < _quorum);

	//
	// Формируем запрос на голосование
	//
	struct raft_msg_vote msg;
	raft_msg_vote_init (_self, &msg, _prevote);

	//
	// Список, на котором будем ожидать получение ответов от получателей запроса
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	//
	// Рассылаем запрос по всему списку инстансов шарда
	//
	int count = net_egress_iproto_broadcast2 (_self->m_cpeers, _self->m_peers_count, &mbox,
												&msg.iproto, NULL, 0);

	//
	// Ждём дополнительные голоса, если конечно есть шанс их дождаться
	//
	if ((_quorum - _votes) <= count)
		_votes = raft_wait4replies (&mbox, _self->m_id, _votes, _quorum, _max_term);

	//
	// Вычищаем список ожидания ответов
	//
	iproto_mbox_reset (&mbox);

	//
	// Возвращаем общее число отданных за нас голосов
	//
	return _votes;
}

/**
 * @brief Fiber сброса контрольной суммы в журнал
 *
 * Данный fiber работает так же как обычный worker и так же как и он может быть
 * прерван при той или иной проблеме или остановке шарда. Поскольку никаких
 * изменений шарда кроме сохранения записи в журнале он не делает, то никаких
 * дополнительных действий по синхронизации с ним не предпринимаем.
 */
static void
raft_run_crc_submit (va_list _ap)
{
	Raft* self      = va_arg (_ap, Raft*);
	u64 scn         = va_arg (_ap, u64);
	u32 run_crc_val = va_arg (_ap, u32);
	u32 run_crc_mod = va_arg (_ap, u32);

	assert (self);
	assert (raft_is_inited (self));
	assert (self->m_role == SHARD_ROLE_LEADER);

	//
	// Захватываем собственную ссылку на шард, чтобы его удаление не приводило
	// к падению в данной функции
	//
	[self retain];

	say_debug ("%s: shard:%"PRIu16" run crc submit ...", __func__, self->m_id);

	//
	// Запоминаем время сабмита контрольной суммы. Делаем это до записи
	// контрольной суммы в журнал, чтобы не генерить контрольные суммы
	// блоками
	//
	self->m_run_crc_submit_ts = ev_now ();

	//
	// Сбрасываем счётчик записей для запуска сброса контрольной суммы. Делаем
	// это до записи контрольной суммы в журнал, чтобы не генерить контрольные
	// суммы блоками
	//
	self->m_run_crc_submit_count = 0;

	//
	// Запоминаем fiber сохранения контрольной суммы, чтобы гарантировать, что
	// они будут запускаться только по одному
	//
	self->m_run_crc_submit = fiber;

	//
	// Блокируем шард для согласования с остальными операциями над ним
	//
	// Здесь данный fiber прерван быть не может, так как он прерывается
	// только как worker в процедуре сохранения записи
	//
	rlock (rcvr_lock (self->m_id));

	//
	// Буфер для создания записи о конрольной сумме в журнале
	//
	char bufmem[sizeof (scn) + sizeof (run_crc_val) + sizeof (run_crc_mod) + 1];
	struct vbuf buf;
	vbuf_rwfixed (&buf, bufmem, sizeof (bufmem));

	//
	// Добавляем в буфер заданный scn шарда (до него просчитана
	// контрольная сумма)
	//
	vbuf_append (&buf, &scn, sizeof (scn));

	//
	// Добавляем в запись заданную контрольную сумму
	//
	vbuf_append (&buf, &run_crc_val, sizeof (run_crc_val));

	//
	// Добавляем алгоритм расчёта контрольной суммы
	//
	vbuf_append (&buf, &run_crc_mod, sizeof (run_crc_mod));

	//
	// Сохраняем данные в шарде
	//
	if ([self submit:run_crc|TAG_TYPE_XLOG len:vbuf_len (&buf) data:buf.ptr] == 0)
		say_warn ("%s: shard:%"PRIu16" can't submit run_crc", __func__, self->m_id);

	//
	// Проверяем контрольную сумму сами для себя не для самой проверки,
	// а для отметки времени, когда она была сгенерирована, чтобы при
	// переходе к роли фолловера не алертить octoctl. Ну и так полезно,
	// чтобы знать с каким лагом генерировал контрольную сумму лидер
	//
	run_crc_verify (&self->m_run_crc_log, self->m_id, scn, run_crc_val, run_crc_mod);

	//
	// Разблокируем шард
	//
	runlock (rcvr_lock (self->m_id));

	//
	// Сбрасываем fiber сохранения контрольной суммы
	//
	self->m_run_crc_submit = nil;

	say_debug ("%s: shard:%"PRIu16" run crc submit done", __func__, self->m_id);

	//
	// Освобождаем собственную ссылку на шард
	//
	[self release];
}

/**
 * @brief Проверить лог с попыткой привести его в валидное состояние
 */
static i8
raft_log_reduce (Raft* _self)
{
	//
	// Сначала пытаемся очистить лог от записей, которые не удалось сохранить
	// на диске. Все такие записи должны находиться в конце лога и не иметь
	// ожидающих нитей. Такое может произойти, если у нас наложатся две ошибки:
	// не собрался кворум (начнётся отмена всех нитей после засбоившей) и для
	// части отменённых нитей записи не удастся сохранить на диске. В этом
	// случае такие записи надо будет удалить как только появится необходимость
	// обратиться к логу (при торговле за лидерство или обработке запроса)
	//
	// FIXME: надо ли здесь или где-то ещё проверять, что несохранённая запись
	//        затесалась где-то в середине лога между сохранёнными. Так-то это
	//        вроде нереальная ситуация, но возможно стоит проверять
	//
	{
		struct log_entry* le;
		struct log_entry* t;

		TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_queue, link, t)
		{
			//
			// Останавливаемся, как только нашли первую запись, которая находится
			// либо в режиме сохранения либо успешно сохранена
			//
			if ((le->flags&LOG_ENTRY_FLAG_PERSIST_FAILED) == 0)
				break;

			//
			// Здесь запись, которую не удалось сохранить не может иметь
			// ожидающей нити
			//
			assert (TAILQ_EMPTY (&le->waiters));

			//
			// Выводим сообщение об удалении в лог
			//
			say_warn ("%s: shard:%"PRIu16" remove log entry with ssn:%"PRIu64,
					  __func__, _self->m_id, le->ssn);

			//
			// Удаляем запись из хвоста лога
			//
			raft_log_entry_remove (_self, le, LOG_ENTRY_TAIL);
		}
	}

	//
	// Пытаемся применить закоммиченные записи и почистить лог
	//
	raft_log_apply_to (_self);

	//
	// Возвращаем результат проверки размера лога
	//
	return ((cfg.log_size_limit <= 0) || (_self->m_log_size < cfg.log_size_limit)) ?
			SHARD_STATE_VALID_D : SHARD_STATE_RETRY_LATER_D;
}

/**
 * @brief Отдельный fiber, реализующий наблюдение за активностью лидера и
 *        организующий перевыборы в случае его длительного отсутствия
 *
 * Данный fiber работает и в режиме HOT STANDBY и в режиме POR но без
 * автоматических перевыборов и с выводом предупреждений в случае длительного
 * отсутствия данных от лидера. Для режима HOT STANDBY это тоже актуально.
 */
static void
raft_watch (va_list _ap)
{
	//
	// Указатель на шард, для которого запущен данный fiber
	//
	Raft* self  = va_arg (_ap, Raft*);

	assert (self);
	assert (self->m_role == SHARD_ROLE_FOLLOWER);
	assert (!self->m_watch || fiber_is_cancelled (self->m_watch));

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили пока fiber
	// не завершится
	//
	// Поскольку ссылка не добавляется в пул autorelease, то при жёсткой
	// остановке нити в fiber_destroy_all ссылка подвиснет. Однако поскольку
	// после fiber_destroy_all процесс может только завершиться через _exit,
	// а шард много памяти не занимает, да и это не последняя ссылка, то
	// бороться за её аккуратное освобождение смысла нет
	//
	[self retain];

	//
	// Запоминаем, что наблюдение за лидером запущено
	//
	self->m_watch = fiber;
	say_info ("%s: shard:%"PRIu16" started", __func__, self->m_id);

	//
	// ... пересчитываем время, в течении которого лидер должен подтвердить
	// полномочия, чтобы не свалиться сразу в режим перевыборов
	//
	raft_deadline_update (self);

	//
	// Опции перевыборов принудительные (ручной режим) и принудительные
	// с предварительным голосованием (автоматический режим)
	//
	int opts = 0;

	//
	// Данный fiber будет работать пока не будет явно завершен
	//
	while (!fiber_is_cancelled (fiber))
	{
		//
		// Гарантируем, что переданные ранее и не обработанные значения
		// периода ожидания перевыборов будут проигнорированы
		//
		if (fiber_flags (fiber)&FIBER_FLAGS_VALUE)
			(void)fiber_getv ();

		//
		// Чистим память нити в начале цикла, так как мы можем переходить сюда
		// с использованием continue не выходя в конец цикла и это единственное
		// место, которое будет гарантировано проходиться при каждой итерации
		//
		fiber_gc ();

		//
		// Проверяем, что ещё не закончилось время ожидания лидера или
		// мы находимся в режимах HOT STANDBY или POR
		//
		if ((ev_now () < self->m_deadline) || (rcvr_mode () != RCVR_MODE_PRIMARY) || (self->m_mode == SHARD_MODE_POR))
		{
			//
			// Ждём пока не истечёт время подтверждения полномочий лидера или
			// ожидание не будет прервано явно с помощью fiber_resume (..., NULL).
			// Других вариантов прерывания ожидания здесь не ожидаем, поэтому
			// исключения не перехватываем
			//
			int r = 0;
			if (ev_now () < self->m_deadline)
				r = fiber_sleep (self->m_deadline - ev_now ());

			//
			// Пауза прервана передачей нового времени ожидания, что означает
			// (авто)голосование с заданной задержкой
			//
			if (r > 0)
			{
				assert (rcvr_mode () == RCVR_MODE_PRIMARY);
				assert (r&(RAFT_FLAGS_SET_DEADLINE|RAFT_FLAGS_SET_DEADLINE_AUTO));

				ev_tstamp deadline = *(ev_tstamp*)fiber_getv ();
				if (deadline < BACKEND_MINTIME)
					deadline = BACKEND_MINTIME;

				opts = r;
				self->m_deadline = ev_now () + deadline;
				continue;
			}

			//
			// Если fiber был прерван, то уходим на проверку прерывания
			//
			if (r < 0)
				continue;

			//
			// Если не были запрошены принудительные перевыборы
			//
			if (!opts)
			{
				//
				// Если по завершении заданного периода времени лидер подтвердил
				// свои полномочия, то снова уходим на проверку завершения работы
				// нити или ожидание сбрасывая флаг принудительных перевыборов
				//
				// Проверяем только если не были запрошены перевыборы, иначе
				// если хоть одна запись придёт в период ожидания перевыборов
				// от лидера (например в режиме POR что-то докачается из его
				// журнала), то перевыборы могут состоятся намного позже, чем
				// ожидалось
				//
				if (ev_now () < self->m_deadline)
					continue;

				//
				// Иначе ожидание завершилось и лидер за это время не прислал
				// подтверждения. Для HOT STANDBY и POR режимов выводим предупреждение,
				// двигаем время ожидания дальше и ждём опять и так пока либо лидер
				// не очнётся, либо пока не запустят принудительные перевыборы
				//
				if ((rcvr_mode () != RCVR_MODE_PRIMARY) || (self->m_mode == SHARD_MODE_POR))
				{
					say_warn ("%s: shard:%"PRIu16" leader seems to be not alive, waiting ...", __func__,
							  self->m_id);
					raft_deadline_update (self);
					continue;
				}
			}

			//
			// Переходим к перевыборам
			//
			if (!opts)
				say_warn ("%s: shard:%"PRIu16" leader seems to be not alive, auto reelection ...",
						   __func__, self->m_id);
			else
				say_info ("%s: shard:%"PRIu16" force%s reelection ...", __func__, self->m_id,
						  (opts&RAFT_FLAGS_SET_DEADLINE_AUTO) ? " auto" : "");
		}

		//
		// Захватываем блокировку до любого этапа работы с шардом в процессе
		// перевыборов для того, чтобы гарантировать завершение всех submit,
		// выполняющихся на шарде
		//
		// Поскольку данный лок захватывается в режиме потери лидера или при
		// принудительном переключении лидера, то нормальной обработке входящих
		// запросов он не мешает, так как при нормальной работе управление
		// всегда находится выше данного участка кода
		//
		// Из-за того, что выполняется синхронизация лога и запись конфигурации,
		// весь последующий код критический и его надо выполнять в режиме
		// исключительной блокировки шарда от параллельных запросов иначе
		// можем получить месиво в логе
		//
		// Поскольку в force_leader мы снимаем данный fiber с ожидания выше
		// с помощью fiber_resume, то либо нас снимут раньше, либо, если мы
		// дошли сюда, то уже и не снимут. Так что никаких спец действий делать
		// не надо, всё и так работает
		//
		// Если в процессе попыток захватить блокировку fiber был остановлен,
		// то прерываем работу освобождая блокировку
		//
		wlock (rcvr_lock (self->m_id));
		if (fiber_is_cancelled (fiber))
		{
			wunlock (rcvr_lock (self->m_id));
			break;
		}

		//
		// Данный блок гарантирует, что перед переходом к голосованию все
		// записи либо сохранены на диске либо перешли в состояние ошибки
		//
		// Каждые cfg.nop_submit_delay мы проверяем лог и если есть записи,
		// которые не сохранены на диске, то ждём ещё cfg.nop_submit_delay
		// секунд
		//
		// Все остальные проверки делаются после wlock и проверки на наличие
		// записей в процессе сохранения для того, чтобы отработали все присланные
		// нам запросы и проверка происходила на логе, по которому больше не будет
		// модификаций
		//
		{
			bool need_wait_more = false;

			struct log_entry* le;
			TAILQ_FOREACH_REVERSE (le, &self->m_log, log_queue, link)
			{
				if (le->flags&LOG_ENTRY_FLAG_PERSIST_IN_PROGRESS)
				{
					need_wait_more = true;
					break;
				}
			}

			if (need_wait_more)
			{
				say_info ("%s: shard:%"PRIu16" log records with PERSIST_IN_PROGRESS "
						  "are found, waiting a bit more ...", __func__, self->m_id);
				self->m_deadline = ev_now () + cfg.nop_submit_delay;
				wunlock (rcvr_lock (self->m_id));
				continue;
			}
		}

		//
		// Проверяем размер лога (и пытаемся его уменьшить за счёт записей, которые
		// не удалось сохранить в журнале или которые можно применить к состоянию
		// шарда и убрать). Если оставшихся записей всё ещё больше или равено лимиту,
		// то данный инстанс стать лидером шарда не может, так как заранее известно,
		// что он не смог получить с предыдущего лидера все записи
		//
		if (raft_log_reduce (self) != SHARD_STATE_VALID_D)
		{
			say_warn ("%s shard:%"PRIu16" log size:%i is exceeded log size limit:%i, "
					  "skip vote", __func__, self->m_id, self->m_log_size, cfg.log_size_limit);

			raft_deadline_update (self);
			wunlock (rcvr_lock (self->m_id));
			continue;
		}

		//
		// Проверяем завершена ли на данном инстансе длительная операция. Если
		// нет, то данный инстанс не торгуется за лидерство, так как не сможет
		// применить новую конфигурацию к себе пока она не завершится
		//
		// Длительная операция может быть уже запущена, хотя размер лога ещё
		// не достиг лимита, или при применении лога может быть запущена новая
		// длительная операция, поэтому данная проверка помещается после
		// проверки размера лога
		//
		if ([self->m_executor opstate] != 0)
		{
			say_warn ("%s shard:%"PRIu16" is doing long operation, skip vote",
					  __func__, self->m_id);

			raft_deadline_update (self);
			wunlock (rcvr_lock (self->m_id));
			continue;
		}

		//
		// Наша копия шарда в невалидном состоянии. Бесполезно пытаться стать
		// лидером
		//
		// FIXME: что будет, если отвалится лидер, с которого мы не успели
		//        полностью загрузить данные и перейти в режим нормальной
		//        работы? Кандидатом нам уже никогда не стать и данные до
		//        конца не загрузить. То есть мы повиснем в бесконечном
		//        ожидании лидера
		//
		{
			i8 state = [self->m_executor state];
			if (state != SHARD_STATE_VALID_D)
			{
				say_error ("%s shard:%"PRIu16" is not in valid state:%"PRIi8,
						   __func__, self->m_id, state);

				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;
			}
		}

		//
		// Если не заданы опции голосования или запущено голосование в
		// автоматическом режиме, то делаем предварительный запрос,
		// пытаясь определить необходимость перевыборов и их возможность
		// для данного инстанса
		//
		// Логика практически такая же как и при собственно голосовании, поэтому
		// подробные комментарии смотри там
		//
		// Данное предварительное голосования за саму необходимость проводить
		// перевыборы хорошо защищает от двух ситуаций:
		//     1) самый неприятный вариант, когда сеть развалилась не полностью,
		//        а частично и, например, два инстанса из трёх не видят друг
		//        друга (ситуация реальная, см. инцидент с etcd в Cloudflare
		//        2 ноября 2020 года, который привёл к отказу системы в течении
		//        6 часов 33 минут). Если один из этих инстансов являлся текущим
		//        лидером, то второй не видя его начнёт голосование поскольку он
		//        перейдёт в новый терм, то выиграет его переключив на себя
		//        тот инстанс, который видят оба. Второй получив ответ с большим
		//        выборным сроком от этого видимого обоим инстанса перейдёт в
		//        режим фолловера, но поскольку нового лидера он не видит, то
		//        через некоторое время сам начнёт процедуру голосования и
		//        перетянет лидерство на себя. И так до устранения проблемы со
		//        связью. То есть кластер будет постоянно переходить в режим
		//        read only и заниматься перевыборами;
		//     2) менее неприятный, но всё же неудобный вариант: при развале
		//        кластера на две и более части в одной или нескольких частях
		//        будут происходить попытки выбора нового лидера с увеличением
		//        выборного срока. При соединении частей кластера обратно, как
		//        и в предыдущем случае, будет происходить подтягивание всех
		//        инстансов до максимально достигнутого выборного срока и как
		//        только это произойдёт будет выбран единственный новый лидер
		//        и всё опять заработает. Но на это время кластер без нужды
		//        будет находиться в режиме read only. Здесь даже проблема не
		//        самом "мигании", а в том, что это "мигание" не понятно для
		//        админов. В самом деле: вроде всё восстановили и должно быть
		//        всё хорошо, а оно вдруг сбоит
		//
		// Обе эти проблемы усугубляются при переезде в облако, когда мы
		// вообще не имеем доступа к оборудованию и не можем повлиять на
		// причины этих проблем и время восстановления
		//
		if (!opts || (opts&RAFT_FLAGS_SET_DEADLINE_AUTO))
		{
			//
			// В режиме POR мы сюда попадать не должны, так как он не
			// предполагает автоматического выбора лидера
			//
			assert (self->m_mode != SHARD_MODE_POR);

			//
			// Обязательно становимся кандидатом в том же выборном сроке, так
			// как нужно установить соединения с потенциальными фолловерами
			//
			raft_as_candidate (self, self->m_term);

			//
			// Считаем что данный инстанс всегда голосует сам за себя
			//
			int votes = 1;

			//
			// Кворум для выбора лидера
			//
			assert ((0 < self->m_peers_count) && (self->m_peers_count <= MAX_SHARD_PEERS));
			int quorum = self->m_peers_count/2 + 1;

			//
			// Предварительно запрашиваем необходимость перевыборов
			//
			if (votes < quorum)
				votes = raft_request_votes (self, votes, quorum, true, NULL);

			//
			// Если число голосов за перевыборы недостаточно или кто-то из
			// голосующих имеет больший выборный срок, то переходим обратно
			// в режим фолловера в том же (!!!) выборном сроке. То есть при
			// отсутствии кворума за перевыборы выборный срок не растёт
			//
			if (votes < quorum)
			{
				say_info ("%s: shard:%"PRIu16" prevote quorum is not reached v/q:%"PRIu8"/%"PRIu8
						  ", fallback into follower role in the same term:%"PRIu64, __func__,
						  self->m_id, votes, quorum, self->m_term);

				raft_as_follower (self, self->m_term, RAFT_RESTART_ALL);
				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;
			}

			//
			// Большинство считает что выборы необходимы, идём дальше
			//
			say_info ("%s: shard:%"PRIu16" prevote quorum reached v/q:%"PRIu8"/%"PRIu8,
					  __func__, self->m_id, votes, quorum);
		}

		//
		// Сбрасываем опции голосования
		//
		// FIXME: при реализации дополнительной опции принудительного сброса
		//        режима в POR сброс опций нужно делать только по завершении
		//        обработки в каждой точке выхода
		//
		opts = 0;

		//
		// Если лидер не подтвердил свои полномочия в заданный срок или нас
		// явно попросили пройти процедуру перевыборов, то переходим в режим
		// кандидата в лидеры в следующем выборном цикле и переходим к
		// перевыборам
		//
		// При вылете лидера, если один из фолловеров стал кандидатом и
		// увеличил свой терм, но опросить все фолловеры не успел, так
		// как предыдущий лидер снова стал доступен (например "мигнула"
		// сеть) и разослал большинству фолловеров новые записи. В этом
		// случае от этих фолловеров на запрос о голосовании придёт отказ
		// по причине того, что их логи длинее лога запросившего. В
		// дальнейшем при добавлении записей предыдущий лидер попытается
		// добавить запись на данный инстанс и получит ответ с большим
		// выборным сроком. После этого он автоматически перейдёт в режим
		// фолловера в новом выборном сроке и в дальнейшем будет выбран
		// лидер с максимальным логом (возможно и старый лидер) в новом
		// выборном сроке и всё опять нормально заработает
		//
		raft_as_candidate (self, self->m_term + 1);
		assert (self->m_vote == 0);

		//
		// В новом выборном цикле голосуем сами за себя
		//
		self->m_vote = cfg_hostname_id ();
		//
		// Сохранение выбора в журнале нужно, чтобы при перезагрузке в процессе
		// перевыборов голос данного инстанса для данного выборного цикла не
		// менялся, так как в каждом выборном цикле каждый инстанс может проголосовать
		// только за одного кандидата и должен гарантировать неизменность выбора
		//
		// Здесь может быть как ошибка записи, так и прерывание записи от другой
		// нити
		//
		switch (raft_wlog_vote (self, self->m_term, self->m_vote))
		{
			//
			// При ошибке записи выводим сообщение. Здесь намеренно пропущен
			// break, обработка будет выполнена аналогично прерыванию записи
			//
			case 0:
				say_error ("%s: shard:%"PRIu16" can't save vote to wlog, fallback "
						   "into follower role", __func__, self->m_id);

			//
			// При перерывании записи сообщение не выводим. В остальном реагируем
			// как при ошибке
			//
			case -1:
				raft_as_follower (self, self->m_term, RAFT_RESTART_ALL);
				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;

			//
			// Всё хорошо, продолжаем работу
			//
			default:
				break;
		}

		//
		// Выборы лидера выполняются в зависимости от режима - для POR простой
		// записью в журнал, для RAFT через голосование. Поскольку для POR
		// автоматического голосования не предусмотрено, то для этого режима
		// переключение шарда в роль лидера это всегда выбор админов. Защита
		// от появления двух и более лидеров только процедурная - администратор
		// должен сам контролировать что происходит. Последствия при этом
		// ограничены: фолловер игнорирует чужого лидера с тем же выборным
		// сроком и остаётся со своим (rcvr_udp_notify_cb)
		//
		{
			//
			// Здесь данный инстанс уже успешно проголосовал сам за себя
			//
			int votes = 1;

			//
			// Кворум для выбора лидера
			//
			int quorum = raft_quorum (self);

			//
			// Максимальный выборный срок ответивших инстансов
			//
			u64 max_term = 0;

			//
			// Если необходимо, то запрашиваем дополнительные голоса у других
			// инстансов шарда
			//
			// Если ожидание кворума будет прервано, то нам здесь вернётся
			// недостаточный кворум, так что можно специально ничего не
			// обрабатывать
			//
			if (votes < quorum)
				votes = raft_request_votes (self, votes, quorum, false, &max_term);

			//
			// Если число голосов недостаточно или кто-то из фолловеров имеет
			// больший выборный срок, то становимся обычным фолловером в
			// максимальном выборном сроке и ждём прихода сообщений от нового
			// лидера или следующих выборов
			//
			// В режиме POR перевод в состояние фолловера автоматически остановит
			// данный fiber, поэтому каких-то дополнительных мер по его остановке
			// здесь предпринимать не надо. Если в этом режиме перевыборы не
			// состоялись, то администратор отвечает за повторный запуск голосования
			// с помощью команды FORCE_LEADER
			//
			if ((votes < quorum) || (self->m_term < max_term))
			{
				say_info ("%s: shard:%"PRIu16" quorum is not reached v/q:%"PRIu8"/%"PRIu8
						  " or got new term:%"PRIu64" (current term:%"PRIu64"), fallback "
						  "into follower role", __func__, self->m_id, votes, quorum,
						  max_term, self->m_term);

				raft_as_follower (self, MAX (self->m_term, max_term), RAFT_RESTART_ALL);
				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;
			}

			//
			// За нас проголосовало большинство фолловеров шарда и не нашлось
			// никого с большим выборным сроком
			//
			say_info ("%s: shard:%"PRIu16" vote quorum reached v/q:%"PRIu8"/%"PRIu8,
					  __func__, self->m_id, votes, quorum);
		}

		//
		// Поскольку в логе уже может находится какая-то устаревшая
		// незакоммиченная конфигурация и перед тем как писать новую
		// нам придётся сначала распространить и применить к себе старую,
		// то переводим шард в режим отложенного применения конфигурации,
		// чтобы не сбить процесс перехода в режим лидера, но при этом
		// основывать свою новую конфигурацию на финальной из лога
		//
		RAFT_APPLY_STATE (self, 0, SHARD_STATE_INITIAL);

		//
		// Перед тем как писать новую конфигурацию коммитим лог, чтобы она легла
		// на полностью определённое состояние шарда. Это необходимо поскольку на
		// фолловере не все записи в логе применены к состоянию шарда
		//
		{
			//
			// Проходим по всем незакоммиченным записям. Это те записи, на которые
			// не было получено кворума предыдущим лидером. Здесь инстансу
			// нужно на них самостоятельно получить кворум и их закоммитить
			//
			// В процессе коммита и применения записей к шарду могла быть
			// запущена длительная операция. При обнаружении этого распространение
			// лога прерываем, данный инстанс пока не может быть лидером
			//
			u64 new_term = 0;
			for (struct log_entry* le = TAILQ_NEXT (self->m_committed, link);
				 le && (self->m_applied == self->m_committed) && ([self->m_executor opstate] == 0);
				 le = TAILQ_NEXT (le, link))
			{
				//
				// Сохраняем запись в логе на минимально необходимом числе
				// инстансов. Если этого сделать не удалось, то прерываем
				// процедуру распространения лога
				//
				// Для режима POR здесь будет подтверждено локальное сохранение
				// записи. Для данного режима этого достаточно
				//
				// Здесь автоматически будут учтены случаи, когда ещё не все
				// записи лога сохранены на диске (мы будем здесь ждать завершения
				// сохранения) или когда произошёл сбой записи уже после предыдущей
				// проверки лога, но ещё до того, как кандидат дошёл до этой
				// записи (в этом случае мы перейдём в режим фолловера)
				//
				if (raft_log_entry_store (self, le, &new_term) == 0)
					break;

				//
				// Коммитим и применяем записи до текущей включительно
				//
				raft_log_commit_to (self, le->ssn);
			}

			//
			// Если удалось распространить на фолловеры весь лог, то пытаемся
			// записать подтверждающую запись сразу на все записи
			//
			if (self->m_committed == TAILQ_LAST (&self->m_log, log_queue))
			{
				//
				// Если записи удалось сохранить на минимально необходимом числе
				// инстансов, то пишем в журнал специальную запись с подтверждением
				// коммита (если запись не является самоподтверждаемой)
				//
				int r = 1;
				if (self->m_committed->scn < self->m_committed->ssn)
					r = raft_wlog_commit (self, self->m_committed);

				//
				// Если возникла проблема записи на диск или нас прервали, то
				// завершаем процедуру распространения лога и переходим в роль
				// фолловера
				//
				if (r <= 0)
				{
					//
					// Если возникла проблема записи на диск, то выводим дополнительное
					// сообщение
					//
					if (r == 0)
						say_error ("%s: shard:%"PRIu16" can't persist commit record "
								   "with ssn:%"PRIu64, __func__, self->m_id, self->m_committed->ssn);

					raft_as_follower (self, MAX (self->m_term, new_term), RAFT_RESTART_ALL);
					raft_deadline_update (self);
					wunlock (rcvr_lock (self->m_id));
					continue;
				}
			}
			//
			// Иначе если не удалось распространить на фолловеры весь лог, то
			// данный инстанс не может стать лидером
			//
			else
			{
				say_warn ("%s: shard:%"PRIu16" can't distribute or commit log, "
						  "fallback into last applied role", __func__, self->m_id);

				//
				// Если необходимо, то переходим в новый выборный срок
				//
				if (self->m_term < new_term)
					raft_set_term (self, new_term);

				//
				// Запускаемся в режиме последней подтверждённой конфигурации
				//
				RAFT_APPLY_STATE (self, 0, SHARD_STATE_VALID);

				//
				// Возвращаемся к ожиданию нового цикла перевыборов или завершаем
				// работу процедуры в зависимости от конфигурации
				//
				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;
			}
		}

		//
		// Здесь никаких длительных операций запущено быть не может
		//
		assert ([self->m_executor opstate] == 0);

		//
		// Всё, наш лог распространён, мы остались в роли кандидата и можем
		// переходить к конструированию и записи новой конфигурации
		//
		say_info ("%s: shard:%"PRIu16" log is commited, generate new sop",
				  __func__, self->m_id);

		//
		// Текущая конфигурация шарда во внутреннем формате
		//
		struct ShardOp* sop = [self sop:cfg_peers_crc ()];

		//
		// Ищем себя в конфигурации
		//
		int i = sop_peer_idx (sop, cfg_hostname_id ());
		//
		// Если в последней ещё не применённой, но распространённой нами конфигурации
		// мы были удалены из конфигурации шарда, то никакую новую конфигурацию не
		// создаём и не распространяем, а применяем последнюю конфигурацию к себе.
		// Это удалит шард с данного инстанса, но мы здесь уже не при чём, пусть
		// остальные как-то договариваются без нас
		//
		if (i < 0)
		{
			say_warn ("%s: shard:%"PRIu16" instance '%s' can't be leader because "
					  "it is not in shard configuration", __func__, self->m_id,
					  cfg_peer_name (cfg_hostname_id ()));

			//
			// Запускаемся в режиме последней подтверждённой конфигурации, что
			// автоматически удалит шард с данного инстанса
			//
			RAFT_APPLY_STATE (self, 0, SHARD_STATE_VALID);

			//
			// Возвращаемся к ожиданию нового цикла перевыборов или завершаем
			// работу процедуры в зависимости от конфигурации
			//
			raft_deadline_update (self);
			wunlock (rcvr_lock (self->m_id));
			continue;
		}

		//
		// Здесь мы себя нашли в конфигурации, устанавливаем себя в качестве
		// лидера если мы им ещё не являемся или ничего не делаем, если уже
		// являемся лидером
		//
		if (i > 0)
			sop_swap_peers (sop, 0, i);

		//
		// Применяем новую конфигурацию к шарду. Если этого сделать не удалось,
		// то возвращаемся к роли фолловера и ждём перевыборов
		//
		// @note Сабмитить конфигурацию надо в универсальном формате, поэтому
		//       перед передачей в метод преобразуем внутренний формат в
		//       универсальный
		//
		// Здесь тоже может придти прерывание нити, но по сути для нас это та
		// же ошибка, так что отдельную обработку не делаем
		//
		{
			if (!raft_submit_sop (self, sop_dup (sop, 0, fiber->pool)))
			{
				say_error ("%s: shard:%"PRIu16" can't submit new sop, fallback into "
						   "last commited configuration", __func__, self->m_id);

				//
				// Запускаемся в режиме последней подтверждённой конфигурации
				//
				RAFT_APPLY_STATE (self, 0, SHARD_STATE_VALID);

				//
				// Возвращаемся к ожиданию нового цикла перевыборов или завершаем
				// работу процедуры в зависимости от конфигурации
				//
				raft_deadline_update (self);
				wunlock (rcvr_lock (self->m_id));
				continue;
			}
		}

		//
		// Здесь мы успешно собрали кворум на новую конфигурацию, поэтому
		// применяем её к себе. В результате этого мы должны стать лидером
		//
		say_info ("%s: shard:%"PRIu16" new sop is submitted, apply it to self",
				  __func__, self->m_id);
		RAFT_APPLY_STATE (self, 0, SHARD_STATE_VALID);
		assert (self->m_role == SHARD_ROLE_LEADER);

		//
		// Больше ничего делать не надо. При переключении в режим лидера будет
		// принудительно разослано UDP-сообщения об изменении конфигурации, а
		// данный fiber будет остановлен
		//
		wunlock (rcvr_lock (self->m_id));
	}

	//
	// Отмечаем завершение процедуры. Чистка памяти будет выполнена автоматически
	// при выходе из неё
	//
	say_info ("%s: shard:%"PRIu16" done", __func__, self->m_id);
	if (self->m_watch == fiber)
		self->m_watch = nil;

	//
	// Освобождаем свою ссылку на шард
	//
	[self release];
}

/**
 * @brief Проверить общие для всех RAFT-запросов условия
 */
static i8
raft_check_request (Raft* _self, struct raft_msg* _mhd)
{
	assert (_self && _mhd);

	//
	// Проверяем заголовок сообщения
	//
	if (!raft_msg_header_is_valid (_mhd))
		return SHARD_STATE_RETRY_LATER_D;

	//
	// Если конфигурации лидера и наша не совпадают, то даём отказ, пока админы
	// не поправят ситуацию
	//
	if (_mhd->cfg_peers_crc != cfg_peers_crc ())
	{
		say_warn ("%s: shard:%"PRIu16" ignore request from leader/candidate "
				  "with incompatible cfg.peer configuration", __func__, _self->m_id);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Проверяем после проверки совпадения конфигурации иначе при смене
	// конфигурации в кластере из-за того, что перезагружаться она может
	// в разное время могут быть ситуации наложения пиров и инстанс может
	// упасть, если проверять до
	//
	assert (_mhd->peer != cfg_hostname_id ());

	//
	// Мы получили RAFT-запрос, когда у нас режим работы вообще не предполагает
	// соединение с кем-то в рамках шарда
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
	{
		say_warn ("%s: shard:%"PRIu16" ignore request from leader/candidate in "
				  "not normal mode", __func__, _self->m_id);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Если данный шард ещё не обработал команду создания шарда и смену режима
	// его работы, загрузив их через feeder, то ему бесполезно слать запросы
	// через RAFT
	//
	if (!raft_is_inited (_self))
	{
		say_warn ("%s: shard:%"PRIu16" ignore request from leader/candidate in "
				  "not inited state", __func__, _self->m_id);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Если мы не находимся в рабочем состоянии, то передаём его запросившему,
	// чтобы он мог на него отреагировать
	//
	// Например после загрузки пока не добрались до конца журнала все запросы
	// будут игнорироваться с этим сообщением. Однако это не гарантирует
	// отстуствие параллельных нитей ожидающих одной и той же записи журнала,
	// так как как только будет получен wlog_cut данная копия шарда перейдёт
	// в рабочее состояние, но загрузка прервана будет только после прихода
	// очередного запроса и поскольку лидер в режиме RAFT и пишет запись в
	// журнал и передаёт её фолловерам, то возможен приход записи по обоим
	// каналам
	//
	i8 state = [_self->m_executor state];
	assert (state <= SHARD_STATE_VALID_D);
	if (state != SHARD_STATE_VALID_D)
	{
		say_info ("%s: shard:%"PRIu16" ignore request from leader/candidate in "
				  "non valid state:%"PRIi8, __func__, _self->m_id, state);
		return state;
	}

	//
	// Если запрос пришёл от лидера из прошлого, то предлагаем ему подойти
	// попозже, когда разберётся с тем, в каком времени он находится
	//
	if (_mhd->term < _self->m_term)
	{
		say_warn ("%s: shard:%"PRIu16" ignore request from stale leader/candidate "
				  "with term %"PRIu64, __func__, _self->m_id, _mhd->term);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Лидер или кандидат не отвечают на запросы от лидера или кандидата
	// в том же выборном цикле
	//
	// Такая ситуация возможна, если два инстанса начинают борьбу за лидерство
	// почти одновременно. В этом случае каждый из них отвечает другому, что не
	// может пока обслуживать его запросы. Это допустимо даже при голосовании,
	// так как всё равно тот, кто не находится в роли фолловера в данном выборном
	// цикле проголосует против запросившего
	//
	if ((_self->m_term == _mhd->term) && (_self->m_role != SHARD_ROLE_FOLLOWER))
	{
		say_warn ("%s: shard:%"PRIu16" ignore request from leader/candidate with "
				  "the same term %"PRIu64, __func__, _self->m_id, _mhd->term);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Применяем закоммиченные записи и, если возможно, то сокращаем размер
	// лога
	//
	if (raft_log_reduce (_self) != SHARD_STATE_VALID_D)
	{
		say_warn ("%s: shard:%"PRIu16" log size: %i is exceeded log size limit: %i",
				   __func__, _self->m_id, _self->m_log_size, cfg.log_size_limit);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Если всё нормально, то запрос можно принимать и работать
	//
	// Принимаем RAFT-запросы даже в режиме POR-синхронизации, так как POR-лидеру
	// может потребоваться принудительно запросить нашу синхронизацию со своим
	// логом (например при ручной смене лидера шарда, чтобы мы закачали с него
	// новую конфигурацию)
	//
	return SHARD_STATE_VALID_D;
}

/**
 * @brief Голосование за необходимость проведения перевыборов
 *
 * Если большинство проголосует за перевыборы то запросивший начнёт их
 * проводить. Если кворум не набирается по причине того, что для большинства
 * лидер ещё активен или они не доступны или имеют более длинные логи, то
 * голосование проводится не будет и кандидат вернётся обратно к роли фолловера
 * не меняя выборного срока с переходом в конец очереди на голосование.
 *
 * Так что если инстанс получил кворум на предварительном этапе голосования,
 * то у него есть все шансы его выиграть. Текущему лидеру голосование всегда
 * подтверждается, поэтому в случае потери лидерства из-за временного фриза
 * лидер может повторно выполнить голосование и переизбраться гораздо раньше,
 * чем выйдет срок ожидания. Другие инстансы так сделать не могут.
 */
static void
raft_prevote_cb (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data _unused_)
{
	struct Raft*          self = raft_getSelf (_msg);
	struct raft_msg_vote* msg  = MSG_CAST (struct raft_msg_vote, _msg);

	say_debug ("%s: shard:%"PRIu16" request from %s with term:%"PRIu64
			   " (local term:%"PRIu64")", __func__, self->m_id,
			   cfg_peer_name (msg->header.peer), msg->header.term, self->m_term);

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// Отвечаем положительно только если являемся фолловером
		//
		if (self->m_role == SHARD_ROLE_FOLLOWER)
		{
			//
			// Если это запрос от текущего лидера, то сразу подтверждаем его
			// полномочия
			//
			if ((msg->header.peer == self->m_peers[0]) && (msg->header.term == self->m_term))
			{
				state = 1;
			}
			//
			// Остальные идут по специальному протоколу
			//
			else
			{
				//
				// Дедлайн отсутствия сообщений от лидера
				//
				ev_tstamp deadline = ev_now () - leader_timeout ();

				//
				// Данный инстанс подтверждает необходимость выборов нового лидера
				// если он сам не является лидером или кандидатом и если он не видит
				// лидера в течении заданного времени
				//
				// Отсутствие лидера определяем по времени прихода последнего UDP-сообщения
				// от него, так как проверка самого прокси-соединения выполняется относительно
				// редко и соединение с лидером формально может ещё присутствовать, хотя
				// срок прихода UDP-сообщения от него уже истёк
				//
				// Здесь используем параллельный механизм контроля лидера, так как
				// он выполняется чаще, чем присылка подтверждающих NOP через журнал
				//
				if (rcvr_leader_alive (self->m_id) < deadline)
				{
					//
					// Последняя запись в нашем логе (не важно, закоммиченная или нет)
					//
					struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_queue);

					//
					// Проверяем, что кандидат, запросивший голосование, не является
					// худшим лидером чем мы сами. Это нужно, чтобы он не начинал
					// голосование если мы имеем более полный набор данных и являемся
					// лучшим лидером (это не является 100% гарантией что он не
					// начнёт выборы в конфигурации шарда с более чем 3-мя инстансами,
					// но в случае наиболее распространённой 3-х инстансной конфигурации
					// это даст 100% гарантию что из оставшихся двух инстансво после
					// потери лидера выборы выиграет инстанс с более полным набором
					// данных)
					//
					if ((last_le->term < msg->last_term) || ((last_le->term == msg->last_term) && (last_le->ssn <= msg->last_ssn)))
						state = 1;
				}
			}
		}
	}

	//
	// Поскольку данный запрос выполняется не часто то для разборок с
	// проблемами голосования выводим результат
	//
	say_info ("%s: shard:%"PRIu16" request from %s with term:%"PRIu64" "
			  "(local term:%"PRIu64") vote:%"PRIi8, __func__, self->m_id,
			  cfg_peer_name (msg->header.peer), msg->header.term, self->m_term,
			  state);

	//
	// Отправляем кандидату наше решение
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Запрос о голосовании за кандидата
 *
 * Разрешаем присылать данное сообщение любому лидеру, в том числе и работающему
 * в режиме POR для того, чтобы мы могли принудительно менять лидера в этом режиме
 * среди фолловеров.
 *
 * Данный обработчик должен запускаться в режиме исключительной блокировки шарда
 * IPROTO_WLOCK, так как в процессе будет выполняться запись данных в журнал с
 * ожиданием и нам нужно гарантировать, что пока она не завершиться и не будет
 * полностью определён голос для данного инстанса параллельный запрос на
 * голосование не будет выполняться. Иначе может получиться, что инстанс
 * проголосует одновременно за нескольких кандидатов, что приведёт к расхождению
 * журналов на разных инстансах.
 *
 * Заодно флаг IPROTO_WLOCK гарантирует нам, что пока не завершатся все запросы
 * на добавление записей в лог на данном инстансе и лог не будет полностью
 * определён голосование не начнётся и пока оно не завершится другие запросы к
 * шарду выполняться не будут.
 */
static void
raft_vote_cb (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data _unused_)
{
	struct Raft*          self = raft_getSelf (_msg);
	struct raft_msg_vote* msg  = MSG_CAST (struct raft_msg_vote, _msg);

	say_debug ("%s: shard:%"PRIu16" request from %s with term:%"PRIu64
			   " (local term:%"PRIu64")", __func__, self->m_id,
			   cfg_peer_name (msg->header.peer), msg->header.term, self->m_term);

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// Если нас запросил о голосе инстанс с большим выборным циклом, то
		// становимся фолловером в этом цикле
		//
		// Если мы были лидером, то данный запрос сделает нас фолловером и мы
		// начнём голосование в новом выборном цикле и проголосуем за нового
		// лидера, если наш лог не длинее его лога, либо, если наш лог длиннее,
		// то выждем заданное время и сами запустим голосование в следующем
		// выборном цикле
		//
		// Если мы закачивали данные с лидера, то данный запрос остановит
		// закачку и мы перейдём в режим ожидания завершения голосования и
		// либо явного прихода новой конфигурации от лидера с помощью запроса
		// append, либо запроса на закачку данных с нового лидера. Если запрос
		// append не сможет добавить конфигурацию из-за недокачанного лога, то
		// закачка начнётся заново с нового лидера (того, кто прислал запрос
		// append) и мы по любому догоним его и загрузим новую конфигурацию
		// и продолжим нормальную работу в шарде
		//
		// В случае, если фолловеры в режиме POR грузили данные с лидера и
		// отстали от него, а тот перешёл в режим RAFT и получил запросы на
		// изменение данных от клиентов, то лидер получит отказ от фолловеров,
		// вернёт ошибку клиентам и перейдёт в режим ожидания голосования.
		// Если за время ожидания голосования бывшим лидером фолловеры ещё
		// не успеют скачать с него данные, то лидер начнёт запрашивать
		// голоса от фолловеров и в процессе этого прервёт загрузку и получит
		// от них голоса. Однако при попытке распространить свой лог или записать
		// конфигурацию он получит от них отказ и при этом запустит закачку
		// данных с себя дальше. Сам лидер при этом вернётся обратно в режим
		// фолловера и будет ждать следующих выборов. Если фолловеры снова не
		// успеют загрузить данные, то он опять пришлёт запрос на голосование
		// и т.д. Это будет повторяться до тех пор, пока все данные с лидера
		// не будут загружены на большинство фолловеров. После этого лидер
		// наконец получит голоса и сможет распространить лог и записать
		// конфигурацию и шард снова заработает. С учётом того, что попытки
		// перевыборов не долбят инстансы непрерывно такое поведение нас
		// устраивает
		//
		// Поскольку пока лидера нет бессмысленно с кем-то синхронизироваться,
		// то никакие соединения кроме слежения за лидером здесь не запускаем
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, RAFT_RESTART_NOTHING);

		//
		// Если мы уже проголосовали то наш голос не меняется
		//
		if (self->m_vote > 0)
		{
			//
			// С учётом того, что state == SHARD_STATE_VALID == 0, то в случае,
			// если ранее мы проголосовали за другого, то за запросившего мы не
			// голосуем
			//
			if (self->m_vote == msg->header.peer)
			{
				//
				// Отмечаем, что потенциальный лидер подтвердил свои полномочия.
				// Это нужно чтобы в процессе перевыборов не запускались перевыборы
				// на проголосовавших за кого либо инстансах
				//
				raft_deadline_update (self);

				//
				// Если нас повторно опрашивает инстанс, за который мы уже
				// голосовали, то подтверждаем свой голос
				//
				state = 1;
			}
		}
		//
		// Если мы ещё не голосовали, то голосуем
		//
		else
		{
			//
			// Последняя запись в нашем логе (не важно, закоммиченная или нет)
			//
			struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_queue);

			//
			// Проверяем, что кандидат, запросивший голосование, является лучшим
			// лидером чем мы сами
			//
			// <citate page = 8>
			// Raft determines which of two logs is more up-to-date by comparing
			// the index and term of the last entries in the logs. If the logs
			// have last entries with different terms, then the log with the
			// later term is more up-to-date. If the logs end with the same
			// term, then whichever log is longer is more up-to-date
			// </citate>
			//
			// При сравнении ssn используем <= потому, что из двух равных
			// выигрывает тот, кто первый запросил голосование
			//
			// С учётом того, что state == SHARD_STATE_VALID == 0, то в случае,
			// если наш лог старше, то мы за кандадита не голосуем. Так же мы
			// не голосуем за него, если мы не смогли сохранить свой голос в
			// журнале
			//
			if ((last_le->term < msg->last_term) || ((last_le->term == msg->last_term) && (last_le->ssn <= msg->last_ssn)))
			{
				//
				// Отмечаем, что потенциальный лидер подтвердил свои полномочия.
				// Это нужно чтобы в процессе перевыборов не запускались перевыборы
				// на проголосовавших за кого либо инстансах. Делаем это до записи
				// голоса в журнал, так как нам нужно, чтобы если мы потенциально
				// отвечаем положительно, то наши собственные перевыборы не
				// стартовали пока голос сохраняется в журнале. Здесь это можно
				// сделать, так как либо наш голос будет сохранён в журнале и мы
				// должны остаться фолловером, либо наш голос не будет сохранён
				// и тогда мы не можем быть ни лидером ни кандидатом по причине
				// нерабочего журнала. В общем кто первый запросил голоса, того
				// и тапки
				//
				raft_deadline_update (self);

				//
				// Если голос удалось записать в журнал, то запоминаем его и
				// сообщаем положительный ответ кандидату
				//
				if (raft_wlog_vote (self, self->m_term, msg->header.peer) == 1)
				{
					self->m_vote = msg->header.peer;
					state = 1;
				}
				//
				// Иначе выводим в лог сообщение об ошибке и за кандидата не
				// голосуем (так как state == SHARD_STATE_VALID == 0)
				//
				else
				{
					say_error ("%s: shard:%"PRIu16" can't save vote:%s to wlog",
							   __func__, self->m_id, cfg_peer_name (self->m_vote));
				}
			}
		}
	}

	//
	// Поскольку данный запрос выполняется не часто то для разборок с
	// проблемами голосования выводим результат
	//
	say_info ("%s: shard:%"PRIu16" request from %s with term:%"PRIu64
			  " (local term:%"PRIu64") vote:%"PRIi8, __func__, self->m_id,
			  cfg_peer_name (msg->header.peer), msg->header.term, self->m_term,
			  state);

	//
	// Отправляем кандидату наше решение
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Запрос на добавление записи от лидера
 *
 * Поскольку периодически лидер рассылает APPEND сообщения с nop, которые
 * так же пишутся в журнал и выстраиваются в лог, то выдумывать специальные
 * keepalive сообщения не требуется.
 *
 * Данная функция вызывается только если лидер находится в режиме RAFT. В
 * режиме POR нам могут приходить только запросы на голосование.
 */
static void
raft_append_cb (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data _unused_)
{
	struct Raft*            self = raft_getSelf (_msg);
	struct raft_msg_append* msg  = MSG_CAST (struct raft_msg_append, _msg);

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// Отмечаем, что лидер подтвердил свои полномочия
		//
		raft_deadline_update (self);

		//
		// При смене выборного срока подстраиваемся под лидера,
		// приславшего запись
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, RAFT_RESTART_ALL);

		//
		// Добавляем запись в журнал, с установкой флага автоматического
		// применения при получении подтверждающей записи
		//
		switch (raft_append (self, LOG_ENTRY_FLAG_AUTO_APPLY, msg->scn, msg->prev_term,
							 msg->ssn, msg->term, msg->tag, msg->tm, msg->len, msg->data))
		{
			//
			// Запись успешно добавлена
			//
			case RAFT_APPEND_SUCCESS:
				//
				// Проверяем наличие загрузки данных с лидера и останавливаем
				// её если есть. Она больше не нужна, так как мы догнали лидера
				// и можем теперь получать записи только через append_cb
				//
				// При этом до тех пор, пока от лидера не пришёл запрос append
				// и мы не подтвердили, что можем добавить его себе в журнал
				// загрузка через recovery_row должна продолжаться. Поэтому
				// неизбежны ситуации, когда запись будет поступать по двум
				// каналам связи одновременно
				//
				if (self->m_load_from != 0)
				{
					say_info ("%s: stop loading from: %s", __func__,
							  cfg_peer_name (self->m_load_from));
					raft_load_stop (self);
				}
				//
				// Отмечаем время записи, чтобы отложить генерацию NOP HB
				// при переключении в лидера
				//
				// Здесь используем именно время записи, так как с помощью
				// append лидер присылает только свежесозданные записи
				//
				rcvr_shard_tm (msg->iproto.shard_id, msg->tm);
				state = 1;
				break;

			//
			// Запись не добавлена из-за того, что она находится в прошлом.
			// Невозможно ни подтвердить данную запись ни диагностировать
			// ошибку. Так что отправляем лидеру 0, постепенно лидер доберётся
			// до тех записей, что есть у нас и тогда либо продолжим нормально
			// добавлять записи, либо уйдём в ошибку из-за несовпадения журналов
			//
			// При этом ни останавливать ни запускать загрузку через recovery_row
			// не имеет никакого смысла, так как вообще не понятно что там на
			// лидере находится
			//
			case RAFT_APPEND_IN_PAST:
				state = 0;
				break;

			//
			// Обнаружена "дырка" в журнале, нужна синхронизация с лидером.
			// Запись не подтверждаем но вместе с этим запускаем загрузку
			// данных с лидера с последнего закоммиченного состояния
			//
			case RAFT_APPEND_IN_FUTURE:
				//
				// Запускаем загрузку только если её нет. Иначе ничего делать
				// не нужно, она уже и так идёт
				//
				if (self->m_load_from == 0)
				{
					//
					// На случай, если данный инстанс сильно отстал от лидера
					// переводим его в начальное состояние, чтобы дать возможность
					// остальному коду отложить применение полученных данных до
					// момента полной их загрузки
					//
					// С точки зрения данной копии шарда этот переход позволяет
					// отложить применение загружаемых конфигураций до получения
					// всех данных (так как смен конфигурации может быть не одна,
					// а среагировать нам нужно только на финальную)
					//
					RAFT_APPLY_STATE (self, LOG_ENTRY_FLAG_AUTO_APPLY, SHARD_STATE_INITIAL);

					say_info ("%s: start loading from: %s", __func__,
							  cfg_peer_name (msg->header.peer));
					raft_load_start (self, msg->header.peer);
				}
				state = 0;
				break;

			//
			// Ошибка сохранения записи в локальный журнал или ожидание
			// сохранения записи было прервано, запись просто не подтверждаем
			//
			case RAFT_APPEND_WLOG_FAIL:
			case RAFT_APPEND_ABORT:
				state = 0;
				break;

			//
			// Фатальная ошибка журнала
			//
			default:
				state = SHARD_STATE_INVALID_WLOG_MISMATCH_D;
				break;
		}
	}

	//
	// Возвращаем результат добавления записи в лог
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Инициализация шарда заданной конфигурацией
 */
static Raft*
raft_init_with_sop (Raft* _self, const struct ShardOp* _sop)
{
	assert (_self);
	assert (_self->m_committed == NULL);
	assert (_sop);
	assert (_sop->type == 0);

	//
	// Режим синхронизации
	//
	_self->m_mode = _sop->mode;

	//
	// Выборный цикл, в котором создана применённая к шарду конфигурация
	//
	_self->m_sterm = _sop->sterm;

	//
	// Список инстансов
	//
	_self->m_peers_count = sop_peers_count (_sop);
	if (_self->m_peers_count > MAX_SHARD_PEERS)
		panic ("%s: shard:%"PRIu16" peer count of sop:%i exceeded limit: %i",
				__func__, _self->m_id, _self->m_peers_count, MAX_SHARD_PEERS);

	//
	// Инициализируем список инстансов. Здесь не обязательно все инстансы будут
	// соответствовать локальной конфигурации. Итоговая проверка на валидность
	// конфигурации по конфигурации инстанса будет выполнена позже, при переводе
	// шарда в финальное состояние
	//
	{
		struct vbuf peers;
		vbuf_ro (&peers, sop_peers (_sop), sop_peers_size (_sop));
		for (int i = 0; i < _self->m_peers_count; ++i)
		{
			_self->m_peers[i] = (_sop->peers_crc == 0) ? cfg_peer_id (vbuf_read_u8cstring (&peers)) :
														 vbuf_read_u8 (&peers);
		}
	}

	//
	// Вычисляем собственное смещение для голосования
	//
	raft_deadline_tail_update (_self);

	//
	// Текущий выборный цикл шарда совпадает с максимальным выборным циклом из
	// того, в котором была создана его конфигурация или последняя закоммиченная
	// запись шарда
	//
	_self->m_term = MAX (_sop->sterm, _sop->term);

	//
	// Накопленная контрольная сумма шарда
	//
	_self->m_run_crc = _sop->run_crc;
	//
	// Время подсчёта контрольной суммы выставляем в текущее время, чтобы
	// не пугать админов нереальными значениями run_crc_lag если шард
	// загружается из снапшота + журналов, в которых нет ни одной команды
	// run_crc и нельзя проставить время сверки
	//
	_self->m_run_crc_log.verify_tstamp = ev_now ();

	//
	// Создаём "закоммиченную" и "применённую" псевдо-запись в логе
	//
	// Это либо команда создания шарда из лога и тогда _sop->scn == 0, но сама
	// команда создания имеет ssn == 1. Либо команда загрузки шарда из снапшота
	// и тогда _sop->scn > 0, а ssn записи равен _sop->scn
	//
	// FIXME: проверить корректность условия ssn == _sop->scn
	//
	_self->m_applied = _self->m_committed =
			raft_log_entry_alloc_dummy (_self, _sop->prev_term, _sop->scn, _sop->term);

	//
	// Проверяем наличие вкомпилированного модуля, который реализует управление
	// состоянием шарда
	//
	struct tnt_module* m = module (sop_module (_sop));
	if (!m || !m->create)
		panic ("%s: shard:%"PRIu16" can't find module '%s' or module doesn't "
				"define create function", __func__, _self->m_id, sop_module (_sop));

	//
	// Создаём объект управления внутренним состоянием шарда
	//
	_self->m_executor = m->create (_self);

	return _self;
}

/**
 * @brief Для использования в recover_row определяем функцию, которая возвращает
 *        запись с учётом возможного прерывания нити в результате применения
 *        записи к шарду
 */
static inline const struct row_v14*
raft_return_row (Raft* _self, const struct row_v14* _row)
{
	assert (_self);

	//
	// При возврате NULL загрузка для данного шарда будет остановлена
	// автоматически, поэтому здесь просто обнуляем идентификатор
	// инстанса, с которого идёт загрузка
	//
	if (!_row)
		_self->m_load_from = 0;

	return _row;
}

/**
 * @brief Обработать запись из снапшота
 *
 * Данная функция является частью recovery_row.
 */
static const struct row_v14*
raft_append_snap (Raft* _self, const struct row_v14* _row, u32 _flags)
{
	assert (_self);
	assert (_row);

	//
	// "Начало" снапшота. Данная команда ни на что не влияет, просто
	// пропускаем
	//
	if (_row->tag == (snap_initial|TAG_TYPE_SNAP))
		return raft_return_row (_self, _row);

	//
	// "Завершение" снапшота
	//
	// Если нам прислали эту команду, значит мы находимся в списке загрузчика
	// на передачу данных
	//
	// snap_final не обязательно приходит вместе с snap_initial, так как
	// log_io_rpool.m/Recovery создаёт шарды в процессе загрузки снапшота,
	// когда запись snap_initial уже обработана. При этом snap_final будет
	// разослан по всем загружаемым через определённый загрузчик шардам,
	// если они не отфильтрованы на загрузчике и поэтому данная запись
	// может придти в том числе и шардам, которые уже начали нормальную
	// работу
	//
	if (_row->tag == (snap_final|TAG_TYPE_SNAP))
	{
		//
		// Здесь шард не обязательно будет уже настроен, так как могло
		// придти UDP сообщение о создании шарда, но на лидере в последнем
		// снапшоте его может не быть, так как он был создан позже и мы
		// получим команду его создания из лога
		//
		if (raft_is_inited (_self))
		{
			//
			// Проверяем, что в момент прихода данной записи инициализированный
			// шард ещё не получивший ни одной записи из лога полностью загружен
			// из снапшота (ранее пришла команда shard_final или не было ни
			// одной записи снапшота, если пришла только команда shard_create
			// из лога и был загружен пустой снапшот из другого инстанса)
			//
			// Для шардов уже начавших загрузку данных из лога проверки не делаем,
			// всё уже было проверено ранее
			//
			if ((_self->m_applied->flags&LOG_ENTRY_FLAG_DUMMY) &&
				(_self->m_applied->tag != TAG_TYPE_XLOG) &&
				(_self->m_applied->scn < _self->m_applied->ssn))
			{
				say_error ("%s: shard:%"PRIu16" row:%s is not allowed without "
						   "previous row:snap/shard_final", __func__, _self->m_id,
						   xlog_tag_to_a (_row->tag, NULL));
				RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID);
				return raft_return_row (_self, NULL);
			}
		}

		return raft_return_row (_self, _row);
	}

	//
	// Если данный шард уже ждёт записи из лога, то любые записи снапшота
	// пропускаем
	//
	if (raft_is_inited (_self) &&
		(!(_self->m_applied->flags&LOG_ENTRY_FLAG_DUMMY) ||
		  (_self->m_applied->tag == TAG_TYPE_XLOG)))
	{
		return raft_return_row (_self, _row);
	}

	//
	// Записи о создании шарда
	//
	if ((_row->tag == (shard_create|TAG_TYPE_SNAP)) ||
		(_row->tag == (shard_create|TAG_TYPE_XLOG)))
	{
		//
		// Повторные записи о создании шарда просто пропускаем
		//
		if (raft_is_inited (_self))
			return raft_return_row (_self, _row);
	}
	else
	{
		//
		// Остальные записи снапшота могут приходить только при ранее
		// инициализированном шарде
		//
		if (!raft_is_inited (_self))
		{
			say_error ("%s: shard:%"PRIu16" row:%s is not allowed without "
					   "previous snap/shard_create", __func__, _self->m_id,
					   xlog_tag_to_a (_row->tag, NULL));
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID);
			return raft_return_row (_self, NULL);
		}

		//
		// Если шард инициализирован, то из снапшота сюда должны доходить
		// только записи с таким же scn. Это должно гарантироваться кодом
		// reader_load
		//
		assert (_self->m_applied->scn == _row->scn);
		//
		// Снапшот должен грузиться
		//
		assert (_self->m_applied->tag == TAG_TYPE_SNAP);

		//
		// Если это повтор загрузки снапшота, то пропускаем
		//
		if (_row->ssn <= _self->m_applied->ssn)
			return raft_return_row (_self, _row);
	}

	//
	// Если запись ещё не сохранена локально
	//
	if (!(_flags&LOG_ENTRY_FLAG_PERSIST))
	{
		//
		// Если это команды shard_create и shard_final из снапшота, то
		// заменяем тип тэга и ssn и сохраняем как есть
		//
		if ((_row->tag == (shard_create|TAG_TYPE_SNAP)) ||
			(_row->tag == (shard_final |TAG_TYPE_SNAP)))
		{
			struct row_v14 row = *_row;
			row.tag = (_row->tag&TAG_MASK)|TAG_TYPE_XLOG;
			row.len = 0;

			//
			// Данные исходной записи присоединяем как дополнительные
			//
			struct iovec iov[] = {{(void*)_row->data, _row->len}};

			//
			// Сохраняем запись в журнале с новым заголовком
			//
			if (raft_wlog_row (&row, iov, nelem (iov)) != 1)
			{
				say_error ("%s: shard:%"PRIu16" can't store row:%s locally",
						   __func__, _self->m_id, xlog_tag_to_a (_row->tag, NULL));
				return raft_return_row (_self, NULL);
			}
		}
		//
		// Остальные записи из снапшота сохраняем оборачивая в
		// snap_data|TAG_TYPE_XLOG с сохранением ssn для контроля
		// при обратной загрузке
 		//
		else if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
		{
			struct row_v14 row = *_row;
			row.tag = snap_data|TAG_TYPE_XLOG;
			row.len = 0;

			//
			// Исходный тэг записи и её данные присоединяем как дополнительные
			//
			struct iovec iov[] =
				{
					{(void*)&_row->tag, sizeof (_row->tag)},
					{(void*)_row->data, _row->len         }
				};

			//
			// Сохраняем запись в журнале с новым заголовком
			//
			if (raft_wlog_row (&row, iov, nelem (iov)) != 1)
			{
				say_error ("%s: shard:%"PRIu16" can't store row:%s locally",
						   __func__, _self->m_id, xlog_tag_to_a (_row->tag, NULL));
				return raft_return_row (_self, NULL);
			}
		}
		//
		// Записи снапшота из лога другого инстанса просто сохраняем себе как
		// есть. Здесь же будет сохранены и просто записи из лога другого
		// инстанса
		//
		else
		{
			if (raft_wlog_row (_row, NULL, 0) != 1)
			{
				say_error ("%s: shard:%"PRIu16" can't store row:%s locally",
						   __func__, _self->m_id, xlog_tag_to_a (_row->tag, NULL));
				return raft_return_row (_self, NULL);
			}
		}

		//
		// Запись сохранена локально
		//
		_flags |= LOG_ENTRY_FLAG_PERSIST;
	}

	//
	// Новые записи снапшота должны идти строго последовательно даже
	// при загрузке из лога. Но проверяем это только после сохранения
	// в журнале, иначе проверка следующей записи произойдёт до того,
	// как будет сохранена предыдущая и возкнет ошибка. Здесь должны
	// проверяться и записи shard_final тоже
	//
	if (raft_is_inited (_self))
	{
		if ((_self->m_applied->ssn + 1) != _row->ssn)
		{
			say_error ("%s: shard:%"PRIu16" row:%s gap between prev ssn:%"PRIu64
					   " and new ssn:%"PRIu64" found", __func__, _self->m_id,
					   xlog_tag_to_a (_row->tag, NULL), _self->m_applied->ssn,
					   _row->ssn);
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_INVALID);
			return raft_return_row (_self, NULL);
		}
	}

	//
	// Команда shard_final омечает, что снапшот загружен и шард ожидает
	// данные из лога
	//
	if ((_row->tag == (shard_final|TAG_TYPE_SNAP)) ||
		(_row->tag == (shard_final|TAG_TYPE_XLOG)))
	{
		//
		// Переключаем состояние шарда
		//
		if (_flags&LOG_ENTRY_FLAG_SOURCE_LOCAL)
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_LOCAL_XLOG);
		else
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_REMOTE_XLOG);

		//
		// ОБЯЗАТЕЛЬНО!!! устанавливаем ssn в состояние равенства с scn,
		// чтобы лидер после загрузки из снапшота мог корректно продолжить
		// последовательность ssn без разрывов по отношению к предыдущему
		// логу
		//
		_self->m_applied->ssn = _self->m_applied->scn;
		_self->m_applied->tag = TAG_TYPE_XLOG;
		return raft_return_row (_self, _row);
	}

	//
	// Применяем запись к шарду
	//
	// FIXME: надо ли проверять, что шард не перешёл в невалидное состояние
	//        после применения записи?
	//
	raft_apply (_self, _flags, 0, _row->tag, _row->len, _row->data);

	//
	// Отмечаем ssn обработанной записи для трека снапшота
	//
	_self->m_applied->ssn = _row->ssn;

	//
	// Для команд создания шарда переключаем его состояние. Это можно
	// сделать только здесь, после того, как шард будет инициализирован
	//
	// FIXME: если началась загрузка снапшота с другого инстанса и она не
	//        была корректно закончена и данный инстанс был перезапущен
	//        и продолжил загрузку то до окончания загрузки статус будет
	//        LOCAL_SNAP, вместо REMOTE_SNAP. Ничего страшного, но не
	//        красиво
	//
	if ((_row->tag == (shard_create|TAG_TYPE_SNAP)) ||
		(_row->tag == (shard_create|TAG_TYPE_XLOG)))
	{
		if (_flags&LOG_ENTRY_FLAG_SOURCE_LOCAL)
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_LOCAL_SNAP);
		else
			RAFT_APPLY_STATE (_self, _flags, SHARD_STATE_REMOTE_SNAP);
	}

	//
	// Обновляем время прихода записи на случай, если данный инстанс
	// после загрузки станет лидером шарда, чтобы не генерировать
	// лишний nop. Мешает повторяемости тестов, да и в принципе не
	// нужно
	//
	rcvr_shard_tm (_self->m_id, ev_now ());
	return raft_return_row (_self, _row);
}

-(id)
init_with_id:(u16)_id
{
	[super init];

	//
	// Изначально никакого объекта состояния к шарду не привязано, так как
	// неизвестно что будет представлять собой шард, пока он не инициализирован
	// какой-либо конфигурации
	//
	m_executor = nil;

	//
	// Идентификатор шарда
	//
	m_id = _id;

	//
	// Новый шард всегда запускается в режиме фолловера
	//
	m_role = SHARD_ROLE_FOLLOWER;

	//
	// Режим работы
	//
	m_mode = SHARD_MODE_POR;

	//
	// К шарду ещё не применена ни одна конфигурация
	//
	m_sterm = 0;

	//
	// Конфигурации инстансов пуста
	//
	m_peers_count = 0;
	memset (m_peers, 0, sizeof (m_peers));
	memset (m_cpeers, 0, sizeof (m_cpeers));

	//
	// Текущий выборный цикл не определён
	//
	m_term = 0;

	//
	// Инициализируем сбор статистики для шарда
	//
	m_statbase = -1;
	{
		char buf[128];
		snprintf (buf, sizeof (buf) - 1, "shard_%"PRIu16, _id);
		m_statbase = stat_register_any (buf, raft_stat_cb, self, g_raft_stat_ops, nelem (g_raft_stat_ops));
	}

	//
	// Контрольные суммы шарда пустые
	//
	m_run_crc = 0;
	memset (&m_run_crc_log, 0, sizeof (m_run_crc_log));
	m_run_crc_submit_ts = 0;
	m_run_crc_submit_count = 0;
	m_run_crc_submit = nil;

	//
	// Инициализируем наш текущий выбор в неопределённое значение
	//
	m_vote = 0;

	//
	// Смещение ещё не рассчитано
	//
	m_deadline_tail = 0;

	//
	// Ни одного сообщения от лидера не получено
	//
	m_deadline = 0;

	//
	// Контрольных сумм тоже нет
	//
	m_last_crc_ssn = 0;

	//
	// Инициализируем пустую очередь задписей на диск
	//
	TAILQ_INIT (&m_wlog_queue);
	cond_init (&m_wlog_queue_sync);

	//
	// Нитей сохранения журнала на диске ещё нет
	//
	bzero (m_wlog_queue_workers, sizeof (m_wlog_queue_workers));

	//
	// Инициализируем пустой лог записей RAFT
	//
	TAILQ_INIT (&m_log);
	m_log_size = 0;

	//
	// Никаких применённых записей нет, даже заглушки
	//
	m_applied = NULL;

	//
	// Никаких закоммиченных записей нет, даже заглушки
	//
	m_committed = NULL;

	//
	// Записей нет, нет и времени, когда с ними что-то сделали
	//
	m_last_tm      = 0.0;
	m_committed_tm = 0.0;
	m_applied_tm   = 0.0;

	//
	// Для шарда никакие служебные нити не запущены
	//
	m_watch = nil;

	//
	// Загрузки с другого инстанса нет
	//
	m_load_from = 0;

	return self;
}

-(void)
stop
{
	//
	// Остановленный шард всегда исполняет роль фолловера. Смену режима
	// делаем до остановки нитей, чтобы они могли корректно отреагировать
	// на потерю лидерства
	//
	m_role = SHARD_ROLE_FOLLOWER;

	//
	// Прерываем все нити сохранения данных в лог и обработки запросов
	//
	raft_waiters_break (self, 0);

	//
	// Останавливаем fiber загрузки
	//
	raft_load_stop (self);

	//
	// Останавливаем fiber слежения за лидером
	//
	raft_watch_stop (self);

	//
	// Закрываем все соединения без их переустановки
	//
	raft_reconnect (self, false);

	//
	// Останавливаем нити сохранения записей на диск
	//
	for (int i = 0; i < nelem (m_wlog_queue_workers); ++i)
	{
		if (m_wlog_queue_workers[i])
			fiber_cancel (m_wlog_queue_workers[i]);
	}
	bzero (m_wlog_queue_workers, sizeof (m_wlog_queue_workers));

	//
	// Чистим очередь записей для сохранения на диске, если
	// осталась
	//
	raft_wlog_queue_cleanup (&self->m_wlog_queue);
}

-(id)
free
{
	//
	// Шард НЕ должен быть зарегистрирован в глобальной таблице
	//
	assert (rcvr_shard (m_id) != self);

	//
	// Удаляем блок статистики для шарда
	//
	if (m_statbase > -1)
		stat_unregister (m_statbase);

	//
	// Шард должен быть полностью остановлен
	//
#ifndef NDEBUG
	{
		struct log_entry* le;
		TAILQ_FOREACH (le, &m_log, link)
			assert (TAILQ_EMPTY (&le->waiters));
	}

	for (int i = 0; i < nelem (m_cpeers); ++i)
		assert (!m_cpeers[i]);
#endif
	assert (!m_watch);
	assert (m_load_from == 0);

	//
	// Очищаем лог. Поскольку у нас записи управляются ссылками, то удаление
	// из лога не обязательно приводит к удалению записи. Она может держаться
	// процессом сохранения записи на диск. В этом случае запись будет удалена
	// из памяти как только сохранение записи на диск завершиться. Это позволяет
	// сделать пул нитей сохранения записей на диск независимым от шардов и
	// гарантировать, что в них не будет падений программы даже если шарда,
	// запросившего сохранение записи уже нет в памяти
	//
	{
		struct log_entry* le;
		struct log_entry* t;
		TAILQ_FOREACH_SAFE (le, &m_log, link, t)
			raft_log_entry_remove (self, le, LOG_ENTRY_HEAD);
	}

	//
	// Удаляем объект состояния шарда
	//
	if (m_executor)
		[m_executor free];

	//
	// Окончательно вычищаем себя из памяти
	//
	return [super free];
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source
{
	assert_row (_row);
	assert ((_row->shard_id == m_id) ||
			(_row->tag == (snap_initial|TAG_TYPE_SNAP)) ||
			(_row->tag == (snap_final|TAG_TYPE_SNAP)) ||
			(_row->tag == (wlog_cut|TAG_TYPE_SYS)));
	assert (m_role == SHARD_ROLE_FOLLOWER);

	//
	// Переход шарда в невалидное состояние полностью блокирует загрузку
	// данных в этот шард
	//
	if (m_executor && shard_state_invalid ([m_executor state]))
		return raft_return_row (self, NULL);

	//
	// Захватываем ссылки на шард и источник
	//
	[_source retain];
	[self retain];

	//
	// Запись, полученная через recover_row всегда применяется
	// автоматически
	//
	u32 flags = LOG_ENTRY_FLAG_AUTO_APPLY;

	//
	// Если запись загружена из локального журнала, то её снова
	// сохранять не надо
	//
	if (_source && ([_source source] == SHARD_ROW_LOCAL))
		flags |= LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_SOURCE_LOCAL;

	//
	// Делаем в блоке try, так как хотя исключения мы не перехватываем,
	// но удобно делать релиз шарда, так как возвратов в теле процедуры
	// очень много
	//
	@try
	{
		//
		// Обрабатываем записи снапшота и лога, относящиеся к снапшоту,
		// сохранённому в логе. Самостоятельная команда создания шарда
		// настолько близка по сути к записям снапшота, что обрабатывается
		// там же. Единственное её отличие в том, что после неё не следует
		// команда shard_final и сразу начинаются записи лога
		//
		if (((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP) ||
			(_row->tag == (shard_create|TAG_TYPE_XLOG))  ||
			(_row->tag == (snap_data   |TAG_TYPE_XLOG))  ||
			(_row->tag == (shard_final |TAG_TYPE_XLOG)))
		{
			return raft_append_snap (self, _row, flags);
		}

		//
		// Команда завершения данных журнала
		//
		// Запись о завершении загрузки журналов нам обязательно должны
		// прислать, даже если никакой загрузки не было (например это лидер
		// шарда или у другого инстанса нет дополнительных данных). Она
		// сигнализирует о завершении загрузки данных и начале реальной
		// работы шарда
		//
		// Кроме того wlog_cut может быть прислан даже если данный шард ещё
		// не инициализирован (например болванка была создана при обработке
		// UDP-уведомления и начата загрузка, но фидер пока ещё не смог
		// прочитать и прислать запись о создании шарда и команда wlog_cut
		// пришла к данному шарду наравне с остальными). В этом случае данную
		// команду игнорируем и ждём дальше
		//
		// При этом код загрузки может объединять несколько wlog_cut от
		// нескольких источников, с которых грузятся данные, и отправлять
		// нам только последнюю из них, чтобы финализация состояния делалась
		// по максимально полным данным (при больших объёмах данных, например
		// в Box, это может ускорить работу по построению вторичных индексов
		// и началу работы)
		//
		// Адаптируем своё состояние на каждый приход wlog_cut. Надо ли реально
		// что-то делать решает код raft_apply совместно с объектом состояния.
		// В том числе они решают и переключаться ли или нет на закачку с другого
		// лидера или переходить к работе
		//
		// FIXME: здесь есть проблема, у нас wlog_cut при создании шарда командой
		//        воспринимается как завершение загрузки его состояния так же как
		//        и shard_final. Это приводит к тому, что если снапшот из файла
		//        или с другого инстанса не полный, то мы не можем эту ошибку
		//        отличить от нормальной работы и в дальнейшем можем получить
		//        фиг знает что, а не нормальное состояние шарда. Простого способа
		//        это исправить я пока не нашёл. Может быть писать команду создания
		//        шарда в журнал тоже как пару shard_create, shard_final? И тогда
		//        здесь можно будет чётко отличить загрузился ли шард полностью
		//        или нет. Проблема только с совместимостью
		//
		// FIXME: может проверять были ли прочитаны какие-то данные из снапшота
		//        и если да и не было shard_final, то уходить в невалидное
		//        состояние?
		//
		if ((_row->tag == (wlog_cut|TAG_TYPE_SYS)))
		{
			if (raft_is_inited (self))
				RAFT_APPLY_STATE (self, flags, SHARD_STATE_VALID);
			return raft_return_row (self, _row);
		}

		//
		// Здесь шард должен быть полностью инициализирован
		//
		// Однако может быть ситуация когда при трансляции шарда на его лидере
		// не был сброшен снапшот. В этом случае данные могут приходить "с
		// середины" без команд создания шарда из-за того, что feeder у нас
		// не выполняет трансляцию. Решили, что такие ситуации достаточно
		// редки и специфичны чтобы ради них городить сложную логику в
		// feeder
		//
		// Установить невалидный статус мы здесь не можем, так как негде
		// его устанавливать, нет executor, поэтому я решил просто выдавать
		// сообщение в лог и останавливать загрузку
		//
		if (!raft_is_inited (self))
		{
			say_error ("%s: shard:%"PRIu16" is not inited by CREATE but got "
					   "record %s with lsn:%"PRIu64" and ssn:%"PRIu64", recovery "
					   "stopped. Try to save shapshot on leader first and reset "
					   "shard here", __func__, _row->shard_id,
					   xlog_tag_to_a (_row->tag, NULL),
					   _row->lsn, _row->ssn);
			return raft_return_row (self, NULL);
		}

		//
		// Далее могут идти только записи из журнала
		//
		assert ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);

		//
		// Если это запись из локального лога
		//
		if (flags&LOG_ENTRY_FLAG_SOURCE_LOCAL)
		{
			//
			// Если ранее пришла самостоятельная команда shard_create, то
			// нужно перевести шард в состояние загрузки локального лога
			//
			if ([m_executor state] == SHARD_STATE_LOCAL_SNAP_D)
				RAFT_APPLY_STATE (self, flags, SHARD_STATE_LOCAL_XLOG);
		}
		//
		// Если это запись из лога другого инстанса
		//
		else
		{
			//
			// Если ранее из локального журнала пришла самостоятельная
			// команда shard_create или команда shard_final, или если с
			// другого инстанса пришла самостоятельная команда shard_create,
			// то нужно перевести шард в состояние загрузки лога с другого
			// инстанса
			//
			if (([m_executor state] == SHARD_STATE_LOCAL_SNAP_D) ||
				([m_executor state] == SHARD_STATE_LOCAL_XLOG_D) ||
				([m_executor state] == SHARD_STATE_REMOTE_SNAP_D))
			{
				RAFT_APPLY_STATE (self, flags, SHARD_STATE_REMOTE_XLOG);
			}
		}

		//
		// Применяем запись о голосовании/коммите к шарду только для тех
		// из них, которые до этого были сохранены локально. Записи, полученные
		// с других инстансов, полностью игнорируем. В расчёте контрольной
		// суммы такие записи не участвует и с других инстансов не копируются
		//
		if ((_row->tag == (shard_vote|TAG_TYPE_XLOG)) ||
			(_row->tag == (shard_commit|TAG_TYPE_XLOG)))
		{
			if (flags&LOG_ENTRY_FLAG_SOURCE_LOCAL)
				raft_apply (self, flags, 0, _row->tag, _row->len, _row->data);
			return raft_return_row (self, _row);
		}

		//
		// Далее записи пойдут через лог и он не должен быть переполнен.
		// На всякий случай проверяем его и если что-то пошло не так,
		// то завершаемся с ошибкой
		//
		if (raft_log_reduce (self) != SHARD_STATE_VALID_D)
		{
			say_error ("%s: shard:%"PRIu16" %s exceeded log size: %i limit: %i",
					   __func__, m_id, xlog_tag_to_a (_row->tag, NULL),
					   m_log_size, cfg.log_size_limit);
			RAFT_APPLY_STATE (self, flags, SHARD_STATE_INVALID);
			return raft_return_row (self, NULL);
		}

		//
		// Остальные записи обрабатываются только через лог!
		//
		struct vbuf data;
		vbuf_ro (&data, _row->data, _row->len);

		//
		// Распаковываем дополнительные данные, которые пишутся в начало блока данных
		// каждой журнальной записи
		//
		u64 prev_term = vbuf_read_u64 (&data);
		u64 term      = vbuf_read_u64 (&data);

		//
		// Здесь мы вызываем raft_append с флагом LOG_ENTRY_FLAG_PERSIST если
		// запись получена из локального источника. В других случаях нам нужно
		// сохранить запись в локальный журнал вне зависимости от режима. Так же
		// для записей журнала нужен флаг LOG_ENTRY_FLAG_AUTO_APPLY, чтобы запись
		// была автоматически применена к состоянию шарда при приходе следующей
		// записи с большим _row->scn (при этом источник записи абсолютно не
		// важен)
		//
		// Так же здесь будут применены к состоянию шарда все полученные ранее
		// записи с ssn меньшим или равным, чем _row->scn
		//
		switch (raft_append (self, flags, _row->scn, prev_term, _row->ssn, term,
							 _row->tag, _row->tm, vbuf_len (&data), data.ptr))
		{
			//
			// Запись успешно добавлена
			//
			case RAFT_APPEND_SUCCESS:
				//
				// Если новая запись была успешно добавлена и имеет больший выборный
				// цикл, то переходим в выборный цикл записи и сбрасываем свой голос.
				// Отмечаем время загрузки записи чтобы отложить генерацию NOP HB
				//
				raft_set_term (self, term);
				break;

			//
			// Запись находится в прошлом, можно продолжать загружать новые
			// записи. Пока не понятно, возможна такая ситуация или нет так
			// что выводим диагностику (в raft_append) а там посмотрим. Но
			// в любом случае ничего такого не случилось из-за чего стоит
			// остановить загрузку
			//
			case RAFT_APPEND_IN_PAST:
				break;

			//
			// Для recovery_row обнаружение "дырки" это фатальная ошибка копии
			// шарда. По второму разу запускать синхронизацию с лидером нет
			// смысла и данные больше брать не откуда
			//
			case RAFT_APPEND_IN_FUTURE:
				RAFT_APPLY_STATE (self, flags, SHARD_STATE_INVALID);
				return raft_return_row (self, NULL);

			//
			// Запись невозможно сохранить в локальный журнал или ожидание
			// сохранения записи было прервано. Прерываем загрузку данных
			//
			// FIXME: если это проблемы сохранения записи на диск, то мы здесь
			//        в режиме RAFT получим цикл -- append_cb обнаруживает "дырку"
			//        в журнале и запускает синхронизацию, recovery_row не может
			//        сохранить запись и останавливает загрузку и так по кругу
			//
			case RAFT_APPEND_WLOG_FAIL:
			case RAFT_APPEND_ABORT:
				return raft_return_row (self, NULL);

			//
			// Ошибка добавления записи
			//
			default:
			{
				const struct tnt_module* m = [m_executor module];
				assert (m);

				struct vbuf out;
				vbuf_rwpool (&out, fiber->pool);
				print_row (&out, _row, NULL, m);
				say_error ("%s: shard:%"PRIu16" can't append row: %.*s", __func__, m_id,
						   vbuf_len (&out), (char*)out.ptr);
				//
				// Здесь не надо переходить в невалидное состояние, это было
				// сделано в raft_append при обнаружении ошибки
				//
				return raft_return_row (self, NULL);
			}
		}

		//
		// Обновляем время получения данных от лидера в любом случае. Каков бы
		// не был результат а данные лидер прислал, значит живой
		//
		raft_deadline_update (self);
		rcvr_shard_tm (self->m_id, ev_now ());

		//
		// Обновляем время прихода записи на случай, если данный инстанс
		// после загрузки станет лидером шарда, чтобы не генерировать
		// лишний nop. Мешает повторяемости тестов, да и в принципе не
		// нужно
		//
		return raft_return_row (self, _row);
	}
	@finally
	{
		[self release];
		[_source release];
	}
}

-(u16)
id
{
	return m_id;
}

-(u8)
type
{
	return 0;
}

-(u64)
scn
{
	//
	// Если шард уже инициализирован
	//
	if (raft_is_inited (self))
	{
		//
		// .. и полностью загружен из снапшота, то возвращаем серийный
		// номер последней успешно загруженной в шард записи
		//
		if (!(m_applied->flags&LOG_ENTRY_FLAG_DUMMY) || (m_applied->tag == TAG_TYPE_XLOG))
			return m_committed->ssn;
	}

	//
	// Иначе состояние шарда не определено
	//
	return 0;
}

-(u64)
term
{
	return m_term;
}

-(u8)
role
{
	return m_role;
}

-(u8)
mode
{
	return m_mode;
}

-(u8)
peer:(int)_idx
{
	return (_idx < m_peers_count) ? m_peers[_idx] : 0;
}

-(int)
peer_idx:(u8)_peer
{
	for (int i = 0; i < m_peers_count; ++i)
	{
		if (m_peers[i] == _peer)
			return i;
	}

	return -1;
}

-(u8)
peer_swap:(int)_idx peer:(u8)_id
{
	if (_idx < m_peers_count)
	{
		//
		// Подменяем идентификатор пира в заданной позиции на
		// новый идентификатор
		//
		u8 id = m_peers[_idx];
		m_peers[_idx] = _id;

		//
		// Проверяем за кого отдавали голос и если необходимо,
		// то и его подменяем тоже
		//
		if ((m_vote != 0) && (m_vote == id))
			m_vote = _id;

		return id;
	}

	return 0;
}

-(int)
peers_count
{
	return m_peers_count;
}

-(id<Executor>)
executor
{
	return m_executor;
}

-(struct ShardOp*)
sop:(u32)_peers_crc
{
	assert (raft_is_inited (self));

	return sop_alloc ([self type], m_mode, m_committed->prev_term, m_committed->ssn,
					  m_committed->term, m_term, m_run_crc, _peers_crc,
					  [m_executor module]->name, m_peers_count, m_peers, fiber->pool);
}

-(u16)
committed:(ev_tstamp*)_tm
{
	return raft_committed (self, _tm);
}

-(int)
availability
{
	//
	// Пока шард не инициализирован невозможно определить статус доступности.
	// Эта проверка нужна, чтобы гарантировать существование лога
	//
	// При этом проверка на валидность шарда не нужна, так как лидером или
	// кандидатом инстанс может быть только при нормально работающем шарде.
	// К тому же когда инстанс становится кандидатом он переводит шард в
	// режим INITIAL. А в состоянии фолловера шард никаких команд не принимает
	// и не генерирует и результат этой функции влияет только на то, что
	// выводит info
	//
	if (!raft_is_inited (self))
		return SHARD_AVAILABILITY_UNDEFINED;

	//
	// Последняя запись в логе
	//
	struct log_entry* last_le = TAILQ_LAST (&m_log, log_queue);

	//
	// Для лидера/кандидата
	//
	// Я решил не мудрить и все изменения конфигурации сделать по общей логике,
	// так как их в принципе не должно быть много и некоторые ненужные задержки
	// и оверхэд оправданы сильным упрощением кода
	//
	if ((m_role == SHARD_ROLE_LEADER) || (m_role == SHARD_ROLE_CANDIDATE))
	{
		//
		// Если все записи на лидере/кандидате успешно закоммичены (для режима
		// RAFT это так же означает, что все записи распространены на большинство
		// фолловеров, но при этом ещё не все применены на них)
		//
		if (m_committed == last_le)
		{
			//
			// Если закоммиченая запись лидера/кандидата самоподтверждаема,
			// то это значит, что она была создана либо в режиме POR либо при
			// кворуме 1 и ничего больше делать не надо, фолловеры её сами
			// закачают себе и автоматически применят
			//
			if (last_le->scn == last_le->ssn)
			{
				//
				// Исключением из этого общего правила является команда смены
				// режима POR -> RAFT, когда сама конфигурация генерируется в
				// режиме POR и является самоподтверждаемой, однако для неё
				// нужна задержка выполнения команд клиента и генерации NOP
				// HB, чтобы фолловеры успели закачать её через фидеры и
				// применить к себе
				//
				// Отсутствие задержки выполнения запросов клиента или генерации
				// NOP HB до того, как конфигурация доедет до фолловеров приведёт
				// к потере лидерства данным инстансом и отказу в обслуживании
				// клиентов на время перевыборов (поскольку лидер уже перешёл в
				// режим RAFT и будет ожидать от фолловеров подтверждения всех
				// последующих команд, а фолловеры будут считать, что лидер
				// хочет от них странного и отказывать ему в подтверждении)
				//
				// То, что из-за этого будет сгенерирован лишний подтверждающий
				// NOP не слишком большая плата за "бесшовную" смену режима без
				// отказа клиентам и сбоев при генерации NOP HB
				//
				if (last_le->tag == (shard_alter|TAG_TYPE_XLOG))
					return SHARD_AVAILABILITY_NO;
			}
			//
			// Для несамоподтверждаемых записей, генерируемых в режиме RAFT
			// с кворумом больше 1
			//
			else
			{
				//
				// Если последняя закоммиченная запись либо не подтверждает
				// все предыдущие либо сама требует подтверждения, поскольку
				// не является NOP, то необходима генерация подтверждающего
				// NOP, чтобы привести состояние большинства фолловеров в
				// соответствие с лидером
				//
				// Если это не команда смены конфигурации, то это не приведёт к
				// задержке обслуживания клиентов в iproto_wait4alter, а только
				// к установке форсирования генерации NOP. Это же приведёт к
				// откладыванию генерации NOP HB пока идут команды от клиентов
				//
				// Смена режима RAFT->POR выполняется по общей схеме с генерацией
				// подтверждающего NOP. При этом важно, что при смене режима будет
				// разослано UDP-уведомление о новой конфигурации (в raft_as_leader)
				// через период, достаточный для генерации NOP, что форсирует
				// фолловеров на закачку данных с лидера с применением к себе
				// конфигурации после закачки подтверждающего NOP (поэтому и
				// нужна рассылка UDP-уведомлений сторого после определённой
				// задержки)
				//
				// То, что здесь без строгой необходимости будет задержана
				// обработка команд клиента не слишком большая плата за
				// упрощение логики работы
				//
				if (((last_le->scn + 1) < last_le->ssn) || (last_le->tag != (nop|TAG_TYPE_XLOG)))
					return SHARD_AVAILABILITY_NO;
			}

			//
			// Во всех остальных случаях полного коммита лога ничего подтверждать
			// и задерживать не нужно и считаем, что состояние большинства фолловеров
			// соответствует состоянию лидера
			//
			// Здесь будут все самоподтверждаемые команды, отличные от команд
			// изменения конфигурации и NOP, который подтверждает все предыдущие
			// команды
			//
			return SHARD_AVAILABILITY_YES;
		}

		//
		// В случае, если ещё не все записи были распространены на фолловеры,
		// то они точно не согласованы с лидером/кандидатом в любом режиме
		// работы шарда. На обслуживание клиентов это не повлияет пока не
		// встретится команда изменения конфигурации, однако приведёт к тому,
		// что будет выставляться необходимость генерации подтверждающего NOP
		//
		// Для режима POR это тоже нужно, так как приведёт к установке force
		// after и, соответственно, откладыванию генерации NOP HB. Как только
		// лидер сохранит все записи и если последней командой не будет
		// смена конфигурации произойдёт отмена force after, так как эта
		// функция возвратит SHARD_AVAILABILITY_YES выше (отмена произойдёт
		// в raft_submit) и генерации подтверждающего NOP не будет, а генерация
		// NOP HB будет выполнена с максимальной задержкой от последней команды
		//
		return SHARD_AVAILABILITY_NO;
	}

	//
	// Для фолловера если все записи лога закоммичены, то состояние фолловера
	// соответствует состоянию лидера на момент генерации закоммиченной записи
	//
	if (m_committed == last_le)
		return SHARD_AVAILABILITY_YES;

	//
	// Если закоммичены не все записи, но при этом последняя запись подтверждает
	// все предыдущие и является nop|TAG_XLOG, то состояние фолловера соответствует
	// состоянию лидера на момент генерации данной записи
	//
	if (((last_le->scn + 1) == last_le->ssn) && (last_le->tag == (nop|TAG_TYPE_XLOG)))
		return SHARD_AVAILABILITY_YES;

	//
	// Иначе состояние фолловера гарантировано отстаёт от состояния лидера
	//
	return SHARD_AVAILABILITY_NO;
}

-(double)
rank
{
	//
	// Если шард ещё не инициализирован или число инстансов в конфигурации
	// равно 0, то для него кворум не может быть рассчитан и возвращаем
	// UNAVAILABLE
	//
	if (!raft_is_inited (self) || (m_peers_count == 0))
		return 0.0;

	//
	// Текущее состояние шарда
	//
	i8 state = [m_executor state];

	//
	// Минимальный кворум шарда
	//
	double quorum = (double)raft_quorum (self);

	//
	// Текущий кворум шарда
	//
	double votes = 0.0;

	//
	// Считаем текущий кворум только если шард находится в рабочем
	// состоянии (работает или загружается)
	//
	if (!shard_state_invalid (state))
	{
		//
		// Число инстансов, известных лидеру
		//
		votes = (double)rcvr_leader_votes (m_id, -1);

		//
		// На случай, когда лидер/кандидат ещё не знает своих голосов (только
		// загрузился и ещё ничего не разослал и не подтвердил), то считаем
		// что его число голосов равно кворуму
		//
		if ((votes == 0.0) && (m_role != SHARD_ROLE_FOLLOWER))
			votes = quorum;

		//
		// Если данный инстанс является лидером шарда в режиме RAFT и
		// не установлен флаг рассылки сообщений MSG_PING_NL при остановке
		// инстанса, то обрезаем votes по кворуму. В этом случае лидер
		// шарда всегда находится в PREFAIL (для лидера Route::votes
		// всегда заполнена им самим, поэтому это всегда обрезка)
		//
		if ((cfg.sigint_send_noleader == 0) && (m_mode == SHARD_MODE_RAFT) && (m_role == SHARD_ROLE_LEADER))
			votes = quorum;

		//
		// Если лидер не прислал количество известных ему инстансов, но
		// при этом сам он жив, то считаем, что это число равно минимальному
		// кворуму. Для POR это означает, что нам известно, что как минимум
		// работает сам лидер, а для RAFT, что как минимум работает большинство
		// инстансов шарда (иначе лидер перестал бы быть лидером)
		//
		// В случае, если данный шард загружается, то он не входит в
		// текущий кворум лидера ни для POR ни для RAFT
		//
		// Для лидера шарда rcvr_leader_id равен 0, поскольку лидер сам
		// себя через глобальную таблицу не видит. Но зато он всегда
		// заполняет сам для себя votes
		//
		if ((votes == 0.0) && (rcvr_leader_id (m_id) != 0))
			votes = quorum;

		//
		// Если шард нормально работает
		//
		if (state == SHARD_STATE_VALID_D)
		{
			//
			// Для режима POR валидная реплика добавляет +1 к текущему
			// кворуму (сам текущий инстанс)
			//
			if (m_mode == SHARD_MODE_POR)
			{
				 if (m_role == SHARD_ROLE_FOLLOWER)
					 votes += 1.0;
			}
			//
			// Для режима RAFT если лидер не доступен, то работаем
			// так, как будто есть минимальный кворум
			//
			else if (votes == 0.0)
			{
				votes = quorum;
			}
		}
	}

	//
	// Если кворума не собралось, то данный шард можно останавливать.
	// Это сработает для невалидных состояний шарда, когда держать
	// его нет смысла или в состоянии загрузки данных, когда лидера
	// нет. В этих случаях шард можно останавливать
	//
	if (votes == 0.0)
		votes = 0.5;

	//
	// Расчитываем rank как отношение текущего и минимального кворумов
	//
	return votes/quorum;
}

-(u64)
submit:(u16)_tag len:(u32)_len data:(const void*)_data
{
	assert ((_tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG);
	assert (m_role == SHARD_ROLE_LEADER);
	assert (m_executor);
	assert (rcvr_wlog ());

	//
	// Если шард находится в нестабильном состоянии, то сабмитить в него
	// нельзя ни в журнал ни в снапшот
	//
	if ([m_executor state] != SHARD_STATE_VALID_D)
		return 0;

	//
	// Выполняем реальный сабмит записи в журнал
	//
	// Флаг автоматического подтверждения не ставим, так как вызывающий код
	// сам отвечает за применение данной записи к состоянию шарда при
	// положительном ответе о подтверждении сохранения записи на минимально
	// необходимом числе инстансов шарда
	//
	u64 ssn = raft_submit (self, 0, _tag, _len, _data);

	//
	// Если сабмит удался, то пересчитываем контрольную сумму журнала. Здесь
	// это необходимо, так как raft_apply при сабмите записей с помощью
	// данного метода не вызывается, за применение записи к состоянию шарда
	// отвечает вызывающий код
	//
	if (ssn > 0)
	{
		raft_run_crc_update (self, ssn, _tag, _len, _data);
		if ((cfg.run_crc_count > 0) && (cfg.run_crc_delay > 0))
		{
			//
			// Контрольная сумма сбрасывается не чаще заданного в конфигурации
			// периода времени и заданного количества записей
			//
			if (!m_run_crc_submit && (++m_run_crc_submit_count > (u32)cfg.run_crc_count) && (cfg.run_crc_delay < (ev_now () - m_run_crc_submit_ts)))
				fiber_create ("raft/run_crc_submit", raft_run_crc_submit, self, ssn, m_run_crc, (u32)0);
		}
	}
	//
	// Если сабмит не удался и данный инстанс потерял роль лидера,
	// то запускаем процедуру быстрых перевыборов на случай чисто
	// технического временного сбоя. Перевыборы делаем в режме
	// с предварительным голосованием, так как лидер их сможет
	// пройти до истечения срока пропадания как исключительный
	// случай. Таким образом отсечём кратковременный сбой от
	// длительных проблем со связью
	//
	else
	{
		if ((m_mode == SHARD_MODE_RAFT) && m_watch && !(fiber_flags (m_watch)&FIBER_FLAGS_VALUE))
		{
			ev_tstamp* d = palloc (m_watch->pool, sizeof (cfg.nop_submit_delay));
			*d = cfg.nop_submit_delay;
			fiber_setv (m_watch, d, RAFT_FLAGS_SET_DEADLINE_AUTO);
		}
	}

	return ssn;
}

-(u64)
submit_sop:(struct ShardOp*)_sop
{
	//
	// Поскольку здесь может быть засабмичена конфигурация с удалением
	// шарда, то захватываем дополнительную ссылку на шард
	//
	[self retain];

	//
	// Выполняем сабмит конфигурации в журнал
	//
	u64 ssn = raft_submit_sop (self, _sop);

	[self release];
	return ssn;
}

-(void)
force_follower
{
	assert (raft_is_inited (self));
	assert (m_role == SHARD_ROLE_LEADER);

	raft_as_follower (self, m_term, RAFT_RESTART_ALL);
}

-(void)
force_leader:(ev_tstamp)_delay
{
	assert (raft_is_inited (self));
	assert (m_watch);
	assert (m_peers_count > 0);

	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "force leader ignored due to non-STANDBY mode");

	if (fiber_flags (m_watch)&FIBER_FLAGS_VALUE)
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "force leader ignored due to watch fiber already triggered");

	if (m_role != SHARD_ROLE_FOLLOWER)
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "force leader ignored due to watch fiber being in election");

	//
	// Если задана задержка меньше чем BACKEND_MINTIME, то начинаем
	// перевыборы после выделенной данному инстансу персональной
	// временной добавки
	//
	if (_delay < BACKEND_MINTIME)
	{
		int i = [self peer_idx:cfg_hostname_id ()];
		if (i < 0)
			i = self->m_peers_count;
		_delay = (1.0/self->m_peers_count)*(i + 1);
	}

	//
	// Копируем переданный параметр в пул памяти нити слежения за лидером
	// и отправляем этот параметр ей, чтобы она перезапустилась с заданным
	// таймаутом
	//
	// Выборы здесь всегда идут без предварительного голосования, так как
	// иначе инстансы откажутся голосовать до истечения задержки пропадания
	// лидера
	//
	ev_tstamp* d = palloc (m_watch->pool, sizeof (_delay));
	*d = _delay;
	fiber_setv (m_watch, d, RAFT_FLAGS_SET_DEADLINE);
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn;
{
	assert (_snap);
	assert (_ssn > 0);

	//
	// scn шарда
	//
	u64 scn = [self scn];
	if (!scn)
		return 0;

	//
	// Полная конфигурация шарда в независимом от текущей конфигурации инстанса
	// формате
	//
	struct ShardOp* sop = [self sop:0];
	if (!xlog_append (_snap, m_id, scn, ++_ssn, shard_create|TAG_TYPE_SNAP, sop_size (sop), sop))
	{
		say_error ("%s: shard:%"PRIu16" unable write shard initial row", __func__, m_id);
		return 0;
	}

	//
	// Сохраняем состояние шарда
	//
	_ssn = [m_executor snapshot:_snap ssn:_ssn];
	if (!_ssn)
		return 0;

	//
	// Пишем закрывающую запись шарда
	//
	if (!xlog_append (_snap, m_id, scn, ++_ssn, shard_final|TAG_TYPE_SNAP, sizeof (NO_DATA), &NO_DATA))
	{
		say_error ("%s: shard:%"PRIu16" unable write shard final row", __func__, m_id);
		return 0;
	}

	return _ssn;
}

-(void)
info:(struct vbuf*)_out ind:(u8)_ind
{
	assert (_out);

	const char* ind = indent (_ind, IFMT_YAML);

	//
	// Общая информация по шарду
	//
	vbuf_printf (_out, "%smodule: '%s'"       CRLF, ind, (m_executor ? [m_executor module]->name : "undefined"));
	vbuf_printf (_out, "%sproto: %"PRIu8      CRLF, ind, g_proto_version);
	vbuf_printf (_out, "%smode: '%s'"         CRLF, ind, shard_mode_a (m_mode));
	vbuf_printf (_out, "%srole: '%s'"         CRLF, ind, shard_role_a (m_role));
	vbuf_printf (_out, "%ssterm: %"PRIu64     CRLF, ind, m_sterm);
	vbuf_printf (_out, "%sterm: %"PRIu64      CRLF, ind, m_term);
	vbuf_printf (_out, "%savailability: '%s'" CRLF, ind, shard_availability_a ([self availability]));
	vbuf_printf (_out, "%srank: %0.3f"        CRLF, ind, [self rank]);
	vbuf_printf (_out, "%sopstate: %"PRIu8    CRLF, ind, (m_executor ? [m_executor opstate] : 0));
	vbuf_printf (_out, "%slog_size: %i"       CRLF, ind, m_log_size);

	//
	// Информация по состоянию лога
	//
	// Здесь lag выдаётся в секундах, так сложилось исторически
	//
	if (m_applied)
		vbuf_printf (_out, "%sapplied: {ssn: %"PRIu64", tag_code: 0x%"PRIx16", "
						   "tag: '%s', at: %0.3f, tm: %0.3f, lag: %0.3f}"CRLF,
					 ind, m_applied->ssn, m_applied->tag, xlog_tag_to_a (m_applied->tag, NULL),
					 m_applied_tm, m_applied->tm, m_applied_tm - m_applied->tm);
	if (m_committed)
		vbuf_printf (_out, "%scommitted: {ssn: %"PRIu64", tag_code: 0x%"PRIx16", "
						   "tag: '%s', at: %0.3f, tm: %0.3f, lag: %0.3f}"CRLF,
					 ind, m_committed->ssn, m_committed->tag, xlog_tag_to_a (m_committed->tag, NULL),
					 m_committed_tm, m_committed->tm, m_committed_tm - m_committed->tm);
	if (!TAILQ_EMPTY (&m_log))
		vbuf_printf (_out, "%slast: {ssn: %"PRIu64", tag_code: 0x%"PRIx16", "
						   "tag: '%s', at: %0.3f, tm: %0.3f, lag: %0.3f}"CRLF,
					 ind, TAILQ_LAST (&m_log, log_queue)->ssn,
					 TAILQ_LAST (&m_log, log_queue)->tag,
					 xlog_tag_to_a (TAILQ_LAST (&m_log, log_queue)->tag, NULL),
					 m_last_tm, TAILQ_LAST (&m_log, log_queue)->tm,
					 m_last_tm - TAILQ_LAST (&m_log, log_queue)->tm);

	//
	// Вывод информации о текущем соединении, статусе чтения и состоянии сверки
	// контрольной суммы
	//
	if (m_role == SHARD_ROLE_FOLLOWER)
	{
		if (rcvr_mode () == RCVR_MODE_PRIMARY)
			vbuf_printf (_out, "%sfeed: {status: '%s', from: '%s'}"CRLF, ind,
						 ((m_load_from != 0) ? "run" : "stop"),
						 ((m_load_from != 0) ? cfg_peer_name (m_load_from) : "none"));

		if (!cfg.ignore_run_crc)
			vbuf_printf (_out, "%srun_crc: {status: '%s', lag: %0.3f}"CRLF, ind,
						 run_crc_status (&m_run_crc_log), run_crc_lag (&m_run_crc_log));
		else
			vbuf_printf (_out, "%srun_crc: {status: 'ignored', lag: 0.000}"CRLF, ind);
	}

	//
	// Список инстансов шарда
	//
	vbuf_printf (_out, "%speers: [", ind);
	for (int i = 0; i < m_peers_count; ++i)
	{
		if (i > 0)
			vbuf_append_lit (_out, ", ");
		vbuf_printf (_out, "'%s'", cfg_peer_name (m_peers[i]));
	}
	vbuf_printf (_out, "]"CRLF);

	//
	// Информация об объекте состояния
	//
	if (m_executor)
		[m_executor info:_out ind:_ind];
}

-(void)
run
{
	[self run:0];
}

-(void)
run:(u8)_peer
{
	say_info ("%s: shard:%"PRIu16" run from peer:%s", __func__, m_id,
			  (_peer > 0) ? cfg_peer_name (_peer) : "self");

	//
	// Проверяем состояние шарда
	//
	if (raft_is_inited (self) && shard_state_invalid ([m_executor state]))
	{
		say_error ("%s: can't run due invalid state:%"PRIi8, __func__,
				   [m_executor state]);
		return;
	}

	//
	// Каждый раз проверяем и если надо то запускаем работу очереди
	// записей
	//
	if (!m_wlog_queue_workers[0] && ([rcvr_wlog () mode]&WLOG_MODE_SUBMIT_WOULDBLOCK))
	{
		say_info ("%s: shard:%"PRIu16" start %d wlog queue workers", __func__,
				  m_id, cfg.log_wal_limit);
		for (int i = 0; i < cfg.log_wal_limit; ++i)
		{
			m_wlog_queue_workers[i] = fiber_create ("raft/wlog_queue_worker", raft_wlog_queue_worker, self);
			if (!m_wlog_queue_workers[i])
				panic ("%s: can't create raft/wlog_queue_worker", __func__);
		}
	}

	//
	// Самостоятельная работа шарда возможна только в нормальном
	// режиме. Во всех остальных случаях управление шардом должно
	// выполняться извне через загрузку записей в recover_row
	//
	if (rcvr_mode () == RCVR_MODE_PRIMARY)
	{
		//
		// Запуск шарда может выполняться в случае перехода инстанса к
		// самостоятельной работе после загрузки. В этом случае нам будет
		// передан невалидный идентификатор _peer
		//
		if (!_peer)
		{
			//
			// Стартовать для самостоятельной работы можно только если
			// шард так или иначе нормально инициализировался
			//
			assert (raft_is_inited (self) && (m_peers_count > 0));

			//
			// В зависимости от текущего состояния шарда
			//
			switch ([m_executor state])
			{
				//
				// Если шард находится в начальном состоянии (FIXME: подумать,
				// может ли такое быть) значит он стартовал не полностью и
				// нужно получить дополнительные данные
				//
				case SHARD_STATE_INITIAL_D:
					//
					// В случае если загружать снапшот не с кого, то переходим
					// в невалидное состояние, пусть с шардом разбираются админы
					//
					if ((m_peers_count == 0) || (m_peers[0] == cfg_hostname_id ()) || (m_peers[0] == 0))
						RAFT_APPLY_STATE (self, 0, SHARD_STATE_INVALID);
					//
					// Иначе пробуем продолжить загрузку с лидера
					else
						raft_load_start (self, m_peers[0]);
					break;

				//
				// Если шард находится в состоянии загрузки данных
				//
				case SHARD_STATE_LOCAL_SNAP_D:
				case SHARD_STATE_LOCAL_XLOG_D:
				case SHARD_STATE_REMOTE_SNAP_D:
				case SHARD_STATE_REMOTE_XLOG_D:
					assert (m_peers_count > 0);
					//
					// В случае если загружать данные не с кого, то переходим
					// в рабочее состояние
					//
					if (m_peers[0] == cfg_hostname_id ())
						[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
													   0, NULL, fiber->pool) source:nil];
					//
					// Иначе пытаемся догрузить данные с лидера. Здесь нельзя
					// просто перейти к работе, так как мы пока не можем быть
					// уверенным, что наше состояние соответствует актуальному
					// состоянию шарда. Так нужно поступать даже в случае если
					// мы уже грузим данные с другого инстанса, так как возможно
					// мы их ещё загрузили не полностью. Нужно дождаться сообщения
					// об отсутствии новых данных (wlog_cut|TAG_TYPE_SYS) от него
					// самого
					//
					else if (m_peers[0] > 0)
						raft_load_start (self, m_peers[0]);
					//
					// Если лидер нам неизвестен, то уходим в невалидное
					// состояние, пусть с шардом разбираются админы
					//
					else
						RAFT_APPLY_STATE (self, 0, SHARD_STATE_INVALID);
					break;

				//
				// В случае валидного состояния
				//
				case SHARD_STATE_VALID_D:
					switch (m_role)
					{
						//
						// Если мы являемся фолловером, то возможно нужно перейти
						// в режим лидера, так как нас перезапускают при изменении
						// ситуации
						//
						case SHARD_ROLE_FOLLOWER:
							[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
														   0, NULL, fiber->pool) source:nil];
							break;
						//
						// Для лидера и кандадата требуется обновить установленные
						// соединения (возможно поменялся iproto_ptype)
						//
						case SHARD_ROLE_CANDIDATE:
							raft_as_candidate (self, self->m_term);
							break;
						case SHARD_ROLE_LEADER:
							raft_as_leader (self);
							break;
					}
					break;

				//
				// Остались только невалидные состояния, ничего не делаем
				//
				default:
					break;
			}
		}

		//
		// Иначе нам пришёл запрос на принудительную загрузку данных с
		// другого инстанса. Её можно запускать и для чистой "болванки",
		// чтобы инициализировать её данными с другого инстанса
		//
		else
		{
			//
			// Принудительная загрузка с самого себя это что-то странное
			//
			assert (_peer != cfg_hostname_id ());

			//
			// Если шард уже инициализирован, то перед запуском загрузки
			// переводим его в нужное состояние, а если нет, то просто
			// запускаем загрузку в ожидании, что первой придёт запись о
			// создании шарда с его конфигурацией
			//
			if (raft_is_inited (self))
			{
				//
				// Переходим в режим фолловера без запуска каких-либо нитей
				//
				raft_as_follower (self, m_term, RAFT_RESTART_NOTHING);

				//
				// Проверка и настройка состояния шарда
				//
				// На случай, если данный инстанс сильно отстал от лидера
				// переводим его в начальное состояние, чтобы дать возможность
				// остальному коду отложить применение полученных данных до
				// момента полной их загрузки
				//
				// С точки зрения данной копии шарда этот переход позволяет
				// отложить применение загружаемых конфигураций до получения
				// всех данных (так как смен конфигурации может быть не одна,
				// а среагировать нам нужно только на финальную)
				//
				RAFT_APPLY_STATE (self, 0, SHARD_STATE_INITIAL);
			}

			//
			// Запускаем загрузку данных с заданного инстанса. Все проверки
			// по поводу грузились ли мы уже с нужного инстанса или нет, надо
			// ли переносить загрузку на другой инстанс или нет выполняются в
			// log_io_rpool и здесь этим не заморачиваемя
			//
			raft_load_start (self, _peer);
		}
	}
}

-(void)
remove
{
	//
	// Гарантируем, что функция вызывается только из fiber, который держит
	// write-лок шарда. Это предотвращает гонку между параллельными fiber
	// при удалении шарда из глобальной таблицы
	//
	assert (rcvr_lock (m_id)->exclusive == fiber);

	//
	// Проверяем, что конкретно этот шард находится в глобальной таблице. Именно
	// эту ссылку в глобальной таблице мы и освобождаем в данном методе
	//
	if (rcvr_shard (m_id) == self)
	{
		//
		// Если шард не инициализирован, то записывать в журнал ничего
		// не надо как и останавливать
		//
		if (raft_is_inited (self))
		{
			//
			// Поскольку данный инстанс мог являться последним лидером шарда,
			// то отправляем уведомление об этом. Здесь не нужны никакие задержки,
			// так как удалить можно только шард, у которого ровно один инстанс
			// в конфигурации. Разослано данное сообщение будет только для шарда,
			// для которого данный инстанс является лидером. Но при этом конфигурация
			// у него уже пустая. То есть вот такой временный лидер никому не
			// принадлежашего шарда
			//
			// Делать это строго до отстановки шарда и удаления его из памяти,
			// иначе процедура рассылки UDP-уведомлений не сможет понять что
			// он лидер или обратиться к шарду и получить его конфигурацию.
			// Из-за этого нельзя использовать отложенную рассылку уведомлений
			//
			rcvr_notify_force (m_id, MSG_PING_NL);

			//
			// Пишем запись об удалении в журнал
			//
			// FIXME: удалось записать или нет здесь не проверяем, так как
			//        в этой функции при неуспехе инстанс просто падает.
			//        Насколько это поведение корректно в этом случае с учётом
			//        того, что параллельно на инстансе может работать куча
			//        шардов не понятно. Соображение за корректность: в случае
			//        невозможности записи в журнал инстанс в принципе становится
			//        неработоспособен, так как все изменения пишутся в один
			//        журнал
			//
			raft_wlog_remove (m_id);

			//
			// Останавливаем работу шарда
			//
			[self stop];

			//
			// Указываем объекту состояния что шард остановлен и ему нужно
			// быть готовым к удалению
			//
			// Это просто установка нового состояния перед удалением, поэтому
			// полный цикл через raft_apply не проходим, чтобы не усложнять его
			// логику
			//
			[m_executor apply:shard_state|TAG_TYPE_SYS len:sizeof (SHARD_STATE_DETACHED)
						data:&SHARD_STATE_DETACHED source:SHARD_ROW_LOCAL];
		}

		//
		// Сообщаем о своём удалении. Обязательно это сделать здесь пока шард
		// ещё доступен из глобальной таблицы, так как будет выводится информация
		// по шарду
		//
		rcvr_shard_log (m_id, "removed");

		//
		// Убираем себя из глобальной таблицы
		//
		rcvr_shard_reset (m_id);

		//
		// Всё сохранено, все уведомлены, можно освобождать глобальную ссылку
		//
		[self release];
	}
}

/**
 * @brief Для быстрого доступа к классу кэшируем его при первом вызове
 */
static inline Class
raft_getClass ()
{
	static Class raft_class = nil;
	if (!raft_class)
		raft_class = [Raft class];

	return raft_class;
}

id<Executor>
raft_getExecutor (id<Shard> _shard)
{
	if (_shard && (object_getClass (_shard) == raft_getClass ()))
		return ((Raft*)_shard)->m_executor;
	return nil;
}

u16
raft_committed (id<Shard> _shard, ev_tstamp* _tm)
{
	//
	// Проверяем на то, что объект нужного нам класса и является лидером.
	// Этого достаточно, так как невалидный шард не может быть лидером
	//
	if (_shard && (object_getClass (_shard) == raft_getClass ()))
	{
		Raft* self = (Raft*)_shard;

		if (!raft_is_inited (self))
			return 0;

		if (_tm)
			*_tm = self->m_committed->tm;
		return self->m_committed->tag;
	}

	return 0;
}

bool
raft_is_writeable (id<Shard> _shard)
{
	//
	// Проверяем на то, что объект нужного нам класса и является лидером.
	// Этого достаточно, так как невалидный шард не может быть лидером
	//
	if (_shard && (object_getClass (_shard) == raft_getClass ()))
		return (((Raft*)_shard)->m_role == SHARD_ROLE_LEADER);

	return false;
}

bool
raft_is_readable (id<Shard> _shard)
{
	if (_shard && (object_getClass (_shard) == raft_getClass ()))
		return executor_is_valid (((Raft*)_shard)->m_executor);

	return false;
}
@end

/**
 * @brief Инициализация сервиса для выполнения RAFT-запросов
 */
void
raft_init_service (net_service_iproto_sharded* _s)
{
	if (!_s)
		return;

	net_service_iproto_register (_s, RAFT_REQ_PREVOTE, raft_prevote_cb,
										NET_SERVICE_IPROTO_NONBLOCK|
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE);
	net_service_iproto_register (_s, RAFT_REQ_VOTE, raft_vote_cb,
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE|
										NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register (_s, RAFT_REQ_APPEND, raft_append_cb,
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE);
}

/**
 * @brief Проверка новой конфигурации
 */
static int
raft_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	int errors = 0;

	//
	// Количество воркеров для записи лога шарда в журнал
	//
	if ((_new->log_wal_limit < 1) || (_new->log_wal_limit > MAX_LOG_WAL_LIMIT))
	{
		say_error ("%s: log_wal_limit must be between [1, %d]",
				   __func__, MAX_LOG_WAL_LIMIT);
		++errors;
	}

	//
	// Размер пакета для записи лога шарда в журнал
	//
	if ((_new->log_pack_limit < 1) || (_new->log_pack_limit > WLOG_PACK_MAX))
	{
		say_error ("%s: log_pack_limit must be between [1, %d]",
				   __func__, WLOG_PACK_MAX);
		++errors;
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Инициализация модуля
 */
static void
raft_module_init (void)
{
	stat_register_any ("mem", raft_mem_cb, NULL, g_raft_mem_stat, nelem (g_raft_mem_stat));
}

static struct tnt_module g_raft_module =
{
	.name         = "raft",
	.init         = raft_module_init,
	.check_config = raft_config_check,
};

register_module (g_raft_module)
register_source ()
