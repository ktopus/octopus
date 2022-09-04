/**
 * @file
 * @brief Реализация протокола <Shard> для режимов снихронизации POR/RAFT
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @note Оставлю пока здесь. В связи с тем, что в Objective-C методы объёктов
 *       всегда вызываются через таблицу трансляции, что медленнее, чем обычный
 *       вызов, в них самих объявляем только данные и полиморфные методы. Все
 *       остальные методы по возможности реализуем как обычные функции C. В C++
 *       таких проблем нет, так как невиртуальные методы классов там вызываются
 *       как обычные функции C с неявной передачей в качестве первого параметра
 *       указателя this.
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>

#include <third_party/crc32.h>

#import <assoc.h>
#import <salloc.h>
#import <net_io.h>
#import <palloc.h>
#import <fiber.h>
#import <mbox.h>
#import <say.h>

#import <log_io.h>
#import <log_io_wlog.h>
#import <log_io_reader.h>
#import <log_io_recovery.h>

#import <log_io_raft.h>

/**
 * @brief Определение кодов сообщений @a iproto для реализации алгоритма RAFT
 */
#define RAFT_CODE(_)       \
	_(RAFT_REQ_VOTE,   0xffa1) \
	_(RAFT_REQ_APPEND, 0xffa2) \
	_(RAFT_REQ_PULL,   0xffa3)

/**
 * @brief Коды сообщений @a iproto для реализации алгоритма RAFT
 */
enum raft_msg_code ENUM_INITIALIZER(RAFT_CODE);

/**
 * @brief Текущая внутренняя версия протокола
 *
 * Используется для контроля, что инстансы разговаривают на одном языке.
 * Пока - 0, так как данный код ещё никогда не использовался в продакшене
 */
static const u16 g_proto_version = 0;

/**
 * @brief Общий заголовок RAFT-сообщений
 */
struct raft_msg_header
{
	/**
	 * @brief Версия протокола
	 */
	u16 version;

	/**
	 * @brief Контрольная сумма конфигурации инстанса
	 *
	 * Совместно с @a peer данные поля всегда занимают 5 байт при этом
	 * никак не ограничивая размер имён и ограничивая общий размер кластера
	 * в 255 инстансов, что, как мне кажется, пока более чем достаточно.
	 */
	u32 cfg_peers_crc;

	/**
	 * @brief Идентификатор инстанса, отправившего сообщение
	 */
	u8 peer;

	/**
	 * @brief Выборный цикл, в котором находится отправитель сообщения
	 */
	u64 term;
} __attribute__((packed));

/**
 * @brief Запрос от кандидата при голосовании в новом выборном цикле
 *
 * Отправляем информацию о последней сохранённой на диске записи лога.
 * Это не обязательно закоммиченная запись, поскольку алгоритм RAFT
 * позволяет закоммитить все предыдущие записи подтверждением последней.
 * Поэтому если данный инстанс выбрали лидером, то все инстансы догонят
 * или усекут свой лог по последней записи данного инстанса.
 */
struct raft_msg_vote
{
	/**
	 * @brief Общий заголовок протокола @a iproto
	 */
	struct iproto header_iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg_header header;

	/**
	 * @brief Выборный цикл, в котором была создана последняя запись в
	 *        логе/журнале кандидата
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
 * Поскольку это всегда записи журнала, то служебные поля включены в заголовок,
 * в отличии от записей в файлах, заголовки которых минимизированы для снижения
 * оверхэда при хранении данных разных типов - записей журналов, записей снапшотов,
 * записей о голосовании.
 */
struct raft_msg_append
{
	/**
	 * @brief Общий заголовок протокола @a iproto
	 */
	struct iproto header_iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg_header header;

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
	 * @a ssn.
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
	 * Может отличаться от @a header.term, так как во-первых лидер может пересылать
	 * фолловерам записи, созданные в предыдущих выборных циклах, а во вторых -
	 * может наступить новый выборный цикл и запись пришлёт новый лидер для
	 * подтверждения в рамках начальной синхронизации.
	 */
	u64 term;

	/**
	 * @brief Тэг записи, который определяет содержание @a data.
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
 * @brief Запрос от лидера на самостоятельную синхронизацию
 *
 * Если лидеру не удаётся синхронизироваться с фолловером по логу, так как не
 * хватает его длины, то он отправляет фолловеру данное сообщение, чтобы тот
 * самостоятельно загрузил данные с того, кто отправил данное сообщение, через
 * его feeder.
 */
struct raft_msg_pull
{
	/**
	 * @brief Общий заголовок @a iproto
	 */
	struct iproto header_iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg_header header;
} __attribute__((packed));

/**
 * @brief Общий ответ на все виды RAFT-запросов
 */
struct raft_msg_reply
{
	/**
	 * @brief Общий заголовок ответа @a iproto
	 */
	struct iproto_retcode header_iproto;

	/**
	 * @brief Общий заголовок RAFT-сообщений
	 */
	struct raft_msg_header header;

	/**
	 * @brief Результат выполнения запрошенной операции
	 *
	 * * 1 - успех добавления записи/голосования;
	 * * 0 - шард находится в рабочем состоянии, но присланная запись не
	 *       может быть добавлена в журнал (при запросе добавления записи)
	 *       или голос не может быть отдан запросившему его инстансу при
	 *       голосовании в новом выборном цикле;
	 * * меньше 0 - шард находится в состоянии, которое не позволяет ему
	 *              нормально работать и отвечать на сообщения (загружается,
	 *              невалиден и т.д.).
	 */
	i8 result;
} __attribute__((packed));

/**
 * @name Флаги состояния записи лога
 */
/** @{*/
/**
 * @brief Данная запись создаётся при инициализации шарда, чтобы обеспечить
 *        возможность проверить связность лога и упрощения кода
 */
#define LOG_ENTRY_FLAG_DUMMY (1 << 0)
/**
 * @brief Запись сохранена в журнале
 */
#define LOG_ENTRY_FLAG_PERSIST (1 << 1)
/**
 * @brief Данную запись надо применить при коммите лога
 *
 * Если данный флаг не установлен, то это значит, что запись будет применена
 * к состоянию шарда внешним кодом. Например, после возврата соответствующего
 * результата из submit.
 */
#define LOG_ENTRY_FLAG_AUTO_APPLY (1 << 2)
/** @}*/

/**
 * @brief Запись в логе
 *
 * Всегда по одному @a log_entry на одну запись, вне зависимости от того, как были
 * присланы данные от лидера, так как в журнале все записи хранятся по отдельности.
 */
struct log_entry
{
	/**
	 * @brief Все записи в логе связаны в двусвязный список
	 */
	TAILQ_ENTRY(log_entry) link;

	/**
	 * @brief Нить, которая ожидает завершения какой-либо операции с данной
	 *        записью лога
	 */
	struct Fiber* waiter;

	/**
	 * @brief Флаги состояния записи
	 */
	u8 flags;

	/**
	 * @brief Серийный номер записи в локальном журнале
	 *
	 * Используется для контроля сохранения записей в некоторых случаях.
	 *
	 * (L)ocal (S)erial (N)umber
	 */
	u64 lsn;

	/**
	 * @brief Серийный номер записи, которой соответствовало состояние шарда лидере
	 *        на момент создания данной записи
	 *
	 * (S)hard (C)ommited (N)umber
	 */
	u64 scn;

	/**
	 * @brief Выборный цикл, в котором была создана предыдущая запись на лидере
	 *        относительно добавляемой
	 *
	 * Поля @a ssn и @a prev_term используются для контроля непрерывности лога и
	 * поиска точки усечения лога фолловера.
	 */
	u64 prev_term;

	/**
	 * @brief Серийный номер записи в логе/журнале
	 *
	 * По аналогии с сообщением @a msg_append_entries @a prev_ssn не храним, так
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
 * @brief Общая реализация перехвата исключений и их обработки
 */
#define CATCH_SAY_AND_RELEASE_ERROR(__self, __flags) \
	@catch (IProtoError* e) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: sop invalid with reason[%"PRIu32": %s]: '%s'", __func__, e->code, errcode_desc (e->code), [e reason]); \
		raft_apply (_0_self, _0_flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID); \
		[e release]; \
		return; \
	} \
	@catch (Error* e) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: sop invalid with reason: '%s'", __func__, [e reason]); \
		raft_apply (_0_self, _0_flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID); \
		[e release]; \
		return; \
	} \
	@catch (id e) \
	{ \
		Raft* _0_self  = (__self); \
		u16   _0_flags = (__flags); \
		\
		say_error ("%s: %s", __func__, "unknown error"); \
		raft_apply (_0_self, _0_flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID); \
		[e free]; \
		return; \
	} \

/**
 * @brief Инициализация общего заголовка сообщения
 */
static void
raft_msg_header_init (struct raft_msg_header* _h, u64 _term)
{
	//
	// Заполняем данные заголовка
	//
	_h->version       = g_proto_version;
	_h->cfg_peers_crc = cfg_peers_crc ();
	_h->peer          = cfg_hostname_id ();
	_h->term          = _term;
}

/**
 * @brief Проверка RAFT-заголовка сообщения
 */
static bool
raft_msg_header_is_valid (struct raft_msg_header* _h)
{
	assert (_h);

	//
	// Проверяем версию сообщения
	//
	if (_h->version != g_proto_version)
	{
		say_warn ("%s: bad version %"PRIu16" instead %"PRIu16, __func__, _h->version, g_proto_version);

		return false;
	}

	//
	// Проверку @a peer делаем только если совпадают конфигурации
	//
	// От жёсткой проверки совпадения конфигураций я отказался, так как
	// @a peer используется довольно редко, а расхождение конфигураций
	// может быть вполне обычным событием, когда администраторы по кругу
	// меняют конфигурацию серверов добавляя или удаляя инстансы
	//
	// Так что проверку конфигурации делаем только там, где будет использоваться
	// @a peer
	//
	if (_h->cfg_peers_crc == cfg_peers_crc ())
	{
		//
		// Проверяем присланный идентификатор инстанса
		//
		if (!cfg_peer_name (_h->peer))
		{
			say_warn ("%s: wrong peer: %"PRIu8, __func__, _h->peer);
			return false;
		}
	}

	return true;
}

@implementation Raft
//
// Предварительные объявления некоторых функций
//
static Raft* raft_init_with_sop (Raft* _self, const struct shard_op* _sop);
static void raft_apply (Raft* _self, u8 _flags, u64 _ssn, u16 _tag, u32 _len, const void* _data);
static void raft_catchup (va_list _ap);
static void raft_check_leader (va_list _ap);
static void raft_load_from (va_list _ap);

/**
 * @brief Инициализация сообщения @a raft_msg_vote
 */
static void
raft_msg_vote_init (Raft* _self, struct raft_msg_vote* _msg)
{
	assert (_self && _msg);
	assert (!TAILQ_EMPTY (&_self->m_log));

	//
	// Последняя запись в нашем логе
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_tailq);
	assert (last_le && (last_le->ssn > 0) && ((last_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0));

	//
	// Очищаем память, чтобы у нас всегда было известно начальное
	// состояние сообщения
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// Инициализация заголовка @a iproto
	//
	_msg->header_iproto.msg_code = RAFT_REQ_VOTE;
	_msg->header_iproto.shard_id = _self->m_id;
	_msg->header_iproto.data_len = sizeof (*_msg) - sizeof (_msg->header_iproto);

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&_msg->header, _self->m_term);

	//
	// Данные для голосования
	//
	_msg->last_ssn  = last_le->ssn;
	_msg->last_term = last_le->term;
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
	// Очищаем память, чтобы у нас всегда было известно начальное
	// состояние сообщения
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// Инициализация заголовка @a iproto
	//
	// В качестве размера сообщения указываем только размер заголовка. Размер
	// сообщения будет скорректирован при отправке с учётом дополнительных
	// данных
	//
	_msg->header_iproto.msg_code = RAFT_REQ_APPEND;
	_msg->header_iproto.shard_id = _self->m_id;
	_msg->header_iproto.data_len = sizeof (*_msg) - sizeof (_msg->header_iproto);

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
 * @brief Инициализация сообщения @a raft_msg_pull
 */
static void
raft_msg_pull_init (Raft* _self, struct raft_msg_pull* _msg)
{
	assert (_self && _msg);

	//
	// Очищаем память, чтобы у нас всегда было известно начальное
	// состояние сообщения
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// Инициализация заголовка @a iproto
	//
	_msg->header_iproto.msg_code = RAFT_REQ_PULL;
	_msg->header_iproto.shard_id = _self->m_id;
	_msg->header_iproto.data_len = sizeof (*_msg) - sizeof (_msg->header_iproto);

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&_msg->header, _self->m_term);
}

/**
 * @brief Отправить ответ на RAFT-запрос
 */
static void
raft_reply (Raft* _self, struct netmsg_head* _wbuf, const struct iproto* _msg, i8 _result)
{
	assert (_self && _wbuf && _msg);

	//
	// Распределяем память под ответ в пуле @a netmsg_head. Она будет
	// потом удалена при освобождении связанной с ним памяти
	//
	struct raft_msg_reply* reply = p0alloc (_wbuf->ctx->pool, sizeof (struct raft_msg_reply));

	//
	// Инициализация заголовка @a iproto
	//
	// Длину указываем с учётом того, что поле @a ret_code входит в
	// эту длину
	//
	reply->header_iproto.msg_code = _msg->msg_code;
	reply->header_iproto.shard_id = _msg->shard_id;
	reply->header_iproto.data_len = sizeof (*reply) - sizeof (struct iproto);
	reply->header_iproto.sync     = _msg->sync;
	//
	// @a iproto_retcode заголовок сообщения
	//
	reply->header_iproto.ret_code = 0;

	//
	// Инициализация RAFT-заголовка
	//
	raft_msg_header_init (&reply->header, _self->m_term);

	//
	// Собственно результат
	//
	reply->result = _result;

	//
	// Записываем ответ в буфер для передачи
	//
	net_add_iov (_wbuf, reply, sizeof (*reply));
}

/**
 * @brief Преобразование сообщения к заданному типу
 */
#define MSG_CAST(_type, _msg) container_of ((_msg), _type, header_iproto)

/**
 * @brief Ожидание ответа либо прерывания либо таймаута
 */
static struct iproto*
raft_mbox_timedwait (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	assert (_mbox);

	struct iproto_future* msg = mbox_timedwait (_mbox, 1, _timeout);
	return msg ? msg->msg : NULL;
}

/**
 * @brief Распаковать ответ из сообщения @a iproto
 */
static struct raft_msg_reply*
raft_msg_reply_get (struct iproto* _msg)
{
	if (!_msg)
		return NULL;

	//
	// Проверяем размер данных
	//
	if (_msg->data_len != (sizeof (struct raft_msg_reply) - sizeof (struct iproto)))
	{
		say_error ("%s: got reply with wrong size %"PRIu32" instead %"PRIu64, __func__, _msg->data_len,
				   (sizeof (struct raft_msg_reply) - sizeof (struct iproto)));
		return NULL;
	}

	struct iproto_retcode* msg = (struct iproto_retcode*)_msg;

	//
	// Проверяем, что получен ответ о выполнении запроса
	//
	// В случае ошибки в блоке данных возвращается её текстовое описание.
	// В данном случае @a ret_code - это код ошибки протокола @a iproto, а
	// не результат выполнения запрошенной по протоколу RAFT операции,
	// который передаётся в поле @a msg_reply::result!
	//
	if (msg->ret_code != 0)
	{
		say_warn ("%s: error from peer: sync:%x 0x%x %.*s", __func__, msg->sync, msg->ret_code,
				  msg->data_len - (u32)sizeof (u32), msg->data);

		return NULL;
	}

	//
	// Полученный ответ
	//
	struct raft_msg_reply* reply = container_of (msg, struct raft_msg_reply, header_iproto);

	//
	// Возвращаем с проверкой на валидность заголовка
	//
	return (reply && raft_msg_header_is_valid (&reply->header)) ? reply : NULL;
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
	assert (_self->m_peers_count < UINT8_MAX);

	//
	// Если текущая конфигурация не имеет инстансов, то не с кем соединяться
	//  и возвращаем невалидный кворум
	//
	if (_self->m_peers_count == 0)
		return 0;

	//
	// В режиме POR нам достаточно сохранить запись у себя
	//
	if (_self->m_mode == SHARD_MODE_POR)
		return 1;

	//
	// В остальных случаях считаем простое большинство
	//
	return _self->m_peers_count/2 + 1;
}

/**
 * @brief Получение указателя на RAFT-шард из сообщения с проверкой
 */
static Raft*
raft_getSelf (struct iproto* _msg)
{
	assert (_msg);

	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_msg->shard_id);
	if (!shard)
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "no such shard:%"PRIu16, _msg->shard_id);

	//
	// Проверяем, что это действительно RAFT-шард
	//
	// Для C++ легко меняется на dynamic_cast<Raft*>, поэтому оставляем
	//
	if ([(id)shard class] != [Raft class])
		iproto_raise_fmt (ERR_CODE_BAD_CONNECTION, "not a RAFT shard:%"PRIu16, _msg->shard_id);

	return (Raft*)shard;
}

/**
 * @brief Индекс заданного инстанса в текущей конфигурации шарда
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

/**
 * @brief Обновить время начала перевыборов при отсутствии сообщений
 *        от лидера
 */
static void
raft_deadline_update (Raft* _self)
{
	//
	// Случайное число для инициализации генератора случайных чисел,
	// вычисляемое при старте программы
	//
	static unsigned int seed = 0;
	if (seed == 0)
		seed = getpid ()^time (NULL);

	//
	// Задержка до начала перевыборов. В соответствии с алгоритмом RAFT
	// вносим неопределённость для ускорения перевыборов однако с условием,
	// чтобы это время перекрывало максимальный период прихода nop сообщений
	// от лидера хотя бы на одну вторую этого периода, чтобы избежать "биений",
	// когда лидер то успевает прислать keepalive-сообщение, то не успевает:
	//
	// cfg.nop_hb_delay*(1 + 1/2) <= timeout < cfg.nop_hb_delay*2
	//
	ev_tstamp timeout = cfg.nop_hb_delay*(1.0 + 1.0/2.0 + (ev_tstamp)rand_r (&seed)/RAND_MAX);

	//
	// Новое время до которого лидер должен прислать подтверждающее
	// сообщение
	//
	_self->m_deadline = ev_now () + timeout;
}

/**
 * @brief Сохранить в журнале запись в точности как есть
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_row (Raft* _self, const struct row_v14* _row, u32 _len, const void* _data)
{
	assert (_self);
	assert (_row);
	assert ((_row->len > 0) || ((_len > 0) && _data));
	assert (rcvr_wlog ());

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];
	//
	// Присоединяем запись к пакету
	//
	[rcvr_wlog () pack_append:&pack row:(void*)_row];
	//
	// Если задано, то присоединяем данные
	//
	if (_len > 0)
		[rcvr_wlog () pack_append:&pack len:_len data:_data];

	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->ssn == _row->ssn));

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief Сохранить в журнале данные снапшота
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_snap_data (Raft* _self, u64 _scn, u16 _tag, u32 _len, const void* _data)
{
	assert (_self);
	assert (rcvr_wlog ());
	assert (_scn > 0);

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];

	//
	// Инициализируем заголовок записи
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _scn;
	row.tag      = snap_data|TAG_WLOG;
	row.tm       = ev_now ();

	//
	// Присоединяем запись к пакету
	//
	[rcvr_wlog () pack_append:&pack row:&row];
	//
	// Присоединяем заданный тэг
	//
	[rcvr_wlog () pack_append:&pack len:sizeof (_tag) data:&_tag];
	//
	// Присоединяем данные
	//
	[rcvr_wlog () pack_append:&pack len:_len data:_data];

	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->ssn == row.ssn));

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief Сохранить в журнале коммит для данного инстанса шарда
 *
 * Данные записи пишет только лидер шарда, чтобы сохранить информацию о
 * записях, для которых он собрал кворум и которые были подтверждены
 * пользователю как закоммиченные.
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_commit (Raft* _self, u64 _scn)
{
	assert (_self);
	assert (rcvr_wlog ());
	assert (_scn > 0);

	//
	// Инициализируем заголовок записи
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _scn;
	row.tag      = shard_commit|TAG_WLOG;
	row.tm       = ev_now ();

	//
	// Сохраняем запись на диске
	//
	return raft_wlog_row (_self, &row, sizeof (_scn), &_scn);
}

/**
 * @brief Сохранить в журнале результат голосования данного инстанса шарда
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_vote (Raft* _self, u8 _vote)
{
	assert (_self);
	assert (rcvr_wlog ());

	//
	// Имя инстанса, за которого отдан наш голос
	//
	// Нам нужно сохранить именно имя, а не идентификатор, так как
	// между загрузками конфигурация может поменяться и идентификаторы
	// изменятся
	//
	const char* vote = cfg_peer_name (_vote);

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];

	//
	// Инициализируем заголовок записи
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _self->m_commited->ssn;
	row.tag      = shard_vote|TAG_WLOG;
	row.tm       = ev_now ();

	//
	// Размер собственного имени
	//
	assert (cfg.hostname && (strlen (cfg.hostname) < UINT8_MAX));
	u8 peer_len = (u8)strlen (cfg.hostname) + 1;

	//
	// Размер имени инстанса, за который отдан наш голос
	//
	assert (vote && (strlen (vote) < UINT8_MAX));
	u8 vote_len = (u8)strlen (vote) + 1;

	//
	// Присоединяем запись к пакету
	//
	[rcvr_wlog () pack_append:&pack row:&row];
	//
	// Присоединяем к записи выборный период голосующего
	//
	[rcvr_wlog () pack_append:&pack len:sizeof (_self->m_term) data:&_self->m_term];
	//
	// Присоединяем собственное имя
	//
	[rcvr_wlog () pack_append:&pack len:sizeof (peer_len) data:&peer_len];
	[rcvr_wlog () pack_append:&pack len:peer_len data:cfg.hostname];
	//
	// Присоединяем имя инстанса, за который отдан наш голос
	//
	[rcvr_wlog () pack_append:&pack len:sizeof (vote_len) data:&vote_len];
	[rcvr_wlog () pack_append:&pack len:vote_len data:vote];

	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->ssn == 0));

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief Сохранить в журнале запись из лога
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_entry (Raft* _self, struct log_entry* _le)
{
	assert (_self);
	assert (rcvr_wlog ());
	assert (_le);
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) == 0);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_WLOG);

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];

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
	// Присоединяем запись к пакету
	//
	[rcvr_wlog () pack_append:&pack row:&row];
	//
	// Выборный период мастера, который создал предыдущую запись
	//
	[rcvr_wlog () pack_append:&pack len:(sizeof (_le->prev_term)) data:&_le->prev_term];
	//
	// Выборный период лидера, который создал данную запись
	//
	[rcvr_wlog () pack_append:&pack len:(sizeof (_le->term)) data:&_le->term];
	//
	// Присоединяем пользовательские данные
	//
	[rcvr_wlog () pack_append:&pack len:_le->len data:_le->data];

	//
	// "Захватываем" данную запись на время сохранения её данных в
	// журнале
	//
	// Это нужно для правильного усечения лога, где при удалении записи
	// необходимо прервать нити, которые "держат" удаляемые записи
	//
	_le->waiter = fiber;
	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->row_count == 0) || (reply->ssn == row.ssn));
	//
	// "Освобождаем" запись от ожидающей нити
	//
	_le->waiter = nil;

	//
	// Запоминаем @a lsn, присвоенный записи в локальном журнале
	//
	_le->lsn = (reply && (reply->row_count == 1)) ? reply->lsn : 0;

	//
	// Отмечаем, что данная запись успешно сохранена в журнале
	//
	_le->flags |= (reply && (reply->row_count == 1)) ? LOG_ENTRY_FLAG_PERSIST : 0;

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief При необходимости выполнить сохранение данных об удалении шарда из
 *        журнала на данном инстансе и запросить сброс снапшота
 */
static void
raft_wlog_remove (Raft* _self)
{
	assert (_self);

	//
	// Если работает журнал, то это значит, что мы получили команду удаления
	// шарда либо от клиента либо от другого инстанса и нам надо сбросить
	// @a scn шарда, разорвать журнал и запросить сохранение снапшота
	//
	if (rcvr_wlog ())
	{
		//
		// Сбрасываем @a scn для данного снапшота в 0 и разрываем журнала
		//
		struct wlog_pack pack;
		[rcvr_wlog () pack_prepare:&pack];
		[rcvr_wlog () pack_append:&pack row:control_row (_self->m_id, wlog_scn|TAG_SYS, 0, NULL, fiber->pool)];
		[rcvr_wlog () pack_append:&pack row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool)];
		const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

		//
		// FIXME: если запись не успешна, то пока паникуем, так как я не придумал, что
		//       здесь лучше сделать
		//
		if (!reply || (reply->row_count != 2))
			panic ("%s: can't reset shard:%"PRIu16" scn and cut wlog", __func__, _self->m_id);

		//
		// Если всё ок, то запрашиваем сохранение снапшота через 2*nop_hb_delay секунды
		// с тем, чтобы за это время в новом файле журнала сохранились записи для всех
		// активных шардов (как минимум nop|TAG_WLOG сгенерированные локально для тех
		// шардов, для которых данный инстанс является лидером, либо полученные с лидеров
		// шардов для тех шардов, для которых он лидером не является)
		//
		if (!rcvr_snapshot_request ())
			say_warn ("%s: can't requrest snapshot, check shards state and request it manually", __func__);
	}
}

/**
 * @brief Пересчитать накопленную контрольную сумму и сохранить её в
 *        циклическом буфере шарда
 */
static void
raft_run_crc_update (Raft* _self, u64 _ssn, u32 _len, const void* _data)
{
	assert (_self);
	assert ((_self->m_last_crc_ssn == 0) || (_self->m_last_crc_ssn + 1) == _ssn);

	//
	// Запоминаем новый @a _ssn
	//
	_self->m_last_crc_ssn = _ssn;

	//
	// Пересчитываем накопленную контрольную сумму с учётом новых данных
	//
	run_crc_calc (&_self->m_run_crc, _len, _data);

	//
	// Сохраняем контрольную сумму в циклическом буфере для сверки
	//
	struct run_crc_entry entry = {.ssn = _ssn, .value = _self->m_run_crc};
	run_crc_record (&_self->m_run_crc_log, &entry);
}

/**
 * @brief Переустановить необходимые соединения
 */
static void
raft_reconnect_all (Raft* _self, bool _restart)
{
	assert (_self);

	//
	// Новый пустой список соединений
	//
	struct iproto_egress* cpeers[_self->m_peers_count];
	memset (cpeers, 0, sizeof (cpeers));

	//
	// Если задан реконнект, а не просто отключение всех соединений и
	// мы являемся лидером или кандидатом, то открываем соединения со
	// всеми своими фолловерами
	//
	if (_restart && ((_self->m_role == SHARD_ROLE_CANDIDATE) || ((_self->m_role == SHARD_ROLE_LEADER) && (_self->m_mode == SHARD_MODE_RAFT))))
	{
		for (int i = 0; i < _self->m_peers_count; ++i)
		{
			//
			// Сами с собой не соединяемся
			//
			if (_self->m_peers[i] != cfg_hostname_id ())
				cpeers[i] = remote_add_peer_primary (peer_addr (cfg_peer_name (_self->m_peers[i]), PORT_PRIMARY));
		}
	}

	//
	// Закрываем все текущие соединения
	//
	// Поскольку у нас реализован подсчёт ссылок для соединений, распределённых
	// в одном и том же контексте, и вместо открытия нового соединения мы
	// получаем дополнительную ссылку на уже имеющееся соединение если заданы
	// те же параметры, то здесь происходит отключение только тех соединений,
	// которые отсутствуют в новом списке инстанстов. Остальные соединения не
	// прерываются, просто меняются их счётчики ссылок
	//
	// Проходим по всему списку соединений на случай, если изменилось число
	// инстансов шарда
	//
	for (u8 i = 0; i < nelem (_self->m_cpeers); ++i)
	{
		if (_self->m_cpeers[i])
		{
			iproto_remote_stop_reconnect (_self->m_cpeers[i]);
			_self->m_cpeers[i] = nil;
		}
	}

	//
	// Запоминаем новый список соединений
	//
	memcpy (_self->m_cpeers, cpeers, sizeof (cpeers));
}

/**
 * @brief Остановить загрузчик данных
 */
static void
raft_reader_stop (Raft* _self)
{
	assert (_self);

	if (_self->m_reader)
	{
		[_self->m_reader stop];
		[_self->m_reader release];
		_self->m_reader = nil;
	}
}

/**
 * @brief Остановить нить проверки активности лидера
 */
static void
raft_check_leader_stop (Raft* _self)
{
	assert (_self);

	//
	// Если нам пришёл вызов от другой нити, нежели raft_check_leader,
	// то снимаем её с ожидания события
	//
	if (_self->m_check_leader && (_self->m_check_leader != fiber))
		resume (_self->m_check_leader, NULL);

	//
	// Устанавливаем @a m_check_leader в nil, чтобы сообщить нити
	// raft_check_leader о необходимости завершиться ASAP, если
	// вызов пришёл из этой нити
	//
	_self->m_check_leader = nil;
}


/**
 * @brief Остановить нить загрузки
 */
static void
raft_load_from_stop (Raft* _self)
{
	assert (_self);

	//
	// Останавливаем работу загрузчика
	//
	raft_reader_stop (_self);

	//
	// Устанавливаем @a m_load_from в nil, чтобы сообщить нити
	// raft_load_from о необходимости завершиться ASAP
	//
	_self->m_load_from = nil;
}

/**
 * @brief Остановить рабочие нити шарда
 */
static void
raft_workers_stop (Raft* _self)
{
	assert (_self);

	//
	// Прерываем нити синхронизации с фолловерами, если запущены
	//
	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		//
		// Если нам пришёл вызов от другой нити, нежели m_catchup[i],
		// то снимаем её с ожидания события
		//
		if (_self->m_catchup[i] && (_self->m_catchup[i] != fiber))
			resume (_self->m_catchup[i], NULL);

		//
		// Устанавливаем @a m_catchup[i] в nil, чтобы сообщить о необходимости
		// завершиться ASAP, если вызов пришёл из самой нити raft_catchup
		//
		_self->m_catchup[i] = nil;
	}

	//
	// Прерываем все нити, которые ждали завершения каких-либо операций над
	// записями в нашем логе с отменой этих операций и отлупом клиентам. Что
	// успели сохранить на диске, то и останется в логе, не важно, получен на
	// них был кворум или нет. Если что, то пригодится в торговле за лидерство
	//
	// Параллельные нити у нас могут появится в любом режиме, как лидера,так и
	// фолловера, так как при работе лидера режиме RAFT он будет отправлять из своих
	// воркеров запросы к фолловерам параллельно и на фолловерах так же могут появиться
	// параллельные запросы
	//
	// При этом нити, пишушие в журнал выстраиваются в жесткую последовательность
	// в порядке запуска процесса записи. При этом гарантируется, что завершаться
	// они тоже будут в том же порядке, что и поступали. Если возникнет ошибка
	// записи, то все процессы записи, которые не были сохранены в журнале, будут
	// отменяться в обратном поступлению порядке. Это гарантируется реализацией
	// WLog.
	//
	// Для нитей ждущих подтверждения кворума (на лидере) порядок подтверждения
	// не гарантирован. При этом если нам поступил отказ в кворуме по одному из
	// запросов, то мы переходим в режим фолловера и откатываем все нити, которые
	// ждут записи или кворума вне зависимости от того, до или после записи, не
	// подтвердившей кворум, они находятся. Если же на запись пришёл кворум, то
	// подтверждаем не только ту запись, которая получила кворум, но и все
	// предыдущие, даже если они ещё не подтвердили кворум для себя
	//
	// Поскольку подтверждение кворума может быть запущено только после сохранения
	// записи на диск, а подверждение записи всегда делается в порядке поступления
	// запросов (то есть невозможна ситуация, когда пришло подтверждение на запись
	// в то время как одна из предыдущих записей на диске не сохранена), то
	// подтверждение предшествующих записей по кворуму вполне корректно
	//
	// Прерывание нити, ждущей записи на диск, так же вполне корректно, так как
	// соответствующий пакет будет из очереди на запись удалён и при приходе
	// подтверждения от WLog ответ будет просто проигнорирован. То, что был
	// получен отказ на запись, которая в итоге сохранилась в журнале, не опасно,
	// так как прерывать можно только неподтверждённые записи, а работа с откатами
	// @a ssn у нас реализована
	//
	struct log_entry* le;
	struct log_entry* tmp;
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_tailq, link, tmp)
	{
		//
		// Проходим только до закоммиченной записи, так как до неё
		// никаких нитей, ждущих завершения операция над записями,
		// быть не должно
		//
		if (le->ssn <= _self->m_commited->ssn)
			break;

		//
		// Прерываем ждущую нить. Если нить ждала сохранения записи на диск,
		// то она сама удалит запись (в raft_append), поэтому прерываем нити
		// с конца лога, чтобы удаление выполнялось в порядке, обратном
		// добавлению записей в лог. Если же здесь ждала кворума нить
		// сабмита, то для неё тоже важно прерывание в обратном порядке, так
		// как она будет делать откат модификаций внутренних данных, которые
		// не могут отменяться с середины
		//
		if (le->waiter && (le->waiter != fiber))
		{
			say_debug ("%s: resume worker of ssn:%"PRIu64, __func__, le->ssn);
			resume (le->waiter, NULL);
		}

		//
		// Здесь мы обращаться к записи не можем, так как она может быть уже
		// удалена из лога и их памяти
		//
	}
}

/**
 * @brief Проверить текущую конфигурацию шарда на валидность
 */
static bool
raft_is_valid (Raft* _self)
{
	assert (_self);

	//
	// Проверяем количество идентификаторов инстансов
	//
	if (_self->m_peers_count == 0)
		return false;

	//
	// Проверяем валидность самих идентификаторов инстансов
	//
	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		if (_self->m_peers[i] == 0)
			return false;
	}

	//
	// Проверяем, что конфигурация соответствует данному инстансу
	//
	return [_self is_local];
}

/**
 * @brief Сменить свой статус на статус лидера заданного выборного
 *        цикла
 */
static void
raft_as_leader (Raft* _self, u64 _term)
{
	assert (_self && _self->m_commited && !TAILQ_EMPTY (&_self->m_log));
	assert (_self->m_mode == RCVR_MODE_NORMAL);
	assert (_self->m_term <= _term);
	assert (raft_is_valid (_self));

	//
	// Останавливаем загрузчик данных
	//
	raft_reader_stop (_self);
	//
	// Останавливаем нить наблюдения за лидером
	//
	raft_check_leader_stop (_self);

	//
	// В новом цикле мы ни за кого не голосовали
	//
	if (_self->m_term < _term)
		_self->m_voted_for = 0;

	_self->m_role = SHARD_ROLE_LEADER;
	_self->m_term = _term;

	//
	// Переустанавливаем соединения с фолловерами
	//
	raft_reconnect_all (_self, true);

	//
	// Запускаем синхронизацию с фолловерами в любом режиме, чтобы все фолловеры
	// переключились на нас при принудительной смене лидера шарда в режиме POR и
	// гарантировать распространение лога в режиме RAFT
	//
	// Начинаем с 1, так как 0 - зарезервирован под соединение с самим лидером
	//
	for (int i = 1; i < _self->m_peers_count; ++i)
	{
		if (!_self->m_catchup[i])
			fiber_create ("raft/catchup", raft_catchup, _self, i);
	}
}

/**
 * @brief Сменить свой статус на статус кандидата заданного
 *        выборного цикла
 *
 * Это может сделать только нить слежения за активностью лидера на
 * фолловере.
 */
static void
raft_as_candidate (Raft* _self, u64 _term)
{
	assert (_self && _self->m_commited && !TAILQ_EMPTY (&_self->m_log));
	assert ((_self->m_term < _term));
	assert (_self->m_role == SHARD_ROLE_FOLLOWER);
	assert (_self->m_mode == RCVR_MODE_NORMAL);
	assert (_self->m_check_leader == fiber);
	assert (raft_is_valid (_self));

#ifndef NDEBUG
	//
	// Проверяем, что нет висящих нитей на записях, так как переход
	// в режим кандидата может быть выполнен только из на фолловере
	// при длительном отсутствии данных от лидера. При таких условиях
	// не понятно, откуда могут взяться висящие нити
	//
	struct log_entry* le;
	TAILQ_FOREACH (le, &_self->m_log, link)
	{
		assert (!le->waiter);
	}
#endif

	//
	// В новом цикле мы ни за кого не голосовали
	//
	if (_self->m_term < _term)
		_self->m_voted_for = 0;

	_self->m_role = SHARD_ROLE_CANDIDATE;
	_self->m_term = _term;

	//
	// Останавливаем загрузку данных с лидера, если была запущена
	//
	raft_reader_stop (_self);

	//
	// Переустанавливаем соединения в соответствии с конфигурацией для
	// того, чтобы можно было запросить голоса у других инстансов шарда
	//
	raft_reconnect_all (_self, true);
}

/**
 * @brief Сменить свой статус на статус фолловера заданного выборного
 *        цикла
 *
 * Это единственный режим в который можно перейти не в нормальном режиме
 * работы или с невалидной конфигурацией.
 *
 * FIXME: ещё раз проверить места вызовов на согласованность кода.
 */
static void
raft_as_follower (Raft* _self, u64 _term, bool _restart)
{
	assert (_self);
	assert (_self->m_term <= _term);

	//
	// В новом цикле мы ни за кого не голосовали
	//
	if (_self->m_term < _term)
		_self->m_voted_for = 0;

	//
	// Меняем свою роль и выборный цикл
	//
	_self->m_role = SHARD_ROLE_FOLLOWER;
	_self->m_term = _term;

	//
	// Останавливаем загрузку данных с лидера, если была запущена
	//
	raft_reader_stop (_self);

	//
	// Останавливаем нити синхронизации, если были запущены
	//
	raft_workers_stop (_self);

	//
	// Останавливаем нить слежения за лидером, если была запущена
	//
	raft_check_leader_stop (_self);

	//
	// Во всех режимах работы кроме нормального с валидной конфигурацией
	// останавливаем все соединения
	//
	if ((_self->m_mode != RCVR_MODE_NORMAL) || !raft_is_valid (_self))
	{
		raft_reconnect_all (_self, false);
		return;
	}

	//
	// Обновляем время получения подтверждающего сообщения от лидера для того,
	// чтобы данный инстанс вышел на голосование за лидерство последним
	//
	raft_deadline_update (_self);

	//
	// Переустанавливаем соединения в соответствии с новой конфигурацией
	//
	raft_reconnect_all (_self, _restart);

	//
	// Если задан рестарт в режиме POR и не мы являемся лидером, то запускаем
	// загрузчик данных с лидера в режиме постоянного слежения за его логом
	//
	if (_restart && (_self->m_mode == SHARD_MODE_POR) && (_self->m_peers[0] != cfg_hostname_id ()))
	{
		//
		// Соединение с feeder'ом лидера
		//
		const struct sockaddr_in* wal_feeder = peer_addr (cfg_peer_name (_self->m_peers[0]), PORT_FEEDER);
		assert (wal_feeder);

		//
		// Запускаем загрузчик в работу без таймаута, так как это работа
		// в режиме слежения за новыми данными, появляющимися в журнале
		// лидера, время появления которых не определено
		//
		// Здесь всегда загрузка идёт начиная с журнала. Загрузка снапшота
		// должна была быть выполнена при старте шарда
		//
		_self->m_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:[_self scn] shard:[_self id] peer:wal_feeder ver:3];
		[_self->m_reader hot_standby:_self timeout:0];
	}

	//
	// Если задан рестарт в режиме RAFT, то запускаем нить наблюдения за лидером
	//
	// Если при этом мы и являемся лидером и при этом единственным инстансом шарда,
	// то через какое-то время сработает таймер отсутствия подтверждения данных от
	// лидера и мы автоматически станем лидером данного шарда
	//
	if (_restart && (_self->m_mode == SHARD_MODE_RAFT))
		fiber_create ("raft/check_leader", raft_check_leader, _self);
}

/**
 * @brief Создать пустую запись в логе
 */
static struct log_entry*
raft_log_entry_alloc_dummy (Raft* _self, u64 _prev_term, u64 _scn, u64 _term)
{
	//
	// При создании записи "пустышки" лог должен быть пуст
	//
	assert (TAILQ_EMPTY (&_self->m_log));

	//
	// Создаём запись в логе
	//
	// Пустышка всегда отражает ранее закоммиченное и сохранённое состояние шарда,
	// поэтому помимо флага LOG_ENTRY_DUMMY она имеет флаг LOG_ENTRY_PERSIST
	//
	struct log_entry* le = salloc (sizeof (struct log_entry));
	le->waiter    = nil;
	le->flags     = LOG_ENTRY_FLAG_PERSIST|LOG_ENTRY_FLAG_DUMMY;
	le->scn       = _scn;
	le->prev_term = _prev_term;
	le->ssn       = _scn;
	le->term      = _term;
	le->tag       = 0;
	le->tm        = 0.0;
	le->len       = 0;

	say_debug2 ("%s: create dummy log entry with prev term:%"PRIu64", scn/ssn:%"PRIu64", term:%"PRIu64,
				__func__, le->prev_term, le->ssn, le->term);

	//
	// Добавляем новую запись в лог
	//
	TAILQ_INSERT_TAIL (&_self->m_log, le, link);

	return le;
}

/**
 * @brief Создать новую запись в логе с заданным состоянием и данными
 *
 * Мы не можем здесь полагаться на локальные данные, так как нам нужно как создавать
 * записи в логе на основе локальных данных (на лидере при получении запроса от
 * пользователя), так и на фолловере на основе данных, пришедших по сети от лидера.
 * Поэтому мы передаём полный набор данных для создания записи только контролируя,
 * что они согласуются с имеющимися локальными данными.
 */
static struct log_entry*
raft_log_entry_alloc (Raft* _self, int _state, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag, double _tm, u32 _len, const void* _data)
{
	//
	// Тип обязательно должен быть TAG_WLOG
	//
	assert ((_tag&TAG_TYPE_MASK) == TAG_WLOG);
	//
	// И @a ssn и @a term должны быть назначены
	//
	assert ((_ssn > 0) && (_term > 0));

	//
	// Последняя запись в журнале (не важно, сохранённая на диск и подтверждённая
	// кворумом или нет)
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_tailq);
	//
	// Она должна существовать
	//
	assert (last_le);

	//
	// Проверяем связность лога
	//
	assert (last_le->ssn == (_ssn - 1));
	assert (last_le->term == _prev_term);

	//
	// Создаём запись в логе
	//
	struct log_entry* le = salloc (sizeof (struct log_entry) + _len);
	le->waiter    = nil;
	le->flags     = _state;
	le->scn       = _scn;
	le->prev_term = _prev_term;
	le->ssn       = _ssn;
	le->term      = _term;
	le->tag       = _tag;
	le->tm        = _tm;
	le->len       = _len;
	if (_len > 0)
		memcpy (le->data, _data, _len);

	say_debug2 ("%s: create log entry[%"PRIu16"] with scn:%"PRIu64", prev term:%"PRIu64", ssn:%"PRIu64", term:%"PRIu64", tag:%s",
				__func__, _self->m_id, le->scn, le->prev_term, le->ssn, le->term, xlog_tag_to_a (le->tag, NULL));

	//
	// Добавляем новую запись в лог
	//
	TAILQ_INSERT_TAIL (&_self->m_log, le, link);

	return le;
}

/**
 * @name Для лучшего понимания что именно ожидается в точке вызова
 *       определяем макро-константы для функции raft_log_entry_discard
 */
/** @{*/
#define LOG_ENTRY_TAIL (false)
#define LOG_ENTRY_HEAD (true)
/** @}*/

/**
 * @brief Удалить запись из головы или хвоста лога
 *
 * param[in] _head показывает из начала или из конца очереди будет
 *                 удаляться запись. Используется только для контроля
 */
static void
raft_log_entry_discard (Raft *_self, struct log_entry *_le, bool _head)
{
	//
	// Проверяем, что позиция записи в списке соответствует ожиданиям
	//
	assert (( _head && (_le == TAILQ_FIRST (&_self->m_log))) ||
			(!_head && (_le == TAILQ_LAST  (&_self->m_log, log_tailq))));

	//
	// Собственно удаляем запись из лога и из памяти
	//
	TAILQ_REMOVE (&_self->m_log, _le, link);
	sfree (_le);
}

/**
 * @brief "Обрезать" хвост лога в памяти по заданную запись, включая её саму
 */
static void
raft_log_truncate (Raft* _self, struct log_entry* _needle)
{
	assert (_self->m_role == SHARD_ROLE_FOLLOWER);

	struct log_entry* le;
	struct log_entry* tmp;

	//
	// Первый проход по списку записей с отменой нитей, ожидающих
	// сохранения записей на диске (других здесь быть не может, так
	// как вызов raft_log_truncate может быть выполнен только в
	// режиме фолловера)
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_tailq, link, tmp)
	{
		//
		// Закоммиченные записи не могут быть отсечены
		//
		assert (_self->m_commited->ssn <  le->ssn);
		//
		// Текущая нить не может быть в числе ждущих
		//
		assert (le->waiter != fiber);
		//
		// Здесь может быть только нить, которая ждёт сохранения записи
		// на диск, нити, которая ждёт кворума, здесь быть не может
		//
		assert (( le->waiter && ((le->flags&LOG_ENTRY_FLAG_PERSIST) == 0)) ||
				(!le->waiter && ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0)));

		//
		// Прерываем нить, ждущую сохранения записи в журнал. Она сама
		// удалит запись (в raft_append), поэтому прерываем нити с конца
		// лога, чтобы они корректно удалялись
		//
		if (le->waiter)
		{
			say_debug ("%s: resume worker of ssn:%"PRIu64, __func__, le->ssn);

			resume (le->waiter, NULL);
		}

		//
		// Прошли до заданной записи в логе (включая её саму) - завершаем
		// проход по логу
		//
		if (le == _needle)
			break;
	}

	//
	// Здесь записи больше ничего не должно "держать", поэтому их можно
	// удалить
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_tailq, link, tmp)
	{
		say_warn ("%s: remove log entry with ssn:%"PRIu64, __func__, le->ssn);

		//
		// Закоммиченные записи не могут быть отсечены
		//
		assert (_self->m_commited->ssn <  le->ssn);
		//
		// Запись ничего не должно "держать"
		//
		assert (!le->waiter);
		//
		// В логе должны остаться только сохранённые на диске записи
		//
		assert ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);

		//
		// Удаляем запись из хвоста лога
		//
		raft_log_entry_discard (_self, le, LOG_ENTRY_TAIL);

		//
		// Завершаем как только удалили все записи до заданной, включая
		// её саму
		//
		if (le == _needle)
			break;
	}
}

/**
 * @brief Проверить полное совпадение записи с заданными параметрами
 */
static bool
raft_log_entry_equal_to (Raft* _self, struct log_entry* _le, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag, u32 _len, const void* _data)
{
	if (_le->scn != _scn)
	{
		say_error ("%s: shard:%"PRIu16" mismatch scn local:%"PRIu64" remote:%"PRIu64,
				   __func__, _self->m_id, _le->scn, _scn);
		return false;
	}

	if (_le->prev_term != _prev_term)
	{
		say_error ("%s: shard:%"PRIu16" mismatch prev_term local:%"PRIu64" remote:%"PRIu64,
				   __func__, _self->m_id, _le->prev_term, _prev_term);
		return false;
	}

	if (_le->ssn != _ssn)
	{
		say_error ("%s: shard:%"PRIu16" mismatch ssn local:%"PRIu64" remote:%"PRIu64,
				   __func__, _self->m_id, _le->ssn, _ssn);
		return false;
	}

	if (_le->term != _term)
	{
		say_error ("%s: shard:%"PRIu16" mismatch term local:%"PRIu64" remote:%"PRIu64,
				   __func__, _self->m_id, _le->term, _term);
		return false;
	}

	if (_le->tag != _tag)
	{
		char tag_local[32];
		xlog_tag_to_a (_le->tag, tag_local);
		char tag_remote[32];
		xlog_tag_to_a (_tag, tag_remote);

		say_error ("%s: shard:%"PRIu16" mismatch tag local:%s remote:%s",
				   __func__, _self->m_id, tag_local, tag_remote);
		return false;
	}

	if (_le->len != _len)
	{
		say_error ("%s: shard:%"PRIu16" mismatch prev_term local:%"PRIu32" remote:%"PRIu32,
				   __func__, _self->m_id, _le->len, _len);
		return false;
	}

	if (memcmp (_le->data, _data, _len) != 0)
	{
		say_error ("%s: shard:%"PRIu16" data mismatch", __func__, _self->m_id);
		return false;
	}

	return true;
}

/**
 * @brief Добавить запись в лог с усечением лога при необходимости
 *
 * @a _prev_le - это предыдущая запись, после которой должна быть добавлена
 * новая (точка схождения данного лога и лога лидера). Это не обязательно
 * последняя запись в логе.
 */
static struct log_entry*
raft_log_entry_append (Raft* _self, struct log_entry* _prev_le, u8 _flags, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag, double _tm, u32 _len, const void* _data)
{
	assert (_prev_le);
	assert (_prev_le->ssn == (_ssn - 1));
	assert (_prev_le->term == _prev_term);
	assert (_prev_le->ssn >= _self->m_commited->ssn);

	say_debug2 ("%s: append log entry with scn:%"PRIu64", prev term:%"PRIu64", "
				"ssn:%"PRIu64", term:%"PRIu64", tag:%s and len:%i", __func__,
				_scn, _prev_term, _ssn, _term, xlog_tag_to_a (_tag, NULL), _len);

	//
	// Следующая запись в нашем логе за найденной точкой схождения логов
	//
	// Начиная с этой записи будет обрезан весь "хвост" лога. Однако эта
	// запись может оказаться эквивалентной добавляемой записи, тогда
	// ничего делать не надо, идёт повторная отправка лога лидера
	//
	struct log_entry* next_le = TAILQ_NEXT (_prev_le, link);

	//
	// Если новая запись не является простым продолжением нашего лога
	//
	if (next_le)
	{
		//
		// Проверяем корректность индексов
		//
		assert (next_le->ssn == _ssn);

		//
		// Если выборные циклы у записей совпадают, то и записи должны быть
		// эквивалентны. Это условие алгоритма RAFT, если он реализован
		// правильно
		//
		// Логи могут не совпадать, если данные взяты от совершенно разных
		// кластеров. Поскольку для LOG_ENTRY_DUMMY мы можем проверить только
		// выборные циклы, то при определённых обстоятельствах могут возникнуть
		// необнаружимые данным способом ошибки. Однако с учётом того, что мы
		// считаем и сверяем контрольные суммы журналов по каждому шарду, то
		// любое несовпадение логов так или иначе будет обнаружено
		//
		if (next_le->term == _term)
		{
			if (!raft_log_entry_equal_to (_self, next_le, _scn, _prev_term, _ssn, _term, _tag, _len, _data))
			{
				raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
				return NULL;
			}

			//
			// Т.к. запись таже самая, то "хвост" лога можно не обрезать, он может
			// быть валидными. Это будет проверено по мере присылания новых записей
			// лидером (этап синхронизации логов после выбора нового лидера)
			//
			// Так что просто возвращаем ранее добавленную в лог запись не меняя
			// лога
			//
			return next_le;
		}

		//
		// Запись в логе, начиная с которой будем отрезать "хвост", должна быть
		// от одного из предыдущих выборных циклов
		//
		// Если это не так, то мы обнаружили невосстановимое разрушение лога,
		// которое требует вмешательства администратора. Переводим шард в
		// невалидное состояние и сообшаем о невозможности добавления записи
		//
		if (next_le->term >= _term)
		{
			say_error ("%s: unrecoverable log error found for shard:%"PRIu16" incompatible term local:%"PRIu64" remote:%"PRIu64,
					   __func__, _self->m_id, next_le->term, _term);

			raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
			return NULL;
		}

		//
		// Записи в логах различаются, добавляемая запись более "свежая", чем
		// имеющаяся у нас (и все последующие наши записи), поэтому отсекаем
		// "хвост" лога до заданной записи (включая её)
		//
		raft_log_truncate (_self, next_le);
	}

	//
	// Здесь @a _prev_le должен совпадать с последней записью в логе
	//
	assert (_prev_le == TAILQ_LAST (&_self->m_log, log_tailq));

	//
	// Добавляем новую запись в конец лога, сразу после @a _prev_le
	//
	return raft_log_entry_alloc (_self, _flags, _scn, _prev_term, _ssn, _term, _tag, _tm, _len, _data);
}

/**
 * @brief Сохранить запись из лога в памяти на диск
 *
 * @return статус сохранения записи:
 *             *  1 - запись успешно сохранена;
 *             *  0 - запись не сохранена;
 *             * -1 - сохранение записи прервано другой нитью.
 */
static int
raft_log_entry_persist (Raft* _self, struct log_entry* _le)
{
	assert (_self);
	assert (_le);
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) == 0);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_WLOG);
	assert (_le == TAILQ_LAST (&_self->m_log, log_tailq));

	//
	// Данная нить не должна быть в "заснувшем" состоянии
	//
	// FIXME: проверить, что я правильно понял смысл того, что здесь
	//        проверяется
	//
	// FIXME: это, похоже нужно, так как в raft_wlog_entry данная нить будет
	//        переведена в режим ожидания записи на диск и нужно убедиться,
	//        что это можно сделать
	//
	assert (fiber->wake_link.tqe_prev == NULL);

	//
	// Собственно запускаем сохранение записи в журнале с ожиданием результата
	//
	int result = raft_wlog_entry (_self, _le);

	//
	// Если запись успешно сохранена в журнале
	//
	if (result == 1)
	{
		//
		// @a ssn при добавлении записей не может иметь разрывы, но может
		// иметь откаты (после усечения лога)
		//
		assert ((_self->m_last_wlog_ssn == 0) || (_le->ssn <= (_self->m_last_wlog_ssn + 1)));

		//
		// Запоминаем параметры последней добавленной в журнал записи
		//
		_self->m_last_wlog_lsn = _le->lsn;
		_self->m_last_wlog_ssn = _le->ssn;

		return result;
	}

	//
	// Здесь result может быть только либо 0, если возникла ошибка записи на диск,
	// либо -1, если ожидание записи было прервано вызовом resume (..., NULL)
	//
	assert ((result == 0) || (result == -1));

	//
	// Сообщаем в лог о критических проблемах с диском
	//
	if (result == 0)
		say_error ("%s: can't persist wlog entry with ssn:%"PRIu64, __func__, _le->ssn);

	//
	// Возвращаем результат сохранения данных в журнале
	//
	return result;
}

/**
 * @brief Пометить запись как закоммиченную
 */
static void
raft_log_entry_mark_commited (Raft* _self, struct log_entry* _le)
{
	//
	// Все записи должны подтверждаться строго последовательно и
	// только один раз
	//
	assert (_self->m_commited->term == _le->prev_term);
	assert ((_self->m_commited->ssn + 1) == _le->ssn);

	//
	// Если задано, то применяем запись к шарду (в этой точке
	// окончательно и необратимо будет изменено состояние шарда
	// в соответствии с командой) и пересчитана накопленная
	// контрольная сумма
	//
	if ((_le->flags&LOG_ENTRY_FLAG_AUTO_APPLY) != 0)
		raft_apply (_self, _le->flags, _le->ssn, _le->tag, _le->len, _le->data);

	//
	// Сдвигаем указатель закоммиченных записей лога. Делаем это
	// после применения записи, так как, например, при применение
	// новой конфигурации проверяется согласованность с логом,
	// для чего должна быть доступна предыдущая закоммиченная
	// запись
	//
	_self->m_commited = _le;
}

/**
 * @brief Закоммитить все записи до заданного @a _ssn
 */
static void
raft_log_commit_to (Raft* _self, u64 _ssn)
{
	//
	// Идём по всему списку записей, начиная от следующей за последней
	// подтверждённой
	//
	// Здесь автоматически будут отфильтрованы @a _ssn, которые меньше или равны
	// @ ssn ранее подтверждённых записей. Такое в принципе возможно при создании
	// объекта шарда по сохранённой конфигурации и последующей загрузки в него
	// записей начиная с команды собственно создания шарда. Игнорировать мы её не
	// можем, чтобы не нарушить последовательность @a scn/ssn
	//
	for (struct log_entry* le = TAILQ_NEXT (_self->m_commited, link); le && (le->ssn <= _ssn); le = TAILQ_NEXT (le, link))
	{
		//
		// Все подтверждаемые записи должны быть в журнале и не могут
		// быть заглушкой (поскольку заглушка всегда "закоммичена")
		//
		assert ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);
		assert ((le->flags&LOG_ENTRY_FLAG_DUMMY) == 0);

		//
		// Текущая нить не может быть в ожидающих на подтверждаемой записи
		//
		assert (le->waiter != fiber);

		//
		// Маркируем запись лога как подтверждённую
		//
		raft_log_entry_mark_commited (_self, le);

		//
		// Если запись находится в ожидании кворума в raft_log_entry_commit
		//
		// Довольно странный случай, когда более новая запись собрала кворум
		// быстрее, чем более старая. Но Юра предполагал, что такое возможно,
		// поэтому реализуем такую же логику
		//
		if (le->waiter)
		{
			say_debug ("%s: resume worker of ssn:%"PRIu64, __func__, le->ssn);

			//
			// Здесь сначала будет передано управление ожидающей нити, а уже
			// затем вернётся сюда, поэтому маркируем запись как закоммиченную
			// до передачи управления ждущей нити, так как она должна просто
			// вернуть соответствующий код вызывающему коду и больше ничего
			// не делать
			//
			resume (le->waiter, NULL);
		}
		assert (!le->waiter);
	}

	//
	// Мы не можем поджать "голову" лога, если в данный момент запущена хотя бы
	// одна нить синхронизации данных, так как "голова" может быть использована
	// в ней, поэтому просто завершаем работу функции. Отсечение закоммиченной
	// "головы" лога будет сделано в следующий раз
	//
	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		if (_self->m_catchup[i])
			return;
	}

	//
	// Здесь у нас точно нет ни одной нити, которая могла бы использовать
	// закоммиченные записи, поэтому их можно безопасно удалить из памяти,
	// при нормальной работе они больше не нужны
	//
	struct log_entry* le;
	struct log_entry* tmp;
	TAILQ_FOREACH_SAFE (le, &_self->m_log, link, tmp)
	{
		//
		// Заканчиваем, как только добрались до последней закоммиченной записи.
		// Её саму оставляем в логе для связывания с ней новых записей
		//
		if (le == _self->m_commited)
			break;

		//
		// Удаляем только закоммиченные записи
		//
		assert (le->ssn < _self->m_commited->ssn);

		//
		// Здесь у записи не должно быть ждущей нити, она должна была так или
		// иначе завершиться
		//
		assert (!le->waiter);

		//
		// Удаляем запись с головы лога
		//
		raft_log_entry_discard (_self, le, LOG_ENTRY_HEAD);
	}
}

/**
 * @brief Применить данные записи к шарду
 *
 * @param[in] _ssn серийный номер записи для которой нужно пересчитать накопленную
 *                 контрольную сумму. Если данный параметр равен 0, то контрольная
 *                 сумма не пересчитывается
 *
 * Для обнаружения завершения загрузки реагируем на смену состояния шарда, записи
 * wlog_cut сюда не доходят.
 */
static void
raft_apply (Raft* _self, u8 _flags, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	//
	// Применять к шарду можно только ранее сохранённые записи
	//
	assert ((((_tag&TAG_TYPE_MASK) == TAG_SYS) && ((_flags&LOG_ENTRY_FLAG_PERSIST) == 0)) || ((_flags&LOG_ENTRY_FLAG_PERSIST) != 0));

	//
	// Текущее состояние шарда
	//
	i8 state = [_self->m_executor state];

	//
	// Если шард оказался в невалидном состоянии, то данная функция вызываться
	// не должна
	//
	assert ((state != SHARD_STATE_INVALID) &&
			(state != SHARD_STATE_INVALID_WLOG_MISMATCH) &&
			(state != SHARD_STATE_INVALID_RUN_CRC));

	switch (_tag)
	{
		//
		// Записи о создании шарда выполняют его начальную инициализацию.
		// Они должны быть самыми первыми записями, загружаемыми в шард
		// всегда через метод recovery_row:source:, даже при создании
		// шарда локально
		//
		case shard_create|TAG_SNAP:
		case shard_create|TAG_WLOG:
		{
			@try
			{
				//
				// Автоматически валидируем конфигурацию так как постоянно
				// проверяется выход за границы буфера. Использовать функцию
				// sop_validate здесь нельзя, так как конфигурация может быть
				// не валидна с точки зрения конфигурации инстанса, однако
				// её надо загрузить, так как, возможно, она будет переписана
				// позже, при приходе очередной записи shard_alter|TAG_WLOG
				//
				struct tbuf sop_data = TBUF (_data, _len, NULL);

				//
				// Новая конфигурация шарда
				//
				const struct shard_op* sop = read_bytes (&sop_data, sizeof (struct shard_op));
				//
				// ... должна иметь корректную версию
				//
				if (sop->ver != 1)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version:%"PRIu8, sop->ver);
				//
				// ... должна иметь корректный тип шарда
				//
				if (sop->type != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad shard type:%"PRIu8, sop->type);
				//
				// ... должна иметь корректный режим синхронизации
				//
				if ((sop->mode != SHARD_MODE_POR) && (sop->mode != SHARD_MODE_RAFT))
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad replication mode:%"PRIu8, sop->mode);
				//
				// ... должна быть в независимом формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)", sop->peers_crc);

				//
				// Проверяем размер sop
				//
				(void)read_bytes (&sop_data, sop->data_len);

				//
				// Загружаем конфигурацию в шард, больше ничего не делаем, остальное
				// будет сделано при получении wlog_cut|TAG_SYS сообщения
				//
				raft_init_with_sop (_self, sop);
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
		}

		//
		// Устанавливаем новую конфигурацию
		//
		case shard_alter|TAG_WLOG:
		{
			@try
			{
				//
				// Автоматически валидируем конфигурацию так как постоянно
				// проверяется выход за границы буфера. Использовать функцию
				// sop_validate здесь нельзя, так как конфигурация может быть
				// не валидна с точки зрения конфигурации инстанса, однако
				// её надо загрузить, так как, возможно, она будет переписана
				// позже, при приходе очередной записи shard_alter|TAG_WLOG
				//
				struct tbuf sop_data = TBUF (_data, _len, NULL);

				//
				// Новая конфигурация шарда
				//
				const struct shard_op* sop = read_bytes (&sop_data, sizeof (struct shard_op));
				//
				// ... должна иметь корректную версию
				//
				if (sop->ver != 1)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version:%"PRIu8, sop->ver);
				//
				// ... должна иметь корректный тип шарда
				//
				if (sop->type != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad shard type:%"PRIu8, sop->type);
				//
				// ... должна иметь корректный режим синхронизации
				//
				if ((sop->mode != SHARD_MODE_POR) && (sop->mode != SHARD_MODE_RAFT))
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad replication mode:%"PRIu8, sop->mode);
				//
				// ... должна быть в независимом формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)", sop->peers_crc);
				//
				// ... должна быть создана на основе ранее закоммиченной записи
				//
				// Поскольку конфигурация всегда сабмитится в режиме IPROTO_WLOCK, то
				// состояние всех инстансов должно быть идентичным (кроме лидера в момент
				// сабмита конфигурации)
				//
				{
					//
					// @a ssn текущей закоммиченной записи
					//
					u64 commited_ssn = _self->m_commited->ssn;
					//
					// В случае, если конфигурация применяется на лидере по результатам сабмита, то
					// в ней должен быть записан @a ssn записи, на один или два меньше, чем @a ssn
					// текущей закоммиченной записи в логе
					//
					// Это происходит потому, что при сабмите нет автоматического применения записей
					// при коммите, операция коммита @a sop применяет записи после того, как успешно
					// или неуспешно собрал кворум подтверждающий @a nop (поэтому или на два (успешно)
					// или на один (не успешно))
					//
					if (_self->m_role == SHARD_ROLE_LEADER)
					{
						assert ((_flags&LOG_ENTRY_FLAG_AUTO_APPLY) == 0);

						//
						// @a nop успешно собрал подтверждающий кворум и был закоммичен на лидере
						// вслед за @a shard_alter
						//
						if (_self->m_commited->tag == (nop|TAG_WLOG))
						{
							commited_ssn -= 2;
						}
						//
						// @a nop не удалось собрать кворум, но при этом shard_alter кворум собрал
						//
						else
						{
							assert (_self->m_commited->tag == (shard_alter|TAG_WLOG));
							commited_ssn -= 1;
						}
					}

					if ((sop->prev_term != _self->m_commited->prev_term) || (sop->scn != commited_ssn) || (sop->term != _self->m_commited->term))
						iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "incompatible "
																		"sop (prev_term:%"PRIu64" scn:%"PRIu64" term:%"PRIu64") and "
																		"log (prev_term:%"PRIu64" scn:%"PRIu64" term:%"PRIu64")",
											sop->prev_term, sop->scn, sop->term,
											_self->m_commited->prev_term, commited_ssn, _self->m_commited->term);
				}

				//
				// Имя модуля должно завершаться на '\0' и соответствовать нашему
				//
				(void)read_cstring_u8 (&sop_data);

				//
				// Сверка контрольных сумм
				//
				if (!cfg.ignore_run_crc)
				{
					//
					// Сверяем контрольную сумму не с текущей контрольной суммой шарда, а с суммой
					// последней подтверждённой записи на момент создания записи о конфигурации
					//
					run_crc_verify (&_self->m_run_crc_log, sop->scn, sop->run_crc, 0);

					//
					// При обнаружении несовпадения накопленных контрольных сумм
					// устанавливаем соответствующее состояние шарда (делаем это через
					// рекурсивный вызов, чтобы можно было прописать так же и реакцию
					// самого шарда, если понадобится)
					//
					if (_self->m_run_crc_log.mismatch)
						raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_RUN_CRC), &SHARD_STATE_INVALID_RUN_CRC);
				}

				//
				// Применяем конфигурацию к шарду
				//
				_self->m_mode        = sop->mode;
				_self->m_peers_count = read_u8 (&sop_data);
				if (_self->m_peers_count > MAX_SHARD_PEERS)
					_self->m_peers_count = MAX_SHARD_PEERS;
				memset (_self->m_peers, 0, sizeof (_self->m_peers));
				for (u8 i = 0; i < _self->m_peers_count; ++i)
				{
					const char* peer_name = read_cstring_u8 (&sop_data);

					//
					// Здесь не обязательно все инстансы будут соответствовать нашей
					// локальной конфигурации и корректно преобразовываться в идентификаторы.
					// Это нормально, так как мы можем грузить устаревшие конфигурации шарда
					//
					_self->m_peers[i] = cfg_peer_id (peer_name);
				}
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			//
			// Если мы не находимся в рабочем режиме, то откладываем смену
			// состояния до момента завершения загрузки иначе сразу реагируем
			// на изменение конфигурации
			//
			if (state == SHARD_STATE_VALID)
				raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_VALID), &SHARD_STATE_VALID);
			break;
		}

		//
		// Данные снапшота, сохранённые в журнале
		//
		case snap_data|TAG_WLOG:
		{
			@try
			{
				//
				// Данные записи
				//
				struct tbuf sdata = TBUF (_data, _len, NULL);

				//
				// Тэг внутренней записи
				//
				u16 tag = read_u16 (&sdata);

				//
				// Запускаем применение извлечённых из записи данных
				//
				raft_apply (_self, _flags, _ssn, tag, tbuf_len (&sdata), sdata.ptr);
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
		}

		//
		// Изменение состояния шарда
		//
		case shard_state|TAG_SYS:
		{
			assert (_len == sizeof (i8));
			switch (*(i8*)_data)
			{
				//
				// При переводе шарда в невалидное состояние полностью останавливаем
				// его работу
				//
				case SHARD_STATE_INVALID:
				case SHARD_STATE_INVALID_RUN_CRC:
				case SHARD_STATE_INVALID_WLOG_MISMATCH:
					_self->m_role = SHARD_ROLE_FOLLOWER;
					[_self stop];
					break;

				//
				// При переводе шарда в состояние *VALID
				//
				case SHARD_STATE_VALID:
					//
					// Если данный инстанс не присутствует в конфигурации шарда, то
					// останавливаем шард и удаляем его из журнала и памяти.
					//
					if (![_self is_local])
					{
						[_self remove];
						break;
					}

					//
					// Если мы находиммся в нормальном режиме и в текущей валидной
					// конфигурации мы являемся лидером, то становимся лидером шарда
					//
					if ((rcvr_mode () == RCVR_MODE_NORMAL) && raft_is_valid (_self) && (_self->m_peers[0] == cfg_hostname_id ()))
						raft_as_leader (_self, _self->m_term);
					//
					// Во всех остальных случаях запускаемся как нормальный фолловер
					//
					else
						raft_as_follower (_self, _self->m_term, true);
					break;

				//
				// При переводе шарда в другие состояния ничего не трогаем
				//
				default:
					break;
			}

			//
			// Передаём новое состояние объекту управления состоянием шарда в любом
			// случае
			//
			@try
			{
				[_self->m_executor apply:_tag len:_len data:_data];
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
		}

		//
		// Применяем все записи в логе до заданной
		//
		case shard_commit|TAG_WLOG:
			assert (_len == sizeof (u64));

			//
			// Коммитим все данные до заданной в записи
			//
			raft_log_commit_to (_self, *(u64*)_data);
			break;

		//
		// Запись о голосовании
		//
		case shard_vote|TAG_WLOG:
		{
			@try
			{
				//
				// Обрабатываем данные о голосовании
				//
				struct tbuf data = TBUF (_data, _len, NULL);

				//
				// Выборный цикл, в котором был отдан голос
				//
				u64 term = read_u64 (&data);
				//
				// Кто проголосовал
				//
				u8 peer = cfg_peer_id (read_cstring_u8 (&data));
				//
				// За кого был отдан голос
				//
				u8 vote = cfg_peer_id (read_cstring_u8 (&data));

				//
				// Если какой-либо из инстансов отсутствует в нашей конфигурации, то это
				// значит, что голосование слишком старое и его просто пропускаем
				//
				if ((peer != 0) && (vote != 0))
				{
					//
					// Если это наша запись (здесь мы можем получать голосовалки лидеров
					// с других инстансов, поэтому проверяем)
					//
					// Поскольку голосовалки других лидеров нам локально не нужны, а свои
					// здесь мы можем получить только при начальной загрузке данных с диска,
					// то в журнал ничего сохранять не надо
					//
					if (peer == cfg_hostname_id ())
					{
						//
						// FIXME: может ли наша голосовалка придти с другого лидера, если
						//        лидерство менялось по кругу?
						//

						//
						// Восстанавливаем, за кого голосовали и выборный цикл голосования.
						// При этом свою роль не меняем, остаёмся в режиме фолловера до
						// конца загрузки, когда пойдёт финализация состояния
						//
						_self->m_term      = term;
						_self->m_voted_for = vote;
					}
				}
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			break;
		}

		//
		// Запись о контрольной сумме из журнала
		//
		case run_crc|TAG_WLOG:
			//
			// Если проверка накопленных контрольных сумм не отключена в конфигурации
			//
			if (!cfg.ignore_run_crc)
			{
				@try
				{
					say_debug ("%s: check run crc", __func__);

					//
					// Сверяем контрольную сумму из данных, сохранённых в записи
					//
					run_crc_verify_by_data (&_self->m_run_crc_log, _len, _data);
					//
					// При обнаружении несовпадения накопленных контрольных сумм
					// устанавливаем соответствующее состояние шарда (делаем это через
					// рекурсивный вызов, чтобы можно было прописать так же и реакцию
					// самого шарда, если понадобится)
					//
					if (_self->m_run_crc_log.mismatch)
						raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_RUN_CRC), &SHARD_STATE_INVALID_RUN_CRC);
				}
				CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			}
			break;

		//
		// NOP-команда на шард не влияет
		//
		case nop|TAG_WLOG:
			break;

		//
		// Все остальные тэги отправляем для обработки объекту, управлящему
		// состоянием шарда
		//
		default:
			@try
			{
				[_self->m_executor apply:_tag len:_len data:_data];
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);
			break;
	}

	//
	// Накопленную контрольную сумму пересчитываем только для записей из журнала
	// если задан @a ssn больше нуля, так как только такие записи гарантировано
	// будут распространяться по всем журналам и могут быть выстроены в чёткую
	// последовательность
	//
	if (((_tag&TAG_TYPE_MASK) == TAG_WLOG) && (_ssn > 0))
		raft_run_crc_update (_self, _ssn, _len, _data);
}

/**
 * @brief Ищем запись с заданным @a _ssn в нашем логе
 *
 * Это потенциальная точка схождения нашего лога и лога лидера.
 */
static struct log_entry*
raft_log_find (struct Raft* _self, u64 _ssn)
{
	//
	// Начинаем с последней записи в нашем логе
	//
	struct log_entry* le = TAILQ_LAST (&_self->m_log, log_tailq);

	//
	// Ищем запись, которая максимально соответствует заданному
	// серийному номеру (её номер будет больше или равен заданному)
	//
	while (le && (le->ssn > _ssn))
		le = TAILQ_PREV (le, log_tailq, link);

	//
	// Если запись имеет заданный серийный номер, то мы нашли возможную
	// точку схождения логов
	//
	if (le && (le->ssn == _ssn))
		return le;

	//
	// Запись с заданным серийным номером отсутствует в логе
	//
	return NULL;
}

/**
 * @brief Добавить новую запись в лог
 *
 * @return Статус добавления записи в лог для передачи лидеру:
 *             * 1 - запись успешно добавлена в лог;
 *             * 0 - шард нормально работает, но лидеру необходимо передать
 *                   предыдущую запись, чтобы синхронизировать логи;
 *             * меньше 0 - шард не может принимать записи от лидера.
 *
 * Данный метод вызывается только в режиме фолловера.
 */
static i8
raft_append (Raft* _self, u8 _flags, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag, double _tm, u32 _len, const void* _data)
{
	assert (_self);
	assert (_self->m_role == SHARD_ROLE_FOLLOWER);
	assert (_self->m_commited && _self->m_executor && !TAILQ_EMPTY (&_self->m_log));
	assert (_ssn > 0);
	assert (_term > 0);

	//
	// Статус добавления записи в лог
	//
	i8 result = 0;

	//
	// Последняя запись в логе
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_tailq);

	//
	// Проверяем простейший случай совпадения добавляемой записи с последней записью
	// в логе
	//
	if ((last_le->ssn == _ssn) && (last_le->term == _term))
	{
		result = 1;
		if (!raft_log_entry_equal_to (_self, last_le, _scn, _prev_term, _ssn, _term, _tag, _len, _data))
		{
			result = SHARD_STATE_INVALID_WLOG_MISMATCH;
			raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (result), &result);
		}
	}
	//
	// Проверяем тоже простой случай, когда добавляемая запись не является
	// следующей за последней записью нашего лога. То есть обнаружена "дырка"
	// в логе, которую лидер должен заполнить
	//
	else if (last_le->ssn < (_ssn - 1))
	{
		result = 0;
	}
	//
	// Иначе идём по сложному пути
	//
	else
	{
		//
		// Ищем в нашем логе запись с индексом, предшествующим добавляемой записи
		//
		struct log_entry* prev_le = raft_log_find (_self, _ssn - 1);

		//
		// Если такая запись найдена и её выборный цикл совпадает с тем, который указан
		// для записи, которая предшествует добавляемой записи на лидере и при этом
		// данная запись является либо незакоммиченной либо последней закоммиченной
		// записью
		//
		// То есть если мы нашли точку схождения лога лидера и нашего и наш лог может
		// быть усечён до заданной записи (исключая её саму)
		//
		if (prev_le && (prev_le->term == _prev_term) && (prev_le->ssn >= _self->m_commited->ssn))
		{
			//
			// Добавляем запись в наш лог (здесь же при необходимости будет выполнено
			// усечение нашего лога до точки схождения)
			//
			// Запись добавляется с флагом автоматического применения при коммите, так
			// как данная функция вызывается только на фолловерах либо из реакции на
			// RAFT-запрос о добавлении записи, либо из recover_row:source:.
			//
			struct log_entry* le = raft_log_entry_append (_self, prev_le, _flags, _scn, _prev_term, _ssn, _term,
														  _tag, _tm, _len, _data);

			//
			// Если запись не удалось добавить в лог по причине невосстановимой ошибки
			//
			if (!le)
			{
				result = [_self->m_executor state];
			}
			//
			// Если данная запись уже ранее сохранялась в журнале (это может происходить,
			// когда лидер синхронизирует свой лог с логами фолловеров сразу после
			// перевыборов)
			//
			else if ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0)
			{
				result = 1;
			}
			//
			// Если запись ещё не сохранена в журнале
			//
			else
			{
				//
				// Пытаемся сохранить запись в журнале
				//
				int r = raft_log_entry_persist (_self, le);

				//
				// Если запись успешно сохранена в журнале
				//
				if (r > 0)
				{
					result = 1;
				}
				//
				// Если запись сохранить не удалось из-за проблем с журналом или из-за
				// того, что нас прервали
				//
				else
				{
					//
					// В любом случае удаляем добавленную но не сохранённую запись из
					// лога. За то, чтобы нас здесь вызывали в порядке, обратном постановке
					// в очередь на запись отвечает код raft_log_truncate/raft_as_follower
					// при отмене нитей сохранения или код WLog при ошибках записи на диск
					//
					raft_log_entry_discard (_self, le, LOG_ENTRY_TAIL);

					//
					// Лидеру сообщаем, что он может попытаться повторить добавление
					// записи позже
					//
					// Состояние шарда не меняем, так как нам нужно, чтобы лидер
					// присылал нам новые записи и мы пытались их сохранить. Это
					// нужно для того, чтобы в случае проблем со свободным местом
					// на диске администраторам достаточно было его почистить,
					// чтобы всё заработало
					//
					result = SHARD_STATE_RETRY_LATER;
				}
			}

			//
			// Если запись успешно сохранена, то запускаем подтверждение тех записей,
			// для которых лидер собрал кворум. При этом совсем не необходимо, чтобы
			// сама данная запись собрала кворум, так как мы подтверждаем не её, а
			// предыдущие записи
			//
			// Это можно делать только если мы смогли сохранить запись в логе, так
			// как это собственно и есть сохранение коммита
			//
			// В отличии от POR режима мы можем ориентироваться только на присылаемые
			// нам лидером записи, в которые не входят записи коммитов лидера, поэтому
			// в RAFT режиме коммит записей получается отложенным до прихода новых
			// записей, созданных после того, как была подтверждена одна из предыдущих
			// записей
			//
			if (result == 1)
				raft_log_commit_to (_self, le->scn);
		}
		//
		// Здесь собраны всевозможные случаи несовпадения логов либо по @a _prev_term,
		// либо из-за того, что уже наш лог опережает лог лидера настолько, что мы не
		// можем найти точку их пересечения (в том числе это означает и то, что
		// присланная нам запись находится до уже закоммиченной у нас)
		//
		// В общем ничего автоматически мы уже сделать не можем, устанавливаем
		// свой статус и сообщаем лидеру, что нас можно уже не дёргать и ждать
		// администратора
		//
		else
		{
			say_error ("%s: unrecoverable wlog error found for shard:%"PRIu16, __func__, _self->m_id);

			result = SHARD_STATE_INVALID_WLOG_MISMATCH;
			raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (result), &result);
		}
	}

	//
	// Возвращаем статус добавления записи в лог
	//
	return result;
}

/**
 * @brief Отправить заданному фолловеру запрос на самостоятельную
 *        синхронизацию данных
 *
 * @return полученный от инстанса ответ.
 */
static i8
raft_request_pull (Raft* _self, struct iproto_egress* _cpeer)
{
	assert (_self && _cpeer);
	assert (_self->m_role == SHARD_ROLE_LEADER);

	//
	// Формируем запрос на голосование
	//
	struct raft_msg_pull msg;
	raft_msg_pull_init (_self, &msg);

	//
	// Список рассылки запроса (в данной процедуре он будет состоять из
	// одного фолловера)
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	//
	// Отправляем сообщение заданному инстансу
	//
	iproto_mbox_send (&mbox, _cpeer, &msg.header_iproto, NULL, 0);
	struct raft_msg_reply* reply = raft_msg_reply_get (raft_mbox_timedwait (&mbox, cfg.nop_hb_delay/3));
	iproto_mbox_release (&mbox);

	//
	// Если получен ответ от инстанса из будущего (маловероятно, так как ранее мы
	// уже у него получали ответы, раз дошли до вызова данной процедуры, но всё
	// равно данную ситуацию обрабатываем, мало ли что)
	//
	if (reply && (_self->m_term < reply->header.term))
	{
		//
		// Проверяем совместимость конфигураций
		//
		if (reply->header.cfg_peers_crc != cfg_peers_crc ())
		{
			say_warn ("%s: pull request to peer with different instance configuration", __func__);
		}
		else
		{
			//
			// Переходим в режим фолловера с остановкой всех подключений. Повторный
			// рестарт как нормального фолловера будет сделан после получения новых
			// данных
			//
			raft_as_follower (_self, reply->header.term, false);

			//
			// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
			// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
			// и нам надо её загрузить и уже по результатам менять состояние)
			//
			fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);
		}

		return SHARD_STATE_RETRY_LATER;
	}

	//
	// Результат выполнения запроса
	//
	return reply ? reply->result : SHARD_STATE_RETRY_LATER;
}

/**
 * @brief Отправка запроса на добавление заданной записи заданному
 *        фолловеру
 *
 * @return полученный от инстанса ответ.
 */
static i8
raft_log_entry_send (Raft* _self, struct iproto_egress* _cpeer, struct log_entry* _le)
{
	assert (_self && _cpeer && _le);
	assert ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0);
	assert (_self->m_role == SHARD_ROLE_LEADER);

	//
	// Заполняем заголовок сообщения
	//
	struct raft_msg_append msg;
	raft_msg_append_init (_self, _le, &msg);

	//
	// Данные отправляемого сообщения будут присоединены к заголовку как
	// iovec
	//
	struct iovec iov = { .iov_base = _le->data, .iov_len = _le->len };

	//
	// Список рассылки запроса (в данной процедуре он будет состоять из
	// одного фолловера)
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	//
	// Отправляем сообщение заданному фолловеру
	//
	iproto_mbox_send (&mbox, _cpeer, &msg.header_iproto, &iov, 1);
	struct raft_msg_reply* reply = raft_msg_reply_get (raft_mbox_timedwait (&mbox, cfg.nop_hb_delay/3));
	iproto_mbox_release (&mbox);

	//
	// Если получен ответ от инстанса из будущего (маловероятно, так как ранее мы
	// уже у него получали ответы, раз дошли до вызова данной процедуры, но всё
	// равно данную ситуацию обрабатываем, мало ли что)
	//
	if (reply && (_self->m_term < reply->header.term))
	{
		//
		// Проверяем совместимость конфигураций
		//
		if (reply->header.cfg_peers_crc != cfg_peers_crc ())
		{
			say_warn ("%s: append request to peer with different instance configuration", __func__);
		}
		else
		{
			//
			// Переходим в режим фолловера с остановкой всех подключений. Повторный
			// рестарт как нормального фолловера будет сделан после получения новых
			// данных
			//
			raft_as_follower (_self, reply->header.term, false);

			//
			// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
			// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
			// и нам надо её загрузить и уже по результатам менять состояние)
			//
			fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);
		}

		return SHARD_STATE_RETRY_LATER;
	}

	//
	// Результат выполнения запроса
	//
	return reply ? reply->result : SHARD_STATE_RETRY_LATER;
}

/**
 * @brief Процедура синхронизации логов лидера и заданного фолловера
 */
static void
raft_catchup (va_list _ap)
{
	Raft* self   = va_arg (_ap, Raft*);
	int peer_idx = va_arg (_ap, int);

	//
	// >0, так как синхронизация запускается только лидером, а лидер
	// никогда не запускает синхронизацию с самим собой
	//
	assert ((0 < peer_idx) && (peer_idx < self->m_peers_count));
	assert (!TAILQ_EMPTY (&self->m_log));
	assert (self->m_role == SHARD_ROLE_LEADER);
	assert (self->m_peers[peer_idx] != 0);

	//
	// Устанавливаем себя как нить синхронизации данных с фолловером
	//
	self->m_catchup[peer_idx] = fiber;

	//
	// Устанавливаем соединение с заданным инстансом (не пользуемся self->m_cpeers, так
	// как в режиме POR их нет, а данная нить запускается и для синхронизации с фолловером
	// и в режиме POR, чтобы гарантировать, что он получит новую конфигурацию при её
	// принудительной смене)
	//
	struct iproto_egress* cpeer = remote_add_peer_primary (peer_addr (cfg_peer_name (self->m_peers[peer_idx]), PORT_PRIMARY));

	//
	// Отправляем наш лог на фолловер начиная с последней записи в нём
	//
	struct log_entry* le = NULL;
	for (le = TAILQ_LAST (&self->m_log, log_tailq); le; le = TAILQ_PREV (le, log_tailq, link))
	{
		//
		// Если в нашем логе больше нет записей, которые можно было бы
		// попробовать передать фолловеру чтобы найти точку схождения
		// логов
		//
		if (!le || ((le->flags&LOG_ENTRY_FLAG_DUMMY) != 0))
		{
			//
			// Отправляем фолловеру указание, чтобы он попробовал сам
			// синхронизироваться с нами через скачивание нашего журнала
			// с нужного ему места. Это сработает и для режима POR
			//
			raft_request_pull (self, cpeer);

			//
			// В любом случае данную процедуру синхронизации завершаем, так
			// как нам больше здесь делать нечего, остально будет делать
			// либо сам фолловер, либо уже другой лидер
			//
			iproto_remote_stop_reconnect (cpeer);
			self->m_catchup[peer_idx] = nil;
			return;
		}

		//
		// Отправляем запрос на добавление записи лога на фолловер
		//
		i8 r = raft_log_entry_send (self, cpeer, le);

		//
		// Что-то пошло не так или мы потеряли роль лидера, просто завершаем
		// работу процедуры синхронизации
		//
		// Даже если просто истёк таймаут ожидания ответа или от инстанса пришёл
		// ответ @a SHARD_STATE_RETRY_LATER, то всё равно завершаем работу процедуры,
		// она будет перезапущена при следующей попытке добавить запись, если это
		// будет необходимо
		//
		if ((r < 0) || (self->m_role != SHARD_ROLE_LEADER))
		{
			//
			// FIXME: отладочный вывод для удаления
			//
			say_debug ("%s: append to %s failed with state:%"PRIi8, __func__, cfg_peer_name (self->m_peers[peer_idx]), r);
			iproto_remote_stop_reconnect (cpeer);
			self->m_catchup[peer_idx] = nil;
			return;
		}

		//
		// Если запись успешно добавлена на фолловер, то прерываем цикл,
		// так как мы нашли точку схождения нашего лога и лога фолловера
		// с которой можно начать синхронизацию
		//
		if (r == 1)
		{
			//
			// FIXME: отладочный вывод для удаления
			//
			say_debug ("%s: append to %s successfull", __func__, cfg_peer_name (self->m_peers[peer_idx]));
			break;
		}

		//
		// Случай r == 0 означает, что фолловер запросил передать ему предыдущую
		// запись нашего лога, что мы и сделаем в следующем цикле
		//
	}

	//
	// Если фолловер сообщил, что на каком то этапе ему удалось с нами
	// синхронизироваться, то отправляем ему все записи, которые оказались
	// в логе после синхронизированной (как те, что не удалось ранее
	// синхронизировать, так и те, что появились в логе уже после запуска
	// процедуры синхронизации)
	//
	for (le = TAILQ_NEXT (le, link); le; le = TAILQ_NEXT (le, link))
	{
		//
		// Если мы перестали быть лидером, то прерываем синхронизацию,
		// это уже не наше дело
		//
		if (self->m_role != SHARD_ROLE_LEADER)
			break;

		//
		// Отправляем запрос на добавление записи лога на фолловер
		//
		i8 r = raft_log_entry_send (self, cpeer, le);

		//
		// Что-то пошло не так или мы потеряли роль лидера, просто завершаем
		// работу процедуры синхронизации
		//
		// Даже если просто истёк таймаут ожидания ответа или от инстанса пришёл
		// ответ @a SHARD_STATE_RETRY_LATER, то всё равно завершаем работу процедуры,
		// она будет перезапущена при следующей попытке добавить запись, если это
		// будет необходимо
		//
		if ((r < 0) || (self->m_role != SHARD_ROLE_LEADER))
		{
			self->m_catchup[peer_idx] = nil;
			return;
		}

		//
		// Фолловер опять попросил отправить ему предыдущую запись, это очень
		// странно, так как мы ранее нашли точку схождения логов и, по идее,
		// начиная с неё все наши записи должны корректно добавляться
		//
		// FIXME: Что здесь делать, panic'овать?
		//
		if (r == 0)
			break;
	}

	iproto_remote_stop_reconnect (cpeer);
	self->m_catchup[peer_idx] = nil;
}

/**
 * @brief Ждать кворум ответов об успешном выполнении запроса с заданным
 *        таймаутом или общее число ответов
 *
 * @param[in] _self шард, для которого ожидаем получение ответа
 * @param[in] _mbox список рассылки для которого ждём ответы
 * @param[in] _votes число уже имеющихся голосов
 * @param[in] _quorum достаточное число ответов
 * @param[in] _count максимально возможное число ответов
 * @param[in] _timeout максимально время ожидания достаточного числа ответов
 *
 * @return число положительных ответов на запрос.
 */
static int
raft_wait_for_quorum (Raft* _self, struct iproto_mbox* _mbox, int _votes, int _quorum, int _count, ev_tstamp _timeout)
{
	assert (_self);
	assert (_mbox);
	assert (_votes < _quorum);
	assert ((_quorum - _votes) <= _count);

	//
	// Время, до которого будем ждать прихода ответов
	//
	ev_tstamp wait_deadline = ev_now () + _timeout;

	//
	// Таймер для ожидания таймаута с переключением контекста на заданную
	// нить, а не вызовом коллбэка
	//
	ev_timer timeout = {.coro = 1};
	//
	// Если задан таймаут ожидания ответов, то настраиваем таймер
	//
	if (_timeout > 0)
	{
		ev_timer_init  (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	//
	// Общее число полученных ответов
	//
	int count = 0;

	//
	// Добавляем себя в список нитей, которые будут ожидать получения
	// ответов на данном @a _mbox и просыпаться на каждый полученный
	// ответ, так как нам нужно только набрать кворум, а не ожидать
	// ответы от всех тех, кому был отправлен запрос
	//
	struct mbox_consumer consumer = { .fiber = fiber, .msg_count = 1 };
	LIST_INSERT_HEAD (&_mbox->consumer_list, &consumer, conslink);

	//
	// Начинаем обработку ответов на @a _mbox до тех пор, пока не будут
	// обработаны все сообщения в очереди или не будет набран необходимый
	// кворум и не будет обнаружен таймаут ожидания ответа
	do
	{
		//
		// Если в списке принятых ответов нет ни одного ответа
		//
		if (TAILQ_EMPTY (&_mbox->msg_list))
		{
			//
			// Если изначально был задан таймаут
			//
			if (_timeout > 0)
			{
				//
				// Новое значение таймаута
				//
				ev_tstamp new_timeout = wait_deadline - ev_now ();

				//
				// Если ждать больше нечего, то прерываем цикл ожидания
				//
				if (new_timeout <= 0)
					break;

				//
				// Перенастраиваем таймер на новый таймаут, если надо
				//
				if (new_timeout < _timeout)
				{
					ev_timer_stop  (&timeout);
					ev_timer_init  (&timeout, (void*)fiber, new_timeout, 0);
					ev_timer_start (&timeout);
				}
			}

			//
			// Переходим в режим ожидания ответов или таймаута. Если таймаут изначально
			// не был задан, то здесь ждём бесконечно
			//
			void* y = yield ();

			//
			// Если ожидание завершилось по внешнему прерыванию или таймауту
			//
			if (!y || (y == &timeout))
				break;

			//
			// Здесь убеждаемся, что нас не разбудили напрасно и в списке
			// есть сообщение
			//
			assert (!TAILQ_EMPTY (&_mbox->msg_list));
		}

		//
		// Общее число полученных ответов включая сообщения о неуспешных
		// выполнениях запроса
		//
		++count;

		//
		// Извлекаем полученное сообщение из очереди, декодируем его,
		// невалидные ответы пропускаем
		//
		struct raft_msg_reply* reply = raft_msg_reply_get (iproto_mbox_get (_mbox));
		if (!reply)
			continue;

		//
		// Если получен ответ от инстанса в новом выборном цикле (такое возможно, если
		// мы долго были не на связи, за это время в шарде выбрали нового лидера)
		//
		if (_self->m_term < reply->header.term)
		{
			//
			// Если конфигурации инстансов не совпадают, то данный ответ игнорируем и
			// продолжаем собирать кворум по остальным инстансам шарда
			//
			if (reply->header.cfg_peers_crc != cfg_peers_crc ())
			{
				say_warn ("%s: append/vote request with different instance configuration", __func__);
			}
			//
			// Если конфигурации инстансов совпадают
			//
			else
			{
				//
				// Переходим в режим фолловера с остановкой всех подключений. Повторный
				// рестарт как нормального фолловера будет сделан после получения новых
				// данных
				//
				raft_as_follower (_self, reply->header.term, false);

				//
				// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
				// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
				// и нам надо её загрузить и уже по результатам менять состояние)
				//
				fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);

				//
				// На текущий сбор кворума естественно возвращаем отказ, так как лидером
				// уже больше не являемся
				//
				_votes = 0;
				break;
			}
		}

		//
		// Собираем положительные ответы на запрос
		//
		if (reply->result == 1)
			++_votes;

		//
		// Если запрос был на добавление новой записи и от фолловера был получен
		// ответ о необходимости отправить предыдущую запись из лога
		//
		if ((reply->header_iproto.msg_code == RAFT_REQ_APPEND) && (reply->result == 0))
		{
			//
			// Если конфигурации лидера и фолловера не совпадают (их совпадение
			// необходимо для корректного преобразования reply->header.peers_id
			// в peer_idx)
			//
			if (reply->header.cfg_peers_crc != cfg_peers_crc ())
			{
				say_warn ("%s: configuration mismatch, got %"PRIu32" instead %"PRIu32, __func__,
						  reply->header.cfg_peers_crc, cfg_peers_crc ());
			}
			//
			// Если конфигурации совпадают, то запускаем синхронизацию логов
			//
			else
			{
				//
				// Индекс идентификатора инстанса, приславшего ответ
				//
				int peer_idx = raft_peer_idx (_self, reply->header.peer);

				//
				// Запускаем нить синхронизации нашего лога и лога фолловера, который
				// не смог добавить запись, если она ещё не запущена
				//
				if ((peer_idx > 0) && (peer_idx < _self->m_peers_count) && !_self->m_catchup[peer_idx])
					fiber_create ("raft/catchup", raft_catchup, _self, peer_idx);
			}
		}

		//
		// Остальные виды ответов игнорируем
		//
	}
	while (!TAILQ_EMPTY (&_mbox->msg_list) || ((_votes < _quorum) && (count < _count)));

	//
	// Убираем себя из списка нитей, ожидающих ответа на заданном @a _mbox
	//
	LIST_REMOVE (&consumer, conslink);

	//
	// Если изначально был задан таймаут, то завершаем работу таймера
	//
	if (_timeout > 0)
		ev_timer_stop (&timeout);

	//
	// Возвращаем общее число собранных положительных ответов на запрос
	//
	return _votes;
}

/**
 * @brief Сохранить запись в журнал и подтвердить её кворумом по заданному
 *        списку
 *
 * @return статус подтверждения записи.
 */
static bool
raft_log_entry_commit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _self->m_commited && !TAILQ_EMPTY (&_self->m_log));
	assert (_le && ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0));

	//
	// Если запись ещё не сохранена в журнале, то пытаемся её туда записать.
	// Если не удалось, то и кворум собирать бессмысленно
	//
	if (((_le->flags&LOG_ENTRY_FLAG_PERSIST) == 0) && (raft_log_entry_persist (_self, _le) != 1))
	{
		say_error ("%s: can't save data to wlog, run as follower", __func__);

		//
		// Запись не сохранена, убираем её из хвоста лога. За то, чтобы
		// здесь мы действительно убирали запись из хвоста лога отвечают
		// WLog или raft_as_follower
		//
		raft_log_entry_discard (_self, _le, LOG_ENTRY_TAIL);

		//
		// Меняем свой статус на нормального фолловера в том же выборном цикле.
		// Будем постоянно ругаться в лог и отказывать всем и во всём пока проблему
		// с диском не устранят
		//
		raft_as_follower (_self, _self->m_term, true);
		return false;
	}

	//
	// Здесь запись обязательно уже должна быть в журнале
	//
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);

	//
	// Общее число полученных голосов (свой голос у нас уже есть, так
	// как запись успешно сохранена)
	//
	int votes = 1;

	//
	// Общее число голосов для обеспечения простого большинства
	//
	int quorum = raft_quorum (_self);

	//
	// Если надо у кого-то ещё получить подтверждение добавления записи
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
		// Присоединяем к сообщения данные записи
		//
		struct iovec iov = { .iov_base = _le->data, .iov_len = _le->len };

		//
		// Рассылаем сообщение фолловерам
		//
		int count = iproto_mbox_broadcast2 (&mbox, _self->m_cpeers, _self->m_peers_count, &msg.header_iproto, &iov, 1);

		//
		// Ждём дополнительных голосов от фолловеров, если конечно есть шанс их
		// дождаться
		//
		if ((quorum - votes) <= count)
		{
			_le->waiter = fiber;
			votes = raft_wait_for_quorum (_self, &mbox, votes, quorum, count, cfg.nop_hb_delay/3);
			_le->waiter = nil;
		}

		//
		// Вычищаем список рассылки, он больше не нужен
		//
		iproto_mbox_release (&mbox);
	}

	//
	// Если собрали кворум на запись
	//
	if (quorum <= votes)
	{
		//
		// Пишем в журнал специальную запись с подтверждением коммита. Если
		// её сохранить не удалось, то меняем свой статус на нормального фолловера
		// в том же выборном цикле. Будем постоянно ругаться в лог и отказывать
		// всем и во всём пока проблему с диском не устранят
		//
		// Запись из лога не убираем, так как она уже сохранена на диске
		//
		if (raft_wlog_commit (_self, _le->ssn) != 1)
		{
			say_error ("%s: can't save data to wlog, run as follower", __func__);
			raft_as_follower (_self, _self->m_term, true);
			return false;
		}

		//
		// Подтверждаем все записи до текущей включительно
		//
		// Здесь будут вызваны все предыдущие записи, ожидающие кворума, с
		// прерванным ожиданием (соответственно они пойдут по следующей ветке
		// условия). При этом в raft_log_commit_to такие записи к моменту вызова
		// ожидающих нитей будут помечены как закоммиченные
		//
		raft_log_commit_to (_self, _le->ssn);
		//
		// Всё должно быть закоммичено до текущей записи включительно
		//
		assert (_le == _self->m_commited);

		return true;
	}
	//
	// Здесь либо мы не набрали кворум, либо сменился лидер, либо набрала
	// кворум одна из последующих записей
	//
	else
	{
		//
		// Одна из следующих записей собрала кворум и соответственно, нас
		// вызвала процедура подтверждения записей (raft_log_commit_to). В
		// этом случае себя мы тоже подтверждаем, так как все записи перед
		// подтверждённой тоже должны быть подтверждены (пусть даже они сами
		// ещё не собрали кворум - это уже не важно), а мы можем оставаться
		// лидером, так как пусть и с периодическими проблемами, но кворум
		// собираем
		//
		// Если нам пришёл отказ в кворуме из-за того, что сменился лидер,
		// то здесь проверка безопасна, так как записи, сохранённые в журнале
		// удаляются только в raft_log_truncate, а без сохранения записи в
		// журнале запрос на сбор кворума не запускается
		//
		if (_le->ssn <= _self->m_commited->ssn)
		{
			say_warn ("%s: commit entry with ssn:%"PRIu64" by followed entry with ssn:%"PRIu64, __func__,
					  _le->ssn, _self->m_commited->ssn);

			return true;
		}
	}

	return false;
}

/**
 * @brief Запросить голос за себя у других инстансов кластера
 *
 * @param[in] _votes число уже имеющихся голосов
 * @param[in] _quorum число необходимых голосов
 *
 * @return число дополнительно проголосовавших
 */
static int
raft_request_votes (Raft* _self, int _votes, int _quorum)
{
	assert (_self);
	assert (_self->m_role == SHARD_ROLE_CANDIDATE);
	assert (_votes < _quorum);

	//
	// Формируем запрос на голосование
	//
	struct raft_msg_vote msg;
	raft_msg_vote_init (_self, &msg);

	//
	// Список, на котором будем ожидать получение ответов от
	// получателей запроса
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	//
	// Рассылаем запрос по всему списку голосующих
	//
	int count = iproto_mbox_broadcast2 (&mbox, _self->m_cpeers, _self->m_peers_count, &msg.header_iproto, NULL, 0);

	//
	// Ждём дополнительные голоса, если конечно есть шанс из дождаться
	//
	if ((_quorum - _votes) <= count)
		_votes = raft_wait_for_quorum (_self, &mbox, _votes, _quorum, count, cfg.nop_hb_delay/3);

	//
	// Вычищаем список ожидания ответов
	//
	iproto_mbox_release (&mbox);

	//
	// Возвращаем общее число отданных за нас голосов
	//
	return _votes;
}

/**
 * @brief Отдельная нить, реализующая наблюдение за активностью
 *        лидера и организующая перевыборы в случае её длительного
 *        отсутствия
 *
 * Данная нить может работать и в режиме POR, если запрошена принудительная
 * смена лидера на данный инстанс.
 */
static void
raft_check_leader (va_list _ap)
{
	Raft* self = va_arg (_ap, Raft*);
	assert (self);
	assert (self->m_check_leader != fiber);
	assert (self->m_role == SHARD_ROLE_FOLLOWER);

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили
	// пока нить не завершиться
	//
	[self retain];

	//
	// Запоминаем, что наблюдение за лидером запущено
	//
	self->m_check_leader = fiber;

	//
	// Данная нить будет работать пока не будет явно отменена
	//
	for (;;)
	{
		//
		// Ждём пока не истечёт срок подтверждения полномочий лидера
		//
		// Поскольку deadline вычисляется случайным образом, то в случае отсутствия
		// подтверждения полномочий от лидера фолловеры будут вступать в выборную гонку
		// в случайном порядке и таким образом увеличивается скорость перевыборов, так
		// как высока вероятность, что первый вступивший в гонку и выиграет выборы,
		// поскольку все остальные просто его поддержат (или не поддержат, но будут
		// принуждены к смене лидера если данный инстанс поддержит большинство инстансов)
		//
		if (self->m_deadline < ev_now ())
		{
			assert (fiber != sched);

			ev_timer ws = { .coro = 1 };
			ev_timer_init (&ws, (void*)fiber, self->m_deadline - ev_now (), 0.0);
			ev_timer_start (&ws);
			void* w = yield ();
			assert (!w || (w == &ws));
			ev_timer_stop (&ws);

			//
			// Если нас явно запросили о завершении
			//
			if (!w || (self->m_check_leader != fiber))
				break;
		}

		//
		// Если лидер подтвердил свои полномочия, то снова уходим на ожидание
		//
		if (self->m_deadline > ev_now ())
			continue;

		//
		// Если лидер не подтвердил свои полномочия в заданный срок, то
		// переходим в режим кандидата в лидеры в следующем выборном
		// цикле и переходим к перевыборам
		//
		say_info ("%s: I am candidate for shard:%"PRIu16, __func__, self->m_id);
		raft_as_candidate (self, self->m_term + 1);

		//
		// Голосуем сами за себя
		//
		self->m_voted_for = cfg_hostname_id ();
		//
		// Сохранение выбора в журнале нужно, чтобы при перезагрузке в процессе
		// перевыборов голос данного инстанса не менялся
		//
		// Если сохранение не удалось, то переходим в режим нормального фолловера.
		// Будем постоянно ругаться в лог и отказывать всем и во всём пока проблему
		// с диском не устранят. Работу данной нити завершаем
		//
		if (raft_wlog_vote (self, self->m_voted_for) != 1)
		{
			say_error ("%s: can't save data to wlog, run as follower", __func__);
			raft_as_follower (self, self->m_term, true);
			break;
		}

		//
		// Успешно проголосовали сами за себя
		//
		int votes = 1;

		//
		// Общее число голосов для обеспечения простого большинства
		//
		int quorum = raft_quorum (self);

		//
		// Если необходимо, то запрашиваем дополнительные голоса у других
		// инстансов шарда
		//
		if (votes < quorum)
		{
			votes = raft_request_votes (self, votes, quorum);

			//
			// В raft_request_vote мы повиснем на ожидании события. При прерывании даного
			// ожидания данная нить должна завершиться безусловно ничего больше не меняя
			//
			if (self->m_check_leader != fiber)
				break;
		}

		//
		// Если число голосов недостаточно, то становимся обычным фолловером и ждём
		// прихода сообщений от нового лидера
		//
		if (votes < quorum)
		{
			say_info ("%s: quorum for shard:%"PRIu16" is not reached v/q:%"PRIu8"/%"PRIu8", fallback into follower mode",
					  __func__, self->m_id, votes, quorum);
			raft_as_follower (self, self->m_term, true);
			break;
		}

		say_info ("%s: quorum for shard:%"PRIu16" reached v/q:%"PRIu8"/%"PRIu8", try to distribute new configuration",
				  __func__, self->m_id, votes, quorum);

		//
		// Текущая конфигурация шарда во внутреннем формате
		//
		struct shard_op* sop = [self sop:cfg_peers_crc ()];

		//
		// Ищем себя в конфигурации
		//
		int i = sop_peer_idx (sop, cfg_hostname_id ());
		assert (i > 0);
		//
		// Устанавливаем себя в качестве лидера
		//
		sop_swap_peers (sop, 0, i);

		//
		// Когда на конфигурацию будет получен кворум, то это значит, что она успешно
		// применится на всех фолловерах и на данном инстансе тоже, поэтому здесь
		// нам нужно просто завершитьсмя
		//
		// @note Сабмитить конфигурацию надо в универсальном формате, поэтому перед
		//       передачей в метод преобразуем внутренний формат в универсальный
		//
		if ([self submit_and_apply_sop:(sop_dup (sop, 0, fiber->pool))] > 0)
		{
			assert (self->m_check_leader != fiber);
			break;
		}

		//
		// Если нашу конфигурацию не подтвердили, то переходим в режим
		// нормального фолловера и завершаемся, raft_as_follower запустит
		// новую нить при необходимости
		//
		say_info ("%s: can't apply new configuration on followers for shard:%"PRIu16", run as follower",
				  __func__, self->m_id);
		raft_as_follower (self, self->m_term, true);
		break;
	}

	//
	// Остановка процедуры
	//
	// Чистка памяти будет выполнена автоматически при выходе из
	// функции
	//
	// Сбрасываем указатель на нить только если она указывает на
	// эту нить (при перезапуске нити слежения за лидером в случае
	// перехода в режим фолловера эта переменная будет указывать
	// уже на другую нить или будет уже равна nil)
	//
	if (self->m_check_leader == fiber)
		self->m_check_leader = nil;

	//
	// Освобождаем свою ссылку
	//
	[self release];
}

/**
 * @brief Нить загрузки данных с другого инстанса
 */
static void
raft_load_from (va_list _ap)
{
	Raft* self = va_arg (_ap, Raft*);
	assert (self);

	//
	// Инстанс, с которого надо начинать грузиться. Это можем быть
	// и мы. В этом случае просто переводим шард из состояния в
	// состояние, чтобы он мог отреагировать на завершение загрузки.
	//
	// Особенно это важно при старте шарда, при котором ещё ничего
	// не настроено и нужно эту настройку запустить
	//
	u8 peer = (u8)va_arg (_ap, int);
	assert (peer > 0);

	//
	// Проверка и настройка состояния шарда
	//
	if (self->m_executor)
	{
		//
		// Текущее состояние шарда не может быть невалидным. За это отвечает
		// вызывающий код
		//
		i8 state = [self->m_executor state];
		if ((state == SHARD_STATE_INVALID) || (state == SHARD_STATE_INVALID_RUN_CRC) || (state == SHARD_STATE_INVALID_WLOG_MISMATCH))
			return;

		//
		// Устанавливаем шард в состояние начала длительной операции
		// с шардом, если он находится в валидном состоянии. Здесь будут
		// остановлены все нити работы с шардом, включая загрузчик даных
		// в режиме POR и предыдущую нить загрузки данных, если она была
		// запущена
		//
		if (state == SHARD_STATE_VALID)
			raft_apply (self, 0, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INITIAL), &SHARD_STATE_INITIAL);
	}

	//
	// Захватываем свою ссылку на шард, чтобы его не удалили, пока
	// данная нить не завершится
	//
	[self retain];

	//
	// Начинаем работу нити загрузки
	//
	self->m_load_from = fiber;

	//
	// Время между попытками повторить загрузку данных при
	// переходе загрузчика в состояние RETRY_LATER
	//
	ev_tstamp retry_later_delay = 0.1;

	//
	// Начинаем загрузку с заданного инстанса и продолжаем пока он
	// валиден и это не мы (с себя загружаться, очевидно, нет смысла)
	//
	while (peer != cfg_hostname_id ())
	{
		//
		// Параметры соединения с feeder'ом инстанса
		//
		const struct sockaddr_in* wal_feeder = peer_addr (cfg_peer_name (peer), PORT_FEEDER);
		if (!wal_feeder)
		{
			say_error ("%s: can't resolve peer with id %"PRIu8" and name '%s'", __func__,
					   peer, cfg_peer_name (peer));
			break;
		}

		//
		// Если данный шард ещё не имеет состояния вообще, то грузим начиная с
		// самого свежего снапшота, иначе - с последнего "закоммиченного"
		// состояния
		//
		if ([self scn] == 0)
			self->m_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:[self id] ssn:0 peer:wal_feeder ver:3];
		else
			self->m_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:[self scn] shard:[self id] peer:wal_feeder ver:3];

		//
		// Грузим данные с лидера, пока не встретится wlog_cut|TAG_SYS
		// или загрузка не будет прервана по таймауту или при обработке
		// записей
		//
		// Если возник таймаут или другое прерывание, то переходим в
		// нерабочее состояние, так как не смогли до конца восстановить
		// актуальное состояние шарда
		//
		if ([self->m_reader load:self timeout:cfg.wal_feeder_write_timeout] == 0)
		{
			//
			// Состояние RETRY_LATER обрабатываем отдельно, так как оно может быть
			// связано с тем, что инстанс, с которого мы пытаемся загрузиться,
			// временно не доступен или возникли какие-то временные проблемы с
			// настройкой параметров сокетов
			//
			// Если ошибка, возможно, будет исправлена позже, то встаём на задержку
			// перед следующей попыткой загрузки данных. Это не таймаут, а время на
			// устранение проблемы. После ожидания заданное время увеличиваем время
			// ожидания, чтобы в следующий раз при переходе в состояние READ_LATER
			// подождать уже подольше пока время ожидания между попытками не достигнет
			// одной минуты. В этом режиме мы и будем находится бесконечно, пока нас
			// не остановят или проблема не разрешится
			//
			if ([self->m_reader state] == XLOG_READER_STATE_RETRY_LATER)
			{
				say_warn ("%s: wait on RETRY_LATER reader state", __func__);
				fiber_sleep (retry_later_delay);
				if (retry_later_delay < 60)
					retry_later_delay *= 1.15;
				continue;
			}

			//
			// Переводим шард в невалидное состояние если он уже не находится
			// в одном из них и ждём вмешательства администратора
			//
			// При смене состояние будет выполнена и вся работа по остановке
			// шарда (включая загрузчик и нить загрузчика), поэтому здесь больше
			// ничего делать не надо
			//
			say_error ("shard[%"PRIu16"]: abort loading with state:%"PRIu16, self->m_id, [self->m_reader state]);
			i8 state = [self->m_executor state];
			if ((state != SHARD_STATE_INVALID) &&
					(state != SHARD_STATE_INVALID_RUN_CRC) &&
					(state != SHARD_STATE_INVALID_WLOG_MISMATCH))
			{
				raft_apply (self, 0, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID);
				break;
			}
		}

		//
		// Снова восстанавливаем время между попытками на RETRY_LATER
		//
		retry_later_delay = 0.1;

		//
		// Удаляем загрузчик, он больше не нужен. Используем общий
		// метод поскольку повторная остановка уже остановленного
		// загрузчика ни на что не повлияет, а остальное - то, что
		// здесь и нужно
		//
		raft_reader_stop (self);

		//
		// Если после загрузки лидером конфигурации оказался тот инстанс,
		// с которого мы только что грузились, то завершаем загрузку,
		// так как продолжать её нет смысла, больше данных мы не получим
		//
		if (peer == self->m_peers[0])
			break;

		//
		// ... иначе продолжим загрузку с нового лидера конфигурации,
		// возможно у него есть какие-то дополнительные данные
		//
		peer = self->m_peers[0];

		//
		// Полностью чистим память нити перед следующей загрузкой
		//
		fiber_gc ();
	}

	//
	// Уведомляем сами себя, что всё, что можно мы загрузили нормально
	//
	// Здесь должна выполниться финальная настройка шарда и он должен перейти
	// в рабочее состояние, поэтому здесь явно в него шард не переводим
	//
	// Здесь память чистить не надо, так как нить завершается и вся распределённая
	// память будет очищена автоматически
	//
	if (self->m_load_from == fiber)
	{
		[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:SHARD_ROW_REMOTE];
		self->m_load_from = nil;
	}

	//
	// Освобождаем свою ссылку на шард
	//
	[self release];
}

/**
 * @brief Проверить общие для всех RAFT-запросов условия
 */
static i8
raft_check_request (Raft* _self, struct raft_msg_header* _mhd)
{
	assert (_self && _mhd);

	//
	// Если мы не находимся в рабочем состоянии, то передаём своё состояние
	// запросившему, чтобы он мог на него отреагировать
	//
	i8 state = [_self->m_executor state];
	assert (state <= SHARD_STATE_VALID);
	if (state != SHARD_STATE_VALID)
		return state;

	//
	// Проверяем заголовок сообщения
	//
	if (!raft_msg_header_is_valid (_mhd))
		return SHARD_STATE_RETRY_LATER;

	//
	// Если запрос пришёл от лидера из прошлого, то предлагаем ему
	// подойти попозже, когда разберётся с тем, в каком времени он
	// находится
	//
	if (_mhd->term < _self->m_term)
		return SHARD_STATE_RETRY_LATER;

	//
	// Если конфигурации лидера и наша не совпадают, то даём отлуп,
	// пока админы не поправят ситуацию
	//
	if (_mhd->cfg_peers_crc != cfg_peers_crc ())
	{
		say_warn ("%s: ignore request from leader with incompatible cfg.peer configuration", __func__);
		return SHARD_STATE_RETRY_LATER;
	}

	//
	// Мы получили RAFT-запрос, когда у нас режим работы вообще не
	// предполагает соединение с кем-то в рамках шарда
	//
	if (_self->m_mode != RCVR_MODE_NORMAL)
	{
		say_info ("%s: ignore request from leader in non normal mode", __func__);
		return SHARD_STATE_RETRY_LATER;
	}

	//
	// Всё нормально, запрос можно принимать и работать
	//
	// Принимаем RAFT-запросы даже в режиме POR-синхронизации, так
	// как POR-лидеру может потребоваться принудительно запросить
	// нашу синхронизацию со своим логом (например при принудительной
	// смене лидера шарда, чтобы мы закачали с него новую конфигурацию)
	//
	return SHARD_STATE_VALID;
}

/**
 * @brief Ответ на запрос о голосовании за кандидата
 *
 * Разрешаем присылать данное сообщение любому лидеру, в том числе и работающему
 * в режиме POR для того, чтобы мы могли принудительно менять лидера в этом режиме
 * среди фолловеров.
 */
static void
raft_vote_cb (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft*          self = raft_getSelf (_msg);
	struct raft_msg_vote* msg  = MSG_CAST (struct raft_msg_vote, _msg);

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: from %s", __func__, cfg_peer_name (msg->header.peer));

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID)
	{
		//
		// Обновляем время до следующего выборного цикла, чтобы у нас не
		// сработал таймаут ожидания подтверждений полномочий от лидера.
		// Мы в данных перевыборах так или иначе поучаствуем, но уже не
		// в роли кандидата
		//
		raft_deadline_update (self);

		//
		// Если мы уже участвовали в данных выборах, то наш ответ кандидату не
		// меняется
		//
		// Проверять голосовали ли мы на данных выборах не имеет смысла, так как
		// если не голосовали, то наш выборный срок по определению должен быть
		// меньше выборного срока кандидата, а если они равны, то мы тем или иным
		// образом уже проголосовали. Так же не имеет смысла проверять наш статус
		// (кандидат или фолловер), так как кандидат от фолловера в контексте ответа
		// на запрос о голосе отличается только тем, что кандидат уже проголосовал
		// сам за себя и больше ни за кого в данном выборном цикле голосовать не
		// будет
		//
		if (self->m_term == msg->header.term)
		{
			//
			// С учётом того, что state == SHARD_STATE_VALID == 0, то в случае, если
			// мы уже проголосовали за другого, то мы за кандадита приславшего запрос
			// не голосуем
			//
			if (self->m_voted_for == msg->header.peer)
				state = 1;
		}
		else
		{
			assert (self->m_term < msg->header.term);

			//
			// Последняя запись в нашем логе
			//
			struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_tailq);

			//
			// Проверяем, что кандидат, запросивший голосование, является лучшим лидером
			// чем данный инстанс
			//
			// <= при сравнении индексов логов потому, что из двух равных выигрывает тот,
			// кто первый запросил голосование
			//
			// С учётом того, что state == SHARD_STATE_VALID == 0, то в случае, если наш
			// лог старше, то мы за кандадита не голосуем
			//
			if ((last_le->term < msg->last_term) || ((last_le->term == msg->last_term) && (last_le->ssn <= msg->last_ssn)))
			{
				//
				// Если удалось записать голос в журнал, то отдаём кандидату свой голос
				//
				// Если наш голос в журнал записать не удалось, то отказываем кандидату.
				// Будем постоянно ругаться в лог и отказывать всем и во всём пока проблему
				// с диском не устранят
				//
				if (raft_wlog_vote (self, msg->header.peer) == 1)
				{
					self->m_voted_for = msg->header.peer;
					state = 1;
				}

				//
				// В любом случае становимся обычным фоловером того инстанса, за
				// которого проголосовали (для режиме POR мы переподключимся к нему
				// и скачаем с него новую конфигурацию)
				//
				raft_as_follower (self, msg->header.term, true);
			}
		}
	}

	//
	// Отправляем кандидату наше решение
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Ответ на запрос о добавлении записи от лидера
 *
 * Поскольку периодически лидер рассылает APPEND сообщения с nop, которые
 * так же пишутся в журнал, то специальной обработки keepalive сообщений не
 * требуется.
 *
 * Разрешаем присылать данное сообщение любому лидеру, в том числе и работающему
 * в режиме POR для того, чтобы он мог принудительно синронизировать свой лог с
 * нашим.
 */
static void
raft_append_cb (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft*            self = raft_getSelf (_msg);
	struct raft_msg_append* msg  = MSG_CAST (struct raft_msg_append, _msg);

	//
	// Не должно быть двух лидеров в одном и том же выборном цикле и либо сообщение
	// пришло от лидера текущей конфигурации, либо это должен быть лидер другого
	// выборного цикла
	//
	assert ((self->m_term != msg->header.term) || (self->m_role != SHARD_ROLE_LEADER));
	assert ((self->m_term != msg->header.term) || (self->m_peers[0] == msg->header.term));

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: from %s", __func__, cfg_peer_name (msg->header.peer));

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID)
	{
		//
		// Если сообщение пришло от нового лидера более нового выборного цикла,
		// то становимся обычным фолловером в новом выборном цикле
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, true);

		//
		// В любом случае считаем, то мы получили сообщение от правильного лидера
		// и обновляем предельное время ожидания подтверждения его полномочий
		//
		raft_deadline_update (self);

		//
		// Добавляем запись в лог, с установкой флага автоматического применения
		// при получении подтверждающей записи
		//
		state = raft_append (self, LOG_ENTRY_FLAG_AUTO_APPLY,
							 msg->scn, msg->prev_term, msg->ssn, msg->term,
							 msg->tag, msg->tm, msg->len, msg->data);
	}

	//
	// Возвращаем результат добавления записи в лог
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Запрос фолловеру на самостоятельную синхронизацию данных
 *        с лидером
 *
 * Разрешаем присылать данное сообщение любому лидеру, в том числе и работающему
 * в режиме POR для того, чтобы он мог принудительно синронизировать свой лог с
 * нашим.
 */
static void
raft_pull_cb (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft*          self = raft_getSelf (_msg);
	struct raft_msg_pull* msg  = MSG_CAST (struct raft_msg_pull, _msg);

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: from %s", __func__, cfg_peer_name (msg->header.peer));

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID)
	{
		//
		// Если сообщение пришло от нового лидера более нового выборного цикла,
		// то становимся обычным фолловером в новом выборном цикле
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, true);

		//
		// Считаем, то мы получили сообщение от правильного лидера,
		// обновляем время ожидания подтверждения его полномочий в
		// следующий раз
		//
		raft_deadline_update (self);

		//
		// Запускаем нить синхронизации для синхронизации с тем инстансом,
		// который прислал запрос
		//
		fiber_create ("raft/load_from", raft_load_from, self, (int)msg->header.peer);
	}

	//
	// Возвращаем статус, но здесь по сути без разницы, что возвращать,
	// так как ответ игнорируется. Наша задача просто вернуть какой-либо
	// ответ, чтобы лидер продолжил обработку запросов
	//
	raft_reply (self, _wbuf, _msg, state);
}

/**
 * @brief Инициализация шарда заданной конфигурацией
 */
static Raft*
raft_init_with_sop (Raft* _self, const struct shard_op* _sop)
{
	assert (_self);
	assert (_self->m_commited == NULL);
	assert (_sop);
	assert (_sop->type == 0);

	//
	// Режим синхронизации
	//
	_self->m_mode = _sop->mode;

	//
	// Список инстансов
	//
	_self->m_peers_count = sop_peers_count (_sop);
	if (_self->m_peers_count > MAX_SHARD_PEERS)
		_self->m_peers_count = MAX_SHARD_PEERS;
	{
		struct tbuf peers = TBUF (sop_peers (_sop), sop_peers_size (_sop), NULL);
		for (int i = 0; i < _self->m_peers_count; ++i)
			_self->m_peers[i] = (_sop->peers_crc == 0) ? cfg_peer_id (read_cstring_u8 (&peers)) : read_u8 (&peers);
	}

	//
	// Текущий выборный цикл шарда совпадает с выборным циклом, в котором была
	// создана закоммиченная запись в момент создания снапшота, так как именно
	// ей соответствует состояние шарда
	//
	_self->m_term = _sop->term;

	//
	// Накопленная контрольная сумма шарда
	//
	_self->m_run_crc = _sop->run_crc;

	//
	// Создаём "закоммиченную" псевдо-запись в логе
	//
	// Это либо команда создания шарда из лога и тогда _sop->scn == 0, но сама
	// команда создания имеет ssn == 1. Либо команда загрузки шарда из снапшота
	// и тогда _sop->scn > 0, а ssn записи равен _sop->scn
	//
	_self->m_commited = raft_log_entry_alloc_dummy (_self, _sop->prev_term, (_sop->scn > 0) ? _sop->scn : 1, _sop->term);

	//
	// Проверяем наличие модуля
	//
	struct tnt_module* m = module (sop_module (_sop));
	if (!m || !m->create)
		panic ("can't find module '%s' or module doesn't define create function", sop_module (_sop));

	//
	// Создаём объект управления внутренним состоянием шарда
	//
	_self->m_executor = m->create (_self);
	assert ([_self->m_executor state] == SHARD_STATE_INITIAL);

	return _self;
}

-(Raft*)
init_with_id:(u16)_id
{
	[super init];

	//
	// Изначально никакого состояния к шарду не привязано
	//
	m_executor = nil;

	//
	// Идентификатор шарда
	//
	m_id = _id;

	//
	// Новый шард всегда запускается в режиме фолловера, то есть может
	// принимать новые записи только через recovery_row:sorce:
	//
	m_role = SHARD_ROLE_FOLLOWER;

	//
	// Режим работы
	//
	m_mode = SHARD_MODE_POR;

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
	// Ни одной записи ещё не было
	//
	m_last_update_tstamp = 0;

	//
	// Соответственно и не лагало
	//
	m_lag = 0;

	//
	// Контрольные суммы шарда пустые
	//
	m_run_crc = 0;
	memset (&m_run_crc_log, 0, sizeof (m_run_crc_log));

	//
	// Инициализируем наш текущий выбор в неопределённое значение
	//
	m_voted_for = 0;

	//
	// Ни одного сообщения от лидера не получено
	//
	m_deadline = 0;

	//
	// @a ssn записи, сохранённой в журнале
	//
	m_last_wlog_ssn = 0;

	//
	// @a ssn записи, до которой накоплена контрольная сумма
	//
	m_last_crc_ssn = 0;

	//
	// Ни одной записи в логе не было
	//
	m_last_crc_ssn = 0;

	//
	// Лог пустой
	//
	TAILQ_INIT (&m_log);

	//
	// Никаких закоммиченных записей не нет, даже заглушки
	//
	m_commited = NULL;

	//
	// Никакого снапшота к шарду изначально не привязано
	//
	m_snap     = nil;
	m_snap_ssn = 0;

	//
	// Изначально ничего ни с кого не качаем
	//
	m_reader = nil;

	//
	// Для шарда ничего не запущено
	//
	memset (m_catchup, 0, sizeof (m_catchup));
	m_check_leader = nil;
	m_load_from = nil;

	return self;
}

-(id)
free
{
	//
	// Шард должен быть зарегистрирован в глобальной таблице
	//
	assert (rcvr_shard (m_id) == self);
	//
	// Шард должен быть полностью остановлен
	//
#ifndef NDEBUG
	for (u8 i = 0; nelem (m_cpeers); ++i)
		assert (!m_cpeers[i]);
#endif
	assert (!m_snap);
	assert (!m_reader);
#ifndef NDEBUG
	for (u8 i = 0; nelem (m_catchup); ++i)
		assert (!m_catchup[i]);
#endif
	assert (!m_check_leader);
	assert (!m_load_from);

	//
	// Сообщаем о своём удалении. Обязательно это сделать здесь пока
	// щард ещё доступен из глобальной таблицы
	//
	rcvr_shard_log (m_id, "removed");

	//
	// Убираем себя из глобальной таблицы
	//
	rcvr_shard_reset (m_id);

	//
	// Очищаем лог
	//
	{
		struct log_entry* le;
		struct log_entry* tmp;
		TAILQ_FOREACH_SAFE (le, &m_log, link, tmp)
		{
			//
			// Здесь у записи не должно быть ждущей нити, она должна была так или
			// иначе завершиться
			//
			assert (!le->waiter);

			//
			// Безусловно удаляем запись из головы лога, так как чистим память
			//
			raft_log_entry_discard (self, le, LOG_ENTRY_HEAD);
		}
	}

	//
	// Удаляем объект состояния шарда
	//
	[m_executor free];

	//
	// Окончательно вычищаем себя из памяти
	//
	return [super free];
}

-(bool)
is_local
{
	for (int i = 0; i < m_peers_count; ++i)
	{
		if (m_peers[i] == cfg_hostname_id ())
			return true;
	}

	return false;
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(int)_source
{
	assert_row (_row);
	assert ((_source == SHARD_ROW_LOCAL) || (_source == SHARD_ROW_REMOTE));
	assert ((_row->shard_id == m_id) || (_row->tag == (snap_initial|TAG_SNAP)) || (_row->tag == (snap_final|TAG_SNAP)) || (_row->tag == (wlog_cut|TAG_SYS)));
	assert (m_role == SHARD_ROLE_FOLLOWER);

	//
	// Обновляем время ожидания подтверждения полномочий лидера
	//
	raft_deadline_update (self);

	//
	// Тип тэга записи
	//
	u16 tag_type = _row->tag&TAG_TYPE_MASK;

	//
	// Флаги применения записи
	//
	int flags = 0;

	//
	// Данные, полученные из журнала, всегда применяются автоматически
	//
	if (tag_type == TAG_WLOG)
		flags = LOG_ENTRY_FLAG_AUTO_APPLY;

	//
	// Если запись загружена из локального снапшота/журнала, то её снова сохранять
	// не надо, она уже сохранена
	//
	// Если запись получена с другого инстанса, то её придётся сохранять так
	// или иначе
	//
	if (_source == SHARD_ROW_LOCAL)
		flags |= LOG_ENTRY_FLAG_PERSIST;

	//
	// "Начало" снапшота приходит, когда шард сам грузит данные с другого инстанса
	// начиная со снапшота
	//
	if (_row->tag == (snap_initial|TAG_SNAP))
	{
		//
		// Проверяем состояние. Данная запись может придти только если шард ещё
		// ждёт запись shard_create
		//
		// Не оборачиваем в assert, чтобы проблемы с журналом ловились и на боевых
		// инсталляциях
		//
		if (m_commited || m_executor)
			panic ("%s: shard:%"PRIu16" already inited", __func__, self->m_id);

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// "Завершение" снапшота обязательно приходит либо от Recovery либо когда шард
	// сам грузит данные с другого инстанса начиная со снапшота
	//
	// snap_final не обязательно приходит вместе с snap_initial, так как Recovery
	// создаёт шарды в процессе загрузки снапшота, когда запись snap_initial уже
	// прошла. При этом snap_final будет разослан по всем созданным в процессе
	// загрузки снапшота шардам.
	//
	if (_row->tag == (snap_final|TAG_SNAP))
	{
		//
		// Здесь шард не обязательно будет уже настроен, так как нам могло придти
		// UDP сообщение, но на лидере в последнем снапшоте может не быть данного
		// шарда, так как он был создан позже и мы получим команду его создания
		// из журнала
		//
		if (m_executor)
		{
			//
			// Проверяем текущее состояние шарда, если он создан из снапшота
			//
			switch ([m_executor state])
			{
				//
				// Если мы перешли ранее в невалидное состояние, то это уже до явного
				// вмешательства админов
				//
				case SHARD_STATE_INVALID:
				case SHARD_STATE_INVALID_RUN_CRC:
				case SHARD_STATE_INVALID_WLOG_MISMATCH:
					return NULL;

				//
				// Состояние ожидания данных из локального журнала (мы должны были
				// ранее получить запись shard_final)
				//
				case SHARD_STATE_LOCAL_WLOG:
					assert (_source == SHARD_ROW_LOCAL);
					break;

				//
				// Состояние ожидания данных из журнала другого инстанса (мы должны были
				// ранее получить запись shard_final)
				//
				case SHARD_STATE_REMOTE_WLOG:
					assert (_source == SHARD_ROW_REMOTE);
					break;

				//
				// Другие состояния считем ошибкой
				//
				default:
					say_error ("%s: unexpected state:%"PRIu8" of shard:%"PRIu16" from source:%i", __func__, [m_executor state], self->m_id, _source);
					raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID);
					return NULL;
			}
		}

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// Если это запись о создании шарда
	//
	if ((_row->tag == (shard_create|TAG_SNAP)) || (_row->tag == (shard_create|TAG_WLOG)))
	{
		assert (!m_commited);
		assert (!m_executor);

		//
		// Если необходимо, то пытаемся сохранить запись локально
		//
		if (_source == SHARD_ROW_REMOTE)
		{
			//
			// Если это запись о создании шарда из снапшота, то надо поменять
			// тэг с shard_create|TAG_SNAP на shard_create|TAG_WLOG и сбросить
			// @a ssn записи
			//
			struct row_v14* row = (void*)_row;
			if (_row->tag == (shard_create|TAG_SNAP))
			{
				row = palloc (fiber->pool, sizeof (*_row) + _row->len);
				memcpy (row, _row, sizeof (*_row) + _row->len);
				row->tag = shard_create|TAG_WLOG;
				row->ssn = 0;
			}

			//
			// Сохраняем запись в журнале
			//
			if (raft_wlog_row (self, row, 0, NULL) != 1)
				return NULL;

			//
			// Запись сохранена локально
			//
			flags |= LOG_ENTRY_FLAG_PERSIST;
		}

		//
		// Загружаем конфигурацию в шард (расчёт контрольной суммы делаем
		// только для записи о локальном создании шарда)
		//
		raft_apply (self, flags, (_row->scn == 0) ? _row->ssn : 0, _row->tag, _row->len, _row->data);

		//
		// Теперь мы можем проверить текущее состояние шарда
		//
		switch ([m_executor state])
		{
			//
			// Если мы перешли в невалидное состояние, то это уже до явного
			// вмешательства админов
			//
			case SHARD_STATE_INVALID:
			case SHARD_STATE_INVALID_RUN_CRC:
			case SHARD_STATE_INVALID_WLOG_MISMATCH:
				return NULL;

			//
			// Во всех остальных случаях считаем, что шард удалось создать
			//
			default:
				break;
		}

		//
		// Если это запись о локальном создании шарда из журнала
		//
		if (_row->scn == 0)
		{
			assert (_row->ssn == 1);

			//
			// Грузим шард из локального журнала
			//
			if (_source == SHARD_ROW_LOCAL)
				raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_LOCAL_WLOG), &SHARD_STATE_LOCAL_WLOG);
			//
			// Грузим шард из журнала другого инстанса
			//
			else
				raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_REMOTE_WLOG), &SHARD_STATE_REMOTE_WLOG);
		}
		//
		// Если это запись о создании шарда из снапшота
		//
		else
		{
			//
			// Снапшот всегда соответствует вполне конкретному состоянию шарда
			//
			assert ((_row->scn > 0) && ((tag_type == TAG_SNAP) || ((tag_type == TAG_WLOG) && (_row->ssn == 0))));

			//
			// Грузим шард из локального снапшота
			//
			if (_source == SHARD_ROW_LOCAL)
				raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_LOCAL_SNAP), &SHARD_STATE_LOCAL_SNAP);
			//
			// Грузим шард из снапшота другого инстанса
			//
			else
				raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_REMOTE_SNAP), &SHARD_STATE_REMOTE_SNAP);
		}

		//
		// Запись о создании шарда обработана
		//
		return _row;
	}

	//
	// Проверяем текущее состояние шарда
	//
	assert (m_executor);
	i8 state = [m_executor state];
	switch (state)
	{
		//
		// Если мы перешли ранее в невалидное состояние, то это уже до явного
		// вмешательства админов
		//
		case SHARD_STATE_INVALID:
		case SHARD_STATE_INVALID_RUN_CRC:
		case SHARD_STATE_INVALID_WLOG_MISMATCH:
			return NULL;

		//
		// Во всех остальных случаях начинаем обработку записи
		//
		default:
			break;
	}

	//
	// Если это запись о завершение снапшота шарда
	//
	if ((_row->tag == (shard_final|TAG_SNAP)) || (_row->tag == (shard_final|TAG_WLOG)))
	{
		assert (((state == SHARD_STATE_LOCAL_SNAP) && (_source == SHARD_ROW_LOCAL)) ||
				((state == SHARD_STATE_REMOTE_SNAP) && (_source == SHARD_ROW_REMOTE)));
		assert (m_commited && (m_commited->flags&LOG_ENTRY_FLAG_DUMMY) && (m_commited->scn == _row->scn));

		//
		// Если необходимо, то пытаемся сохранить запись локально
		//
		if (_source == SHARD_ROW_REMOTE)
		{
			//
			// Если это запись о завершении шарда из снапшота, то надо поменять
			// тэг с shard_final|TAG_SNAP на shard_final|TAG_WLOG и сбросить
			// @a ssn записи
			//
			struct row_v14* row = (void*)_row;
			if (_row->tag == (shard_final|TAG_SNAP))
			{
				row = palloc (fiber->pool, sizeof (*_row) + _row->len);
				memcpy (row, _row, sizeof (*_row) + _row->len);
				row->tag = shard_final|TAG_WLOG;
				row->ssn = 0;
			}

			//
			// Сохраняем запись в журнале
			//
			if (raft_wlog_row (self, row, 0, NULL) != 1)
				return NULL;

			//
			// Запись сохранена локально
			//
			flags |= LOG_ENTRY_FLAG_PERSIST;
		}

		//
		// Данную запись к шарду не применяем, а просто меняем состояние
		//
		if (_source == SHARD_ROW_LOCAL)
			raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_LOCAL_WLOG), &SHARD_STATE_LOCAL_WLOG);
		else
			raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_REMOTE_WLOG), &SHARD_STATE_REMOTE_WLOG);

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// Если это данные снапшота
	//
	if ((tag_type == TAG_SNAP) || (_row->tag == (snap_data|TAG_WLOG)))
	{
		assert (((state == SHARD_STATE_LOCAL_SNAP) && (_source == SHARD_ROW_LOCAL)) ||
				((state == SHARD_STATE_REMOTE_SNAP) && (_source == SHARD_ROW_REMOTE)));

		//
		// Если необходимо, то пытаемся сохранить запись локально
		//
		if (_source == SHARD_ROW_REMOTE)
		{
			assert (m_commited && (m_commited->flags&LOG_ENTRY_FLAG_DUMMY) && (m_commited->scn == _row->scn));

			//
			// Если это данные снапшота
			//
			if (tag_type == TAG_SNAP)
			{
				//
				// Сохраняем с заворачиванием в snap_data|TAG_WLOG
				//
				if (raft_wlog_snap_data (self, _row->scn, _row->tag, _row->len, _row->data) != 1)
					return NULL;
			}
			//
			// Иначе это данные снапшота из журнала
			//
			else
			{
				assert (_row->tag == (snap_data|TAG_WLOG) && (_row->scn > 0) && (_row->ssn == 0));

				//
				// Сохраняем как есть
				//
				if (raft_wlog_row (self, _row, 0, NULL) != 1)
					return NULL;
			}

			//
			// Запись сохранена локально
			//
			flags |= LOG_ENTRY_FLAG_PERSIST;
		}

		//
		// Данную запись применяем к шарду, при этом состояние не меняется
		//
		raft_apply (self, flags, 0, _row->tag, _row->len, _row->data);

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// Далее могут идти только записи из журнала или управляющие команды
	//
	assert ((tag_type == TAG_WLOG) || (tag_type == TAG_SYS));
	//
	// Проверяем состояние (мы так или иначе откуда-то должны были загрузить
	// запись о создании шарда, поэтому состяние здесь должно быть вполне
	// определённым)
	//
	if ((state != SHARD_STATE_VALID) && (state != SHARD_STATE_LOCAL_WLOG) && ((state != SHARD_STATE_REMOTE_WLOG) || (_source != SHARD_ROW_REMOTE)))
	{
		say_error ("%s: invalid state:%"PRIi8, __func__, state);
		raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID);
		return NULL;
	}

	//
	// Завершение загрузки журнала
	//
	// Запись о завершении загрузки журналов нам обязательно должны прислать,
	// даже если никакой загрузки не было (например это лидер шарда или у
	// другого инстанса нет дополнительных данных). Она сигнализирует о
	// завершении загрузки данных и начале реальной работы шарда. При этом
	// код загрузки может объединять несколько wlog_cut от нескольких
	// источников, с которых грузятся данные, и отправлять нам только последнюю
	// из них, чтобы финализация состояния делалась по максимально полным
	// данным (при больших объёмах данных, например, в Box это может ускорить
	// работу по построению вторичных индексов и началу работы)
	//
	if ((_row->tag == (wlog_cut|TAG_SYS)))
	{
		//
		// Чтобы не дёргать шард на каждый приход wlog_cut|TAG_SYS от журнала
		// сообщаем только об изменении состояния
		//
		if (state != SHARD_STATE_VALID)
			raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_VALID), &SHARD_STATE_VALID);

		//
		// Запись считается в любом случае обработанной, wlog_cut до объекта
		// состояния не доходят, он видит только изменение состояния
		//
		return _row;
	}

	//
	// Далее могут идти только записи из журнала
	//
	assert (m_commited);
	assert (m_executor);
	assert (tag_type == TAG_WLOG);

	//
	// Если до этого грузились данные из локального журнала, а пришли данные
	// из журнала с другого инстанса, то меняем состояние
	//
	if ((state == SHARD_STATE_LOCAL_WLOG) && (_source == SHARD_ROW_REMOTE))
		raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_REMOTE_WLOG), &SHARD_STATE_REMOTE_WLOG);

	//
	// Обрабатываем запись о голосовании
	//
	if (_row->tag == (shard_vote|TAG_WLOG))
	{
		//
		// Если мы находимся в режиме работы remote hot standby, то сохраняем запись
		// себе как есть, чтобы в дальнейшем корректно загрузиться с локальных данных
		//
		if ((rcvr_mode () == RCVR_MODE_HOT_STANDBY) && (_source == SHARD_ROW_REMOTE))
		{
			if (raft_wlog_row (self, _row, 0, NULL) != 1)
				return NULL;
			flags |= LOG_ENTRY_FLAG_PERSIST;
		}

		//
		// Применяем запись о голосовании к шарду
		//
		raft_apply (self, flags, _row->ssn, _row->tag, _row->len, _row->data);

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// Обрабатываем запись о коммите
	//
	if (_row->tag == (shard_commit|TAG_WLOG))
	{
		//
		// Обрабатываем только те коммиты, которые коммитят ещё не закоммиченное
		//
		// Здесь могут возникать повторы, например при переключении с режима загрузки
		// в raft_load_from на режим слежения за лидером в raft_as_follower, так как
		// там выполняется полное переключение по scn и часть записей с текущим @a scn
		// может придти повторно. Обычные записи мы будем фильтровать через лог, а вот
		// записи с коммитами фильтруем здесь
		//
		// То, что мы здесь проверяем по @a _row->scn, а коммитим по @a scn, сохранённым
		// во внутренних данных записи не страшно, так как они равны
		//
		if (m_commited->ssn < _row->scn)
		{

			//
			// Если мы грузимся с другого инстанса, то нам нужны данные о коммитах локально,
			// чтобы знать, какие записи можно сразу применять, а какие требуют подтверждения
			// в случае, если мы станем лидером
			//
			if (_source == SHARD_ROW_REMOTE)
			{
				if (raft_wlog_row (self, _row, 0, NULL) != 1)
					return NULL;
				flags |= LOG_ENTRY_FLAG_PERSIST;
			}

			//
			// Применяем запись о коммите к шарду
			//
			raft_apply (self, flags, _row->ssn, _row->tag, _row->len, _row->data);
		}

		//
		// Запись обработана
		//
		return _row;
	}

	//
	// Остальные записи обрабатываются только через лог!
	//
	struct tbuf data = TBUF (_row->data, _row->len, NULL);

	//
	// Распаковываем дополнительные данные, которые пишутся в начало блока данных
	// каждой журнальной записи
	//
	u64 prev_term = read_u64 (&data);
	u64 term      = read_u64 (&data);

	//
	// Проверяем выборный срок лидера
	//
	if (term < m_term)
	{
		say_warn ("%s: got row from previous term:%"PRIu64" (self:%"PRIu64")", __func__, term, m_term);
		return NULL;
	}
	//
	// Переходим в выборный срок лидера, raft_as_follower здесь не используем,
	// так как нужно только сменить срок и сбросить выбор без дополнительных
	// действий и переподключений
	//
	if (m_term < term)
	{
		m_term      = term;
		m_voted_for = 0;
	}

	//
	// Здесь мы вызываем raft_append с флагом @a LOG_ENRTY_PERSIST если запись получена
	// из локального источника. В других случаях нам нужно сохранить запись в локальный
	// журнал вне зависимости от режима. Так же добавляем флаг @a LOG_ENTRY_AUTO_APPLY,
	// чтобы запись была автоматически применена к состоянию шарда при приходе следующей
	// записи с большим @a _row->scn (при этом источник записи абсолютно не важен)
	//
	// Так же здесь будут применены к состоянию шарда все полученные ранее записи с
	// @a ssn меньшим или равным, чем @a _row->scn
	//
	if (raft_append (self, flags, _row->scn, prev_term, _row->ssn, term, _row->tag, _row->tm, tbuf_len (&data), data.ptr) != 1)
	{
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		[m_executor print:_row->tag len:tbuf_len (&data) data:data.ptr into:&out];

		say_error ("failed row for shard:%"PRIu16" with lsn:%"PRIu64" scn:%"PRIu64" ssn:%"PRIu64" tag:%s and data: %.*s\n",
				   _row->shard_id, _row->lsn, _row->scn, _row->ssn, xlog_tag_to_a (_row->tag, NULL),
				   tbuf_len (&out), (char*)out.ptr);

		//
		// Здесь не надо переходить в невалидное состояние, это было сделано
		// в raft_append при обнаружении ошибки
		//
		return NULL;
	}

	//
	// Ура! Запись нормально добавлена, можно идти дальше
	//
	return _row;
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
lsn
{
	return m_commited ? m_commited->lsn : 0;
}

-(u64)
scn
{
	return m_commited ? m_commited->ssn : 0;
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

-(id<Executor>)
executor
{
	return m_executor;
}

-(struct shard_op*)
sop:(u32)_peers_crc
{
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));

	return sop_alloc ([self type], m_mode, m_commited->prev_term, m_commited->ssn, m_commited->term,
					  m_run_crc, _peers_crc, [m_executor module], m_peers_count, m_peers, fiber->pool);
}

-(u64)
submit:(u16)_tag len:(u32)_len data:(const void*)_data
{
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));
	assert (m_role == SHARD_ROLE_LEADER);

	assert ((_tag&TAG_TYPE_MASK) != TAG_SYS);
	assert ((((_tag&TAG_TYPE_MASK) == TAG_WLOG) && rcvr_wlog ()) || (((_tag&TAG_TYPE_MASK) == TAG_SNAP) && m_snap));

	//
	// Общий на все RAFT-шарды счётчик сохранённых в журнале записей
	//
	static u64 g_submit_count = 1;

	//
	// Если это запись в журнале
	//
	if ((_tag&TAG_TYPE_MASK) == TAG_WLOG)
	{
		if ([m_executor state] == SHARD_STATE_VALID)
		{
			//
			// Последняя запись в логе
			//
			struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_tailq);

			//
			// Создаём новую запись в логе как продолжение последней
			//
			// Флаг автоматического подтверждения не ставим, так как вызывающий код
			// сам применит данную запись к состоянию шарда при её успешном добавлении
			//
			struct log_entry *le = raft_log_entry_alloc (self, 0, m_commited->ssn, last_le->term, last_le->ssn + 1,
														 m_term, _tag, ev_now (), _len, _data);

			//
			// Результат подтверждения записи кворумом
			//
			// Специально NOP для подтверждения коммита записи на лидере не рассылаем,
			// так как мы придерживаемся оптимистичного сценария работы, при котором
			// проблемы с кластером - это редкость. При отсутствии активности на шарде
			// NOP будет разослан из Recovery::nop_hb_writer для увеличения @a lsn журнала
			// для сохранения снапшотов. Заодно такой NOP послужит и для коммита
			// предыдущих записей шарда. А то и так очень много получается служебных
			// сообщений
			//
			bool commited = raft_log_entry_commit (self, le);

			//
			// Пересчитываем контрольную сумму журнала. Здесь это необходимо, так
			// как raft_apply при сабмите записей на лидере не вызывается
			//
			if (commited)
			{
				raft_run_crc_update (self, le->ssn, _len, _data);

				//
				// Каждые 32 сабмита запускаем сброс контрольных сумм для всех шардов
				//
				if (++g_submit_count%32 == 0)
					rcvr_run_crc_write_force ();
			}

			return commited ? le->ssn : 0;
		}

		return 0;
	}

	//
	// Иначе сохраняем запись в снапшоте
	//
	// Это сохранение делаем в синхронном режиме, так как весь снапшот сохраняется
	// в синхронном режиме
	//
	assert (m_snap);
	assert (m_snap_ssn > 0);
	if (xlog_append (m_snap, m_id, m_commited->ssn, ++m_snap_ssn, _tag, _len, _data))
		return m_snap_ssn;

	return 0;
}

-(u64)
submit_and_apply_sop:(struct shard_op*)_sop
{
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));
	assert (self->m_role == SHARD_ROLE_LEADER);
	assert (_sop->peers_crc == 0);

	u64 ssn_sop = 0;
	u64 ssn_nop = 0;

	//
	// Сабмитим новую конфигурацию
	//
	if ([self->m_executor state] == SHARD_STATE_VALID)
	{
		//
		// Сабмитим новую конфигурацию
		//
		if ((ssn_sop = [self submit:shard_alter|TAG_WLOG len:sop_size (_sop) data:_sop]) != 0)
		{
			//
			// Сабмитим NOP, чтобы новая конфигурация применилась на всех инстансах
			// (им надо разослать m_commited->ssn от предыдущего шага). Делаем это
			// по текушей конфигурации, а не по новой!
			//
			// PEER_ADD: добавленный инстанс нет смысла включать в кворум, так как
			//           у него данного шарда нет пока ему не придёт UDP-сообщение
			//           и он его себе не закачает
			//
			// PEER_REMOVE: удаляемый инстанс должен получить nop, чтобы зафиксировать
			//              у себя новую конфигурацию и понять, что он может данный
			//              шард удалить
			//
			// SET_LEADER: предыдущий лидер должен зафиксировать конфигурацию как
			//             минимум на новом лидере, чтобы он начал работать, а лучше
			//             на всех доступных инстансах, только тогда он может сложить
			//             с себя полномочия окончательно
			//
			if ([self->m_executor state] == SHARD_STATE_VALID)
				ssn_nop = [self submit:nop|TAG_WLOG len:sizeof (NO_DATA) data:&NO_DATA];
		}
	}

	//
	// Применяем конфигурацию у себя. Мы обязаны это сделать, если нам её подтвердили,
	// иначе мы не сможем быть лидером. Делаем это даже в случае, если на последующий
	// NOP пришёл отлуп, так как нужно, чтобы состояние шарда не отличалось в случае
	// сабмита и в случае загрузки данных из журнала
	//
	// При этом пересчёт контрольной суммы делать не надо, так как её уже выполнил
	// сабмит
	//
	// FIXME: В данном случае получается, что предыдущий лидер применит у себя новую
	//        конфигурацию последним, однако он не может поступить по другому, так
	//        как пока не засабмичен nop он не должен слагать с себя полномочия,
	//        однако если засабмичен sop, то он обязан сложить с себя полномочия,
	//        даже если на последующий nop пришёл отлуп
	//
	if (ssn_sop > 0)
		raft_apply (self, LOG_ENTRY_FLAG_PERSIST, 0, shard_alter|TAG_WLOG, sop_size (_sop), _sop);

	//
	// Не смотря на то, что даже пересчёт контрольной суммы здесь не делается всё
	// равно вызываем apply для чистоты кода
	//
	if (ssn_nop > 0)
		raft_apply (self, LOG_ENTRY_FLAG_PERSIST, 0, nop|TAG_WLOG, sizeof (NO_DATA), &NO_DATA);

	//
	// Если возникли проблемы с подтверждением конфигурации, то становимся
	// обычным фолловером
	//
	if ((ssn_sop == 0) || (ssn_nop == 0))
	{
		say_error ("%s: can't submit new configuration, run as follower", __func__);
		raft_as_follower (self, m_term, true);
	}

	//
	// Применяем обе записи, но возвращаем @a ssn NOP, как результат всей операции по
	// смене конфигурации, так как только её результат подтверждает её применение
	//
	return ssn_nop;
}

-(u64)
submit_and_apply_run_crc
{
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));

	//
	// Буфер для создания записи о конрольной сумме в журнале
	//
	struct tbuf buf = TBUF (NULL, 0, fiber->pool);

	//
	// Сразу резервируем нужный объём памяти, чтобы лишний раз её
	// не перераспределять
	//
	tbuf_ensure (&buf, sizeof (m_commited->ssn) + sizeof (m_run_crc) + sizeof (u32));

	//
	// Добавляем в буфер текущий @a scn шарда (до него просчитана
	// контрольная сумма)
	//
	tbuf_append (&buf, &m_commited->ssn, sizeof (m_commited->ssn));

	//
	// Добавляем в запись накопленную контрольную сумму
	//
	tbuf_append (&buf, &m_run_crc, sizeof (m_run_crc));

	//
	// Добавляем пустышку в качестве алгоритма расчёта контрольной суммы.
	// Это задел на будущее, если появятся разные алгоритмы контроля, пока
	// нам хватает CRC32
	//
	u32 run_crc_mod = 0;
	tbuf_append (&buf, &run_crc_mod, sizeof (run_crc_mod));

	//
	// Если подтвердить данные не удалось, то становимся обычным фолловером.
	//
	u64 ssn = [self submit:run_crc|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr];
	if (ssn == 0)
	{
		say_error ("%s: can't submit run_crc, run as follower", __func__);
		raft_as_follower (self, m_term, true);
	}

	//
	// raft_apply не делаем, так как он будет пересчитывать накопленную контрольную
	// сумму, а она уже пересчитана в submit
	//
	return ssn;
}

-(void)
leader_force
{
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));
	assert (m_role == SHARD_ROLE_FOLLOWER);

	//
	// Для фолловера в режиме POR просто запускаем нить слежения за лидером.
	// После её запуска та подождёт прихода новых записей от лидера, а поскольку
	// в режиме POR ни один фолловер больше таких нитей не запускает, то через
	// заданное время данный инстанс автоматически перейдёт в режим кандидата в
	// новом выборном цикле и запросит голоса у других фолловеров. Поскольку
	// больше кандидатов нет, то он и получит лидерство, сохранит новую конфигурацию
	// в журнале и применит её к себе (raft_apply). Это приведёт к установке самого
	// себя в качестве лидера (raft_as_leader) и запуску нитей принудительной
	// синхронизации лога с фолловерами, которые в  процессе синхронизации (через
	// pull_request, поскольку в режиме POR лог лидера состоит из единственной
	// записи shard_commit, которой нет на фолловерах) автоматически загрузят
	// новую конфигурацию и переключатся на данный инстанс в качестве лидера.
	// На данном же инстансе нить слежения за лидером будет остановлена
	//
	// Если данную нить запустить на нескольких инстансах одновременно, то
	// они будут бороться за лидерство между собой по стандартному алгоритму
	// RAFT, что гарантирует, что только один из них станет лидером
	//
	// Единственная проблема если запустить данную нить для фолловера в режиме
	// POR тогда, когда лидер доступен. Но в этом случае она просто будет работать
	// в режиме постоянного подтверждения доступности лидера и сработает только
	// тогда, когда лидер перестанет быть доступен (или остановится тогда, когда
	// сменится конфигурация шарда в пределах того же режима). Но всё равно, чтобы
	// этого не произошло данный метод лучше запускать предварительно убедившись,
	// что лидер больше не работает
	//
	// Принудительная смена лидера голосованием по алгоритму RAFT так же бонусом
	// даёт гарантию, что смена лидера произойдёт только если данный инстанс
	// соберёт большинство голосов
	//
	// Из относительно неприятного: если администратор лох и запустит принудительную
	// смену лидера на инстансе, который не является самым близким по длине лога
	// к почившему лидеру и при этом в шарде таких большинство, то данный инстанс
	// сможет стать лидером, а инстанс, который ближе всех по логу к бывшему лидеру
	// но оказавшийся в меньшинстве, вылетит из рабочих инстансов по ошибке
	// WLOG_MISMATCH и будет требовать вмешательства администратора, чтобы снова
	// заработать. Чтобы этого не произошло при выборе инстанса для принудительного
	// запуска как лидера нужно ориентироваться на значения @a scn/ssn, которые
	// доступны через интерфейс администратора по команде show shards. По этой же
	// причине нельзя запускать данную нить в режиме POR в автоматическом режиме,
	// так как в результате из работы шарда может быть выбит самый подходяший кандадат
	// на роль лидера без возможности автоматического восстановления работоспособности
	//
	if (!m_check_leader)
		fiber_create ("raft/check_leader", raft_check_leader, self);
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn;
{
	assert (_snap);
	assert (_ssn > 0);

	//
	// @a scn шарда
	//
	u64 scn = [self scn];
	//
	// Если шард "отсутствует", то ничего не сохраняем, но и ошибки не выдаём,
	// он просто будет пропущен
	//
	if (scn == 0)
		return _ssn;

	//
	// Снапшот, в который будем сохранять состояние шарда
	//
	m_snap = _snap;
	//
	// @a ssn последней сохранённой записи
	//
	m_snap_ssn = _ssn;

	//
	// Полная конфигурация шарда в независимом от текущей конфигурации инстанса
	// формате
	//
	struct shard_op* sop = [self sop:0];
	if (!xlog_append (m_snap, m_id, scn, ++m_snap_ssn, shard_create|TAG_SNAP, sop_size (sop), sop))
	{
		say_error ("unable write shard[%"PRIu16"] initial row", m_id);
		m_snap     = nil;
		m_snap_ssn = 0;
		return m_snap_ssn;
	}

	//
	// Сохраняем состояние шарда (сохраняется через использование submit записей
	// с типом тэгов TAG_SNAP)
	//
	if ([m_executor snapshot] < 0)
	{
		m_snap     = nil;
		m_snap_ssn = 0;
		return m_snap_ssn;
	}

	//
	// Пишем закрывающую запись шарда
	//
	if (!xlog_append (m_snap, m_id, scn, ++m_snap_ssn, shard_final|TAG_SNAP, sizeof (NO_DATA), &NO_DATA))
	{
		say_error ("unable write shard[%"PRIu16"] final row", m_id);
		m_snap     = nil;
		m_snap_ssn = 0;
		return m_snap_ssn;
	}

	m_snap = nil;
	return m_snap_ssn;
}

-(void)
info:(struct tbuf*)_buf
{
	u64 commited     = 0;
	u16 commited_tag = 0;
	u64 last         = 0;
	u16 last_tag     = 0;
	if (!TAILQ_EMPTY (&m_log))
	{
		//
		// Выдаём @a ssn для последней сохранённой записи, так как
		// именно на него надо ориентироваться при выборе инстанса
		// при принудительном переключении лидера
		//
		struct log_entry* le = NULL;
		TAILQ_FOREACH_REVERSE (le, &m_log, log_tailq, link)
		{
			if ((le->flags&LOG_ENTRY_FLAG_PERSIST) != 0)
				break;
		}

		assert (m_commited);
		commited     = m_commited->ssn;
		commited_tag = m_commited->tag;

		assert (le);
		last     = le->ssn;
		last_tag = le->tag;
	}

	char commited_tag_s[32];
	char last_tag_s[32];
	tbuf_printf (_buf, "commited[%"PRIu64"]:%s, last[%"PRIu64"]:%s, MODE:%s, MODULE:%s",
				 commited, xlog_tag_to_a (commited_tag, commited_tag_s), last, xlog_tag_to_a (last_tag, last_tag_s),
				 (m_mode == SHARD_MODE_RAFT) ? "RAFT" : "POR", m_executor ? [m_executor module] : "undefined");

	tbuf_printf (_buf, ", PEERS:[");
	for (int i = 0; i < m_peers_count; ++i)
	{
		if (i != 0)
			tbuf_printf (_buf, ", ");
		tbuf_printf (_buf, "'%s'", cfg_peer_name (m_peers[i]));
	}
	tbuf_printf (_buf, "]");
}

-(void)
run
{
	[self run:((m_peers_count > 0) ? m_peers[0] : 0)];
}

-(void)
run:(u8)_peer
{
	//
	// Если инстанс находится в нормальном режиме работы и задана загрузка с конкретного
	// инстанса, то запускаем её в отдельной нити, она сама завершит загрузку сообщением
	// wlog_cut|TAG_SYS
	//
	if ((rcvr_mode () == RCVR_MODE_NORMAL) && (_peer > 0))
		fiber_create ("raft/load_from", raft_load_from, self, (int)_peer);
	//
	// Во всех остальных случаях сразу завершаем загрузку сообщением wlog_cut|TAG_SYS,
	// чтобы инстанс перешёл в рабочий режим
	//
	else
		[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:SHARD_ROW_REMOTE];
}

-(void)
stop
{
	//
	// Останавливаем все рабочие нити
	//
	raft_workers_stop (self);

	//
	// Если мы получали данные с лидера, то останавливаем загрузку
	//
	raft_reader_stop (self);

	//
	// Останавливаем нить слежения за лидером
	//
	raft_check_leader_stop (self);

	//
	// Останавливаем нить загрузки
	//
	raft_load_from_stop (self);

	//
	// Закрываем все соединения без их переустановки
	//
	raft_reconnect_all (self, false);

	//
	// Переводим объект состояния в начальное состояние
	//
	if (m_executor && ([m_executor state] == SHARD_STATE_VALID))
		[m_executor apply:shard_state|TAG_SYS len:sizeof (SHARD_STATE_INITIAL) data:&SHARD_STATE_INITIAL];
}

-(void)
remove
{
	[self stop];
	raft_wlog_remove (self);
	[self release];
}
@end

void
raft_services (struct iproto_service* _s)
{
	//
	// На случай реализации горячей смены режима работы octopus с local/remote
	// hot standby на *NORMAL всегда запускаем данные методы
	//
	service_register_iproto (_s, RAFT_REQ_VOTE  , raft_vote_cb  , IPROTO_LOCAL);
	service_register_iproto (_s, RAFT_REQ_APPEND, raft_append_cb, IPROTO_LOCAL);
	service_register_iproto (_s, RAFT_REQ_PULL  , raft_pull_cb  , IPROTO_LOCAL);
}

register_source ()
