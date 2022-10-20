/**
 * @file
 * @brief Реализация протокола Shard для режимов снихронизации POR/RAFT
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

#include <time.h>

#include <assoc.h>
#include <salloc.h>
#include <net_io.h>
#include <palloc.h>
#include <mbox.h>
#include <say.h>

#include <log_io.h>
#include <log_io_wlog.h>
#include <log_io_reader.h>
#include <log_io_recovery.h>

#include "log_io_raft.h"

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
static const u8 g_proto_version = 0;

/**
 * @brief Общий заголовок RAFT-сообщений
 */
struct raft_msg_header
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
	 * Совместно с @a peer данные поля всегда занимают 5 байт при этом
	 * никак не ограничивая размер имён и ограничивая общий размер кластера
	 * в 255 инстансов, что, как мне кажется, пока более чем достаточно.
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
 * Отправляем информацию о последней сохранённой на диске записи лога.
 * Это не обязательно закоммиченная запись. Таким образом мы выбираем
 * нового лидера чтобы сохранить максимальное количество записей, полученных
 * от предыдущего лидера. После голосования перед тем как станет лидером
 * кандидат получит кворум на все неподтверждённые записи своего лога
 * у остальных фолловеров.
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
	 * может наступить новый выборный цикл и запись пришлёт новый лидер.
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
	 * В некоторых случаях используется для контроля сохранения записей в журнал.
	 *
	 * (L)ocal (S)erial (N)umber
	 */
	u64 lsn;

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
		say_warn ("%s: bad version %"PRIu8" instead %"PRIu8, __func__, _h->version, g_proto_version);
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
			say_warn ("%s: wrong peer: %"PRIu8, __func__, _h->peer);
			return false;
		}
	}

	return true;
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
	// Проверяем размер ответа
	//
	if (_msg->data_len < (sizeof (struct iproto_retcode) - sizeof (struct iproto)))
	{
		say_error ("%s: got reply with wrong size %"PRIu32" but must be greater or equal to %"PRIu32, __func__, _msg->data_len,
				   (u32)(sizeof (struct iproto_retcode) - sizeof (struct iproto)));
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
	if (msg->ret_code != ERR_CODE_OK)
	{
		say_warn ("%s: error reply from peer[0x%x %s] %.*s", __func__, msg->ret_code, errcode_desc (msg->ret_code),
				  (int)(msg->data_len - (u32)sizeof (msg->ret_code)), msg->data);
		return NULL;
	}

	//
	// Проверяем размер ответа
	//
	if (_msg->data_len != (sizeof (struct raft_msg_reply) - sizeof (struct iproto)))
	{
		say_error ("%s: got reply with wrong size %"PRIu32" instead %"PRIu32, __func__, _msg->data_len,
				   (u32)(sizeof (struct raft_msg_reply) - sizeof (struct iproto)));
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
	// Заполняем данные для голосования по последней записи в логе, не важно,
	// подтверждённой или нет. Если мы станем лидером, то подтвердим её
	//
	struct log_entry* last_le = TAILQ_LAST (&_self->m_log, log_tailq);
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
	struct raft_msg_reply* reply = net_add_alloc (_wbuf, sizeof (struct raft_msg_reply));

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
	reply->header_iproto.ret_code = ERR_CODE_OK;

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
	assert ((0 <= _self->m_peers_count) && (_self->m_peers_count < UINT8_MAX));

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
	// Резервируем на стеке место под всю запись, так как если нам были переданы
	// данные, то заголовок записи будет модифицироваться
	//
	u8 buf[sizeof (*_row) + _row->len];
	memcpy (buf, _row, sizeof (buf));

	//
	// Резервируем место в очереди на запись данных в журнал
	//
	struct wlog_pack pack;
	[rcvr_wlog () pack_prepare:&pack];
	//
	// Присоединяем запись к пакету
	//
	[rcvr_wlog () pack_append:&pack row:(struct row_v14*)buf];
	//
	// Если задано, то присоединяем данные
	//
	if (_len > 0)
		[rcvr_wlog () pack_append:&pack len:_len data:_data];

	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->row_count == 0) || ((reply->row_count == 1) && (reply->ssn == _row->ssn)));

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
	assert (_scn > 0);
	assert ((_len > 0) && _data);
	assert (rcvr_wlog ());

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
	assert (!reply || (reply->row_count == 0) || ((reply->row_count == 1) && (reply->ssn == row.ssn)));

	//
	// Возвращаем результат
	//
	return reply ? (int)reply->row_count : -1;
}

/**
 * @brief Сохранить в журнале коммит для данного инстанса шарда
 *
 * Данные записи пишет только лидер шарда, чтобы сохранить информацию о
 * записях, для которых он собрал кворум и которые будут подтверждены
 * пользователю как закоммиченные.
 *
 * @return Статус сохранения записи в журнале:
 *             *  1 - запись успешно сохранена в журнале;
 *             *  0 - запись не удалось сохранить в журнале;
 *             * -1 - сохранение записи было прервано.
 */
static int
raft_wlog_commit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _le);
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);
	assert (rcvr_wlog ());

	//
	// Инициализируем заголовок записи
	//
	// Для данной записи в качестве @a scn берём текущую подтверждённую
	// запись шарда, так как при параллельном выполнении запросов с момента
	// создания самой @a _le могло уже пройти подтверждение части записей и
	// её собственный @a scn уже может быть не актуален и появление такого
	// @a scn будет воспринято процессом, пишущим записи в журнал, как ошибка
	//
	// Установить в качестве @a scn @ _le->ssn мы тоже не можем, так как
	// часть записей с предыдущими значениями @a scn ещё могут быть не
	// подтверждены, а этот @a scn увеличит @a scn шарда в процессе, который
	// собственно пишет данные в журнал и появление меньших @a scn будет
	// воспринято как ошибка
	//
	// Коммитить запись до сохранения данной подтверждающей записи в журнал
	// мы тоже не можем, так как здесь могут возникать ошибки и принудительные
	// прерывания
	//
	// При всём этом нарушать последовательность @a scn в журнале мы так же
	// не можем, так как на неё завязана выборка данных и их применение к
	// шардам
	//
	// @a ssn данной записи не трогаем, оставляем его равным нулю, так как на
	// этом завязан расчёт накопленной контрольной суммы журнала по шарду, а
	// данную запись включать в этот расчёт мы не можем, так как она видна
	// только лидеру и не может быть учтена фолловерами
	//
	// Ну а в качестве данных коммита мы пишем @a _le->ssn, так как именно
	// он подтверждается данной записью в журнале
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _self->m_commited->ssn;
	row.tag      = shard_commit|TAG_WLOG;
	row.tm       = ev_now ();

	//
	// Поскольку запись подтверждения коммита относится к конкретной записи
	// лога, то отмечаем данную нить как ожидающую подтверждения сохранения
	// данных на диске, чтобы корректно работал откат записей и проверка на
	// assert в submit
	//
	_le->waiter = fiber;
	//
	// Сохраняем запись о коммите в журнале
	//
	int r = raft_wlog_row (_self, &row, sizeof (_le->ssn), &_le->ssn);
	//
	// "Освобождаем" запись от ожидающей нити
	//
	_le->waiter = nil;

	return r;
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
raft_wlog_vote (Raft* _self, u64 _term, u8 _vote)
{
	assert (_self);
	assert (_term > 0);
	assert (_vote > 0);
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
	// @a scn в данном случае нужен, чтобы данная запись корректно фильтровалась
	// загрузчиками журнала
	//
	struct row_v14 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = _self->m_id;
	row.scn      = _self->m_commited->ssn;
	row.tag      = shard_vote|TAG_WLOG;
	row.tm       = ev_now ();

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
	[rcvr_wlog () pack_append:&pack len:sizeof (_term) data:&_term];
	//
	// Присоединяем имя инстанса, за который отдан наш голос
	//
	[rcvr_wlog () pack_append:&pack len:sizeof (vote_len) data:&vote_len];
	[rcvr_wlog () pack_append:&pack len:vote_len data:vote];

	//
	// Отправляем запись на сохранение и ждём ответа о результате
	//
	const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
	assert (!reply || (reply->row_count == 0) || ((reply->row_count == 1) && (reply->ssn == row.ssn)));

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
	assert (_le);
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) == 0);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_WLOG);
	assert (rcvr_wlog ());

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
	assert (!reply || (reply->row_count == 0) || ((reply->row_count == 1) && (reply->ssn == row.ssn)));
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
	// @a scn шарда, разорвать журнал (для сохранения @a scn в заголовке) и
	// запросить сохранение снапшота, чтобы в дальнейшем не грузить удалённый
	// шард в память и не отдавать его другим инстансам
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
		//        здесь лучше сделать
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
	struct iproto_egress* cpeers[nelem (_self->m_cpeers)] = {0};

	//
	// Если задан реконнект, а не просто отключение всех соединений и
	// мы являемся лидером или кандидатом, то открываем соединения со
	// всеми своими фолловерами
	//
	if (_restart && ((_self->m_role == SHARD_ROLE_CANDIDATE) || ((_self->m_role == SHARD_ROLE_LEADER) && (_self->m_mode == SHARD_MODE_RAFT))))
	{
		//
		// Проходим по заданному в конфигурации количеству соединений. Сами с собой
		// не соединяемся, оставляем соответствующий указатель равным нулю
		//
		for (int i = 0; i < _self->m_peers_count; ++i)
		{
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
	for (int i = 0; i < nelem (_self->m_cpeers); ++i)
	{
		if (_self->m_cpeers[i])
			iproto_remote_stop_reconnect (_self->m_cpeers[i]);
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
raft_reader_restart (Raft* _self, const struct sockaddr_in* _feeder)
{
	assert (_self);

	if (!_feeder || (memcmp (&_self->m_reader_peer, _feeder, sizeof (struct sockaddr_in)) != 0))
	{
		if (_self->m_reader)
		{
			[_self->m_reader stop];
			[_self->m_reader release];

			_self->m_reader = nil;
			memset (&_self->m_reader_peer, 0, sizeof (struct sockaddr_in));
		}
	}

	if (_feeder && !_self->m_reader)
	{
		_self->m_reader_peer = *_feeder;
		_self->m_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:[_self scn] shard:[_self id] peer:&_self->m_reader_peer ver:3];
	}

	if (_self->m_reader)
	{
		if (![_self->m_reader is_hot_standby])
			[_self->m_reader hot_standby:_self timeout:0];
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
	raft_reader_restart (_self, NULL);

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
	// фолловера, так как при работе лидера в режиме RAFT он будет отправлять из
	// своих воркеров запросы к фолловерам параллельно и на фолловерах так же
	// могут появиться параллельные запросы
	//
	// При этом нити, пишушие в журнал, выстраиваются в жесткую последовательность
	// в порядке запуска процесса записи. При этом гарантируется, что завершаться
	// они тоже будут в том же порядке, что и поступали. Если возникнет ошибка
	// записи, то все процессы записи, которые не были сохранены в журнале, будут
	// отменяться в обратном поступлению порядке. Это гарантируется реализацией
	// WLog.
	//
	// Для нитей, ждущих подтверждения кворума (на лидере), порядок подтверждения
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
		// Проходим только до закоммиченной записи, так как до неё никаких
		// нитей, ждущих завершения операция над записями, быть не должно
		//
		if (le->ssn <= _self->m_commited->ssn)
			break;

		//
		// Данная нить не должна быть одной из нитей, которые захватили запись
		//
		assert (le->waiter != fiber);

		//
		// Прерываем ждущую нить. Если нить ждала сохранения записи на диск,
		// то она сама удалит запись (в raft_append), поэтому прерываем нити
		// с конца лога, чтобы удаление выполнялось в порядке, обратном
		// добавлению записей в лог. Если же здесь ждала кворума нить
		// сабмита, то для неё тоже важно прерывание в обратном порядке, так
		// как она будет делать откат модификаций внутренних данных, которые
		// не могут отменяться с середины
		//
		if (le->waiter)
		{
			say_debug ("%s: resume worker in shard:%"PRIu16" of ssn:%"PRIu64, __func__, _self->m_id, le->ssn);
			resume (le->waiter, NULL);
		}

		//
		// Здесь мы обращаться к записи не можем, так как она может быть уже
		// удалена из лога или из памяти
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
	// Проверяем валидность самих идентификаторов инстансов и дубликаты
	//
	for (int i = 0; i < _self->m_peers_count; ++i)
	{
		if (_self->m_peers[i] == 0)
			return false;

		for (int j = 0; j < i; ++j)
		{
			if (_self->m_peers[j] == _self->m_peers[i])
				return false;
		}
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
	assert (rcvr_mode () == RCVR_MODE_NORMAL);
	assert (_self->m_term <= _term);
	assert (raft_is_valid (_self));
	assert (raft_peer_idx (_self, cfg_hostname_id ()) == 0);

	//
	// Сбрасываем счётчик неуспешных сабмитов
	//
	_self->m_last_unsuccess_submit_count = 0;

	//
	// Останавливаем загрузчик данных, если был запущен
	//
	raft_reader_restart (_self, NULL);
	//
	// Останавливаем нить наблюдения за лидером, если была запущена
	//
	raft_check_leader_stop (_self);

	//
	// Если ничего не меняется, то ничего не перенастраиваем
	//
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
	// Синхронизацию лога здесь не делаем, так как она будет сделана в
	// raft_check_leader при переходе из режима кандидата в режим лидера,
	// а без смены лидера её сделают сами фолловеры
	//
	raft_reconnect_all (_self, true);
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
	assert (_self->m_check_leader == fiber);
	assert (raft_is_valid (_self));
	assert (rcvr_mode () == RCVR_MODE_NORMAL);

#ifndef NDEBUG
	//
	// Проверяем, что нет висящих нитей на записях, так как переход
	// в режим кандидата может быть выполнен только на фолловере при
	// длительном отсутствии данных от лидера. При таких условиях не
	// понятно, откуда могут взяться висящие нити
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
	raft_reader_restart (_self, NULL);

	//
	// Переустанавливаем соединения в соответствии с конфигурацией для
	// того, чтобы можно было запросить голоса у других инстансов шарда
	//
	raft_reconnect_all (_self, true);
}

/**
 * @name Флаги перезапуска в режиме фолловера
 */
/** @{*/
/**
 * @brief Перезапустить все соединения с другими инстансами
 */
#define RAFT_AS_FOLLOWER_RESTART_CONNECTIONS  (1 << 0)
/**
 * @brief Перезапустить нить слежения за активностью лидера
 */
#define RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER (2 << 0)

/**
 * @brief Полная остановка всех соединений и нитей
 */
#define RAFT_AS_FOLLOWER_RESTART_NOTHING (0)
/**
 * @brief Полный перезапуск всех соединений и нитей
 */
#define RAFT_AS_FOLLOWER_RESTART_ALL (RAFT_AS_FOLLOWER_RESTART_CONNECTIONS|RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER)
/** @}*/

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
raft_as_follower (Raft* _self, u64 _term, int _restart)
{
	assert (_self);
	assert (_self->m_term <= _term);

	say_debug ("%s: shard:%"PRIu16", _term:%"PRIu64", _restart:%i", __func__, _self->m_id, _term, _restart);

	//
	// Сбрасываем счётчик неуспешных сабмитов
	//
	_self->m_last_unsuccess_submit_count = 0;

	//
	// Останавливаем нити синхронизации, если были запущены (здесь же будет
	// остановлена и нить m_run_crc_submit, так как она работает через общий
	// submit шарда)
	//
	// При этом остановку нитей делаем только при смене режима работы инстанса
	// или если конфигурация невалидна, так как не хотелось бы, чтобы обрывались
	// нити, которые сейчас работают в нужном режиме
	//
	if ((_self->m_role != SHARD_ROLE_FOLLOWER) || (_self->m_term != _term) || !raft_is_valid (_self))
		raft_workers_stop (_self);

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
	// Во всех режимах работы кроме нормального с валидной конфигурацией
	// останавливаем все соединения
	//
	if ((rcvr_mode () != RCVR_MODE_NORMAL) || !raft_is_valid (_self) || (_restart == RAFT_AS_FOLLOWER_RESTART_NOTHING))
	{
		//
		// Останавливаем загрузку данных с лидера, если была запущена
		//
		raft_reader_restart (_self, NULL);
		//
		// Останавливаем нить слежения за лидером, если была запущена
		//
		raft_check_leader_stop (_self);
		//
		// Останавливаем все соединения
		//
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
	raft_reconnect_all (_self, _restart&RAFT_AS_FOLLOWER_RESTART_CONNECTIONS);

	//
	// Если задан рестарт в режиме POR и не мы являемся лидером, то запускаем
	// загрузчик данных с лидера в режиме постоянного слежения за его логом
	//
	{
		const struct sockaddr_in* feeder = NULL;
		if ((_self->m_mode == SHARD_MODE_POR) && (_self->m_peers[0] != cfg_hostname_id ()) && (_restart&RAFT_AS_FOLLOWER_RESTART_CONNECTIONS))
			feeder = peer_addr (cfg_peer_name (_self->m_peers[0]), PORT_FEEDER);
		raft_reader_restart (_self, feeder);
	}

	//
	// Если задан рестарт в режиме RAFT, то запускаем нить наблюдения за лидером
	//
	// Если при этом мы и являемся лидером конфигурации и при этом единственным
	// инстансом шарда, то через какое-то время сработает таймер отсутствия
	// подтверждения данных от лидера и мы автоматически станем лидером данного шарда
	//
	// В режиме POR нельзя автоматически запускать данную нить, так как в этом режиме
	// лог распространяет не сам лидер, а грузят фолловеры, соответственно лидер не
	// может контролировать их доступность и вовремя остановить приём новых данных.
	// Если получилось так, что в режиме POR лидер оказался отрезанным от большинства
	// фолловеров, то при запущенной нити они сами выберут себе нового лидера и шард
	// развалится на две части, с новым лидером и со старым, причём оба будут принимать
	// новые данные. В итоге они разъедутся как минимум на запись о конфигурациях и
	// выборные срока. Соединить такой шард вместе будет уже затруднительно. В случае
	// RAFT-конфигурации этого не происходит, поскольку лидер контролирует, что остался
	// в меньшинстве и прекращает приём новых данных. После того, как шард вновь
	// соединится он получит сообщение о новом лидере в новом сроке и перестроится на
	// него с обрезкой незакоммиченного лога и получением данных с нового лидера
	//
	if (((_restart&RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER) == 0) || (_self->m_mode != SHARD_MODE_RAFT))
		raft_check_leader_stop (_self);
	else if (!_self->m_check_leader)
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

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: create dummy log entry [shard:%"PRIu16"] with prev term:%"PRIu64", scn/ssn:%"PRIu64", term:%"PRIu64,
				__func__, _self->m_id, le->prev_term, le->ssn, le->term);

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

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: create log entry[shard: %"PRIu16"] with scn:%"PRIu64", prev term:%"PRIu64", ssn:%"PRIu64", term:%"PRIu64", tag:%s",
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
 * param[in] _head показывает из начала или из конца лога будет удаляться
 *                 запись. Используется только для контроля, поэтому для
 *                 сборки без ассертов оборачиваем в макро UNP
 */
static void
raft_log_entry_discard (Raft *_self, struct log_entry *_le, bool UNP (_head))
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
 *
 * FIXME: учесть, что любые записи из лога могут быть удалены в процессе
 *        прерывания нити.
 */
static void
raft_log_truncate_to (Raft* _self, u64 _needle)
{
	assert (_self && (_needle > 0));

	//
	// FIXME: отдадочный вывод. Для удаления
	//
	say_debug ("%s: shard:%"PRIu16" ssn:%"PRIu64, __func__, _self->m_id, _needle);

	struct log_entry* le;
	struct log_entry* tmp;

	//
	// Первый проход по списку записей с отменой нитей, ожидающих
	// сохранения записей на диске или кворума
	//
	// При первом проходе удаление не делаем, так как прерванные нити
	// могут сами удалять записи из лога в зависимости от локальных
	// условий
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_tailq, link, tmp)
	{
		//
		// Останавливаемся, как только ушли за удаляемую запись
		//
		if (le->ssn < _needle)
			break;

		//
		// Закоммиченные записи не могут быть отсечены
		//
		assert (_self->m_commited->ssn < le->ssn);
		//
		// Текущая нить не может быть в числе ждущих
		//
		assert (le->waiter != fiber);

		//
		// Прерываем нить, ждущую сохранения записи в журнал или получения
		// кворума. Если нить ждала сохранения записи в журнал, то она её
		// сама удалит из лога
		//
		if (le->waiter)
		{
			//
			// FIXME: отладочный вывод. Для удаления
			//
			say_debug ("%s: resume worker in shard:%"PRIu16" for ssn:%"PRIu64, __func__, _self->m_id, le->ssn);
			resume (le->waiter, NULL);
		}
	}

	//
	// Здесь записи начиная от заданной больше ничего не должно "держать",
	// поэтому их можно удалять из лога
	//
	// Учитываем, что прерываемые нити могут удалять обрабатываемые записи
	// из лога (включая ту, по которую делается усечение), поэтому пользуемся
	// только заново полученными указателями из лога
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->m_log, log_tailq, link, tmp)
	{
		//
		// Останавливаемся, как только ушли за удаляемую запись
		//
		if (le->ssn < _needle)
			break;

		assert (!le->waiter);

		//
		// FIXME: отладочный вывод. Для удаления
		//
		say_warn ("%s: remove log entry from shard:%"PRIu16" with ssn:%"PRIu64, __func__, _self->m_id, le->ssn);

		//
		// Удаляем запись из хвоста лога
		//
		raft_log_entry_discard (_self, le, LOG_ENTRY_TAIL);
	}
}

/**
 * @brief Проверить полное совпадение записи по заданным параметрам
 */
static bool
raft_log_entry_equal_to (Raft* _self, struct log_entry* _le, u64 _scn, u64 _prev_term, u64 _ssn, u64 _term, u16 _tag, u32 _len, const void* _data)
{
	if (_le->scn != _scn)
	{
		say_debug ("%s: shard:%"PRIu16" mismatch scn log:%"PRIu64" add:%"PRIu64,
				   __func__, _self->m_id, _le->scn, _scn);
		return false;
	}

	if (_le->prev_term != _prev_term)
	{
		say_debug ("%s: shard:%"PRIu16" mismatch prev_term log:%"PRIu64" add:%"PRIu64,
				   __func__, _self->m_id, _le->prev_term, _prev_term);
		return false;
	}

	if (_le->ssn != _ssn)
	{
		say_debug ("%s: shard:%"PRIu16" mismatch ssn log:%"PRIu64" add:%"PRIu64,
				   __func__, _self->m_id, _le->ssn, _ssn);
		return false;
	}

	if (_le->term != _term)
	{
		say_debug ("%s: shard:%"PRIu16" mismatch term log:%"PRIu64" add:%"PRIu64,
				   __func__, _self->m_id, _le->term, _term);
		return false;
	}

	if (_le->tag != _tag)
	{
		char tag_local_s[32];
		xlog_tag_to_a (_le->tag, tag_local_s);
		char tag_add_s[32];
		xlog_tag_to_a (_tag, tag_add_s);

		say_debug ("%s: shard:%"PRIu16" mismatch tag log:%s add:%s", __func__, _self->m_id,
				   tag_local_s, tag_add_s);
		return false;
	}

	if (_le->len != _len)
	{
		say_debug ("%s: shard:%"PRIu16" mismatch prev_term log:%"PRIu32" add:%"PRIu32,
				   __func__, _self->m_id, _le->len, _len);
		return false;
	}

	if (memcmp (_le->data, _data, _len) != 0)
	{
		say_debug ("%s: shard:%"PRIu16" data mismatch", __func__, _self->m_id);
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

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: append log entry to shard:%"PRIu16" with scn:%"PRIu64", prev term:%"PRIu64", "
				"ssn:%"PRIu64", term:%"PRIu64", tm:%f, tag:%s and len:%i", __func__, _self->m_id,
				_scn, _prev_term, _ssn, _term, _tm, xlog_tag_to_a (_tag, NULL), _len);

	//
	// Следующая запись в нашем логе за найденной точкой схождения логов
	//
	// Начиная с этой записи будет обрезан весь "хвост" лога. Однако эта
	// запись может оказаться эквивалентной добавляемой записи, тогда
	// ничего делать не надо, идёт повторная отправка лога лидера
	//
	struct log_entry* next_le = TAILQ_NEXT (_prev_le, link);

	//
	// Если новая запись не добавляется в конец нашего лога
	//
	if (next_le)
	{
		//
		// Проверяем корректность индексов
		//
		assert (next_le->ssn == _ssn);

		//
		// Запись в логе, начиная с которой будем отрезать "хвост". Она должна
		// быть от одного из предыдущих или того же выборных циклов
		//
		// Если это не так, то мы обнаружили невосстановимое разрушение лога,
		// которое требует вмешательства администратора. Переводим шард в
		// невалидное состояние и сообшаем о невозможности добавления записи
		//
		if (_term < next_le->term)
		{
			say_error ("%s: unrecoverable log error found for shard:%"PRIu16" incompatible term local:%"PRIu64" remote:%"PRIu64,
					   __func__, _self->m_id, next_le->term, _term);

			raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
			return NULL;
		}

		//
		// Если выборные циклы у записей совпадают или выборный цикл добавляемой
		// записи больше. Проверяем эквивалентность записей. Если записи полностью
		// равны, то лог можно не обрезать, возможно следующие записи тоже будут
		// равны, поэтому просто возвращаем запись из лога
		//
		// @a _tm не учитаваем, так как если записи различаются только временем
		// создания, то с точки зрения состояния шарда они полностью эквивалентны
		//
		if (raft_log_entry_equal_to (_self, next_le, _scn, _prev_term, _ssn, _term, _tag, _len, _data))
			return next_le;

		//
		// Записи в логах различаются, считаем, то добавляемая запись более "свежая",
		// чем имеющаяся у нас (и все последующие наши записи), поэтому отсекаем
		// "хвост" лога до заданной записи (включая её)
		//
		raft_log_truncate_to (_self, next_le->ssn);
	}

	//
	// Здесь @a _prev_le должен совпадать с последней записью в логе, так как
	// последующих записей либо изначально не было, либо они были отрезаны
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
	assert (_self && _le);
	assert ((_le->tag&TAG_TYPE_MASK) == TAG_WLOG);

	//
	// Если запись уже сохранена (например получена из локального источника)
	//
	if ((_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0)
		return 1;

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

		return 1;
	}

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
	assert (_self && _le);
	//
	// Все записи должны подтверждаться строго последовательно и только
	// один раз
	//
	assert (_self->m_commited->term == _le->prev_term);
	assert ((_self->m_commited->ssn + 1) == _le->ssn);

	//
	// Если задано, то применяем запись к шарду (в этой точке окончательно
	// и необратимо будет изменено состояние шарда в соответствии с командой)
	// и пересчитана накопленная контрольная сумма
	//
	if ((_le->flags&LOG_ENTRY_FLAG_AUTO_APPLY) != 0)
		raft_apply (_self, _le->flags, _le->ssn, _le->tag, _le->len, _le->data);

	//
	// ВременнЫе задержки считаем только для записей, отличных от nop|TAG_WLOG
	//
	if (_le->tag != (nop|TAG_WLOG))
	{
		_self->m_commit_ts  = ev_now ();
		_self->m_commit_lag = _self->m_commit_ts - _le->tm;
	}

	//
	// Сдвигаем указатель закоммиченных записей лога
	//
	_self->m_commited = _le;
}

/**
 * @brief Закоммитить все записи до заданного @a _ssn
 */
static void
raft_log_commit_to (Raft* _self, u64 _scn)
{
	assert (_self);
	assert (_scn > 0);

	//
	// Идём по всему списку записей, начиная от следующей за последней
	// подтверждённой
	//
	for (struct log_entry* le = TAILQ_NEXT (_self->m_commited, link); le && (le->ssn <= _scn); le = TAILQ_NEXT (le, link))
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
		// Если запись находится в ожидании кворума в raft_log_entry_confirm
		//
		// Довольно странный случай, когда более новая запись собрала кворум
		// быстрее, чем более старая. Но Юра предполагал, что такое возможно,
		// поэтому реализуем такую же логику
		//
		// Здесь сначала будет передано управление ожидающей нити, а уже затем
		// вернётся сюда обратно, поэтому маркируем запись как закоммиченную
		// до передачи управления ждущей нити, так как она должна просто вернуть
		// соответствующий результат вызывающему коду и больше ничего не делать
		//
		if (le->waiter)
		{
			//
			// FIXME: отладочный вывод. Для удаления
			//
			say_debug ("%s: resume worker in shard:%"PRIu16" for ssn:%"PRIu64, __func__, _self->m_id, le->ssn);
			resume (le->waiter, NULL);
		}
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
	// Применять к шарду можно только ранее сохранённые или управляющие записи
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
	assert ((state != SHARD_STATE_INVALID_D) &&
			(state != SHARD_STATE_INVALID_WLOG_MISMATCH_D) &&
			(state != SHARD_STATE_INVALID_RUN_CRC_D));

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
				// Проверяем валидность конфигурации
				//
				struct shard_op* sop = sop_validate (_len, _data);
				if (!sop)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "invalid sop");
				//
				// Конфигурация для команды создания шарда должна быть в независимом формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)", sop->peers_crc);

				//
				// Загружаем конфигурацию в шард, больше ничего не делаем, остальное
				// будет сделано при получении wlog_cut|TAG_SYS сообщения и переводе
				// шарда в соответствующий статус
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
				// Проверяем валидность конфигурации
				//
				struct shard_op* sop = sop_validate (_len, _data);
				if (!sop)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "invalid sop");
				//
				// Конфигурация для команды модификации конфигурации шарда должна быть в
				// независимом формате
				//
				if (sop->peers_crc != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sop peers_crc %"PRIu8" (must be 0)", sop->peers_crc);
				//
				// Сохранённые в конфигурации @a prev_term и @a term не проверяем, так как к
				// моменту её применения лог уже мог измениться и вычислять запись, на базе
				// которой была создана конфигурация слишком сложно, да и бессмысленно,
				// корректность лога в данном месте проверяется другими методами
				//

				//
				// Проверяем на корректность имя модуля
				//
				if (strcmp (sop_module (sop), [_self->m_executor module]->name) != 0)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong module name %s", sop_module (sop));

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
				// Загружаем конфигурацию в шард
				//
				_self->m_mode        = sop->mode;
				_self->m_peers_count = sop_peers_count (sop);
				if (_self->m_peers_count > MAX_SHARD_PEERS)
				{
					say_error ("%s: peer count of sop:%i exceeded limit: %i", __func__, _self->m_peers_count, MAX_SHARD_PEERS);
					exit (0);
				}

				//
				// Здесь не обязательно все инстансы будут соответствовать нашей локальной
				// конфигурации и корректно преобразовываться в идентификаторы. Это нормально,
				// так как мы можем грузить устаревшие конфигурации шарда. Итоговая проверка
				// валидности конфигурации будет сделана позже, при переходе в новый статус
				//
				memset (_self->m_peers, 0, sizeof (_self->m_peers));
				{
					struct tbuf peers = TBUF (sop_peers (sop), sop_peers_size (sop), NULL);
					for (int i = 0; i < _self->m_peers_count; ++i)
						_self->m_peers[i] = cfg_peer_id (read_cstring_u8 (&peers));
				}
			}
			CATCH_SAY_AND_RELEASE_ERROR (_self, _flags);

			//
			// Если мы не находимся в рабочем режиме, то откладываем смену
			// состояния до момента завершения загрузки иначе сразу реагируем
			// на изменение конфигурации
			//
			if (state == SHARD_STATE_VALID_D)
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
				// Запускаем применение извлечённых из записи данных к состоянию шарда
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
				case SHARD_STATE_INVALID_D:
				case SHARD_STATE_INVALID_RUN_CRC_D:
				case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
					raft_as_follower (_self, _self->m_term, RAFT_AS_FOLLOWER_RESTART_NOTHING);
					break;

				//
				// При переводе шарда в состояние *VALID
				//
				case SHARD_STATE_VALID_D:
					//
					// Если данный инстанс не присутствует в конфигурации шарда, то
					// останавливаем шард и удаляем его из журнала и памяти
					//
					if (![_self is_local])
					{
						[_self remove];
						return;
					}

					//
					// Если конфигурация невалидна, то полностью закукливаемся
					//
					if (!raft_is_valid (_self))
					{
						raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID);
						return;
					}

					//
					// Если мы находиммся в нормальном режиме и мы являемся лидером, то
					// запускаемся как лидер шарда
					//
					if ((rcvr_mode () == RCVR_MODE_NORMAL) && (_self->m_peers[0] == cfg_hostname_id ()))
						raft_as_leader (_self, _self->m_term);
					//
					// Во всех остальных случаях запускаемся как нормальный фолловер
					//
					else
						raft_as_follower (_self, _self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);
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
				// За кого был отдан голос
				//
				u8 vote = cfg_peer_id (read_cstring_u8 (&data));

				//
				// Если инстанс отсутствует в нашей конфигурации, то это значит, что
				// голосование слишком старое и его просто пропускаем
				//
				if (vote != 0)
				{
					//
					// Восстанавливаем, за кого голосовали и выборный цикл голосования.
					// При этом свою роль не меняем, остаёмся в режиме фолловера до
					// конца загрузки, когда пойдёт финализация состояния
					//
					_self->m_term      = term;
					_self->m_voted_for = vote;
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
					//
					// FIXME: отладочный вывод. Для удаления
					//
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
	while (le && (_ssn < le->ssn))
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
	// Проверяем простой случай, когда добавляемая запись не является
	// следующей за последней записью нашего лога. То есть обнаружена "дырка"
	// в логе, которую лидер должен заполнить присылая предыдущие записи или
	// запросив закачку данных с себя
	//
	if (TAILQ_LAST (&_self->m_log, log_tailq)->ssn < (_ssn - 1))
		return 0;

	//
	// Проверяем тоже простой случай совпадения добавляемой записи с закомиченной
	// записью в логе. Проверку выполняем именно для закоммиченной записи, так как
	// незакоммиченные могут обойтись общим алгоритмом далее, а вот для закоммиченной
	// мы не сможем найти и проверить предыдущую, хотя присланная запись может с нашей
	// закоммиченной полностью совпадать
	//
	if (_self->m_commited->ssn == _ssn)
	{
		//
		// Если наша закоммиченная запись является пустышкой, то проверяем то, что можем.
		// Согласно алгоритма Raft совпадения данных полей достаточно для утверждения о
		// совпадении логов
		//
		if ((_self->m_commited->flags&LOG_ENTRY_FLAG_DUMMY) != 0)
		{
			if ((_self->m_commited->term != _term) || (_self->m_commited->prev_term != _prev_term))
			{
				raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
				return SHARD_STATE_INVALID_WLOG_MISMATCH_D;
			}
		}

		//
		// Иначе выполняем полную проверку записи. Это больше для 100% гарантии, так как
		// по идее достаточно проверить на совпадение только @a _term и @a _prev_term
		//
		else if (!raft_log_entry_equal_to (_self, _self->m_commited, _scn, _prev_term, _ssn, _term, _tag, _len, _data))
		{
			raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
			return SHARD_STATE_INVALID_WLOG_MISMATCH_D;
		}

		return 1;
	}

	//
	// Ищем в нашем логе запись с индексом, предшествующим добавляемой записи
	//
	struct log_entry* prev_le = raft_log_find (_self, _ssn - 1);
	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: prev_le:%p prev_le->term:%"PRIu64" _prev_term:%"PRIu64", prev_le->ssn:%"PRIu64", _ssn:%"PRIu64", _self->m_commited->ssn:%"PRIu64,
			   __func__, prev_le, prev_le ? prev_le->term : 0, _prev_term, prev_le ? prev_le->ssn : 0, _ssn, _self->m_commited->ssn);

	//
	// Если такая запись найдена и её выборный цикл совпадает с тем, который указан
	// для записи, которая предшествует добавляемой записи на лидере и при этом
	// данная запись является либо незакоммиченной либо последней закоммиченной
	// записью
	//
	// То есть если мы нашли точку схождения лога лидера и нашего и наш лог может
	// быть усечён до заданной записи (исключая её саму)
	//
	if (prev_le && (prev_le->term == _prev_term) && (_self->m_commited->ssn <= prev_le->ssn))
	{
		//
		// Добавляем запись в наш лог (здесь же при необходимости будет выполнено
		// усечение нашего лога до точки схождения и запись будет всегда добавлена
		// после @a prev_le и станет последней в логе)
		//
		struct log_entry* le = raft_log_entry_append (_self, prev_le, _flags, _scn, _prev_term, _ssn, _term,
													  _tag, _tm, _len, _data);

		//
		// Если запись не удалось добавить в лог по причине невосстановимой ошибки
		//
		if (!le)
			return [_self->m_executor state];

		//
		// Если запись добавлена в лог, то пытаемся её сохранить на диске
		//
		if (raft_log_entry_persist (_self, le) != 1)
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
			return SHARD_STATE_RETRY_LATER_D;
		}

		//
		// Между запуском сохранения записи и коммитом шард мог быть переведён в
		// невалидный режим одной из следующих записей, поэтому перед коммитом
		// проверяем статус
		//
		i8 state = [_self->m_executor state];
		if ((state == SHARD_STATE_INVALID_D) || (state == SHARD_STATE_INVALID_WLOG_MISMATCH_D) || (state == SHARD_STATE_INVALID_RUN_CRC_D))
			return state;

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
		raft_log_commit_to (_self, le->scn);
		return 1;
	}

	//
	// Остались всевозможные случаи несовпадения логов либо по @a _prev_term,
	// либо из-за того, что уже наш лог опережает лог лидера настолько, что мы не
	// можем найти точку их пересечения (в том числе это означает и то, что
	// присланная нам запись находится до уже закоммиченной у нас)
	//
	// В общем ничего автоматически мы уже сделать не можем, устанавливаем
	// свой статус и сообщаем лидеру, что нас можно уже не дёргать и ждать
	// администратора
	//
	say_error ("%s: unrecoverable wlog error found for shard:%"PRIu16, __func__, _self->m_id);
	raft_apply (_self, _flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID_WLOG_MISMATCH), &SHARD_STATE_INVALID_WLOG_MISMATCH);
	return SHARD_STATE_INVALID_WLOG_MISMATCH_D;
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
			// Переходим в режим фолловера с полной остановкой. Повторный рестарт как
			// нормального фолловера будет сделан после получения новых данных
			//
			raft_as_follower (_self, reply->header.term, RAFT_AS_FOLLOWER_RESTART_NOTHING);

			//
			// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
			// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
			// и нам надо её загрузить и уже по результатам менять состояние)
			//
			if (!_self->m_load_from)
				fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);
		}

		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Результат выполнения запроса
	//
	return reply ? reply->result : SHARD_STATE_RETRY_LATER_D;
}

/**
 * @brief Отправка запроса на добавление заданной записи заданному фолловеру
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
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: shard:%"PRIu16", scn:%"PRIu64", ssn:%"PRIu64", tag:%s", __func__,
			   _self->m_id, _le->scn, _le->ssn, xlog_tag_to_a (_le->tag, NULL));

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
	// Если получен ответ от инстанса из будущего (это может произойти если данный
	// инстанс вылетел и шард выбрал нового лидера, а этот инстанс перезапустили
	// заново)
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
			// Переходим в режим фолловера с полной остановкой. Повторный рестарт как
			// нормального фолловера будет сделан после получения новых данных
			//
			raft_as_follower (_self, reply->header.term, RAFT_AS_FOLLOWER_RESTART_NOTHING);

			//
			// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
			// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
			// и нам надо её загрузить и уже по результатам менять состояние). Поскольку
			// нам всё равно с какого инстанса грузится, то запускаем синхронизацию только
			// с одним инстансом, от которого первым получили ответ с большим выборным
			// сроком
			//
			if (!_self->m_load_from)
				fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);
		}

		//
		// В любом случае процесс синхронизации прерываем
		//
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Результат выполнения запроса
	//
	return reply ? reply->result : SHARD_STATE_RETRY_LATER_D;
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
	// как в режиме POR их нет, а данная нить запускается для синхронизации с фолловером
	// и в режиме POR, чтобы гарантировать, что он получит новую конфигурацию при
	// принудительной смене лидера)
	//
	struct iproto_egress* cpeer = remote_add_peer_primary (peer_addr (cfg_peer_name (self->m_peers[peer_idx]), PORT_PRIMARY));

	//
	// Отправляем наш лог на фолловер начиная с последней записи в нём до закоммиченной
	// включительно
	//
	struct log_entry* le = NULL;
	for (le = TAILQ_LAST (&self->m_log, log_tailq); le; le = TAILQ_PREV (le, log_tailq, link))
	{
		//
		// Если мы дошли до "пустышки", то прерываемся, "пустышку" синхронизировать нет
		// смысла
		//
		if ((le->flags&LOG_ENTRY_FLAG_DUMMY) != 0)
			break;

		//
		// Отправляем запрос на добавление записи лога на фолловер
		//
		i8 r = raft_log_entry_send (self, cpeer, le);

		//
		// Что-то пошло не так или мы потеряли роль лидера, просто завершаем работу процедуры
		// синхронизации
		//
		// Даже если просто истёк таймаут ожидания ответа или от инстанса пришёл ответ
		// @a SHARD_STATE_RETRY_LATER, то всё равно завершаем работу процедуры, она будет
		// перезапущена при следующей попытке добавить запись, если это будет необходимо
		//
		if ((r < 0) || (self->m_role != SHARD_ROLE_LEADER))
		{
			//
			// FIXME: отладочный вывод для удаления
			//
			say_debug ("%s: append to %s for shard:%"PRIu16" failed with state:%"PRIi8, __func__,
					   cfg_peer_name (self->m_peers[peer_idx]), self->m_id, r);

			iproto_remote_stop_reconnect (cpeer);
			self->m_catchup[peer_idx] = nil;
			return;
		}

		//
		// Если запись успешно добавлена на фолловер, то прерываем цикл, так как мы нашли
		// точку схождения нашего лога и лога фолловера с которой можно начать синхронизацию
		//
		if (r == 1)
		{
			//
			// FIXME: отладочный вывод для удаления
			//
			say_debug ("%s: append to %s for shard:%"PRIu16"successfull", __func__,
					   cfg_peer_name (self->m_peers[peer_idx]), self->m_id);
			break;
		}

		//
		// Случай r == 0 означает, что фолловер запросил передать ему предыдущую запись нашего
		// лога, что мы и сделаем на следующем шаге
		//
	}

	//
	// Если в нашем логе больше не нашлось записей, которые можно было бы попробовать передать
	// фолловеру чтобы найти точку схождения логов, то отправляем фолловеру указание, чтобы он
	// попробовал сам синхронизироваться с нами через скачивание нашего журнала с нужного ему
	// места. Это сработает и для режима POR
	//
	if (!le || ((le->flags&LOG_ENTRY_FLAG_DUMMY) != 0))
	{
		raft_request_pull (self, cpeer);
	}
	//
	// Иначе в нашем логе нашлась запись, для которой фолловер сообщил, что ему удалось с нами
	// синхронизироваться. В этом случае отправляем ему все записи, которые оказались в логе
	// после синхронизированной (как те, что не удалось ранее синхронизировать, так и те, что
	// появились в логе уже после запуска процедуры синхронизации)
	//
	else
	{
		for (le = TAILQ_NEXT (le, link); le; le = TAILQ_NEXT (le, link))
		{
			//
			// Отправляем запрос на добавление записи лога на фолловер
			//
			i8 r = raft_log_entry_send (self, cpeer, le);

			//
			// Что-то пошло не так или мы потеряли роль лидера, просто завершаем работу процедуры
			// синхронизации
			//
			// Даже если просто истёк таймаут ожидания ответа или от инстанса пришёл ответ
			// @a SHARD_STATE_RETRY_LATER, то всё равно завершаем работу процедуры, она будет
			// перезапущена при следующей попытке добавить запись, если это будет необходимо
			//
			// FIXME: но только не при начальной синхронизации. Если при этом инстанс находился
			//        в режиме POR и в режиме голосования отключил закачку с лидера, то он
			//        повиснет в состоянии полной остановки (так как нить перевыборов у него
			//        не запущена и данных никаких ни с кого он не получает)
			//
			if ((r < 0) || (self->m_role != SHARD_ROLE_LEADER))
				break;

			//
			// Фолловер опять попросил отправить ему предыдущую запись, это очень странно, так
			// как мы ранее нашли точку схождения логов и, по идее, начиная с неё все наши записи
			// должны корректно добавляться
			//
			// FIXME: Что здесь делать, panic'овать или попросить фолловера самому сделать
			//        закачку данных с нас?
			//
			if (r == 0)
				break;
		}
	}

	iproto_remote_stop_reconnect (cpeer);
	self->m_catchup[peer_idx] = nil;
}

/**
 * @brief Максимальное время ожидания всех ответов
 */
#define WAIT_FOR_ALL_REPLIES_MAX_TS 0.1

/**
 * @brief Ждать кворум ответов об успешном выполнении запроса с заданным таймаутом
 *
 * @param[in] _self шард, для которого ожидаем получение ответа
 * @param[in] _mbox список рассылки для которого ждём ответы
 * @param[in] _votes число уже имеющихся голосов
 * @param[in] _quorum достаточное число ответов
 * @param[in] _count максимально возможное число ответов
 * @param[in] _timeout максимально время ожидания достаточного числа ответов
 *
 * @return число положительных ответов на запрос или -1, если получили ответ, который
 *         требует перевода шарда в состояние фолловера.
 */
static int
raft_wait_for_quorum (Raft* _self, struct iproto_mbox* _mbox, int _votes, int _quorum, int _count, ev_tstamp _timeout)
{
	assert (_self);
	assert (_mbox);
	assert (_votes < _quorum);
	assert ((_quorum - _votes) <= _count);

	//
	// Время запуска процедуры
	//
	ev_tstamp start = ev_now ();

	//
	// Время, до которого будем ждать набора кворума ответов
	//
	ev_tstamp deadline = ev_now () + _timeout;

	//
	// Таймер для ожидания таймаута с переключением контекста на заданную
	// нить, а не вызовом коллбэка
	//
	ev_timer timeout = {.coro = 1};

	//
	// Общее число полученных ответов
	//
	int count = 0;

	//
	// Добавляем себя в список нитей, которые будут ожидать получения ответов на
	// данном @a _mbox. Поскольку получение сообщения не означает, что оно входит
	// в кворум, то обрабатываем сообщения по одному
	//
	struct mbox_consumer consumer = { .fiber = fiber, .msg_count = 1 };
	LIST_INSERT_HEAD (&_mbox->consumer_list, &consumer, conslink);

	//
	// Начинаем обработку ответов на @a _mbox до тех пор, пока не будут обработаны
	// все ответы или не будет набран необходимый кворум за заданное максимальное
	// время или не будет достигнут таймаут ожидания ответа
	//
	// Если кворум набран, но ещё не получены все ответы, то немного задержимся,
	// чтобы остальные инстансы успели их прислать. Таким образом пытаемся решить
	// противоречие: с одной стороны мы должны завершить приём запросов как только
	// набрали кворум и максимально быстро продолжить работу дальше, а с другой
	// нам надо принять все ответы, так как по ним мы запускаем нити репликации
	// недостающих данных на инстансы.
	//
	// Выбираем компромиссное решение - если кворум набран, но ещё пришли не все
	// ответы, то ждём некоторое дополнительное небольшое время, давая возможность
	// прислать ответы оставшимся, но при этом не ждём очень долго, кто не успел,
	// тот опоздал
	//
	do
	{
		//
		// Если в списке принятых ответов нет ни одного ответа
		//
		if (TAILQ_EMPTY (&_mbox->msg_list))
		{
			//
			// Если кворум набран, но ещё не все ответы пришли, то подождём немного,
			// может придут все ответы и мы сможем запустить процедуры синхронизации
			// для тех, кому это надо
			//
			if (_votes >= _quorum)
			{
				//
				// Здесь должны придти ещё не все ответы
				//
				assert (count < _count);

				//
				// Здесь мы можем оказаться только если ещё не прошло максимальное время
				// ожидания всех ответов
				//
				assert ((ev_now () - start) < WAIT_FOR_ALL_REPLIES_MAX_TS);

				//
				// Настраиваемся на оставшееся время ожидания всех ответов
				//
				ev_timer_stop  (&timeout);
				ev_timer_init  (&timeout, (void*)fiber, WAIT_FOR_ALL_REPLIES_MAX_TS - (ev_now () - start), 0);
				ev_timer_start (&timeout);
			}

			//
			// Иначе кворум ещё не набран и если изначально был задан таймаут
			//
			else if (_timeout > 0)
			{
				//
				// Новое значение таймаута
				//
				ev_tstamp new_timeout = deadline - ev_now ();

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
			void* w = yield ();

			//
			// Если ожидание завершилось по внешнему прерыванию или таймауту
			//
			if (!w || (w == &timeout))
				break;

			//
			// Здесь убеждаемся, что нас не разбудили напрасно и в списке есть сообщения
			//
			assert (!TAILQ_EMPTY (&_mbox->msg_list));
		}

		//
		// Здесь может так получиться, что при обработке ответов на данный запрос мы уже
		// стали фолловером во время обработки ответов на предыдущие параллельные запросы.
		// В этом случае прерываемся с возвратом нулевого кворума, так как фолловер не
		// может подтверждать запросы
		//
		if (_self->m_mode == SHARD_ROLE_FOLLOWER)
		{
			_votes = 0;
			break;
		}

		//
		// Общее число полученных ответов включая сообщения о неуспешных выполнениях
		// запроса
		//
		++count;

		//
		// Извлекаем полученное сообщение из очереди, декодируем его, невалидные
		// ответы пропускаем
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
				say_warn ("%s: append/vote reply for shard:%"PRIu16" with different instance configuration", __func__, _self->m_id);
			}
			//
			// Если конфигурации инстансов совпадают
			//
			// Здесь получается любопытно: если данный инстанс вылетал из работы на время,
			// за которое начались перевыборы, но новый лидер не собрал кворум и в это
			// время данный инстанс вернулся в работу, то после загрузки данных и попытки
			// разослать новые данные он может получить ответ с новым выборным сроком,
			// перейти в состояние фолловера, но, поскольку новый лидер не смог записать
			// новую конфигурацию, то после загрузки с него данных данный инстанс снова
			// станет лидером в соответствии со своей не изменившейся конфигурацией, но
			// уже в новом выборном сроке и разослав новые данные подтвердит своё лидерство.
			//
			// Проще всего такую ситуацию поймать на шарде из двух инстансов, работающих
			// в режиме синхронизации RAFT, запустив два инстанса, затем остановив лидера
			// и дождавшись, пока второй инстанс начнёт попытки стать лидером. После этого
			// запустить остановленный инстанс и убедиться, что он снова стал лидером, но
			// уже в новом выборном сроке
			//
			else
			{
				//
				// Начинаем синхронизацию данных с тем инстансом, который прислал ответ (раз
				// мы его запросили, значит он содержит более позднюю информацию о нашем шарде
				// и нам надо её загрузить и уже по результатам решать кем мы являемся и что
				// дальше делать)
				//
				if (!_self->m_load_from)
					fiber_create ("raft/load_from", raft_load_from, _self, (int)reply->header.peer);

				//
				// Возвращаем признак, что данный инстанс надо перевести в режим фолловера.
				// Здесь мы этого сделать не можем, так как ещё не освобождена от захвата
				// нитью запись, на которую мы собираем кворум
				//
				_votes = -1;
				break;
			}
		}

		//
		// Собираем положительные ответы на запрос
		//
		if (reply->result == 1)
			++_votes;

		//
		// Если запрос был на добавление новой записи и от фолловера был получен ответ о
		// необходимости отправить предыдущую запись из лога
		//
		if ((reply->header_iproto.msg_code == RAFT_REQ_APPEND) && (reply->result == 0))
		{
			//
			// Если конфигурации лидера и фолловера не совпадают (их совпадение необходимо
			// для корректного преобразования reply->header.peers_id в peer_idx)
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
		// Остальные результаты ответов игнорируем
		//
	}
	while (!TAILQ_EMPTY (&_mbox->msg_list) || (((_votes < _quorum) || ((ev_now () - start) < WAIT_FOR_ALL_REPLIES_MAX_TS)) && (count < _count)));

	//
	// Убираем себя из списка нитей, ожидающих асинхронной передачи управления
	//
	// mbox передаёт управление косумерам с помощью fiber_wake, однако мы можем
	// получить управление от таймера или от другой нити через resume (..., NULL)
	// между постановкой в очередь на асинхронную передачу результата и собственно
	// передачей управление. В этом случае нам нужно явно удалить себя из очереди
	// на передачу управления, так как результат уже не важен. Если явно себя из
	// очереди не удалить, то эту нить (worker) могут разбудить когда она будет
	// висеть на yield в iproto.m/iproto_worker, что приведёт к падению программы,
	// так как переданный аргумент вовсе не будет ожидаемым worker_arg
	//
	fiber_cancel_wake (fiber);

	//
	// Убираем себя из списка нитей, ожидающих ответа на заданном @a _mbox
	//
	LIST_REMOVE (&consumer, conslink);

	//
	// Завершаем работу таймера
	//
	ev_timer_stop (&timeout);

	//
	// Возвращаем общее число собранных положительных ответов на запрос
	//
	return _votes;
}

/**
 * @brief Сохранить запись на минимальном числе инстансов, определяемом
 *        конфигурацией
 */
static bool
raft_log_entry_submit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _self->m_commited && !TAILQ_EMPTY (&_self->m_log));
	assert (_le && ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0));

	//
	// Пытаемся сохранить запись в журнале, если её там ещё нет. Если это
	// не удалось, то и кворум собирать бессмысленно
	//
	// При сбое записи на диск меняем свой статус на нормального фолловера
	// в том же выборном цикле и выходим с соответствующим статусом. Будем
	// постоянно ругаться в лог и отказывать всем и во всём пока проблему с
	// диском не устранят. Если пришло прерывание записи, то просто выходим
	// с соответсвующим статусом
	//
	switch (raft_log_entry_persist (_self, _le))
	{
		//
		// Ошибка записи на диск
		//
		case 0:
			say_error ("%s: can't submit data to shard:%"PRIu16" wlog, fallback into follower", __func__, _self->m_id);
			raft_as_follower (_self, _self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);

		//
		// Прерывание другой нитью
		//
		case -1:
			return false;

		//
		// Запись успешно сохранена на диске
		//
		default:
			break;
	}

	//
	// Здесь запись обязательно должна быть в журнале
	//
	assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);

	//
	// Общее число инстансов, на которых удалось сохранить запись (свой голос у
	// нас уже есть, так как запись успешно сохранена)
	//
	int votes = 1;

	//
	// Общее число голосов для обеспечения простого большинства
	//
	int quorum = raft_quorum (_self);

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
		// Рассылаем сообщение фолловерам (себе мы здесь его не отправим, так как с
		// самим собой соединение не устанавливается, а неустановленные соединения
		// данная функция ингнорирует)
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

			//
			// Если функция сбора кворума вернули признак необходимости перейти в режим
			// фолловера, то делаем это с полной остановкой всех методов синхронизации.
			// Повторный рестарт как нормального фолловера будет сделан после получения
			// новых данных. На всякий случай стартуем нить перевыборов, чтобы если лидер
			// отвалится в процессе закачки данных не повиснуть в полном останове, а как-то
			// попытаться выкарабкаться
			//
			if (votes < 0)
				raft_as_follower (_self, _self->m_term, RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER);
		}

		//
		// Вычищаем список рассылки, он больше не нужен
		//
		iproto_mbox_release (&mbox);
	}

	//
	// Запись подтверждена кворумом
	//
	return (quorum <= votes);
}

/**
 * @brief Подтвердить или отменить запись на лидере
 */
static bool
raft_log_entry_commit (Raft* _self, struct log_entry* _le)
{
	assert (_self && _self->m_commited && !TAILQ_EMPTY (&_self->m_log));
	assert (_le && ((_le->flags&LOG_ENTRY_FLAG_DUMMY) == 0));

	//
	// Если запись удалось сохранить на заданном минимальном числе инстансов
	//
	if (raft_log_entry_submit (_self, _le))
	{
		//
		// Пишем в журнал специальную запись с подтверждением коммита. Нам
		// необходимо писать такую запись, так как на лидере коммит подтверждается
		// кворумом и только лидер знает собрал он его или нет и нужно этот факт
		// где-то записать, чтобы затем при рестарте корректно восстановить
		// своё состояние
		//
		int r = raft_wlog_commit (_self, _le);

		//
		// Если всё успешно сохранилось
		//
		if (r > 0)
		{
			//
			// Подтверждаем все записи до текущей включительно
			//
			// Здесь будут вызваны все предыдущие записи, ожидающие кворума, с их
			// прерыванием (соответственно они пойдут по следующей ветке условия).
			// При этом в raft_log_commit_to такие записи к моменту вызова ожидающих
			// нитей будут помечены как закоммиченные
			//
			raft_log_commit_to (_self, _le->ssn);

			//
			// Всё должно быть закоммичено до текущей записи включительно
			//
			assert (_le == _self->m_commited);
			return true;
		}

		//
		// Если возникла проблема с журналом, то переходим в режим нормального
		// фолловера в том же выборном цикле. Будем постоянно ругаться в лог и
		// отказывать всем и во всём пока проблему с диском не устранят
		//
		// Здесь лог можно не обрезать, так как в режиме фолловера он будет обрезан
		// при приходе записи от нового лидера
		//
		if (r == 0)
		{
			say_error ("%s: can't save data to wlog, fallback into follower mode", __func__);
			raft_as_follower (_self, _self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);
			return false;
		}
	}

	//
	// Одна из следующих записей собрала кворум и соответственно, нас прервала
	// процедура подтверждения записей (raft_log_commit_to). В этом случае себя
	// мы тоже подтверждаем, так как все записи перед подтверждённой тоже должны
	// быть подтверждены (пусть даже они сами ещё не собрали кворум - это уже не
	// важно), а мы можем оставаться лидером, так как пусть и с периодическими
	// проблемами, но кворум собираем. Такое теоретически может происходить из-за
	// того, что ответы от фолловеров не обязаны приходить строго в порядке их
	// отправки
	//
	if (_le->ssn <= _self->m_commited->ssn)
	{
		assert ((_le->flags&LOG_ENTRY_FLAG_PERSIST) != 0);
		say_warn ("%s: commit entry with ssn:%"PRIu64" by followed entry with ssn:%"PRIu64, __func__,
				  _le->ssn, _self->m_commited->ssn);
		return true;
	}

	//
	// Запись не собрала кворум и её не сбросила с ожидания в результате
	// подтверждения одна из следующих записей. Поскольку в этом случае мы
	// возвращаем вызывающему коду отказ, по которому он откатит изменения
	// объекта состояния, то придётся лог обрезать вместе с данной записью.
	// Новые записи должны создаваться в продолжение тех записей, которые
	// были успешно применены к состоянию шарда, иначе получится месиво из
	// записей, которые были и не были применены к состоянию шарда
	//
	raft_log_truncate_to (_self, _le->ssn);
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
	// Ждём дополнительные голоса, если конечно есть шанс их дождаться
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
 * @brief Нить сброса контрольной суммы в журнал
 */
static void
raft_run_crc_submit (va_list _ap)
{
	Raft* self      = va_arg (_ap, Raft*);
	u64 scn         = va_arg (_ap, u64);
	u32 run_crc_val = va_arg (_ap, u32);
	u32 run_crc_mod = va_arg (_ap, u32);

	assert (self);
	assert (self->m_role == SHARD_ROLE_LEADER);
	assert (self->m_commited && self->m_executor && !TAILQ_EMPTY (&self->m_log));

	say_debug ("%s: shard:%"PRIu16" started", __func__, self->m_id);

	//
	// Контрольная сумма сбрасывается не чаще заданного в конфигурации
	// периода времени и заданного количества записей
	//
	if (cfg.run_crc_delay <= (ev_now () - self->m_run_crc_submit_ts))
	{
		//
		// Захватываем разделяемую блокировку шарда для согласования
		// с остальными операциями над шардом
		//
		rlock (rcvr_lock (self->m_id));

		//
		// Буфер для создания записи о конрольной сумме в журнале
		//
		struct tbuf buf = TBUF (NULL, 0, fiber->pool);

		//
		// Сразу резервируем нужный объём памяти, чтобы лишний раз её
		// не перераспределять
		//
		tbuf_ensure (&buf, sizeof (scn) + sizeof (run_crc_val) + sizeof (run_crc_mod));

		//
		// Добавляем в буфер текущий @a scn шарда (до него просчитана
		// контрольная сумма)
		//
		tbuf_append (&buf, &scn, sizeof (scn));

		//
		// Добавляем в запись накопленную контрольную сумму
		//
		tbuf_append (&buf, &run_crc_val, sizeof (run_crc_val));

		//
		// Добавляем алгоритм расчёта контрольной суммы
		//
		tbuf_append (&buf, &run_crc_mod, sizeof (run_crc_mod));

		//
		// Сохраняем данные в шарде
		//
		if ([self submit:run_crc|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
			say_error ("%s: can't submit run_crc to shard:%"PRIu16, __func__, self->m_id);
		//
		// Запоминаем время сабмита контрольной суммы
		//
		self->m_run_crc_submit_ts = ev_now ();

		//
		// Освобождаем разделяемую блокировку
		//
		runlock (rcvr_lock (self->m_id));
	}

	say_debug ("%s: shard:%"PRIu16" stopped", __func__, self->m_id);
}

/**
 * @brief Отдельная нить, реализующая наблюдение за активностью лидера и организующая
 *        перевыборы в случае её длительного отсутствия
 *
 * Данная нить может работать и в режиме POR, если запрошена принудительная смена лидера
 * на данный инстанс.
 */
static void
raft_check_leader (va_list _ap)
{
	Raft* self = va_arg (_ap, Raft*);
	assert (self);
	assert (self->m_check_leader != fiber);
	assert (self->m_role == SHARD_ROLE_FOLLOWER);

	say_debug ("%s: shard:%"PRIu16" started", __func__, self->m_id);

	//
	// Захватываем собственную ссылку на шард, чтобы его не удалили пока нить не
	// завершится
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
		// Поскольку при вычислении deadline используется фактор случайности, то в случае
		// отсутствия подтверждения полномочий от лидера фолловеры будут вступать в выборную
		// гонку в случайном порядке и таким образом увеличивается скорость перевыборов, так
		// как высока вероятность, что первый вступивший в гонку и выиграет выборы, поскольку
		// все остальные просто его поддержат (или не поддержат, но будут принуждены к смене
		// лидера если данный инстанс поддержит большинство инстансов)
		//
		if (ev_now () < self->m_deadline)
		{
			//
			// Ждём пока не истечёт заданное время или ожидание не будет прервано явно
			// с помощью resume (..., NULL). Если нас явно запросили о завершении, то
			// прерываем цикл
			//
			if (fiber_sleep (self->m_deadline - ev_now ()) < 0)
				break;
		}

		//
		// Если лидер подтвердил свои полномочия, то снова уходим на ожидание
		//
		if (ev_now () < self->m_deadline)
			continue;

		//
		// Данная секция критическая, её надо выполнять в режиме исключительной блокировки
		// шарда от параллельных запросов иначе можем получить месиво в логе
		//
		wlock (rcvr_lock (self->m_id));

		//
		// Если лидер не подтвердил свои полномочия в заданный срок, то переходим в режим
		// кандидата в лидеры в следующем выборном цикле и переходим к перевыборам
		//
		// FIXME: что будет, если лидер вылетит, один из фолловеров станет кандидатом
		//        и увеличит свой терм, но опросить все фолловеры не успеет, так как
		//        стартанёт предыдущий лидер и разошлёт всем фолловерам новые записи с
		//        подтверждением. После этого данный кандидат опять вернётся в режим
		//        фолловера, но уже в новом цикле. Лидер к нему стукнется и перейдёт
		//        в режим фолловера в новом цикле, однако при попытке закачать данные
		//        выяснится, что он этого сделать не может, так как логи разошлись
		//
		say_info ("%s: now I am candidate to leader for shard:%"PRIu16, __func__, self->m_id);
		raft_as_candidate (self, self->m_term + 1);

		//
		// В новом выборном цикле голосуем сами за себя
		//
		self->m_voted_for = cfg_hostname_id ();
		//
		// Сохранение выбора в журнале нужно, чтобы при перезагрузке в процессе
		// перевыборов голос данного инстанса для данного выборного цикла не
		// менялся
		//
		// Если сохранение не удалось, то переходим в режим нормального фолловера.
		// Будем постоянно ругаться в лог и отказывать всем и во всём пока проблему
		// с диском не устранят. Работу данной нити завершаем
		//
		if (raft_wlog_vote (self, self->m_term, self->m_voted_for) != 1)
		{
			say_error ("%s: can't save data to wlog, fallback into follower mode", __func__);
			raft_as_follower (self, self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);
			wunlock (rcvr_lock (self->m_id));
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
		// Если необходимо, то запрашиваем дополнительные голоса у других инстансов шарда
		//
		if (votes < quorum)
		{
			votes = raft_request_votes (self, votes, quorum);

			//
			// В raft_request_vote мы повиснем на ожидании события. При прерывании даного
			// ожидания данная нить должна завершиться безусловно ничего больше не меняя
			//
			if (self->m_check_leader != fiber)
			{
				wunlock (rcvr_lock (self->m_id));
				break;
			}
		}

		//
		// Если число голосов недостаточно, то становимся обычным фолловером и ждём
		// прихода сообщений от нового лидера. Поскольку при переходе в режим фолловера
		// мы обновляем deadline, то автоматически переходим в конец очереди на лидерство
		//
		if (votes < quorum)
		{
			say_info ("%s: quorum for shard:%"PRIu16" is not reached v/q:%"PRIu8"/%"PRIu8", fallback into follower mode",
					  __func__, self->m_id, votes, quorum);
			raft_as_follower (self, self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);
			wunlock (rcvr_lock (self->m_id));
			break;
		}

		//
		// За нас проголосовало большинство фолловеров шарда
		//
		say_info ("%s: vote quorum for shard:%"PRIu16" reached v/q:%"PRIu8"/%"PRIu8, __func__, self->m_id, votes, quorum);

		//
		// Здесь надо предварительно получить кворум и закоммитить те записи, что у нас
		// остались в логе неподтверждёнными от предыдущего лидера, так как он их мог у
		// себя уже подтвердить, только до нас это не дошло и он после рестарта не
		// сможет корректно загрузить себе нашу конфигурацию и включиться в шард в
		// режиме фолловера. Если же он не получил кворум на данные записи, то он их
		// с нас загрузит и подтвердит на общих основаниях
		//
		for (struct log_entry* le = TAILQ_NEXT (self->m_commited, link); le; le = TAILQ_NEXT (le, link))
		{
			//
			// Получаем кворум на данную запись в логе. Если кворум получить не удалось,
			// то прерываем процедуру распространения лога и переходим в режим обычного
			// фолловера
			//
			if (!raft_log_entry_submit (self, le))
				break;

			//
			// Если кворум на запись получен, то пишем в журнал специальную запись с
			// подтверждением коммита. Нам необходимо писать такую запись, так как на
			// лидере коммит подтверждается кворумом и только лидер знает собрал он его
			// или нет и нужно этот факт где-то записать, чтобы затем при рестарте
			// корректно восстановить своё состояние
			//
			int r = raft_wlog_commit (self, le);

			//
			// Если возникла проблема записи на диск или нас прервали
			//
			if (r <= 0)
			{
				//
				// Если возникла проблема с журналом, то переходим в режим нормального
				// фолловера в том же выборном цикле. Будем постоянно ругаться в лог и
				// отказывать всем и во всём пока проблему с диском не устранят
				//
				// Здесь лог можно не обрезать, так как в режиме фолловера он будет обрезан
				// при приходе записи от нового лидера
				//
				if (r == 0)
					say_error ("%s: can't save data to wlog, fallback into follower mode", __func__);

				//
				// При проблемах с журналом или если нас прервали, то запись в любом
				// случае не подтверждаем
				//
				break;
			}

			//
			// Подтверждаем все записи до текущей включительно
			//
			raft_log_commit_to (self, le->ssn);

			//
			// Всё должно быть закоммичено до текущей записи включительно
			//
			assert (le == self->m_commited);
		}

		//
		// Если не все записи лога подтверждены, то переходим обратно в режим фолловера
		//
		if (self->m_commited != TAILQ_LAST (&self->m_log, log_tailq))
		{
			say_info ("%s: can't commit log for shard:%"PRIu16", fallback into follower mode", __func__, self->m_id);
			raft_as_follower (self, self->m_term, RAFT_AS_FOLLOWER_RESTART_ALL);
			wunlock (rcvr_lock (self->m_id));
			break;
		}

		//
		// Всё, наш лог согласован с большинством фолловеров и мы можем переходить
		// к конструированию и рассылке новой конфигурации
		//
		say_info ("%s: log for shard:%"PRIu16" is commited, try to distribute new configuration", __func__, self->m_id);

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
		// применилась на всех фолловерах и на данном инстансе тоже, или при ошибке мы
		// перешли в режим фолловера, поэтому здесь нам нужно просто завершиться в
		// любом случае
		//
		// @note Сабмитить конфигурацию надо в универсальном формате, поэтому перед
		//       передачей в метод преобразуем внутренний формат в универсальный
		//
		[self submit_sop:sop_dup (sop, 0, fiber->pool)];
		wunlock (rcvr_lock (self->m_id));
		break;
	}

	//
	// Остановка процедуры
	//
	// Чистка памяти будет выполнена автоматически при выходе из функции
	//
	// Сбрасываем указатель на нить только если она указывает на эту нить (при
	// перезапуске нити слежения за лидером в случае перехода в режим фолловера
	// эта переменная будет указывать уже на другую нить или будет уже равна nil)
	//
	if (self->m_check_leader == fiber)
		self->m_check_leader = nil;

	say_debug ("%s: shard:%"PRIu16" done", __func__, self->m_id);

	//
	// Освобождаем свою ссылку на шард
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
	assert (!self->m_load_from);

	//
	// Инстанс, с которого надо начинать грузиться. Это можем быть и мы. В этом
	// случае просто переводим шард из состояния в состояние, чтобы он мог
	// отреагировать на завершение загрузки
	//
	// Особенно это важно при старте шарда, при котором ещё ничего не настроено
	// и нужно эту настройку запустить
	//
	u8 peer = (u8)va_arg (_ap, int);
	assert (peer > 0);

	//
	// Проверка и настройка состояния шарда
	//
	// Загрузка может выполняться и для "болванки" шарда, если его только что
	// создали по приходу UDP-сообщения от лидера, поэтому не блокируем работу
	// функции при отсутствии объекта состояния
	//
	if (self->m_executor)
	{
		//
		// Текущее состояние шарда не может быть невалидным. За это отвечает
		// вызывающий код
		//
		i8 state = [self->m_executor state];
		if ((state == SHARD_STATE_INVALID_D) || (state == SHARD_STATE_INVALID_RUN_CRC_D) || (state == SHARD_STATE_INVALID_WLOG_MISMATCH_D))
			return;

		//
		// Устанавливаем шард в состояние начала длительной операции с шардом,
		// если он находится в валидном состоянии. Здесь будут остановлены все
		// нити работы с шардом, включая загрузчик даных в режиме POR и предыдущую
		// нить загрузки данных, если она была запущена
		//
		if (state == SHARD_STATE_VALID_D)
			raft_apply (self, 0, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INITIAL), &SHARD_STATE_INITIAL);
	}

	//
	// Захватываем свою ссылку на шард, чтобы его не удалили, пока данная нить не
	// завершится
	//
	[self retain];

	//
	// Начинаем работу нити загрузки
	//
	self->m_load_from = fiber;

	//
	// Время между попытками повторить загрузку данных при переходе загрузчика в
	// состояние RETRY_LATER
	//
	ev_tstamp retry_later_delay = 0.1;

	//
	// Начинаем загрузку с заданного инстанса и продолжаем пока он валиден и это не
	// мы (с себя загружаться, очевидно, нет смысла) или пока нас не прервали
	//
	while ((self->m_load_from == fiber) && (peer != cfg_hostname_id ()))
	{
		//
		// Параметры соединения с feeder'ом инстанса
		//
		const struct sockaddr_in* feeder = peer_addr (cfg_peer_name (peer), PORT_FEEDER);
		if (!feeder)
		{
			say_error ("%s: can't resolve peer with id %"PRIu8" and name '%s' for shard:%"PRIu16, __func__,
					   peer, cfg_peer_name (peer), self->m_id);
			break;
		}

		//
		// Если загрузчика нет, то создаём его, иначе мы пришли сюда после ожидания на
		// RETRY_LATER
		//
		if (!self->m_reader)
		{
			//
			// Если данный шард ещё не имеет состояния вообще, то грузим начиная с самого
			// свежего снапшота, иначе - с последнего "закоммиченного" состояния
			//
			self->m_reader_peer = *feeder;
			if ([self scn] == 0)
				self->m_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:self->m_id ssn:0 peer:feeder ver:3];
			else
				self->m_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:[self scn] shard:self->m_id peer:feeder ver:3];
		}

		//
		// Если в процессе загрузки данных с лидера возникло прервание по таймауту,
		// ощибке или от другой нити
		//
		if (![self->m_reader load:self timeout:cfg.wal_feeder_write_timeout])
		{
			//
			// Состояние RETRY_LATER обрабатываем отдельно, так как оно может быть
			// связано с тем, что инстанс, с которого мы пытаемся загрузиться,
			// временно не доступен или возникли какие-то врЕменные проблемы с
			// настройкой параметров сокетов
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
			// Переводим шард в невалидное состояние если он уже не находится в одном
			// из них и завершаем загрузку данных
			//
			say_error ("shard[%"PRIu16"]: abort loading with state:%"PRIu16, self->m_id, [self->m_reader state]);
			i8 state = [self->m_executor state];
			if ((state != SHARD_STATE_INVALID_D) && (state != SHARD_STATE_INVALID_RUN_CRC_D) && (state != SHARD_STATE_INVALID_WLOG_MISMATCH_D))
				raft_apply (self, 0, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_INVALID), &SHARD_STATE_INVALID);
			break;
		}

		//
		// Снова восстанавливаем время между попытками на RETRY_LATER
		//
		retry_later_delay = 0.1;

		//
		// Удаляем загрузчик, он больше не нужен. Используем общий метод поскольку
		// повторная остановка уже остановленного загрузчика ни на что не повлияет,
		// а остальное - то, что здесь и нужно
		//
		raft_reader_restart (self, NULL);

		//
		// Если после загрузки лидером конфигурации оказался тот инстанс, с которого
		// мы только что грузились, то завершаем загрузку
		//
		if (peer == self->m_peers[0])
			break;

		//
		// ... иначе продолжаем загрузку с нового лидера конфигурации, возможно у него
		// есть какие-то дополнительные данные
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
	// Здесь должна выполниться финальная настройка шарда и он должен перейти в рабочее
	// состояние, поэтому здесь явно в него шард не переводим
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
	assert (_mhd->peer != cfg_hostname_id ());

	//
	// Если данный шард ещё не обработал команду создания шарда и смену
	// режима его работы, загрузив их через feeder, то ему бесполезно
	// слать запросы через RAFT
	//
	if (!_self->m_commited || !_self->m_executor || TAILQ_EMPTY (&_self->m_log))
		return SHARD_STATE_RETRY_LATER_D;

	//
	// Если мы не находимся в рабочем состоянии, то передаём своё состояние
	// запросившему, чтобы он мог на него отреагировать
	//
	i8 state = [_self->m_executor state];
	assert (state <= SHARD_STATE_VALID_D);
	if (state != SHARD_STATE_VALID_D)
		return state;

	//
	// Проверяем заголовок сообщения
	//
	if (!raft_msg_header_is_valid (_mhd))
		return SHARD_STATE_RETRY_LATER_D;

	//
	// Не должно быть двух лидеров в одном и том же выборном цикле (или
	// лидера и кандидата)
	//
	if ((_self->m_term == _mhd->term) && (_self->m_role == SHARD_ROLE_LEADER))
		return SHARD_STATE_RETRY_LATER_D;

	//
	// Если запрос пришёл от лидера из прошлого, то предлагаем ему подойти
	// попозже, когда разберётся с тем, в каком времени он находится
	//
	if (_mhd->term < _self->m_term)
		return SHARD_STATE_RETRY_LATER_D;

	//
	// Если конфигурации лидера и наша не совпадают, то даём отлуп, пока админы
	// не поправят ситуацию
	//
	if (_mhd->cfg_peers_crc != cfg_peers_crc ())
	{
		say_warn ("%s: ignore request from leader with incompatible cfg.peer configuration", __func__);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Мы получили RAFT-запрос, когда у нас режим работы вообще не предполагает
	// соединение с кем-то в рамках шарда
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
	{
		say_warn ("%s: ignore request from leader in non normal mode", __func__);
		return SHARD_STATE_RETRY_LATER_D;
	}

	//
	// Всё нормально, запрос можно принимать и работать
	//
	// Принимаем RAFT-запросы даже в режиме POR-синхронизации, так как POR-лидеру
	// может потребоваться принудительно запросить нашу синхронизацию со своим
	// логом (например при принудительной смене лидера шарда, чтобы мы закачали
	// с него новую конфигурацию)
	//
	return SHARD_STATE_VALID_D;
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
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// Обновляем время до следующего выборного цикла, чтобы у нас не сработал
		// таймаут ожидания подтверждений полномочий от лидера. Мы в данных перевыборах
		// так или иначе поучаствуем, но уже не в роли кандидата
		//
		raft_deadline_update (self);

		//
		// Если это повторный запрос на голосование в том же выборном сроке и ранее мы
		// уже проголосовали, то наш выбор не меняется
		//
		if ((self->m_term == msg->header.term) && (self->m_voted_for == msg->header.peer))
		{
			state = 1;
		}
		//
		// Если пришёл запрос на голосование от кандидата с тем же или большим выборным
		// сроком
		//
		// С учётом того, что state == SHARD_STATE_VALID == 0, то в случае, если наш
		// мы находимся в более позднем выборном цикле, то мы за кандадита не голосуем
		//
		else if (self->m_term <= msg->header.term)
		{
			//
			// Последняя запись в нашем логе (не важно, закоммиченная или нет)
			//
			struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_tailq);

			//
			// Проверяем, что кандидат, запросивший голосование, является лучшим лидером
			// чем мы сами
			//
			// <citate page = 8>
			// Raft determines which of two logs is more up-to-date by comparing the index
			// and term of the last entries in the logs. If the logs have last entries with
			// different terms, then the log with the later term is more up-to-date. If the
			// logs end with the same term, then whichever log is longer is more up-to-date
			// </citate>
			//
			// <= при сравнении потому, что из двух равных выигрывает тот, кто первый
			// запросил голосование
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
				if (raft_wlog_vote (self, msg->header.term, msg->header.peer) == 1)
				{
					self->m_term      = msg->header.term;
					self->m_voted_for = msg->header.peer;
					state = 1;
				}

				//
				// В любом случае мы становимся фолловером в новом (если всё ок) или
				// прежнем (при сбое) выборном цикле без подключений но с нитью слежения
				// за лидером. В режиме POR мы при этом останемся без связи, что в прочем
				// нормально, так как со старого лидера мы данные уже не скачаем (его нет,
				// иначе не запустилось бы голосование), а новый нам сам пришлёт данные.
				// Ну или админы запустят на каком-то из фолловеров процедуру голосования
				// принудительно и он уже сам всех растормозит
				//
				raft_as_follower (self, self->m_term, RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER);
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
 * Поскольку периодически лидер рассылает APPEND сообщения с nop, которые так же пишутся
 * в журнал и выстраиваются в лог, то выдумывать специальные keepalive сообщения не требуется.
 *
 * Разрешаем присылать данное сообщение любому лидеру, в том числе и работающему в режиме
 * POR для того, чтобы он мог принудительно синронизировать свой лог с нашим.
 */
static void
raft_append_cb (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft*            self = raft_getSelf (_msg);
	struct raft_msg_append* msg  = MSG_CAST (struct raft_msg_append, _msg);

	//
	// FIXME: отладочный вывод. Для удаления
	//
	say_debug ("%s: from %s", __func__, cfg_peer_name (msg->header.peer));

	//
	// Проверяем запрос на соответствие нашему состоянию
	//
	i8 state = raft_check_request (self, &msg->header);
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// В любом случае считаем, то мы получили сообщение от правильного лидера
		// и обновляем предельное время ожидания подтверждения его полномочий
		//
		raft_deadline_update (self);

		//
		// Раз мы приняли запрос на добавление данных, то переходим в выборный
		// строк лидера без соединений, но с запущенной нитью слежения за
		// лидером, на случай, если он отвалится не успев прислать конфигурацию,
		// которая позволит нам перейти в нормальный режим работы фолловера
		//
		// Новая конфигурация где-то обязательно должна быть, раз выборный срок
		// сменился
		//
		// FIXME: а что если придёт запрос от лидера с несовместимым логом?
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER);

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
 * в режиме POR для того, чтобы он мог нас попросить синронизировать свой лог с
 * его логом.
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
	if (state == SHARD_STATE_VALID_D)
	{
		//
		// Считаем, то мы получили сообщение от правильного лидера, обновляем время
		// ожидания подтверждения его полномочий в следующий раз
		//
		raft_deadline_update (self);

		//
		// Раз мы приняли запрос на загрузку данных, то переходим в выборный строк
		// лидера без соединений, но с запущенной нитью слежения за лидером, на
		// случай, если он отвалится не успев прислать конфигурацию, которая позволит
		// нам перейти в нормальный режим работы фолловера
		//
		// Новая конфигурация где-то обязательно должна быть, раз выборный срок
		// сменился
		//
		if (self->m_term < msg->header.term)
			raft_as_follower (self, msg->header.term, RAFT_AS_FOLLOWER_RESTART_CHECK_LEADER);

		//
		// Запускаем нить синхронизации для синхронизации с тем инстансом, который
		// прислал запрос
		//
		if (!self->m_load_from)
			fiber_create ("raft/load_from", raft_load_from, self, (int)msg->header.peer);
	}

	//
	// Возвращаем статус, но здесь по сути без разницы, что возвращать, так как ответ
	// игнорируется. Наша задача просто вернуть какой-либо ответ, чтобы лидер как можно
	// быстрее продолжил обработку запросов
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
	{
		say_error ("%s: peer count of sop:%i exceeded limit: %i", __func__, _self->m_peers_count, MAX_SHARD_PEERS);
		exit (0);
	}

	//
	// Инициализируем список инстансов. Здесь не обязательно все инстансы будут
	// соответствовать локальной конфигурации. Итоговая проверка на валидность
	// конфигурации по конфигурации инстанса будет выполнена позже, при переводе
	// шарда в финальное состояние
	//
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
	{
		say_error ("%s: can't find module '%s' or module doesn't define create function", __func__, sop_module (_sop));
		exit (0);
	}

	//
	// Создаём объект управления внутренним состоянием шарда
	//
	_self->m_executor = m->create (_self);
	assert ([_self->m_executor state] == SHARD_STATE_INITIAL_D);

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
	// Ни одной записи ещё не было закоммичено
	//
	m_commit_ts = 0;

	//
	// Соответственно и не лагало
	//
	m_commit_lag = 0;

	//
	// Контрольные суммы шарда пустые
	//
	m_run_crc = 0;
	memset (&m_run_crc_log, 0, sizeof (m_run_crc_log));
	m_run_crc_submit_ts = 0;
	m_submit_count = 0;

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
	// Число неуспешных сабмитов после последнего успешного изначально
	// всегда 0
	//
	m_last_unsuccess_submit_count = 0;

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
	memset (&m_reader_peer, 0, sizeof (m_reader_peer));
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
	for (int i = 0; i < nelem (m_cpeers); ++i)
		assert (!m_cpeers[i]);
#endif
	assert (!m_snap);
	assert (!m_reader);
#ifndef NDEBUG
	for (int i = 0; i < nelem (m_catchup); ++i)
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
	// Обновляем время ожидания подтверждения полномочий лидера. Может оказаться
	// существенным при смене режима синхронизации с POR на RAFT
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
				case SHARD_STATE_INVALID_D:
				case SHARD_STATE_INVALID_RUN_CRC_D:
				case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
					return NULL;

				//
				// Состояние ожидания данных из локального журнала (мы должны были
				// ранее получить запись shard_final)
				//
				case SHARD_STATE_LOCAL_WLOG_D:
					assert (_source == SHARD_ROW_LOCAL);
					break;

				//
				// Состояние ожидания данных из журнала другого инстанса (мы должны были
				// ранее получить запись shard_final)
				//
				case SHARD_STATE_REMOTE_WLOG_D:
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
	// Это единственная запись из журнала, которая является самоподтверждаемой и не
	// проходит через внутренний лог, так как она его собственно создаёт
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
		// только для записи о начальном создании шарда, которая пишется в
		// журнал. Команда создания шарда из снапшота в пересчёте котрольной
		// суммы не участвует, она её инициализирует явно)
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
			case SHARD_STATE_INVALID_D:
			case SHARD_STATE_INVALID_RUN_CRC_D:
			case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
				return NULL;

			//
			// Во всех остальных случаях считаем, что шард удалось создать
			//
			default:
				break;
		}

		//
		// Если это запись о начальном создании шарда из журнала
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
		case SHARD_STATE_INVALID_D:
		case SHARD_STATE_INVALID_RUN_CRC_D:
		case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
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
		assert (((state == SHARD_STATE_LOCAL_SNAP_D) && (_source == SHARD_ROW_LOCAL)) ||
				((state == SHARD_STATE_REMOTE_SNAP_D) && (_source == SHARD_ROW_REMOTE)));
		assert (m_commited && (m_commited->flags&LOG_ENTRY_FLAG_DUMMY) && (m_commited->scn == _row->scn));
		assert (m_executor && !TAILQ_EMPTY (&m_log));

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
		assert (((state == SHARD_STATE_LOCAL_SNAP_D) && (_source == SHARD_ROW_LOCAL)) ||
				((state == SHARD_STATE_REMOTE_SNAP_D) && (_source == SHARD_ROW_REMOTE)));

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
	switch (state)
	{
		case SHARD_STATE_INITIAL_D:
		case SHARD_STATE_VALID_D:
		case SHARD_STATE_LOCAL_WLOG_D:
			break;

		case SHARD_STATE_REMOTE_WLOG_D:
			assert (_source == SHARD_ROW_REMOTE);
			break;

		default:
			//
			// Невалидных состояний здесь быть не может, проверено выше
			//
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
		if (state != SHARD_STATE_VALID_D)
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
	if ((state == SHARD_STATE_LOCAL_WLOG_D) && (_source == SHARD_ROW_REMOTE))
		raft_apply (self, flags, 0, shard_state|TAG_SYS, sizeof (SHARD_STATE_REMOTE_WLOG), &SHARD_STATE_REMOTE_WLOG);

	//
	// Обрабатываем запись о голосовании
	//
	if (_row->tag == (shard_vote|TAG_WLOG))
	{
		//
		// Применяем запись о голосовании к шарду только для тех голосований,
		// которые до этого были сохранены локально. Голосования, полученные
		// с других инстансов, полностью игнорируем
		//
		if (_source == SHARD_ROW_LOCAL)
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
		// Применяем запись о коммите к шарду только для тех коммитов, которые до
		// этого были сохранены локально. Коммиты, полученные с других инстансов,
		// полностью игнорируем
		//
		if (_source == SHARD_ROW_LOCAL)
			raft_apply (self, flags, _row->ssn, _row->tag, _row->len, _row->data);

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
		const struct tnt_module* m = [m_executor module];
		assert (m);

		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		print_row (&out, _row, &m);
		say_error ("failed row: %.*s\n", tbuf_len (&out), (char*)out.ptr);

		//
		// Здесь не надо переходить в невалидное состояние, это было сделано
		// в raft_append при обнаружении ошибки
		//
		return NULL;
	}

	//
	// Если новая запись имеет больший выборный цикл, то переходим в выборный
	// цикл записи
	//
	if (m_term < term)
	{
		m_term      = term;
		m_voted_for = 0;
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
					  m_run_crc, _peers_crc, [m_executor module]->name, m_peers_count, m_peers, fiber->pool);
}

-(int)
availability
{
	//
	// Пока нет никакого лога невозможно определить статус доступности
	//
	if (!m_commited || !m_executor || TAILQ_EMPTY (&m_log))
		return SHARD_AVAILABILITY_UDEFINED;

	//
	// Последняя запись в логе
	//
	struct log_entry* last_le = TAILQ_LAST (&m_log, log_tailq);

	//
	// Если шард только что был загружен из снапшота, то его согласованность
	// определить невозможно
	//
	if ((last_le->flags&LOG_ENTRY_FLAG_DUMMY) != 0)
		return SHARD_AVAILABILITY_UDEFINED;

	//
	// Для лидера
	//
	if (m_role == SHARD_ROLE_LEADER)
	{
		//
		// Если последние сабмиты были неудачными, то мы не можем определить,
		// согласовано ли состояние лидера с кворумом фолловеров или нет
		//
		if (m_last_unsuccess_submit_count > 0)
			return SHARD_AVAILABILITY_UDEFINED;

		//
		// Если все записи лидера успешно распространены на кворум фолловеров
		//
		if (m_commited->ssn == last_le->ssn)
		{
			//
			// Если последней записью лидера является nop|TAG_WLOG такой, что его @a scn
			// на единицу меньше его же @a ssn, то состояние кворума фолловеров полностью
			// соответствует состоянию лидера
			//
			// Это не означает, что состояние всех фолловеров соответствует состоянию лидера,
			// это означает лишь, что лидер сделал всё возможное, чтобы соответствовало,
			// остальное зависит от самих фолловеров (особенно в режиме синхронизации POR)
			//
			if ((last_le->tag == (nop|TAG_WLOG)) && ((last_le->scn + 1) == last_le->ssn))
				return SHARD_AVAILABILITY_YES;

			//
			// Иначе состояние фолловеров гарантировано отстаёт от состояния лидера в любом
			// режиме синхронизации и его необходимо подтянуть сгенерировав nop|TAG_WLOG
			//
			return SHARD_AVAILABILITY_NO;
		}

		//
		// Если неуспешных сабмитов нет, но ещё не все сабмиты завершились, то мы
		// не можем определить согласовано состояние лидера с фолловерами или нет
		// и подтверждающие nop|TAG_WLOG генерировать бесполезно, нужно подождать
		//
		return SHARD_AVAILABILITY_UDEFINED;
	}

	//
	// Для фолловера
	//
	if (m_role == SHARD_ROLE_FOLLOWER)
	{
		//
		// Если последней записью лога является nop|TAG_WLOG и все записи до неё
		// закоммичены, то состояние фолловера согласовано с состоянием лидера
		//
		if ((m_commited->ssn == last_le->scn) && ((last_le->scn + 1) == last_le->ssn) && (last_le->tag == (nop|TAG_WLOG)))
			return SHARD_AVAILABILITY_YES;

		//
		// В режиме local hot standby, если мы подключены непосредственно к лидеру,
		// то проверяем доступность аналогично нему (специально режим не проверяем,
		// так как нам достаточно совпадения ssn, чего для чистого фолловера быть
		// не может). В режиме remote hot standby проверка выполняется по первому
		// варианту
		//
		if (m_commited->ssn == last_le->ssn)
		{
			//
			// Если последней записью лидера является nop|TAG_WLOG такой, что его @a scn
			// на единицу меньше его же @a ssn, то состояние кворума фолловеров полностью
			// соответствует состоянию лидера
			//
			// Это не означает, что состояние всех фолловеров соответствует состоянию лидера,
			// это означает лишь, что лидер сделал всё возможное, чтобы соответствовало,
			// остальное зависит от самих фолловеров (особенно в режиме синхронизации POR)
			//
			if ((last_le->tag == (nop|TAG_WLOG)) && ((last_le->scn + 1) == last_le->ssn))
				return SHARD_AVAILABILITY_YES;

			//
			// Иначе состояние фолловеров гарантировано отстаёт от состояния лидера в любом
			// режиме синхронизации и его необходимо подтянуть сгенерировав nop|TAG_WLOG
			//
			return SHARD_AVAILABILITY_NO;
		}

		//
		// Иначе фолловер гарантировано не согласован с лидером
		//
		return SHARD_AVAILABILITY_NO;
	}

	//
	// Согласованность кандидата никогда неизвестна, это переходное состояние
	//
	return SHARD_AVAILABILITY_UDEFINED;
}

-(u64)
submit:(u16)_tag len:(u32)_len data:(const void*)_data
{
	assert ((_tag&TAG_TYPE_MASK) != TAG_SYS);
	assert ((((_tag&TAG_TYPE_MASK) == TAG_WLOG) && rcvr_wlog ()) || (((_tag&TAG_TYPE_MASK) == TAG_SNAP) && m_snap));
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));

	//
	// Если шард находится в нестабильном состоянии, то сабмитить в него
	// нельзя ни в журнал ни в снапшот
	//
	assert ([m_executor state] == SHARD_STATE_VALID_D);

	//
	// Если это запись в журнале
	//
	if ((_tag&TAG_TYPE_MASK) == TAG_WLOG)
	{
		//
		// Сабмитить записи в журнал может только лидер шарда
		//
		assert (m_role == SHARD_ROLE_LEADER);

		//
		// Последняя запись в логе
		//
		// Здесь это не обязательно закоммиченная запись. При обычных сабмитах мы
		// исходим из оптимистичного сценария, что вероятность подтверждения записей
		// гораздо выше, чем неподтверждения, поэтому выстраиваем засабмиченные записи
		// в цепочку, на которую попытаемся получить подтверждение целиком. Если
		// возникнет проблема при подтверждении какой-то записи, то откатывать будем
		// всю цепочку начиная от засбоившей. Это позволяет распараллелить обработку
		// запросов от пользователя даже на лидере и даже для модифицирующих запросов
		//
		// Так же в логе может висеть подтверждающий nop при передаче нам лидерских
		// полномочий, который сам не был закоммичен. Мы его закоммитим при получении
		// подтверждения от фолловеров вместе с новыми записями
		//
		struct log_entry* last_le = TAILQ_LAST (&self->m_log, log_tailq);

		//
		// Создаём новую запись в логе как продолжение предыдущей
		//
		// Флаг автоматического подтверждения не ставим, так как вызывающий код
		// сам отвечает за применение данной записи к состоянию шарда при её
		// подтверждении
		//
		struct log_entry* le = raft_log_entry_alloc (self, 0, m_commited->ssn, last_le->term, last_le->ssn + 1,
													 m_term, _tag, ev_now (), _len, _data);

		//
		// Отправляем запись на подтверждение. Если её подтвердить не удастся,
		// то она будет удалена из лога и памяти вместе со всеми следующими
		// записями лога и он останется в корректном для лидера состоянии
		//
		if (!raft_log_entry_commit (self, le))
		{
			++m_last_unsuccess_submit_count;
			return 0;
		}

		//
		// Пересчитываем контрольную сумму журнала. Здесь это необходимо, так
		// как raft_apply при сабмите записей на лидере не вызывается. Каждые
		// 32 сабмита в любой из шардов запускаем сброс контрольных сумм для
		// всех шардов
		//
		// FIXME: 32 сабмита не слишком часто и к тому же для всех шардов
		//        сразу?
		//
		raft_run_crc_update (self, le->ssn, _len, _data);
		if ((cfg.run_crc_count > 0) && (cfg.run_crc_delay > 0))
		{
			if (++m_submit_count%cfg.run_crc_count == 0)
			{
				fiber_create ("raft/run_crc_submit", raft_run_crc_submit, self, le->ssn, m_run_crc, (u32)0);
				m_submit_count = 0;
			}
		}

		m_last_unsuccess_submit_count = 0;
		return le->ssn;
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
submit_sop:(struct shard_op*)_sop
{
	assert (_sop && (_sop->peers_crc == 0));
	assert (m_commited && m_executor && !TAILQ_EMPTY (&m_log));

	//
	// Сабмитить конфигурацию может только лидер шарда или кандидат
	//
	// FIXME: здесь на одном из прогонов упало при вызове из raft_check_leader,
	//        надо разобраться почему
	//
	assert (m_role != SHARD_ROLE_FOLLOWER);

	//
	// Если шард не находится в рабочем состоянии, то сабмитить конфигурацию нельзя
	//
	assert ([self->m_executor state] == SHARD_STATE_VALID_D);

	//
	// Добавляем запись о конфигурации в "хвост" лога с установкой флага автоматического
	// применения
	//
	struct log_entry* last_le = TAILQ_LAST (&m_log, log_tailq);
	struct log_entry* sop_le = raft_log_entry_alloc (self, LOG_ENTRY_FLAG_AUTO_APPLY, m_commited->ssn, last_le->term,
													 last_le->ssn + 1, m_term, shard_alter|TAG_WLOG, ev_now (),
													 sop_size (_sop), _sop);
	//
	// Подтверждаем конфигурацию. Если получить подтверждение на конфигурацию не
	// удалось, то удаляем её из лога и остаёмся лидером (даже если здесь удалось
	// распространить конфигурацию на часть инстансов, то она на них всё равно не
	// примениться и будет удалена при подтверждении следующих записей). Если мы
	// были кандидатом, то становимся обычным фолловером, так как если для обычного
	// лидера невозможность засабмитить конфигурацию неприятна но не смертельна, то
	// для кандидата это фатально
	//
	if (!raft_log_entry_submit (self, sop_le))
	{
		say_error ("%s: can't submit new configuration to shard:%"PRIu16, __func__, m_id);
		raft_log_truncate_to (self, sop_le->ssn);
		if (m_role == SHARD_ROLE_CANDIDATE)
			raft_as_follower (self, m_term, RAFT_AS_FOLLOWER_RESTART_ALL);

		++m_last_unsuccess_submit_count;
		return 0;
	}
	m_last_unsuccess_submit_count = 0;

	//
	// Добавляем NOP запись в лог для гарантии применения записи о конфигурации
	// на фолловерах
	//
	last_le = TAILQ_LAST (&m_log, log_tailq);
	assert (last_le == sop_le);
	struct log_entry* nop_le = raft_log_entry_alloc (self, LOG_ENTRY_FLAG_AUTO_APPLY, last_le->ssn, last_le->term,
													 last_le->ssn + 1, m_term, nop|TAG_WLOG, ev_now (),
													 sizeof (NO_DATA), &NO_DATA);
	//
	// Подтверждаем NOP (здесь конфигурация будет применяться на фолловерах). Делаем
	// это по текушей конфигурации, а не по новой!
	//
	// PEER_ADD: добавленный инстанс нет смысла включать в кворум, так как у него
	//           данного шарда нет пока ему не придёт UDP-сообщение и он его себе
	//           не закачает
	//
	// PEER_REMOVE: удаляемый инстанс должен получить nop, чтобы зафиксировать у
	//              себя новую конфигурацию и понять, что он может данный шард
	//              у себя удалить
	//
	// SET_LEADER: число и состав инстансов не меняется, меняется только их порядок
	//
	// В случае смены лидера, поскольку мы не знаем удалось ли применить конфигурацию
	// на том инстансе, которому мы передали свои полномочия, то мы не можем оставаться
	// лидером. Так что переходим в режим фолловера без применения конфигурации. Если
	// что, новый лидер нам её пришлёт ну или мы снова поторгуемся за лидерские полномочия
	// в процессе перевыборов
	//
	// Конфигурацию нужно удалить из лога, так как если она останется в логе и мы
	// автоматически или по запросу вдруг перейдём в режим перевыборов и нам подтвердят
	// наши полномочия лидера, то при переходе в режим лидера она будет применена и мы
	// можем снова потерять роль лидера. Пусть лучше нам пришлёт эту конфигурацию обратно
	// новый лидер, если таковой образуется в результате её применения
	//
	if (!raft_log_entry_submit (self, nop_le))
	{
		say_error ("%s: can't apply new configuration to shard:%"PRIu16, __func__, m_id);
		raft_log_truncate_to (self, sop_le->ssn);
		raft_as_follower (self, m_term, RAFT_AS_FOLLOWER_RESTART_ALL);

		++m_last_unsuccess_submit_count;
		return 0;
	}
	m_last_unsuccess_submit_count = 0;

	//
	// Здесь конфигурация применена на большинстве инстансов шарда (при смене
	// лидера она не обязательно применена именно на нём, однако это уже не важно),
	// поэтому применяем новую конфигурацию локально (причём только конфигурацию,
	// а не подтверждающий nop, так как если мы потеряли лидерство, то только
	// новый лидер может его подтвердить). nop будет подтверждён последующими
	// операциями любого лидера
	//
	raft_log_commit_to (self, sop_le->ssn);

	//
	// Если при смене конфигурации потеряли лидерство, то всё, дальше уже не
	// наша забота, возвращаем @a ssn подтверждённой операции
	//
	if (m_role != SHARD_ROLE_LEADER)
		return sop_le->ssn;

	//
	// Если это не смена лидерства, то надо подтвердить nop у себя сохранив
	// соответствующую запись в журнале и закоммитив его (прерывание здесь
	// рассматриваем так же как ошибку, так как по идее его быть не должно).
	// commit пишем один на обе операции, этого достаточно для восстановления
	// лога при загрузке. Если операцию записать не удалось, то реагируем
	// стандартно переходом в режим фолловера. Все результаты отличные от
	// 1 считаем ошибкой, так как сдесь нас некому прервать с подтверждением
	// как в случае обычного сабмита, так как операция подтверждения конфигурации
	// должна запускаться с исключительной блокировкой шарда
	//
	if (raft_wlog_commit (self, nop_le) != 1)
	{
		say_error ("%s: can't submit commit:%"PRIu64" to shard:%"PRIu16" wlog, fallback into follower",
				   __func__, nop_le->ssn, m_id);
		raft_as_follower (self, m_term, RAFT_AS_FOLLOWER_RESTART_ALL);

		++m_last_unsuccess_submit_count;
		return 0;
	}
	m_last_unsuccess_submit_count = 0;

	//
	// Всё удалось, подтверждаем у себя итоговый nop и возвращаем его
	// @a ssn как результат
	//
	raft_log_commit_to (self, nop_le->ssn);
	return nop_le->ssn;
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
info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx
{
	assert (_out && _pfx && _dlm && _sfx);

	u64 commit_ssn    = 0;
	u16 commit_tag    = 0;
	u64 last_ssn      = 0;
	u16 last_tag      = 0;
	ev_tstamp last_ts = 0;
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
		commit_ssn = m_commited->ssn;
		commit_tag = m_commited->tag;

		assert (le);
		last_ssn = le->ssn;
		last_tag = le->tag;
		last_ts  = le->tm;
	}

	//
	// Общая информация по шарду
	//
	tbuf_printf (_out, "%smodule%s%s%s", _pfx, _dlm, m_executor ? [m_executor module]->name : "undefined", _sfx);
	tbuf_printf (_out, "%smode%s%s%s", _pfx, _dlm, shard_mode_a (m_mode), _sfx);
	tbuf_printf (_out, "%srole%s%s%s", _pfx, _dlm, shard_role_a (m_role), _sfx);
	tbuf_printf (_out, "%sterm%s%"PRIu64"%s", _pfx, _dlm, m_term, _sfx);
	tbuf_printf (_out, "%savailability%s%s%s", _pfx, _dlm, shard_availability_a ([self availability]), _sfx);
	tbuf_printf (_out, "%scommit_ssn%s%"PRIu64"%s", _pfx, _dlm, commit_ssn, _sfx);
	tbuf_printf (_out, "%scommit_tag%s%s%s", _pfx, _dlm, xlog_tag_to_a (commit_tag, NULL), _sfx);
	tbuf_printf (_out, "%slast_ssn%s%"PRIu64"%s", _pfx, _dlm, last_ssn, _sfx);
	tbuf_printf (_out, "%slast_tag%s%s%s", _pfx, _dlm, xlog_tag_to_a (last_tag, NULL), _sfx);

	//
	// ВременнЫе показатели
	//
	tbuf_printf (_out, "%scommit_lag%s%.3f%s", _pfx, _dlm, m_commit_lag, _sfx);
	tbuf_printf (_out, "%scommit_ts%s%.3f%s", _pfx, _dlm, m_commit_ts, _sfx);
	tbuf_printf (_out, "%slast_ts%s%.3f%s", _pfx, _dlm, last_ts, _sfx);

	//
	// Вывод информации о текущем соединении, статусе чтения и состоянии сверки
	// контрольной суммы
	//
	if (m_role == SHARD_ROLE_FOLLOWER)
	{
		if ((m_mode == SHARD_MODE_POR) && (rcvr_mode () == RCVR_MODE_NORMAL))
		{
			tbuf_printf (_out, "%sfeed%s%s%s", _pfx, _dlm, (m_reader ? "running" : "stopped"), _sfx);
			tbuf_printf (_out, "%sfeed_from%s'%s'%s", _pfx, _dlm, net_sin_name (&m_reader_peer), _sfx);
		}

		if (!cfg.ignore_run_crc)
			tbuf_printf (_out, "%srun_crc_status%s%s%s", _pfx, _dlm, run_crc_status (&m_run_crc_log), _sfx);
	}

	//
	// Список инстансов шарда
	//
	tbuf_printf (_out, "%speers%s[", _pfx, _dlm);
	for (int i = 0; i < m_peers_count; ++i)
	{
		if (i > 0)
			tbuf_append_lit (_out, ", ");
		tbuf_printf (_out, "'%s'", cfg_peer_name (m_peers[i]));
	}
	tbuf_printf (_out, "]%s", _sfx);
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
	{
		if (!m_load_from)
			fiber_create ("raft/load_from", raft_load_from, self, (int)_peer);
	}
	//
	// Во всех остальных случаях сразу завершаем загрузку сообщением wlog_cut|TAG_SYS,
	// чтобы инстанс перешёл в рабочий режим
	//
	else
	{
		[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:SHARD_ROW_REMOTE];
	}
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
	raft_reader_restart (self, NULL);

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
	if (m_executor && ([m_executor state] == SHARD_STATE_VALID_D))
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
