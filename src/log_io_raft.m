/**
 * @file
 * @brief Реализация RAFT-шарда
 * @author Sergey N. Yatskevich<syatskevich@gmail.com>
 * @copyright Mail.Ru
 *
 * @note Оставлю пока здесь. В связи с тем, что в Objective-C методы объёктов
 *       всегда вызываются через таблицу трансляции, что медленнее, чем обычный
 *       вызов при конструировании классов в них самих объявляем только данные
 *       и и полиморфные методы. Все остальные методы реализуем как обычные
 *       функции C. В C++ таких проблем нет, так как невиртуальные методы классов
 *       там вызываются как обычные функции C с неявной передачей в качестве
 *       первого параметра указателя this.
 */
#include <config.h>

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <time.h>

#import <assoc.h>
#import <salloc.h>
#import <net_io.h>
#import <palloc.h>
#import <fiber.h>
#import <mbox.h>
#import <say.h>

#import <log_io.h>
#import <log_io_raft.h>

#ifdef RANDOM_DROP
/**
 * @brief Отбросить сообщение с заданной в RANDOM_DROP вероятностью
 */
#define MSG_DROP(_h)                                                          \
	double drop = rand ()/(double)RAND_MAX;                                   \
	static double pdrop = 0.0;                                                \
	if (pdrop == 0.0)                                                         \
	{                                                                         \
		char* spdrop = getenv ("RANDOM_DROP");                                \
		pdrop = spdrop ? atof (spdrop) : RANDOM_DROP;                         \
	}                                                                         \
	if (drop < pdrop)                                                         \
	{                                                                         \
		say_debug ("%s: op:0x%02x/%s sync:%i DROP", __func__, (_h)->msg_code, \
					raft_msg_code[(_h)->msg_code], (_h)->sync);               \
		return;                                                               \
	}
#else
#define MSG_DROP(_h) (void)_h
#endif

/**
 * @brief Проверка и распаковка пришедшего сообщения
 */
#define MSG_CHECK(_self, _wbuf, _type, _msg)                                                 \
	({                                                                                       \
		struct netmsg_io* io = container_of ((_wbuf), struct netmsg_io, wbuf);               \
		_type* __msg = container_of ((_msg), _type, header.iproto);                          \
		if (__msg->header.version != g_proto_version)                                        \
		{                                                                                    \
			say_warn ("%s: bad version %i, closing connect from peer %i",                    \
					  __func__, __msg->header.version, __msg->header.peer_id);               \
			[io close];                                                                      \
			return;                                                                          \
		}                                                                                    \
		if ((__msg->header.peer_id >= 5) || (*(_self)->peer[__msg->header.peer_id] == '\0')) \
		{                                                                                    \
			say_warn ("%s: closing connect from unknown peer %i", __func__,                  \
						__msg->header.peer_id);                                              \
			[io close];                                                                      \
			return;                                                                          \
		}                                                                                    \
		MSG_DROP (_msg);                                                                     \
		__msg;                                                                               \
	})

const char* raft_msg_code[] = ENUM_STR_INITIALIZER(RAFT_CODE);

/**
 * @brief Текущая внутренняя версия протокола
 *
 * Пока - 0, так как данный код ещё нигде не использовалься в продакшене и
 * данные не накоплены.
 *
 * Используется для контроля, что инстансы разговаривают на одном языке.
 */
static const u16 g_proto_version = 0;

/**
 * @brief Общий заголовок сообщений протокола
 */
struct msg_common_header
{
	/**
	 * @brief Заголовок протокола
	 */
	struct iproto iproto;

	/**
	 * @brief Версия протокола
	 */
	u16 version;

	/**
	 * @brief Идентификатор инстанса, от которого пришло сообщение (и, одновременно,
	 *        поле алгоритма RAFT - @a candidate_id, если сообщение от него или
	 *        @a leader_id, если сообщение от него)
	 *
	 * Названо @a peer_id для общности.
	 *
	 * FIXME: использовать char[16] для хранения имени. Менее эффективно
	 *        по памяти, зато гораздо надёжнее при проверках.
	 */
	u16 peer_id;

	/**
	 * @brief Выборный цикл, в котором находится отправитель сообщения (и,
	 *        одновременно, поле алгоритма RAFT - выборный цикл, в котором
	 *        кандидат запросил голосование, если сообщение от него или
	 *        выборный цикл, в котором находится лидер, если сообщение от
	 *        него)
	 */
	i64 term;
} __attribute__((packed));

/**
 * @brief Запрос от кандидата при голосовании в новом выборном цикле
 */
struct msg_request_vote
{
	/**
	 * @brief Общий заголовок сообщения протокола
	 */
	struct msg_common_header header;

	/**
	 * @brief @a scn последней записи в логе/журнале кандидата (поле алгоритма RAFT)
	 */
	i64 last_entry_scn;

	/**
	 * @brief Выборный цикл, в котором была создана последняя запись в логе/журнале
	 *        кандидата (поле алгоритма RAFT)
	 */
	i64 last_entry_term;
} __attribute__((packed));

/**
 * @brief Сообщение от лидера о добавлении записи в лог/журнал
 */
struct msg_append_entries
{
	/**
	 * @brief Общий заголовок сообщений протокола
	 */
	struct msg_common_header header;

	/**
	 * @brief Индекс последней "закоммиченной" записи на лидере в момент
	 *        создания данной записи (поле алгоритма RAFT)
	 *
	 * Термин "закоммичена" в RAFT означает, что эта запись сохранена в журнале на
	 * лидере и на неё получен кворум от его фолловеров (то есть запись сохранена
	 * в журналах большинства фолловеров, а следовательно, ни при каких условиях
	 * не может быть больше потеряна).
	 */
	i64 leader_commit;

	/**
	 * @brief @a scn предыдущей записи на лидере относительно добавляемой (поле
	 *        алгоритма RAFT)
	 */
	i64 prev_entry_scn;

	/**
	 * @brief Выборный цикл, в котором была создана предыдущая запись на лидере
	 *        относительно добавляемой (поле алгоритма RAFT)
	 *
	 * Поля @a prev_entry_scn и @a prev_entry_term используются для контроля
	 * непрерывности лога и поиска точки усечения лога фолловера.
	 */
	i64 prev_entry_term;

	/**
	 * @name Параметры записи
	 *
	 * Для простоты распаковки в текущей версии протокола не предусмотрена
	 * пересылка нескольких записей в одном сообщении, как это разрешается
	 * алгоритмом RAFT.
	 *
	 * @a entry_scn записи не пересылается, так как он вычисляется как
	 * @a prev_entry_scn + 1, поскольку RAFT требует, чтобы записи в логе
	 * индексировались монотонно возрастающей последовательностью.
	 */
	/** @{*/
	/**
	 * @brief Выборный цикл, в котором была создана данная запись на лидере (поле
	 *        алгоритма RAFT)
	 *
	 * Может отличаться от @a term, так как лидер может пересылать фолловерам
	 * записи, созданные в предыдущих выборных циклах (то есть должно выполняться
	 * условие @a term >= @a entry_term) для синхронизации логов.
	 */
	i64 entry_term;

	/**
	 * @brief Тэг записи
	 *
	 * В журнал шарда типа RAFT все записи сохраняются с тэгом raft_append (ну кроме
	 * записях о голосовании raft_vote), а в данном тэге хранится собственно тэг
	 * записи, который ей был присвоен в движке, управляющем хипом или в коде
	 * изменения конфигурации (shard_alter). В общем это внутренний тэг записи.
	 *
	 * Такое разделение на тэг журнала и тэг записи нужно из-за того, что в записях
	 * журнала для RAFT сохраняется дополнительная мета-информация о записи, которой
	 * нет в записях журнала для POR/PART шардов. Вот чтобы гарантировать, что не
	 * возникнет путаницы с данными и введено такое разделение тэгов.
	 */
	u16 tag;

	/**
	 * @brief Размер данных записи
	 */
	u32 len;

	/**
	 * @brief Данные записи
	 */
	char data[];
	/** @}*/
} __attribute__((packed));

/**
 * @brief Ответ на @a msg_request_vote или @a msg_request_append
 */
struct msg_reply
{
	/**
	 * @brief Общий заголовок сообщений протокола
	 */
	struct msg_common_header header;

	/**
	 * @brief Результат выполнения запрошенной операции
	 *
	 * Сейчас:
	 *     * 0 - неуспех добавления записи/голосования;
	 *     * 1 - успех добавления записи/голосования.
	 */
	u8 result;
} __attribute__((packed));

/**
 * @brief Сообщение протокола
 */
union msg
{
	/**
	 * @brief Общий заголовок протокола
	 */
	struct iproto iproto;

	/**
	 * @brief Общий заголовок сообщения
	 */
	struct msg_common_header header;

	/**
	 * @brief Запрос на голосование
	 */
	struct msg_request_vote request_vote;

	/**
	 * @brief Запрос на добавление записи
	 */
	struct msg_append_entries append_entries;

	/**
	 * @brief Ответ на запрос
	 */
	struct msg_reply reply;
};

/**
 * @name Флаги состояния записи лога
 */
/** @{*/
/**
 * @brief Запись сохранена в журнале с тэгом raft_append
 */
static const int LOG_ENTRY_PERSIST = 1 << 0;

/**
 * @brief Данная запись создаётся при инициализации шарда, чтобы обеспечить
 *        возможность проверить связность лога и упрощения кода
 */
static const int LOG_ENTRY_DUMMY = 1 << 1;

/**
 * @brief Запись удалена из лога
 *
 * Здесь начинаются различия лога и журнала. В журнале невозможна обрезка хвоста,
 * там все записи сохраняются только нарастающим итогом. При этом и обратный проход
 * по журналу невозможен в отличии от лога. Однако мы можем сохранить в журнале
 * запись с большим @a entry_term и меньшим @a SCN, тогда при его загрузке с
 * диска или по сети от лидера мы однозначно поймём, что лог был усечён и может
 * это повторить с логом так же, как делали это при получении аналогичного
 * сообщения от лидера. При этом контроль того, что лог не разрушен выполняется
 * по @a prev_log_index и @a prev_log_term так же, как это делалось при получении
 * сообщения от лидера.
 */
static const int LOG_ENTRY_DELETED = 1 << 2;
/** @}*/

/**
 * @brief Запись в логе
 *
 * Всегда по одному @a log_entry на одну запись, вне зависимости от того,
 * как были присланы данные от лидера, так как в журнале все записи хранятся
 * по отдельности.
 */
struct log_entry
{
	/**
	 * @brief Все записи в логе связаны в двусвязный список
	 */
	TAILQ_ENTRY(log_entry) link;

	/**
	 * @brief Нить, которая ожидает завершения какой-либо операции с
	 *        данной записью лога в другой нити
	 */
	struct Fiber* worker;

	/**
	 * @brief Флаги состояния записи
	 */
	int state;

	/**
	 * @name Данные из msg_append_entries или журнала
	 *
	 * По отсутствию @a prev_entry_scn смотри пояснения к @see entry_scn.
	 */
	/** @{*/
	/**
	 * @brief Индекс последней "закоммиченной" записи на лидере в момент
	 *        создания данной записи (поле алгоритма RAFT)
	 *
	 * Термин "закоммичена" в RAFT означает, что эта запись сохранена в журнале на
	 * лидере и на неё получен кворум от его фолловеров (то есть запись сохранена
	 * в журналах большинства фолловеров, а следовательно, ни при каких условиях
	 * не может быть больше потеряна).
	 */
	i64 leader_commit;

	/**
	 * @brief Выборный цикл, в котором была создана предыдущая запись на лидере
	 *        относительно добавляемой (поле алгоритма RAFT)
	 *
	 * Поля @a prev_entry_scn и @a prev_entry_term используются для контроля
	 * непрерывности лога и поиска точки усечения лога фолловера.
	 */
	i64 prev_entry_term;

	/**
	 * @brief @a scn записи в логе/журнале (поле алгоритма RAFT)
	 *
	 * По аналогии с сообщением @a msg_append_entries @a prev_entry_scn не храним,
	 * так как он всегда равен @a entry_scn - 1.
	 *
	 * Храним @a entry_scn, а не @a prev_entry_scn, так как журнал работает именно
	 * с @a scn записей, а не с дополнительными полями, о которых он ничего не знает.
	 */
	i64 entry_scn;

	/**
	 * @brief Выборный цикл, в котором была создана данная запись на лидере (поле
	 *        алгоритма RAFT)
	 */
	i64 entry_term;

	/**
	 * @brief Тэг записи
	 *
	 * В журнал шарда типа RAFT все записи сохраняются с тэгом raft_append (ну кроме
	 * записях о голосовании raft_vote), а в данном тэге хранится собственно тэг
	 * записи, который ей был присвоен в движке, управляющем хипом или в коде
	 * изменения конфигурации (shard_alter). В общем это внутренний тэг записи.
	 *
	 * Такое разделение на тэг журнала и тэг записи нужно из-за того, что в записях
	 * журнала для RAFT сохраняется дополнительная мета-информация о записи, которой
	 * нет в записях журнала для POR/PART шардов. Вот чтобы гарантировать, что не
	 * возникнет путаницы с данными и введено такое разделение тэгов.
	 */
	u16 tag;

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
 * @brief Записать данные в журнал
 */
static int
write_to_wal (u16 _shard_id, i64 _scn, struct tbuf* _header, u16 _tag, u32 _len, const void* _data)
{
	assert (fiber->wake_link.tqe_prev == NULL);

	//
	// Фиксируем место пакета для записи данных в журнале
	//
	struct wal_pack pack;
	[recovery->writer wal_pack_prepare:&pack];

	//
	// Инициализируем заголовок записи
	//
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn      = _scn;
	row.tag      = _tag;
	row.shard_id = _shard_id;

	//
	// Присоединяем данные записи к пакету
	//
	[recovery->writer wal_pack_append:&pack row:&row];
	[recovery->writer wal_pack_append:&pack data:_header->ptr len:tbuf_len (_header)];
	[recovery->writer wal_pack_append:&pack data:_data len:_len];

	//
	// Ждём записи пакета в журнал
	//
	// Здесь нас могут прервать либо по ошибке записи в журнал либо
	// внешним вызовом
	//
	const struct wal_reply* reply = [recovery->writer wal_pack_submit:&pack];

	//
	// Возвращаем результат
	//
	return reply ? reply->row_count : -1;
}

/**
 * @brief Сохранить в журнале результат выбора
 */
static int
write_to_wal_voted_for (u16 _shard_id, i64 _scn, i64 _term, u8 _vote_peer_id)
{
	struct tbuf buf = TBUF (NULL, 0, fiber->pool);

	tbuf_append (&buf, &_term, sizeof (_term));
	tbuf_append (&buf, &_vote_peer_id, sizeof (_vote_peer_id));

	//
	// Пишем запись о том, за кого проголосовал данный инстанс, в журнал
	//
	// В качестве @a scn записи пишем текущий @a scn шарда, которому соответствует
	// его состояние. При этом в расчёте накопленной контрольной суммы шарда для
	// сверки данная запись не участвует, так как не влияет на состояние шарда и
	// может не совпадать с записями на другом инстансе
	//
	return write_to_wal (_shard_id, _scn, &buf, raft_vote|TAG_SYS, 0, NULL);
}

/**
 * @brief Сохранить в журнале запись из лога
 */
static int
write_to_wal_log_entry (u16 _shard_id, const struct log_entry* _le)
{
	struct tbuf buf = TBUF (NULL, 0, fiber->pool);

	//
	// Упаковываем дополнительные поля записи в дополнительный заголовок
	//
	// @a entry_scn записи является дополнительной информацией о записи и
	// не идентифицирует её в журнале, так как этот индекс может откатываться
	// назад (при пересинхронизации с лидером) такие записи могут отсутствовать
	// на другом инстансе и присутствовать на данном. Поэтому в качестве
	// @a scn записи используем @a leader_commit. Этот индекс не убывает,
	// соответствует текущему состоянию шарда и все записи, которые имеют
	// @a entry_scn меньше заданного гарантировано совпадают на всех инстансах,
	// если у них к тому же совпадают и entry_term
	//
	tbuf_append (&buf, &_le->entry_scn, sizeof (_le->entry_scn));
	tbuf_append (&buf, &_le->prev_entry_term, sizeof (_le->prev_entry_term));
	tbuf_append (&buf, &_le->entry_term, sizeof (_le->entry_term));
	tbuf_append (&buf, &_le->tag, sizeof (_le->tag));

	return write_to_wal (_shard_id, _le->leader_commit, &buf, raft_append|TAG_SYS, _le->len, _le->data);
}

/**
 * @brief Распаковать успешный ответ из сообщения
 */
static struct msg_reply*
msg_get_reply (struct iproto* _msg)
{
	struct iproto_retcode* msg = (struct iproto_retcode*)_msg;

	//
	// Проверяем, что получен ответ об успешном выполнении запроса
	//
	if (msg->ret_code != 0)
	{
		say_warn ("%s: error from peer: sync:%x 0x%x %.*s", __func__, msg->sync, msg->ret_code, msg->data_len - 4, msg->data);

		return NULL;
	}

	return container_of (_msg, struct msg_reply, header.iproto);
}

/**
 * @brief Получение указателя на RAFT-шард из сообщения с проверкой
 */
static Raft*
msg_get_raft (struct iproto* _msg)
{
	struct shard_route* route = &shard_rt[_msg->shard_id];

	//
	// Вообще-то перед вызовом наших методов должно быть проверено
	// существование шарда, но оставим дополнительную проверку здесь
	// на всякий случай
	//
	if (route->shard == nil)
		iproto_raise (ERR_CODE_BAD_CONNECTION, "no such shard");

	//
	// Проверяем, что это действительно RAFT-шард
	//
	if ([(id)route->shard class] != [Raft class])
		iproto_raise (ERR_CODE_BAD_CONNECTION, "not a RAFT shard");

	return (Raft*)route->shard;
}

/**
 * @brief Применить данные к шарду
 */
static void
raft_apply_data (Raft* _self, i64 _scn, u16 _tag, u32 _len, const void* _data)
{
	if (_scn > 0)
	{
		switch (_tag&TAG_MASK)
		{
			case snap_initial:
			case snap_final:
			case nop:
				break;

			case shard_create:
				//
				// При создании шарда на данном инстансе нам нужно запомнить
				// накопленную контрольную сумму, которая соответствует его
				// @a scn
				//
				[_self set_run_crc:((struct shard_op*)_data)->run_crc_log];
				break;

			case shard_final:
				_self->snap_loaded = true;
				break;

			case shard_alter:
				[_self alter:(struct shard_op*)_data];
				break;

			case run_crc:
				//
				// Если проверка накопленных контрольных сумм не отключена
				// в конфигурации
				//
				if (!cfg.ignore_run_crc)
				{
					//
					// Контролируем размер данных записи о контрольной сумме
					//
					if (_len != (sizeof (i64) + 2*sizeof (u32)))
						say_error ("got wrong crc with size %d instead %d", _len, (int)(sizeof (i64) + 2*sizeof (u32)));
					//
					// Проверяем контрольную сумму по истории
					//
					else
						[_self run_crc_verify:&TBUF (_data, _len, NULL)];
				}

				break;

			default:
				assert ((_tag&~TAG_MASK) != TAG_SYS);

				[_self->executor apply:&TBUF (_data, _len, fiber->pool) tag:_tag];
				break;
		}

		//
		// Пересчитываем контрольную сумму шарда, соответствующую его
		// новому состоянию и запоминаем её для дальнейшей сверки
		//
		[_self update_run_crc:_scn len:_len data:_data];
	}
}

/**
 * @brief Ждать кворум ответов об успешном выполнении запроса с заданным
 *        таймаутом или общее число ответов
 *
 * @param[in] _self шард, для которого ожидаем получение ответа
 * @param[in] _mbox список рассылки для которого ждём ответы
 * @param[in] _quorum достаточное число ответов
 * @param[in] _total максимально возможное число ответов
 * @param[in] _timeout максимально время ожидания достаточного числа ответов
 */
static int raft_wait_for_replies (Raft* _self, struct iproto_mbox* _mbox, int _quorum, int _total, ev_tstamp _timeout);

/**
 * @brief Вычислить простое большинство для заданного числа остальных
 *        членов группы без того, кто считает кворум
 *
 * Простое большинство для группы считается как: total/2 + 1. Если нам
 * нужно посчитать количество дополнительных голосов для заданного числа
 * дополнительных членов группы к голосу того, кто считает, то эта
 * формула преобразуется в: ((other + 1)/2 + 1) - 1 ==> (other + 1)/2
 */
static int
quorum (int _others)
{
	assert (_others >= 0);

	return (_others + 1)/2;
}

/**
 * @brief Информация о текущих @a scn шарда
 */
static const char*
raft_scn_info (Raft* _self)
{
	static char buf[128];

	const struct log_entry* last = TAILQ_LAST (&_self->log, log_tailq);
	snprintf (buf, sizeof (buf), "scn:%"PRIi64", commited->entry_scn:%"PRIi64", last->entry_scn:%"PRIi64,
			  _self->scn, _self->commited->entry_scn, last->entry_scn);

	return buf;
}

/**
 * @brief Обновить время начала перевыборов при отсутствии сообщений
 *        от лидера
 */
static void
raft_update_deadline (Raft* _self)
{
	//
	// Случайное число для инициализации генератора случайных чисел,
	// вычисляемое при старте программы
	//
	static unsigned int seed;
	if (seed == 0)
		seed = getpid ()^time (NULL);

	//
	// Задержка до начала перевыборов. В соответствии с алгоритмом RAFT
	// вносим неопределённость для ускорения перевыборов однако с условием,
	// чтобы это время перекрывало максимальный период прихода nop сообщений
	// от лидера хотя бы на одну треть этого периода:
	//
	// cfg.nop_hb_delay + cfg.nop_hb_delay/3 <= timeout < cfg.nop_hb_delay + 2*cfg.nop_hb_delay/3
	//
	double timeout = cfg.nop_hb_delay + cfg.nop_hb_delay/3 + cfg.nop_hb_delay*rand_r (&seed)/RAND_MAX/3;

	//
	// Новое время до которого лидер должен прислать подтверждение
	// своих полномочий
	//
	_self->deadline = ev_now () + timeout;
}

/**
 * @brief Сменить свой статус на фолловер
 */
static void
raft_as_follower (Raft* _self)
{
	_self->role      = FOLLOWER;
	_self->voted_for = -1;
	_self->leader_id = -1;

	//
	// Прерываем нити синхронизации с фолловерами, если запущены
	//
	for (int i = 0; i < nelem (_self->catchup); ++i)
	{
		//
		// Учитываем, что прерывание может быть вызвано из самой нити
		// синхронизации
		//
		if (_self->catchup[i] && (_self->catchup[i] != fiber))
			resume (_self->catchup[i], NULL);
	}

	//
	// Если нам пришёл вызов от другой нити, нежели _self->elector,
	// то прерываем эту нить, она должна перейти в новую ветку
	//
	if (_self->election && (_self->election != fiber))
		resume (_self->election, NULL);

	//
	// Если нам пришёл вызов от другий нити, нежели _self->commit_sop,
	// то прерываем эту нить, она больше не нужна, другой инстанс
	// захватил лидерство
	//
	if (_self->commit_sop && (_self->commit_sop != fiber))
		resume (_self->commit_sop, NULL);
}

/**
 * @brief Сравнить полученный от другого инстанса выборный цикл с
 *        собственным выборным циклом
 *
 * @return * -1 если наш цикл старше, чем заданный выборный цикл;
 *         *  0 если наш цикл равен заданному выборному циклу;
 *         *  1 если наш цикл меньше, чем заданный выборный цикл.
 *
 * В случае, если наш выборный цикл меньше, чем заданный выборный
 * цикл, то становимся фолловером в данном выборном цикле.
 */
static int
raft_check_term (Raft* _self, i64 _term)
{
	//
	// Если наш выборный цикл больше, чем полученный, то
	// ничего не меняем
	//
	if (_term < _self->term)
		return -1;

	//
	// Если наш выборный цикл равен полученному, то так же
	// ничего не меняем
	//
	if (_term == _self->term)
		return 0;

	//
	// Иначе мы становимся ни за кого не голосовавшим фолловером
	// с неопределённым лидером, находящимся в новом выборном
	// цикле
	//
	_self->term = _term;
	raft_as_follower (_self);

	return 1;
}

/**
 * @brief Сформировать ответ на запрос с заданным результатом
 */
static void
raft_reply (Raft* _self, struct netmsg_head* _h, const struct iproto* _msg, u8 _result)
{
	//
	// Распределяем память под ответ в пуле @a netmsg_head. Она будет
	// потом удалена при освобождении связанной с ним памяти
	//
	struct msg_reply* reply = palloc (_h->ctx->pool, sizeof (struct msg_reply));
	memset (reply, 0, sizeof (*reply));

	//
	// IPROTO-заголовок сообщения
	//
	reply->header.iproto.shard_id = _msg->shard_id;
	reply->header.iproto.msg_code = _msg->msg_code;
	reply->header.iproto.data_len = sizeof (*reply) - sizeof (reply->header.iproto);
	reply->header.iproto.sync     = _msg->sync;

	//
	// Общий заголовок сообщения
	//
	reply->header.version = g_proto_version;
	reply->header.peer_id = _self->peer_id;
	reply->header.term    = _self->term;

	//
	// Собственно результат
	//
	reply->result = _result;

	//
	// Записываем ответ в буфер для передачи
	//
	net_add_iov (_h, reply, sizeof (*reply));
}

/**
 * @brief Инициализация заголовка сообщения @a msg_append_entries
 *
 * Заголовок инициализируется полностью без копирования данных сообщения.
 * Ожидается, что данные будут присоединены к сообщению как @a iovec.
 *
 * Для того, чтобы с помощью данной функции можно было инициализировать
 * keepalive сообщения когда лог состоит из одной записи, разрешаем
 * отпавлять сообщения без предыдущих записей в логе.
 */
struct msg_append_entries*
msg_append_entries_init (struct msg_append_entries* _msg, Raft* _raft, struct log_entry* _le)
{
	assert (_msg);
	assert (_raft);
	assert (_le);
	assert (!(_le->state&LOG_ENTRY_DELETED));

	//
	// Предыдущая запись
	//
	struct log_entry* prev_le = TAILQ_PREV (_le, log_tailq, link);

	//
	// На всякий случай полностью очищаем память под сообщение
	//
	memset (_msg, 0, sizeof (*_msg));

	//
	// IPROTO-заголовок сообщения
	//
	_msg->header.iproto.msg_code = RAFT_APPEND_ENTRIES;
	_msg->header.iproto.shard_id = _raft->id;
	_msg->header.iproto.data_len = sizeof (*_msg) - sizeof _msg->header.iproto;

	//
	// Общий заголовок сообщения
	//
	_msg->header.version = g_proto_version;
	_msg->header.peer_id = _raft->peer_id;
	_msg->header.term    = _raft->term;

	//
	// Данные сообщения за исключением собственно данных, они присоединяются
	// к сообщению как iovec
	//
	_msg->leader_commit   = _le->leader_commit;
	_msg->prev_entry_scn  = prev_le ? prev_le->entry_scn : _le->entry_scn - 1;
	_msg->prev_entry_term = prev_le ? prev_le->entry_term : -1;
	_msg->entry_term      = _le->entry_term;
	_msg->tag             = _le->tag;
	_msg->len             = _le->len;

	return _msg;
}

/**
 * @brief Создать пустую запись в логе
 */
static struct log_entry*
raft_log_entry_alloc_dummy (Raft* _self, i64 _prev_entry_term, i64 _entry_scn, i64 _entry_term)
{
	//
	// При создании записи "пустышки" лог должен быть пуст
	//
	assert (TAILQ_EMPTY (&_self->log));

	//
	// Создаём запись в логе
	//
	// Пустышка всегда отражает ранее сохранённое состояние лога, поэтому помимо
	// флага LOG_ENTRY_DUMMY она имеет флаг LOAG_ENTRY_PERSIST
	//
	struct log_entry* le = salloc (sizeof (struct log_entry));
	le->worker          = NULL;
	le->state           = LOG_ENTRY_PERSIST|LOG_ENTRY_DUMMY;
	le->leader_commit   = _entry_scn;
	le->prev_entry_term = _prev_entry_term;
	le->entry_scn       = _entry_scn;
	le->entry_term      = _entry_term;
	le->tag             = 0;
	le->len             = 0;

	say_debug2 ("%s: create dummy log entry with leader commit:%"PRIi64", prev entry term:%"PRIi64", "
				"entry_scn:%"PRIi64" entry_term:%"PRIi64, __func__, le->leader_commit,
				le->prev_entry_term, le->entry_scn, le->entry_term);

	//
	// Добавляем новую запись в лог
	//
	TAILQ_INSERT_TAIL (&_self->log, le, link);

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
raft_log_entry_alloc (Raft* _self, int _state, i64 _leader_commit, i64 _prev_entry_term, i64 _entry_scn, i64 _entry_term, u16 _tag, int _len, const void* _data)
{
	//
	// И @a entry_scn и @a entry_term должны быть назначены
	//
	assert ((_entry_scn > 0) && (_entry_term >= 0));

	//
	// Последняя запись в журнале (не важно, сохранённая на диск и подтверждённая
	// кворумом или нет)
	//
	struct log_entry* prev_le = TAILQ_LAST (&_self->log, log_tailq);
	//
	// Она должна существовать
	//
	assert (prev_le);
	//
	// Она не может быть помечена как удалённая
	//
	assert (!(prev_le->state&LOG_ENTRY_DELETED));

	//
	// Проверяем связность лога
	//
	assert (prev_le->entry_term == _prev_entry_term);
	assert ((prev_le->entry_scn + 1) == _entry_scn);

	//
	// Создаём запись в логе
	//
	struct log_entry* le = salloc (sizeof (struct log_entry) + _len);
	le->worker          = NULL;
	le->state           = _state;
	le->leader_commit   = _leader_commit;
	le->prev_entry_term = _prev_entry_term;
	le->entry_scn       = _entry_scn;
	le->entry_term      = _entry_term;
	le->tag             = _tag;
	le->len             = _len;
	if (_len > 0)
		memcpy (le->data, _data, _len);

	say_debug2 ("%s: create log entry with leader commit:%"PRIi64", prev entry term:%"PRIi64", "
				"entry_scn:%"PRIi64" entry_term:%"PRIi64, __func__, le->leader_commit,
				le->prev_entry_term, le->entry_scn, le->entry_term);

	//
	// Добавляем новую запись в лог
	//
	TAILQ_INSERT_TAIL (&_self->log, le, link);

	return le;
}

/**
 * @brief Удалить запись из лога в памяти
 */
static void
raft_log_entry_discard (Raft *_self, struct log_entry *_le)
{
	//
	// Если на нашей записи случится io error , то и все последующие
	// WAL запросы в этой WAL эпохе будут неудачными. Т.к. WAL-writer
	// откатывает запросы в обратном порядке, то le все также должна
	// остаться самой последней. Аналогично в случае truncate: он это
	// делает начиная с последней le
	//
	assert (_le == TAILQ_LAST (&_self->log, log_tailq));

	//
	// Это либо новосозданная запись, которая ещё не попала в журнал
	// на диске, либо это запись, которую ранее затранкейтили
	//
	assert ((_le->state == 0) || (_le->state&LOG_ENTRY_DELETED));

	//
	// Собственно удаляем запись из лога и из памяти
	//
	TAILQ_REMOVE (&_self->log, _le, link);
	sfree (_le);
}

static void
raft_log_truncate (Raft* _self, struct log_entry* _needle)
{
	struct log_entry* le;
	struct log_entry* tmp;

	//
	// Идём по списку записей в обратном порядке
	//
	TAILQ_FOREACH_REVERSE_SAFE (le, &_self->log, log_tailq, link, tmp)
	{
		say_warn ("%s: remove due truncating SCN:%"PRIi64, __func__, le->entry_scn);

		//
		// Обрезать можно только хвост, который ещё не был закоммичен
		//
		assert (le->entry_scn > _self->commited->entry_scn);

		//
		// Помечаем запись как удалённую (реально мы её здесь удалить не можем,
		// так как с ней ещё будет работать другой код - нить, на которую указывает
		// le->worker)
		//
		le->state |= LOG_ENTRY_DELETED;

		//
		// Если мы были лидером, а затем стали фолловером, то у нас могут
		// остаться нити, которые либо ждали ответа от WAL-writer, либо
		// кворума на mbox
		//
		// FIXME: не очень понятно, что будет происходить, если мы прервём запись
		//        в WAL-writer если запись уже была сохранена на диск. Но с учётом
		//        того, что мы в принципе допускаем, что в журнале могут появиться
		//        записи с SCN, нарушающими монотонно возрастающую последовательность
		//        в рамках шарда, то это не принципиально
		//
		// По сути нам важно сохранить монотонно возрастающую последовательность
		// SCN в рамках каждого выборного цикла. При этом каждый следующий лидер
		// нового выборного цикла может начинать свою работу с SCN меньшим, чем
		// у некоторых фолловеров. Для таких фолловеров получение таких записей
		// означает, что им надо усечь свой лог до записи с соответствующей SCN
		// и продолжить лог. То же самое можно делать и при восстановлении
		// данных из журнала на диске. При этом усекаться могут только записи,
		// по которым ещё не пришло коммит-подтверждение от лидера (это гарантирует
		// алгоритм RAFT), поэтому мне пока не понятно зачем нужно сохранение
		// дополнительных commit-дубликатов записей в локальных журналах
		//
		if (le->worker)
		{
			//
			// В режиме начальной загрузки никаких нитей на записи
			// висеть не может
			//
			assert (!_self->loading);

			say_debug ("%s: resume scn:%"PRIi64, __func__, le->entry_scn);

			//
			// Внешнее прерывание нити
			//
			resume (le->worker, NULL);
		}
		//
		// Если запись ничего не "держит", то можем её сразу удалить
		//
		else
		{
			raft_log_entry_discard (_self, le);
		}

		//
		// Обрезали по заданную запись в логе (включая её саму) - завершаем
		// проход по логу
		//
		if (le == _needle)
			break;
	}
}

/**
 * @brief Добавить запись в лог с усечением лога при необходимости
 */
static struct log_entry*
raft_log_entry_append (Raft* _self, int _state, i64 _leader_commit, i64 _prev_entry_term, i64 _entry_scn, i64 _entry_term, u16 _tag, int _len, const void* _data)
{
	say_debug2 ("%s: append log entry with leader commit:%"PRIi64", prev entry term:%"PRIi64", "
				"entry scn:%"PRIi64", entry term:%"PRIi64", tag:%s and len:%i", __func__, _leader_commit,
				_prev_entry_term, _entry_scn, _entry_term, xlog_tag_to_a (_tag), _len);

	//
	// Здесь нам не может придти запись с @a _entry_scn меньше чем первая
	// запись лога, так как она должна быть закоммичена
	//
	assert (TAILQ_FIRST (&_self->log)->entry_scn < _entry_scn);

	//
	// Последняя запись лога
	//
	struct log_entry* prev_le = TAILQ_LAST (&_self->log, log_tailq);

	//
	// Если SCN новой записи не является продолжением лога, то она
	// обязательно должна быть где-то в логе, так как перед вызовом
	// данной функции был вызван log_match, который это проверил
	//
	if ((prev_le->entry_scn + 1) != _entry_scn)
	{
		//
		// Ищем запись лога, у которой @a scn равен @a scn добавляемой
		// записи
		//
		while (prev_le->entry_scn > _entry_scn)
			prev_le = TAILQ_PREV (prev_le, log_tailq, link);

		//
		// Убеждаемся, что мы всё корректно нашли
		//
		assert (prev_le->entry_scn == _entry_scn);

		//
		// Если выборные циклы у записей совпадают, то и записи должны быть
		// эквивалентны. Это гарантируется алгоритмом RAFT, если он реализован
		// правильно
		//
		if (prev_le->entry_term == _entry_term)
		{
			//
			// Проверяем реальное совпадение записей, если записи не совпадают,
			// значит я где-то накосячил с реализацией алгоритма RAFT
			//
			// Учитываем, что это может быть псевдо-запись, созданная при загрузке
			// снапшота, для которой нельзя проверить совпадение данных
			//
			assert (prev_le->leader_commit == _leader_commit);
			assert (prev_le->prev_entry_term == _prev_entry_term);
			assert ((prev_le->state&LOG_ENTRY_DUMMY && (prev_le->tag == 0)) || (prev_le->tag == _tag));
			assert ((prev_le->state&LOG_ENTRY_DUMMY) || prev_le->len == _len);
			assert ((prev_le->state&LOG_ENTRY_DUMMY) || (memcmp (prev_le->data, _data, _len) == 0));

			//
			// Т.к. запись таже самая, то хвост лога можно не транкейтить, он может
			// быть валидными. Это будет проверено по мере присылания новых записей
			// лидером (этап синхронизации логов после выбора нового лидера)
			//
			// Так что просто возвращаем ранее добавленную в лог запись не меняя
			// лога
			//
			return prev_le;
		}

		//
		// Запись в логе должна быть от одного из предыдущих выборных циклов, это
		// гарантируется алгоритмом RAFT, если он реализован правильно
		//
		assert (prev_le->entry_term < _entry_term);

		//
		// Выборные циклы у записей различаются, добавляемая запись более
		// свежая, чем имеющаяся у нас (и все последующие наши записи),
		// поэтому усекаем лог до текущей записи (включая её)
		//
		raft_log_truncate (_self, prev_le);

		//
		// Новая последняя запись в нашем логе
		//
		prev_le = TAILQ_LAST (&_self->log, log_tailq);

		//
		// Лог не может быть пустым и должен быть связным
		//
		assert (prev_le);
		assert (prev_le->prev_entry_term == _prev_entry_term);
	}

	//
	// Здесь у нас гарантировано SCN добавляемой записи должен быть на
	// единицу больше, чем запись в логе
	//
	assert ((prev_le->entry_scn + 1) == _entry_scn);

	//
	// Добавляем новую запись в конец лога
	//
	return raft_log_entry_alloc (_self, _state, _leader_commit, _prev_entry_term, _entry_scn, _entry_term, _tag, _len, _data);
}

/**
 * @brief Сохранить запись из лога в памяти на диск
 */
static int
raft_log_entry_persist (Raft* _self, struct log_entry* _le)
{
	//
	// Сохранение должно запускаться только для ещё не сохранённых
	// в журнале записей
	//
	assert (_le->state == 0);
	//
	// При этом это должна быть последняя запись лога в памяти
	//
	assert (_le == TAILQ_LAST (&_self->log, log_tailq));
	//
	// Данная нить не должна быть в "заснувшем" состоянии
	//
	// FIXME: проверить, что я правильно понял смысл того, что здесь
	//        проверяется
	//
	// FIXME: это, похоже нужно, так как в write_to_wal_log_entry данная
	//        нить будет переведена в режим ожидания записи на диск и нужно
	//        убедиться, что это можно сделать
	//
	assert (fiber->wake_link.tqe_prev == NULL);

	//
	// "Захватываем" данную запись на время сохранения её данных в
	// журнале
	//
	// Это нужно для правильного усечения лога в log_truncate, где
	// при удалении записи мы должны проверить, что её ничего не
	// "держит"
	//
	_le->worker = fiber;
	//
	// Собственно запускаем сохранение записи в журнале на диске с
	// ожиданием
	//
	int rc = write_to_wal_log_entry (_self->id, _le);
	//
	// "Освобождаем" запись
	//
	_le->worker = NULL;

	//
	// Если запись успешно сохранена в журнале
	//
	if (rc == 1)
	{
		//
		// @a scn при добавлении записей не может иметь разрывы, но может
		// иметь откаты (после усечения лога)
		//
		assert (_le->entry_scn <= (_self->last_wal_append + 1));

		//
		// Отмечаем, что данная запись успешно сохранена в журнале
		//
		_le->state |= LOG_ENTRY_PERSIST;

		//
		// Запоминаем @a scn последней сохранённой в журнале записи
		//
		_self->last_wal_append = _le->entry_scn;

		return 1;
	}

	//
	// Здесь rc может быть только либо 0, если была отменена запись на диск,
	// либо -1, если запись была прервана при усечении лога в памяти вызовом
	// resume (..., NULL)
	//
	assert ((rc == 0) || (rc == -1));

	//
	// Если это была ошибка записи данных на диск, то становимся фолловером,
	// лидером или кандидатом мы быть больше не можем
	//
	if (rc == 0)
	{
		say_warn ("can't persist entry_scn:%"PRIi64, _le->entry_scn);

		raft_as_follower (_self);
	}

	return 0;
}

/**
 * @brief Пометить запись как закоммиченную
 */
static void
raft_log_entry_mark_commited (Raft* _self, struct log_entry* _le)
{
	//
	// При коммите запись может только повышать @a scn шарда на
	// единицу. Понижаться @a scn может только в логе до применения
	// к шарду и, соответственно, влияния на @a scn шарда
	//
	assert ((_self->scn + 1) == _le->entry_scn);

	//
	// @a scn шарда соответствует @a scn последней записи, которая
	// изменила его состояние
	//
	_self->scn = _le->entry_scn;

	//
	// Сдвигаем указатель закоммиченных записей лога
	//
	_self->commited = _le;

	//
	// Применяем запись к шарду (в этой точке окончательно и необратимо
	// будет изменено состояние шарда в соответствии с командой) и
	// пересчитана накопленная контрольная сумма
	//
	// Здесь можно не проверять APPEND_ENRTY ли это или VOTE, так как
	// в лог попадают только APPEND_ENTRY записи
	//
	raft_apply_data (_self, _le->entry_scn, _le->tag, _le->len, _le->data);
}

/**
 * @brief Закоммитить все записи, следующие перед заданным @a _entry_scn
 */
static struct log_entry*
raft_log_commit_to (Raft* _self, i64 _entry_scn)
{
	//
	// Если подтверждается какая-то запись из уже подтверждённых, то ничего
	// не делаем
	//
	// FIXME: может ли такое происходить в обычной работе или лучше поставить
	//        assert?
	//
	if (_self->commited->entry_scn >= _entry_scn)
		return NULL;

	//
	// Идём по всему списку записей, начиная от последней подтверждённой
	//
	for (struct log_entry* le = TAILQ_NEXT (_self->commited, link); le && (le->entry_scn <= _entry_scn); le = TAILQ_NEXT (le, link))
	{
		//
		// Все подтверждаемые записи должны быть в журнале, не должны быть
		// удалены и не могут быть заглушкой (поскольку заглушка всегда
		// "закоммичена")
		//
		assert (le->state&LOG_ENTRY_PERSIST);
		assert (!(le->state&LOG_ENTRY_DELETED));
		assert (!(le->state&LOG_ENTRY_DUMMY));

		//
		// Лог не должен иметь разрывов и предыдущая запись должна быть
		// подтверждена
		//
		assert (le->entry_scn       == _self->commited->entry_scn + 1);
		assert (le->prev_entry_term == _self->commited->entry_term);

		//
		// Маркируем запись лога как подтверждённую
		//
		raft_log_entry_mark_commited (_self, le);

		//
		// Если запись находится в ожидании кворума (или записи на диск, что очень
		// странно и будет далее проверено в нити, в которую будет передано управление)
		//
		if (le->worker)
		{
			say_debug ("%s: resume worker of entry_scn:%"PRIi64, __func__, le->entry_scn);

			//
			// Здесь сначала будет передано управление ожидающей нити, а уже затем
			// вернётся сюда, поэтому фиксируем запись до передачи управления ждущей
			// нити, так как она должна просто вернуть соответствующий код вызывающему
			// коду и больше ничего не делать
			//
			resume (le->worker, NULL);
		}
	}

	//
	// Мы не можем "поджать голову" лога, если в данный момент запущена хотя бы
	// одна нить синхронизации данных, так как "голова" может быть использована
	// в них
	//
	for (int i = 0; i < nelem (_self->catchup); ++i)
	{
		if (_self->catchup[i])
			return _self->commited;
	}

	//
	// Поскольку нет ни одной нити, которая могла бы использовать закоммиченные
	// записи, то их можно безопасно удалить из памяти, при нормальной работе
	// они больше не нужны
	//
	struct log_entry* le;
	struct log_entry* tmp;
	TAILQ_FOREACH_SAFE (le, &_self->log, link, tmp)
	{
		//
		// Заканчиваем, как только добрались до последней закоммиченной записи.
		// Её саму оставляем в логе для конструирования новых связных записей
		//
		if (le == _self->commited)
			break;

		//
		// Здесь у записи не должно быть ждущей нити, она должна завершиться до
		// удаления закоммиченных записей
		//
		assert (le->worker);

		//
		// Здесь нельзя пользоваться log_entry_discard, потому что там будет
		// проверяться, что это последняя запись лога и она имеет статус
		// удалённой, а мы удаляем актуальные записи из памяти с "головы"
		//
		TAILQ_REMOVE (&_self->log, le, link);
		sfree (le);
	}

	//
	// Возвращаем запись, до которой удалось закоммитить лог
	//
	return _self->commited;
}

/**
 * @brief Проверяем, что запись с SCN, предшествующим добавляемой записи, есть в
 *        нашем логе
 *
 * То есть данная функция проверяем, что логи на данном фолловере и лидере совпадают
 * вплоть до записи, предшествующей добавляемой.
 *
 * @return *  1 - если запись с заданным SCN есть в логе и это та же самая запись,
 *                что и на лидере (совпадают выборные циклы);
 *         *  0 - если запись с заданным SCN есть в логе и это не та же самая запись,
 *                что и на лидере (различаются выборные циклы);
 *         * -1 - если записи с заданным SCN нет в логе.
 */
static int
raft_log_match (struct Raft* self, i64 _prev_entry_scn, i64 _prev_entry_term)
{
	//
	// Последняя запись в нашем логе
	//
	struct log_entry* prev_le = TAILQ_LAST (&self->log, log_tailq);

	//
	// Ищем запись с таким же @a entry_scn, что и у записи, предшествующей
	// добавляемой записи
	//
	while (prev_le && (prev_le->entry_scn > _prev_entry_scn))
		prev_le = TAILQ_PREV (prev_le, log_tailq, link);

	//
	// Если такая запись найдена, то проверяем совпадение выборных циклов
	//
	if (prev_le && (prev_le->entry_scn == _prev_entry_scn))
		return prev_le->entry_term == _prev_entry_term;

	//
	// Логи на фолловере и на лидере не совпадают
	//
	return -1;
}

/**
 * @brief Добавить новую запись в лог/журнал
 */
static int
raft_append_entries (Raft* _self, int _state, i64 _leader_commit, i64 _prev_entry_term, i64 _entry_scn, i64 _entry_term, u16 _tag, u32 _len, const void* _data)
{
	//
	// Проверяем корректность параметров
	//
	assert (_entry_scn  > 0);

	//
	// Количество сохранённых в журнале записей (0 - при ошибке и 1 - при успехе)
	//
	int result = 0;

	//
	// Проверяем сходимость логов фолловера и лидера
	//
	int match = raft_log_match (_self, _entry_scn - 1, _prev_entry_term);

	//
	// Если логи фолловера и лидера имеют общую точку (схождения)
	//
	if (match == 1)
	{
		//
		// Добавляем запись в наш лог (здесь же при необходимости будет выполнено
		// усечение нашего лога до точки схождения)
		//
		struct log_entry* le = raft_log_entry_append (_self, _state, _leader_commit, _prev_entry_term, _entry_scn, _entry_term, _tag, _len, _data);

		//
		// Если данная запись уже ранее сохранялась в журнале (это может происходить,
		// когда лидер синхронизирует свой лог с логами фолловеров сразу после
		// перевыборов)
		//
		if (le->state&LOG_ENTRY_PERSIST)
		{
			result = 1;
		}
		else
		{
			//
			// Если запись ещё не была сохранена в журнале, то делаем это
			//
			result = raft_log_entry_persist (_self, le);

			//
			// Если запись сохранить не удалось, то удаляем запись из лога
			// и сообщаем лидеру, что запись добавить не удалось
			//
			// FIXME: может надо различать неудачу в сохранении записи в журнале
			//        и несовпадение логов, так как в случае неудачи сохранения
			//        лидеру бесполезно пытаться для синхронизации с данным
			//        фолловером передавать ему более ранние записи, так как
			//        мы попадём в бесконечный цикл - запись - ошибка, откат -
			//        подтверждение, снова запись - ощибка и так далее
			//
			if (result == 0)
				raft_log_entry_discard (_self, le);
		}

		//
		// Если запись успешно сохранена, то запускаем подтверждение тех записей,
		// для которых лидер собрал кворум
		//
		// Это можно делать только если мы смогли сохранить запись в логе, так
		// как это собственно и есть запись коммита
		//
		if (result != 0)
			raft_log_commit_to (_self, le->leader_commit);
	}
	else
	{
		//
		// Здесь мы оказываемся, если логи фолловера и лидера не имеют точки схождения,
		// например потому, что лог лидера сильно ушёл вперёд. В этом случае лидер
		// должен откатываться в своём логе и повторять попытку добавления более ранних
		// записей в надежде найти таки точку схождения логов. Если это не получилось,
		// то это значит, что логи фолловера и лидера слишком сильно разошлись и
		// фолловер должен попытаться перезагрузить данные с лидера (это реализуется
		// отдельным запросом от лидера к фолловеру RAFT_PULL_ENTRIES)
		//

		say_debug2 ("%s: log mismatch - prev entry scn:%"PRIi64", prev entry term:%"PRIi64", tag:%s : %s",
					__func__, _entry_scn - 1, _prev_entry_term, xlog_tag_to_a (_tag),
					((match == 0) ? "prev entry entry term not equal" : "prev entry scn not found"));
	}

	return result;
}

/**
 * @brief Отправить заданному фолловеру запрос на самостоятельную
 *        синхронизацию данных с лидером
 */
static void
raft_request_pull_entries (Raft* _self, int _peer_id)
{
	//
	// Сообщение состоит только из заголовка без данных
	//
	struct iproto msg = { .msg_code = RAFT_PULL_ENTRIES, .shard_id = _self->id, .data_len = 0 };

	//
	// Список рассылки запроса (в данной процедуре он будет состоять из
	// одного фолловера)
	//
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	//
	// Отправить запрос на самостоятельную синхронизацию фолловера с лидером
	//
	iproto_mbox_send (&mbox, _self->remotes[_peer_id], &msg, NULL, 0);

	//
	// Ждём здесь бесконечно долго, пока фолловер не закончит синхронизацию
	// или связь с ним не оборвётся
	//
	// Таймаут здесь выставить невозможно, так как мы не знаем, сколько времени
	// продлится синхронизация
	//
	mbox_wait (&mbox);

	//
	// Вычищаем список рассылки запроса
	//
	iproto_mbox_release (&mbox);
}

/**
 * @brief Отправка запроса на добавление заданной записи заданному фолловеру
 */
static int
raft_log_entry_send (Raft* _self, int _peer_id, struct log_entry* _le)
{
	//
	// Если мы не являемся лидером, то отправлять записи логов
	// не наше дело
	//
	if (_self->role != LEADER)
		return -3;

	//
	// Предыдущая запись в логе относительно отправляемой
	//
	struct log_entry* prev_le = TAILQ_PREV (_le, log_tailq, link);

	//
	// Такая запись обязательно должна быть. Если её нет, то мы не
	// можем отправить запись, так как лог закончился
	//
	if (!prev_le)
		return -2;

	say_debug ("%s: term:%"PRIi64" scn:%"PRIi64" prev_enrty_scn:%"PRIi64" prev_entry_term:%"PRIi64,
			   __func__, _self->term, _self->scn, prev_le->entry_scn, prev_le->entry_term);

	//
	// Заполняем заголовок сообщения
	//
	struct msg_append_entries msg;
	msg_append_entries_init (&msg, _self, _le);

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
	iproto_mbox_send (&mbox, _self->remotes[_peer_id], &msg.header.iproto, &iov, 1);

	//
	// Ждём ответ от фолловера
	//
	int vote = raft_wait_for_replies (_self, &mbox, 1, 1, cfg.nop_hb_delay/3);

	//
	// Вычищаем список рассылки запроса
	//
	iproto_mbox_release (&mbox);

	//
	// Результат выполнения запроса
	//
	return vote;
}

/**
 * @brief Процедура синхронизации логов лидера и заданного фолловера
 */
static void
raft_catchup (va_list _ap)
{
	Raft* self  = va_arg (_ap, Raft*);
	int peer_id = va_arg (_ap, int);

	struct log_entry* le = NULL;

	//
	// Устанавливаем себя как нить синхронизации данных с фолловером
	//
	self->catchup[peer_id] = fiber;

again:
	//
	// Отправляем наш лог на фолловер начиная с последней записи в нём
	// до тех пор, пока фолловер не сообщит, что он смог с нами
	// синхронизироваться
	//
	for (le = TAILQ_LAST (&self->log, log_tailq); le;)
	{
		//
		// Отправляем запрос на добавление записи лога на фолловер
		//
		int ret = raft_log_entry_send (self, peer_id, le);

		//
		// Если не удалось отправить запись, но при этом мы остались лидером,
		// то продолжаем попытки. Если лидерство потеряли, то прерываем цикл
		// отправки сообщений
		//
		if (ret == -1)
		{
			if (self->role == LEADER)
				continue;
			break;
		}

		//
		// Если запись успешно добавлена на фолловер, то прерываем цикл,
		// так как мы нашли точку схождения нашего лога и лога фолловера
		// с которой можно начать синхронизацию
		//
		if (ret == 1)
			break;

		//
		// Если это была последняя запись в нашем логе, то сообщаем фолловеру
		// о том, чтобы он сам синхронизировался с нашим логом, так как у нас
		// больше нет данных для синхронизации. После получения ответа переходим
		// к повторной попытке синхронизации логов
		//
		// Пока фолловер не закончит синхронизацию и не пришлёт ответ мы здесь
		// будет ждать
		//
		if (ret == -2)
		{
			raft_request_pull_entries (self, peer_id);
			goto again;
		}

		//
		// Если в процессе отправки данных мы перестали быть лидером, то больше
		// никаких попыток отправить записи делать не надо, теперь мы их должны
		// получать от нового лидера или бороться за право стать им в рамках
		// нового электорального цикла
		//
		if (ret == -3)
			goto exit;

		//
		// Переходим к предыдущей записи в списке здесь, так как выше надо
		// пробовать повторить отправку этой же записи
		//
		le = TAILQ_PREV (le, log_tailq, link);
	}

	//
	// Если фолловер сообщил, что на каком то этапе ему удалось с нами
	// синхронизироваться, то отправляем ему все записи, которые оказались
	// в логе после синхронизированной (как те, что не удалось ранее
	// синхронизировать, так и те, что появились в логе уже после запуска
	// процедуры синхронизации)
	//
	for (le = TAILQ_NEXT (le, link); le;)
	{
		//
		// Отправляем запрос на добавление записи лога на фолловер
		//
		int ret = raft_log_entry_send (self, peer_id, le);

		//
		// Если никакого ответа получено не было, но при этом мы остались
		// лидером, то повторяем отправку запроса на добавление этой же
		// записи лога
		//
		if (ret == -1)
		{
			if (self->role == LEADER)
				continue;
			break;
		}

		//
		// Если запись не удалось добавить, то прерываем цикл отправки
		//
		// FIXME: не понятно, что здесь делать, возможно надо опять повторять
		//        цикл синхронизации, а не выходить
		//
		if (ret != 1)
			break;

		//
		// Переход к следующей записи делаем здесь, так как нам нужно выше
		// делать повтор отправки записи, что не получится, если данный
		// переход делать в for
		//
		le = TAILQ_NEXT (le, link);
	}

exit:
	//
	// Разрешаем повторный запуск процедуры синхронизации логов
	//
	self->catchup[peer_id] = NULL;
}

static int
raft_wait_for_replies (Raft* _self, struct iproto_mbox* _mbox, int _quorum, int _total, ev_tstamp _timeout)
{
	//
	// Время, до которого будем ждать прихода ответов
	//
	ev_tstamp wait_deadline = ev_now () + _timeout;

	//
	// Таймер для фиксации таймаута на ожидание ответов
	//
	ev_timer timeout;
	//
	// Если задан таймаут ожидания ответов, то настраиваем таймер
	//
	if (_timeout > 0)
	{
		timeout = (ev_timer){ .coro = 1 };

		ev_timer_init  (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	//
	// Число ответов об успешном выполнении запроса
	//
	int vote_count = 0;

	//
	// Общее число полученных ответов
	//
	int reply_count = 0;

	//
	// Добавляем себя в список нитей, которые будут ожидать получения
	// ответов на данном @a _mbox и просыпаться на каждый полученный
	// ответ, так как нам нужно только набрать кворум, а не ожидать
	// ответы от всех тех, кому был отправлен запрос
	//
	struct mbox_consumer consumer = { .fiber = fiber, .msg_count = 1 };
	LIST_INSERT_HEAD (&_mbox->consumer_list, &consumer, conslink);

	//
	// Начинаем обработку ответов на @a _mbox до тех пор, пока не будет
	// не будут обработаны все сообщения в очереди или не будет набран
	// необходимый кворум с учётом максимально возможного количества
	// ответов
	//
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
				// Перенастраивает таймер на новый таймаут, если надо
				//
				if (new_timeout < _timeout)
				{
					ev_timer_stop  (&timeout);
					ev_timer_init  (&timeout, (void*)fiber, new_timeout, 0);
					ev_timer_start (&timeout);
				}
			}

			//
			// Переходим в режим ожидания ответов. Если таймаут изначально не
			// был задан, то ждём бесконечно
			//
			void* y = yield ();

			//
			// Если ожидание завершилось по внешнему запросу или внутреннему таймеру
			//
			if (!y || (y == &timeout))
			{
				//
				// Если ожидание завершилось по внешнему запросу, то сбрасываем
				// число собранных ответов
				//
				if (!y)
					vote_count = -1;

				//
				// В любом случае отменяем режим ожидание для данной нити и
				// завершаем обработку ответов, сколько их к этому времени
				// получено, столько и получено
				//
				fiber_cancel_wake (fiber);
				break;
			}

			//
			// Здесь убеждаемся, что нас не разбудили напрасно и в списке
			// есть сообщение
			//
			assert (TAILQ_FIRST (&_mbox->msg_list));
		}

		//
		// Общее число полученных ответов включая сообщения о неуспешных
		// выполнениях запроса
		//
		++reply_count;

		//
		// Извлекаем полученное сообщение из очереди
		//
		struct iproto* msg = iproto_mbox_get (_mbox);

		//
		// Декодируем ответ из сообщения
		//
		struct msg_reply* reply = msg ? msg_get_reply (msg) : NULL;

		//
		// Если получен не ответ, а что-то странное, то переходим к ожиданию
		// и обработке следующего ответа
		//
		if (!reply)
			continue;

		//
		// Что-то странное - получили ответ от самого себя
		//
		assert (reply->header.peer_id != _self->peer_id);

		//
		// Если получен ответ от нового лидера, то сбрасываем накопленное
		// число ответов и завершаем их обработку. Сами при этом переходим
		// в режим фолловера и ждём следующего выборного цикла или прихода
		// сообщений от нового лидера
		//
		if (raft_check_term (_self, reply->header.term) > 0)
		{
			vote_count = -1;
			break;
		}

		//
		// Собираем число успешных ответов на запрос
		//
		vote_count += !!reply->result;

		//
		// Если запрос был на добавление новой записи на фолловеры и был
		// получен ответ о неуспешности выполнения запроса и мы остаёмся
		// лидером
		//
		if ((msg->msg_code == RAFT_APPEND_ENTRIES) && !reply->result && (_self->role == LEADER))
		{
			//
			// Запускаем задачу синхронизации нашего лога и лога фолловера, который
			// не смог добавить запись
			//
			if (!_self->catchup[reply->header.peer_id])
				fiber_create ("raft/catchup", raft_catchup, _self, (int)reply->header.peer_id);
		}
	}
	while (!TAILQ_EMPTY (&_mbox->msg_list) || ((vote_count < _quorum) && (reply_count < _total)));

	say_debug2 ("%s: %i replies, %i votes", __func__, reply_count, vote_count);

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
	// Возвращаем число собранных успешных ответов на запрос
	//
	return vote_count;
}

/**
 * @brief Сохранить запись в журнал и подтвердить её кворумом по заданному
 *        списку
 */
static int
_raft_log_entry_commit (Raft* _self, struct log_entry* _le, struct iproto_egress_list* _remotes_list, int _remote_count)
{
	//
	// Проверяем статус записи
	//
	assert (!(_le->state&LOG_ENTRY_DELETED));
	assert (!(_le->state&LOG_ENTRY_DUMMY));

	//
	// Если запись ещё не сохранена в журнале, то пытаемся её туда записать.
	// Если не удалось, то и кворум собирать бессмысленно
	//
	if (!(_le->state&LOG_ENTRY_PERSIST) && (raft_log_entry_persist (_self, _le) != 1))
	{
		//
		// Запись не сохранена, убираем её из лога
		//
		// Здесь будет так же проверено, что это последняя запись
		// в логе
		//
		raft_log_entry_discard (_self, _le);

		//
		// Переходим в режим фолловера, так как без работающего журнала
		// мы не можем быть лидером
		//
		raft_as_follower (_self);

		return -1;
	}

	//
	// Здесь запись обязательно уже должна быть в журнале
	//
	assert (_le->state&LOG_ENTRY_PERSIST);

	//
	// Число дополнительных голосов к голосу лидера для обеспечения
	// простого большинства
	//
	int q = quorum (_remote_count);

	//
	// Число подтверждений
	//
	int votes = 0;

	//
	// Если надо у кого-то ещё получить подтверждение
	//
	if (q > 0)
	{
		//
		// Список рассылки для подтверждения записи
		//
		struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

		//
		// Сообщение для фолловеров
		//
		struct msg_append_entries msg;
		msg_append_entries_init (&msg, _self, _le);

		//
		// Данные записи, которые будут присоединены к сообщению
		//
		struct iovec iov = { .iov_base = _le->data, .iov_len = _le->len };

		//
		// Рассылаем сообщение фолловерам
		//
		iproto_mbox_broadcast (&mbox, _remotes_list, &msg.header.iproto, &iov, 1);

		//
		// Ждём ответа от фолловеров
		//
		// Ждать дольше бессмысленно, так как фолловеры уже начали договариваться
		// о новом лидере
		//
		_le->worker = fiber;
		votes = raft_wait_for_replies (_self, &mbox, q, _remote_count, cfg.nop_hb_delay/3);
		_le->worker = NULL;

		//
		// Вычищаем список рассылки, он больше не нужен
		//
		iproto_mbox_release (&mbox);
	}

	//
	// Если собрали кворум на запись
	//
	if (votes >= q)
	{
		//
		// Подтверждаем все записи до текущей включительно
		//
		// Здесь будут вызваны все предыдущие записи, ожидающие кворума, с
		// прерванным ожиданием на таймауте (соответственно они пойдут по
		// следующей ветке условия). При этом в log_commit такие записи
		// к моменту вызова ожидающих нитей будут помечены как закоммиченные
		//
		raft_log_commit_to (_self, _le->entry_scn);
		//
		// Всё должно быть закоммичено до текущей записи включительно
		//
		assert (_le == _self->commited);

		return 1;
	}
	//
	// Здесь либо мы не набрали кворум, либо сменился лидер, либо набрала
	// кворум одна из последующих записей
	//
	else
	{
		//
		// Одна из следующих записей собрала кворум и соответственно, нас
		// вызвала процедура подтверждения записей (log_commit_to). В этом
		// случае себя мы тоже подтверждаем, так как все записи перед
		// подтверждённой тоже могут быть подтверждены (пусть даже они сами
		// ещё не собрали кворум - это уже не важно), а мы можем оставаться
		// лидером, так как пусть и с периодическими проблемами, но кворум
		// собираем
		//
		// FIXME: хотя с учётом того, что обмен данными идёт по TCP/IP такое
		//        развитие событий представляется странным, так что выводим
		//        предупреждение в лог, чтобы можно было понаблюдать за
		//        возникновением таких событий
		//
		if (_self->commited->entry_scn >= _le->entry_scn)
		{
			say_warn ("commit entry with scn:%"PRIi64" by followed entry", _le->entry_scn);

			return 1;
		}
	}

	//
	// Переходим в режим фолловера, так как без возможности собрать
	// кворум мы не можем быть лидером
	//
	raft_as_follower (_self);

	return votes;
}

/**
 * @brief Сохранить запись в журнал и подтвердить её кворумом
 */
static int
raft_log_entry_commit (Raft* _self, struct log_entry* _le)
{
	//
	// Это может сделать только лидер
	//
	assert (_self->role == LEADER);

	//
	// Коммитим запись по списку фолловеров текущей конфигурации
	//
	return _raft_log_entry_commit (_self, _le, &_self->remotes_list, _self->remote_count) > 0;
}

/**
 * @brief Запросить голос у других инстансов кластера
 */
static int
raft_vote_request (Raft* _self, int _q)
{
	//
	// Это может сделать только кандидат
	//
	assert (_self->role == CANDIDATE);

	//
	// Последняя запись в нашем логе
	//
	struct log_entry* last = TAILQ_LAST (&_self->log, log_tailq);
	//
	// Она обязательно должна быть сохранёна в журнале на диске, не
	// быть удалённой и не являться ничем, кроме записи APPEND_ENTRY
	// (@a entry_scn > 0)
	//
	assert (last->entry_scn > 0);
	assert (last->state&LOG_ENTRY_PERSIST);
	assert (!(last->state&LOG_ENTRY_DELETED));

	//
	// Пока подтвердил только лидер
	//
	int votes = 0;

	//
	// Если требуется получить подтверждение ещё от кого-то кроме лидера
	//
	if (_q > 0)
	{
		//
		// Формируем запрос на голосование
		//
		struct msg_request_vote msg;
		memset (&msg, 0, sizeof (msg));
		msg.header.iproto.msg_code = RAFT_REQUEST_VOTE;
		msg.header.iproto.shard_id = _self->id;
		msg.header.iproto.data_len = sizeof (msg) - sizeof (msg.header.iproto);
		msg.header.version         = g_proto_version;
		msg.header.peer_id         = _self->peer_id;
		msg.header.term            = _self->term;
		msg.last_entry_scn         = last->entry_scn;
		msg.last_entry_term        = last->entry_term;

		say_debug2 ("%s: term:%"PRIi64" last_entry_scn:%"PRIi64" last_entry_term:%"PRIi64,
					__func__, msg.header.term, msg.last_entry_scn, msg.last_entry_term);

		//
		// Список, на котором будем ожидать получение ответов от
		// получателей запроса
		//
		struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

		//
		// Рассылаем запрос по всему списку потенциальных фолловеров
		//
		iproto_mbox_broadcast (&mbox, &_self->remotes_list, &msg.header.iproto, NULL, 0);

		//
		// Ждём ответ от потенциальных фолловеров
		//
		votes = raft_wait_for_replies (_self, &mbox, _q, _self->remote_count, cfg.nop_hb_delay/3);

		//
		// Вычищаем список ожидания ответов
		//
		iproto_mbox_release (&mbox);
	}

	//
	// Возвращаем число отданных за нас голосов вместе с лидером
	//
	return votes;
}

/**
 * @brief Получить подтверждение на новую конфигурацию
 *
 * Новая конфигурация фиксируется двумя сообщениями - shard_alter и nop. Причём nop
 * должен идти после того как shard_alter будет закоммичен, чтобы конфигурация была
 * реально применена на фолловерах, а не только на лидере.
 *
 * При этом обе команды должны получить большинство на обеих конфигурациях (старой и
 * новой), только после этого смену конфигурации можно считать успешно завершённой.
 *
 * Лидеры обеих конфигураций должны присутствовать и в старой и в новой конфигурации
 * обеспечивая их связность по данным. Повторные рассылки записей на инстансы, которые
 * входят в обе конфигурации и уже ранее их получали полностью безопасны в силу
 * реализуемого протокола.
 *
 * Учитываем то, что у нас конфигурация может меняться только переупорядочиванием
 * списка или добавлением/удалением одного элемента. Причём при добавлении/удалении
 * элементов лидер (первый элемент списка) всегда остаётся. Поэтому можно не связываться
 * с двумя списками, а работать с одним - содержащим наибольшее количество элементов.
 */
static void
raft_sop_commit (va_list _ap)
{
	//
	// Шард, для которого сохраняется конфигурация
	//
	Raft* self = va_arg (_ap, Raft*);

	//
	// Указываем, что началось распространение новой конфигурации
	//
	self->commit_sop = fiber;

	//
	// Копируем сохраняемую конфигурацию на стек, так как мы будем запускаться в
	// отдельной нити и нам нужно, чтобы данная область памяти не была изменена
	// параллельно
	//
	struct shard_op* psop = va_arg (_ap, struct shard_op*);
	u8 bsop[sopsz (psop)];
	struct shard_op* sop = (struct shard_op*)memcpy (bsop, psop, sopsz (psop));

	//
	// FIXME: здесь надо собрать обобщённую конфигурацию, содержащую все элементы,
	//        которые есть в обеих конфигурациях. С учётом того, что списки могут
	//        отличаться не более чем на один элемент (добавленный или удалённый),
	//        то можно использовать только одну конфигурацию. По ней надо создать
	//        список, аналогичный я self->remotes_list и использовать его и для
	//        распространения новой конфигурации и затем коммита её рассылкой
	//        последующего nop
	//
	struct iproto_egress_list remotes_list;
	int remote_count = 0;

	//
	// Результат выполнения коммита записи
	//
	int res = 0;

	//
	// Запись о конфигурации
	//
	{
		//
		// Последняя запись в логе (не важно, сохранённая на диск и подтверждённая
		// кворумом или нет)
		//
		struct log_entry* prev_le = TAILQ_LAST (&self->log, log_tailq);

		//
		// Создаём запись о конфигурации в собственном логе
		//
		struct log_entry* le = raft_log_entry_alloc (self, 0, self->commited->entry_scn, prev_le->entry_term, prev_le->entry_scn + 1,
												self->term, shard_alter|TAG_SYS, sopsz (sop), sop);

		//
		// Пытаемся подтвердить распространение конфигурации на большинство
		// инстансов шарда
		//
		while ((res = _raft_log_entry_commit (self, le, &remotes_list, remote_count)) == 0)
			;
	}

	//
	// Запись с подтверждением изменения конфигурации рассылаем по тому же
	// списку. К этому моменту мы уже можем потерять свою роль лидера, если
	// распространённая конфигурация соответствует принудительную смену
	// лидера
	//
	if (res > 0)
	{
		//
		// Последняя запись в логе (не важно, сохранённая на диск и подтверждённая
		// кворумом или нет)
		//
		struct log_entry* prev_le = TAILQ_LAST (&self->log, log_tailq);

		//
		// Создаём запись о конфигурации в собственном логе
		//
		struct log_entry* le = raft_log_entry_alloc (self, 0, self->commited->entry_scn, prev_le->entry_term, prev_le->entry_scn + 1,
												self->term, nop|TAG_SYS, 0, NULL);

		//
		// Пытаемся подтвердить ранее распространную конфигурацию на большинстве
		// инстансов шарда
		//
		// _commit_log_entry так же выполнит однократную запись в журнал
		// и, если надо, многократную попытку собрать кворум. После сбора
		// кворума данная конфигурация будет подтверждена локально на
		// лидере и будет подтверждена как только будет создана и разослана
		// следующая запись на большинстве фолловеров
		//
		// Это так же подтвердит, что и все предыдущие записи так же были
		// в итоге распространены на большинство инстансов шарда и можно
		// переходить к нормальной работе (распространены возможно с
		// помощью запуска нитей catchup)
		//
		while ((res = _raft_log_entry_commit (self, le, &remotes_list, remote_count)) == 0)
			;
	}

	self->commit_sop = NULL;
}

/**
 * @brief Индекс пира в данной конфигурации шарда
 *
 * FIXME: объединить с peer_idx из log_io_recovery.m
 */
static int
peer_idx (const struct shard_op* _sop, const char* _peer)
{
	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strncmp (_sop->peer[i], _peer, sizeof (_sop->peer[i])) == 0)
			return i;
	}

	return -1;
}

/**
 * @brief Поменять местами два пира в заданной конфигурации
 *
 * FIXME: объединить с таким же кодом в log_io_recovery.m
 */
static void
swap (struct shard_op* _sop, int _i, int _j)
{
	assert ((_i > -1) && (_j > -1));

	if (_i != _j)
	{
		char tmp[sizeof (_sop->peer[_i])];
		strncpy (tmp, _sop->peer[_i], sizeof (tmp));
		strncpy (_sop->peer[_i], _sop->peer[_j], sizeof (_sop->peer[_i]));
		strncpy (_sop->peer[_j], tmp, sizeof (tmp));
	}
}

/**
 * @brief Отдельная нить, реализующая цикл перевыборов лидера
 */
static void
raft_election (va_list _ap)
{
	Raft* self = va_arg (_ap, Raft*);
	//
	// Запустить нить голосования можно только один раз на один шард
	//
	assert (self->election == NULL);

	self->election = fiber;
	fiber->ushard = self->id;

	//
	// FIXME: надо предусмотреть завершение цикла. Это необходимо, если
	//        шард надо будет удалять из памяти, например при изменении
	//        конфигурации
	//
	for (;;)
	{
		//
		// Обновляем время, до которого лидер должен подтвердить свои
		// полномочия. В случае, если мы сами являемся лидером это не
		// особо актаульно, но для общности реализуем
		//
		raft_update_deadline (self);

		//
		// Если мы являемся лидером, то просто ждём до конца выборного цикла
		// или пока нас явно не прервут
		//
		// В алгоритме RAFT предусмотрена периодическая рассылка APPEND_ENTRY
		// сообщений. Однако у нас на уровне Recovery реализована рассылка
		// nop-сообщений в случае если лидер шарда в течении прериода, заданного
		// в cfg.nop_hb_delay, не получает сообщений на модификацию данных от
		// пользователей. То есть у нас лидер и так рассылает сообщения
		// APPEND_ENRTY не реже, чем раз в cfg.nop_hb_delay, поэтому дополнительно
		// специальную рассылку таких сообщений не делаем. Всё, что нужно - это
		// так двигать self->deadline, чтобы она гарантировано охватывала отправку
		// nop. Это реализовано в update_deadline
		//
		if (self->role == LEADER)
		{
			fiber_sleep (self->deadline - ev_now ());
			continue;
		}

		//
		// Если мы являемся фолловером
		//
		if (self->role == FOLLOWER)
		{
				//
				// Ждём до конца текущего выборного цикла
				//
				fiber_sleep (self->deadline - ev_now ());

				//
				// Если лидер подтверждает свои полномочия
				//
				// При принудительной смене конфигурации мы здесь можем стать лидером,
				// поэтому циклиться здесь нельзя, а надо снова проверить свою роль.
				// Однако при принудительной смене конфигурации нам текущий лидер
				// будет присылать сообщения в текущем выборном цикле, поэтому данное
				// условие всегда будет выполняться
				//
				if (self->deadline > ev_now ())
					continue;

				//
				// Если лидер не подтвердил свои полномочия в заданный срок, то
				// переходим в режим кандидата в лидеры и переходим к перевыборам
				//
				self->role = CANDIDATE;
		}

		//
		// Здесь мы являемся/стали кандидатом
		//
		assert (self->role == CANDIDATE);

		//
		// Обновляем время ожидания подтверждения полномочий от лидера (здесь
		// это по сути время ожидания завершения перевыборов в случае сбоя у
		// нас) и переходим к голосованию
		//
		raft_update_deadline (self);

		//
		// Начинаем перевыборы тем, что увеличиваем номер выборного цикла, в
		// котором собираемся стать лидером
		//
		++self->term;
		//
		// ... сбрасываем идентификатор текущего лидера (реальным лидером мы
		// станем в [self alter:sop] при применении изменённой конфигурации,
		// которую потвердили остальные инстансы)
		//
		self->leader_id = -1;
		//
		// ... и голосуем сами за себя
		//
		self->voted_for = self->peer_id;
		//
		// Сохранение выбора в журнале нужно, чтобы при перезагрузке в процессе
		// перевыборов голос данного инстанса не менялся
		//
		// Поскольку мы сохраняем в журнале запись, которая является локальной
		// для каждого инстанса, то делаем это со специальным тэгом. Другого
		// решения здесь придумать не получилось. В самом RAFT-алгоритме этот
		// вопрос не продуман и никак не решается, скорее всего потому, что
		// нарушает стройную концепцию - только лидер пишет в журнал
		//
		// Заодно проверяем работоспособность нашего локального журнала и,
		// соответственно, нашу возможность в принципе быть лидером
		//
		if (write_to_wal_voted_for ([self id], [self scn], self->term, self->voted_for) != 1)
		{
			//
			// Если запись в журнал выполнить не удалось, то становимся фолловером
			// с неопределённым выбором и переходим к ожиданию завершения выборов
			// в данном выборном цикле
			//
			raft_as_follower (self);
			continue;
		}

		//
		// Число дополнительных голосов к голосу кандидата для обеспечения простого
		// большинства
		//
		int q = quorum (self->remote_count);

		//
		// Запрашиваем голоса у других инстансов шарда
		//
		int votes = raft_vote_request (self, q);

		//
		// В процессе обработки ответов мы можем стать фолловером, это означает,
		// что другой инстанс стал лидером, переходим к циклу ожидания подтверждений
		// полномочий от лидера
		//
		if (self->role != CANDIDATE)
			continue;

		//
		// Если мы остались кандидатом и за нас проголосовало большинство инстансов
		// кластера
		//
		if (votes >= q)
		{
			say_debug2 ("%s: quorum reached v/q:%i/%i", __func__, votes + 1, q + 1);

			//
			// Копируем текущую конфигурацию шарда на стек
			//
			struct shard_op* psop = [self snapshot_header];
			u8 bsop[sopsz (psop)];
			struct shard_op* sop = (struct shard_op*)memcpy (bsop, psop, sopsz (psop));;

			//
			// Ищем себя в конфигурации
			//
			int i = peer_idx (sop, cfg.hostname);
			//
			// Устанавливаем себя в качестве мастера
			//
			swap (sop, 0, i);

			//
			// Когда на конфигурацию будет получен кворум, то это значит, что
			// она успешно применится apply_data и там же будет выполнена
			// настройка маршрута и установка самого себя как лидера
			//
			fiber_create ("raft/commit_sop", raft_sop_commit, self, sop);
		}

		//
		// Здесь мы ещё являемся кандидатом либо потому, что нам не подтвердили выбор,
		// либо потому, что ещё не разослана новая конфигурация. Нам надо дождаться,
		// когда придёт подтверждение новой конфигурации и установка нас как лидера
		//
		// FIXME: а что будет, если не будет подтверждения и мы останемся кандидатом
		//        после завершения голосования?
		//
		fiber_sleep (self->deadline - ev_now ());

		//
		// Чистим память нашей нити от всего, что насоздавали в процессе перевыборов
		//
		prelease (fiber->pool);
	}
}

/**
 * @brief Обработка запроса на голосование от кандидата
 */
static void
vote_request_handler (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft* self = msg_get_raft (_msg);

	//
	// При ошибке макро MSG_CHECK сам вызывает return
	//
	struct msg_request_vote* request = MSG_CHECK (self, _wbuf, struct msg_request_vote, _msg);

	say_debug2 ("%s: term:%"PRIi64" last_log_scn:%"PRIi64" last_log_term:%"PRIi64,
				__func__, request->header.term, request->last_entry_scn, request->last_entry_term);

	say_debug3 ("%s: peer:%s op:0x%x sync:%u req_term:%"PRIi64, __func__,
				net_fd_name (container_of (_wbuf, struct netmsg_io, wbuf)->fd),
				_msg->msg_code, _msg->sync, request->header.term);

	//
	// В любом случае обновляем время до следующего выборного цикла,
	// чтобы у нас не сработал таймаут ожидания подтверждений
	// полномочий от лидера. Мы в данном перевыборном цикле так или
	// иначе уже поучаствуем, но уже не в роли кандидата
	//
	raft_update_deadline (self);

	//
	// По умолчанию мы не голосуем за кандидата
	//
	int result = 0;

	//
	// Если мы уже участвовали в данных перевыборах, то наш ответ кандидату
	// не меняется
	//
	// Проверять голосовали ли мы на данных выборах не имеет смысла, так
	// как если не голосовали, то наш выборный срок по определению должен
	// быть меньше выборного срока кандидата, а если они равны, то мы тем
	// или иным образом уже проголосовали. Так же не имеет смысла проверять
	// наш статус - кандидат или фолловер
	//
	if (self->term == request->header.term)
	{
		result = (self->voted_for == request->header.peer_id) ? 1 : 0;
	}
	//
	// Если выборный цикл кандидата больше нашего, то голосуем как фолловер,
	// так как данный кандидат успел заявиться на выборы раньше нас
	//
	else if (self->term < request->header.term)
	{
		//
		// Последняя запись в нашем логе
		//
		struct log_entry* last = TAILQ_LAST (&self->log, log_tailq);

		//
		// Проверяем, что кандидат, запросивший голосование, может для
		// нас стать лидером
		//
		// <= при сравнении индексов логов потому, что из двух равных
		// выигрывает тот, кто первый запросил голосование
		//
		bool can_be = (last->entry_term < request->last_entry_term) ||
					  ((last->entry_term == request->last_entry_term) &&
					   (last->entry_scn <= request->last_entry_scn));

		//
		// Если мы можем проголосовать за кандидата
		//
		if (can_be)
		{
			//
			// Отмечаем, то на данных перевыборах мы проголосовали и свой голос
			// и роль больше менять не можем
			//
			// Учитываем, что мы проголосовали даже в том случае, если ничего
			// не смогли записать в журнал, поскольку в этом случае мы не можем
			// голосовать ни за кого, так как не можем участвовать в кворуме.
			// Таким образом решается проблема если кластер развалился на две
			// части в одной из которых на один инстанс больше, но при этом в
			// большей части один из инстансов не может работать из-за проблем
			// с диском. В этом случае ни в одной части ни один кандидат не
			// соберёт большинство и, следовательно, перевыборы не состоятся ни
			// в одной из частей, как и должно быть
			//
			// Используем check_term в том числе и ради побочных эффектов
			// перехода на новый выборный цикл
			//
			raft_check_term (self, request->header.term);

			//
			// Если наш голос успешно записан в журнал, то голосуем за кандидата
			//
			if (write_to_wal_voted_for ([self id], [self scn], request->header.term, request->header.peer_id) == 1)
			{
				self->voted_for = request->header.peer_id;
				result = 1;
			}
		}

		say_debug2 ("%s: last->entry_scn:%"PRIi64" last->entry_term:%"PRIi64" can_be:%i, voted_for:%i, request->peer_id:%i",
					__func__, last->entry_scn, last->entry_term, can_be, self->voted_for, request->header.peer_id);
	}

	say_debug2 ("%s: reply with %s, reply term:%"PRIi64, __func__, ((result > 0) ? "yes": "no"), self->term);
	say_debug3 ("%s: peer:%s op:0x%x sync:%u", __func__,
				net_fd_name (container_of (_wbuf, struct netmsg_io, wbuf)->fd),
				_msg->msg_code, _msg->sync);

	//
	// Отправляем кандидату наш выбор
	//
	raft_reply (self, _wbuf, _msg, result);
}

/**
 * @brief Обработка сообщений о добавлении записей от лидера
 *
 * Поскольку периодически лидер рассылает APPEND_ENTRY сообщения с nop, которые
 * так же пишутся в журнал, то специальной обработки keepalive сообщений не
 * требуется.
 */
static void
append_entries_handler (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	struct Raft* self = msg_get_raft (_msg);

	//
	// Количество сохранённых в журнале записей (0 - при ошибке и 1 - при успехе)
	//
	int result = 0;

	//
	// При ошибке макро MSG_CHECK сам вызывает return
	//
	struct msg_append_entries* entry = MSG_CHECK (self, _wbuf, struct msg_append_entries, _msg);
	say_debug2 ("%s: term:%"PRIi64" entry_term:%"PRIi64 " prev_log_scn:%"PRIi64" prev_log_term:%"PRIi64,
				__func__, entry->header.term, entry->entry_term, entry->prev_entry_scn, entry->prev_entry_term);

	//
	// Если запрос пришёл от лидера предыдущего выборного цикла, то сразу
	// отвечаем ему - НЕТ!
	//
	if (raft_check_term (self, entry->header.term) < 0)
		goto reply;

	//
	// Если сообщение пришло от нового лидера, то перенастраиваемся под него
	//
	// FIXME: по идее проверки только на self->term < entry->header.term
	//        недостаточно, чтобы поменять лидера, лидера можно менять только
	//        если ещё и наш выборный цикл равен циклу того, кто прислал
	//        сообщение и при этом @a entry_scn его сообщения больше чем
	//        нашего последнего сообщения!
	//
	// FIXME: по идее лидера можно менять только либо при голосовании, либо
	//        если пришло сообщение с более высоким выборным сроком, никак
	//        иначе. Проверить, что по этому поводу сказано в RAFT
	//
	if (self->leader_id != entry->header.peer_id)
	{
		self->leader_id = entry->header.peer_id;
		[self adjust_route];
	}

	//
	// Мы получили сообщение от лидера, обновляем время ожидания подтверждения
	// его полномочий в следующий раз
	//
	raft_update_deadline (self);

	//
	// Добавляем запись в лог/журнал
	//
	result = raft_append_entries (self, 0, entry->leader_commit, entry->prev_entry_term, entry->prev_entry_scn + 1,
							 entry->entry_term, entry->tag, entry->len, entry->data);

reply:
	say_debug2 ("reply with %s, term:%"PRIi64, (result ? "yes": "no"), self->term);
	say_debug3 ("peer:%s op:0x%x sync:%u", net_fd_name (container_of (_wbuf, struct netmsg_io, wbuf)->fd),
				_msg->msg_code, _msg->sync);

	raft_reply (self, _wbuf, _msg, result);
}

/**
 * @brief Обработка записи из локального журнала или журнала лидера
 *        при загрузке
 *
 * @return число успешно обработанных записей
 */
static int
raft_recover_row (Raft* _self, struct row_v12* _row)
{
	struct tbuf row_data = TBUF (_row->data, _row->len, fiber->pool);

	//
	// Тэг данной записи
	//
	u16 row_tag = _row->tag&TAG_MASK;

	//
	// Проверяем, что это запись корректного шарда
	//
	assert (_row->shard_id == _self->id);

	//
	// Обновляем время ожидания подтверждения полномочий лидера
	//
	// Это нужно, чтобы в процессе загрузки данных мы не перешли в режим
	// перевыборов. Реально ожидать подтверждения полномочий от лидера мы
	// будем только после завершения загрузки данных
	//
	raft_update_deadline (_self);

	//
	// Мы здесь получим только свои голосовалки, загруженные из локальных
	// журналов. В случае загрузки журналов с лидера голосовалки будут
	// отфильтрованы в prepare_remote_row
	//
	if (row_tag == raft_vote)
	{
		i64 term         = read_i64 (&row_data);
		u8  vote_peer_id = read_u8  (&row_data);

		//
		// Восстанавливаем, за кого голосовали в данном выборном цикле и свою
		// роль
		//
		_self->term      = term;
		_self->voted_for = vote_peer_id;
		_self->role      = (_self->voted_for == _self->peer_id) ? CANDIDATE : FOLLOWER;
	}
	//
	// Это обработка записей журнала
	//
	else if (row_tag == raft_append)
	{
		//
		// Распаковываем экстра-данные в записи RAFT-шарда
		//
		i64 entry_scn       = read_i64 (&row_data);
		i64 prev_entry_term = read_i64 (&row_data);
		i64 entry_term      = read_i64 (&row_data);
		u16 tag             = read_u16 (&row_data);

		//
		// Здесь мы всегда вызываем append_entries с флагом LOG_ENRTY_PERSIST, поскольку
		// нам не нужно сохранять запись в журнал, так как мы либо загружаем её из локального
		// журнала, либо она будет сохранена в журнал в отдельном коде при загрузке данных
		// с лидера (например как общее состояние шарда в снапшоте после загрузки через
		// XLogRemoteReader, либо в репликаторе при загрузке через XLogReplica)
		//
		if (raft_append_entries (_self, LOG_ENTRY_PERSIST, _row->scn, prev_entry_term, entry_scn,
								 entry_term, tag, tbuf_len (&row_data), row_data.ptr) != 1)
		{
			say_error ("can't load entry with lsn:%"PRIi64, _row->lsn);
			return 0;
		}
	}
	//
	// А это обработка записей снапшота, они формируются без тэга raft_append
	//
	// В качестве @a scn задаём -1, чтобы не выполнялся пересчёт накопленной контрольной
	// суммы
	//
	else
	{
		raft_apply_data (_self, -1, _row->tag, tbuf_len (&row_data), row_data.ptr);
	}

	return 1;
}

/**
 * @brief Полная перезагрузка данных с лидера
 */
static int
raft_load_full (Raft* _self, id<XLogPullerAsync> _puller)
{
	(void)_self;
	(void)_puller;

	//
	// FIXME: реализация
	//
	return 0;
}

/**
 * @brief Перезагрузка данных с лидера начиная с заданного места журнала
 */
static int
raft_load_wal (Raft* _self, id<XLogPullerAsync> _puller)
{
	say_debug2 ("%s: scn:%"PRIi64, __func__, _self->scn);

	int result = 0;

	struct row_v12* row = NULL;

	[_puller recv_row];
	while ((row = [_puller fetch_row]))
	{
		//
		// Если не удалось обработать строку, то полностью перезагружаем данные
		// начиная с последнего снапшота. Это может оказаться необходимым, если
		// невозможно найти точку пересечения в логах двух инстансах
		//
		if (!raft_recover_row (_self, row))
			return raft_load_full (_self, _puller);

		//
		// Считаем число загруженных в данном сеансе связи записей
		//
		++result;
	}

	//
	// Возвращаем число загруженных записей
	//
	return result;
}

/**
 * @brief Запрос фолловеру на самостоятельную синхронизацию данных с лидером
 */
static void
pull_entries_handler (struct netmsg_head* _wbuf, struct iproto* _msg)
{
	XLogPuller *puller = [[XLogPuller alloc] init];

	//
	// FIXME: надо убедиться, что не пойдёт параллелизация запросов
	//        на принудительную синхронизацию от нескольких лидеров с
	//        непредсказуемым результатом. По хорошему при смене лидера
	//        надо прерывать синхронизацию с предыдущим лидером
	//

	//
	// Инициализируем заготовку параметров для соединения с фидером
	// лидера
	//
	struct feeder_param feeder;
	memset (&feeder, 0, sizeof (feeder));

	//
	// Указатель на шард
	//
	// Здесь, поскольку raft_shard_get имеет собственную обработку ошибок
	// и отправку сообщений клиенту через iproto_raise нужно, чтобы
	// не отрабатывался перехват исключений в данной функции
	//
	struct Raft* self = msg_get_raft (_msg);

	@try
	{
		//
		// Если нет данных о лидере (FIXME: хотя странно)
		//
		// Здесь, чтобы отработал блок finally
		//
		if (self->leader_id < 0)
			return;

		[self fill_feeder_param:&feeder peer:self->leader_id];
		[puller feeder_param:&feeder];

		//
		// Если лидер не может отдать журнал начиная с заданного @a entry_scn, то нужна
		// полная перезагрузка данных с лидера начиная с последнего снапшота для данного
		// шарда с предварительной очисткой всех локальных данных
		//
		if ([puller handshake:self->commited->entry_scn + 1] < 0)
			raft_load_full (self, puller);

		//
		// Если у лидера есть данные начиная с заданного @a entry_scn, то пытаемся
		// загрузить данные из журнала. Это может быть гораздо быстрее, чем загрузка
		// полного снапшота. Если будет обнаружено, что синхронизация через журнал
		// не может быть выполнена, то load_wal запустит полную перезагрузку данных
		// с лидера
		//
		else
		{
			while (raft_load_wal (self, puller) > 0)
				;
		}
	}
	@catch (Error* e)
	{
		say_error ("puller failed, [%s reason:\"%s\"] at %s:%d", [[e class] name], e->reason, e->file, e->line);
		[e release];
	}
	@finally
	{
		[puller free];

		//
		// FIXME: здесь надо убедиться, что отключение лидера не приведёт
		//        к падению программы
		//
		iproto_reply_small (_wbuf, _msg, 0);
	}
}

static struct netmsg_pool_ctx raft_pool_ctx;

@implementation Raft
-(id)
init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop
{
	//
	// FIXME: надо учесть, что данный метод может вызываться в любой
	//        момент, даже для ранее созданного и инициализированного
	//        шарда, поэтому надо уметь предварительно очищать шард
	//        для его переинициализации
	//

	if (cfg.local_hot_standby)
		panic ("local_hot_standby is incompatible with RAFT");

	[super init_id:_shard_id scn:_scn sop:_sop];

	TAILQ_INIT (&log);
	peer_id = leader_id = -1;

	//
	// Проверяем, что это наша конфигурация
	//
	assert (_sop->aux_len == sizeof (i64)*2);

	//
	// Распаковываем дополнительные параметры конфигурации
	//
	i64* aux = (i64*)_sop->aux;
	//
	// Предыдущий выборный цикл, в котором была создана закоммиченная запись на
	// момент создания снапшота
	//
	i64 prev_entry_term = aux[0];
	//
	// Выборный цикл, в котором была создана закоммиченная запись на момент
	// создания снапшота
	//
	i64 entry_term = aux[1];

	//
	// Текущий выборный цикл шарда совпадает с выборным циклом, в котором была
	// создана закоммиченная запись в момент создания снапшота, так как именно
	// ей соответствует состояние шарда
	//
	term = entry_term;

	//
	// Создаём "закоммиченную" псевдо-запись в логе
	//
	commited = raft_log_entry_alloc_dummy (self, prev_entry_term, _scn, entry_term);

	return self;
}

-(struct shard_op*)
snapshot_header
{
	//
	// Конфигурация RAFT-шарда дополнительно содержит два 64-битных целых
	// поэтому под неё распределяем соответствующий объём памяти
	//
	static u8 bsop[sizeof (struct shard_op) + sizeof (i64)*2];

	//
	// Заполняем базовую конфигурацию шарда
	//
	struct shard_op* psop = [super snapshot_header];
	//
	// Копируем базовую конфигурацию в статическую область памяти
	//
	struct shard_op* sop = memcpy (bsop, psop, sopsz (psop));

	//
	// Сохраняем в конфигурации параметры последней закоммиченной записи, так
	// как именно её будет соответствовать сохраняемое состояние шарда
	//
	sop->aux_len = sizeof (i64)*2;
	i64* aux = (i64*)sop->aux;
	aux[0] = commited->prev_entry_term;
	aux[1] = commited->entry_term;

	return sop;
}

-(const struct row_v12*)
snapshot_write_header:(XLog*)_snap
{
	//
	// Здесь можно не копировать shard_op на стек, так как все операции
	// в append_row выполняются в синхронном режиме и второго вызова
	// self snapshot_header не будет
	//
	struct shard_op* sop = [self snapshot_header];

	//
	// Инициализируем заголовок записи
	//
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn      = commited->entry_scn;
	row.tm       = ev_now ();
	row.tag      = shard_create|TAG_SYS;
	row.shard_id = [self id];
	row.len      = sopsz (sop);

	//
	// Пишем данные в снапшот
	//
	return xlog_append_row (_snap, &row, sop);
}

-(bool)
master
{
	return role == LEADER;
}

-(bool)
is_replica
{
	return role != LEADER;
}

-(void)
adjust_route
{
	static int prev_leader = -255;

	assert (!loading);

	say_info ("%s: %s leader:%i %s", __func__, raft_scn_info (self), leader_id, (self->role == LEADER) ? "leader" : "");

	//
	// FIXME: реакция на то, что данный инстанс удалён из конфигурации
	//        и шард надо удалить
	//
	if ([recovery writer])
	{
		//
		// FIXME: шарды могут и удаляться!
		//
		if (!self->election)
			fiber_create ("raft/elect", raft_election, self);
		else
			resume (self->election, NULL);

		[executor wal_final_row];
	}

	if (prev_leader == leader_id)
		return;

	if (leader_id < 0)
	{
		say_info ("leader unknown, %i -> %i", prev_leader, leader_id);

		update_route (self->id, self, NULL);
	}
	else if (self->role != LEADER)
	{
		say_info ("leader is %s, %i -> %i", peer[leader_id], prev_leader, leader_id);

		update_route (self->id, self, peer[leader_id]);
	}
	else
	{
		say_info("I am leader, %i -> %i", prev_leader, leader_id);

		update_route (self->id, self, NULL);
	}

	switch (role)
	{
		case FOLLOWER:
			[self status_update:"raft/follower"];
			break;

		case CANDIDATE:
			[self status_update:"raft/candidate"];
			break;

		case LEADER:
			[self status_update:"raft/leader"];
			break;
	}

	prev_leader = leader_id;
}

-(int)
prepare_remote_row:(struct row_v12*)_row offt:(int)_offt
{
	(void)_offt;

	//
	// Загрузка снапшота - принимаем любые записи
	//
	if (!snap_loaded)
		return 1;

	//
	// Голосовалки из другого инстанса пропускаем, они для
	// каждого инстанса свои
	//
	if ((_row->tag&TAG_MASK) == raft_vote)
		return 0;

	//
	// Остальные записи нам надо обработать
	//
	return 1;
}

-(void)
recover_row:(struct row_v12*)_row
{
	//
	// FIXME: нужно, чтобы Shard::recover_row возвращал признак применения
	//        записи к шарду и обработка записей могла быть остановлена по
	//        ошибке без закачки всех данных
	//
	raft_recover_row (self, _row);
}

-(int)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag
{
	assert (fiber->wake_link.tqe_prev == NULL);
	assert (recovery->writer);
	assert (role == LEADER);

	//
	// Если работает нить синхронизации конфигурации, то никакие
	// данные не принимаем. Пусть лучше клиенты повторят попытку
	// позже, чем потом гадают, сохранились их данные или нет
	// при невозможности собрать кворум из-за разъехавшихся логов
	//
	if (self->commit_sop)
		return 0;

	//
	// Здесь конфигурации инстансов и логи синхронизированы на большинстве
	// из них и можно начать нормальную работу лидера
	//

	//
	// Комментарий от Юры
	//
	// FIXME: не должно быть предыдущих le, которые не закомичены и не имеют
	//        ждущего фибера.  Если такое будет то все сломается: текущая
	//        транзакция прежде чем вызвать submit как-то нетривиальнно поменяла
	//        heap: взяла локи или создала phi. После того, как мы получим кворум
	//        на текущую транзакцию мы автоматически закомитим все предыдущие. В
	//        процессе этого мы будем либо будить фиберы либо вызывать [apply].
	//        [apply] может сломаться, если данные которые он хочет поменять
	//        залочены или на них есть phi. А именно это и будет: текущая
	//        транзакция держит локи.
	//
	{
		struct log_entry* tmp = self->commited;
		while ((tmp = TAILQ_NEXT (tmp, link)))
			assert (tmp->worker);
	}

	//
	// Предыдущая запись в логе
	//
	struct log_entry* prev_le = TAILQ_LAST (&self->log, log_tailq);

	//
	// Новая запись в логе
	//
	struct log_entry *le = raft_log_entry_alloc (self, 0, self->commited->entry_scn, prev_le->prev_entry_term, prev_le->entry_scn + 1,
													self->term, _tag, _len, _data);

	//
	// Результат подтверждения записи кворумом
	//
	// Специально NOP для подтверждения коммита записи на лидере не рассылаем,
	// так как мы придерживаемся оптимистичного сценария работы, при котором
	// проблемы с кластером - это редкость. При отсутствии активности на шарде
	// NOP будет разослан из Recovery::nop_hb_writer для увеличения lsn журнала
	// для сохранения снапшотов. Заодно такой NOP послужит и для коммита
	// предыдущих записей шарда. А то и так очень много получается служебных
	// сообщений
	//
	return raft_log_entry_commit (self, le);
}

-(void)
wal_final_row
{
	//
	// FIXME: закрыть коннекты с фолловерами из предыдущей конфигурации
	//

	for (int i = 0; i < nelem (peer); ++i)
	{
		if (*peer[i] == '\0')
			continue;

		if (strcmp (cfg.hostname, peer[i]) == 0)
		{
			peer_id = i;
			continue;
		}

		const struct sockaddr_in* sin = peer_addr (peer[i], PORT_PRIMARY);
		self->remotes[i] = iproto_remote_add_peer (NULL, sin, &raft_pool_ctx);
		self->remotes[i]->reply_with_retcode = true;
		SLIST_INSERT_HEAD (&remotes_list, self->remotes[i], link);
		++self->remote_count;
	}

	assert ((peer_id >= 0) && (peer_id < remote_count));

	[super wal_final_row];
}
@end

void
raft_services (struct iproto_service* _s)
{
	service_register_iproto (_s, RAFT_REQUEST_VOTE, vote_request_handler, IPROTO_LOCAL|IPROTO_DROP_ERROR);
	service_register_iproto (_s, RAFT_APPEND_ENTRIES, append_entries_handler, IPROTO_LOCAL|IPROTO_DROP_ERROR);
	service_register_iproto (_s, RAFT_PULL_ENTRIES, pull_entries_handler, IPROTO_LOCAL|IPROTO_DROP_ERROR);
}

static void
iproto_ignore (struct netmsg_head* _h __attribute__((unused)), struct iproto* _r __attribute__((unused)))
{}

void
raft_services_ignore (struct iproto_service* _s)
{
	service_register_iproto (_s, RAFT_REQUEST_VOTE, iproto_ignore, IPROTO_LOCAL|IPROTO_DROP_ERROR);
	service_register_iproto (_s, RAFT_APPEND_ENTRIES, iproto_ignore, IPROTO_LOCAL|IPROTO_DROP_ERROR);
	service_register_iproto (_s, RAFT_PULL_ENTRIES, iproto_ignore, IPROTO_LOCAL|IPROTO_DROP_ERROR);
}

void __attribute__((constructor))
raft_ctor ()
{
	netmsg_pool_ctx_init (&raft_pool_ctx, "raft", 0);
}

register_source ();
