/**
 * @brief Общие определения и функции протокола iproto
 *
 * Это расширение iproto_def для использования только в octopus.
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#ifndef __IPROTO_H
#define __IPROTO_H

#include <stdint.h>
#include <stdbool.h>

#include <third_party/queue.h>
#include <palloc.h>

#include <objc.h>
#include <vbuf.h>
#include <fiber.h>
#include <net_buf.h>
#include <iproto_def.h>

/**
 * @name Базовые коды сообщений iproto
 *
 * Код 0xff06 зарезервирован для реализации опции LIBIPROTO_OPT_HELLO,
 * в клиентской библиотеке libiproto
 */
/** @{*/
/**
 * @brief Эхо-сообщение
 *
 * В ответ на данное сообщение сервис должен отправить точно такое же.
 * Дополнительно данный код используется лидерами шардов для рассылки
 * конфигураций шардов по протоколу UDP.
 */
#define MSG_PING 0xff00
/**
 * @brief Сообщение, зарезервированное для протокола feeder
 */
#define MSG_REPLICA 0xff01
/**
 * @brief Команда управления шардами, исполняемая на лидере шарда
 */
#define MSG_SHARD_ALTER 0xff02
/**
 * @brief Контейнер для пересылки iproto-сообщений на другой инстанс
 */
#define MSG_IPROXY 0xff03
/**
 * @brief Получить список известных на данном инстансе адресов лидеров
 *        шардов
 */
#define MSG_SHARD_RT 0xff04
/**
 * @brief Данное сообщение рассылает лидер шарда, когда перестаёт быть
 *        лидером
 */
#define MSG_PING_NL 0xff06
/**
 * @brief Команда управления шардами, исполняемая на фолловере шарда
 */
#define MSG_SHARD_ALTER_FOLLOWER 0xff07
/** @}*/

/**
 * @brief Исключение с кодом ошибки
 */
@interface IProtoError : Error
	{
		u32 code;
	}

	/**
	 * @brief Конструктор исключения с кодом и местом возникновения
	 *        ошибки
	 */
	-(IProtoError*)init_code:(u32)_code line:(unsigned)_line file:(const char*)_file;

	/**
	 * @brief Код ошибки
	 */
	-(u32)code;
@end

#define iproto_exc(err, msg)                         \
	[[IProtoError with_reason: (msg)]                \
		init_code:(err) line:__LINE__ file:__FILE__]

#define iproto_fexc(err, fmt, ...)                   \
	[[IProtoError with_format: (fmt), ##__VA_ARGS__] \
		init_code:(err) line:__LINE__ file:__FILE__]

#define iproto_raise(...) @throw iproto_exc(__VA_ARGS__)

#define iproto_raise_fmt(...) @throw iproto_fexc(__VA_ARGS__)

enum error_codes ENUM_INITIALIZER(ERROR_CODES);

@class net_egress_iproto;
@class net_ingress_iproto;

/**
 * @brief Дескриптор iproto сообщения
 *
 * Позволяет перенаправить пришедшее в ответ сообщение отправителю
 * исходного сообщения. Исходное и ответное сообщения связываются
 * через поле sync.
 */
struct iproto_future
{
	/**
	 * @brief Поле для помещения дескриптора в очередь исходящего
	 *        соединения или в очередь ответов для mbox
	 *
	 * Для исходящего соединения позволяет выполнить привязку ответного
	 * сообщения к исходному и перенаправить его в нужном направлении.
	 */
	TAILQ_ENTRY(iproto_future) link;

	/**
	 * @brief Поле для помещения дескриптора в список отправителя
	 *
	 * Необходимо, чтобы он мог отказаться от ответов, например, в
	 * результате таймаута или прерывания ожидания.
	 */
	LIST_ENTRY(iproto_future) link_waiting;

	/**
	 * @brief Тип дескриптора сообщения
	 *
	 * Типы ORPHAN и BLACKHOLE нужны во первых для того, чтобы
	 * зарезервировать коды синхронизации (sync), а во вторых,
	 * чтобы было сразу понятно, что делать с полученными ответами
	 * и можно было корректно сообщать о ситуации в лог.
	 */
	enum iproto_future_type
	{
		/**
		 * @brief Ответа на данное сообщение изначально никто не ждал
		 */
		IPROTO_FUTURE_BLACKHOLE = 0,

		/**
		 * @brief Ответа на данное сообщение больше никто не ждёт
		 */
		IPROTO_FUTURE_ORPHAN = 1,

		/**
		 * @brief Ответ ожидается на коллекторе сообщений
		 */
		IPROTO_FUTURE_MBOX = 2,

		/**
		 * @brief Ответ должен быть перенаправлен на net_ingress_iproto
		 */
		IPROTO_FUTURE_INGRESS = 3,
	} type;

	/**
	 * @brief Cоединение, по которому отправлено сообщение
	 */
	struct net_egress_iproto* to;

	/**
	 * @brief Код для связи ответного сообщения с исходным
	 *
	 * Данное поле отличается от поля req.sync. Причём для перенаправленных
	 * запросов нам нужно и то и то поле, так как позволяет переслать ответ
	 * с перепривязкой ответа к исходному запросу.
	 */
	u32 sync;

	/**
	 * @brief Время постановки сообщения в очередь на отправку
	 */
	double tstamp;

	/**
	 * @brief Заголовок исходного сообщения либо для проксирования
	 *        ответа либо для генерации сообщения об ошибке
	 */
	struct iproto req;

	/**
	 * @brief Варианты дополнительных полей
	 */
	union
	{
		/**
		 * @brief Исходное соединение, откуда был принят запрос
		 *
		 * Используется для перенаправления ответа обратно по данному
		 * соединению.
		 */
		struct net_ingress_iproto* from;

		/**
		 * @brief Дополнительные данные для хранения ответов в mbox
		 *        с использованием этого же дескриптора
		 *
		 * Позволяет не перераспределять память, а просто переносить
		 * дескриптор из очереди на отправку в очередь полученных ответов
		 * коллектора.
		 */
		struct
		{
			/**
			 * @brief mbox, на котором выполняется ожидание ответа на
			 *        данное сообщение
			 */
			struct iproto_mbox* mbox;

			/**
			 * @brief Сообщение, полученное в ответ на исходное сообщение
			 *        или сгенерированное сообщение об ошибке
			 *
			 * Данное сообщение распределяется в пуле памяти, заданном
			 * для mbox.
			 */
			struct iproto* msg;
		};
	};
};

/**
 * @brief Список TCP/iproto дескрипторов сообщений
 */
typedef LIST_HEAD(iproto_future_list, iproto_future) iproto_future_list;

/**
 * @brief Очередь TCP/iproto дескрипторов сообщений
 */
typedef TAILQ_HEAD(iproto_future_queue, iproto_future) iproto_future_queue;

/**
 * @brief Запись в таблице трансляции шардов
 */
struct iproto_shard_translate_t
{
	/**
	 * @brief Прямая трансляция
	 */
	u16 to;

	/**
	 * @brief Обратная трансляция
	 */
	u16 from;
} __attribute__((packed));

/**
 * @brief Размер iproto-сообщения
 *
 * Для вычисления результата достаточно заголовка. Если @a _msg равен NULL
 * или размер сообщения слишком велик для преобразования в целое число со
 * знаком, то возвращаем -1 как признак ошибки.
 */
static inline int
iproto_size (const struct iproto* _msg)
{
	if (!_msg || (_msg->data_len > (INT32_MAX - sizeof (*_msg))))
		return -1;

	return sizeof (*_msg) + _msg->data_len;
}

/**
 * @brief Скопировать iproto-сообщение в заданный пул памяти
 */
static inline struct iproto*
iproto_copy (const struct iproto* _msg, struct palloc_pool* _pool)
{
	if (!_pool)
		_pool = fiber->pool;

	int size = iproto_size (_msg);
	if (size > 0)
		return memcpy (palloc (_pool, size), _msg, size);
	return NULL;
}

/**
 * @brief Проверяет и возвращает iproto-сообщение если оно полностью
 *        содержится в буфере
 *
 * После возврата результата сообщение остаётся в буфере. Необходимо учитывать,
 * что если размер сообщения слишком велик, то здесь так же вернётся не NULL.
 * Это нужно, чтобы вызывающий код мог сам проверять размер сообщений, если в
 * буфере что-то есть и оно слишком большое (и даже выходящее за его границы).
 */
static inline struct iproto*
iproto_peek (struct vbuf* _b)
{
	assert (_b);

	int len = vbuf_len (_b);
	if (len < (int)sizeof (struct iproto))
		return NULL;

	struct iproto* msg = _b->ptr;
	if (len < iproto_size (msg))
		return NULL;

	return msg;
}

/**
 * @brief Проверяет и возвращает iproto-сообщение если оно полностью
 *        содержится в буфере
 *
 * После возврата результата сообщение удаляется из буфера, однако
 * память под сообщение остаётся частью памяти распределённой буферу.
 *
 * Если размер сообщения слишком велик (iproto_size вернул -1), то
 * здесь возникнет исключение что размер буфера недостаточен.
 */
static inline struct iproto*
iproto_get (struct vbuf* _b)
{
	assert (_b);

	struct iproto* msg = iproto_peek (_b);
	return msg ? vbuf_read_bytes (_b, iproto_size (msg)) : NULL;
}

/**
 * @brief Проверяет и возвращает iproto_retcode-сообщение если оно
 *        полностью содержится в буфере
 *
 * После возврата результата сообщение остаётся в буфере.
 */
static inline struct iproto_retcode*
iproto_retcode_peek (struct vbuf* _b)
{
	assert (_b);

	struct iproto_retcode* msg = (struct iproto_retcode*)iproto_peek (_b);
	return (msg && (msg->data_len >= sizeof (msg->ret_code))) ? msg : NULL;
}

/**
 * @brief Проверяет и возвращает iproto_retcode-сообщение если оно
 *        полностью содержится в буфере
 *
 * После возврата результата сообщение удаляется из буфера, однако
 * память под сообщение остаётся частью памяти распределённой буферу.
 */
static inline struct iproto_retcode*
iproto_retcode_get (struct vbuf* _b)
{
	assert (_b);

	struct iproto_retcode* msg = iproto_retcode_peek (_b);
	return msg ? vbuf_read_bytes (_b, iproto_size ((struct iproto*)msg)) : NULL;
}

/**
 * @brief Завершить формирование сообщения в буфере
 *
 * Это может быть любое сообщение и iproto и iproto_retcode. Повторно вызывать
 * данную функцию нельзя! В том числе её нельзя вызывать для ответа, возвращённого
 * функцией iproto_reply_small.
 *
 * Если для @a _wbuf задан контекст (_wbuf->ctx), то данная функция предполагает
 * что что это таблица трансляции размером MAX_SHARDS и выполняет по ней обратную
 * трансляцию шарда (если необходимо). Если контекст не задан, то трансляция
 * выполняется по глобальной таблице.
 */
struct iproto* iproto_fixup (struct net_wbuf* _wbuf, struct iproto* _msg);

/**
 * @brief Записать в буфер заголовок сообщения
 *
 * @warning Обратите внимание, что здесь записывается полный идентификатор
 *          шарда, то есть в дальнейшем при вызове iproto_fixup может
 *          выполняться обратная трансляция идентификатора шарда
 */
struct iproto* iproto_msg (struct net_wbuf* _wbuf, u16 _msg_code, u16 _sid_full, u32 _sync);

/**
 * @brief Записать в буфер заголовок ответа на заданный запрос
 */
struct iproto_retcode* iproto_reply (struct net_wbuf* _wbuf, const struct iproto* _req,
									 u32 _rcode);

/**
 * @brief Записать в буфер минимальный ответ на заданный запрос,
 *        состоящий только из кода
 *
 * Если для @a _wbuf задан контекст (_wbuf->ctx), то данная функция предполагает
 * что что это таблица трансляции размером MAX_SHARDS и выполняет по ней обратную
 * трансляцию шарда (если необходимо). Если контекст не задан, то трансляция
 * выполняется по глобальной таблице.
 */
struct iproto_retcode* iproto_reply_small (struct net_wbuf* _wbuf, const struct iproto* _req,
										   u32 _rcode);

/**
 * @brief Записать в буфер в качестве ответа на запрос сообщение об
 *        ошибке с константным сообщением с заданной длиной
 */
struct iproto_retcode* iproto_nerror (struct net_wbuf* _wbuf, const struct iproto* _req,
									  u32 _rcode, const char* _msg, u32 _len);

/**
 * @brief Записать в буфер в качестве ответа на запрос сообщение об
 *        ошибке с константным сообщением
 */
struct iproto_retcode* iproto_error (struct net_wbuf* _wbuf, const struct iproto* _req,
									 u32 _rcode, const char* _msg);

/**
 * @brief Записать в буфер в качестве ответа на запрос сообщение об
 *        ошибке с форматируемым сообщением
 */
struct iproto_retcode* iproto_error_fmt (struct net_wbuf* _wbuf, const struct iproto* _req,
										 u32 _rcode, const char* _fmt, ...);

/**
 * @brief Создать новый дескриптор
 */
struct iproto_future* iproto_future_new ();

/**
 * @brief Удалить дескриптор
 */
void iproto_future_free (struct iproto_future* _f);

/**
 * @brief Отключить ожидание ответа на данном списке дескрипторов
 *        и очистить список
 */
void iproto_future_orphans (iproto_future_list* _waiting);

/**
 * @brief Инициализация таблицы трансляции в начальное состояние
 */
void iproto_shards_translate_init (struct iproto_shard_translate_t* _ctx);

/**
 * @name Таблица трансляции шардов, управляемая подсчётом ссылок
 *
 * new возвращает таблицу трансляции со счётчиком ссылок, установленным в 1.
 */
/** @{*/
struct iproto_shard_translate_t* iproto_shards_translate_new ();
void iproto_shards_translate_retain (const struct iproto_shard_translate_t* _ctx);
void iproto_shards_translate_release (const struct iproto_shard_translate_t* _ctx);
/** @}*/

/**
 * @brief Трансляция идентификатора шарда
 *
 * В случае выхода идентификатора шарда за диапазон разрешённых он не
 * транслируется.
 *
 * @param[in] _sid идентификатор шарда для которого выполняется трансляция
 * @param[in] _tbl таблица трансляции шардов. Она всегда должна иметь MAX_SHARDS
 *                 элементов. Если NULL, то используется глобальная таблица
 */
u16 iproto_shard_to (u16 _sid, const struct iproto_shard_translate_t* _ctx);

/**
 * @brief Обратная трансляция идентификатора шарда
 *
 * В случае выхода идентификатора шарда за диапазон разрешённых он не
 * транслируется.
 *
 * @param[in] _sid идентификатор шарда для которого выполняется трансляция
 * @param[in] _tbl таблица трансляции шардов. Она всегда должна иметь MAX_SHARDS
 *                 элементов. Если NULL, то используется глобальная таблица
 */
u16 iproto_shard_from (u16 _sid, const struct iproto_shard_translate_t* _ctx);

#endif
