/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

#ifndef IPROTO_H
#define IPROTO_H

#include <util.h>
#include <objc.h>
#include <tbuf.h>
#include <net_io.h>
#include <mbox.h>
#include <objc.h>

#include <stdint.h>

#include <iproto_def.h>
#include <stat.h>

//
// Код 0xff06 зарезервирован для реализации опции LIBIPROTO_OPT_HELLO,
// в клиентской библиотеке libiproto
//
#define MSG_PING 0xff00
#define MSG_REPLICA 0xff01
#define MSG_SHARD_ALTER 0xff02
#define MSG_IPROXY 0xff03
#define MSG_SHARD_RT 0xff04
#define MSG_PING_NL 0xff06
#define MSG_SHARD_ALTER_FOLLOWER 0xff07

/**
 * @brief Получение заголовка запроса из буфера
 */
static inline struct iproto*
iproto (const struct tbuf* _t)
{
	return (struct iproto*)_t->ptr;
}

/**
 * @brief Проверка и разбор запроса/ответа из буфера
 */
static inline struct iproto*
iproto_parse (struct tbuf* _t)
{
	//
	// Проверяем, что в буфере есть полный запрос/ответ (заголовок + данные,
	// размер которых указан в заголовке)
	//
	if ((tbuf_len (_t) < sizeof (struct iproto)) || (tbuf_len (_t) < (sizeof (struct iproto) + iproto (_t)->data_len)))
		return NULL;

	//
	// Заголовок запроса для возврата
	//
	struct iproto* r = iproto (_t);

	//
	// Перематываем буфер за полученный запрос
	//
	tbuf_ltrim (_t, sizeof (struct iproto) + r->data_len);

	//
	// Возвращаем указатель на запрос
	//
	return r;
}

/**
 * @brief Получение заголовка ответа из буфера
 */
static inline struct iproto_retcode*
iproto_retcode (const struct tbuf* _t)
{
	return (struct iproto_retcode*)_t->ptr;
}

struct netmsg_head;
struct iproto_retcode* iproto_reply (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode);
struct iproto_retcode* iproto_reply_small (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode);
void iproto_reply_fixup (struct netmsg_head* _h, struct iproto_retcode* _reply);
struct iproto_retcode* iproto_error (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode, const char* _msg);
struct iproto_retcode* iproto_error_fmt (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode, const char* _fmt, ...);

LIST_HEAD(iproto_future_list, iproto_future);
@interface iproto_ingress: netmsg_io {
@public
	struct iproto_future_list waiting;
}
- (id)init:(int)fd_ pool:(struct netmsg_pool_ctx *)ctx;
- (void)packet_ready:(struct iproto *)msg;
@end

@interface iproto_ingress_svc: iproto_ingress {
@public
	/**
	 * @brief Поле для включения соединения в список клиентов сервиса
	 */
	LIST_ENTRY (iproto_ingress_svc) client_link;

	/**
	 * @brief Поле для включения соединения в очередь на обработку запросов
	 */
	TAILQ_ENTRY (iproto_ingress_svc) processing_link;

	/**
	 * @brief Сервис, который принял подключение клиента
	 */
	struct iproto_service *service;
}
- (void)init:(int)fd_ service:(struct iproto_service *)service_;
@end

/**
 * @brief Исходящее iproto-соединение
 *
 * Данное соедининение обладает следующими параметрами:
 *    # установка соединения выполняется асихронно;
 *    # все отправленные запросы так или иначе получат ответы;
 *    # даже если установлено бесконечное ожидание ответов на запросы все
 *      равно время ожидания будет конечным;
 *    # если поток запросов будет переполнять выходной буфер, то все запросы,
 *      ожидающие ответы, будут завершены с ошибками вне зависимости от их
 *      статуса и времени постановки запроса в очередь;
 *    # при закрытии соединения все запросы, ожидающие ответы, будут завершены
 *      с ошибками.
 */
@interface iproto_egress : netmsg_io
	{
	@public
		/**
		 * @brief Состояние фонового соединения с заданным iproto-сервером
		 */
		struct tac_state ts;

		/**
		 * @brief Если данный флаг установлен, то в лог будут выводиться
		 *        сообщения о приёме ответов с ret_code != OK
		 */
		bool reply_with_retcode;

		/**
		 * @brief Список запросов, ожидающих ответов на данном соединении
		 */
		TAILQ_HEAD(,iproto_future) future;

		/**
		 * @brief Таймер для периодической чистки устаревших запросов
		 */
		ev_timer timer;

		/**
		 * @brief Служебное поле для связывания соединений в список для
		 *        передачи в функции *broadcast
		 */
		SLIST_ENTRY(iproto_egress) link;
	}

	-(iproto_egress*) init;
	-(void) data_ready;
	-(void) close;
	-(id) free;
@end

/**
 * @brief Тип списка исходящих соединений
 *
 * @warning Исходящее соединение в один момент времени может входить только в
 *          один список!
 */
SLIST_HEAD(iproto_egress_list, iproto_egress);

/**
 * @brief Флаги запросов для регистрации
 */
enum
{
	/**
	 * @brief Обработчик запускается без блокировки шарда
	 *
	 * Обработчики с таким флагом запускаются непосредственно в нити получения
	 * запроса от клиента без передачи его в отдельную рабочую нить. Такие
	 * обработчики должны гарантировать, что они не будут переключать контекст
	 * в процессе своей работы.
	 */
	IPROTO_NONBLOCK = (1 << 0),

	/**
	 * @brief Запрос может быть обработан только локально на данном инстансе
	 *        и не должен проксироваться
	 */
	IPROTO_LOCAL = (1 << 2),

	/**
	 * @brief Запрос может быть обработан только лидером шарда
	 *
	 * Если данный инстанс не является лидером, запрос не помечен как
	 * @a IPROTO_LOCAL и у шарда на данном инстансе открыто соединение
	 * с лидером, то запрос будет переслан на лидер шарда и клиенту
	 * будет возвращён от него ответ.
	 */
	IPROTO_ON_LEADER = (1 << 3),

	/**
	 * @brief Если данный флаг установлен, то клиентам не будут отправлятся
	 *        ошибки обработки запроса
	 *
	 * Речь идёт только об ошибках, которые обнаружены до запуска обработчика
	 * запроса. Ошибки, которые обнаружил сам обработчик будут отправляться
	 * всегда.
	 */
	IPROTO_DROP_ERROR = (1 << 4),

	/**
	 * @brief Выполнение запросов к шарду в разделяемом или искючительном
	 *        режиме
	 *
	 * Если данный флаг установлен, то перед запуском обработчика будет
	 * захвачена исключительная блокировка шарда, если нет - разделяемая.
	 */
	IPROTO_WLOCK = (1 << 5),

	/**
	 * @brief Если данный флаг установлен, то перед обработкой запроса НЕ
	 *        будет выполняться трансляция идентификатора шарда даже если
	 *        это задано параметром конфигурации shards_translate
	 *
	 * Данный параметр предназначен для корректной работы внутренних протоколов
	 * octopus.
	 *
	 * Обработчики, для которых установлен данный параметр обязаны формировать
	 * ответы без обратной трансляции шарда. Кроме того при задании данного
	 * параметра обязательно должен быть так же задан параметр IPROTO_LOCAL.
	 */
	IPROTO_NO_SHARDS_TRANSLATE = (1 << 6),

	/**
	 * @brief Данный флаг нужно устанавливать для запросов, которые должны
	 *        выполняться асинхронно, но при этом не зависят от состояния
	 *        шарда, к которому выполняются
	 *
	 * Если для обработчика установлен флаг @a IPROTO_NONBLOCK, то дополнительно
	 * устанавливать и @a IPROTO_NOSHARD не требуется.
	 */
	IPROTO_NOSHARD = (1 << 7),
};

/**
 * @brief Тип обработчика запросов
 */
typedef void (*iproto_cb)(struct netmsg_head*, struct iproto*);

/**
 * @brief Структура для регистрации запроса
 */
struct iproto_handler
{
	/**
	 * @brief Обработчик запросов
	 */
	iproto_cb cb;

	/**
	 * @brief Флаги обработчика
	 */
	int flags;

	/**
	 * @brief Код запроса, по которому будет выбираться данный обработчик
	 */
	int code;

	/**
	 * @brief Имя для статистики по проксированию запроса
	 */
	const struct stat_name* name;
};

struct iproto_service {
	/**
	 * @brief Имя сервиса
	 */
	const char *name;

	/**
	 * @brief Пул памяти для управления памятью выходных буферов
	 */
	struct netmsg_pool_ctx ctx;

	/**
	 * @brief Очередь на обработку входящих сообщений
	 */
	TAILQ_HEAD(ingress_tailq, iproto_ingress_svc) processing;

	/**
	 * @brief Список клиентов
	 */
	LIST_HEAD(, iproto_ingress_svc) clients;

	/**
	 * @brief Нить приёма входящих соединений
	 */
	struct Fiber *acceptor;

	/**
	 * @brief Список нитей обработчиков запросов
	 */
	SLIST_HEAD(, Fiber) workers;

	/**
	 * @brief Ограничение на максимальное количество запросов, обрабатываемых
	 *        клиентом за один раз
	 */
	int batch;

	/**
	 * @brief Диспетчеризация очереди клиентов на обработку запросов
	 */
	ev_prepare processrq;

	/**
	 * @brief Диспетчеризация ввода/вывода для клиентов
	 */
	ev_prepare prepareio;

	enum { SERVICE_SHARDED = 1 } options;
	struct iproto_handler default_handler;
	int ih_size, ih_mask;
	struct iproto_handler *ih;
	void (*on_bind)(int fd);
	const char *addr;
};
void iproto_service (struct iproto_service* _service, const char* _addr);
void iproto_service_info (struct tbuf* _out, struct iproto_service* _service);
void iproto_worker(va_list _ap);
#define SERVICE_DEFAULT_CAPA 0x100
void service_set_handler(struct iproto_service *s, struct iproto_handler h);
static inline struct iproto_handler *service_find_code(struct iproto_service *s, int code)
{
	int pos = code & s->ih_mask;
	if (s->ih[pos].code == -1) return &s->default_handler;
	if (s->ih[pos].code == code) return &s->ih[pos];
	int dlt = (code % s->ih_mask) | 1;
	do {
		pos = (pos + dlt) & s->ih_mask;
		if (s->ih[pos].code == code) return &s->ih[pos];
	} while(s->ih[pos].code != -1);
	return &s->default_handler;
}

/**
 * @brief Регистрация любых обработчиков
 */
void service_register_iproto_full (struct iproto_service* _s, u32 _cmd, const char* _name, iproto_cb _cb, int _flags);

/**
 * @brief Регистрация только локальных неименованных обработчиков запросов
 */
void service_register_iproto (struct iproto_service* _s, u32 _cmd, iproto_cb _cb, int _flags);

/**
 * @brief Запрос, отправленный через iproto_egress
 *
 * Данная структура позволяет правильно привязать ответ к исходному запросу
 * и перенаправить его клиенту.
 */
struct iproto_future
{
	/**
	 * @brief Поле для помещения данной структуры в очередь запросов, ожидающих
	 *        ответов
	 */
	TAILQ_ENTRY(iproto_future) link;

	/**
	 * @brief Поле для помещения данной структуры в список запросов, которые
	 *        ожидает либо mbox либо iproto_ingress
	 */
	LIST_ENTRY(iproto_future) waiting_link;

	/**
	 * @brief Тип запроса
	 *
	 * Типы ORPHAN и BLACKHOLE нужны во первых для того, чтобы зарезервировать
	 * коды синхронизации, а во вторых, чтобы было сразу понятно, что делать
	 * с полученными ответами и можно было корректно сообщать о ситуации в
	 * лог.
	 */
	enum iproto_future_type
	{
		/**
		 * @brief Ответ ожидается на mbox
		 */
		IPROTO_FUTURE_MBOX,

		/**
		 * @brief Ответ должен быть перенаправлен на ingress
		 */
		IPROTO_FUTURE_PROXY,

		/**
		 * @brief Ответа на данное сообщение больше никто не ждёт
		 */
		IPROTO_FUTURE_ORPHAN,

		/**
		 * @brief Ответа на данное сообщение изначально никто не ждал
		 */
		IPROTO_FUTURE_BLACKHOLE
	} type;

	/**
	 * @brief Исходящее соединение, куда отправлен запрос
	 */
	struct iproto_egress* dst;

	/**
	 * @brief Код для синхронизации ответа с запросом
	 */
	u32 sync;

	/**
	 * @brief Время постановки запроса в очередь на ожидания ответа
	 */
	ev_tstamp tstamp;

	/**
	 * @brief Заголовок исходного запроса либо для проксирования ответа либо
	 *        для генерации сообщения об ошибке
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
		 * Используется при проксировании для перенаправления ответа обратно
		 * по данному соединению.
		 */
		struct iproto_ingress* ingress;

		/**
		 * @brief Дополнительные данные для привязки ответов к mbox
		 */
		struct
		{
			/**
			 * @brief mbox, на котором выполняется ожидание ответа на данный
			 *        запрос
			 */
			struct iproto_mbox* mbox;

			/**
			 * @brief Сообщение, полученное в ответ на запрос или сгенерированное
			 *        сообщение об ошибке
			 */
			struct iproto* msg;
		};
	};
};

/**
 * @brief Отвязать все запросы от заданного списка установив их в состояние
 *        ORPHAN
 */
void iproto_future_collect_orphans (struct iproto_future_list* _waiting);

/**
 * @brief Синхронизатор получения ответов на запросы, отправленные по одному
 *        или нескольким соединениям
 */
struct iproto_mbox
{
	/**
	 * @brief Синхронизатор для запросов, представленных как iproto_future
	 */
	MBOX(, iproto_future);

	/**
	 * @brief Запросы, на которые ожидаются ответы
	 */
	struct iproto_future_list waiting;

	/**
	 * @brief Пул памяти, в котором будут распределяться ответы
	 */
	struct palloc_pool *pool;

	/**
	 * @brief Количество отправленных через данный синхронизатор запросов от
	 *        момента его создания/сброса
	 */
	int sent;
};

/**
 * @brief Инициализатор синхронизатора
 */
#define IPROTO_MBOX_INITIALIZER(mbox, pool) \
	{ MBOX_INITIALIZER(mbox), LIST_HEAD_INITIALIZER(&mbox->waiting), pool, 0}

/**
 * @brief Функция инициализации синхронизатора
 */
#define iproto_mbox_init(mbox, xpool) ({ mbox_init((mbox)); LIST_INIT(&(mbox)->waiting); (mbox)->sent = 0; (mbox)->pool = (xpool); })

/**
 * @brief Очистить @a _mbox
 */
void iproto_mbox_release (struct iproto_mbox* _mbox);

/**
 * @brief Получить первый ответ из @a _mbox с его отвязкой от него
 *
 * Память под сообщение распределена в пуле памяти, связанном с данным @a _mbox.
 * Данная функция возвращает NULL только в случае отсутствия сообщений.
 */
struct iproto* iproto_mbox_get (struct iproto_mbox *_mbox);

/**
 * @brief Получить первый ответ из @a _mbox без отвязки от него
 *
 * Память под сообщение распределена в пуле памяти, связанном с данным @a _mbox.
 * Данная функция возвращает NULL только в случае отсутствия сообщений.
 */
struct iproto* iproto_mbox_peek (struct iproto_mbox* _mbox);

/**
 * @brief Поместить сообщение в @a _mbox с уведомлением клиентов
 *
 * Сообщение не копируется, вызывающая процедура сама должна отвечать за
 * управление памятью.
 */
void iproto_mbox_put (struct iproto_mbox* _mbox, struct iproto* _msg);

/**
 * @brief Нить постоянной отправки PING сообщений по заданному списку
 *        соединений
 */
void iproto_pinger (va_list ap);

/**
 * @brief Проверить наличие полного iproto-сообщения во входном буфере заданного
 *        соединения
 */
struct iproto* iproto_rbuf_req (struct netmsg_io* _io);

/**
 * @brief Отправить запрос по заданному соединению
 *
 * В данном случае сообщение отправляется без ожидания ответа. Предполагается,
 * что ответ будет ожидаться на заданном @a _mbox или не будет ожидаться
 * вообще (если @a _mbox == NULL)
 */
uint32_t iproto_mbox_send (struct iproto_mbox* _mbox, struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Отправить запрос по заданному списку соединений
 *
 * В данном случае сообщение отправляется без ожидания ответа. Предполагается,
 * что ответы будут ожидаться на заданном @a _mbox или не будут ожидаться
 * вообще (если @a _mbox == NULL)
 */
int iproto_mbox_broadcast (struct iproto_mbox* _mbox, struct iproto_egress_list* _peers,
						   const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Отправить запрос по заданному списку соединений
 *
 * В данном случае сообщение отправляется без ожидания ответа. Предполагается,
 * что ответы будут ожидаться на заданном @a _mbox или не будут ожидаться
 * вообще (если @a _mbox == NULL)
 *
 * Допускается наличие NULL соединений в массиве.
 */
int iproto_mbox_broadcast2 (struct iproto_mbox* _mbox, struct iproto_egress* _peers[], int _peers_count,
							const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Дождаться на @a _mbox прихода ответов на все отправленные запросы
 *        с заданным таймаутом
 *
 * Если таймаут равен нулю, то ответы будут ожидаться условно бесконечно, а
 * точнее в течении заданного в коде TTL. Если возвращён NULL, значит либо
 * истёк таймаут либо нить была прервана (что конкретно произошло можно
 * проверить используя fiber_is_cancelled).
 */
struct iproto* iproto_mbox_wait (struct iproto_mbox* _mbox, ev_tstamp _timeout);

/**
 * @brief Отправить запрос по заданному соединению с ожиданием ответа
 *
 * Ответ будет ожидаться условно бесконечно, а точнее в течении заданного в
 * коде TTL.
 */
struct iproto* iproto_sync_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Перенаправить запрос от заданного входящего соединения (@a _from) к
 *        заданному исходящему (@a _to) с обёрткой в сообщение с заданным
 *        кодом
 *
 * Если @a _wrap_code равен нулю, то сообщение пересылается "как есть", без
 * оборачивания. Данная функция ничего не ожидает, ответ будет либо переслан
 * на соединение @a _from, либо проигнорирован, если @a _from == NULL. Если
 * ожидание ответа превысит заданный в коде TTL, то клиенту будет отправлено
 * сообщение об ошибке.
 */
uint32_t iproto_proxy_send (struct iproto_egress* _to, struct iproto_ingress* _from, const struct stat_name* _name,
							u32 _wrap_code, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Создать/инициализировать соединение с заданным клиентом в заданном
 *        контексте управления памятью
 *
 * Соединение начинает автоматические попытки реального соединения с клиентом.
 * Если соединение с заданным клиентом в заданном контексте уже есть, то новое
 * не создаётся (если @a _peer равен NULL), а увеличивается счётчик ссылок уже
 * имеющегося и оно и возвращается.
 */
struct iproto_egress* iproto_remote_add_peer (struct iproto_egress* _peer, const struct sockaddr_in* _daddr, struct netmsg_pool_ctx* _ctx);

/**
 * @brief Остановить соединение с клиентом
 *
 * Если это последняя ссылка на данное соединение, то оно будет удалено.
 */
void iproto_remote_stop_reconnect (struct iproto_egress* _peer);

@interface IProtoError : Error {
@public
	u32 code;
}
- (IProtoError *)init_code:(u32)code_
		      line:(unsigned)line_
		      file:(const char *)file_;
- (u32)code;
@end

#define iproto_exc(err, msg)						\
	[[IProtoError with_reason: (msg)]				\
		init_code:(err) line:__LINE__ file:__FILE__]
#define iproto_fexc(err, fmt, ...)					\
	[[IProtoError with_format: (fmt), ##__VA_ARGS__]		\
		init_code:(err) line:__LINE__ file:__FILE__]

#define iproto_raise(...) @throw iproto_exc(__VA_ARGS__)
#define iproto_raise_fmt(...) @throw iproto_fexc(__VA_ARGS__)

enum error_codes ENUM_INITIALIZER(ERROR_CODES);

#endif
