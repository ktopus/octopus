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
void iproto_error (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode, const char* _msg);
void iproto_error_fmt (struct netmsg_head* _h, const struct iproto* _req, u32 _rcode, const char* _fmt, ...);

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
	LIST_ENTRY(iproto_ingress_svc) link, prepare_link;
	TAILQ_ENTRY(iproto_ingress_svc) processing_link;
	struct iproto_service *service;
	int batch;
	ev_tstamp input_overflow_warn;
}
- (void)init:(int)fd_ service:(struct iproto_service *)service_;
@end

@interface iproto_egress: netmsg_io {
@public
	struct tac_state ts;
	bool reply_with_retcode;
	int unsent_limit;
	SLIST_ENTRY(iproto_egress) link;
	TAILQ_HEAD(,iproto_future) future;
}
@end
SLIST_HEAD(iproto_egress_list, iproto_egress);

@protocol Shard;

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
	struct netmsg_pool_ctx ctx;
	const char *name;
	TAILQ_HEAD(ingress_tailq, iproto_ingress_svc) processing;
	LIST_HEAD(, iproto_ingress_svc) clients, prepare;
	struct Fiber *acceptor;
	SLIST_HEAD(, Fiber) workers; /* <- handlers */
	int batch;
	ev_prepare wakeup;
	ev_prepare writeall;

	enum { SERVICE_SHARDED = 1 } options;
	struct iproto_handler default_handler;
	int ih_size, ih_mask;
	struct iproto_handler *ih;
	Class ingress_class;
	void (*on_bind)(int fd);
	const char *addr;
};
void iproto_service(struct iproto_service *service, const char *addr);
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

struct iproto_future {
	TAILQ_ENTRY(iproto_future) link; /* shared by connection->future and mbox */
	LIST_ENTRY(iproto_future) waiting_link; /* ingres, who waits for reply: either proxy or mbox */
	struct iproto_egress *dst; /* always exists and connected */
	u32 sync; /* new sync */
	union {
		struct {
			struct iproto_ingress *ingress; /* always exists and connected */
			struct iproto proxy_request; /* original requst */
		};
		struct {
			struct iproto_mbox *mbox;
			struct iproto *msg;
		};
	};
	enum iproto_future_type { IPROTO_FUTURE_MBOX, IPROTO_FUTURE_PROXY, IPROTO_FUTURE_ORPHAN, IPROTO_FUTURE_BLACKHOLE } type;
};

/**
 * @brief Отвязать все запросы от заданного списка установив соответствующий
 *        тип запроса
 */
void iproto_future_collect_orphans (struct iproto_future_list* _waiting);

/**
 * @brief Диспетчеризация ответа, полученного по заданному соединению, в соответствии
 *        с запросом ожидающему его клиенту
 */
void iproto_future_resolve (struct iproto_egress* _peer, struct iproto* _msg);

struct iproto_mbox {
	MBOX(, iproto_future);
	struct iproto_future_list waiting;
	struct palloc_pool *pool;
	int sent;
};

#define IPROTO_MBOX_INITIALIZER(mbox, pool) \
	{ MBOX_INITIALIZER(mbox), LIST_HEAD_INITIALIZER(&mbox->waiting), pool, 0}

#define iproto_mbox_init(mbox, xpool) ({ mbox_init((mbox)); LIST_INIT(&(mbox)->waiting); (mbox)->sent = 0; (mbox)->pool = (xpool); })

/**
 * @brief Очистить @a _mbox
 *
 * @warning Перед очисткой из @a _mbox должны быть удалены все консьюмеры.
 */
void iproto_mbox_release (struct iproto_mbox* _mbox);

/**
 * @brief Получить первый ответ из @a _mbox с его отвязкой от него
 */
struct iproto* iproto_mbox_get (struct iproto_mbox *_mbox);

/**
 * @brief Получить первый ответ из @a _mbox без отвязки от него
 */
struct iproto* iproto_mbox_peek (struct iproto_mbox* _mbox);

/**
 * @brief Поместить сообщение в @a _mbox с уведомлением клиентов
 */
void iproto_mbox_put (struct iproto_mbox* _mbox, struct iproto* _msg);

void iproto_pinger (va_list ap);

struct iproto* iproto_rbuf_req (struct netmsg_io* _io);

extern struct iproto_ingress* g_blackhole_ingress;
extern struct iproto_mbox* g_blackhole_mbox;

/**
 * @brief Отправить сообщение заданному инстансу
 */
int iproto_mbox_send (struct iproto_mbox* _mbox, struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Отправить сообщение списку инстансов, заданному в виде @a iproto_egress_list
 */
int iproto_mbox_broadcast (struct iproto_mbox* _mbox, struct iproto_egress_list* _peers,
						   const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Отправить сообщение списку инстансов, заданному в виде массива @a iproto_egress
 *        с заданным размером
 *
 * Допускается наличие NULL соединений в массиве.
 */
int iproto_mbox_broadcast2 (struct iproto_mbox* _mbox, struct iproto_egress* _peers[], int _peers_count,
							const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Дождаться прихода ответов на все отправленные сообщения с заданным таймаутом
 */
void iproto_mbox_wait_all (struct iproto_mbox* _mbox, ev_tstamp _timeout);

/**
 * @brief Отправить запрос по заданному соединению с ожиданием ответа
 */
struct iproto* iproto_sync_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Перенаправить запрос от заданного входящего соединения к заданному входящему
 *        с обёрткой в сообщение с заданным кодом
 *
 * Если @a _wrap_code равен нулю, то сообщение пересылается "как есть", без оборачивания.
 */
int iproto_proxy_send (struct iproto_egress* _to, struct iproto_ingress* _from, const struct stat_name* _name,
					   u32 _wrap_code, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt);

/**
 * @brief Создать/инициализировать соединение с заданным клиентом в заданном контексте
 *
 * Соединение начинает автоматические попытки реального соединения с клиентом. Если соединение
 * с заданным клиентом в заданном контексте уже есть, то новое не создаётся (если @a _peer равен
 * NULL), а увеличивается счётчик ссылок уже имеющегося.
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
