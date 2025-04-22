/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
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

#ifndef NET_IO_H
#define NET_IO_H

#include <tbuf.h>
#include <octopus.h>
#include <octopus_ev.h>
#include <palloc.h>
#include <objc.h>

#include <third_party/queue.h>

#include <stdbool.h>
#include <sys/uio.h>
#include <netinet/in.h>
#include <sys/un.h>

struct service;

struct netmsg;
TAILQ_HEAD(netmsg_tailq, netmsg);

struct netmsg_pool_ctx {
	struct palloc_pool *pool;
	struct palloc_config cfg;
	int limit;
};

struct netmsg_head {
	struct netmsg_tailq q;
	struct netmsg_pool_ctx *ctx;
	size_t bytes;
	struct iovec *last_used_iov; /* cache for iovec joining */
};

#ifndef IOV_MAX
#  define IOV_MAX 1024
#endif


#define NETMSG_IOV_SIZE 64
struct netmsg {
	TAILQ_ENTRY(netmsg) link; /* first sizeof(void *) bytes are trashed by salloc() */
	int count;
	struct palloc_pool *pool;

	struct iovec iov[NETMSG_IOV_SIZE];
	uintptr_t ref[NETMSG_IOV_SIZE];
};

#define NETMSG_IO_SHARED_POOL	1
#define NETMSG_IO_LINGER_CLOSE	2
@interface netmsg_io : Object {
@public
	struct netmsg_pool_ctx *ctx;
	struct tbuf rbuf;
	struct netmsg_head wbuf;
	ev_io in, out;
	int fd, rc, flags;
}
- (void)release; /* do not override : IMP caching in process_requests()  */
- (id)retain; /* do not override : IMP caching in process_requests()  */
- (void)close;
- (void)linger_close;
- (void)data_ready;
- (void)tac_event:(int)fd; /* called on tcp_async_connect() result */
@end

struct netmsg_mark {
	struct netmsg *m;
	struct iovec iov;
	int offset;
};

/**
 * @name Управление контекстом памяти для буферов вывода
 */
/** @{*/
void netmsg_pool_ctx_init (struct netmsg_pool_ctx* _ctx, const char* _name, int _limit);
void netmsg_pool_ctx_dealloc (struct netmsg_pool_ctx* _ctx);
void netmsg_pool_ctx_gc (struct netmsg_pool_ctx* _ctx);
/** @}*/

/**
 * @brief Инициализация буфера с заданным контекстом памяти
 *
 * Если контекст не задан, то будет использован контекст по умолчанию.
 */
void netmsg_head_init (struct netmsg_head *h, struct netmsg_pool_ctx *_ctx);

/**
 * @brief Очистка буфера и освобождение памяти
 */
void netmsg_head_dealloc (struct netmsg_head* _h);

/**
 * @brief Перенести весь контент из @a _src в @a _dst
 *
 * После данной операции @a _src будет полностью очищен.
 */
struct netmsg* netmsg_concat (struct netmsg_head* _dst, struct netmsg_head* _src);

void netmsg_rewind (struct netmsg_head* _h, const struct netmsg_mark* _mark);
void netmsg_getmark (struct netmsg_head* _o, struct netmsg_mark* _mark);
void netmsg_reset (struct netmsg_head* _h);

/**
 * @brief Добавить заданную область памяти для передачи в составе буфера
 *
 * Вызывающий код должен гарантировать существование памяти до момента
 * передачи буфера по назначению.
 */
void net_add_iov (struct netmsg_head* _o, const void* _buf, size_t _len);

/**
 * @brief Распределить блок памяти заданного размера в пуле
 *        памяти, связанной с @a _o и добавить её в список
 *        векторов
 *
 * @return указатель на распределённый блок памяти для заполнения.
 */
void* net_add_alloc (struct netmsg_head* _o, size_t _len);

/**
 * @brief Распределить блок памяти заданного размера в пуле
 *        памяти, связанной с @a _o и добавить её в список
 *        векторов с копированием туда заданного блока памяти
 *        и возвратом указателя на распределённую память
 */
void* net_add_iov_dup (struct netmsg_head* _o, const void* _buf, size_t _len);

/**
 * @brief Упрощённый вызов net_add_iov_dup для объектов, размер которых
 *        может быть вычислен на этапе компиляции
 */
#define net_add_dup (_o, _buf) net_add_iov_dup (_o, (_buf), sizeof (*(_buf)))

#if OCT_OBJECT
/**
 * @brief Добавить заданный блок памяти в буфер с запоминанием заданной ссылки
 *        на объект
 *
 * При удалении буфера для данной ссылки будет вызван object_decr_ref.
 */
void net_add_ref_iov (struct netmsg_head* _o, uintptr_t _ref, const void* _buf, size_t _len);

/**
 * @brief Добавить заданный блок памяти в буфер с запоминанием заданной сслыки
 *        на объект и автоматическим увеличением его счётчика ссылок
 */
void net_add_obj_iov (struct netmsg_head* _o, struct tnt_object* _obj, const void* _buf, size_t _len);
#endif

void netmsg_verify_ownership(struct netmsg_head *h); /* debug method */

/**
 * @brief Записать заданный буфер в заданный дескриптор
 *
 * По результатам записи буфер будет скорректирован. В качестве результата
 * будет возвращён общий размер записанных данных.
 *
 * В отличии от fiber_writev, данная функция может вызываться в том числе
 * и из sched. Поэтому так же в отличии от fiber_writev данная функция не
 * использует ожидание готовности сокета, а просто возвращает какой-то
 * результат. Ожидание готовности сокета должен выполнять вызывающий код.
 */
ssize_t netmsg_writev (int _fd, struct netmsg_head* _head);

/**
 * @brief Перенести заданный буфер в заданный tbuf
 *
 * @a return указатель на начало области буфера @a _buf, занятой перенесёнными
 *           данными
 */
void* netmsg_tobuf (struct tbuf* _buf, struct netmsg_head* _head);

void netmsg_io_init (struct netmsg_io* _io, struct netmsg_pool_ctx* _ctx, int _fd);

ssize_t netmsg_io_write_for_cb (ev_io* _ev, int _events);
ssize_t netmsg_io_read_for_cb (ev_io* _ev, int _events);
void netmsg_io_write_cb (ev_io* _ev, int _events);
void netmsg_io_read_cb (ev_io* _ev, int _events);

void netmsg_io_setfd(struct netmsg_io *io, int fd);

static inline void netmsg_io_retain(struct netmsg_io *io)
{
	io->rc++;
}
static inline void netmsg_io_release(struct netmsg_io *io)
{
	if (--io->rc == 0)
		[io free];
}

int rbuf_len (const struct netmsg_io* _io);
void rbuf_ltrim (struct netmsg_io* _io, int _size);
ssize_t rbuf_recv (struct netmsg_io *_io, int _size);

enum tac_result
{
	tac_error = -1,
	tac_null = -2,
	tac_alien_event = -3,
	tac_wait = -4
};

enum tac_flag { TAC_RECONNECT = 1 };
struct tac_state {
	struct netmsg_io *io;
	struct ev_io ev;
	struct ev_timer timer;
	ev_tstamp error_tstamp;
	bool error_printed;
	struct sockaddr_in daddr;
	unsigned flags;
	SLIST_ENTRY(tac_state) link;
};
SLIST_HEAD(tac_list, tac_state);

/**
 * @brief Асинхронная установка tcp соединени
 *
 * @param _s параметры соединения
 * @param _w результат, возвращённый fiber_yield при ожидании установки соединения
 * @param _src исходящий адрес
 * @param _timeout ожидания установки соединения
 */
enum tac_result tcp_async_connect (struct tac_state* _s, ev_watcher* _w,
									struct sockaddr_in* _src, ev_tstamp _timeout);

/**
 * @brief Прервать асинхронную установку соединения
 */
void abort_tcp_async_connect (struct tac_state* _s);

/**
 * @brief Выполнить tcp соединение с блокировкой нити и заданным таймаутом
 */
int tcp_connect (struct sockaddr_in* _daddr, struct sockaddr_in* _saddr, ev_tstamp _timeout);

/**
 * @brief Нить обслуживания списка соединений
 *
 * В качестве параметров передаются:
 *     1) собственный адрес в виде указателя на struct sockaddr_in;
 *     2) список соединений в виде указателя на struct tac_list.
 */
void rendevouz (va_list ap);

struct tcp_server_state {
	const char *addr;
	void (*handler)(int fd, void *data, struct tcp_server_state *state);
	void (*on_bind)(int fd);
	void *data;
	struct sockaddr_storage saddr;
	ev_io io;
};
void tcp_server (va_list _ap);
void tcp_server_stop (struct tcp_server_state* _state);
void udp_server (va_list _ap);
int server_socket (int _type, struct sockaddr* _saddr, int _nonblock, void (*_on_bind)(int), int (*_sleep)(ev_tstamp));

int atosin(const char *orig, struct sockaddr_in *addr);
int atosun(const char *orig, struct sockaddr_un *addr);
int atosaddr(const char *orig, struct sockaddr *addr);
const char *sintoa(const struct sockaddr_in* _addr, char* _buf);
const char *saddrtoa(const struct sockaddr* _addr, char* _buf);
const char *net_fd_name(int fd);
const char *net_sin_name(const struct sockaddr_in *addr);
int net_fixup_addr(char **addr, int port);
#endif
