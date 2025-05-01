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
#include <net_buf.h>

#include <third_party/queue.h>

#include <stdbool.h>
#include <sys/uio.h>
#include <netinet/in.h>
#include <sys/un.h>

#define NETMSG_IO_SHARED_POOL	1
#define NETMSG_IO_LINGER_CLOSE	2
@interface netmsg_io : Object {
@public
	struct tbuf rbuf;
	struct net_wbuf wbuf;
	ev_io in;
	ev_io out;
	int fd;
	int rc;
	int flags;
}
- (id)release; /* do not override : IMP caching in process_requests()  */
- (id)retain; /* do not override : IMP caching in process_requests()  */
- (void)close;
- (void)linger_close;
- (void)data_ready;
- (void)tac_event:(int)fd; /* called on tcp_async_connect() result */
@end

void netmsg_io_init (struct netmsg_io* _io, int _fd);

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

//
// FIXME: перенести в net_utils.*
//
/**
 * @brief Коды результата обработки событий асинхронного соединения с заданным
 *        адресом
 */
typedef enum tac_result
{
	/**
	 * @brief Ошибка установки соединения. errno содержит код ошибки
	 */
	tac_error = -1,

	/**
	 * @brief NULL сообщение
	 */
	tac_null = -2,

	/**
	 * @brief Сообщение/событие не относится к данному соединению
	 */
	tac_alien_event = -3,

	/**
	 * @brief Соединение находится в состоянии установления. Необходимо
	 *        придти позже
	 */
	tac_wait = -4
} tac_result;

/**
 * @brief Флаги установки соединения с заданным адресом
 */
/** @{*/
/**
 * @brief Соединение находится в режиме автоматического восстановления
 *        при сбоях
 */
#define TAC_RECONNECT (1)
/** @}*/

struct netmsg_io;

/**
 * @brief Состояние соединения с заданным адресом
 */
typedef struct tac_state
{
	/**
	 * @brief Поле для связывания состояний в список
	 */
	LIST_ENTRY(tac_state) link;

	/**
	 * @brief Флаги состояния
	 */
	unsigned flags;

	/**
	 * @brief Адрес, с которым выполняется соединение
	 */
	struct sockaddr_in daddr;

	/**
	 * @brief Время, когда была диагностирована ошибка
	 */
	ev_tstamp error_tstamp;

	/**
	 * @brief Было ли выведено в лог сообщение об ошибке
	 */
	bool error_printed;

	/**
	 * @brief Ассоциированный с данным состоянием объект ввода/вывода
	 *
	 * Используется для автоматической установки и поддержания соединений
	 * в нити rendevouz.
	 */
	struct netmsg_io* io;

	/**
	 * @brief Событие для отслеживания установки соединения
	 *
	 * Отслеживаем установку соединения по событию готовности к записи
	 * данных в сокет EV_WRITE.
	 */
	struct ev_io ev;

	/**
	 * @brief Событие для отслеживания таймаута установки соединения
	 */
	struct ev_timer timeout;
} tac_state;

/**
 * @brief Тип для списка состояний соединения
 *
 * Используем список для быстрого удаления из него соединений. Удаление из
 * SLIST работает относительно долго, если удаляемый элемент не является
 * первым в списке (в цикле выполняется поиск удаляемого элемента начиная
 * с начала списка).
 */
typedef LIST_HEAD(tac_list, tac_state) tac_list;

/**
 * @brief Асинхронная установка tcp соединени
 *
 * @param _s параметры соединения
 * @param _w результат, возвращённый fiber_yield при ожидании установки соединения
 * @param _src исходящий адрес
 * @param _timeout ожидания установки соединения
 */
enum tac_result tcp_connect_async (struct tac_state* _s, void* _w, struct sockaddr_in* _src,
								   ev_tstamp _timeout);

/**
 * @brief Прервать асинхронную установку соединения
 */
void tcp_connect_async_stop (struct tac_state* _s);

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
 *
 * FIXME: остаётся в net_io, так как работает с полем tac_state::io.
 */
void rendevouz (va_list ap);

/**
 * @name Соединение с заданным адресом
 *
 * Асинхронное соединение выполняется в три этапа:
 *     1) запуск соединения preconnect
 *     2) ожидание на сокете события готовности к записи или таймаута
 *     3) финализация соединения postconnect
 *
 * Данный алгоритм и функции pre/postconnect используются при соединении
 * с заданным адресом в методах класса net_egress и функции fiber_connect.
 */
/** @{*/
int preconnect (const struct sockaddr_in* _addr);
int postconnect (const struct sockaddr_in* _addr, int _fd);
/** @}*/

typedef void (*tcpacceptor) (int, void*);
typedef void (*udpacceptor) (const void*, ssize_t, void*);

void tcp_acceptor (va_list _ap);
void udp_acceptor (va_list _ap);

int atosin(const char* _in, struct sockaddr_in* _out);
int atosun(const char* _in, struct sockaddr_un* _out);
int atosaddr(const char* _in, struct sockaddr* _out);
const char *sintoa(const struct sockaddr_in* _addr, char* _buf);
const char *saddrtoa(const struct sockaddr* _addr, char* _buf);
const char *net_fd_name(int fd);
const char *net_sin_name(const struct sockaddr_in *addr);
int net_fixup_addr(char **addr, int port);

#endif
