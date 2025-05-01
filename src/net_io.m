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

#import <net_io.h>
#import <palloc.h>
#import <salloc.h>
#import <fiber.h>
#import <util.h>
#import <say.h>
#import <objc.h>

#include <third_party/queue.h>

#include <errno.h>
#include <stdlib.h>
#include <sys/uio.h>
#include <sysexits.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/ioctl.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>

void
netmsg_io_shutdown(struct netmsg_io *io, int how)
{
	if ((how == SHUT_WR || how == SHUT_RDWR) && io->out.fd != -1) {
		ev_io_stop(&io->out);
		io->out.fd = -1;
	}
	if ((how == SHUT_RD || how == SHUT_RDWR) && io->in.fd != -1) {
		ev_io_stop(&io->in);
		io->in.fd = -1;
	}
}

void
netmsg_io_close(struct netmsg_io* _io)
{
	if (_io->fd < 0)
		return;

	netmsg_io_shutdown (_io, SHUT_RDWR);
	if (close (_io->fd) < 0)
		say_syswarn ("close");

	_io->fd = -1;
}

ssize_t
netmsg_io_write_for_cb (ev_io* _ev, int _events _unused_)
{
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, out);

	ssize_t r = net_wbuf_writev (_ev->fd, &io->wbuf);
	if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
	{
		say_syswarn ("%s: write to %i[%s] failed", __func__, _ev->fd, net_fd_name (_ev->fd));
		[io close];
		return r;
	}

	if (io->wbuf.bytes == 0)
	{
		ev_io_stop (_ev);
		if (io->flags & NETMSG_IO_LINGER_CLOSE)
		{
			netmsg_io_close (io);
			netmsg_io_release (io);
		}
	}

	return r;
}

void
netmsg_io_write_cb (ev_io* _ev, int _events)
{
	netmsg_io_write_for_cb (_ev, _events);
}

ssize_t
netmsg_io_read_for_cb (ev_io* _ev, int _events _unused_)
{
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, in);

	//
	// Гарантируем наличие свободного места в буфере для приёма данных и
	// загружаем данные
	//
	ssize_t r = net_rbuf_recv (io->fd, &io->rbuf, 16*1024);

	//
	// Данные приняты
	//
	[io data_ready];

	//
	// Ошибка чтения из сокета, выводим предупреждение
	//
	if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
		say_syswarn ("%s: recv (%i/%i) from %s failed", __func__, _ev->fd, io->fd,
					 net_fd_name (_ev->fd));

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой стороны),
	// то закрываем соединение
	//
	if (r <= 0)
		[io close];

	return r;
}

void
netmsg_io_read_cb (ev_io* _ev, int _events)
{
	netmsg_io_read_for_cb (_ev, _events);
}

void
netmsg_io_init (struct netmsg_io* _io, int _fd)
{
	_io->rc = 1;

	net_rbuf_init (&_io->rbuf);
	net_wbuf_init (&_io->wbuf);

	ev_init (&_io->in , netmsg_io_read_cb );
	ev_init (&_io->out, netmsg_io_write_cb);

	if (_fd >= 0)
		netmsg_io_setfd (_io, _fd);
	else
		_io->fd = -1;
}

void
netmsg_io_setfd(struct netmsg_io *io, int fd)
{
	io->fd = fd;
	ev_io_set(&io->in, fd, EV_READ);
	ev_io_set(&io->out, fd, EV_WRITE);
}

@implementation netmsg_io
-(id)
retain
{
	netmsg_io_retain (self);
	return self;
}

-(id)
release
{
	netmsg_io_release (self);
	return (id)nil;
}

//
// never call [free] directly, use [release]
//
-(void)
free
{
	if (fd != -1)
		[self close];

	net_rbuf_reset (&rbuf);
	net_wbuf_reset (&wbuf);

	[super free];
}

- (void)
data_ready
{
}

- (void)
tac_event:(int)event
{
	(void)event;
}

- (void)
shutdown:(int)how
{
	netmsg_io_shutdown(self, how);
}

- (void)
close
{
	netmsg_io_close(self);
}

- (void)
linger_close
{
	if (fd < 0)
		return;
	if (wbuf.bytes == 0)
		return netmsg_io_close(self);

	netmsg_io_retain(self);
	netmsg_io_shutdown(self, SHUT_RD);
	flags |= NETMSG_IO_LINGER_CLOSE;
}

@end

enum tac_result
tcp_connect_async (struct tac_state* _s, void* _w, struct sockaddr_in* _src,
				   ev_tstamp _timeout)
{
	int	optval = 1;

	int fd = _s->ev.fd;
	if (fd < 0)
	{
		fd = socket (AF_INET, SOCK_STREAM, 0);
		if (fd < 0)
		{
			say_syserror ("socket");
			goto error;
		}

		if (ioctl (fd, FIONBIO, &optval) < 0)
		{
			say_syserror ("ioctl");
			goto error;
		}

		if ((setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0) ||
			(setsockopt (fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0))
		{
			say_syserror ("setsockopt");
			goto error;
		}

		if (_src)
		{
			if (bind (fd, (struct sockaddr *)_src, sizeof(*_src)) < 0)
			{
				say_syserror ("bind(%s)", sintoa (_src, NULL));
				goto error;
			}
		}

		if (connect (fd, (struct sockaddr *)&_s->daddr, sizeof(_s->daddr)) < 0)
		{
			if (errno != EINPROGRESS)
			{
				say_syserror ("connect");
				goto error;
			}
		}

		_s->error_tstamp = 0;

		_s->ev.coro  = 1;
		_s->ev.epoch = fiber->epoch;
		ev_io_init  (&_s->ev, (void*)fiber, fd, EV_WRITE);
		ev_io_start (&_s->ev);

		_s->timeout.coro  = 1;
		_s->timeout.epoch = fiber->epoch;
		ev_timer_init (&_s->timeout, (void *)fiber, _timeout, 0);
		if (_timeout > 0)
			ev_timer_start (&_s->timeout);

		return tac_wait;
	}

	if (!_w)
		return tac_null;

	if ((_w != &_s->ev) && (_w != &_s->timeout))
		return tac_alien_event;

	ev_timer_stop (&_s->timeout);
	ev_io_stop    (&_s->ev);
	_s->ev.fd = -1;

	if (_w == &_s->timeout)
	{
		errno = ETIMEDOUT;
		say_syserror ("timeout");
		goto error;
	}

	socklen_t optlen = sizeof (optval);
	if (getsockopt (fd, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0)
	{
		say_syserror ("getsockopt");
		goto error;
	}

	if (optval != 0)
	{
		errno = optval;
		goto error;
	}

	return fd;

error:
	_s->error_tstamp = ev_now ();
	if (fd >= 0)
		close (fd);

	return tac_error;
}

void
tcp_connect_async_stop (struct tac_state* _s)
{
	ev_timer_stop (&_s->timeout);
	ev_io_stop (&_s->ev);

	if (_s->ev.fd >= 0)
	{
		close (_s->ev.fd);
		_s->ev.fd = -1;
	}
}

int
tcp_connect (struct sockaddr_in* _daddr, struct sockaddr_in* _saddr, ev_tstamp _timeout)
{
	struct tac_state s = { .daddr = *_daddr, .ev = {.fd = -1} };

	ev_watcher *w = NULL;
	for(;;)
	{
		int r = tcp_connect_async (&s, w, _saddr, _timeout);
		switch (r)
		{
			case tac_wait:
				w = fiber_yield ();
				break;

			case tac_error:
			case tac_null:
			case tac_alien_event:
				tcp_connect_async_stop (&s);

			default:
				return r;
		}
	}
}

void
rendevouz (va_list ap)
{
	struct sockaddr_in* self_addr = va_arg (ap, struct sockaddr_in*);
	struct tac_list*    list      = va_arg (ap, struct tac_list*);

	//
	// Таймер принудительного обхода списка соединений. Он нужен для того,
	// чтобы повторно инициировать установку соединения при ошибке
	//
	ev_timer timer = { .coro = 1 };
	ev_timer_init  (&timer, (void*)fiber, 0, 0.1);
	ev_timer_start (&timer);

	//
	// Начинаем цикл обслуживания соединений
	//
	for (;;)
	{
		//
		// Ждём срабатывания таймера, сообщений или событий на списке
		// соединений
		//
		ev_watcher* w = fiber_yield ();
		if (!w && fiber_is_cancelled (fiber))
		{
			//
			// Остановка соединения нужна так как события были ассоциированы
			// с данной нитью. Если этого не сделать, то будут выводиться
			// предупреждения
			//
			struct tac_state* ts;
			LIST_FOREACH (ts, list, link)
				tcp_connect_async_stop (ts);
			break;
		}

		//
		// Проходим по всему списку соединений. Делаем это в безопасном режиме,
		// чтобы учесть возможность удаления соединения из списка при вызове
		// tac_event
		//
		struct tac_state *ts;
		struct tac_state *tmp;
		LIST_FOREACH_SAFE (ts, list, link, tmp)
		{
			assert (ts->io);

			//
			// Если соединение уже установлено или с момента возникновения
			// ошибки прошло слишком мало времени, то ничего не делаем для
			// данного соединения
			//
			if ((ts->io->fd >= 0) || ((ev_now () - ts->error_tstamp) < 0.1))
				continue;

			//
			// Выполняем очередной шаг проверки для соединения из списка
			//
			int state = tcp_connect_async (ts, w, self_addr, 5);
			switch (state)
			{
				//
				// Ошибка соединения. Выводим сообщение только один раз иначе
				// можем получить длинную простыню дубликатов сообщений в лог
				//
				case tac_error:
					if (!ts->error_printed)
						say_syserror ("connect to %s failed", net_sin_name(&ts->daddr));
					ts->error_printed = true;
					break;

				//
				// Это было сообщение о постановке в очередь нового соединения.
				// Игнорируем
				//
				case tac_null:
					continue;

				//
				// Пришло событие, которое относится к другому соединению.
				// Игнорируем
				//
				case tac_alien_event:
					continue;

				//
				// Если соединение пока не установлено, то продолжаем проход
				// по списку
				//
				case tac_wait:
					continue;

				//
				// Соединение установлено, связываем его с объектом ввода/вывода
				// и запускаем его
				//
				// FIXME: Для особого случая, когда клиент и сервер должны быть
				//        запущены на одной и той же машине, но при этом сервер
				//        не запущен то при случайном выборе исходящего порта
				//        клиента он может попасть на порт сервера и Linux
				//        (Ubuntu/22.04) соединит его сам с собой и сообщения
				//        по этому соединению будут восприниматься как ответы.
				//        Отслеживать данную проблему слишком сложно для такого
				//        специального случая
				//
				//        Чтобы гарантировать отсутствие данной проблемы нужно
				//        выбирать порты для сервера из диапазона вне диапазона
				//        портов для клиентских соединений:
				//            $ sysctl net.ipv4.ip_local_port_range
				//            net.ipv4.ip_local_port_range = 32768 60999
				//
				default:
					assert (ts->io->fd < 0);
					say_info ("connect(%i) to %s", state, net_sin_name (&ts->daddr));
					netmsg_io_setfd (ts->io, state);
					ev_io_start (&ts->io->in);
					if (ts->io->wbuf.bytes > 0)
						ev_io_start (&ts->io->out);
					ts->error_printed = false;
					break;
			}

			[ts->io tac_event:state];
		}
	}

	//
	// Останавливаем таймер при остановке нити
	//
	ev_timer_stop (&timer);
}

static int
server_socket (int _type, struct sockaddr *_saddr)
{
	int fd;
	if ((fd = socket (_saddr->sa_family, _type, 0)) < 0)
	{
		say_syserror ("socket");
		return -1;
	}

	int optval = 1;
	struct linger ling = { 0, 0 };
	if ((setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_LINGER, &ling, sizeof (ling))  < 0))
	{
		say_syserror ("setsockopt");
		goto error;
	}

	if ((_type == SOCK_STREAM) && (_saddr->sa_family == AF_INET))
	{
		if (setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof (optval)) < 0)
		{
			say_syserror ("setsockopt");
			goto error;
		}
	}

	if (ioctl (fd, FIONBIO, &optval) < 0)
	{
		say_syserror ("ioctl");
		goto error;
	}

#if OCT_CHILDREN
	int keepalive_count = 0;
#endif

	char buf[22] = {0};
	const char* saddr_str = saddrtoa (_saddr, buf);
	int saddr_size = (_saddr->sa_family == AF_INET) ? sizeof (struct sockaddr_in) : sizeof(struct sockaddr_un);

	//
	// Начинаем привязку сокета к адресу
	//
	u32 count = 0;
	while (bind (fd, _saddr, saddr_size) < 0)
	{
		if (errno != EADDRINUSE)
		{
			say_syserror ("%s: can't bind to %s", __func__, saddr_str);
			goto error;
		}

		//
		// Раз в 10 секунд выводим сообщение о попытках биндинга
		//
		if (((count++)%100) == 0)
			say_syserror ("%s: can't bind to %s, retry after 1s", __func__, saddr_str);

		//
		// Ждём 0.1 секунды. Больше нельзя, пытаемся захватить порт побыстрее
		//
		if (fiber_sleep (0.1) < 0)
		{
			assert (fiber_is_cancelled (fiber));
			goto error;
		}

#if OCT_CHILDREN
		//
		// it is possible to main process die while we looping here
		// so, ping it at least one time a second and die with him
		//
		if ((master_pid != getpid ()) && (keepalive_count++ > 10))
		{
			keepalive_count = 0;
			keepalive ();
		}
#endif
	}

	if (_type == SOCK_STREAM)
	{
		if (listen (fd, cfg.backlog) < 0)
		{
			say_syserror ("%s: can't listen on %s", __func__, saddr_str);
			goto error;
		}
	}

	if (_saddr->sa_family == AF_UNIX)
		say_info ("bound to UNIX/%s", saddr_str);
	else
		say_info ("bound to %s/%s", (_type == SOCK_STREAM) ? "TCP" : "UDP", saddr_str);

	return fd;

error:
	if (fd >= 0)
	{
		close (fd);
		if (_saddr->sa_family == AF_UNIX)
			unlink (((struct sockaddr_un*)_saddr)->sun_path);
	}

	return -1;
}

void
tcp_acceptor (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	tcpacceptor h    = va_arg (_ap, tcpacceptor);
	void*       data = va_arg (_ap, void*);

	struct sockaddr_storage saddr;
	int fd = 1;

	//
	// Проверяем корректность задания адреса
	//
	if (!addr)
	{
		say_error ("%s: no addr", __func__);
		return;
	}
	if (atosaddr (addr, (struct sockaddr*)&saddr) < 0)
	{
		say_error ("%s: bad addr %s", __func__, addr);
		return;
	}

	//
	// Открываем сокет, на котором будем слушать входящие соединения
	//
	if ((fd = server_socket (SOCK_STREAM, (struct sockaddr*)&saddr)) < 0)
		return;

	//
	// Тип сокета
	//
	int af_inet = ((struct sockaddr *)&saddr)->sa_family == AF_INET;
	@try
	{
		//
		// Цикл приёма входящих соединений
		//
		for (;;)
		{
			//
			// Ждём входящие соединения или сообщения NULL
			//
			if (fiber_io_ready (fd, EV_READ, 0) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				return;
			}

			//
			// Принимаем входящее соединение
			//
			int cfd;
			while ((cfd = accept (fd, NULL, NULL)) > 0)
			{
				//
				// Переводим принятый сокет клиента в неблокирующий режим
				//
				int optval = 1;
				if (ioctl (cfd, FIONBIO, &optval) < 0)
				{
					say_syserror ("ioctl");
					close (cfd);
					continue;
				}

				//
				// Для сетевых соединений
				//
				if (af_inet)
				{
					//
					// Ничего не делаем, ошибка не фатальная, только сообщаем
					//
					optval = 1;
					if (setsockopt (cfd, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof (optval)) < 0)
						say_syserror ("setsockopt failed");

					//
					// Донастраиваем сокет
					//
					cfd = postconnect ((struct sockaddr_in*)&saddr, cfd);
					if (cfd < 0)
						continue;
				}

				//
				// Запускаем приём входящего соединения
				//
				h (cfd, data);
				if (fiber_is_cancelled (fiber))
					return;
			}

			//
			// "Жёсткие" проблемы инстанса, останавливаем работу сервера
			//
			if ((errno == EINVAL) || (errno == EBADF) || (errno == ENOTSOCK))
				return;

			//
			// Слишком много входящих запросов, попробуем снова через полсекунды
			//
			if (errno == EMFILE)
			{
				say_error ("can't accept, too many open files, throttling");

				//
				// Отключаем приём входящих соединений на время периода ожидания
				//
				if (fiber_sleep (0.5) < 0)
				{
					assert (fiber_is_cancelled (fiber));
					return;
				}

				continue;
			}

			//
			// Если нас попросили повторить позже, то переходим на ожидание
			// входящих запросов
			//
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				continue;

			//
			// В случае всех прочих ошибок попробуем снова через секунду
			//
			say_syserror ("accept");
			if (fiber_sleep (1.0) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				return;
			}

			//
			// Чистим память нити
			//
			fiber_gc ();
		}
	}
	@catch (...)
	{
		say_error ("%s: got exception", __func__);
	}
	@finally
	{
		say_info ("tcp_server is stopped");
		if (fd >= 0)
		{
			if (((struct sockaddr *)&saddr)->sa_family == AF_UNIX)
				unlink (((struct sockaddr_un *)&saddr)->sun_path);
			close (fd);
		}
	}
}

void
udp_acceptor (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	udpacceptor h    = va_arg (_ap, udpacceptor);
	void*       data = va_arg (_ap, void*);

	struct sockaddr_in saddr;
	int fd = -1;

	//
	// Проверяем корректность адреса входящих сообщений
	//
	if (!addr)
	{
		say_error ("%s: no addr", __func__);
		return;
	}
	if (atosin (addr, &saddr) < 0)
	{
		say_error ("%s: bad addr %s", __func__, addr);
		return;
	}

	//
	// Сокет приёма входящих сообщений
	//
	if ((fd = server_socket (SOCK_DGRAM, (struct sockaddr *)&saddr)) < 0)
		return;

	//
	// Максимальный размер UDP-пакета
	//
	const unsigned MAXUDPPACKETLEN = 65527 + 1; /* +1 for \0 */

#if HAVE_RECVMMSG
#ifndef RECVMMSG_VEC
#define RECVMMSG_VEC 128
#endif

	struct mmsghdr* msgvec = xcalloc (RECVMMSG_VEC, sizeof (struct mmsghdr));
	struct iovec*   iovec  = xcalloc (RECVMMSG_VEC, sizeof (struct iovec));

	char* buf = xmalloc (MAXUDPPACKETLEN*RECVMMSG_VEC);
	for (int i = 0; i < RECVMMSG_VEC; ++i)
	{
		iovec[i].iov_base = buf + MAXUDPPACKETLEN*i;
		iovec[i].iov_len  = MAXUDPPACKETLEN;

		msgvec[i].msg_hdr.msg_iov    = iovec + i;
		msgvec[i].msg_hdr.msg_iovlen = 1;
	}
#else
	char* buf = xmalloc (MAXUDPPACKETLEN);
#endif

	@try
	{
		//
		// Запускаем приём входящих сообщений
		//
		for (;;)
		{
			//
			// Бесконечно ждём получения данных или остановки нити
			//
			if (fiber_io_ready (fd, EV_READ, 0) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				break;
			}

			ssize_t sz = 0;
#if HAVE_RECVMMSG
			while ((sz = recvmmsg (fd, msgvec, RECVMMSG_VEC, MSG_DONTWAIT, NULL)) > 0)
			{
				for (int i = 0; i < sz; ++i)
					h (msgvec[i].msg_hdr.msg_iov->iov_base, msgvec[i].msg_len, data);
			}
#else
			while ((sz = recv (fd, buf, MAXUDPPACKETLEN, MSG_DONTWAIT)) > 0)
				h (buf, sz, data);
#endif
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
				continue;

			say_syserror ("%s: recvfrom", __func__);
			if (fiber_sleep (1) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				break;
			}

			//
			// Чистим память нити
			//
			fiber_gc ();
		}
	}
	@catch (...)
	{
		say_error ("%s: got exception", __func__);
	}
	@finally
	{
		say_info ("udp_server is stopped");
		if (fd >= 0)
			close (fd);
		free (buf);
		free (iovec);
		free (msgvec);
	}
}

int
preconnect (const struct sockaddr_in* _addr)
{
	assert (_addr);

	//
	// Создаём сокет
	//
	int fd = socket (AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
	{
		say_syserror ("socket");
		return -1;
	}

	//
	// Переключаем его в неблокирующий режим
	//
	int optval = 1;
	if (ioctl (fd, FIONBIO, &optval) < 0)
	{
		say_syserror ("ioctl");
		close (fd);
		return -1;
	}

	//
	// Устанавливаем переиспользование адреса
	//
	optval = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("setsockopt");
		close (fd);
		return -1;
	}

	//
	// Запускаем соединение с заданным адресом
	//
	if (connect (fd, (struct sockaddr*)_addr, sizeof (*_addr)) < 0)
	{
		if (errno != EINPROGRESS)
		{
			say_syserror ("connect");
			close (fd);
			return -1;
		}
	}

	return fd;
}

int
postconnect (const struct sockaddr_in* _addr, int _fd)
{
	assert (_fd >= 0);
	assert (_addr);

	//
	// Проверяем отсутствие ошибок на сокете
	//
	int       optval = 1;
	socklen_t optlen = sizeof (optval);
	if (getsockopt (_fd, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0)
	{
		say_syserror ("%s: can't connect to %s, retry later", __func__,
					  sintoa (_addr, NULL));
		close (_fd);
		return -1;
	}
	if (optval != 0)
	{
		errno = optval;
		say_syserror ("%s: can't connect to %s, retry later", __func__,
					  sintoa (_addr, NULL));
		close (_fd);
		return -1;
	}

	//
	// Настраиваем размер буфера для приёма данных. Внимание!!! При
	// задании маленького буфера приём данных начинает дико тормозить.
	// Явное задание размера буфера осталось исторически, сейчас и с
	// настройками сокета по умолчанию всё быстро работает
	//
	optval = 256*1024;
	if (setsockopt (_fd, SOL_SOCKET, SO_RCVBUF, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (_fd);
		return -1;
	}

	//
	// Настраиваем сохранение соединения после обмена данными
	//
	optval = 1;
	if (setsockopt (_fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (_fd);
		return -1;
	}

#ifdef HAVE_TCP_KEEPIDLE
	optval = 20;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_KEEPIDLE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (_fd);
		return -1;
	}

	optval = 3;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_KEEPCNT, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (_fd);
		return -1;
	}
#endif

	return _fd;
}

int
atosin(const char* _in, struct sockaddr_in* _out)
{
	int port;
	_out->sin_family = AF_UNSPEC;

	if (_in == NULL || *_in == 0) {
		say_warn("empty addr, using INADDR_ANY");
		_out->sin_addr.s_addr = INADDR_ANY;
		return -1;
	}

	if (strlen(_in) > 24) {
		say_error("too long addr: %s", _in);
		return -1;
	}

	char str[25];
	strncpy(str, _in, 25);
	str[24] = 0;

	char *colon = strchr(str, ':');

	if (colon != NULL) {
		*colon = 0;
		port = atoi(colon + 1); /* port is next after ':' */
	} else {
		port = atoi(str);
	}

	if (port <= 0 || port >= UINT16_MAX) {
		say_error("bad port in addr: %s", _in);
		return -1;
	}

	memset(_out, 0, sizeof(*_out));

	if (colon == NULL || colon == str) { /* "33013" ":33013" */
		_out->sin_addr.s_addr = INADDR_ANY;
	} else {
		if (inet_aton(str, &_out->sin_addr) == 0) {
			say_syserror("inet_aton");
			return -1;
		}
	}

	_out->sin_family = AF_INET;
	_out->sin_port = htons(port);
	return 0;
}

int
atosun(const char* _in, struct sockaddr_un* _out)
{
	if (strlen(_in) + 1 > sizeof(_out->sun_path)) {
		say_error("too long addr: %s", _in);
		return -1;
	}
	_out->sun_family = AF_UNIX;
	strcpy(_out->sun_path, _in);
	return 0;
}

int
atosaddr(const char* _in, struct sockaddr* _out)
{
	if ((*_in == '.' && *(_in + 1) == '/') || *_in == '/')
		return atosun(_in, (struct sockaddr_un *)_out);
	else
		return atosin(_in, (struct sockaddr_in *)_out);
}

const char*
sintoa (const struct sockaddr_in* _addr, char* _buf)
{
	static char buf[22] = {0}; /* strlen(xxx.xxx.xxx.xxx:yyyyy) + 1 */

	char* pbuf = _buf ?: buf;
	snprintf (pbuf, sizeof(buf), "%s:%i",
			  inet_ntoa(_addr->sin_addr), ntohs(_addr->sin_port));
	return pbuf;
}

const char*
saddrtoa (const struct sockaddr* _addr, char* _buf)
{
	switch (_addr->sa_family)
	{
		case AF_INET:
			return sintoa ((const struct sockaddr_in *)_addr, _buf);

		case AF_UNIX:
			return ((struct sockaddr_un *)_addr)->sun_path;
	}

	panic ("%s: unknown socket type:%i", __func__, _addr->sa_family);
	return NULL;
}

#if CFG_peer
static const char *
sintoname(const struct sockaddr_in *addr)
{
	static struct sockaddr_in sin;
	if (cfg.peer == NULL)
		return NULL;

	for (struct octopus_cfg_peer** c = cfg.peer; *c; ++c)
	{
		if (atosin ((*c)->addr, &sin) < 0)
			continue;

		if (memcmp (addr, &sin, sizeof (sin)) == 0)
			return (*c)->name;

		if ((*c)->feeder_port > 0)
		{
			sin.sin_port = htons ((u16)(*c)->feeder_port);
			if (memcmp (addr, &sin, sizeof (sin)) == 0)
				return (*c)->name;
		}
	}

	return NULL;
}
#endif

const char *
net_sin_name(const struct sockaddr_in *addr)
{
#if CFG_peer
	static char buf[16+22];
	const char *name = sintoname(addr);
	if (name) {
		snprintf(buf, sizeof(buf), "%s/%s", sintoname(addr), sintoa(addr, NULL));
		return buf;
	}
#endif
	return sintoa(addr, NULL);
}

const char *
net_fd_name(int fd)
{
	struct sockaddr_in peer;
	socklen_t peer_len = sizeof(peer);

	if (fd < 3)
		return NULL;

	memset(&peer, 0, peer_len);
	if (getpeername(fd, (struct sockaddr *)&peer, &peer_len) < 0)
		return NULL;

	uint32_t zero = 0;
	if (memcmp(&peer.sin_addr, &zero, sizeof(zero)) == 0)
		return NULL;

	return net_sin_name(&peer);
}

int
net_fixup_addr(char **addr, int port)
{
	if ((*addr == NULL) && (port == 0))
		return 0;

	if ((*addr == NULL) && (port > 0)) /* port override disabled addr */
		*addr = "";

	assert(*addr);

	if (port > 0)
	{
		if (strlen (*addr) == 0)
		{
			/* special case for INADDR_ANY, compat with prev. versions */
			char* tmp = malloc (16);
			sprintf (tmp, "%i", port);
			*addr = tmp;
			return 1;
		}

		int ret = 1;
		char* c = strchr (*addr, ':');
		if (c)
		{
			if (atoi (c + 1) == port) /* already fixed */
				return 0;
			*c = 0;
			ret = -1;
		}

		char *end;
		int aport = strtol (*addr, &end, 10);
		if (*end == 0)
		{
			if (aport == port) /* already fixed, INADDR_ANY special case */
				return 0;
			*addr = "";
			ret = -1;
		}

		/* len = addr + ':' + 5 digit max + \0 */
		char* tmp = malloc (strlen(*addr) + 7);
		sprintf (tmp, "%s:%i", *addr, port);
		*addr = tmp;
		return ret;
	}

	if ((port == 0) && (strlen (*addr) == 0))
	{
		*addr = NULL;
		return 1;
	}

	return 0;
}

register_source ()
