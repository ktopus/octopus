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

	ssize_t r = netmsg_wbuf_writev (_ev->fd, &io->wbuf);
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
	ssize_t r = netmsg_rbuf_recv (io->fd, &io->rbuf, 16*1024);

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

	netmsg_rbuf_init (&_io->rbuf);
	netmsg_wbuf_init (&_io->wbuf);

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

	netmsg_rbuf_reset (&rbuf);
	netmsg_wbuf_reset (&wbuf);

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

int
server_socket (int _type, struct sockaddr *_saddr, int _nonblock, void (*_on_bind)(int), int (*_sleep)(ev_tstamp))
{
	_nonblock = !!_nonblock;

	int fd;
	if ((fd = socket (_saddr->sa_family, _type, 0)) < 0)
	{
		say_syserror ("socket");
		return -1;
	}

	int one = 1;
	struct linger ling = { 0, 0 };
	if ((setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof (one)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof (one)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_LINGER, &ling, sizeof (ling))  < 0))
	{
		say_syserror ("setsockopt");
		goto error;
	}

	if ((_type == SOCK_STREAM) && (_saddr->sa_family == AF_INET))
	{
		if (setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof (one)) < 0)
		{
			say_syserror ("setsockopt");
			goto error;
		}
	}

	if (ioctl (fd, FIONBIO, &_nonblock) < 0)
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

	if (_on_bind)
		_on_bind (-1);

	//
	// Начинаем привязку сокета к адресу
	//
	u32 bind_count = 0;
	while (bind (fd, _saddr, saddr_size) < 0)
	{
		if ((errno != EADDRINUSE) || !_sleep)
		{
			say_syserror ("bind(%s)", saddr_str);
			goto error;
		}

		//
		// Раз в 10 секунд выводим сообщение о попытках биндинга
		//
		if (((bind_count++)%100) == 0)
		{
			say_syserror ("bind(%s)", saddr_str);
			say_info ("will retry binding after 1 seconds.");
		}

		//
		// Ждём с помощью переданной функции в течении десятой секунды. Здесь
		// нельзя ставить большое время ожидания, чтобы порт мог быть захвачен
		// как можно быстрее
		//
		if (_sleep (0.1) < 0)
		{
			say_warn ("%s: abort sleep on bind", __func__);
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

	if (_on_bind)
		_on_bind (fd);

	if (_type == SOCK_STREAM)
	{
		if (listen (fd, cfg.backlog) < 0)
		{
			say_syserror ("listen");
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
tcp_server_stop (struct tcp_server_state* _state)
{
	if (_state->io.fd == -1)
		return;

	if (((struct sockaddr *)&_state->saddr)->sa_family == AF_UNIX)
		unlink (((struct sockaddr_un *)&_state->saddr)->sun_path);

	ev_io_stop (&_state->io);
	close (_state->io.fd);
	_state->io.fd = -1;
}

void
tcp_server (va_list _ap)
{
	struct tcp_server_state state;
	state.io.coro = 1;
	state.addr    = va_arg(_ap, const char*);
	state.handler = va_arg(_ap, void (*)(int, void*, struct tcp_server_state*));
	state.on_bind = va_arg(_ap, void (*)(int fd));
	state.data    = va_arg(_ap, void*);

	//
	// Проверяем корректность задания адреса
	//
	if (!state.addr)
		return;
	if (atosaddr (state.addr, (struct sockaddr *)&state.saddr) < 0)
		return;

	//
	// Открываем сокет, на котором будем слушать входящие соединения
	//
	int fd;
	if ((fd = server_socket (SOCK_STREAM, (struct sockaddr*)&state.saddr, 1, state.on_bind, fiber_sleep)) < 0)
		return;
	//
	// Тип сокета
	//
	int af_inet = ((struct sockaddr *)&state.saddr)->sa_family == AF_INET;

	@try
	{
		//
		// Запускаем обработку событий на сокете входящих соединений
		//
		ev_io_init (&state.io, (void *)fiber, fd, EV_READ);
		ev_io_start (&state.io);

		//
		// Цикл приёма входящих соединений
		//
		for (;;)
		{
			//
			// Ждём входящее соединение или сообщения NULL
			//
			void* w = fiber_yield ();
			assert (!w || (w == &state.io));
			if (!w)
			{
				//
				// Сообщение NULL может прислать только fiber_cancel
				//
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
				// Параметр для передачи в вызовы настройки сокета
				//
				static const int one = 1;

				//
				// Не удалось установить для сокета отсутствие блокировки при
				// ожидании данных. Обрабатывать такие сокеты нельзя, так как
				// это полностью заблокирует работу инстанса. Но и останавливать
				// обработку нет смысла, возможно это временные проблемы
				//
				if (ioctl (cfd, FIONBIO, &one) < 0)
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
					// Ничего не делаем, ошибка не фатальная
					//
					if (setsockopt (cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof (one)) < 0)
						say_syserror ("setsockopt failed");
				}

				//
				// Запускаем обработку входящего соединения
				//
				state.handler (cfd, state.data, &state);

				//
				// Если обработчик запросил явную остановку обработки соединений
				// (это ещё один способ прервать обработку входящих запросов)
				//
				if (fiber_is_cancelled (fiber) || !ev_is_active (&state.io))
					return;
			}

			//
			// "Жёсткие" проблемы инстанса, останавливаем работу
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
				ev_io_stop (&state.io);
				if (fiber_sleep (0.5) < 0)
				{
					assert (fiber_is_cancelled (fiber));
					return;
				}
				ev_io_start (&state.io);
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
			//
			// Отключаем приём входящих соединений на время периода ожидания
			//
			ev_io_stop (&state.io);
			if (fiber_sleep (1.0) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				return;
			}
			ev_io_start (&state.io);
		}
	}
	@finally
	{
		tcp_server_stop (&state);
		say_info ("tcp_server is stopped");
	}
}

void
udp_server (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	void (*handler) (const char*, ssize_t, void*) = va_arg (_ap, void (*)(const char*, ssize_t, void*));
	void (*on_bind) (int) = va_arg (_ap, void (*)(int fd));
	void* data = va_arg (_ap, void*);

	//
	// Проверяем корректность адреса входящих сообщений
	//
	if (!addr)
		return;
	struct sockaddr_in saddr;
	if (atosin (addr, &saddr) < 0)
		return;

	//
	// Сокет приёма входящих сообщений
	//
	int fd;
	if ((fd = server_socket (SOCK_DGRAM, (struct sockaddr *)&saddr, 1, on_bind, NULL)) < 0)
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
			int w = fiber_io_ready (fd, EV_READ, 0);
			if (w < 0)
			{
				assert (fiber_is_cancelled (fiber));
				break;
			}

			ssize_t sz = 0;
#if HAVE_RECVMMSG
			while ((sz = recvmmsg (fd, msgvec, RECVMMSG_VEC, MSG_DONTWAIT, NULL)) > 0)
			{
				for (int i = 0; i < sz; ++i)
					handler (msgvec[i].msg_hdr.msg_iov->iov_base, msgvec[i].msg_len, data);
			}
#else
			while ((sz = recv (fd, buf, MAXUDPPACKETLEN, MSG_DONTWAIT)) > 0)
				handler (buf, sz, data);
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
	@finally
	{
		free (buf);
		free (iovec);
		free (msgvec);
		close (fd);
	}
}

int
atosin(const char *orig, struct sockaddr_in *addr)
{
	int port;
	addr->sin_family = AF_UNSPEC;

	if (orig == NULL || *orig == 0) {
		say_warn("empty addr, using INADDR_ANY");
		addr->sin_addr.s_addr = INADDR_ANY;
		return -1;
	}

	if (strlen(orig) > 24) {
		say_error("too long addr: %s", orig);
		return -1;
	}

	char str[25];
	strncpy(str, orig, 25);
	str[24] = 0;

	char *colon = strchr(str, ':');

	if (colon != NULL) {
		*colon = 0;
		port = atoi(colon + 1); /* port is next after ':' */
	} else {
		port = atoi(str);
	}

	if (port <= 0 || port >= UINT16_MAX) {
		say_error("bad port in addr: %s", orig);
		return -1;
	}

	memset(addr, 0, sizeof(*addr));

	if (colon == NULL || colon == str) { /* "33013" ":33013" */
		addr->sin_addr.s_addr = INADDR_ANY;
	} else {
		if (inet_aton(str, &addr->sin_addr) == 0) {
			say_syserror("inet_aton");
			return -1;
		}
	}

	addr->sin_family = AF_INET;
	addr->sin_port = htons(port);
	return 0;
}

int
atosun(const char *str, struct sockaddr_un *addr)
{
	if (strlen(str) + 1 > sizeof(addr->sun_path)) {
		say_error("too long addr: %s", str);
		return -1;
	}
	addr->sun_family = AF_UNIX;
	strcpy(addr->sun_path, str);
	return 0;
}

int
atosaddr(const char *str, struct sockaddr *addr)
{
	if ((*str == '.' && *(str + 1) == '/') || *str == '/')
		return atosun(str, (struct sockaddr_un *)addr);
	else
		return atosin(str, (struct sockaddr_in *)addr);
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
