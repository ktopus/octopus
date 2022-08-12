/*
 * Copyright (C) 2014 Mail.RU
 * Copyright (C) 2014, 2017 Yuriy Vostrikov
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

#include <sys/socket.h>
#include <sys/ioctl.h>
#include <sys/types.h>

#import <net_io.h>
#import <spawn_child.h>
#import <fiber.h>
#import <say.h>
#import <util.h>
#import <palloc.h>
#import <net_io.h>
#import <octopus.h>
#import <cfg/defs.h>

#if CFG_snap_dir
#import <log_io.h>
#endif

/**
 * @brief Заголовок запроса к процессу-шаблону на форк и выполнение
 *        заданной функции
 *
 * Мы можем передавать указатели на функции, так как взаимодействуют
 * между собой процессы, разделяющие общий код и, следовательно, имеющие
 * одно и то же адресное пространство и адреса процедур и функций.
 */
struct fork_request
{
	/**
	 * @brief Имя запроса
	 */
	char name[64];

	/**
	 * @brief Обработчик
	 *
	 * @param[in] _parent_fd сокет для взаимодействия с запустившим данный
	 *                       обработчик процессом
	 * @param[in] _fd дополнительный файловый дескриптор
	 * @param[in] _data дополнительные данные
	 * @param[in] _len размер дополнительных данных
	 */
	int (*handler) (int _parent_fd, int _fd, void* _data, int _len);
};

/**
 * @brief Ответ на запрос о форке от процесса-шаблона основному процессу
 */
struct fork_reply
{
	/**
	 * @brief Процесс, порождённый процессом-шаблоном
	 */
	pid_t pid;
};

/**
 * @brief Форк процесса с передачей в родительский процесс сокета для
 *        взаимодействия с порождённым процессом, а в дочерний процесс
 *        сокета для взаимодействия с родительским процессом
 */
static pid_t
fork_pair (int _type, int* _sock)
{
	//
	// Сокеты для связи в пару
	//
	int socks[2];
	pid_t pid;

	//
	// Соединяем два сокета
	//
	if (socketpair (AF_UNIX, _type, 0, socks) == -1)
	{
		say_syserror ("socketpair");
		return -1;
	}

	//
	// Настраиваем сокет, через который будет выполняться взаимодействие
	// родительского процесса с дочерним
	//
	// FIXME: заменять или нет на fcntl (..., O_NONBLOCK, ...)?
	//
	int opt = 1;
	if (ioctl (socks[1], FIONBIO, &opt) < 0)
	{
		close (socks[0]);
		close (socks[1]);
		return -1;
	}

	//
	// Выполняем форк процесса
	//
	if ((pid = oct_fork()) == -1)
	{
		say_syserror ("fork");
		close (socks[0]);
		close (socks[1]);

		return -1;
	}

	//
	// В родительском процессе закрываем первый сокет и возвращаем
	// второй
	//
	if (pid)
	{
		*_sock = socks[1];
		close (socks[0]);
	}
	//
	// В дочернем процессе закрываем второй сокет и возвращаем
	// первый
	//
	else
	{
		*_sock = socks[0];
		close (socks[1]);
	}

	//
	// Возвращаем результат форка
	//
	return pid;
}

/**
 * @brief Сокет для обмена командами с процессом-шаблоном из главного
 *        процесса
 */
static int spawner_fd = -1;

ssize_t
sendfd (int _sock, int _fd, struct iovec* _iov, int _iovlen)
{
	//
	// Буфер для сообщения о передаче файлового дескриптора
	//
	char cmsgbuf[CMSG_SPACE (sizeof (int))];

	//
	// Сообщение для передачи по умолчанию состоит только из данных
	//
	struct msghdr msg = { .msg_iov = _iov, .msg_iovlen = _iovlen };

	//
	// Если требуется передать сокет, то присоединяем его к сообщению
	// через блок управления
	//
	if (_fd >= 0)
	{
		//
		// Память для хранения сообщения о предачи дескриптора
		//
		msg.msg_control   = cmsgbuf;
		msg.msg_controllen = CMSG_LEN (sizeof (int));

		//
		// Записываем дескриптор файла в присоединённый буфер
		//
		struct cmsghdr* cmsg = CMSG_FIRSTHDR (&msg);
		cmsg->cmsg_len   = CMSG_LEN (sizeof (int));
		cmsg->cmsg_level = SOL_SOCKET;
		cmsg->cmsg_type  = SCM_RIGHTS;
		*(int*)CMSG_DATA (cmsg) = _fd;
	}

	//
	// Отправляем сформированное сообщение
	//
	ssize_t r;
	while ((r = sendmsg (_sock, &msg, 0)) < 0)
	{
		say_syserror ("sendmsg");

		if ((errno != EAGAIN) || errno != EWOULDBLOCK || errno != EINTR)
			break;
	}

	return r;
}

ssize_t
recvfd (int _sock, int* _fd, struct iovec* _iov, int _iovlen)
{
	//
	// Буфер для получения файлового дескриптора
	//
	char fdbuf[CMSG_SPACE (sizeof (int))];

	//
	// Буфер для приёма сообщения
	//
	struct msghdr msg = { .msg_iov = _iov, .msg_iovlen = _iovlen, .msg_control = fdbuf, .msg_controllen = sizeof (fdbuf) };

	//
	// Ожидаем сообщение и распаковываем его
	//
	ssize_t r;
	while ((r = recvmsg (_sock, &msg, 0)) < 0)
	{
		if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
			continue;

		say_syserror ("recvmsg");
		return -1;
	}

	//
	// Если были получены данные
	//
	if (r > 0)
	{
		//
		// Если сообщение не удалось получить полностью
		//
		if (msg.msg_flags&MSG_CTRUNC)
		{
			say_error ("recvmsg: control data truncated");
			return -1;
		}

		//
		// Полученный дескриптор файла (если передавался)
		//
		struct cmsghdr* cmsg = CMSG_FIRSTHDR (&msg);
		if (cmsg)
			memcpy (_fd, CMSG_DATA (cmsg), sizeof (int));
	}

	return r;
}

static void
flush_and_exit (void)
{
	fflush (NULL);

	_exit (0);
}

static int
fork_spawner ()
{
	int fsock;
	pid_t pid;

	assert(fiber == sched);

	//
	// Запускаем процесс-шаблон
	//
	pid = fork_pair (SOCK_SEQPACKET, &fsock);
	if (pid < 0)
		return -1;

	//
	// Для родительского процесса запоминаем сокет для взаимодействия
	// с процессом-шаблоном в глобальной переменной, в процессе-шаблоне
	// он останется равным 0 и выходим
	//
	if (pid > 0)
	{
		spawner_fd = fsock;
		return pid;
	}

	//
	// Закрываем все сокеты процесса-шаблона кроме нужных для работы функций
	// в процессах, порождённых из процесса-шаблона
	//
#if CFG_snap_dir
#if !OCT_CHILDREN
#error CFG_snap_dir implies OCT_CHILDREN
#endif
	extern int keepalive_pipe[2];
	close_all_xcpt (6, fsock, stderrfd, sayfd, keepalive_pipe[1], xdir_fd (g_snap_dir), xdir_fd (g_wlog_dir));
#elif OCT_CHILDREN
	extern int keepalive_pipe[2];
	close_all_xcpt(4, fsock, stderrfd, sayfd, keepalive_pipe[1]);
#else
	close_all_xcpt(3, fsock, stderrfd, sayfd);
#endif

	//
	// Настраиваем основную нить, которая будет работать в процессе, порождённом
	// процессом-шаблоном
	//
	fiber = sched = [Fiber alloc];
	fiber->ushard = -1;
	sched->name = "spawner";
	title ("");
	say_info ("spawner started");

	struct sigaction sa;
	memset (&sa, 0, sizeof(sa));
	sigemptyset (&sa.sa_mask);
	sa.sa_handler = SIG_IGN;
	if (sigaction (SIGCHLD, &sa, 0) == -1)
		say_syserror ("sigaction");

	//
	// В процессе-шаблоне входим в бесконечный цикл опроса сокета связи с основным
	// процессом на предмет запросов на порождение процессов
	//
	for (;;)
	{
		//
		// Буфер для приёма заголовка запроса
		//
		struct fork_request request;

		//
		// Буфер для приёма дополнительных данных
		//
		char buf[512*1024];
		//
		// Вектор для приёма данных состоит из заголовка и дополнительных данных
		//
		struct iovec iov[2] =
		{
			{ .iov_base = &request, .iov_len = sizeof (request) },
			{ .iov_base = buf     , .iov_len = sizeof (buf)     }
		};

		//
		// Ждём запрос и извлекаем из него данные
		//
		int fd = -1;
		ssize_t len = recvfd (fsock, &fd, iov, nelem (iov));

		//
		// Проверяем корректность получения запроса
		//
		if ((len == 0) || (len < 0) || (len == (sizeof (request) + sizeof (buf))))
		{
			//
			// FIXME: что-то непонятное - man 2 kill первый параметр - это pid, второй - сигнал,
			//        если pid - 0, то сигнал посылается всем процессам, за исключением системных,
			//        входящих в группу процесса - отправителя. С другой стороны отправка сигнала
			//        0 процессу с заданным pid на самом деле просто проверяет возможность отправки
			//        сигналов этому процессу, то есть здесь это может быть просто проверка наличия
			//        данного процесса и прав доступа к нему
			//
			if ((len < 0) && (kill (0, master_pid) != -1))
				say_syserror ("recvmsg");

			//
			// Если количество полученных данных в точности равно суммарному
			// размеру буферов под приём запроса, то сообщаем об ошибке
			// переполнения
			//
			if (len == (sizeof (request) + sizeof (buf)))
				say_error("spawner: request buffer overflow");

			_exit (0);
		}

		//
		// Форкаем процесс-шаблон
		//
		// После этого форка нам вернётся сокет для взаимодействия с порождённым
		// процессом, его нам надо будет передать родительскому процессу
		//
		int sock = -1;
		pid = fork_pair (SOCK_STREAM, &sock);
		//
		// В самом процессе-шаблоне отвечаем на запрос о создании форка
		// процессу, который его запросил
		//
		if (pid != 0)
		{
			//
			// В качестве ответа возвращаем pid порождённого процесса
			//
			struct fork_reply reply = { .pid = pid };
			struct iovec iov[1] =
			{
				{ .iov_base = &reply, .iov_len = sizeof (reply) }
			};

			//
			// Передаём родительскому процессу pid порождённого процесса и
			// сокет для взаимодействия с ним
			//
			if (sendfd (fsock, sock, iov, nelem (iov)) < 0)
				_exit (0);
			//
			// Закрываем в процессе-шаблоне свой дубликат сокета для взаимодействия
			// с порождённым процессом
			//
			close (sock);

			//
			// Если родительский процесс передал через нас порождённому процессу
			// файловый дескриптор, то закрываем его копию в процессе-шаблоне
			//
			if (fd != -1)
				close (fd);
		}
		//
		// В порождённом на основе процесса шаблона процессе
		//
		else
		{
			//
			// Закрываем свою копию дескриптора файла через который взаимодействуют
			// родительский процесс и процесс-шаблон
			//
			close (fsock);

			//
			// Инициализируем подсистему обработки событий
			//
			octopus_ev_init ();
			//
			// Инициализируем основную нить для работы
			//
			fiber_init (request.name);
			title ("");
			say_info ("%s spawned", request.name);
#ifdef HAVE_LIBELF
			struct symbol *sym = addr2symbol (request.handler);
			say_debug ("worker %p:%s(fd:%d)", request.handler, sym ? sym->name : "(unknown)", sock);
#endif
			//
			// Регистрируем функцию для сброса всех буферов перед выходом
			//
			atexit (flush_and_exit);

			//
			// Запускаем запрошенный обработчик - это подвесит данный поток
			//
			int rc = request.handler (sock, fd, buf, len - sizeof(request));

			//
			// Немного непонятно зачем, если мы выполняем этот сброс в
			// зарегистрированном ранее обработчике
			//
			fflush (NULL); /* safe, because all inherited fd's were closeed */
			_exit (rc);
		}
	}
}

static void
io_ready (int event)
{
	//
	// FIXME: что здесь проверяется?
	//
	// Скорее всего здесь проверяется, то не мы являемся нитью, которая уже
	// вызвана в ответ на событие для заданного сокета, так как если это мы,
	// то не имеет смысла ждать
	//
	if (fiber != sched)
	{
		ev_io io = { .coro = 1 };
		ev_io_init (&io, (void*)fiber, spawner_fd, event);
		ev_io_start (&io);
		yield ();
		ev_io_stop (&io);
	}
}

struct child
spawn_child (const char* _name, int (*_h) (int, int, void*, int), int _fd, const void* _data, int _len)
{
	static struct child err = { .pid = -1, .fd = -1};

	//
	// Блокировка для принудительного выстраивания запросов на порождение
	// процессов в очередь
	//
	static struct rwlock lock;

	//
	// Процесс-шаблон должен быть уже запущен
	//
	assert (spawner_fd != -1);

	//
	// Запрос на форк к процессу-щаблону
	//
	struct fork_request request = { .handler = _h };
	strncpy (request.name, _name, sizeof (request.name) - 1);
	request.name[sizeof (request.name) - 1] = '\0';

	//
	// Данные для передачи процессу-шаблону состоят из заголовка и дополнительных
	// данных
	//
	struct iovec req_iov[2] =
		{
			{ .iov_base = &request    , .iov_len = sizeof (request) },
			{ .iov_base = (void*)_data, .iov_len = _len             }
		};

	//
	// Блокируем глобальный лок, чтобы гарантировать, что запросы/ответы на
	// порождение процессов к процессу-шаблону будут идти строго последовательно
	//
	wlock (&lock);

	//
	// Ждём готовности сокета для обмена данными с процессом-шаблоном на запись
	//
	io_ready (EV_WRITE);

	//
	// Оправляем запрос на создание процесса-обработчика процессу-шаблону вместе
	// с файловым дескриптором и заданными данными
	//
	if (sendfd (spawner_fd, _fd, req_iov, nelem (req_iov)) < 0)
	{
		wunlock (&lock);
		return err;
	}

	//
	// Буфера для получения ответа от процесса шаблона
	//
	// Дескриптор файла для обмена данными с процессом, порождённым процессом-шаблоном
	//
	int child_fd = -1;
	//
	// pid процесса, порождённого процессом шаблоном
	//
	struct fork_reply reply;
	struct iovec rep_iov[1] = { { .iov_base = &reply, .iov_len = sizeof (reply) } };

	//
	// Ждём в неблокирующем остальные нити режиме ответа от процесса-шаблона
	//
	io_ready (EV_READ);
	//
	// Как только данные поступили - читаем ответ
	//
	ssize_t r = recvfd (spawner_fd, &child_fd, rep_iov, nelem (rep_iov));

	//
	// Разблокируем глобальный лок
	//
	wunlock (&lock);

	//
	// Если ошибка ответа или отсутствие данных от процесса-шаблона, то
	// возвращаем ошибку
	//
	if (r <= 0)
	{
		if (r == 0)
			say_error ("recvfd: EOF");
		return err;
	}

	//
	// Возвращённый файловый дескриптор (child_fd) уже находится в неблокирующемся
	// режиме, это сделал fork_pair
	//

	//
	// Процесс-шаблон не смог запустить процесс, возвращаем ошибку
	//
	if (reply.pid <= 0)
	{
		say_error ("unable to spawn %s", _name);
		return err;
	}

	//
	// Возвращаем pid и дескриптор для взаимодействия с порождённым процессом
	//
	assert (child_fd >= 0);
	return (struct child){ .pid = reply.pid, .fd = child_fd };
}

/**
 * @brief Запуск процесса шаблона для порождения процессов-обработчиков
 */
static void
spawner_mod_init ()
{
	if (fork_spawner () < 0)
		panic ("unable to fork spawner");
}

static struct tnt_module spawner_mod =
{
	.name = "spawner",
	.init = spawner_mod_init,
};

register_module (spawner_mod)
register_source ()
