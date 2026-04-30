/**
 * @brief Общие определения и функции сетевой подсистемы octopus
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#define _GNU_SOURCE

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

#include <octopus_ev.h>
#include <say.h>
#include <fiber.h>
#include <net.h>

int
atosin (const char* _in, struct sockaddr_in* _out)
{
	assert (_out);

	_out->sin_family = AF_UNSPEC;

	if ((_in == NULL) || (*_in == '\0'))
	{
		say_warn ("%s: empty addr, using INADDR_ANY", __func__);
		_out->sin_addr.s_addr = INADDR_ANY;
		return -1;
	}

	if (strlen (_in) > 24)
	{
		say_error ("%s: too long addr: %s", __func__, _in);
		return -1;
	}

	char buf[25];
	strncpy (buf, _in, 25);
	buf[24] = '\0';

	int port;
	char* colon = strchr (buf, ':');
	if (colon != NULL)
	{
		*colon = '\0';
		port = atoi (colon + 1); /* port is next after ':' */
	}
	else
	{
		char* end;
		int aport = strtol (buf, &end, 10);
		if (*end == '\0')
		{
			port = aport;
		}
		else
		{
			say_error ("%s: %s you can use port without ip but can't use ip without port", __func__, buf);
			return -1;
		}
	}

	if ((port <= 0) || (port >= UINT16_MAX))
	{
		say_error ("%s: bad port in addr: %s", __func__, _in);
		return -1;
	}

	bzero (_out, sizeof (*_out));
	if ((colon == NULL) || (colon == buf)) /* "33013" ":33013" */
	{
		_out->sin_addr.s_addr = INADDR_ANY;
	}
	else
	{
		if (inet_aton (buf, &_out->sin_addr) == 0)
		{
			say_syserror ("%s: inet_aton", __func__);
			return -1;
		}
	}

	_out->sin_family = AF_INET;
	_out->sin_port   = htons (port);
	return 0;
}

int
atosun (const char* _in, struct sockaddr_un* _out)
{
	assert (_in);
	assert (_out);

	if ((strlen (_in) + 1) > sizeof (_out->sun_path))
	{
		say_error ("%s: too long addr: %s", __func__, _in);
		return -1;
	}

	_out->sun_family = AF_UNIX;
	_out->sun_path[sizeof (_out->sun_path) - 1] = '\0';
	strncpy (_out->sun_path, _in, sizeof (_out->sun_path) - 1);
	return 0;
}

int
atosaddr (const char* _in, struct sockaddr* _out)
{
	assert (_out);

	if (_in && (((*_in == '.') && (*(_in + 1) == '/')) || (*_in == '/')))
		return atosun (_in, (struct sockaddr_un*)_out);
	else
		return atosin (_in, (struct sockaddr_in*)_out);
}

const char*
sintoa (const struct sockaddr_in* _addr, char* _buf)
{
	assert (_addr);

	static char buf[22] = {0}; /* strlen(xxx.xxx.xxx.xxx:yyyyy) + 1 */

	char* pbuf = _buf ?: buf;
	snprintf (pbuf, sizeof (buf), "%s:%i", inet_ntoa (_addr->sin_addr), ntohs(_addr->sin_port));
	return pbuf;
}

const char*
saddrtoa (const struct sockaddr* _addr, char* _buf)
{
	assert (_addr);

	switch (_addr->sa_family)
	{
		case AF_INET:
			return sintoa ((const struct sockaddr_in*)_addr, _buf);

		case AF_UNIX:
			return ((struct sockaddr_un*)_addr)->sun_path;
	}

	panic ("%s: unknown socket type:%i", __func__, _addr->sa_family);
	return NULL;
}

#if CFG_peer
/**
 * @brief Поиск имени инстанса по заданному адресу в конфигурации
 */
static const char*
sintoname (const struct sockaddr_in* _addr)
{
	assert (_addr);

	struct sockaddr_in sin;
	for (struct octopus_cfg_peer** p = cfg.peer; p && *p; ++p)
	{
		//
		// Преобразуем адрес из конфигурации в текстовом виде во
		// внутреннее представление
		//
		if (atosin ((*p)->addr, &sin) < 0)
			continue;

		//
		// Если это искомый адрес, то возвращаем имя инстанса
		//
		if (memcmp (_addr, &sin, sizeof (sin)) == 0)
			return (*p)->name;

		//
		// Заданный адрес может указывать на другие порты соединения с
		// инстансом. В этом случае так же возвращаем данное имя
		//
		if ((*p)->secondary_port >= 0)
		{
			sin.sin_port = htons ((u16)(*p)->secondary_port);
			if (memcmp (_addr, &sin, sizeof (sin)) == 0)
				return (*p)->name;
		}
		if ((*p)->tertiary_port >= 0)
		{
			sin.sin_port = htons ((u16)(*p)->tertiary_port);
			if (memcmp (_addr, &sin, sizeof (sin)) == 0)
				return (*p)->name;
		}
		if ((*p)->feeder_port >= 0)
		{
			sin.sin_port = htons ((u16)(*p)->feeder_port);
			if (memcmp (_addr, &sin, sizeof (sin)) == 0)
				return (*p)->name;
		}
	}

	return NULL;
}
#endif

const char *
net_sin_name (const struct sockaddr_in* _addr)
{
	assert (_addr);

	const char* addr = sintoa (_addr, NULL);

#if CFG_peer
	const char* name = sintoname (_addr);
	if (name)
	{
		int len = strlen (name) + 1 + strlen (addr) + 1;

		char* buf = palloc (fiber->pool, len);
		snprintf (buf, len, "%s/%s", name, addr);
		return buf;
	}
#endif

	return addr;
}

const char*
net_fd_name (int _fd)
{
	struct sockaddr_storage peer;
	socklen_t plen = sizeof (peer);
	bzero (&peer, plen);

	//
	// Не открытые и системные дескрипторы не учитываем
	//
	if (_fd < 3)
		return "[fd less than 3]";

	//
	// Адрес, связанный с данным дескриптором
	//
	if (getpeername (_fd, (struct sockaddr*)&peer, &plen) < 0)
		return "[getpeername failed]";

	//
	// Для UNIX-сокета
	//
	if (peer.ss_family == AF_UNIX)
		return "[unix socket]";

	//
	// Для инет-адреса проверяем, что он не ноль
	//
	uint32_t zero = 0;
	if (memcmp (&(((struct sockaddr_in*)&peer)->sin_addr), &zero, sizeof (zero)) == 0)
		return "[zero addr]";

	//
	// Возвращаем имя, ассоциированное с адресом
	//
	return net_sin_name ((struct sockaddr_in*)&peer);
}

bool
net_addr_is_valid (const char* _addr)
{
	struct sockaddr out;

	return atosaddr (_addr, &out) == 0;
}

int
net_fixup_addr (char** _addr, int _port)
{
	assert (_addr);

	//
	// Если не задан ни адрес ни порт, то исправлять нечего
	//
	if ((*_addr == NULL) && (_port == 0))
		return 0;

	//
	// Если задан только порт, то полагаем, что задан пустой адрес
	//
	if ((*_addr == NULL) && (_port > 0))
		*_addr = xstrdup ("");

	//
	// Если задан порт, то он доопределяет порт адреса или переопределяет
	// его
	//
	if (_port > 0)
	{
		//
		// Если задан пустой адрес, то формируем адрес только из порта
		//
		if (strlen (*_addr) == 0)
		{
			char* tmp = xmalloc (16);
			sprintf (tmp, "%i", _port);
			free (*_addr);
			*_addr = tmp;
			return 1;
		}

		int ret = 1;
		{
			//
			// Если для адреса задан порт
			//
			char* c = strchr (*_addr, ':');
			if (c)
			{
				//
				// Если заданный порт совпадает с портом, заданным для
				// адреса, то больше ничего делать не надо
				//
				if (atoi (c + 1) == _port)
					return 0;

				//
				// Отрезаем порт от адреса
				//
				*c = '\0';
				ret = -1;
			}
		}

		//
		// Специальный случай, когда из адреса задан только порт
		// в виде числа без предшествующего символа ':'
		//
		char* end;
		int aport = strtol (*_addr, &end, 10);
		if (*end == '\0')
		{
			//
			// Если заданный порт совпадает с портом, заданным для
			// адреса, то больше ничего делать не надо
			//
			if (aport == _port)
				return 0;

			//
			// Удаляем порт из адреса (по сути очищаем адрес полностью,
			// будем записывать туда новый порт)
			//
			**_addr = '\0';
			ret = -1;
		}

		//
		// Заданный порт переопределяет порт адреса
		//
		// len = адрес + ':' + 5 (максимум 5 цифр) + '\0'
		//
		char* tmp = xmalloc (strlen (*_addr) + 7);
		sprintf (tmp, "%s:%i", *_addr, _port);
		free (*_addr);
		*_addr = tmp;
		return ret;
	}

	//
	// Нулевой порт сбрасывает пустой адрес (вариант, когда адрес
	// в конфигурации не задан для упрощения последующих проверок)
	//
	if ((_port == 0) && (strlen (*_addr) == 0))
	{
		free (*_addr);
		*_addr = NULL;
		return 1;
	}

	return 0;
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
		say_syserror ("%s: socket", __func__);
		return -1;
	}

	//
	// Переключаем его в неблокирующий режим
	//
	int optval = 1;
	if (ioctl (fd, FIONBIO, &optval) < 0)
	{
		say_syserror ("%s: ioctl FIONBIO", __func__);
		close (fd);
		return -1;
	}

	//
	// Разрешаем использовать один и тот же локальный порт для разных
	// локальных адресов
	//
	optval = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt SO_REUSEADDR", __func__);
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
			say_syserror ("%s: connect", __func__);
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
	// Настраиваем размер буферов для приёма/отправки данных
	//
	// Внимание!!! При задании маленького буфера приём/отправка данных
	// начинает дико тормозить. Явное задание размера буфера осталось
	// исторически, сейчас и с настройками сокета по умолчанию всё быстро
	// работает
	//
	optval = 256*1024;
	if (setsockopt (_fd, SOL_SOCKET, SO_SNDBUF, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt SO_SNDBUF", __func__);
		close (_fd);
		return -1;
	}
	if (setsockopt (_fd, SOL_SOCKET, SO_RCVBUF, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt SO_RCVBUF", __func__);
		close (_fd);
		return -1;
	}

	//
	// Включаем отправку keepalive сообщений для определения проблем с
	// соединением
	//
	// https://habr.com/ru/companies/ispring/articles/869800/
	//
	// То есть данные настройки работают только если на сокете нет данных
	// для отправки
	//
	optval = 1;
	if (setsockopt (_fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt SO_KEEPALIVE", __func__);
		close (_fd);
		return -1;
	}

#ifdef HAVE_TCP_KEEPIDLE
	//
	// Первый keepalive оправляется спустя 5 секунд бездействия
	//
	optval = 5;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_KEEPIDLE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt TCP_KEEPIDLE", __func__);
		close (_fd);
		return -1;
	}
	//
	// И отправляется каждые 5 секунд пока не будет получено подтверждение
	//
	optval = 5;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_KEEPINTVL, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt TCP_KEEPINTVL", __func__);
		close (_fd);
		return -1;
	}
	//
	// Всего делаем 4 попытки и затем переводим сокет в состояние ошибки
	//
	optval = 5;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_KEEPCNT, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt TCP_KEEPCNT", __func__);
		close (_fd);
		return -1;
	}
#endif

	//
	// Отключаем задержку отправки данных ради объединения пакетов. То
	// есть предпочитаем минимизацию задержки отправки данных максимизации
	// скорости
	//
	optval = 1;
	if (setsockopt (_fd, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt TCP_NODELAY", __func__);
		close (_fd);
		return -1;
	}

	//
	// Выключаем ожидание отправки данных на сокете при закрытии, пусть
	// система сама завершает соединение с клиентом. Если данные не дошли,
	// то это его проблема. Повторных отправок не будет
	//
	struct linger ling = { 0/*on/off*/, 0/*в секундах*/ };
	if (setsockopt(_fd, SOL_SOCKET, SO_LINGER, &ling, sizeof (ling))  < 0)
	{
		say_syserror ("%s: setsockopt SO_LINGER", __func__);
		close (_fd);
		return -1;
	}

	return _fd;
}

static int
server_socket_close (int _fd, const struct sockaddr *_saddr, const char* _at)
{
	assert (_saddr);

	if (_fd >= 0)
	{
		if (_at)
			say_syserror ("%s: %s", __func__, _at);

		close (_fd);
		if (_saddr->sa_family == AF_UNIX)
			unlink (((struct sockaddr_un*)_saddr)->sun_path);
	}

	return -1;
}

static int
server_socket (int _type, const struct sockaddr *_saddr)
{
	int fd;
	if ((fd = socket (_saddr->sa_family, _type, 0)) < 0)
		return server_socket_close (fd, _saddr, "socket");

	//
	// Включаем неблокируемый ввод/вывод на сокете, на котором будем
	// принимать входящие соединения (по приходу данных)
	//
	int optval = 1;
	if (ioctl (fd, FIONBIO, &optval) < 0)
		return server_socket_close (fd, _saddr, "ioctl FIONBIO");

	//
	// Разрешаем использовать один и тот же локальный порт для разных
	// локальных адресов
	//
	optval = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0)
		return server_socket_close (fd, _saddr, "setsockopt SO_REUSEADDR");

	//
	// Выключаем ожидание отправки данных на сокете при закрытии, пусть
	// система сама завершает соединение с клиентом
	//
	struct linger ling = { 0/*on/off*/, 0/*в секундах*/ };
	if (setsockopt(fd, SOL_SOCKET, SO_LINGER, &ling, sizeof (ling))  < 0)
		return server_socket_close (fd, _saddr, "setsockopt SO_LINGER");

	//
	// Для TCP/IP сокета
	//
	if ((_type == SOCK_STREAM) && (_saddr->sa_family == AF_INET))
	{
		//
		// Отключаем задержку отправки данных ради объединения пакетов. То
		// есть предпочитаем минимизацию задержки отправки данных максимизации
		// скорости
		//
		if (setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof (optval)) < 0)
			return server_socket_close (fd, _saddr, "setsockopt TCP_NODELAY");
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
			return server_socket_close (fd, _saddr, NULL);
		}

		//
		// Раз в 10 секунд выводим сообщение о попытках биндинга
		//
		if (((count++)%100) == 0)
			say_syserror ("%s: can't bind to %s, retry every 0.1s", __func__,
						  saddr_str);

		//
		// Ждём 0.1 секунды. Больше нельзя, пытаемся захватить порт побыстрее
		//
		if (fiber_sleep (0.1) < 0)
		{
			assert (fiber_is_cancelled (fiber));
			say_info ("%s: wait for binding is cancelled", __func__);
			return server_socket_close (fd, _saddr, NULL);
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
			return server_socket_close (fd, _saddr, NULL);
		}
	}

	if (_saddr->sa_family == AF_UNIX)
		say_info ("bound to UNIX/%s", saddr_str);
	else
		say_info ("bound to %s/%s", (_type == SOCK_STREAM) ? "TCP" : "UDP", saddr_str);

	return fd;
}

void
tcp_acceptor (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	tcpaccept   h    = va_arg (_ap, tcpaccept);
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
	int af_inet = ((struct sockaddr*)&saddr)->sa_family == AF_INET;
	@try
	{
		//
		// Цикл приёма входящих соединений
		//
		while (!fiber_is_cancelled (fiber))
		{
			//
			// Ждём входящие соединения или прерывание. Даже если сейчас
			// на сокете есть входящие соединения всё равно их приём будет
			// отложен до следующего цикла libev
			//
			if (fiber_io_ready (fd, EV_READ, 0) < 0)
				break;

			//
			// Принимаем входящие соединения не больше определённого числа
			// за один раз. Если входящих соединений больше, то их приём
			// будет отложен до следующего цикла обработки событий. Это
			// не даст забить octopus только приёмом входящих соединений
			//
			int alimit = cfg.input_accept_limit;

			int cfd = 0;
			while (!fiber_is_cancelled (fiber) && (alimit-- > 0) && ((cfd = accept (fd, NULL, NULL)) >= 0))
			{
				//
				// Все соединения переводим в неблокирующий режим
				//
				int optval = 1;
				if (ioctl (cfd, FIONBIO, &optval) < 0)
				{
					say_syserror ("ioctl FIONBIO");
					close (cfd);
					continue;
				}

				//
				// Для TCP/IP соединений
				//
				if (af_inet)
				{
					//
					// Донастраиваем сокет
					//
					cfd = postconnect ((struct sockaddr_in*)&saddr, cfd);
					if (cfd < 0)
						continue;
				}

				//
				// Запускаем приём входящего соединения. Далее за
				// принятый сокет данная функция не отвечает
				//
				h (cfd, data);
			}

			//
			// В случае ошибки приёма соединения
			//
			if (cfd < 0)
			{
				//
				// "Жёсткие" проблемы инстанса, останавливаем работу
				//
				if ((errno == EINVAL) || (errno == EBADF) || (errno == ENOTSOCK))
				{
					say_syserror ("accept failed");
					break;
				}

				//
				// Слишком много входящих запросов, попробуем их разобрать снова
				// через полсекунды
				//
				if (errno == EMFILE)
				{
					say_error ("can't accept, too many open files, throttling");
					if (fiber_sleep (0.5) < 0)
						break;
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
		server_socket_close (fd, (struct sockaddr*)&saddr, NULL);
	}
}

void
udp_acceptor (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	udpaccept   h    = va_arg (_ap, udpaccept);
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
			if ((errno == EINTR) || (errno == EAGAIN) || (errno == EWOULDBLOCK))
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
#if HAVE_RECVMMSG
		free (iovec);
		free (msgvec);
#endif
		free (buf);
	}
}

//
// Это сборная инициализация всех модулей подсистемы для того, чтобы
// не расписывать постоянно полный список зависимостей для тех, кому
// это надо
//
static const char* g_module_depend[] = {"iproto",
										"net/io",
										"net/egress/iproto",
										"net/service",
										"net/service/iproto",
										"net/service/iproto/sharded",
										NULL};
static struct tnt_module g_net_module =
{
	.name   = "net",
	.depend = g_module_depend
};

register_module (g_net_module)
register_source ()
