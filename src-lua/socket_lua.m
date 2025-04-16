/**
 * @file
 * @brief Интеграция функций управления сетевыми соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <sys/socket.h>
#include <netinet/tcp.h>

#include <salloc.h>
#include <say.h>
#include <fiber.h>
#include <octopus.h>

#include "octopus_lua.h"
#include "socket_lua.h"

void
luaO_socket_init (struct luaO_socket* _s)
{
	assert (_s);

	_s->fd = -1;
}

const char*
luaO_socket_peername (struct luaO_socket* _s)
{
	assert (_s);

	//
	// Проверяем валидность сокета
	//
	if (_s->fd < 0)
		raise_fmt ("%s: invalid socket", __func__);

	struct sockaddr_in addr;
	socklen_t addrlen = sizeof (addr);
	if (getpeername (_s->fd, (struct sockaddr *)&addr, &addrlen) != -1)
		return sintoa (&addr, NULL);
	return "unknown";
}

void
luaO_socket_assignf (struct luaO_socket* _s, int _fd)
{
	assert (_s);

	luaO_socket_close (_s);
	_s->fd = _fd;
}

/**
 * @brief LUA socket.connect вторая часть
 *
 * FIXME: к сожалению я пока так и не придумал как на втором этапе сообщить в
 *        вызывающий код об ошибке так, чтобы было выброшено исключение. Поэтому
 *        пока только выводим сообщение в лог и возвращаем невалидный сокет.
 */
static int
luaO_socket_connect0 (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);
	assert (lua_gettop (_L) == 3);

	//
	// Параметры функции
	//
	struct luaO_socket* s = (void*)lua_topointer (_L, 1);
	const char*         a = lua_tostring (_L, 2);
	lua_Number          t = lua_tonumber (_L, 3);

	//
	// Адрес преобразуем повторно, так как в стеке находится исходный
	// адрес. Так проще, чем заморачиваться с перезаписыванием стека
	//
#if CFG_primary_addr
	if (a && (strcasecmp (a, "__primary.local") == 0))
		a = cfg.primary_addr;
#if CFG_secondary_addr
	else
#endif
#endif
#if CFG_secondary_addr
	if (a && (strcasecmp (a, "__secondary.local") == 0))
		a = cfg.secondary_addr;
#endif

	//
	// Состояние для выполнения асинхронного соединения
	//
	struct tac_state ts = {.ev = {.fd = -1}};

	//
	// Преобразуем адрес во внутренний формат (без проверки, она уже была
	// сделана в первой части)
	//
	atosaddr (a, (struct sockaddr*)&ts.daddr);

	//
	// В данной переменной будем запоминать событие, которое вернёт yield для
	// передачи в повторный вызов tcp_async_connect, чтобы он мог определить
	// пришло ли событие изменения состояния сокета или таймаута
	//
	ev_watcher* w = NULL;

	//
	// Устанавливаем соединение
	//
	int state = tac_alien_event;
	do
	{
		state = tcp_async_connect (&ts, w, NULL, t);
		switch (state)
		{
			//
			// Ожидание установки соединения, таймаута или явного прерывания
			//
			case tac_wait:
				//
				// Здесь управление передаётся другим нитям
				//
				w = yield ();
				//
				// Прерывание работы
				//
				if (!w)
				{
					say_error ("%s: connection to '%s' is cancelled", __func__, a);
					abort_tcp_async_connect (&ts);
					state = -1;
				}
				break;

			//
			// Соединение за заданное время установить не удалось или возникла
			// ошибка настройки параметров сокета
			//
			case tac_error:
				say_error ("%s: can't connect to '%s' with error %s", __func__, a,
						   strerror_o (errno));
				state = -1;
				break;

			//
			// Нас разбудило не событие из tac_state (ev или timer). Считаем
			// это программной ошибкой и падаем
			//
			case tac_alien_event:
				say_error ("%s: wrong tcp_async_connect event", __func__);
				state = -1;
				break;

			//
			// Успешное соединение
			//
			default:
				break;
		}
	}
	while (state < 0);

	//
	// Настраиваем размер буфера для приёма данных. В неблокирующий режим
	// соединение переведёт tcp_async_connect. Внимание!!! При задании
	// маленького буфера загрузка начинает дико тормозить. Явное задание
	// размера буфера осталось исторически, сейчас и с настройками сокета
	// по умолчанию всё быстро работает
	//
	int param = 256*1024;
	if ((state >= 0) && (setsockopt (state, SOL_SOCKET, SO_RCVBUF, &param, sizeof (param)) < 0))
	{
		say_syserror ("%s: setsockopt", __func__);
		close (state);
		state = -1;
	}

	//
	// Настраиваем сохранение соединения после обмена данными
	//
	param = 1;
	if ((state >= 0) && (setsockopt (state, SOL_SOCKET, SO_KEEPALIVE, &param, sizeof (param)) < 0))
	{
		say_syserror ("%s: setsockopt", __func__);
		close (state);
		state = -1;
	}

#ifdef HAVE_TCP_KEEPIDLE
	param = 20;
	if ((state >= 0) && (setsockopt (state, IPPROTO_TCP, TCP_KEEPIDLE, &param, sizeof (param)) < 0))
	{
		say_syserror ("%s: setsockopt", __func__);
		close (state);
		state = -1;
	}

	param = 3;
	if ((state >= 0) && (setsockopt (state, IPPROTO_TCP, TCP_KEEPCNT, &param, sizeof (param)) < 0))
	{
		say_syserror ("%s: setsockopt", __func__);
		close (state);
		state = -1;
	}
#endif

	//
	// Дескриптор сокета или -1 при ошибке
	//
	s->fd = state;

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	return 0;
}

/**
 * @brief LUA socket.connect первая часть
 *
 * Поскольку tcp_async_connect вызывает yield и может передать управление
 * другому LUA потоку то устанавливаем соединение в два этапа.
 */
static int
luaO_socket_connect (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);

	//
	// Проверяем возможность вызова функции в данном контексте
	//
	if (!luaO_checkctx (_L, "socket.connect"))
	{
		lua_pushliteral (_L, "socket.connect: can't run inside of transaction");
		lua_error (_L);
	}

	//
	// Первые два параметра обязателены
	//
	if (lua_gettop (_L) < 2)
	{
		lua_pushliteral (_L, "socket.connect: expect at least pointer and string args");
		lua_error (_L);
	}

	//
	// Третий параметр опционален, если его нет или он nil, то помещаем
	// на стек 0
	//
	if (lua_isnoneornil (_L, 3))
	{
		lua_settop (_L, 2);
		lua_pushnumber (_L, 0.0);
	}

	//
	// Если здесь количество агрументов не равно трём, то это ошибка
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "socket.connect: expect two or three args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор соединения
	//
	struct luaO_socket* s = (void*)lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "socket.connect: first arg must be a pointer");
		lua_error (_L);
	}

	//
	// Вторым аргументом должна быть строка
	//
	if (!lua_isstring (_L, 2))
	{
		lua_pushliteral (_L, "socket.connect: second arg must be a string");
		lua_error (_L);
	}

	//
	// Третьим аргументом должно быть число
	//
	if (!lua_isnumber (_L, 3))
	{
		lua_pushliteral (_L, "socket.connect: third arg must be a number");
		lua_error (_L);
	}

	//
	// Проверяем второй агрумент -- адрес подключения
	//
	const char* a = lua_tostring (_L, 2);

	//
	// Специальные имена для подключения к локальным сервисам обслуживания
	// шардированных iproto-запросов через сетевую подсистему
	//
#if CFG_primary_addr
	if (a && (strcasecmp (a, "__primary.local") == 0))
		a = cfg.primary_addr;
#if CFG_secondary_addr
	else
#endif
#endif
#if CFG_secondary_addr
	if (a && (strcasecmp (a, "__secondary.local") == 0))
		a = cfg.secondary_addr;
#endif

	//
	// Проверяем, что адрес не NULL
	//
	if (!a)
	{
		lua_pushliteral (_L, "socket.connect: address is not defined");
		lua_error (_L);
	}

	//
	// Преобразуем адрес из текстового вида во внутренний
	//
	struct sockaddr_in daddr;
	if (atosaddr (a, (struct sockaddr*)&daddr) < 0)
	{
		lua_pushfstring (_L, "socket.connect: can't parse address '%s'", a);
		lua_error (_L);
	}

	//
	// Закрываем предыдущее соединение
	//
	luaO_socket_close (s);

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_socket_connect0;
	return lua_yield (_L, lua_gettop (_L));
}

int
luaO_socket_detach (struct luaO_socket* _s)
{
	assert (_s);

	int fd = _s->fd;
	_s->fd = -1;
	return fd;
}

ssize_t
luaO_socket_read (struct luaO_socket* _s, struct tbuf* _buf)
{
	assert (_s);
	assert (_buf);
	assert (tbuf_free (_buf) > 0);

	//
	// Проверяем валидность сокета
	//
	if (_s->fd < 0)
		raise_fmt ("%s: invalid socket", __func__);

	//
	// Проверяем наличие свободного места в буфере
	//
	if (tbuf_free (_buf) == 0)
		raise_fmt ("%s: buf have no free space", __func__);

	//
	// Загружаем данные в буфер
	//
	int r = tbuf_recv (_buf, _s->fd);
	if (r < 0)
		return -errno;
	return r;
}

/**
 * @brief LUA socket.recv вторая часть
 */
static int
luaO_socket_recv0 (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);
	assert (lua_gettop (_L) == 3);

	//
	// Параметры функции
	//
	const struct luaO_socket* s = lua_topointer (_L, 1);
	struct tbuf*              b = (void*)lua_topointer (_L, 2);
	lua_Number                t = lua_tonumber (_L, 3);

	//
	// Читаем данные. В этой точке управление может быть передано
	// другим нитям
	//
	ssize_t r = fiber_recv (s->fd, b, t);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushnumber (_L, r);
	return 1;
}

/**
 * @brief LUA socket.recv первая часть
 */
static int
luaO_socket_recv (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	if (!luaO_checkctx (_L, "socket.recv"))
	{
		lua_pushliteral (_L, "socket.recv: can't run inside of transaction");
		lua_error (_L);
	}

	//
	// Первые два параметра обязательны
	//
	if (lua_gettop (_L) < 2)
	{
		lua_pushliteral (_L, "socket.recv: expect at least socket struct and buffer");
		lua_error (_L);
	}

	//
	// Третий параметр опционален, если его нет или он nil, то помещаем
	// на стек 0
	//
	if (lua_isnoneornil (_L, 3))
	{
		lua_settop (_L, 2);
		lua_pushnumber (_L, 0.0);
	}

	//
	// Если здесь количество агрументов не равно трём, то это ошибка
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "socket.recv: expect two or three args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор соединения
	//
	const struct luaO_socket* s = lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "socket.recv: first arg must be a pointer to socket");
		lua_error (_L);
	}

	//
	// Вторым аргументом должен быть указатель на буфер
 	//
	const struct tbuf* b = lua_topointer (_L, 2);
	if (!b)
	{
		lua_pushliteral (_L, "socket.recv: second arg must be a pointer to tbuf");
		lua_error (_L);
	}

	//
	// Третьим аргументом должно быть число
	//
	if (!lua_isnumber (_L, 3))
	{
		lua_pushliteral (_L, "socket.recv: third arg must be a number");
		lua_error (_L);
	}

	//
	// Проверяем валидность сокета
	//
	if (s->fd < 0)
	{
		lua_pushliteral (_L, "socket.recv: socket is invalid");
		lua_error (_L);
	}

	//
	// Проверяем что буфер является динамически расширяемым
	//
	if (!b->pool)
	{
		lua_pushliteral (_L, "socket.recv: tbuf is read only");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_socket_recv0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA socket.write вторая часть
 */
static int
luaO_socket_write0 (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);
	assert (lua_gettop (_L) == 4);

	//
	// Параметры функции
	//
	const struct luaO_socket* s = lua_topointer (_L, 1);
	const void* const*        b = lua_topointer (_L, 2);
	lua_Number                z = lua_tonumber  (_L, 3);
	lua_Number                t = lua_tonumber  (_L, 4);

	//
	// Читаем данные. В этой точке управление может быть передано
	// другим нитям
	//
	ssize_t r = fiber_write (s->fd, b, (size_t)z, t);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushnumber (_L, r);
	return 1;
}

/**
 * @brief LUA socket.write первая часть
 */
static int
luaO_socket_write (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	if (!luaO_checkctx (_L, "socket.write"))
	{
		lua_pushliteral (_L, "socket.write: can't run inside of transaction");
		lua_error (_L);
	}

	//
	// Первые три параметра обязательны
	//
	if (lua_gettop (_L) < 4)
	{
		lua_pushliteral (_L, "socket.write: expect at least socket struct, pointer and buffer size");
		lua_error (_L);
	}

	//
	// Четвёртый параметр опционален, если его нет или он nil, то помещаем
	// на стек 0
	//
	if (lua_isnoneornil (_L, 4))
	{
		lua_settop (_L, 3);
		lua_pushnumber (_L, 0.0);
	}

	//
	// Если здесь количество агрументов не равно четырём, то это ошибка
	//
	if (lua_gettop (_L) != 4)
	{
		lua_pushliteral (_L, "socket.write: expect three or four args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор соединения
	//
	const struct luaO_socket* s = lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "socket.write: first arg must be a pointer to socket");
		lua_error (_L);
	}

	//
	// Вторым аргументом должен быть указатель на область памяти
	//
	// Учитываем при этом, что это указатель не на саму область памяти, а
	// указатель на переменную, где хранится область памяти
 	//
	const void* const* b = lua_topointer (_L, 2);
	if (!b || !*b)
	{
		lua_pushliteral (_L, "socket.write: second arg must be a pointer");
		lua_error (_L);
	}

	//
	// Третьим аргументом должно быть число
	//
	if (!lua_isnumber (_L, 3))
	{
		lua_pushliteral (_L, "socket.write: third arg must be a number");
		lua_error (_L);
	}

	//
	// Четвёртым аргументом должно быть число
	//
	if (!lua_isnumber (_L, 4))
	{
		lua_pushliteral (_L, "socket.write: fourth arg must be a number");
		lua_error (_L);
	}

	//
	// Проверяем валидность сокета
	//
	if (s->fd < 0)
	{
		lua_pushliteral (_L, "socket.write: socket is invalid");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_socket_write0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA socket.writev вторая часть
 */
static int
luaO_socket_writev0 (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);
	assert (lua_gettop (_L) == 3);

	//
	// Параметры функции
	//
	const struct luaO_socket*  s = lua_topointer (_L, 1);
	struct netmsg_head* const* w = lua_topointer (_L, 2);
	lua_Number                 t = lua_tonumber  (_L, 3);

	//
	// Общее количество данных для отправки
	//
	size_t bytes = (*w)->bytes;

	//
	// Время, до которого данные должны быть отправлены
	//
	ev_tstamp deadline = ev_now () + t;

	//
	// Пока есть что отправлять клиенту
	//
	while ((*w)->bytes > 0)
	{
		//
		// Вычисляем оставшееся время для отправки данных. Если времени не
		// осталось, то выходим по таймауту
		//
		ev_tstamp timeout = 0.0;
		if (t > 0.0)
		{
			timeout = deadline - ev_now ();
			if (timeout < BACKEND_MINTIME)
			{
				//
				// Замещаем результатом работы функции все параметры,
				// которые были на стеке при вызове lua_yield
				//
				lua_settop (_L, 0);
				lua_pushnumber (_L, 0);
				return 1;
			}
		}

		//
		// Ждём готовности сокета для отправки данных не дольше чем
		// оставшееся время
		//
		int r = fiber_io_ready (s->fd, EV_WRITE, timeout);
		if (r <= 0)
		{
			//
			// Замещаем результатом работы функции все параметры,
			// которые были на стеке при вызове lua_yield
			//
			lua_settop (_L, 0);
			lua_pushnumber (_L, r);
			return 1;
		}

		//
		// Отправляем оставшиеся данные из буфера
		//
		r = netmsg_writev (s->fd, (*w));
		if (r <= 0)
		{
			//
			// Замещаем результатом работы функции все параметры,
			// которые были на стеке при вызове lua_yield
			//
			lua_settop (_L, 0);
			lua_pushnumber (_L, r - 2);
			return 1;
		}
	}

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushnumber (_L, bytes);
	return 1;
}

/**
 * @brief LUA socket.writev первая часть. Отправить заданный буфер клиенту
 *
 * При закрытии сокета клиентом возвращается -2 и w->bytes устанавливается
 * равным размеру оставшихся неотправленными данных. При ошибке отправки данных
 * возвращается -3. Если нить отправки была прервана, то возвращается -1, если
 * отправка данных была прервана по таймауту, то возвращается 0.
 */
static int
luaO_socket_writev (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	if (!luaO_checkctx (_L, "socket.writev"))
	{
		lua_pushliteral (_L, "socket.writev: can't run inside of transaction");
		lua_error (_L);
	}

	//
	// Первые два параметра обязательны
	//
	if (lua_gettop (_L) < 2)
	{
		lua_pushliteral (_L, "socket.writev: expect at least socket struct and buffer");
		lua_error (_L);
	}

	//
	// Третий параметр опционален, если его нет или он nil, то помещаем
	// на стек 0
	//
	if (lua_isnoneornil (_L, 3))
	{
		lua_settop (_L, 2);
		lua_pushnumber (_L, 0.0);
	}

	//
	// Если здесь количество агрументов не равно трём, то это ошибка
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "socket.writev: expect two or three args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор соединения
	//
	const struct luaO_socket* s = lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "socket.writev: first arg must be a pointer to socket");
		lua_error (_L);
	}

	//
	// Вторым аргументом должен быть указатель на буфер
	//
	// Ожидаем что в параметре будет именно указатель на буфер, то есть lua_topointer
	// вернёт указатель на переменную, которая указывает на указатель на буфер
 	//
	struct netmsg_head* const* w = lua_topointer (_L, 2);
	if (!w || !*w)
	{
		lua_pushliteral (_L, "socket.writev: second arg must be a pointer to netmsg");
		lua_error (_L);
	}

	//
	// Третьим аргументом должно быть число
	//
	if (!lua_isnumber (_L, 3))
	{
		lua_pushliteral (_L, "socket.writev: third arg must be a number");
		lua_error (_L);
	}

	//
	// Проверяем валидность сокета
	//
	if (s->fd < 0)
	{
		lua_pushliteral (_L, "socket.writev: socket is invalid");
		lua_error (_L);
	}

	//
	// Проверяем необходимость записи данных из буфера. Здесь нельзя
	// вернуть 0, так как этот код зарезервирован для прерывания записи
	// по таймауту
	//
	if ((*w)->bytes == 0)
	{
		lua_pushliteral (_L, "socket.writev: nothing to write");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_socket_writev0;
	return lua_yield (_L, lua_gettop (_L));
}

void
luaO_socket_close (struct luaO_socket* _s)
{
	assert (_s);

	if (_s->fd >= 0)
		close (_s->fd);
	_s->fd = -1;
}

/**
 * @brief Запись в боксе для отслеживания событий на сокете
 */
struct luaO_sbox_entry
{
	TAILQ_ENTRY(luaO_sbox_entry) link;
	ev_io io;
};

/**
 * @brief slab-кэш для распределения элементов списка сокетов
 */
static struct slab_cache g_luaO_sbox_entry_cache;

/**
 * @brief Поиск заданного элемента списка по дескриптору сокета
 */
static struct luaO_sbox_entry*
luaO_sbox_find_fd (struct luaO_sbox* _sb, int _fd)
{
	assert (_sb);

	struct luaO_sbox_entry* e;
	TAILQ_FOREACH (e, &_sb->list, link)
	{
		if (e->io.fd == _fd)
			return e;
	}

	return NULL;
}

/**
 * @brief Поиск заданного элемента списка по указателю на событие
 */
static struct luaO_sbox_entry*
luaO_sbox_find_io (struct luaO_sbox* _sb, void* _io)
{
	assert (_sb);

	struct luaO_sbox_entry* e;
	TAILQ_FOREACH (e, &_sb->list, link)
	{
		if (&e->io == _io)
			return e;
	}

	return NULL;
}

void
luaO_sbox_init (struct luaO_sbox* _sb)
{
	assert (fiber != sched);
	assert (_sb);
	assert (TAILQ_EMPTY (&_sb->list));
	assert (!_sb->fb);

	TAILQ_INIT (&_sb->list);
	_sb->fb = fiber;
}

void
luaO_sbox_add (struct luaO_sbox* _sb, int _fd, int _events)
{
	assert (_sb);
	assert (_fd >= 0);
	assert (_events != 0);

	//
	// Добавлять новый сокет можно из любой нити, он привязывается
	// к той нити, в которой бокс был ининциализирован
	//

	struct luaO_sbox_entry* e = luaO_sbox_find_fd (_sb, _fd);
	if (!e)
	{
		e = slab_cache_alloc (&g_luaO_sbox_entry_cache);
		e->io.coro = 1;
		ev_init (&e->io, (void*)_sb->fb);

		TAILQ_INSERT_TAIL (&_sb->list, e, link);
	}

	bool active = ev_is_active (&e->io);
	if (active)
		ev_io_stop  (&e->io);
	ev_io_set (&e->io, _fd, _events);
	if (active)
		ev_io_start (&e->io);
}

void
luaO_sbox_rm (struct luaO_sbox* _sb, int _fd)
{
	assert (_sb);
	assert (_fd >= 0);

	//
	// Удалять сокет можно из любой нити, это безопасно
	//

	struct luaO_sbox_entry* e = luaO_sbox_find_fd (_sb, _fd);
	if (e)
	{
		ev_io_stop (&e->io);
		TAILQ_REMOVE (&_sb->list, e, link);
		slab_cache_free (&g_luaO_sbox_entry_cache, e);
	}
}

void
luaO_sbox_restart (struct luaO_sbox* _sb)
{
	assert (_sb);

	//
	// Рестартовать прослушивание событий на сокетах можно из
	// любой нити, это безопасно
	//

	struct luaO_sbox_entry* e;
	TAILQ_FOREACH (e, &_sb->list, link)
	{
		ev_io_stop  (&e->io);
		ev_io_start (&e->io);
	}
}

void
luaO_sbox_stop (struct luaO_sbox* _sb)
{
	assert (_sb);

	//
	// Останавливать прослушивание событий на сокетах можно из
	// любой нити, это безопасно
	//

	struct luaO_sbox_entry* e;
	TAILQ_FOREACH (e, &_sb->list, link)
		ev_io_stop (&e->io);
}

/**
 * @brief LUA sbox.wait первая часть. Ждать заданный набор событий на
 *        сокетах из списка
 */
static int
luaO_sbox_wait0 (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);
	assert (lua_gettop (_L) == 2);

	//
	// Параметры функции
	//
	struct luaO_sbox* s = (void*)lua_topointer (_L, 1);
	lua_Number        t = lua_tonumber  (_L, 2);

	assert (s->fb == fiber);

	//
	// Настраиваем и запускаем таймер
	//
	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, t, 0);
	if (t > 0.0)
		ev_timer_start (&timeout);

	//
	// Передаём управление
	//
	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_IO);
	void* w = yield ();
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_IO);

	//
	// Чистим очередь асинхронной передачи управления и останавливаем
	// таймер
	//
	fiber_wake_cancel (fiber);
	ev_timer_stop (&timeout);

	//
	// Прерывание нити
	//
	if (!w)
	{
		//
		// Замещаем результатом работы функции все параметры,
		// которые были на стеке при вызове lua_yield
		//
		lua_settop (_L, 0);
		lua_pushnumber (_L, -1);
		lua_pushnumber (_L, -1);
		return 2;
	}

	//
	// Таймаут
	//
	if (w == &timeout)
	{
		//
		// Замещаем результатом работы функции все параметры,
		// которые были на стеке при вызове lua_yield
		//
		lua_settop (_L, 0);
		lua_pushnumber (_L, 0);
		lua_pushnumber (_L, -1);
		return 2;
	}

	//
	// Проверяем, что событие связано с данным списком сокетов
	//
	if (luaO_sbox_find_io (s, w))
	{
		//
		// Замещаем результатом работы функции все параметры,
		// которые были на стеке при вызове lua_yield
		//
		lua_settop (_L, 0);
		lua_pushnumber (_L, ((ev_io*)w)->cb_revents);
		lua_pushnumber (_L, ((ev_io*)w)->fd);
		return 2;
	}

	//
	// Обязательно убираем все сокеты из списка обработки событий, иначе
	// может придти событие в нить, которая уже не ожидает их, так как
	// была остановлена
	//
	luaO_sbox_stop (s);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushnumber (_L, -2);
	lua_pushnumber (_L, -1);
	return 2;
}

/**
 * @brief LUA sbox.wait первая часть. Ждать заданный набор событий на
 *        сокетах из списка
 */
static int
luaO_sbox_wait (lua_State* _L)
{
	assert (fiber != sched);
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	if (!luaO_checkctx (_L, "sbox.wait"))
	{
		lua_pushliteral (_L, "sbox.wait: can't run inside of transaction");
		lua_error (_L);
	}

	//
	// Первый параметр обязателен
	//
	if (lua_gettop (_L) < 1)
	{
		lua_pushliteral (_L, "sbox.wait: expect at least sbox");
		lua_error (_L);
	}

	//
	// Второй параметр опционален, если его нет или он nil, то помещаем
	// на стек 0
	//
	if (lua_isnoneornil (_L, 2))
	{
		lua_settop (_L, 1);
		lua_pushnumber (_L, 0.0);
	}

	//
	// Если здесь количество агрументов не равно двум, то это ошибка
	//
	if (lua_gettop (_L) != 2)
	{
		lua_pushliteral (_L, "sbox.wait: expect one or two args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор бокса
	//
	const struct luaO_sbox* s = lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "sbox.wait: first arg must be a pointer");
		lua_error (_L);
	}

	//
	// Вторым аргументом должно быть число
	//
	if (!lua_isnumber (_L, 2))
	{
		lua_pushliteral (_L, "sbox.wait: second arg must be a number");
		lua_error (_L);
	}

	//
	// Ожидать событий на боксе можно только из той нити, в которой он был
	// инициализирован, так как все сокеты и таймер привязаны к ней
	//
	if (s->fb != fiber)
	{
		lua_pushliteral (_L, "sbox.wait: fiber for init/reset and wait must be the same");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_sbox_wait0;
	return lua_yield (_L, lua_gettop (_L));
}

int
luaO_sbox_count (struct luaO_sbox* _sb)
{
	assert (_sb);

	//
	// Подсчитывать число сокетов можно из любой нити, это безопасно
	//

	int count = 0;
	struct luaO_sbox_entry* e;
	TAILQ_FOREACH (e, &_sb->list, link)
		++count;
	return count;
}

void
luaO_sbox_reset (struct luaO_sbox* _sb)
{
	assert (_sb);

	//
	// Сбрасывать бокс в начальное состояние можно из любой нити, это
	// безопасно. Заодно эта операция перепривязывает бокс к другой
	// нити
	//

	struct luaO_sbox_entry* e;
	struct luaO_sbox_entry* tmp;
	TAILQ_FOREACH_SAFE (e, &_sb->list, link, tmp)
	{
		ev_io_stop (&e->io);
		TAILQ_REMOVE (&_sb->list, e, link);
		slab_cache_free (&g_luaO_sbox_entry_cache, e);
	}

	_sb->fb = nil;
	luaO_sbox_init (_sb);
}

/**
 * @brief Переменная для реализации TCP-акцептора на LUA
 */
struct luaO_tcp_acceptor
{
	/**
	 * @brief Нить обработки запросов на входящие соединения
	 */
	Fiber* acceptor;

	/**
	 * @brief Указатель на пользовательскую LUA-функцию обработки входящих
	 *        соединений
	 */
	int user_callback;
};

/**
 * @brief Функция проброса входящего соединения в пользовательскую LUA-функцию
 *        через функцию-враппер
 *
 * LUA-функция будет запущена в глобальном контексте, так как данный поток
 * не имеет ассоциированного LUA-потока.
 */
static void
luaO_tcp_acceptor_accept (int _fd, void* _data, struct tcp_server_state* _state _unused_)
{
	assert (_fd >= 0);
	assert (_data);

	//
	// Дескриптор TCP-акцептора
	//
	struct luaO_tcp_acceptor* s = _data;

	//
	// Проверяем возможность вызова пользовательской функции
	//
	if (s->user_callback <= 0)
	{
		say_error ("%s: user callback is not callable", __func__);
		return;
	}

	//
	// Контекст для вызова LUA-функции
	//
	lua_State* L = luaO_getL ();

	//
	// Текущий размер стека
	//
	int stack = lua_gettop (L);

	//
	// Кэшируем функцию-враппер для быстрого вызова
	//
	static int g_callback_i = 0;
	if (g_callback_i == 0)
	{
		lua_getglobal (L, "socket");
		lua_getfield (L, -1, "__tcp_acceptor_callback__");
		lua_remove (L, -2);

		g_callback_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Помещаем на стек функцию обработки ошибок
	//
	luaO_pushtraceback (L);

	//
	// Помещаем на стек функцию-враппер
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, g_callback_i);

	//
	// Помещаем на стек пользовательскую функцию
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, s->user_callback);

	//
	// Помещаем на стек дескриптор соединения с клиентом
	//
	lua_pushinteger (L, _fd);

	//
	// Вызываем функцию враппер с двумя аргументами и функцией обработки
	// ошибок
	//
	if (lua_pcall (L, 2, 0, -4) != 0)
	{
		//
		// Закрываем сокет
		//
		close (_fd);
		//
		// Выводим ошибку в лог, так как её просто больше некуда девать
		//
		say_error ("%s: %s", __func__, lua_tostring (L, -1));
	}

	//
	// Возвращаем стек в исходное состояние
	//
	lua_settop (L, stack);
}

/**
 * @brief Запуск TCP-акцептора (первая часть)
 *
 * На стеке LUA-машины должны быть расположены указатель на структуру
 * luaO_tcp_acceptor, адрес в виде строки и пользовательская callback
 * функция обработки входящего соединения.
 *
 * Поскольку нить, которую создаёт данная функция, не вызывает до момента
 * передачи управления обратно никаких LUA-функций, то можно не мудрить с
 * двумя этапами запуска сервера.
 */
static int
luaO_tcp_acceptor_run (lua_State* _L)
{
	assert (_L);
	say_info ("%s", __func__);

	//
	// Если аргументов недостаточно, то сообщаем об ошибке
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "tcp_acceptor_run: three args are expected");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор
	//
	struct luaO_tcp_acceptor* s = (void*)lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "tcp_acceptor_run: first arg must be a pointer");
		lua_error (_L);
	}

	//
	// Вторым аргументом должна быть строка адреса
	//
	if (!lua_isstring (_L, 2))
	{
		lua_pushliteral (_L, "tcp_acceptor_run: second arg must be string");
		lua_error (_L);
	}

	//
	// Третьим аргументом должна быть функция
	//
	if (!lua_isfunction (_L, 3))
	{
		lua_pushliteral (_L, "tcp_acceptor_run: third arg must be function");
		lua_error (_L);
	}

	//
	// Повторно запустить сервер нельзя, его нужно сначала остановить
	//
	if (s->acceptor)
	{
		lua_pushliteral (_L, "tcp_acceptor_run: acceptor is running, stop it first");
		lua_error (_L);
	}

	//
	// Адрес для входящих соединений
	//
	const char* a = lua_tostring (_L, 2);

	//
	// Снимаем функцию с вершины стека и запоминаем ссылку на неё в
	// глобальной таблице, так как нам нужно будет её вызывать позже
	//
	s->user_callback = luaL_ref (_L, LUA_REGISTRYINDEX);

	//
	// Запускаем нить приёма входящих TCP-соединений
	//
	// После запуска управление вернётся обратно в данную нить
	//
	s->acceptor = fiber_create ("socket.tcp_acceptor", tcp_server, a,
								luaO_tcp_acceptor_accept, NULL, s);
	if (!s->acceptor)
	{
		lua_pushliteral (_L, "socket.tcp_acceptor_run: can't start TCP-acceptor");
		lua_error (_L);
	}

	say_info ("%s done", __func__);
	return 0;
}

/**
 * @brief Остановка TCP-акцептора
 *
 * Поскольку нить, которую мы останавливаем, не вызывает сама до момента
 * передачи управления обратно никаких LUA-функций, то можно не мудрить с
 * двумя этапами остановки сервера.
 */
static int
luaO_tcp_acceptor_stop (lua_State* _L)
{
	assert (_L);
	say_info ("%s", __func__);

	//
	// Если аргументов недостаточно, то сообщаем об ошибке
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "socket.tcp_acceptor_stop: expect one arg");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор
	//
	struct luaO_tcp_acceptor* s = (void*)lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "socket.tcp_acceptor_stop: first arg must be pointer");
		lua_error (_L);
	}

	//
	// Удаляем ссылку на пользовательскую функцию обработки входящих
	// соединений (повторный run запустит сервер с новой функцией)
	//
	if (s->user_callback > 0)
		luaL_unref (_L, LUA_REGISTRYINDEX, s->user_callback);
	s->user_callback = 0;

	//
	// Останавливаем нить приёма входящих соединений
	//
	// После остановки управление вернётся обратно в данную нить
	//
	if (s->acceptor)
		fiber_cancel (s->acceptor);
	s->acceptor = nil;

	say_info ("%s done", __func__);
	return 0;
}

int
luaO_socket_openlib (lua_State* _L)
{
	//
	// Регистрируем аллокатор для списка сокетов
	//
	slab_cache_init (&g_luaO_sbox_entry_cache, sizeof (struct luaO_sbox_entry), SLAB_GROW, "luaO_sbox_entry_cache");

	//
	// Функции LUA-модуля socket.lib
	//
	static const struct luaL_Reg lib [] =
		{
			{"socket_connect"   , luaO_socket_connect   },
			{"socket_recv"      , luaO_socket_recv      },
			{"socket_write"     , luaO_socket_write     },
			{"socket_writev"    , luaO_socket_writev    },
			{"sbox_wait"        , luaO_sbox_wait        },
			{"tcp_acceptor_run" , luaO_tcp_acceptor_run },
			{"tcp_acceptor_stop", luaO_tcp_acceptor_stop},
			{NULL, NULL}
		};

	luaL_register (_L, "socket.lib", lib);
	lua_pop (_L, 1);
	return 0;
}

register_source ()
