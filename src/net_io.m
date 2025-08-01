/**
 * @brief Базовый класс буферизированного сетевого ввода/вывода
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <errno.h>

#include <say.h>
#include <net.h>
#include <net_io.h>

/**
 * @brief Заблокировать операцию чтения для прямого соединения
 */
#define NET_IO_FLAGS_NOREAD (1 << 2)

@implementation net_io
/**
 * @brief Закрытие соединения только в части net_io
 */
static void
net_io_close (net_io* _io)
{
	assert (_io);
	assert (_io->m_flags != (NET_IO_FLAGS_FD|NET_IO_FLAGS_IO));

	if (_io->m_flags&NET_IO_FLAGS_FD)
	{
		assert (_io->m_fd >= 0);

		net_io_stop (_io, EV_READ|EV_WRITE);
		close (_io->m_fd);
		_io->m_fd = _io->m_in.fd = _io->m_ou.fd = -1;
	}

	else if (_io->m_flags&NET_IO_FLAGS_IO)
	{
		assert (!_io->m_io || !net_io_getio (_io->m_io) || (net_io_getio (_io->m_io) == _io));

		//
		// Сначала сбрасываем собственную связь с другим io и уже затем
		// вызываем для него close если у него ещё имеется с нами связь
		//
		// Таким образом избегаем зацикливания вызовов close или двойного
		// вызова close для инициатора закрытия соединения
		//
		net_io* io = _io->m_io;
		if (io)
		{
			_io->m_io = nil;
			if (net_io_getio (io) == _io)
				[io close];
		}
	}

	_io->m_flags = 0;
}

/**
 * @brief Обработчик событий готовности сокета для загрузки данных
 */
static void
net_io_recv (ev_io* _ev, int _events _unused_)
{
	assert (_ev);
	assert (_ev->fd >= 0);

	struct net_io* io = container_of (_ev, struct net_io, m_in);
	assert (io->m_flags == NET_IO_FLAGS_FD);
	assert (_ev->fd == io->m_fd);

	//
	// Загружаем данные во входной буфер не более чем input_buffer_size
	// за один раз
	//
	ssize_t r = net_rbuf_recv (io->m_fd, &io->m_rbuf, cfg.input_buffer_size);

	//
	// Всегда вызываем дополнительную функцию обработки давая среагировать
	// не только на приход данных но и на ошибки
	//
	bool rcvd = true;
	if (io->m_areceived)
		rcvd = io->m_areceived (io, r);

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой
	// стороны) или если реализация не смогла обработать данные, то
	// закрываем соединение
	//
	if (((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)) || (r == 0) || !rcvd)
	{
		if (r < 0)
			say_syswarn ("%s: recv from %s failed", __func__, net_io_peer (io));
		else if (r == 0)
			say_debug ("%s: connection closed by peer: %s", __func__, net_io_peer (io));

		//
		// close может удалить объект
		//
		[io close];
	}
}

/**
 * @brief Обработчик событий готовности сокета для отправки данных
 */
static void
net_io_send (ev_io* _ev, int _events _unused_)
{
	assert (_ev);
	assert (_ev->fd >= 0);

	struct net_io* io = container_of (_ev, struct net_io, m_ou);
	assert (io->m_flags == NET_IO_FLAGS_FD);
	assert (_ev->fd == io->m_fd);

	//
	// Отправляем данные из выходного буфера
	//
	ssize_t r = net_wbuf_writev (io->m_fd, &io->m_wbuf);

	//
	// Всегда вызываем дополнительную функцию обработки давая среагировать
	// не только на приход данных но и на ошибки
	//
	bool sndd = true;
	if (io->m_asended)
		sndd = io->m_asended (io, r);

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой
	// стороны) или если реализация не смогла обработать данные, то
	// закрываем соединение
	//
	if (((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)) || (r == 0) || !sndd)
	{
		if (r < 0)
			say_syswarn ("%s: send to %s failed", __func__, net_io_peer (io));
		else if (r == 0)
			say_warn ("%s: connection closed by peer: %s", __func__, net_io_peer (io));

		//
		// close может удалить объект, поэтому здесь надо обработчик
		// завершить и больше к полям объекта не обращаться
		//
		[io close];
		return;
	}

	//
	// Если отправлены все данные из буфера вывода, то останавливаем
	// отправку данных
	//
	if (io->m_wbuf.bytes == 0)
		net_io_stop (io, EV_WRITE);
}

-(id)
init
{
	[super init];

	m_flags = 0;

	net_rbuf_init (&m_rbuf);
	net_wbuf_init (&m_wbuf);

	m_in.fd = m_ou.fd = -1;
	ev_init (&m_in, net_io_recv);
	ev_init (&m_ou, net_io_send);

	return self;
}

-(id)
free
{
	//
	// При удалении закрываем только свою часть соединения, а не
	// вызываем [self close]!!!
	//
	net_io_close (self);

	net_rbuf_reset   (&m_rbuf);
	net_wbuf_destroy (&m_wbuf);
	return [super free];
}

-(void)
close
{
	net_io_close (self);
}

void
net_io_set (net_io* _io, net_io_action* _received, net_io_action* _sended)
{
	assert (_io);

	if (_received)
		_io->m_areceived = _received;
	if (_sended)
		_io->m_asended = _sended;
}

void
net_io_setfd (net_io* _io, int _fd)
{
	assert (_io);
	assert (_io->m_flags == 0);
	assert (_io->m_in.fd < 0);
	assert (_io->m_ou.fd < 0);
	assert (_fd >= 0);

	_io->m_flags = NET_IO_FLAGS_FD;
	_io->m_fd    = _fd;

	ev_io_set (&_io->m_in, _io->m_fd, EV_READ);
	ev_io_set (&_io->m_ou, _io->m_fd, EV_WRITE);
	net_io_start (_io, EV_READ|EV_WRITE);
}

void
net_io_setio (net_io* _io, net_io* _2io)
{
	assert (_io);
	assert (_io->m_flags == 0);
	assert (_2io);

	_io->m_flags = NET_IO_FLAGS_IO;
	_io->m_io    = _2io;
}

u32
net_io_getflags (net_io* _io)
{
	assert (_io);

	return _io->m_flags;
}

int
net_io_getfd (net_io* _io)
{
	assert (_io);

	return (_io->m_flags&NET_IO_FLAGS_FD) ? _io->m_fd : -1;
}

net_io*
net_io_getio (net_io* _io)
{
	assert (_io);

	return (_io->m_flags&NET_IO_FLAGS_IO) ? _io->m_io : nil;
}

struct tbuf*
net_io_rbuf (net_io* _io)
{
	assert (_io);

	return &_io->m_rbuf;
}

struct net_wbuf*
net_io_wbuf (net_io* _io)
{
	assert (_io);

	return &_io->m_wbuf;
}

void
net_io_start (net_io* _io, int _events)
{
	assert (_io);
	assert (_io->m_flags != (NET_IO_FLAGS_FD|NET_IO_FLAGS_IO));

	//
	// Разрешаем вызывать функцию запуска обработки соединения для
	// закрытых объектов ввода/вывода, чтобы можно было отправлять
	// через них данные со стартом ввода/вывода вне зависимости от
	// состояния соединения (это нужно когда мы закрываем соединение
	// в процессе обработки запросов и отправки данных или начинаем
	// отправлять данные ещё до установки соединения)
	//

	if (_io->m_flags&NET_IO_FLAGS_FD)
	{
		assert (_io->m_fd >= 0);
		assert (_io->m_in.fd == _io->m_fd);
		assert (_io->m_ou.fd == _io->m_fd);

		if (_events&EV_READ)
			ev_io_start (&_io->m_in);

		if ((_events&EV_WRITE) && (_io->m_wbuf.bytes > 0))
			ev_io_start (&_io->m_ou);
	}

	//
	// Для варианта соединения с net_io просто проталкиваем данные по
	// направлению, заданному флагами
	//
	else if (_io->m_flags&NET_IO_FLAGS_IO)
	{
		assert (_io->m_io && (net_io_getio (_io->m_io) == _io));

		//
		// Если запускается операция чтения то разблокируем чтение
		// и проталкиваем данные со стороны связанного соединения
		// к нам
		//
		if (_events&EV_READ)
		{
			_io->m_flags &= ~NET_IO_FLAGS_NOREAD;
			net_io_flush (_io->m_io);
		}

		//
		// Если запускается операция записи то проталкиваем данные от
		// нас к связанному соединению
		//
		if (_events&EV_WRITE)
		{
			net_io_flush (_io);
		}
	}
}

void
net_io_stop (net_io* _io, int _events)
{
	assert (_io);
	assert (_io->m_flags != (NET_IO_FLAGS_FD|NET_IO_FLAGS_IO));

	if (_io->m_flags&NET_IO_FLAGS_FD)
	{
		if (_events&EV_READ)
			ev_io_stop (&_io->m_in);

		if (_events&EV_WRITE)
			ev_io_stop (&_io->m_ou);
	}
	else if (_io->m_flags&NET_IO_FLAGS_IO)
	{
		if (_events&EV_READ)
			_io->m_flags |= NET_IO_FLAGS_NOREAD;
	}
}

int
net_io_state (net_io* _io)
{
	assert (_io);
	assert (_io->m_flags != (NET_IO_FLAGS_FD|NET_IO_FLAGS_IO));

	int f = 0;

	if (_io->m_flags&NET_IO_FLAGS_FD)
	{
		if (ev_is_active (&_io->m_in))
			f |= EV_READ;

		if (ev_is_active (&_io->m_ou))
			f |= EV_WRITE;
	}

	else if (_io->m_flags&NET_IO_FLAGS_IO)
	{
		if (!(_io->m_flags&NET_IO_FLAGS_NOREAD))
			f |= EV_READ;
		f |= EV_WRITE;
	}

	return f;
}

void
net_io_flush (net_io* _io)
{
	assert (_io);
	assert (_io->m_flags != (NET_IO_FLAGS_FD|NET_IO_FLAGS_IO));

	if (_io->m_flags&NET_IO_FLAGS_FD)
	{
		assert ((_io->m_fd >= 0) && (_io->m_fd == _io->m_ou.fd));

		if (_io->m_wbuf.bytes > 0)
		{
			net_io_send (&_io->m_ou, EV_WRITE);
			if (_io->m_wbuf.bytes > 0)
				net_io_start (_io, EV_WRITE);
		}
	}

	else if (_io->m_flags&NET_IO_FLAGS_IO)
	{
		assert (_io->m_io && (net_io_getio (_io->m_io) == _io));

		//
		// Если не заблокирована операция чтения на связанном содинении
		//
		if (!(_io->m_io->m_flags&NET_IO_FLAGS_NOREAD))
		{
			size_t r = _io->m_wbuf.bytes;
			if (r > 0)
			{
				//
				// Гарантируем необходимое количество свободного места в буфере
				// принимающей стороны (+1 так как wbuf2buf пишет дополнительный
				// '\0' так же как это делает tbuf_append, при этом этот символ
				// не входит в общее число записанных байт. Так проще поскольку
				// можно вывести содержимое буфера как строку)
				//
				net_rbuf_ensure (net_io_rbuf (_io->m_io), r + 1);

				//
				// Переносим данные из выходного буфера данного соединения во
				// входной буфер связанного
				//
				net_wbuf2buf (&_io->m_wbuf, net_io_rbuf (_io->m_io), true);

				//
				// Если соединение не было закрыто то запускаем обработку
				// отправленных данных на своей стороне
				//
				if ((r > 0) && _io->m_asended)
				{
					if (!_io->m_asended (_io, r))
					{
						[_io close];
						r = 0;
					}
				}

				//
				// Запускаем обработку отправленных данных на стороне связанного
				// соединения
				//
				if ((r > 0) && _io->m_io->m_areceived)
				{
					if (!_io->m_io->m_areceived (_io->m_io, r))
					{
						[_io close];
						r = 0;
					}
				}
			}
		}
	}
}

const char*
net_io_peer (net_io* _io)
{
	assert (_io);

	if (net_io_is_closed (_io))
		return "closed";

	if (net_io_getflags (_io)&NET_IO_FLAGS_IO)
		return "io<->io";

	if (net_io_getfd (_io) < 0)
		return "not connected";

	return net_fd_name (net_io_getfd (_io));
}

bool
net_io_is_closed (net_io* _io)
{
	assert (_io);

	return (_io->m_flags == 0);
}
@end

register_source ()
