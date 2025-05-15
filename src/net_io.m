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

@implementation net_io
/**
 * @brief Закрытие соединения только в части net_io
 */
static void
net_io_close (net_io* _io)
{
	assert (_io);

	net_io_stop (_io, EV_READ|EV_WRITE);
	if (_io->m_fd >= 0)
		close (_io->m_fd);
	_io->m_in.fd = _io->m_ou.fd = _io->m_fd = -1;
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
	assert (_ev->fd == io->m_fd);

	//
	// Загружаем данные во входной буфер не более чем input_buffer_size
	// за один раз
	//
	ssize_t r = net_rbuf_recv (io->m_fd, &io->m_rbuf, cfg.input_buffer_size);

	//
	// Если были приняты какие-то данные, то вызываем дополнительную
	// функцию обработки
	//
	bool rcvd = true;
	if ((r > 0) && io->m_areceived)
		rcvd = io->m_areceived (io, r);

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой
	// стороны) или если реализация не смогла обработать данные, то
	// закрываем соединение
	//
	if (((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)) || (r == 0) || !rcvd)
	{
		if (r < 0)
			say_syswarn ("%s: recv from %s (%i) failed", __func__, net_fd_name (io->m_fd), io->m_fd);
		else if (r == 0)
			say_info ("%s: connection closed by peer: %s", __func__, net_fd_name (io->m_fd));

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
	assert (_ev->fd == io->m_fd);

	//
	// Отправляем данные из выходного буфера
	//
	ssize_t r = net_wbuf_writev (io->m_fd, &io->m_wbuf);

	//
	// Если были отправлены какие-то данные, то вызываем дополнительную
	// функцию обработки
	//
	bool sndd = true;
	if ((r > 0) && io->m_asended)
		sndd = io->m_asended (io, r);

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой
	// стороны) или если реализация не смогла обработать данные, то
	// закрываем соединение
	//
	if (((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)) || (r == 0) || !sndd)
	{
		if (r < 0)
			say_syswarn ("%s: send to %s (%i) failed", __func__, net_fd_name (io->m_fd), io->m_fd);
		else if (r == 0)
			say_warn ("%s: connection closed by peer: %s", __func__, net_fd_name (io->m_fd));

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

	net_rbuf_init (&m_rbuf);
	net_wbuf_init (&m_wbuf);

	m_in.fd = m_ou.fd = m_fd = -1;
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
	assert (_io->m_fd < 0);
	assert (_io->m_in.fd < 0);
	assert (_io->m_ou.fd < 0);
	assert (_fd >= 0);

	_io->m_fd = _fd;
	ev_io_set (&_io->m_in, _io->m_fd, EV_READ);
	ev_io_set (&_io->m_ou, _io->m_fd, EV_WRITE);

	net_io_start (_io, EV_READ|EV_WRITE);
}

int
net_io_getfd (net_io* _io)
{
	assert (_io);

	return _io->m_fd;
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

	//
	// Разрешаем вызывать функцию запуска обработки соединения для
	// закрытых объектов ввода/вывода, чтобы можно было отправлять
	// через них данные со стартом ввода/вывода вне зависимости от
	// состояния соединения (это нужно когда мы закрываем соединение
	// в процессе обработки запросов и отправки данных или начинаем
	// отправлять данные ещё до установки соединения)
	//
	if (_io->m_fd >= 0)
	{
		assert (_io->m_in.fd == _io->m_fd);
		assert (_io->m_ou.fd == _io->m_fd);

		if (_events&EV_READ)
			ev_io_start (&_io->m_in);

		if ((_events&EV_WRITE) && (_io->m_wbuf.bytes > 0))
			ev_io_start (&_io->m_ou);
	}
}

void
net_io_stop (net_io* _io, int _events)
{
	assert (_io);

	if (_events&EV_READ)
		ev_io_stop (&_io->m_in);

	if (_events&EV_WRITE)
		ev_io_stop (&_io->m_ou);
}

int
net_io_state (net_io* _io)
{
	int f = 0;

	if (ev_is_active (&_io->m_in))
		f |= EV_READ;

	if (ev_is_active (&_io->m_ou))
		f |= EV_WRITE;

	return f;
}

void
net_io_flush (net_io* _io)
{
	assert (_io);

	if ((_io->m_fd >= 0) && (_io->m_wbuf.bytes > 0) && !ev_is_active (&_io->m_ou))
	{
		net_io_send (&_io->m_ou, EV_WRITE);
		if (_io->m_wbuf.bytes > 0)
			net_io_start (_io, EV_WRITE);
	}
}
@end

register_source ()
