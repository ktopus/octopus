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

/**
 * @brief Тип очереди соединений для отправки данных
 */
typedef TAILQ_HEAD(net_io_queue, net_io) net_io_queue;

/**
 * @brief Очередь соединений, ожидающих отправки данных
 *
 * Если данные были накоплены в буфере для отправки клиентам в процессе
 * обработки prepare или событий ввода/вывода то выполняем их отправку
 * в том же цикле (или, для событий ввода/вывода, в начале следующего).
 * Практика показывает, что это ускоряет работу клиентов, так как они
 * максимально быстро получат результаты выполнения запросов и не будут
 * ждать пока octopus накопит достаточно событий ввода/вывода для работы.
 *
 * Глобализация механизма принудительной отправки данных вызвана тем, что
 * такая схема оказалась нужна везде и для работы с внешними клиентами в
 * net_service* и для работы как клиента в net_egress подсистеме и даже для
 * работы с журналом в log_io_wlog. Особенно это сказывается в RAFT режиме
 * и при проксировании запросов, когда запрос клиента ждёт ответа от других
 * инстансов, которые и сами должны ответить максимально быстро и ответ
 * которых должен быть обработан и перенаправлен дальше максимально быстро.
 */
net_io_queue g_net_io_queue = TAILQ_HEAD_INITIALIZER (g_net_io_queue);

/**
 * @name Отправка данных в prepare-фазе обработки событий сразу после
 *       завершения более приоритетных prepare-фаз или обработки событий
 *       ввода/вывода
 *
 * Здесь приём с помощью idle-ускорителя не используем, так как это не
 * нужно. У нас цикл либо уже ускорен (для net_service_process), либо
 * сохранение выполняется в более приоритетной prepare-фазе (для
 * сохранения данных в журнал), либо мы уже подождали и выполним
 * отправку после завершения io-фазы.
 */
ev_prepare g_net_io_queue_ev;
/** @}*/

@implementation net_io
/**
 * @brief Поместить соединение в очередь для немедленной отправки данных
 */
static inline void
net_io_influ (net_io* _io)
{
	assert (_io);

	if (!_io->m_wlink.tqe_prev && (_io->m_wbuf.bytes > 0))
		TAILQ_INSERT_TAIL (&g_net_io_queue, _io, m_wlink);
}

/**
 * @brief Остановка отправки данных в prepare-фазе обработки событий
 */
static inline void
net_io_deflu (net_io* _io)
{
	assert (_io);

	if (_io->m_wlink.tqe_prev)
	{
		TAILQ_REMOVE (&g_net_io_queue, _io, m_wlink);
		bzero (&_io->m_wlink, sizeof (_io->m_wlink));
	}
}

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
	assert (_ev->fd == io->m_fd);
	assert (io->m_flags == NET_IO_FLAGS_FD);

	//
	// Загружаем данные во входной буфер не более чем input_buffer_size
	// за один раз
	//
	vbuf_ensure (&io->m_rbuf, cfg.input_buffer_size);
	errno = 0;
	ssize_t r = vbuf_recv (io->m_fd, &io->m_rbuf);

	//
	// Всегда вызываем дополнительную функцию обработки давая среагировать
	// не только на приход данных но и на ошибки
	//
	// В retain/release io в данном месте не оборачиваем, так как в контракте
	// на callback явно указано, что управление не должно передаваться в другие
	// fiber
	//
	bool rcvd = true;
	if (io->m_areceived)
		rcvd = io->m_areceived (io, r);

	//
	// При ошибке или если вернулся 0 и не установлены флаги повторного
	// чтения (соединение закрыто с другой стороны) или если заданная
	// функция предписала закрыть соединение, то закрываем соединение
	//
	if (!rcvd || ((r <= 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)))
	{
		if (r < 0)
			say_syswarn ("%s: recv from %s failed", __func__, net_io_peer (io));
		else if (r == 0)
			say_debug ("%s: connection closed by peer: %s", __func__, net_io_peer (io));

		//
		// close может удалить объект, поэтому вызываем его последним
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
	assert (io->m_flags == NET_IO_FLAGS_FD);
	assert (io->m_wbuf.bytes > 0);

	//
	// Отправляем данные из выходного буфера
	//
	errno = 0;
	ssize_t r = net_wbuf_writev (io->m_fd, &io->m_wbuf);

	//
	// Всегда вызываем дополнительную функцию обработки давая среагировать
	// не только на приход данных но и на ошибки
	//
	// В retain/release io в данном месте не оборачиваем, так как в контракте
	// на callback явно указано, что управление не должно передаваться в другие
	// fiber
	//
	bool sndd = true;
	if (io->m_asended)
		sndd = io->m_asended (io, r);

	//
	// При ошибке или если вернулся 0 и не установлены флаги повторной
	// отправки (соединение закрыто с другой стороны) или если заданная
	// функция предписала закрыть соединение, то закрываем соединение
	//
	if (!sndd || ((r <= 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK)))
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
	// Здесь данные либо отправились либо всё равно нужно подождать
	// готовности сокета поэтому всегда убираем соединение из очереди
	// немедленной отправки
	//
	net_io_deflu (io);

	//
	// В зависимости от того, все ли данные отправились или нет
	// перезапускаем или останавливаем отправку данных в io фазе
	// обработки событий
	//
	if (io->m_wbuf.bytes > 0)
		ev_io_start (&io->m_ou);
	else
		ev_io_stop (&io->m_ou);
}

/**
 * @brief Отправка данных из глобальной очереди
 */
static void
net_io_queue_flush ()
{
	//
	// За один раз обходим всю очередь! Здесь не пытаемся сделать пошаговую
	// отправку, нам нужно максимально быстро отправить то что накопилось не
	// смотря на возможное превышение времени, которое тратится на цикл
	// обработки событий
	//
	// Из очереди соединение удалит net_io_send
	//
	while (!TAILQ_EMPTY (&g_net_io_queue))
		net_io_send (&TAILQ_FIRST (&g_net_io_queue)->m_ou, EV_WRITE);
}

-(id)
init
{
	[super init];

	m_flags = 0;

	bzero (&m_wlink, sizeof (m_wlink));
	vbuf_rwchunk  (&m_rbuf);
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

	vbuf_destroy     (&m_rbuf);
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

struct vbuf*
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
		{
			//
			// Запускаем отправку данных в prepare и io фазах обработки
			// событий, что наступит раньше
			//
			net_io_influ (_io);
			ev_io_start (&_io->m_ou);
		}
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
			net_io_flush (_io);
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
		{
			ev_io_stop (&_io->m_ou);
			net_io_deflu (_io);
		}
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

		if (ev_is_active (&_io->m_ou) || _io->m_wlink.tqe_prev)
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
			net_io_send (&_io->m_ou, EV_WRITE);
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

static void
net_io_init ()
{
	ev_prepare_init (&g_net_io_queue_ev, (void*)net_io_queue_flush);
	ev_set_priority (&g_net_io_queue_ev, EV_MINPRI);
	ev_prepare_start (&g_net_io_queue_ev);
}

static const char* g_module_depend[] = {"net/buf", NULL};
static struct tnt_module g_net_io_module =
{
	.name   = "net/io",
	.depend = g_module_depend,
	.init   = net_io_init
};

register_module (g_net_io_module)
register_source ()
