/**
 * @brief Соединение с клиентом по протоколу TCP
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <say.h>
#include <net.h>
#include <net_egress.h>

/**
 * @brief Таймаут ожидания установки соединения
 */
#define NET_EGRESS_CONNECTION_TIMEOUT (1)

/**
 * @brief Таймаут перед попыткой повторной переустановки соединения
 */
#define NET_EGRESS_RETRY_TIMEOUT (1)

@implementation net_egress
/**
 * @brief Отдельная функция закрытия net_egress без net_io
 *
 * Параметр @a _fdclose показывает нужно ли реально закрывать m_connection
 * или нет (используется при переносе соединения в net_io для работы).
 */
static void
net_egress_close (net_egress* _self, bool _fdclose)
{
	assert (_self);

	ev_timer_stop (&_self->m_timeout);
	ev_io_stop    (&_self->m_ready);

	if ((_self->m_connection >= 0) && _fdclose)
		close (_self->m_connection);
	_self->m_ready.fd = _self->m_connection = -1;
}

/**
 * @brief Обработчик событий таймаута
 */
static void
net_egress_timeout (ev_timer* _ev, int _events _unused_)
{
	assert (_ev);

	struct net_egress* self = container_of (_ev, struct net_egress, m_timeout);
	assert (net_io_getfd (self) < 0);

	//
	// Если соединения ещё нет
	//
	if (self->m_connection < 0)
	{
		say_info ("%s: try to connect to: %s", __func__, sintoa (&self->m_addr, NULL));

		//
		// Запускаем процесс соединения с адресом
		//
		self->m_connection = preconnect (&self->m_addr);
		if (self->m_connection < 0)
		{
			[self close];
			return;
		}

		//
		// Настраиваем ожидание установки соединения по готовности
		// сокета к записи
		//
		ev_io_set   (&self->m_ready, self->m_connection, EV_WRITE);
		ev_io_start (&self->m_ready);

		//
		// Запускаем таймер ожидания установки соединения
		//
		ev_timer_set   (_ev, NET_EGRESS_CONNECTION_TIMEOUT, 0);
		ev_timer_start (_ev);
	}
	//
	// Таймаут установки соединения
	//
	else
	{
		say_info ("%s: connection timeout to: %s, retry later", __func__,
				  sintoa (&self->m_addr, NULL));
		[self close];
	}
}

/**
 * @brief Обработчик событий готовности сокета для работы
 */
static void
net_egress_ready (ev_io* _ev, int _events _unused_)
{
	assert (_ev);
	assert (_ev->fd >= 0);

	struct net_egress* self = container_of (_ev, struct net_egress, m_ready);
	assert (_ev->fd == self->m_connection);

	//
	// Финализация соединения с адресом
	//
	self->m_connection = postconnect (&self->m_addr, self->m_connection);
	if (self->m_connection < 0)
	{
		[self close];
		return;
	}

	//
	// Соединение установлено, начинаем работу
	//
	say_info ("%s: connected to:%s", __func__, net_fd_name (self->m_connection));
	net_io_setfd (self, self->m_connection);
	net_egress_close (self, false);
}

-(id)
init_with_addr:(const struct sockaddr_in*)_addr
{
	assert (_addr);

	[super init];

	m_connection = -1;
	m_addr       = *_addr;
	ev_init (&m_timeout, net_egress_timeout);
	ev_init (&m_ready  , net_egress_ready);

	//
	// Сразу запускаем установку соединения
	//
	net_egress_connect (self);
	return self;
}

-(id)
free
{
	//
	// При удалении закрываем только свою часть соединения, родительская
	// часть будет закрыта в [super free]!!!
	//
	say_info ("%s: connection to:%s done", __func__, sintoa (&m_addr, NULL));
	net_egress_close (self, true);

	return [super free];
}

-(void)
close
{
	//
	// Останавливаем часть, принадлежащую родительскому классу
	//
	[super close];

	//
	// Останавливаем свою часть
	//
	net_egress_close (self, true);

	//
	// Запускаем пересоединение через заданное время
	//
	say_info ("%s: reconnect to:%s after %ds", __func__, sintoa (&m_addr, NULL),
			  NET_EGRESS_RETRY_TIMEOUT);
	ev_timer_set   (&m_timeout, NET_EGRESS_RETRY_TIMEOUT, 0);
	ev_timer_start (&m_timeout);
}

const struct sockaddr_in*
net_egress_addr (net_egress* _e)
{
	assert (_e);

	return &_e->m_addr;
}

void
net_egress_connect (net_egress* _e)
{
	assert (_e);

	//
	// Если соединения ещё нет
	//
	if (net_io_getfd (_e) < 0)
	{
		//
		// Если мы уже не находимся в ожидании установки соединения
		//
		if (!ev_is_active (&_e->m_ready))
		{
			//
			// Даже если таймер на переустановку соединения запущен, то
			// останавливаем его
			//
			ev_timer_stop (&_e->m_timeout);
			//
			// Принудильно запускаем переустановку соединения
			//
			net_egress_timeout (&_e->m_timeout, EV_TIMER);
		}
	}
}
@end

register_source ()
