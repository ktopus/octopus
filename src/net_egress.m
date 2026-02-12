/**
 * @brief Соединение с клиентом по протоколу TCP
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <sys/ioctl.h>
#include <sys/socket.h>

#include <cfg/octopus.h>
#include <say.h>
#include <net.h>
#include <net_service.h>

#include <net_egress.h>

/**
 * @brief Таймаут ожидания установки соединения
 */
#define NET_EGRESS_CONNECTION_TIMEOUT (1.0)

/**
 * @brief Таймаут перед попыткой повторной переустановки соединения
 */
#define NET_EGRESS_RETRY_TIMEOUT (1.0)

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
		// Сначала проверяем возможность локального подключения к сервису
		//
		// Результаты тестирования после оптимизации работы сетевой подсистемы
		// octopus показали, что максимальную скорость ожидаемо даёт вариант
		// прямого соединения буферов, затем идёт вариант UNIX-pair и наихудший
		// результат показывает вариант TCP/IP, впрочем не сильно отставая от
		// UNIX-pair
		//
		// Впрочем я оставил все варианты для дальнейших экспериментов
		//
		if ((self->m_addr.sin_family == AF_INET) && ((cfg.net_egress_local == 1) || (cfg.net_egress_local == 2)))
		{
			//
			// Ищем локальный сервис для заданного адреса
			//
			net_service* s = net_service_find (&self->m_addr);
			//
			// Если такой сервис запущен
			//
			if (net_service_is_run (s))
			{
				switch (cfg.net_egress_local)
				{
					//
					// Соединяем себя с сервисом через UNIX-пару
					//
					case 1:
					{
						//
						// Создаём связанную пару сокетов
						//
						int socks[2];
						if (socketpair (AF_UNIX, SOCK_STREAM, 0, socks) < 0)
						{
							say_syserror ("%s: can't pair sockets", __func__);
							[self close];
							return;
						}

						//
						// Настраиваем сокеты для неблокирующегося ввода/вывода
						//
						int opt = 1;
						if (ioctl (socks[0], FIONBIO, &opt) < 0)
						{
							say_syserror ("%s: can't set socket [0] into NONBLOCK mode", __func__);
							close (socks[0]);
							close (socks[1]);
							[self close];
							return;
						}
						if (ioctl (socks[1], FIONBIO, &opt) < 0)
						{
							say_syserror ("%s: can't set socket [1] into NONBLOCK mode", __func__);
							close (socks[0]);
							close (socks[1]);
							[self close];
							return;
						}

						//
						// Соединяемся через сокеты с сервисом
						//
						if (![s accept_with_fd:socks[0]])
						{
							//
							// socks[0] при ошибке будет закрыт в accept_with_fd:
							//
							close (socks[1]);
							[self close];
							return;
						}

						net_io_setfd (self, socks[1]);
						say_info ("%s: connected locally by UNIX pair to: %s", __func__, net_sin_name (&self->m_addr));
						break;
					}

					//
					// Соединяем себя с сервисом напрямую минуя сетевую подсистему
					// операционной системы
					//
					default:
						[s accept_with_io:self];
						say_info ("%s: connected locally io<->io to: %s", __func__, net_sin_name (&self->m_addr));
						break;
				}

				//
				// Финализируем подключение
				//
				net_egress_close (self, false);

				//
				// Соединение установлено
				//
				return;
			}
		}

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
net_egress_ready_fd (ev_io* _ev, int _events _unused_)
{
	assert (_ev);
	assert (_ev->fd >= 0);

	struct net_egress* self = container_of (_ev, struct net_egress, m_ready);
	assert (self->m_connection >= 0);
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
	net_io_setfd (self, self->m_connection);
	//
	// Финализируем подключение
	//
	net_egress_close (self, false);

	say_info ("%s: connected to: %s", __func__, net_io_peer (self));
}

-(id)
init_with_addr:(const struct sockaddr_in*)_addr
{
	assert (_addr);

	[super init];

	m_connection = -1;
	m_addr       = *_addr;
	ev_init (&m_timeout, net_egress_timeout);
	ev_init (&m_ready  , net_egress_ready_fd);

	//
	// Сразу запускаем установку соединения
	//
	net_egress_timeout (&m_timeout, EV_TIMER);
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
	say_info ("%s: reconnect to:%s after %fs", __func__, sintoa (&m_addr, NULL),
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
@end

register_source ()
