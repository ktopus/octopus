/**
 * @brief Сервис входящих соединений для протокола TCP
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <say.h>
#include <stat.h>

#include <net.h>
#include <net_service.h>

#define STAT(_)                  \
	_(NET_WORKER_STARVATION, 0 ) \
	_(NET_PREPROCESS_TIME  , 1 ) \
	_(NET_POSTPROCESS_TIME , 2 ) \
	_(NET_CONNECTED        , 3 ) \
	_(NET_DISCONNECTED     , 4 ) \
	_(NET_WRITTEN          , 5 ) \
	_(NET_READ             , 6 ) \
	_(NET_CLIENTS          , 7 )

enum net_service_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

static int g_net_ingress_cnt = 0;
static void
net_service_stat (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, NET_CLIENTS, g_net_ingress_cnt);
}

static void net_service_attach (net_service* _self, net_ingress* _c);
static void net_service_detach (net_service* _self, net_ingress* _c);

static void net_service_inque (net_service* _self, net_ingress* _c);
static void net_service_deque (net_service* _self, net_ingress* _c);

@implementation net_ingress
/**
 * @brief Отсоединение соединения с клиентом от сервиса
 *
 * Может вызываться и самим соединением и сервисом, если сервис
 * останавливается раньше соединения.
 *
 * @warning Внимание!!! данная функция не закрывает сокет для общения
 *          с клиентом и не останавливает приём/отправку данных. Всё
 *          это делает метод [net_ingress close]
 */
static void
net_ingress_detach (net_ingress* _self)
{
	assert (_self);

	if (_self->m_service)
	{
		net_service_deque  (_self->m_service, _self);
		net_service_detach (_self->m_service, _self);
	}

	_self->m_service = nil;
}

-(net_ingress*)
init_with_fd:(int)_fd service:(net_service*)_s
{
	assert (_fd >= 0);
	assert (_s);

	++g_net_ingress_cnt;
	stat_sum_static (g_statbase, NET_CONNECTED, 1);

	[super init];
	net_io_setfd (self, _fd);
	net_service_attach ((m_service = _s), self);

	return self;
}

-(id)
free
{
	stat_sum_static (g_statbase, NET_DISCONNECTED, 1);
	--g_net_ingress_cnt;

	net_ingress_detach (self);
	return [super free];
}

-(void)
close
{
	[super close];

	net_ingress_detach (self);
}

-(bool)
received:(int)_bytes
{
	stat_sum_static (g_statbase, NET_READ, _bytes);
	net_service_inque (m_service, self);

	return [super received:_bytes];
}

-(bool)
sended:(int)_bytes
{
	stat_sum_static (g_statbase, NET_WRITTEN, _bytes);

	return [super sended:_bytes];
}
@end

@implementation net_service
static void
net_service_attach (net_service* _self, net_ingress* _c)
{
	assert (_c);
	assert (_c->m_service == _self);
	assert (!_c->link_client.le_prev);

	LIST_INSERT_HEAD (&_self->m_clients, _c, link_client);
}

static void
net_service_detach (net_service* _self _unused_, net_ingress* _c)
{
	assert (_c);
	assert (_c->link_client.le_prev);

	if (_c->link_client.le_prev)
	{
		LIST_REMOVE (_c, link_client);
		bzero (&_c->link_client, sizeof (_c->link_client));
	}
}

static void
net_service_inque (net_service* _self, net_ingress* _c)
{
	assert (_self);
	assert (_c);

	//
	// Если соединение уже находится в очереди, то его положение в
	// ней не меняется
	//
	if (!_c->link_process.tqe_prev)
	{
		TAILQ_INSERT_TAIL (&_self->m_process, _c, link_process);
		ev_prepare_start (&_self->m_process_ev);
	}
}

static void
net_service_deque (net_service* _self, net_ingress* _c)
{
	assert (_self);
	assert (_c);

	if (_c->link_process.tqe_prev)
	{
		TAILQ_REMOVE (&_self->m_process, _c, link_process);
		bzero (&_c->link_process, sizeof (_c->link_process));

		if (TAILQ_EMPTY (&_self->m_process))
			ev_prepare_stop (&_self->m_process_ev);
	}
}

/**
 * @brief Исполнитель для обработки соединений в отдельной нити
 */
static void
net_service_worker (va_list _ap)
{
	net_service* self = va_arg (_ap, net_service*);

	[self retain];
	assert (self->m_wcount >= 0);
	++self->m_wcount;

	//
	// Таймер простоя исполнителя
	//
	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, 0.0, 0);

	//
	// Исполнитель работает пока работает сервис, с которым он связан
	//
	while (self->m_is_run)
	{
		//
		// Запускаем таймер простоя исполнителя
		//
		ev_timer_set   (&timeout, 2*cfg.nop_hb_delay, 0.0);
		ev_timer_start (&timeout);

		//
		// Добавляем себя в список свободных исполнителей сервиса
		//
		fiber_winsert (&self->m_workers, fiber);

		//
		// Ждём задания, истечении времени простоя или сообщения о
		// завершении
		//
		void* w = fiber_yield ();
		assert ((!w && fiber_is_cancelled (fiber)) || (w == &timeout) ||
				(fiber == SLIST_FIRST (&self->m_workers)));

		//
		// Удаляем себя из списка свободных исполнителей
		//
		fiber_wremove (&self->m_workers, fiber);

		//
		// В любом случае останавливаем таймер простоя. Его нужно
		// запускать заново, так как исполнитель был использован
		//
		ev_timer_stop (&timeout);

		//
		// Если исполнитель явно остановлен, то завершаем работу
		//
		if (fiber_is_cancelled (fiber))
			break;

		//
		// Если закончилось время простоя, то завершаем исполнителя
		// освобождая нить для других задач
		//
		if (w == &timeout)
			break;

		//
		// Соединение для постпроцессинга
		//
		net_io* io = w;

		//
		// Захватываем свою ссылку, чтобы пока работаем с соединением
		// его никто не удалил из памяти
		//
		[io retain];
		@try
		{
			//
			// Засекаем время начала постпроцессинга
			//
			ev_now_update ();
			ev_tstamp start = ev_now ();

			//
			// Запускаем постпроцессинг
			//
			[self postprocess:io];

			//
			// Засекаем время завершения постпроцессинга
			//
			ev_now_update ();
			stat_aggregate_static (g_statbase, NET_POSTPROCESS_TIME, 1000.0*(ev_now () - start));
		}
		@catch (Error* e)
		{
			say_error ("%s: %s %s, connection to %s closed", __func__,
					   self->m_name, [e reason], net_fd_name (net_io_getfd (io)));

			[e release];
			[io close];
		}
		@catch (...)
		{
			say_error ("%s: %s unknown exception, connection to %s closed",
					   __func__, self->m_name, net_fd_name (net_io_getfd (io)));
			[io close];
		}

		//
		// В результате постпроцессирования в выходной буфер соединения
		// могли быть добавлены данные. Запускаем их отправку клиенту
		//
		if (net_io_wbuf (io)->bytes > 0)
			net_io_start (io, EV_WRITE);

		//
		// При этом входной буфер мог быть полностью опустошён. Сбрасываем
		// его, чтобы отвязять пул памяти для освобождения
		//
		if (tbuf_len (net_io_rbuf (io)) == 0)
			net_rbuf_reset (net_io_rbuf (io));

		//
		// Освобождаем свою ссылку на соединение
		//
		[io release];

		//
		// Чистим использованную память исполнителя
		//
		fiber_gc ();
	}

	assert (self->m_wcount > 0);
	--self->m_wcount;
	[self release];
}

/**
 * @brief Получить свободного исполнителя для работы
 */
static Fiber*
net_service_getworker (net_service* _self)
{
	//
	// Свободный исполнитель
	//
	Fiber* f = NULL;

	//
	// Пока не найден свободный исполнитель (всегда берём исполнителя
	// из начала списка чтобы активнее завершались неиспользуемые
	// исполнители)
	//
	while (!(f = SLIST_FIRST (&_self->m_workers)))
	{
		//
		// Если свободных исполнителей нет и запущены все возможные, то
		// придётся подождать пока кто-то не освободится
		//
		if (_self->m_wcount >= _self->m_wlimit)
			break;

		//
		// Если свободного исполнителя нет но ещё не все разрешённые
		// исполнители запущены, то запускаем ещё одного
		//
		// Запускаемая нить должна вернуть нам управление по fiber_yield,
		// поэтому паникуем, если этого не произошло
		//
		if (!fiber_create (_self->m_name_worker, net_service_worker, _self))
		{
			say_error ("%s: can't run %s", __func__, _self->m_name_worker);
			break;
		}
	}

	//
	// Возвращаем свободного исполнителя
	//
	return f;
}

/**
 * @brief Процессирование очереди соединений
 */
static void
net_service_process (ev_prepare* _ev, int _events _unused_)
{
	net_service* self = container_of (_ev, net_service, m_process_ev);

	//
	// Обрабатываем не более m_blimit соединений за раз
	//
	for (int i = 0; i < self->m_blimit; ++i)
	{
		//
		// Извлекаем первое соединение из начала очереди
		//
		net_ingress* io = TAILQ_FIRST (&self->m_process);
		if (!io)
			break;
		net_service_deque (self, io);

		//
		// Захватываем ссылку на соединение. Если этого не сделать, то
		// при закрытии соединения оно будет удалено и программа упадёт
		// при обращении к нему
		//
		[io retain];

		u16 f = 0;
		@try
		{
			//
			// Засекаем время начала препроцессинга
			//
			ev_now_update ();
			ev_tstamp start = ev_now ();

			//
			// Запускаем препроцессинг соединения
			//
			f = [self preprocess:(net_io*)io];

			//
			// Засекаем время завершения препроцессинга
			//
			ev_now_update ();
			stat_aggregate_static (g_statbase, NET_PREPROCESS_TIME, 1000.0*(ev_now () - start));
		}
		@catch (Error* e)
		{
			say_error ("%s: %s %s, connection to %s closed", __func__,
					   self->m_name, [e reason], net_fd_name (net_io_getfd (io)));

			[e release];
			[io close];
		}
		@catch (...)
		{
			say_error ("%s: %s unknown exception, connection to %s closed",
					   __func__, self->m_name, net_fd_name (net_io_getfd (io)));

			[io close];
		}

		//
		// Препроцессор сообщил, что соединение нужно передать
		// исполнителю
		//
		if (f&NET_SERVICE_POSTPROCESS)
		{
			//
			// Если разрешён запуск исполнителей
			//
			if (self->m_wlimit > 0)
			{
				Fiber* w = net_service_getworker (self);
				if (!w)
				{
					say_warn ("%s: %s limit of workers exceeded (%d)", __func__,
							  self->m_name, self->m_wlimit);
					stat_sum_static (g_statbase, NET_WORKER_STARVATION, 1);

					//
					// Переносим соединение в конец очереди. Завершать
					// цикл обработки нельзя, так как в очереди могут
					// содержаться соединения, которые не требуют
					// исполнителя
					//
					// Это самый простой способ подождать освобождения
					// обработчика. Все варианты здесь как-то что-то
					// оптимизировать получаются слишком сложными
					//
					// По сути остановку приёма данных от клиента можно
					// поручить только специализациям, так как только
					// они знают протокол обмена данными с клиентом
					//
					net_service_inque (self, io);
				}
				else
				{
					fiber_resume (w, (net_io*)io);
				}
			}
			else
			{
				say_error ("%s: %s preprocess return NET_SERVICE_POSTPROCESS but no "
						   "workers allowed (%d), connection to %s closed", __func__,
						   self->m_name, self->m_wlimit, net_fd_name (net_io_getfd (io)));
				[io close];
			}
		}

		//
		// Препроцессор сообщил, что соединение нужно переставить в
		// конец очереди процессирования для повторной обработки
		//
		// Например протокол позволяет параллельную обработку запросов
		// одного соединения и ещё не все запросы обработаны
		//
		if (f&NET_SERVICE_PROCESS_AGAIN)
			net_service_inque (self, io);

		//
		// В результате препроцессирования в буфер вывода для соединения
		// могли быть добавлены данные. Запускаем их отправку клиенту
		//
		if (net_io_wbuf (io)->bytes > 0)
			net_io_start (io, EV_WRITE);

		//
		// При этом входной буфер мог быть полностью опустошён. Сбрасываем
		// его, чтобы отвязять пул памяти для освобождения
		//
		if (tbuf_len (net_io_rbuf (io)) == 0)
			net_rbuf_reset (net_io_rbuf (io));

		//
		// Убираем свою ссылку на соединение. В этой точке закрытое
		// соединение может быть окончательно удалено
		//
		[io release];
	}
}

/**
 * @brief Приём входящего соединения к сервису
 */
static void
net_service_accept (int _fd, void* _data)
{
	assert (_data);

	net_service* self = _data;
	[self accept:_fd];
}

-(net_service*)
init_with_addr:(const char*)_addr workers:(int)_wlimit batch:(int)_blimit
{
	assert (_addr);

	[super init];

	//
	// Устанавливаем лимиты
	//
	m_wlimit = _wlimit;
	m_blimit = (_blimit <= 0) ? cfg.wal_writer_inbox_size : _blimit;

	//
	// Формируем имена
	//
	struct tbuf name = TBUF (NULL, 0, fiber->pool);
	tbuf_ensure (&name, 1024);
	tbuf_printf (&name, "%s/%s", [[self class] name], _addr);
	m_name = xstrdup (name.ptr);
	tbuf_reset (&name);
	tbuf_printf (&name, "%s/acceptor", m_name);
	m_name_acceptor = xstrdup (name.ptr);
	tbuf_reset (&name);
	tbuf_printf (&name, "%s/worker", m_name);
	m_name_worker = xstrdup (name.ptr);
	tbuf_reset (&name);

	//
	// Инициализация списка клиентов
	//
	LIST_INIT (&m_clients);

	//
	// Подготавливаем процессинг очереди соединений
	//
	TAILQ_INIT (&m_process);
	ev_prepare_init (&m_process_ev, (void*)net_service_process);

	//
	// Запускаем биндинг к заданному адресу и приём входящих соединений
	//
	m_acceptor = fiber_create (m_name_acceptor, tcp_acceptor, _addr,
								net_service_accept, self);
	if (!m_acceptor)
		say_error ("%s: can't start acceptor %s", __func__, m_name_acceptor);
	else
		m_is_run = true;

	return self;
}

-(id)
free
{
	net_service_stop (self);

	free (m_name);
	free (m_name_acceptor);
	free (m_name_worker);

	return [super free];
}

-(void)
accept:(int)_fd
{
	assert (_fd >= 0);

	[[net_ingress alloc] init_with_fd:_fd service:self];
}

-(u16)
preprocess:(net_io*)_io
{
	(void)_io;

	return NET_SERVICE_POSTPROCESS;
}

-(void)
postprocess:(net_io*)_io
{
	(void)_io;

	panic ("%s: must be implemented in subclass", __func__);
}

const char*
net_service_name (net_service* _s)
{
	assert (_s);

	return _s->m_name;
}

void
net_service_info (struct tbuf* _out, net_service* _s)
{
	assert (_out);
	assert (_s);

	tbuf_printf (_out, "%s:" CRLF, _s->m_name);

	struct net_ingress* c;
	LIST_FOREACH (c, &_s->m_clients, link_client)
	{
		int state = net_io_state (c);

		tbuf_printf (_out, "  - peer: %s" CRLF, net_fd_name (net_io_getfd (c)));
		tbuf_printf (_out, "    fd: %i" CRLF, net_io_getfd (c));
		tbuf_printf (_out, "    state:%s%s%s" CRLF,
						(state ? " " : ""),
						((state&EV_READ) ? "in" : ""),
						((state&EV_WRITE) ? "out" : ""));
		tbuf_printf (_out, "    rbuf: %i" CRLF, tbuf_len (net_io_rbuf (c)));
		tbuf_printf (_out, "    pending_bytes: %zi" CRLF, net_io_wbuf (c)->bytes);
	}
}

void
net_service_stop (net_service* _self)
{
	assert (_self);

	//
	// Устанавливаем признак остановки сервиса для тех исполнителей,
	// которые находятся в работе. Они завершатся сами по завершении
	// выполнения работы для клиентов
	//
	_self->m_is_run = false;

	//
	// Останавливаем процессинг соединений
	//
	ev_prepare_stop (&_self->m_process_ev);

	//
	// Останавливаем приём входящих соединений
	//
	if (_self->m_acceptor)
		fiber_cancel (_self->m_acceptor);
	_self->m_acceptor = nil;

	//
	// Останавливаем свободных исполнителей
	//
	while (!SLIST_EMPTY (&_self->m_workers))
		fiber_cancel (SLIST_FIRST (&_self->m_workers));

	//
	// Отсоединяем соединение с клиентом от сервиса (только отсоединение,
	// не закрытие сокета!!!) и освобождение связанной с сервисом ссылки
	// на соединение
	//
	// FIXME: При остановке сервиса даже если исполнители продолжат
	//        работу и подготовят ответы для отправки эти ответы могут
	//        до клиентов не дойти, так как исполнители закроют свои
	//        ссылки на соединения и они будут удалены до отправки данных.
	//        Нужно ли с этим бороться я пока не уверен
	//
	while (!LIST_EMPTY (&_self->m_clients))
	{
		net_ingress* in = LIST_FIRST (&_self->m_clients);
		net_ingress_detach (in);
		[in release];
	}
}
@end

//
// Модуль зависит от конфигурации, поэтому инициализация динамическая
//
static void
net_service_init (void)
{
	g_statbase = stat_register_any ("stat", net_service_stat, NULL,
									g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_net_service_module =
{
	.name         = "net/service",
	.depend_on    = g_module_depend_on,
	.init         = net_service_init,
};

register_module (g_net_service_module)
register_source ()
