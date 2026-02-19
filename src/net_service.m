/**
 * @brief Сервис входящих соединений для протокола TCP
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <say.h>
#include <stat.h>

#include <net.h>
#include <net_service.h>

#define STAT(_)                 \
	_(NET_WORKER_STARVATION, 0) \
	_(NET_CONNECTED        , 1) \
	_(NET_CONNECTED_LOCAL  , 2) \
	_(NET_DISCONNECTED     , 3) \
	_(NET_WRITTEN          , 4) \
	_(NET_READ             , 5) \
	_(NET_CLIENTS          , 6)

enum net_service_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

static int g_net_ingress_cnt = 0;
static void
net_service_stat (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, NET_CLIENTS, g_net_ingress_cnt);
}

/**
 * @brief Общий список всех сервисов данного процесса, которые слушают
 *        AF_INET адреса
 *
 * Сервисов как правило немного, поэтому не заморачиваемся и организуем их
 * в обычный список, только двусвязный для ускорения вставки/удаления. Поиск
 * сервиса по адресу выполняем линейным проходом.
 */
static LIST_HEAD(net_service_list, net_service)
	g_net_service_list = LIST_HEAD_INITIALIZER (g_net_service_list);

static void net_service_attach (net_service* _self, net_ingress* _c);
static void net_service_inpro  (net_service* _self, net_ingress* _c);

@implementation net_ingress
-(id)
init_with_fd:(int)_fd service:(net_service*)_s
{
	assert (_fd >= 0);
	assert (_s);

	[super init];
	net_io_set (self, net_ingress_received, net_ingress_sended);

	++g_net_ingress_cnt;
	stat_sum_static (g_statbase, NET_CONNECTED, 1);

	net_io_setfd (self, _fd);
	net_service_attach ((m_service = _s), self);

	say_debug ("%s: peer connected from: %s", __func__, net_io_peer (self));
	return self;
}

-(id)
init_with_io:(net_io*)_io service:(net_service*)_s
{
	assert (_io);
	assert (_s);

	[super init];
	net_io_set (self, net_ingress_received, net_ingress_sended);

	++g_net_ingress_cnt;
	stat_sum_static (g_statbase, NET_CONNECTED_LOCAL, 1);

	net_io_setio (self, _io);
	net_io_setio (_io, self);
	net_service_attach ((m_service = _s), self);

	say_debug ("%s: self connected from: io<->io", __func__);
	return self;
}

-(id)
free
{
	stat_sum_static (g_statbase, NET_DISCONNECTED, 1);
	--g_net_ingress_cnt;

	//
	// Отключаем связанное состояние, так как не обязательно ранее был
	// вызван метод close и состояние было освобождено. При простом
	// release close не вызывается
	//
	net_ingress_state_set (self, NULL, NULL);

	return [super free];
}

-(void)
close
{
	//
	// Выводим в лог информацию о закрытии соединения
	//
	say_debug ("%s: peer disconnected from: %s", __func__, net_io_peer (self));

	//
	// Закрываем свою сторону соединения
	//
	[super close];

	//
	// Отключаем связанное состояние. Здесь это необходимо сделать так как
	// в состоянии могут находиться запущенные таймеры и другие реакции на
	// события и их надо остановить. То есть привести соединение в неактивное
	// состояние, поскольку когда оно будет окончательно освобождено не ясно
	//
	// Выполнить такую отвязку необходимо до отключения от сервиса
	//
	net_ingress_state_set (self, NULL, NULL);

	//
	// Операция удаления ссылки на соединения из сервиса обрабатывается
	// через общую очередь
	//
	if (m_service)
		net_service_inpro (m_service, self);

	//
	// Обрываем связь соединения с сервисом. Это может сделать
	// и клиент и сервис и сторонняя функция. Для сервиса это
	// сигнал, что данное соединение нужно удалить
	//
	m_service = nil;
}

bool
net_ingress_received (net_io* _io, ssize_t _r)
{
	assert (_io);

	net_ingress* self = (net_ingress*)_io;
	if (_r > 0)
	{
		stat_sum_static (g_statbase, NET_READ, _r);
		net_service_inpro (self->m_service, self);
	}

	return true;
}

bool
net_ingress_sended (net_io* _io _unused_, ssize_t _r)
{
	if (_r > 0)
		stat_sum_static (g_statbase, NET_WRITTEN, _r);

	return true;
}

net_service*
net_ingress_service (net_ingress* _io)
{
	assert (_io);

	return _io->m_service;
}

void*
net_ingress_state_get (net_ingress* _io)
{
	assert (_io);

	return _io->m_state;
}

void
net_ingress_state_set (net_ingress* _io, void* _state, void (*_releaser) (void*))
{
	assert (_io);

	if (_io->m_state)
	{
		if (_io->m_state_releaser)
			_io->m_state_releaser (_io->m_state);

		_io->m_state          = NULL;
		_io->m_state_releaser = NULL;
	}

	if (_state)
	{
		_io->m_state          = _state;
		_io->m_state_releaser = _releaser;
	}
}
@end

@implementation net_service
/**
 * @brief Подключение соединения к сервису
 */
static inline void
net_service_attach (net_service* _self, net_ingress* _c)
{
	assert (_c);
	assert (_c->m_service == _self);
	assert (!_c->link_client.le_prev);

	//
	// Ссылка на соединение передаётся во владение сервису, поэтому
	// здесь retain не делаем
	//
	LIST_INSERT_HEAD (&_self->m_clients, _c, link_client);

	//
	// Сразу после соединения клиент прогоняется по циклу процессинга
	// чтобы обработчик мог отреагировать на подключение клиента
	//
	net_service_inpro (_self, _c);

	//
	// Увеличиваем текущее число клиентов сервиса
	//
	++_self->m_ccount;
}

/**
 * @brief Отключение соединения от сервиса
 */
static inline void
net_service_detach (net_service* _self _unused_, net_ingress* _c)
{
	assert (_c);
	assert (_c->link_client.le_prev);

	//
	// Уменьшаем текущее число клиентов сервиса
	//
	--_self->m_ccount;

	//
	// Обрываем связь соединения с сервисом. Это может сделать
	// и клиент и сам сервис
	//
	_c->m_service = nil;

	//
	// Удаляем соединение из списка клиентов сервиса
	//
	LIST_REMOVE (_c, link_client);
	bzero (&_c->link_client, sizeof (_c->link_client));

	//
	// ... и собственную ссылку на него
	//
	[_c release];
}

/**
 * @brief Поместить соединение в конец очереди для обработки
 */
static inline void
net_service_inpro (net_service* _self, net_ingress* _c)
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

		//
		// Запускаем процессинг очереди соединений в idle фазе обработки
		// событий
		//
		ev_idle_start (&_self->m_process_ev1);
	}
}

/**
 * @brief Удалить соединение из очереди для оработки
 */
static inline void
net_service_depro (net_service* _self, net_ingress* _c)
{
	assert (_self);
	assert (_c);

	if (_c->link_process.tqe_prev)
	{
		TAILQ_REMOVE (&_self->m_process, _c, link_process);
		bzero (&_c->link_process, sizeof (_c->link_process));
	}
}

/**
 * @brief Поместить соединение в конец очереди для отправки данных
 */
static inline void
net_service_influ (net_service* _self, net_ingress* _c)
{
	assert (_self);
	assert (_c);

	//
	// Если клиент ещё не отключён от сервиса и ему есть что отправлять
	// и он ещё не находится в списке соединений для отправки данных,
	// то планируем отправку данных клиенту
	//
	if (!_c->link_flush.tqe_prev && (net_io_wbuf (_c)->bytes > 0) && !net_io_is_closed (_c))
	{
		TAILQ_INSERT_TAIL (&_self->m_flush, _c, link_flush);

		//
		// Планируем отправку данных в idle фазе обработки событий для
		// ускорения запуска
		//
		ev_idle_start (&_self->m_flush_ev1);
	}
}

/**
 * @brief Удалить соединение из списка для отправки данных
 */
static inline void
net_service_deflu (net_service* _self, net_ingress* _c)
{
	assert (_self);
	assert (_c);

	if (_c->link_flush.tqe_prev)
	{
		TAILQ_REMOVE (&_self->m_flush, _c, link_flush);
		bzero (&_c->link_flush, sizeof (_c->link_flush));
	}
}

/**
 * @brief Функция препроцессинга по умолчанию просто отправляет соединение
 *        на постпроцессинг
 */
static u16
net_service_preprocess0 (net_service* _s _unused_, net_io* _io _unused_)
{
	return NET_SERVICE_POSTPROCESS;
}

/**
 * @brief Функция постпроцессинга по умолчанию
 */
static void
net_service_postprocess0 (net_service* _s _unused_, net_io* _io _unused_)
{
	panic ("%s: postprocess must be set", __func__);
}

/**
 * @brief Исполнитель для обработки соединения в отдельной нити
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
	// Исполнитель работает пока работает сервис, для которого
	// он был запущен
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
		net_ingress* io = w;

		//
		// Захватываем свою ссылку, чтобы пока работаем с соединением
		// его никто не удалил из памяти (закрыть соединение можно)
		//
		[io retain];
		@try
		{
			if (self->m_postprocess)
				self->m_postprocess (self, io);
			else
				net_service_postprocess0 (self, io);
		}
		@catch (Error* e)
		{
			say_error ("%s: %s %s, connection to %s will be closed", __func__,
					   self->m_name, [e reason], net_io_peer (io));
			[io close];
			[e release];
		}
		@catch (...)
		{
			say_error ("%s: %s unknown exception, connection to %s will be closed",
					   __func__, self->m_name, net_io_peer (io));
			[io close];
		}

		//
		// Добавляем в расписание отправку накопленных данных
		//
		net_service_influ (self, io);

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
 * @brief Процессинг очереди соединений
 */
static void
net_service_process (net_service* _self)
{
	//
	// Список соединений, которым не хватило исполнителей на данном
	// цикле процессинга
	//
	// При массовой нехватке исполнителей скорость обработки запросов
	// может сильно снизиться из-за постоянного перепроцессинга очереди.
	// Но считаем всё же такую ситуацию нестандартной и дополнительных
	// усилий по борьбе с ней не предпринимаем
	//
	net_ingress_queue delayed = TAILQ_HEAD_INITIALIZER (delayed);

	//
	// Счётчик предупреждений о нехватке исполнителей. Нет смысла его
	// выдавать чаще чем раз за цикл процессинга, так как если их не
	// хватило один раз за цикл, то не хватит и все последующие разы
	// пока цикл процессинга не завершится и управление не будет отдано
	// исполнителям
	//
	int wcount = 0;

	//
	// Чтобы закрытые соединения не мешали обрабатывать запросы сначала
	// полностью очищаем от них очередь. Таким образом стараемся поддерживать
	// очередь в максимально компактном состоянии
	//
	// Потенциально такие соединения могут оказаться в очереди на этом
	// этапе если клиенты активно открывают/закрывают соединения с octopus.
	// Если не успевать их выгребать, то очередь может начать сильно расти
	// и полностью затормозить работу octopus
	//
	{
		net_ingress* io;
		net_ingress* tmp;
		TAILQ_FOREACH_SAFE (io, &_self->m_process, link_process, tmp)
		{
			if (!io->m_service)
			{
				net_service_depro  (_self, io);
				net_service_deflu  (_self, io);
				net_service_detach (_self, io);
			}
		}
	}

	//
	// Один цикл процессинга очереди соединений обрабатывает не более
	// cfg.input_process_limit соединений
	//
	int plimit = cfg.input_process_limit;
	while (!TAILQ_EMPTY (&_self->m_process) && (plimit-- > 0))
	{
		//
		// Извлекаем первое соединение из начала очереди
		//
		net_ingress* io = TAILQ_FIRST (&_self->m_process);
		net_service_depro (_self, io);

		//
		// В процессе обработки запроса соединение могло быть отключено
		// от сервиса, добавлено в конец очереди процессинга и опять
		// попасться нам на обработку из-за небольшого числа соединений.
		// Учитываем это
		//
		if (!io->m_service)
		{
			net_service_deflu  (_self, io);
			net_service_detach (_self, io);
			continue;
		}

		//
		// Максимальное количество повторных обработок соединения за один
		// цикл процессинга
		//
		// Раньше это число ограничивало только количество POSTPROCESS
		// обработок, но сейчас это общее ограничение. С одной стороны
		// это замедляет обработку соединений в случае выполнения запросов
		// на этапе препроцессирования (раньше этот этап не лимитировался).
		// Но с другой стороны позволяет более равномерно распределять
		// время одного цикла обработки событий и реже выходить за
		// накладываемые на него ограничения. Это важно, так как сейчас
		// у нас может быть много шардов, которые работают в RAFT режиме
		// и для них тайминги запросов критичны
		//
		int alimit = cfg.input_again_limit;

		//
		// Флаги препроцессирования
		//
		u16 f;

		//
		// Выполняем цикл обработок соединения пока не будет достигнут лимит
		// или препроцессор не сообщит, что больше данное соединения обрабатывать
		// не надо пока оно снова не будет включено в очередь на обработку
		//
		do
		{
			//
			// Перед каждым циклом сбрасываем флаги, чтобы корректно обработать
			// выход из цикла при исключении
			//
			f = 0;
			@try
			{
				if (_self->m_preprocess)
					f = _self->m_preprocess (_self, io);
				else
					f = net_service_preprocess0 (_self, io);
			}
			@catch (Error* e)
			{
				say_error ("%s: %s %s, connection to %s will be closed", __func__,
						   _self->m_name, [e reason], net_io_peer (io));

				[e release];
				[io close];
			}
			@catch (...)
			{
				say_error ("%s: %s unknown exception, connection to %s will be closed",
						   __func__, _self->m_name, net_io_peer (io));

				[io close];
			}

			//
			// Препроцессор сообщил, что соединение нужно передать исполнителю
			//
			if (f&NET_SERVICE_POSTPROCESS)
			{
				//
				// Если разрешён запуск исполнителей
				//
				if (_self->m_wlimit > 0)
				{
					Fiber* w = net_service_getworker (_self);
					if (!w)
					{
						//
						// Сообщение о нехватке исполнителей выводим только один
						// раз на цикл процессинга очереди соединений
						//
						if (wcount++ == 0)
							say_warn ("%s: %s limit of workers exceeded (%d)", __func__,
									  _self->m_name, _self->m_wlimit);
						stat_sum_static (g_statbase, NET_WORKER_STARVATION, 1);

						//
						// Соединения, которым не хватило обработчиков нет смысла
						// пытаться снова запустить в обработку или поместить в
						// очередь процессинга в текущем цикле, поэтому помещаем
						// их в очередь отложенных, которая будет присоединена к
						// очереди процессинга после завершения данного цикла.
						// Так хотя бы не будем крутить их совсем в холостую, а
						// дадим один цикл поработать исполнителям, может какой
						// и освободится
						//
						TAILQ_INSERT_TAIL (&delayed, io, link_process);

						//
						// Прерываем цикл обработок для этого соединения
						//
						f = 0;
					}
					else
					{
						//
						// Если протокол обмена данными с клиентом предполагает
						// обмен сообщениями, то здесь постпроцессор обязан сразу
						// убрать первое сообщение из входного буфера чтобы можно
						// было продолжить процессинг соединения
						//
						// Если протокол предполагает поток данных, то постпроцессор
						// должен приостановить приём данных от клиента на всё время
						// обработки, чтобы гарантировать конечное время обработки и
						// освобождение исполнителя
						//
						fiber_resume (w, (net_io*)io);
					}
				}
				else
				{
					say_error ("%s: %s preprocess return NET_SERVICE_POSTPROCESS but no "
							   "workers allowed (%d), connection to %s will be closed",
							   __func__, _self->m_name, _self->m_wlimit, net_io_peer (io));
					//
					// Закрываем соединение
					//
					[io close];
					//
					// ... и прерываем обработку сообщений для него
					//
					f = 0;
				}
			}
		}
		while ((f&NET_SERVICE_PROCESS_AGAIN) && (--alimit > 0));

		//
		// Добавляем в расписание отправку накопленных данных
		//
		// Схема с принудительной отправкой данных оказалась заметно быстрее
		// схемы с отправкой по готовности сокета
		//
		net_service_influ (_self, io);

		//
		// Если препроцессор всё ещё просит дополнительной обработки для
		// соединения то переставляем его в конец очереди, обработаем в
		// одном из следующих циклов
		//
		if (f&NET_SERVICE_PROCESS_AGAIN)
			net_service_inpro (_self, io);

		//
		// Проверяем входной буфер и если он полностью опустошён то сбрасываем
		// его чтобы быстрее отвязать пул памяти и освободить его
		//
		if (tbuf_len (net_io_rbuf (io)) == 0)
			net_rbuf_reset (net_io_rbuf (io));
	}

	//
	// Снова помещаем отложенные соединения в очередь для обработки
	// в следующем цикле
	//
	TAILQ_CONCAT (&_self->m_process, &delayed, link_process);

	//
	// Отключаем процессинг в idle-фазе обработки событий если все соединения
	// из очереди были обработаны или не хватает свободных обработчиков
	//
	// При нехватке обработчиков таким образом даём им больше времени для
	// завершения работы. Если обработчиков не хватает крутить здесь пустые
	// циклы нет никакого смысла, лучше просто немного подождать. Заодно это
	// немного притормозит клиентов, чтобы они не забивали octopus запросами
	//
	if (TAILQ_EMPTY (&_self->m_process) || (wcount > 0))
		ev_idle_stop (&_self->m_process_ev1);
}

/**
 * @brief Процессинг очереди соединений в prepare-фазе
 */
static void
net_service_process0 (ev_prepare* _ev, int _events _unused_)
{
	net_service_process (container_of (_ev, net_service, m_process_ev0));
}

/**
 * @brief Процессинг очереди соединений в idle-фазе
 */
static void
net_service_process1 (ev_idle* _ev, int _events _unused_)
{
	net_service_process (container_of (_ev, net_service, m_process_ev1));
}

/**
 * @brief Отправка данных клиентам
 */
static void
net_service_flush (net_service* _self)
{
	assert (_self);

	int plimit = cfg.input_process_limit;
	while (!TAILQ_EMPTY (&_self->m_flush) && (plimit-- > 0))
	{
		net_ingress* io = TAILQ_FIRST (&_self->m_flush);
		net_service_deflu (_self, io);
		net_io_flush (io);
	}

	//
	// Отключаем отправку данных в idle-фазе обработки событий
	// если вся очередь была полностью отправлена
	//
	if (TAILQ_EMPTY (&_self->m_flush))
		ev_idle_stop (&_self->m_flush_ev1);
}

/**
 * @brief Отправка данных клиентам из prepare-фазы
 */
static void
net_service_flush0 (ev_prepare* _ev, int _events _unused_)
{
	net_service_flush (container_of (_ev, net_service, m_flush_ev0));
}

/**
 * @brief Отправка данных клиентам из idle-фазы
 */
static void
net_service_flush1 (ev_idle* _ev, int _events _unused_)
{
	net_service_flush (container_of (_ev, net_service, m_flush_ev1));
}

/**
 * @brief Приём входящего соединения к сервису
 */
static void
net_service_accept (int _fd, void* _data)
{
	assert (_data);

	net_service* self = _data;
	[self accept_with_fd:_fd];
}

-(id)
init_with_addr:(const char*)_addr clients:(int)_climit workers:(int)_wlimit
{
	assert (_addr);

	[super init];

	//
	// Запоминаем собственный адрес
	//
	if (_addr)
	{
		struct sockaddr_storage addr;
		if (atosaddr (_addr, (struct sockaddr*)&addr) == 0)
		{
			if (addr.ss_family == AF_INET)
				memcpy (&m_addr, (struct sockaddr_in*)&addr, sizeof (m_addr));
		}
	}

	//
	// Устанавливаем лимиты
	//
	m_climit = _climit;
	m_wlimit = _wlimit;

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
	// Настраиваем процессинг очереди соединений
	//
	TAILQ_INIT (&m_process);
	ev_idle_init (&m_process_ev1, net_service_process1);
	ev_prepare_init (&m_process_ev0, net_service_process0);
	ev_prepare_start (&m_process_ev0);

	//
	// Настраиваем отправку данных клиентам
	//
	// Установка приоритета для prepare гарантирует, что данные будут отправлены
	// после препроцессинга в том же цикле обработки событий
	//
	TAILQ_INIT (&m_flush);
	ev_idle_init (&m_flush_ev1, net_service_flush1);
	ev_set_priority (&m_flush_ev1, EV_MINPRI);
	ev_prepare_init (&m_flush_ev0, net_service_flush0);
	ev_set_priority (&m_flush_ev0, EV_MINPRI);
	ev_prepare_start (&m_flush_ev0);

	//
	// Запускаем биндинг к заданному адресу и приём входящих соединений
	//
	m_acceptor = fiber_create (m_name_acceptor, tcp_acceptor, _addr,
								net_service_accept, self);
	if (!m_acceptor)
		say_error ("%s: can't start acceptor %s", __func__, m_name_acceptor);
	else
		m_is_run = true;

	if (m_addr.sin_family == AF_INET)
		LIST_INSERT_HEAD (&g_net_service_list, self, m_link);
	return self;
}

-(id)
free
{
	net_service_stop (self);

	free (m_name);
	free (m_name_acceptor);
	free (m_name_worker);

	if (m_addr.sin_family == AF_INET)
		LIST_REMOVE (self, m_link);

	return [super free];
}

-(net_io*)
accept_with_fd:(int)_fd
{
	assert (_fd >= 0);

	if ((m_climit > 0) && (m_climit <= m_ccount))
	{
		say_warn ("%s: clients limit %d exceeded", __func__, m_climit);
		close (_fd);
		return NULL;
	}

	return [[net_ingress alloc] init_with_fd:_fd service:self];
}

-(net_io*)
accept_with_io:(net_io*)_io
{
	assert (_io);

	if ((m_climit > 0) && (m_climit <= m_ccount))
		say_warn ("%s: clients limit %d exceeded (accept anyway)", __func__, m_climit);

	return [[net_ingress alloc] init_with_io:_io service:self];
}

void
net_service_set (net_service* _s, net_service_preprocess* _pre, net_service_postprocess* _post)
{
	assert (_s);

	_s->m_preprocess  = _pre;
	_s->m_postprocess = _post;
}

bool
net_service_is_run (net_service* _s)
{
	return _s && _s->m_is_run;
}

const struct sockaddr_in*
net_service_addr (net_service* _s)
{
	assert (_s);

	return &_s->m_addr;
}

const char*
net_service_name (net_service* _s)
{
	assert (_s);

	return _s->m_name;
}

int
net_service_clients (net_service* _s)
{
	assert (_s);

	return _s->m_ccount;
}

void*
net_service_state_get (net_service* _s)
{
	assert (_s);

	return _s->m_state;
}

void
net_service_state_set (net_service* _s, void* _state, void (*_releaser) (void*))
{
	assert (_s);

	if (_s->m_state)
	{
		if (_s->m_state_releaser)
			_s->m_state_releaser (_s->m_state);

		_s->m_state          = NULL;
		_s->m_state_releaser = NULL;
	}

	if (_state)
	{
		_s->m_state          = _state;
		_s->m_state_releaser = _releaser;
	}
}

void
net_service_info (struct tbuf* _out, net_service* _s)
{
	assert (_out);
	assert (_s);

	tbuf_printf (_out, "%s:" CRLF, _s->m_name);
	tbuf_printf (_out, "  state: %s" CRLF, net_service_is_run (_s) ? "run" : "stop");

	struct net_ingress* c;
	LIST_FOREACH (c, &_s->m_clients, link_client)
	{
		int state = net_io_state (c);

		tbuf_printf (_out, "  - peer: %s" CRLF, net_io_peer (c));
		tbuf_printf (_out, "    fd: %i" CRLF, net_io_getfd (c));
		tbuf_printf (_out, "    state:%s%s%s" CRLF,
						(state ? " " : ""),
						((state&EV_READ) ? "in" : ""),
						((state&EV_WRITE) ? "out" : ""));
		tbuf_printf (_out, "    rbuf: %i" CRLF, tbuf_len (net_io_rbuf (c)));
		tbuf_printf (_out, "    pending_bytes: %d" CRLF, net_io_wbuf (c)->bytes);
	}
}

void
net_service_info_all (struct tbuf* _out)
{
	assert (_out);

	net_service* s;
	LIST_FOREACH (s, &g_net_service_list, m_link)
		net_service_info (_out, s);
}

void
net_service_stop (net_service* _self)
{
	assert (_self);

	if (_self->m_is_run)
		say_info ("%s: stop %s", __func__, _self->m_name);

	//
	// Останавливаем отправку данных
	//
	ev_prepare_stop (&_self->m_flush_ev0);
	ev_idle_stop    (&_self->m_flush_ev1);

	//
	// Останавливаем процессинг соединений
	//
	ev_prepare_stop (&_self->m_process_ev0);
	ev_idle_stop    (&_self->m_process_ev1);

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
	// Чистим список соединений с клиентами. Они должны сами среагировать
	// на отключение от сервиса завершением обработки данных от клиентов
	//
	while (!LIST_EMPTY (&_self->m_clients))
	{
		net_ingress* in = LIST_FIRST (&_self->m_clients);
		net_service_deflu  (_self, in);
		net_service_depro  (_self, in);
		net_service_detach (_self, in);
	}

	//
	// Отключаем состояние. После остановки сервиса его нужно привязывать
	// заново
	//
	net_service_state_set (_self, NULL, NULL);

	//
	// Устанавливаем признак остановки сервиса для тех исполнителей,
	// которые находятся в работе. Они завершатся сами по завершении
	// выполнения работы для клиентов
	//
	_self->m_is_run = false;
}

net_service*
net_service_find (const struct sockaddr_in* _addr)
{
	assert (_addr);

	net_service* s;
	LIST_FOREACH (s, &g_net_service_list, m_link)
	{
		if (memcmp (net_service_addr (s), _addr, sizeof (*_addr)) == 0)
			return s;
	}

	return nil;
}
@end

static void
net_service_module_init (void)
{
	g_statbase = stat_register_any ("stat", net_service_stat, NULL,
									g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend[] = {"net/buf", NULL};
static struct tnt_module g_net_service_module =
{
	.name   = "net/service",
	.depend = g_module_depend,
	.init   = net_service_module_init,
};

register_module (g_net_service_module)
register_source ()
