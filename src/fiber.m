/**
 * @file
 * @brief Управление нитями (сопроцедурами)
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <palloc.h>
#import <salloc.h>
#import <say.h>
#import <octopus.h>
#import <octopus_ev.h>
#import <tbuf.h>
#import <stat.h>
#import <pickle.h>
#import <assoc.h>
#import <net.h>
#import <objc.h>

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#include <third_party/queue.h>

#include <fiber.h>
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <sys/types.h>
#include <sys/ioctl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <sysexits.h>

/**
 * @brief Односвязный список нитей
 */
SLIST_HEAD(SFiber, Fiber);

/**
 * @brief Структура для связывания нитей в список ожидания
 */
typedef struct fiber_consumer
{
	/**
	 * @brief Поле для связывания нитей в очередь
	 */
	TAILQ_ENTRY(fiber_consumer) link;

	/**
	 * @brief Нить, ожидающая сообщения
	 */
	struct Fiber* fiber;
} fiber_cosumer;

/**
 * @brief Полный список нитей, запущенных в рамках потока
 */
static struct SFiber g_fibers = SLIST_HEAD_INITIALIZER (g_fibers);
static size_t g_fibers_count  = 0;

/**
 * @brief Список свободных для использования нитей
 *
 * @todo Даже неиспользуемые нити занимают память под стек, поэтому стоит,
 *       наверное, периодически чистить данный список при превышении ими
 *       некоторого количества. Это нельзя делать из самих этих нитей, а
 *       только извне, например из функции, запускаемой по таймеру.
 */
static struct SFiber g_fibers_zombie = SLIST_HEAD_INITIALIZER (g_fibers_zombie);
static size_t g_fibers_zombie_count  = 0;

struct Fiber* sched = nil;
struct Fiber* fiber = nil;

static uint32_t g_last_used_fid;

/**
 * @brief Идентификаторы нитей
 *
 * Используется при назначении нити идентификатора для гарантии его
 * уникальности.
 */
static struct mh_u32_t* g_fibers_registry = NULL;

/**
 * @brief Очередь на асинхронную передачу управления
 */
TAILQ_HEAD(, Fiber) g_wake_list = TAILQ_HEAD_INITIALIZER (g_wake_list);
static size_t g_wake_list_count = 0;

/**
 * @name Запуск процедуры доставки сигналов
 *
 * Используется комбинация из двух событий чтобы гарантировать максимально
 * быстрый процессинг очереди сигналов вне зависимости от наличия других
 * событий в очереди обработки событий libev.
 *
 * Любое активное idle событие гарантирует, что не будет задержки на ожидании
 * событий ввода/вывода, а prepare событие гарантирует, что процедура доставки
 * сигналов будет запущена вне зависимости от того есть события в очереди libev
 * или нет (запуск процедуры, висящей на idle, будет отложен до следующего цикла
 * обработки событий если в очереди будут и другие события с тем же приоритетом,
 * таким образом idle события запускаются только в холостом цикле соответствующего
 * приоритета).
 *
 * То есть включая/отключая idle событие можно включать/отключать задержку на
 * ожидание событий ввода/вывода и максимизировать производительность программы.
 * Неудобством является то, что такую пару событий приходится делать на каждую
 * процедуру, для которой требуется такое управление. Зато не надо вмешиваться
 * в код libev и есть надежда, что это будет работать и на следующих версиях
 * libev. prepare событие при этом можно держать включённым постоянно так как
 * его активность на вычисление задержки не влияет и если оно быстро отсекает
 * пустые циклы, то можно его держать включённым постоянно.
 *
 * Надо учитывать, что если в цикле есть события ожидания готовности сокетов
 * для ввода/вывода и они готовы то запускать дополнительный idle-ускоритель
 * не нужно, функция ожидания готовности сокетов и так максимально быстро
 * вернёт управление и никакой задержки на самом деле не будет. Так что
 * вариантом ускорения обработки является так же реакция на готовность
 * сокета для записи данных.
 *
 * Такие сложности скорее всего вызваны тем, что разработчики libev вынуждены
 * искать компромисс между максимально быстрой обработкой событий, минимальной
 * холостой нагрузкой на систему и простотой использования. В итоге в libev
 * нет возможности динамически управлять нужно ли на следующем цикле ждать
 * какое-то время для сбора событий ввода/вывода или нужно максимально быстро
 * начинать очередной цикл обработки событий. Задержка на время сбора событий
 * ввода/вывода вычисляется независимо от внешнего кода и единственным способом
 * как-то её отключить является активизация idle-события с последующей его
 * деактивизацией как раз чтобы не жечь циклы в холостую.
 */
/** @{*/
static ev_prepare g_wake_up0;
static ev_idle    g_wake_up1;
/** @}*/

/**
 * @brief Периодическая чистка "зомби" нитей
 */
static ev_timer g_zombie_cleanup;

/**
 * @brief Сообщение для контроля запуска нитей только через fiber_create
 *
 * Используем для того, чтобы гарантировать, что запустить новую нить может
 * только fiber_create, а не "левые" сообщения. Нам здесь важен только
 * уникальный адрес, конкретное содержание текста не существенно.
 */
static const char* g_fiber_create_msg = "fiber create dummy msg";

/**
 * @brief Специальное значение переменной wake, чтобы точно отличать когда
 *        данная переменная установлена извне
 *
 * Нам здесь важен только уникальный адрес, конкретное содержание текста
 * не существенно.
 */
static const char* g_fiber_wake_nil = "fiber->wake is nil";

/**
 * @brief Сообщение для контроля разблокировки только через *unlock
 *
 * Используем для того, чтобы отличать, когда нить разблокировала функция
 * rwbroadcast, а когда какие-то другие события. Нам здесь важен только
 * уникальный адрес, конкретное содержание текста не существенно.
 */
static const char* g_rwlock_sgn = "rwlock dummy msg";

/**
 * @brief slab-кэш для распределения объектов autorelease_chain
 */
static struct slab_cache g_autorelease_cache;

#ifdef FIBER_EV_DEBUG
void
fiber_ev_cb (const char* _p, Fiber* _to, void* _arg)
{
	const char* to = (_to && _to->name) ? _to->name : "NULL";

	say_debug ("%s >>= %s (%p)", _p, to, _arg);
}
#endif

bool
fiber_is_sched ()
{
	return fiber == sched;
}

struct Fiber*
fiber_winsert (WorkerList* _workers, struct Fiber* _f)
{
	assert (_workers);
	assert (_f && !fiber_is_zombie (_f));
	assert (!_f->link_worker.sle_next);

	SLIST_INSERT_HEAD (_workers, _f, link_worker);
	return _f;
}

struct Fiber*
fiber_wremove (WorkerList* _workers, struct Fiber* _f)
{
	assert (_workers);
	assert (_f && !fiber_is_zombie (_f));

	SLIST_REMOVE (_workers, _f, Fiber, link_worker);
	bzero (&_f->link_worker, sizeof (_f->link_worker));
	return _f;
}

void
fiber_resume (struct Fiber* _f, void* _w)
{
	assert (_f && (!(_f->flags&FIBER_FLAGS_CRITICAL) || (_f->flags&FIBER_FLAGS_WAKEUP_FORCE)));
	assert (_f != sched);
	assert (_f != fiber);
	assert (!_f->caller);

	Fiber* caller = fiber;
	fiber         = _f;
	fiber->caller = caller;
	fiber->coro.w = _w;

	oc_coro_transfer (&caller->coro.ctx, &fiber->coro.ctx);
}

void*
fiber_yield (void)
{
	assert (fiber != sched);
	assert (fiber->caller);
	assert (!fiber_is_zombie (fiber->caller));

	//
	// Возвращаем обратно управление нити, которая нам передала управление
	//
	Fiber* callee = fiber;
	fiber = callee->caller;
	callee->caller = NULL;

	oc_coro_transfer (&callee->coro.ctx, &fiber->coro.ctx);
	return fiber->coro.w;
}

bool
fiber_yielded (struct Fiber* _f)
{
	assert (_f && !fiber_is_zombie (_f));

	return (_f != sched) && (_f != fiber) && !_f->caller;
}

void
fiber_cancel (struct Fiber* _f)
{
	assert (_f && !fiber_is_cancelled (_f));
	assert (_f != sched);

	//
	// Устанавливаем признак завершения нити
	//
	fiber_flags_add (_f, FIBER_FLAGS_IS_CANCELLED);

	//
	// Если нить не находится в цепочке передачи управления, то передаём
	// ей управление, чтобы она максимально быстро могла отреагировать на
	// запрос о её завершении. В качестве параметра передаём NULL
	//
	bool can_be_resumed = fiber_yielded (_f) && !(_f->flags&FIBER_FLAGS_CRITICAL);
	if (can_be_resumed)
		fiber_resume (_f, NULL);

	//
	// Проверяем, что нить, которой синхронно передали управление,
	// в итоге завершилась (гарантируем правильность обработки
	// признака завершения нити в точке вызова)
	//
	assert (!can_be_resumed || fiber_is_zombie (_f));
}

bool
fiber_is_cancelled (struct Fiber* _f)
{
	assert (_f);

	return !!(_f->flags&FIBER_FLAGS_IS_CANCELLED);
}

bool
fiber_is_zombie (struct Fiber* _f)
{
	assert (_f);

	//
	// Признаком "зомби" является нулевое значение идентификатора нити.
	// "Зомби" нить не может иметь рабочей функции или должна являться
	// нитью диспетчером событий
	//
	bool is_zombie = (_f->fid == 0);
	assert ((is_zombie && ((_f != sched) || !_f->f)) || !is_zombie);

	return is_zombie;
}

/**
 * @brief Доставка сигналов
 *
 * Гарантируется, что сигналы будут доставляться в том же порядке, что и были
 * помещены в эту очередь.
 *
 * Сигналы всегда доставляются даже нитям, для которых был установлен флаг
 * CANCELLED. Таким образом даём возможность устанавливать флаг CANCELLED для
 * нитей, ожидающих блокировки и при этом позволяем доставлять им сигналы иначе
 * они никогда не будут сняты с блокировки.
 */
static void
fiber_wakeup (void)
{
	//
	// Данная функция может вызываться только из нити --- диспетчера событий
	//
	assert (fiber == sched);

	//
	// Подчитываем число нитей с флагом CRITICAL и без флага WAKEUP_FORCE
	//
	size_t critical_no_force = 0;

	//
	// Начинаем очередной цикл обработки очереди доставки сигналов
	//
	if (!TAILQ_EMPTY (&g_wake_list))
	{
		//
		// Помещаем нить --- диспетчер событий в конец очереди. Так как она
		// не может появиться в этой очереди сама, то будет служить маркером
		// завершения одной итерации. Поскольку нить, которой был доставлен
		// сигнал, может при его обработке отправить себе новый сигнал без
		// такого маркера мы не сможем понять закончили ли мы один проход
		// по очереди или нет
		//
		assert (!fiber_is_waked (sched));
		TAILQ_INSERT_TAIL (&g_wake_list, sched, link_wake);

		//
		// Пока не будет обработана вся очередь до маркера
		//
		for (;;)
		{
			//
			// Первая нить из списка ожидающих получения управления
			//
			Fiber* f = TAILQ_FIRST (&g_wake_list);
			assert (f && ((f == sched) || fiber_yielded (f)));
			assert (!fiber_is_zombie (f));

			//
			// Удаляем её из списка ожидающих
			//
			TAILQ_REMOVE (&g_wake_list, f, link_wake);
			bzero (&f->link_wake, sizeof (f->link_wake));

			//
			// Если мы дошли до маркера, то прерываем итерацию обработки
			// очереди (сам маркер уже из очереди удалён)
			//
			if (f == sched)
				break;

			//
			// Уменьшаем число нитей в очереди после проверки на маркер,
			// так как при помещении маркера в очередь число нитей в
			// очереди не увеличивалось
			//
			--g_wake_list_count;

			//
			// Агрумент для передачи нити должен быть установлен в отличное
			// от g_fiber_wake_nil значение
			//
			assert (f->wake != g_fiber_wake_nil);

			//
			// В реакции на асинхронную передачу управления могут вызваться
			// функции, которые ожидают, что данная нить уже не находится в
			// этой очереди. Поэтому до передачи управления очищаем данную
			// переменную предварительно запомнив аргумент для передачи
			//
			void* v = f->wake;
			f->wake = (void*)g_fiber_wake_nil;

			//
			// Передаём управление нити с заданным сообщением если не установлен
			// флаг CRITICAL или установлен флаг WAKEUP_FORCE
			//
			u32 flags = fiber_flags (f);
			if ((flags&FIBER_FLAGS_WAKEUP_FORCE) || !(flags&FIBER_FLAGS_CRITICAL))
			{
				fiber_resume (f, v);
			}
			//
			// Иначе перемещаем нить в конец очереди передачи сигналов,
			// передадим его позже, когда у нити будет снят флаг CRITICAL
			//
			else
			{
				++critical_no_force;
				fiber_wake (f, v);
			}
		}
	}

	//
	// Если сигналов в очереди больше нет или остались только нити с флагом
	// CRITICAL и без флага WAKEUP_FORCE, то выключаем idle-фазу доставки
	// чтобы не нарезать циклы в холостую и подождать либо новых сигналов
	// либо снятия флага CRITICAL у нитей
	//
	if (TAILQ_EMPTY (&g_wake_list) || (g_wake_list_count == critical_no_force))
		ev_idle_stop (&g_wake_up1);
}

bool
fiber_wake (struct Fiber* _f, void* _arg)
{
	assert (_f && !fiber_is_zombie (_f) && (!fiber_is_cancelled (_f) || (fiber_flags (_f)&FIBER_FLAGS_WAKEUP_FORCE)));
	assert (_f != sched);

	//
	// Если нить уже находится в очереди на доставку сигнала
	//
	if (fiber_is_waked (_f))
	{
		//
		// Если установлен флаг принудительной доставки сигнала, то сообщаем
		// в лог о перезаписи сигнала и доставляем его
		//
		if (fiber_flags (_f)&FIBER_FLAGS_WAKEUP_FORCE)
		{
			say_warn ("%s: fiber '%s' flags %"PRIu32" in wake queue allready, rewrite",
					  __func__, _f->name, _f->flags);
		}
		//
		// Иначе сигнал игнорируем, только выводим предупреждение для анализа
		//
		else
		{
			say_warn ("%s: fiber '%s' flags %"PRIu32" in wake queue allready, ignored",
					   __func__, _f->name, _f->flags);
			return false;
		}
	}

	//
	// Устанавливаем заданный сигнал для доставки
	//
	_f->wake = _arg;

	//
	// Помещаем нить в очередь на доставку сигнала если она ещё там не
	// находится
	//
	if (!fiber_is_waked (_f))
	{
		TAILQ_INSERT_TAIL (&g_wake_list, _f, link_wake);
		++g_wake_list_count;

		//
		// Ускоряем доставку сигналов
		//
		u32 f = fiber_flags (_f);
		if (!(f&FIBER_FLAGS_CRITICAL) || (f&FIBER_FLAGS_WAKEUP_FORCE))
			ev_idle_start (&g_wake_up1);
	}

	return true;
}

bool
fiber_is_waked (struct Fiber* _f)
{
	assert (_f);

	return !!_f->link_wake.tqe_prev;
}

bool
fiber_wake_cancel (struct Fiber* _f)
{
	assert (_f != sched);
	assert (_f && !fiber_is_zombie (_f));

	//
	// Здесь может быть как установлено значение для передачи в нить, так
	// и сброшено, поэтому просто всегда переустанавливаем на nil
	//
	_f->wake = (void*)g_fiber_wake_nil;

	//
	// Если заданная нить не находится в списке ожидающих асинхронной
	// передачи управления, то ничего не делаем
	//
	if (!fiber_is_waked (_f))
		return false;

	//
	// Иначе нить ожидает асинхронной передачи управления через очередь
	// fiber_wake, удаляем её оттуда
	//
	TAILQ_REMOVE (&g_wake_list, _f, link_wake);
	bzero (&_f->link_wake, sizeof (_f->link_wake));
	--g_wake_list_count;

	//
	// Если это был последняя нить в очереди, то отключаем быстрый
	// перезапуск
	//
	if (TAILQ_EMPTY (&g_wake_list))
		ev_idle_stop (&g_wake_up1);

	return true;
}

int
fiber_sleep (double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));

	ev_timer timeout = { .coro = 1 };
	ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
	if (_timeout > 0.0)
		ev_timer_start (&timeout);

	void* w = fiber_yield ();

	fiber_wake_cancel (fiber);
	ev_timer_stop (&timeout);

	if (!w)
		return -1;
	if (w == &timeout)
		return 0;

	//
	// Если передано значение, то возвращаем дополнительные флаги. При
	// этом переданное значение (w) игнорируем. Если никакие флаги не
	// выставлены, то результат эквивалентен выходу по таймауту
	//
	if (fiber->flags&FIBER_FLAGS_VALUE)
		return (int)(fiber->flags&(~FIBER_FLAGS_SYSALL));

	//
	// В остальных случаях выбрасываем исключение
	//
	@throw (id)w;
}

int
fiber_idle ()
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));

	//
	// Используем комбинацию из двух событий для того, чтобы после очередного
	// цикла обработки событий возврат из fiber_idle гарантировано выполнялся
	// вне зависимости от наличия других событий в очереди
	//
	ev_check idle0 = { .coro = 1 };
	ev_check_init (&idle0, (void*)fiber);
	ev_check_start (&idle0);

	ev_idle idle1 = { .coro = 1 };
	ev_idle_init (&idle1, (void*)fiber);
	ev_idle_start (&idle1);

	void* w = fiber_yield ();

	ev_idle_stop (&idle1);
	ev_check_stop (&idle0);

	//
	// На случай, если данной нити передали управление через fiber_wake,
	// но до реального запуска сработал ещё и check
	//
	fiber_wake_cancel (fiber);

	//
	// Если пришёл сигнал о прерывании нити, то сразу завершаем ожидание
	//
	if (!w)
		return -1;
	//
	// Если пришло неизвестное событие. Так то здесь всегда срабатывает
	// idle0, однако для общности проверяем оба события
	//
	if ((w != &idle0) && (w != &idle1))
	{
		//
		// Если передано значение, то возвращаем дополнительные флаги. При
		// этом переданное значение (w) игнорируем
		//
		if (fiber->flags&FIBER_FLAGS_VALUE)
			return (int)(fiber->flags&(~FIBER_FLAGS_SYSALL));

		//
		// Иначе выбрасываем исключение
		//
		@throw (id)w;
	}

	//
	// Сработало одно из idle* событий
	//
	return 0;
}

int
fiber_io_ready (int _fd, int _events, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);
	assert (_events != 0);

	ev_io io = { .coro = 1 };
	ev_io_init (&io, (void*)fiber, _fd, _events);
	ev_io_start (&io);

	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
	if (_timeout > 0.0)
		ev_timer_start (&timeout);

	void* w = fiber_yield ();

	fiber_wake_cancel (fiber);
	ev_timer_stop (&timeout);
	ev_io_stop (&io);

	if (!w)
		return -1;
	if (w == &timeout)
		return 0;
	if (w == &io)
		return io.cb_revents;

	@throw (id)w;
}

int
fiber_connect (const struct sockaddr_in* _addr, double _timeout)
{
	assert (_addr);

	//
	// Запускаем соединение с адресом
	//
	int fd = preconnect (_addr);
	if (fd < 0)
		return -3;

	//
	// Установку соединения (или ошибку) определяем по готовности
	// сокета к записи
	//
	@try
	{
		switch (fiber_io_ready (fd, EV_WRITE, _timeout))
		{
			case 0:
				close (fd);
				return -1;

			case -1:
				close (fd);
				return -2;
		}
	}
	@catch (...)
	{
		close (fd);
		@throw;
	}

	//
	// Финализируем соединение с адресом
	//
	fd = postconnect (_addr, fd);
	if (fd < 0)
		return -3;

	//
	// Всё хорошо, возвращаем сокет готовый для работы
	//
	return fd;
}

int
fiber_wait4child (pid_t _pid)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));

	ev_child child = { .coro = 1 };
	ev_child_init  (&child, (void*)fiber, _pid, 0);
	ev_child_start (&child);

	void* w = fiber_yield ();

	fiber_wake_cancel (fiber);
	ev_child_stop (&child);

	if (w != &child)
		@throw (id)w;

	return WEXITSTATUS (child.rstatus);
}

/**
 * @brief Зарегистрировать активную нить
 */
static void
register_fid (struct Fiber* _fiber)
{
	mh_u32_put (g_fibers_registry, _fiber->fid, _fiber, NULL);
}

/**
 * @brief Отменить регистрацию активной нити
 */
static void
unregister_fid (struct Fiber* _fiber)
{
	mh_u32_remove (g_fibers_registry, _fiber->fid, NULL);
}

/**
 * @brief Освободить объекты в заданном блоке до заданной позиции включительно
 */
static void
fiber_autorelease_chain_to (struct fiber_autorelease_chain* _c, u32 _pos)
{
	assert (_c);
	assert (_c->cnt <= nelem (_c->closures));
	assert (_c->cnt >= _pos);

	while (_c->cnt > _pos)
	{
		@try
		{
			struct fiber_autorelease_closure* c = &_c->closures[--_c->cnt];

			assert (c->releaser && c->o);
			c->releaser (c->o);
			c->releaser = c->o = NULL;
		}
		@catch (Error* e)
		{
			panic_exc_fmt (e, "%s: exception '%s' during autorelease", __func__, [e reason]);
		}
		@catch (...)
		{
			panic ("%s: unknown exception during autorelease", __func__);
		}
	}
}

/**
 * @brief Точка на стеке объектов для автоосвобождения
 *
 * Данная возможность осталась от предыдущей реализации. Идея интересная и
 * реализация отлаженная, поэтому удалять и менять не стал. Однако убрал из
 * публичной части, так как сейчас освобождение всего стека объектов стало
 * частью сборки мусора и никаких частичных освобождений не предусмотрено.
 */
struct fiber_autorelease_pool
{
	struct fiber_autorelease_chain* chain;
	u32 pos;
};

/**
 * @brief Выполнить освобождение объектов из списка автоосвобождения нити до
 *        заданной точки
 */
static void
fiber_autorelease_for (struct Fiber* _f, struct fiber_autorelease_pool* _pool)
{
	assert (_f);
	assert (_pool);

	//
	// Сначала полностью освобождаем все блоки, которые были созданы после
	// заданной точки
	//
	for (struct fiber_autorelease_chain* c = _f->autorelease.current; c != _pool->chain; c = _f->autorelease.current)
	{
		//
		// Здесь проверяем, что мы не упёрлись в начало списка блоков так и
		// не найдя заданной в @a _pool отметки. Это значит, что отметка была
		// сделана не для заданной нити
		//
		// Для того, чтобы эта проверка гарантировала, что отметка @a _pool
		// задана для данной нити нужно, чтобы autorelease.top.prev указывала
		// на autorelease.top (см. fiber::init)
		//
		assert (c != &_f->autorelease.top);

		//
		// Исключаем блок из списка блоков нити
		//
		_f->autorelease.current = c->prev;

		//
		// Освобождаем все объекты из блока
		//
		fiber_autorelease_chain_to (c, 0);

		//
		// Удаляем сам блок
		//
		slab_cache_free (&g_autorelease_cache, c);
	}

	//
	// Освобождаем объекты в текущем блоке нити, которые были созданы после
	// заданной точки в нём
	//
	fiber_autorelease_chain_to (_f->autorelease.current, _pool->pos);
}

/**
 * @brief Полностью очистить стек объектов для заданной нити
 */
static void
fiber_autorelease_top (struct Fiber* _f)
{
	assert (_f);

	struct fiber_autorelease_pool top = {.chain = &_f->autorelease.top, .pos = 0};
	fiber_autorelease_for (_f, &top);
}

/**
 * @brief Перевести нить в режим "зомби"
 */
static void
fiber_zombificate (struct Fiber* _f)
{
	assert (_f != sched);
	assert (_f && !fiber_is_zombie (_f));
	assert (_f->pool);

	//
	// Убираем нить из списка ожидания асинхронной передачи упавления
	//
	// Убрать себя из списка ожидания разблокировки не получится, так как
	// неизвестна блокировка, которую ожидает данная нить :-(. Так что это
	// остаётся на совести программиста
	//
	// Проверять, что нить там не находится не имеет смысла, так как при
	// прерывании нитей в функции fiber_cleanup_all могут прерываться и
	// нити ожидающие разблокировки и это нормально
	//
	fiber_wake_cancel (_f);

	//
	// Полностью чистим объекты из списка автоосвобождения
	//
	fiber_autorelease_top (_f);

	//
	// Чистим и отключаем пул памяти. Если данный пул был присоединён только
	// к нити, то вся память будет освобождена
	//
	palloc_gc (_f->pool);
	palloc_pool_ref_release (_f->pool);
	_f->pool = NULL;

	//
	// Отмечаем нить как зомби
	//
	_f->name = "zombi";

	//
	// Сбрасываем флаги
	//
	_f->flags = 0;

	//
	// Освобождаем идентификатор и устанавливаем признак "зомби"
	//
	unregister_fid (_f);
	_f->fid = 0;
	_f->f   = NULL;

	//
	// Помещаем нить в список "зомби"
	//
	assert (!_f->link_zombie.sle_next);
	SLIST_INSERT_HEAD (&g_fibers_zombie, _f, link_zombie);
	++g_fibers_zombie_count;
}

/**
 * @brief Очистить список "зомби" нитей на @a _blimit нитей, оставив не более
 *        @a _limit
 *
 * Все "зомби" нити находятся в состоянии yield в функции fiber_loop. При этом
 * кроме указателя на текущее положение PC, регистров, сохранённых на стеке и
 * самого стека больше ничего кроме самого объекта нити у неё нет. Поэтому
 * достаточно удалить объект вместе со стеком чтобы полностью очистить все
 * ресурсы, связанные с нитью "остановив" её.
 *
 * На случай если "зомби" нитей очень много даём возможность ограничить количество
 * нитей, удаляемых за один шаг.
 */
static void
fiber_zombie_purge (size_t _limit, size_t _batch)
{
	for (size_t c = 0; !SLIST_EMPTY (&g_fibers_zombie) && (_limit < g_fibers_zombie_count) && ((_batch == 0) || (c < _batch)); ++c)
	{
		//
		// Удаляем из списка "зомби" очередную нить
		//
		Fiber* zmb = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE_HEAD (&g_fibers_zombie, link_zombie);
		bzero (&zmb->link_zombie, sizeof (zmb->link_zombie));
		--g_fibers_zombie_count;

		//
		// Освобождаем все ресурсы, распределённые для нити
		//
		[zmb free];
	}
}

/**
 * @brief Запускаемая по таймеру чистка "зомби" нитей
 */
static void
fiber_zombie_cleanup ()
{
	fiber_zombie_purge (cfg.fiber_zombie_limit, 128);
}

/**
 * @brief Основная функция нити
 *
 * Данная функция не захватывает никаких ресурсов кроме размещения данных
 * на стеке нити. Соответственно при переходе нити в "зомби" состояние
 * достаточно удалить стек чтобы все ресурсы, связанные с нитью были
 * освобождены.
 */
static void
fiber_loop (Fiber* _self)
{
	for (;;)
	{
		//
		// Здесь нить не должна быть "зомби" и не должна быть нитью диспетчером
		// событий
		//
		assert (_self && (_self != sched) && (_self == fiber));
		assert (!fiber_is_zombie (_self));
		assert (_self->f);

		//
		// Запускаем заданную нить. Нить должна сама перехватывать все
		// возможные исключения. Здесь мы не можем определить фатально
		// ли исключение или нет, поэтому перехватив исключение программу
		// завершаем. Ведение журналов гарантирует, что даже упав данные
		// не потеряем
		//
		@try
		{
			_self->f (_self->ap);
		}
		@catch (Error *e)
		{
			panic_exc (e);
		}
		@catch (...)
		{
			panic ("uncaught exception in fiber %s, exiting", _self->name);
		}

		//
		// Помещаем нить в список "зомби"
		//
		fiber_zombificate (_self);
		assert (!fiber_is_waked (_self));

		//
		// Отдаём управление обратно. Продолжить выполнение данной нити может
		// только fiber_create
		//
		void* w = fiber_yield ();
		assert (w == g_fiber_create_msg);
		(void)w;
	}
}

struct Fiber*
fiber_create (const char* _name, void (*_f)(va_list va), ...)
{
	Fiber* new = NULL;
	if (!SLIST_EMPTY (&g_fibers_zombie))
	{
		new = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE_HEAD (&g_fibers_zombie, link_zombie);
		bzero (&new->link_zombie, sizeof (new->link_zombie));
		--g_fibers_zombie_count;
	}
	else
	{
		new = [[Fiber alloc] create];
	}

	//
	// Пул памяти
	//
	assert (!new->pool);
	struct palloc_config pool_cfg = { .name = (new->name = _name) };
	new->pool = palloc_pool_ref_create (pool_cfg);

	//
	// Назначаем идентификатор нити
	//
	do
	{
		//
		// Идентификаторы от 0 до 100 зарезервированы
		//
		// Проверять нужно на каждом шаге, так как число идентификаторов
		// хоть и велико, но конечно и возможен переход на 0
		//
		if (g_last_used_fid < 100)
			g_last_used_fid = 100;

		//
		// Следующий идентификатор
		//
		++g_last_used_fid;
	}
	while (fiber_byid (g_last_used_fid));
	new->fid = g_last_used_fid;
	register_fid (new);

	//
	// Переводим нить в новую "эпоху" исключая 0
	//
	while (new->epoch == 0)
		++new->epoch;

	//
	// Запускаем нить с передачей специального параметра для контроля
	//
	new->f = _f;
	va_start (new->ap, _f);
	fiber_resume (new, (void*)g_fiber_create_msg);
	va_end (new->ap);

	//
	// Если функция, переданная нити, завершилась ни разу не отдав управление
	// остановкой на yield (прямо или косвенно), то с точки зрения fiber_create
	// нить не создалась
	//
	if (fiber_is_zombie (new))
		return NULL;

	//
	// Функция, переданная нити, где-то повисла на ожидании сообщений, можно
	// использовать указатель на неё
	//
	return new;
}

void*
fiber_realloc (void* _op, size_t _ns)
{
	//
	// Задание в качестве нового размера памяти нуля означает удаление
	// имеющегося блока. Поскольку он размещён в пуле памяти нити, то
	// ничего не удаляем, а просто возвращаем NULL
	//
	if (_ns == 0)
		return NULL;

	//
	// Указатель на размер области данных для предыдущего блока памяти
	//
	size_t* op = _op ? (_op - sizeof (size_t)) : NULL;

	//
	// Новый блок памяти заданного размера вместе с местом под хранение
	// размера области данных со скопированными предыдущими данными
	//
	size_t* np = prealloc (fiber->pool, op, op ? (*op + sizeof (size_t)) : 0, _ns + sizeof (size_t));
	//
	// Сохраняем новый размер области данных в начале блока
	//
	*np = _ns;

	//
	// Возвращаем указатель на данные в новом блоке
	//
	return (void*)(np + 1);
}

//
// Регистрация объекта для его автоосвобождения
//
void*
fiber_autorelease (void* _o, fiber_release_t _f)
{
	assert (fiber && !fiber_is_zombie (fiber));
	//
	// Проверяем валидность счётчика объектов в текущем блоке
	//
	assert (fiber->autorelease.current->cnt <= nelem (fiber->autorelease.current->closures));

	//
	// Если текущий блок полностью заполнен, то создаём новый и добавляем
	// в начало списка
	//
	if (fiber->autorelease.current->cnt == nelem (fiber->autorelease.current->closures))
	{
		//
		// Получаем блок памяти из фиксированного slab-кэша
		//
		struct fiber_autorelease_chain* c = slab_cache_alloc (&g_autorelease_cache);
		//
		// ... и гарантируем его начальное состояние
		//
		bzero (c, sizeof (*c));

		//
		// Добавляем блок в список
		//
		c->prev = fiber->autorelease.current;
		fiber->autorelease.current = c;
	}

	//
	// Добавляем объект в следующую свободную позицию блока
	//
	struct fiber_autorelease_closure* c = &fiber->autorelease.current->closures[fiber->autorelease.current->cnt++];
	c->releaser = _f;
	c->o        = _o;

	return _o;
}

void
fiber_gc ()
{
	//
	// Транзакции распределяются в пуле памяти, поэтому при вызове gc
	// транзакция уже должна быть завершена. Можно транзакцию вешать на
	// autorelease с указанием функции отката, но тогда надо уметь как
	// то убирать объекты из пула авторелиза, а мы не умеем. Поэтому пока
	// assert
	//
	assert (!fiber->txn);

	fiber_autorelease_top (fiber);
	if (palloc_allocated (fiber->pool) > (size_t)((cfg.fiber_palloc_limit < 256) ? 256 : cfg.fiber_palloc_limit)*1024)
		palloc_gc (fiber->pool);
}

void
fiber_cleanup_all (bool _force)
{
	assert (!fiber_is_cancelled (fiber));

	//
	// Переводим в режим "зомби" все активные нити, кроме диспетчера и нити,
	// вызвавшей данную функцию, чтобы максимально освободить ресурсы
	//
	if (_force)
	{
		Fiber* fb;
		SLIST_FOREACH (fb, &g_fibers, link_fiber)
		{
			//
			// Нить-диспетчер не находится в общем списке нитей
			//
			assert (fb != sched);

			//
			// Не останавливаем нить, которая вызвала данную функцию
			//
			if (fb == fiber)
				continue;

			//
			// "Зомби" останавливать ещё раз не надо
			//
			if (fiber_is_zombie (fb))
				continue;

			//
			// Переводим нить в состояние "зомби"
			//
			fiber_zombificate (fb);
		}
	}

	//
	// Чистим "зомби" в зависимости от флага _force
	//
	fiber_zombie_purge (_force ? 0 : cfg.fiber_zombie_limit, 0);
}

u32
fiber_flags (struct Fiber* _f)
{
	assert (_f && !fiber_is_zombie (_f));

	return _f->flags;
}

u32
fiber_flags_add (struct Fiber* _f, u32 _flags)
{
	assert (_f && !fiber_is_zombie (_f));

	u32 of = _f->flags;
	_f->flags |= _flags;
	return of;
}

u32
fiber_flags_del (struct Fiber* _f, u32 _flags)
{
	assert (_f && !fiber_is_zombie (_f));

	u32 of = _f->flags;
	_f->flags &= ~_flags;
	return of;
}

void
fiber_info (struct tbuf* _out)
{
	assert (_out);

	tbuf_append_lit (_out, "fibers:"CRLF);

	Fiber* fb;
	SLIST_FOREACH (fb, &g_fibers, link_fiber)
	{
		if (!fiber_is_zombie (fb))
		{
			void* stack_bot = fb->coro.stack.sptr;
			void* stack_top = fb->coro.stack.sptr + fb->coro.stack.ssze;
			void* stack_cur = *fb->coro.ctx.sp;

			tbuf_printf (_out, "  - fid: %i"CRLF, fb->fid);
			tbuf_printf (_out, "    name: %s"CRLF, fb->name);
			tbuf_printf (_out, "    stack_bottom: %p"CRLF, stack_bot);
			tbuf_printf (_out, "    stack_top: %p"CRLF, stack_top);
			tbuf_printf (_out, "    stack_current: %p"CRLF, stack_cur);
		}
	}
}

ssize_t
fiber_recv (int _fd, struct tbuf* _rbuf, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);
	assert (_rbuf);

	ssize_t done = 0;
	for (;;)
	{
		//
		// Резервируем 64 Кбайт свободной памяти для приёма данных если
		// в буфере осталось меньше 8-х Кбайт
		//
		if (tbuf_free (_rbuf) < (8*1024))
			tbuf_ensure (_rbuf, 64*1024);

		//
		// Пытаемся загрузить то, что есть в ядре. Заблокирует нас здесь или
		// нет зависит от режима, в котором открыт сокет
		//
		ssize_t r = tbuf_recv (_rbuf, _fd);
		if (r <= 0)
		{
			if (r < 0)
			{
				//
				// Если системный вызов был прерван, то просто повторяем
				// попытку
				//
				if (errno == EINTR)
					continue;

				//
				// Если данных нет, то необходимо подождать дав поработать
				// другим нитям
				//
				if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
				{
					r = fiber_io_ready (_fd, EV_READ, _timeout);
					if (r <= 0)
						return r;
					continue;
				}

				say_syswarn ("%s", __func__);
			}

			//
			// Смещаем код ошибки recv на -1
			//
			return r - 1;
		}

		done += r;

		//
		// В цикле не ждём, что получили, то и пойдёт на обработку. Вызывающая
		// функция отвечает за то, чтобы данные были корректными и если нужно,
		// то была повторена попытка получения дополнительных данных
		//
		break;
	}

	//
	// Возможно буфер изначально был не пуст, поэтому возвращаем размер
	// полученных дополнительных данных
	//
	return done;
}

ssize_t
fiber_read (int _fd, void* _buf, ssize_t _size, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);
	assert (_buf && (_size > 0));

	ssize_t done = 0;
	for (;;)
	{
		ssize_t r = read (_fd, _buf + done, _size - done);
		if (r <= 0)
		{
			if (r < 0)
			{
				if (errno == EINTR)
					continue;

				if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
				{
					r = fiber_io_ready (_fd, EV_READ, _timeout);
					if (r <= 0)
						return r;
					continue;
				}

				say_syserror ("%s", __func__);
			}

			return r - 1;
		}

		done += r;
		break;
	}

	return done;
}

ssize_t
fiber_write (int _fd, const void* _buf, ssize_t _size, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);
	assert (_size > 0);

	//
	// Время, до которого данные должны быть отправлены
	//
	ev_tstamp deadline = ev_now () + _timeout;

	ssize_t done = 0;
	while (_buf && (_size > 0) && (done < _size))
	{
		ssize_t r = write (_fd, _buf + done, _size - done);
		if (r <= 0)
		{
			if (r < 0)
			{
				if (errno == EINTR)
					continue;

				if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
				{
					//
					// Вычисляем оставшееся время для отправки данных. Если времени не
					// осталось, то выходим по таймауту
					//
					ev_tstamp timeout = 0.0;
					if (_timeout > 0.0)
					{
						timeout = deadline - ev_now ();
						if (timeout < BACKEND_MINTIME)
							return 0;
					}

					r = fiber_io_ready (_fd, EV_WRITE, timeout);
					if (r <= 0)
						return r;
					continue;
				}

				//
				// Поставлен уровень warning, так как сокет может быть
				// закрыт другой стороной и это не ошибка
				//
				say_syswarn ("%s", __func__);
			}

			assert (r < 0);
			return r - 1;
		}

		done += r;
	}

	return done;
}

ssize_t
fiber_writev (int _fd, const struct iovec* _iov, int _cnt, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);
	assert (_iov && (_cnt > 0));

	//
	// Время, до которого данные должны быть отправлены
	//
	ev_tstamp deadline = ev_now () + _timeout;

	//
	// Буфер для отправки, чтобы не портить входные данные. Поскольку в
	// данной функции управление может отдаваться другим нитям, которые
	// тоже могут вызвать данную функцию то массив векторов для отправки
	// распределяем на стеке
	//
	struct iovec iovb[_cnt];
	memcpy (iovb, _iov, sizeof (iovb));
	struct iovec* iove = iovb + _cnt;
	struct iovec* iovp = iovb;

	ssize_t done = 0;
	while (iovp < iove)
	{
		//
		// Сохраняем вектор кусками в которых нет элементов с пустыми
		// длинами. Похоже, что writev крайне не любит такие элементы
		// и возвращает 0, хотя данные и отправляет
		//
		if ((iovp->iov_len == 0) && ++iovp)
			continue;
		struct iovec* iovee = iovp;
		while ((iovee < iove) && (iovee->iov_len > 0))
			++iovee;

		//
		// Отправляем очередной кусок ещё не отправленной части данных
		//
		ssize_t r = writev (_fd, iovp, iovee - iovp);
		if (r <= 0)
		{
			if (r < 0)
			{
				if (errno == EINTR)
					continue;

				if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
				{
					//
					// Вычисляем оставшееся время для отправки данных. Если времени не
					// осталось, то выходим по таймауту
					//
					ev_tstamp timeout = 0.0;
					if (_timeout > 0.0)
					{
						timeout = deadline - ev_now ();
						if (timeout < BACKEND_MINTIME)
							return 0;
					}

					r = fiber_io_ready (_fd, EV_WRITE, timeout);
					if (r <= 0)
						return r;
					continue;
				}

				//
				// Поставлен уровень warning, так как сокет может быть
				// закрыт другой стороной и это не ошибка
				//
				say_syswarn ("%s", __func__);
			}

			return r - 1;
		}

		//
		// Увеличиваем результат
		//
		done += r;

		//
		// Данные могут отправится не полностью, поэтому учитываем то,
		// что отправилось и ещё раз идём на попытку отправить то, что
		// не отправилось
		//
		while (r > 0)
		{
			//
			// Если оставшееся число сохранённых данных находится
			// в пределах очередного элемента вектора, то отрезаем
			// соответствующий кусок начала элемента и прерываем
			// цикл распределения результата. Переходим к очередной
			// попытке сохранения
			//
			if (r < (ssize_t)iovp->iov_len)
			{
				iovp->iov_base += r;
				iovp->iov_len  -= r;
				break;
			}

			//
			// Элемент отправился полностью, переходим к следующему и
			// уменьшаем число нераспределённых данных на его размер
			//
			r -= (iovp++)->iov_len;
		}
	}

	assert (iovp == iove);
	return done;
}

int
fiber_opdelay ()
{
	if (cfg.long_op_delay >= BACKEND_MINTIME)
		return fiber_sleep (cfg.long_op_delay);

	return fiber_idle ();
}

void
fiber_setv (Fiber* _f, void* _value, u32 _flags)
{
	assert (_f && !fiber_is_cancelled (_f));
	assert ((_f->flags&FIBER_FLAGS_VALUE) == 0);
	assert (!_f->value);
	assert ((_flags&FIBER_FLAGS_SYSALL) == 0);

	fiber_flags_add (_f, _flags|FIBER_FLAGS_VALUE);
	fiber_wake (_f, (_f->value = _value));
}

void*
fiber_peek ()
{
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (fiber->flags&FIBER_FLAGS_VALUE);

	return fiber->value;
}

void*
fiber_getv ()
{
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (fiber->flags&FIBER_FLAGS_VALUE);

	fiber_flags_del (fiber, (~FIBER_FLAGS_SYSALL)|FIBER_FLAGS_VALUE);
	void* v = fiber->value;
	fiber->value = NULL;
	return v;
}

/**
 * @brief Получить указатель на нить по её идентификатору
 */
struct Fiber*
fiber_byid (u32 _fid)
{
	u32 k = mh_u32_get (g_fibers_registry, _fid);
	if (k == mh_end (g_fibers_registry))
		return NULL;
	return mh_u32_value (g_fibers_registry, k);
}

/**
 * @brief Определение кодов имён для статистики
 */
#define FIBER_STAT(_)    \
	_(FIBER_TOTAL , 0) \
	_(FIBER_ACTIVE, 1) \
	_(FIBER_ZOMBIE, 2) \
	_(FIBER_WAKE  , 3)

/**
 * @brief Символические имена для кодов статистических переменных
 */
enum raft_stat ENUM_INITIALIZER(FIBER_STAT);

/**
 * @brief Массив имён для статистических переменных
 *
 * Из-за того, что хочется дать статистическим переменным имена, отличные от
 * наименований констант, определяем массив имён вручную без использования
 * ENUM_STR_INITIALIZER. Надо следить за соответствием констант из FIBER_STAT
 * позициям имён в этом массиве.
 */
static const char* const g_fiber_stat_ops[] =
	{
		"total",
		"active",
		"zombie",
		"wake"
	};

/**
 * @brief Статистика по подсистеме управления нитями
 */
static void
fiber_stat_cb (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, FIBER_TOTAL , g_fibers_count);
	stat_gauge_static (_base, FIBER_ACTIVE, g_fibers_count - g_fibers_zombie_count);
	stat_gauge_static (_base, FIBER_ZOMBIE, g_fibers_zombie_count);
	stat_gauge_static (_base, FIBER_WAKE  , g_wake_list_count);
}

void
fiber_init (const char* _sched_name)
{
	//
	// Хэш для связи идентификаторов нитей с нитями
	//
	g_fibers_registry = mh_u32_init (xrealloc);

	//
	// Создаём псевдо-нить, которая будет представлять основной поток, в
	// котором будет работать диспетчер событий. Стеком данной нити является
	// текущий стек потока, распределённый ему операционкой. Назначаем данную
	// нить текущей
	//
	// В рамках инициализации базовой нити будет выполнена инициализация
	// базовой инфраструктуры выполнения скриптов
	//
	// Идентификатор данной нити не регистрируется в g_fibers_registry, так
	// как всё равно идентификаторы от 0 до 100 не используются и их не надо
	// проверять
	//
	// fid == 0 индицирует "зомби" нить
	//
	fiber = sched = [[Fiber alloc] init];
	sched->fid  = 1;
	sched->name = _sched_name ?: "sched";
	struct palloc_config pool_cfg = { .name = sched->name };
	sched->pool = palloc_pool_ref_create (pool_cfg);

	//
	// Идентификаторы остальных нитей начинаются с 101
	//
	g_last_used_fid = 100;

	//
	// Настраиваем запуск функции обслуживания очереди сигналов
	//
	ev_idle_init (&g_wake_up1, (void*)fiber_wakeup);
	ev_prepare_init (&g_wake_up0, (void*)fiber_wakeup);
	ev_prepare_start (&g_wake_up0);

	//
	// Настраиваем периодическую чистку "зомби" нитей
	//
	ev_timer_init (&g_zombie_cleanup, (void*)fiber_zombie_cleanup, 1.0, 1.0);
	ev_timer_start (&g_zombie_cleanup);

	//
	// Инициализация блочного аллокатора для autorelease_chain
	//
	slab_cache_init (&g_autorelease_cache, sizeof (struct fiber_autorelease_chain), SLAB_GROW, "autorelease_cache");

	//
	// Регистрируем статистику по нитям
	//
	stat_register_any ("fiber", fiber_stat_cb, NULL, g_fiber_stat_ops, nelem (g_fiber_stat_ops));
}

@implementation Fiber
-(Fiber*)
init
{
	[super init];

	//
	// Инициализация списка автоосвобождения объектов
	//
	autorelease.top.prev = &autorelease.top;
	autorelease.current  = &autorelease.top;

	return self;
}

-(Fiber*)
create
{
	[self init];

	//
	// Инициализируем стек для нити
	//
	if (!oc_coro_create (&coro, (void*)fiber_loop, self))
		panic ("%s: can't create fiber stack", __func__);

	//
	// Инициализируем значение для асинхронной передачи управления
	//
	wake = (void*)g_fiber_wake_nil;

	//
	// Добавляем себя в глобальный список нитей
	//
	SLIST_INSERT_HEAD (&g_fibers, self, link_fiber);
	++g_fibers_count;
	return self;
}

-(id)
free
{
	assert (self != sched);
	assert (fiber_is_zombie (self));
	assert (!pool);

	--g_fibers_count;
	SLIST_REMOVE (&g_fibers, self, Fiber, link_fiber);
	bzero (&link_fiber, sizeof (link_fiber));

	oc_coro_destroy (&coro);
	return [super free];
}
@end

bool
cond_empty (struct cond* _c)
{
	assert (_c);

	return TAILQ_EMPTY (&_c->waiters);
}

void
cond_signal (struct cond* _c, void* _v)
{
	assert (_c);

	struct fiber_consumer* c;
	TAILQ_FOREACH (c, &_c->waiters, link)
	{
		if (!fiber_is_waked (c->fiber))
		{
			fiber_wake (c->fiber, _v);
			break;
		}
	}
}

void
cond_broadcast (struct cond* _c, void* _v)
{
	assert (_c);

	struct fiber_consumer* c;
	TAILQ_FOREACH (c, &_c->waiters, link)
	{
		if (!fiber_is_waked (c->fiber))
			fiber_wake (c->fiber, _v);
	}
}

void*
cond_wait (struct cond* _c, double _timeout)
{
	assert (_c);

	struct fiber_consumer consumer = { .fiber = fiber };
	ev_timer timeout = { .coro = 1 };
	if (_timeout > 0)
	{
		ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	TAILQ_INSERT_TAIL (&_c->waiters, &consumer, link);
	void* sgn = fiber_yield ();
	assert (fiber == TAILQ_FIRST (&_c->waiters)->fiber);
	TAILQ_REMOVE (&_c->waiters, &consumer, link);
	bzero (&consumer.link, sizeof (consumer.link));

	ev_timer_stop (&timeout);
	fiber_wake_cancel (fiber);

	if (sgn == (void*)&timeout)
		return NULL;

	return sgn;
}

/**
 * @brief Поместить текущую нить в список ожидающих разблокировки
 */
static void
rwlock_wait (struct rwlock* _lock)
{
	//
	// Для нити не должен быть установлен флаг критической секции
	//
	assert (!(fiber->flags&FIBER_FLAGS_CRITICAL));

	//
	// Повисаем на ожидании сигнала о разблокировке включив принудительную
	// доставку сигналов от fiber_signal_broadcast
	//
	fiber_flags_add (fiber, FIBER_FLAGS_CRITICAL|FIBER_FLAGS_WAKEUP_FORCE);
	void* sgn = cond_wait (&_lock->waiting, 0);
	assert (sgn == g_rwlock_sgn);
	fiber_flags_del (fiber, FIBER_FLAGS_CRITICAL|FIBER_FLAGS_WAKEUP_FORCE);
}

bool
wlock_willwait (struct rwlock* _lock)
{
	assert (_lock);

	return (_lock->exclusive != nil) || (_lock->shared > 0);
}

void
wlock (struct rwlock* _lock)
{
	assert (_lock);

	//
	// Пока захвачена исключительная блокировка продолжаем ждать
	//
	while (_lock->exclusive)
		rwlock_wait (_lock);

	//
	// Захватываем исключительную блокировку
	//
	_lock->exclusive = fiber;

	//
	// Пока захвачена разделяемая блокировка ждём
	//
	while (_lock->shared > 0)
		rwlock_wait (_lock);
}

void
wunlock (struct rwlock* _lock)
{
	assert (_lock);
	assert (_lock->exclusive);

	//
	// Освобождаем исключительную блокировку
	//
	_lock->exclusive = nil;

	//
	// Уведомляем ожидающие нити о возможности попробовать захватить
	// блокировку
	//
	cond_broadcast (&_lock->waiting, (void*)g_rwlock_sgn);
}

bool
rlock_willwait (struct rwlock* _lock)
{
	assert (_lock);

	return (_lock->exclusive != nil);
}

void
rlock (struct rwlock* _lock)
{
	assert (_lock);
	assert (_lock->shared >= 0);

	//
	// Признак того, что мы уже крутимся в очереди ожидания
	//
	bool in_queue = false;

	//
	// Пока захвачена исключительная блокировка продолжаем ждать
	//
	if (_lock->exclusive)
	{
		in_queue = true;
		do
			rwlock_wait (_lock);
		while (_lock->exclusive);
	}

	//
	// Если мы первый раз пришли на блокировку и не крутимся в общей
	// очереди и на блокировке уже есть ожидающие нити, то надо встать
	// в очередь
	//
	// Если этого не сделать то может нарушиться последовательность
	// прохода нитей по данной блокировки из-за того, что разблокировка
	// выполняется через асинхронную передачу управления
	//
	// Проверка на первый подход к блокировке нужен для того, чтобы
	// нить уже прошедшая через очередь ожидание на предыдущем шаге
	// не пыталась вставать в неё второй раз, так как это тоже нарушит
	// последовательность прохода блокировки
	//
	// По сути единственным способом вклиниться без очереди ранее было
	// проскочить после освобождения блокировки на запись и перед запуском
	// выполнения асинхронных вызовов нитей, ждавших блокировку на чтение
	//
	if (!in_queue && !cond_empty (&_lock->waiting))
	{
		//
		// Сразу же помещаем сами себя в очередь асинхронного вызова
		//
		// Это можно сделать, так как если мы проскочили сюда, то нить,
		// захватившая блокировку на запись, только что её освободила и
		// сделала cond_broadcast. Так что все нити, которые находятся
		// в очереди ожидания уже находятся и в очереди асинхронного
		// вызова
		//
		if (!fiber_is_waked (fiber))
			fiber_wake (fiber, (void*)g_rwlock_sgn);
		//
		// Пропускаем вперёд себя тех, кто уже находится в очереди
		//
		rwlock_wait (_lock);
	}

	//
	// Захватываем разделяемую блокировку
	//
	++_lock->shared;
}

void
runlock (struct rwlock* _lock)
{
	assert (_lock);
	assert (_lock->shared > 0);

	//
	// Если это последняя нить, которая освободила разделяемую блокировку,
	// то уведомляем ожидающие нити о возможности попробовать захватить
	// блокировку снова
	//
	if (--_lock->shared == 0)
		cond_broadcast (&_lock->waiting, (void*)g_rwlock_sgn);
}

register_source ()
