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
#import <net_io.h>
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

SLIST_HEAD(SFiber, Fiber);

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
#ifdef THREADS
__thread struct Fiber *fiber = nil;
__thread int coro_switch_cnt;
#else
struct Fiber* fiber = nil;
#endif
static uint32_t g_last_used_fid;

/**
 * @brief Идентификаторы нитей
 *
 * Используется при назначении нити идентификатора для гарантии его
 * уникальности.
 */
static struct mh_i32_t* g_fibers_registry = NULL;

/**
 * @brief Очередь на асинхронную передачу управления
 */
TAILQ_HEAD(, Fiber) g_wake_list = TAILQ_HEAD_INITIALIZER (g_wake_list);
static size_t g_wake_list_count = 0;

/**
 * @brief Запуск процедуры асинхронной передачи управления нитям в начале
 *        цикла обработки событий
 */
static ev_prepare g_wake_up;

/**
 * @brief Признак установки интервала цикла обработки очереди событий в 0
 *        при обработке очереди асинхронной передачи управления
 */
static bool g_wake_zero_io_collect_interval_set = false;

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
static const char* g_rwlock_msg = "rwlock dummy msg";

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

/**
 * @brief Функция синхронной передачи управления без проверки на ожидание
 *        блокировки
 *
 * Нужна для использования в fiber_wake_up для передачи управления в том
 * числе и нитям, ожидающим разблокировку.
 */
static void
_resume (struct Fiber* _f, void* _w)
{
	assert (_f && !fiber_is_zombie (_f));
	assert (_f != sched);
	assert (_f != fiber);
	assert (!_f->caller);

	Fiber* caller = fiber;
	fiber         = _f;
	fiber->caller = caller;
	fiber->coro.w = _w;

	oc_coro_transfer (&caller->coro.ctx, &fiber->coro.ctx);
}

void
#ifdef FIBER_DEBUG
fiber_resume (struct Fiber* _f, void* _w)
#else
resume (struct Fiber* _f, void* _w)
#endif
{
	assert (_f && !(_f->flags&FIBER_FLAGS_WAIT_RWLOCK));

	_resume (_f, _w);
}

void*
#ifdef FIBER_DEBUG
fiber_yield (void)
#else
yield (void)
#endif
{
	assert (fiber != sched);
	assert (fiber->caller);
	assert (!fiber_is_zombie (fiber->caller));

	//
	// Возвращяем обратно управление нити, которая нам передала управление
	//
	Fiber* callee = fiber;
	fiber = callee->caller;
	callee->caller = NULL;

	oc_coro_transfer (&callee->coro.ctx, &fiber->coro.ctx);
	return fiber->coro.w;
}

bool
on_yield (struct Fiber* _f)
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
	bool can_be_resumed = on_yield (_f) && !(_f->flags&FIBER_FLAGS_WAIT_RWLOCK);
	if (can_be_resumed)
		resume (_f, NULL);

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
 * @brief Сбросить интервал накопления событий ввода/вывода в 0
 */
static void
fiber_wake_zero_io_collect_interval ()
{
	if (!g_wake_zero_io_collect_interval_set)
	{
		//
		// Отмечаем, что интервал сброшен
		//
		g_wake_zero_io_collect_interval_set = true;

		//
		// Сбрасываем интервал накопления событий ввода/вывода в 0
		//
		zero_io_collect_interval ();
	}
}

/**
 * @brief Восстановить интервал накопления событий ввода/вывода если он
 *        ранее был сброшен
 */
static void
fiber_wake_unzero_io_collect_interval ()
{
	if (g_wake_zero_io_collect_interval_set)
	{
		//
		// Восстанавливаем интервал накопления событий ввода/вывода
		//
		unzero_io_collect_interval ();

		//
		// Отмечаем, что интервал восстановлен
		//
		g_wake_zero_io_collect_interval_set = false;
	}
}

/**
 * @brief Запустить нити, ожидающие асинхронной передачи управления
 *
 * Гарантируется, что нити будут вызываться в том же порядке, что и были
 * помещены в эту очередь.
 */
static void
fiber_wake_up (void)
{
	//
	// Данная функция может вызываться только из нити --- диспетчера событий
	//
	assert (fiber == sched);

	//
	// Очередь обрабатывается не более 10 раз (полностью) или пока не будут
	// отправлены все асинхронные сообщения. Это ограничение очень важно, так
	// как если его не будет, то вся обработка событий может здесь надолго
	// (если не на всегда) подвиснуть
	//
	for (int i = 0; (i < 10) && !TAILQ_EMPTY (&g_wake_list); ++i)
	{
		//
		// Помещаем нить --- диспетчер событий в конец очереди. Так как она
		// не может появиться в этой очереди сама, то будет служить маркером
		// завершения одной итерации, поскольку запускаемые асинхронно нити
		// могут сами себя помещать обратно и без этого маркера мы не сможем
		// точно разграничить итерации обработки очереди
		//
		assert (!sched->wake_link.tqe_prev);
		TAILQ_INSERT_TAIL (&g_wake_list, sched, wake_link);

		//
		// Пока не будет обработана вся очередь до маркера
		//
		for (;;)
		{
			//
			// Первая нить из списка ожидающих получения управления
			//
			Fiber* f = TAILQ_FIRST (&g_wake_list);
			assert (f && ((f == sched) || on_yield (f)));

			//
			// Удаляем её из списка ожидающих
			//
			TAILQ_REMOVE (&g_wake_list, f, wake_link);
			f->wake_link.tqe_prev = NULL;

			//
			// Если мы дошли до маркера, то прерываем итерацию обработки
			// очереди (сам маркер уже из очереди удалён)
			//
			if (f == sched)
				break;

			//
			// Уменьшаем число нитей в очереди после проверки на маркер,
			// так как при помещении маркера в очередь число нитей в
			// очереди не увеличивается
			//
			--g_wake_list_count;

#ifdef FIBER_DEBUG
			say_debug("%s: %i/%s arg:%p", __func__, f->fid, f->name, f->wake);
#endif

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
			void* wake = f->wake;
			f->wake = (void*)g_fiber_wake_nil;

			//
			// Синхронно передаём управление нити с передачей ей заданного
			// аргумента
			//
			_resume (f, wake);
		}
	}

	//
	// Если очередь асинхронных вызовов после всех итераций всё ещё не пуста, то
	// ускоряем циклы обработки событий, чтобы как можно быстрее её обработать
	//
	if (!TAILQ_EMPTY (&g_wake_list))
		fiber_wake_zero_io_collect_interval ();
	//
	// Если очередь полностью обработана, то восстанавливаем интервал цикла
	// обработки событий, если он ранее был сброшен
	//
	else
		fiber_wake_unzero_io_collect_interval ();
}

/**
 * @brief Функция асинхронной передачи управления без проверки на ожидание
 *        блокировки
 *
 * Нужна для использования в rwbroadcast для снятия с ожидания нитей, ожидающих
 * разблокировку.
 */
static void
_fiber_wake (struct Fiber* _f, void* _arg)
{
	assert (_f && !fiber_is_cancelled (_f));
	assert (_f != sched);
	assert (_f->wake == g_fiber_wake_nil);

	//
	// При прерывании нити она может отпускать блокировку и тогда данная
	// функция может вызываться для прерваной нити fiber. Поэтому assert
	// на !fiber_is_cancelled (fiber) не ставим
	//

#ifdef FIBER_DEBUG
	say_debug ("%s: %i/%s arg:%p", __func__, _f->fid, _f->name, _arg);
#endif

	//
	// Чтобы быть помещённой в список ожидающих асинхронной передачи
	// управления нить не может находится в списке, связанном через
	// wake_link (например находится в списке ожидающих разблокировки)
	//
	assert (!_f->wake_link.tqe_prev);

	//
	// Запоминаем аргумент для передачи в заданную нить
	//
	_f->wake = _arg;

	//
	// Помещаем нить в список ожидающих асинхронной передачи управления
	//
	TAILQ_INSERT_TAIL (&g_wake_list, _f, wake_link);
	++g_wake_list_count;
}

bool
fiber_wake (struct Fiber* _f, void* _arg)
{
	assert (_f && !(_f->flags&FIBER_FLAGS_WAIT_RWLOCK));

	//
	// Если нить уже находится в очереди на асинхронную передачу
	// управления, то ничего не делаем
	//
	if (_f->wake != g_fiber_wake_nil)
		return false;

	_fiber_wake (_f, _arg);
	return true;
}

bool
fiber_wake_cancel (struct Fiber* _f)
{
	assert (_f != sched);
	assert (_f && !fiber_is_zombie (_f));

	//
	// Если заданная нить не находится в списке ожидающих асинхронной
	// передачи управления, то ничего не делаем
	//
	// Если нить помещена в список для асинхронной передачи управления,
	// то ей обязательно будет передан агрумент, который гарантировано
	// не будет равен g_fiber_wake_nil
	//
	if (_f->wake == g_fiber_wake_nil)
		return false;

	//
	// Иначе нить ожидает асинхронной передачи управления через очередь
	// fiber_wake, удаляем её оттуда
	//
	assert (_f->wake_link.tqe_prev);
	TAILQ_REMOVE (&g_wake_list, _f, wake_link);
	--g_wake_list_count;

	_f->wake = (void*)g_fiber_wake_nil;
	_f->wake_link.tqe_prev = NULL;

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

	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_TIMEOUT);
	void* w = yield ();
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_TIMEOUT);

	fiber_wake_cancel (fiber);
	ev_timer_stop (&timeout);

	if (!w)
		return -1;
	if (w == &timeout)
		return 0;

	//
	// Если передано значение, то возвращаем дополнительные флаги. При
	// этом переданное значение (w) игнорируем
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
	// Ускоряем запуск данной нити в случае отсутствия событий в очереди
	//
	zero_io_collect_interval ();

	//
	// Используем планирование двух событий для того, чтобы после очередного
	// цикла обработки событий возврат из fiber_idle гарантировано выполнялся
	// вне зависимости от наличия других событий в очереди, так как ev_check
	// не сработает, если в очереди нет других событий. Однако если поместить
	// в очередь событий ev_idle, то ev_check гарантировано сработает
	//
	// Такие сложности нужны, поскольку нужно, чтобы данный возврат был сделан
	// строго после обработки других событий в очереди (так как fiber_idle
	// используется в том числе для того, чтобы отработала запланированная
	// отправка данных), поэтому приходится использовать связку ev_check/ev_idle,
	// а не ev_prepare, который вернёт управление здесь до того, как отработают
	// запланированные события ввода/вывода
	//
	ev_check idle0 = { .coro = 1 };
	ev_check_init (&idle0, (void*)fiber);
	ev_check_start (&idle0);

	ev_idle idle1 = { .coro = 1 };
	ev_idle_init (&idle1, (void*)fiber);
	ev_idle_start (&idle1);

	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_TIMEOUT);
	void* w = yield ();
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_TIMEOUT);

	ev_idle_stop (&idle1);
	ev_check_stop (&idle0);

	//
	// Возвращаем период обработки событий к предыдущему значению
	//
	unzero_io_collect_interval ();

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

	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_IO);
	void* w = yield ();
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_IO);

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
fiber_wait4child (pid_t _pid)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));

	ev_child child = { .coro = 1 };
	ev_child_init  (&child, (void*)fiber, _pid, 0);
	ev_child_start (&child);

	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_IO);
	void* w = yield ();
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_IO);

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
	mh_i32_put (g_fibers_registry, _fiber->fid, _fiber, NULL);
}

/**
 * @brief Отменить регистрацию активной нити
 */
static void
unregister_fid (struct Fiber* _fiber)
{
	mh_i32_remove (g_fibers_registry, _fiber->fid, NULL);
}

/**
 * @brief Выполнить автоматическое освобождение заданного объекта в зависимости
 *        от способа его регистрации
 */
static void
autorelease_object (id _o)
{
	assert (_o);

#if OCT_OBJECT
	//
	// Если установлен младший бит адреса, то нужно его убрать и
	// использовать функцию освобождения для gc_oct_object, так
	// как это не объект Objective-C
	//
	uintptr_t p = (uintptr_t)_o;
	if (p & 1)
	{
		p &= ~(uintptr_t)1;
		struct tnt_object* o = (void*)p;

		object_decr_ref (o);
	}
	else
#endif
	{
		[_o release];
	}
}

/**
 * @brief Освободить объекты в заданном блоке до заданной позиции включительно
 */
static void
autorelease_chain_to (struct autorelease_chain* _c, u32 _pos)
{
	assert (_c);
	assert (_c->cnt <= nelem (_c->objs));
	assert (_c->cnt >= _pos);

	while (_c->cnt > _pos)
	{
		@try
		{
			autorelease_object (_c->objs[--_c->cnt]);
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
 * @brief Выполнить освобождение объектов из списка автоосвобождения нити до
 *        заданной точки
 */
static void
autorelease_for (struct Fiber* _f, struct autorelease_pool* _pool)
{
	assert (_f);
	assert (_pool);

	//
	// Сначала полностью освобождаем все блоки, которые были созданы после
	// заданной точки
	//
	for (struct autorelease_chain* c = _f->autorelease.current; c != _pool->chain; c = _f->autorelease.current)
	{
		//
		// Здесь проверяем, что мы не упёрлись в начало списка блоков так и
		// не найдя заданной в @a _pool отметки. Это значит, что отметка была
		// сделана не для заданной нити
		//
		// Для того, чтобы эта проверка гарантировала, что отметка @a _pool
		// задана для данной нити нужно, чтобы autorelease.top.prev указывала
		// на autorelease.top (см. fiber_reset)
		//
		assert (c != &_f->autorelease.top);

		//
		// Исключаем блок из списка блоков нити
		//
		_f->autorelease.current = c->prev;

		//
		// Освобождаем все объекты из блока
		//
		autorelease_chain_to (c, 0);

		//
		// Удаляем сам блок
		//
		slab_cache_free (&g_autorelease_cache, c);
	}

	//
	// Освобождаем объекты в текущем блоке нити, которые были созданы после
	// заданной точки в нём
	//
	autorelease_chain_to (_f->autorelease.current, _pool->pos);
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
	// прерывании нитей в функции fiber_destroy_all могут прерываться и
	// нити ожидающие разблокировки и это нормально
	//
	fiber_wake_cancel (_f);

	//
	// Отмечаем нить как зомби
	//
	palloc_name (_f->pool, (_f->name = "fiber/zombi"));

	//
	// Полностью чистим объекты
	//
	struct autorelease_pool top = {.chain = &_f->autorelease.top, .pos = 0};
	autorelease_for (_f, &top);

	//
	// Освобождаем память с помощью palloc_gc, так как в пуле ещё могут
	// оставаться защищённые блоки
	//
	palloc_gc (_f->pool);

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
	assert (!_f->zombie_link.sle_next);
	SLIST_INSERT_HEAD (&g_fibers_zombie, _f, zombie_link);
	++g_fibers_zombie_count;
}

static void
fiber_loop (void* _data _unused_)
{
	for (;;)
	{
		//
		// Здесь нить не должна быть "зомби" и не должна быть нитью диспетчером
		// событий
		//
		assert (fiber && (fiber != sched) && !fiber_is_zombie (fiber));

		//
		// Запускаем заданную нить. Нить должна сама перехватывать все
		// возможные исключения. Здесь мы не можем определить фатально
		// ли исключение или нет, поэтому перехватив исключение программу
		// завершаем. Ведение журналов гарантирует, что даже упав данные
		// не потеряем
		//
		@try
		{
			fiber->f (fiber->ap);
		}
		@catch (Error *e)
		{
			panic_exc (e);
		}
		@catch (...)
		{
			panic ("uncaught exception in fiber %s, exiting", fiber->name);
		}

		//
		// Помещаем нить в список "зомби"
		//
		fiber_zombificate (fiber);
		assert (!fiber->wake_link.tqe_prev);

		//
		// Отдаём управление обратно. Продолжить выполнение данной нити может
		// только fiber_create
		//
		void* w = yield ();
		assert (w == g_fiber_create_msg);
		(void)w;
	}
}

void
fiber_pool_ref (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	palloc_ctx (_pool, (void*)(rc + 1));
}

void
fiber_pool_unref (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	if (rc == 1)
		palloc_destroy_pool (_pool);
	else
		palloc_ctx (_pool, (void*)(rc - 1));
}

struct Fiber*
fiber_create (const char* _name, void (*_f)(va_list va), ...)
{
	Fiber* new = NULL;
	if (!SLIST_EMPTY (&g_fibers_zombie))
	{
		new = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE_HEAD (&g_fibers_zombie, zombie_link);
		new->zombie_link.sle_next = NULL;

		--g_fibers_zombie_count;
	}
	else
	{
		new = [[Fiber alloc] create];
	}

	//
	// Имя нити
	//
	palloc_name (new->pool, (new->name = _name));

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
	// Запускаем нить с передачей специального параметра для контроля
	//
	new->f = _f;
	va_start (new->ap, _f);
	resume (new, (void*)g_fiber_create_msg);
	va_end (new->ap);

	//
	// Если функция, переданная нити, завершилась ни разу не отдав управление
	// остановкой на yield (прямо или косвенно), то с точки зрения fiber_create
	// нить не создалась
	//
	if (fiber_is_zombie (new))
		return NULL;

	//
	// Функция, переданная нити, где-то повисла на ожидании событий, можно
	// использовать указатель на неё
	//
	return new;
}

#ifdef THREADS
/* create fake fiber structure for use in worker threads */
void
fiber_create_fake(const char *name)
{
	assert(fiber == nil);
	fiber = [Fiber alloc];
	fiber->name = name;
	fiber_alloc(fiber);
	fiber->fid = ~0;
	fiber->f = NULL;
}

void
fiber_destroy_fake()
{
	assert(fiber->fid == ~0 && fiber->f == NULL);
	autorelease_top();
	prelease(fiber->pool);
	palloc_destroy_pool(fiber->pool);
	[fiber free];
	fiber = NULL;
}
#endif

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

void
fiber_gc ()
{
	struct autorelease_pool top = {.chain = &fiber->autorelease.top, .pos = 0};
	autorelease_for (fiber, &top);
	if (palloc_allocated (fiber->pool) > 128*1024)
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
		SLIST_FOREACH (fb, &g_fibers, fiber_link)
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
			// Если после предыдущего этапа нить всё ещё активна, то
			// переводим её в состояние "зомби"
			//
			if (!fiber_is_zombie (fb))
				fiber_zombificate (fb);
		}
	}

	//
	// Чистим всех "зомби"
	//
	while (!SLIST_EMPTY (&g_fibers_zombie))
	{
		//
		// Удаляем из списка "зомби" очередную нить
		//
		Fiber* zmb = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE (&g_fibers_zombie, zmb, Fiber, zombie_link);
		--g_fibers_zombie_count;

		//
		// Освобождаем все ресурсы, распределённые для нити
		//
		[zmb free];
	}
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
fiber_flags_remove (struct Fiber* _f, u32 _flags)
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

	Fiber* fiber;
	SLIST_FOREACH (fiber, &g_fibers, fiber_link)
	{
		void* stack_bot = fiber->coro.stack.sptr;
		void* stack_top = fiber->coro.stack.sptr + fiber->coro.stack.ssze;
		void* stack_cur = *fiber->coro.ctx.sp;

		tbuf_printf (_out, "  - fid: %4i"CRLF, fiber->fid);
		tbuf_printf (_out, "    name: %s"CRLF, fiber->name);
		tbuf_printf (_out, "    stack_bottom: %p"CRLF, stack_bot);
		tbuf_printf (_out, "    stack_top: %p"CRLF, stack_top);
		tbuf_printf (_out, "    stack_current: %p"CRLF, stack_cur);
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

				say_syserror ("%s", __func__);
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
fiber_write (int _fd, const void* _buf, size_t _size, double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (_fd >= 0);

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
	// Буфер для отправки, чтобы не портить входные данные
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
			if (r < iovp->iov_len)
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

	_f->value = _value;
	fiber_flags_add (_f, _flags|FIBER_FLAGS_VALUE);
	if (_f->flags&FIBER_FLAGS_WAIT_TIMEOUT)
		fiber_wake (_f, _f->value);
}

void*
fiber_getv ()
{
	assert (fiber && !fiber_is_cancelled (fiber));
	assert (fiber->flags&FIBER_FLAGS_VALUE);

	fiber_flags_remove (fiber, (~FIBER_FLAGS_SYSALL)|FIBER_FLAGS_VALUE);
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
	u32 k = mh_i32_get (g_fibers_registry, _fid);
	if (k == mh_end (g_fibers_registry))
		return NULL;
	return mh_i32_value (g_fibers_registry, k);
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
	say_debug ("%s: started", __func__);

	//
	// Хэш для связи идентификаторов нитей с нитями
	//
	g_fibers_registry = mh_i32_init (xrealloc);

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
	palloc_name (sched->pool, sched->name);

	//
	// Идентификаторы остальных нитей начинаются с 101
	//
	g_last_used_fid = 100;

	//
	// Настраиваем запуск функции обслуживания очереди асинхронной передачи
	// управления
	//
	ev_prepare_init (&g_wake_up, (void*)fiber_wake_up);
	ev_prepare_start (&g_wake_up);

	//
	// Инициализация блочного аллокатора для autorelease_chain
	//
	slab_cache_init (&g_autorelease_cache, sizeof (struct autorelease_chain), SLAB_GROW, "autorelease_cache");

	//
	// Регистрируем статистику по нитям
	//
	stat_register_any ("fiber", fiber_stat_cb, NULL, g_fiber_stat_ops, nelem (g_fiber_stat_ops));

	say_debug ("%s: done", __func__);
}

//
// Регистрация объекта для его автоосвобождения
//
id
autorelease (id obj)
{
	assert (fiber && !fiber_is_zombie (fiber));
	//
	// Объект не может быть распределён в памяти fiber->pool, так как это
	// два взаимоисключающих механизма управления памятью
	//
	assert (!palloc_owner (fiber->pool, obj));
	//
	// Проверяем валидность счётчика объектов в текущем блоке
	//
	assert (fiber->autorelease.current->cnt <= nelem (fiber->autorelease.current->objs));

	//
	// Если текущий блок полностью заполнен, то создаём новый и добавляем
	// в начало списка
	//
	if (fiber->autorelease.current->cnt == nelem (fiber->autorelease.current->objs))
	{
		//
		// Получаем блок памяти из фиксированного slab-кэша
		//
		struct autorelease_chain* c = slab_cache_alloc (&g_autorelease_cache);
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
	return fiber->autorelease.current->objs[fiber->autorelease.current->cnt++] = obj;
}

void
autorelease_pop (struct autorelease_pool* _pool)
{
	autorelease_for (fiber, _pool);
}

void
autorelease_pop_and_cut (struct autorelease_pool* _pool)
{
	autorelease_pop (_pool);
	fiber_gc ();
}

void
autorelease_top ()
{
	struct autorelease_pool top = {.chain = &fiber->autorelease.top, .pos = 0};
	autorelease_pop (&top);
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

	//
	// Инициализация пула памяти нити
	//
	static struct palloc_config pool_cfg =
		{
			.name = "fiber/init",
			.ctx = (void*)(uintptr_t)1
		};
	pool = palloc_create_pool (pool_cfg);

	return self;
}

-(Fiber*)
create
{
	[self init];

	//
	// Инициализируем стек для нити
	//
	if (!oc_coro_create (&coro, fiber_loop, NULL))
		panic ("%s: can't create fiber stack", __func__);

	//
	// Инициализируем значение для асинхронной передачи управления
	//
	wake = (void*)g_fiber_wake_nil;

	//
	// Добавляем себя в глобальный список нитей
	//
	SLIST_INSERT_HEAD (&g_fibers, self, fiber_link);
	++g_fibers_count;
	return self;
}

-(id)
free
{
	assert (self != sched);

	--g_fibers_count;
	SLIST_REMOVE (&g_fibers, self, Fiber, fiber_link);

	fiber_pool_unref (pool);
	oc_coro_destroy (&coro);
	return [super free];
}

-(void)
setValue:(id)_val
{
	fiber_setv (self, _val, FIBER_FLAGS_ADD_WAITER_VALUE);
}

-(void)
setError:(id)_err
{
	fiber_setv (self, _err, FIBER_FLAGS_ADD_WAITER_ERROR);
}
@end

/**
 * @brief Поместить текущую нить в список ожидающих разблокировки
 */
static void
rwcond_wait (struct rwlock* _lock)
{
	//
	// Нить не должна быть в списка ожидающих разблокировки или асинхронной
	// передачи управления и для неё не должен быть установлен флаг ожидания
	// разблокировки
	//
	assert (!fiber->wake_link.tqe_prev);
	assert (!(fiber->flags&FIBER_FLAGS_WAIT_RWLOCK));

	//
	// Добавляем себя в конец списка нитей, ожидающих разблокировку
	//
	TAILQ_INSERT_TAIL (&_lock->waiters, fiber, wake_link);

	//
	// Здесь нас может прервать только rwbroadcast. Всё остальное считаем
	// ошибкой программиста
	//
	fiber_flags_add (fiber, FIBER_FLAGS_WAIT_RWLOCK);
	void* w = yield ();
	assert (w == g_rwlock_msg);
	assert (!fiber->wake_link.tqe_prev);
	fiber_flags_remove (fiber, FIBER_FLAGS_WAIT_RWLOCK);
}

/**
 * @brief Запустить все нити, которые ожидают разблокировку
 *
 * Гарантируется, что нити будут разблокированы в том же порядке, что и
 * вставали на разблокировку. Это обеспечивается порядком вызова fiber_wake
 * и последующей обработкой очереди в fiber_wake_up.
 */
static void
rwbroadcast (struct rwlock* _lock)
{
	assert (!(fiber->flags&FIBER_FLAGS_WAIT_RWLOCK));

	//
	// Переносим (это автоматически очистит список _lock->waiters) список
	// во временный, так как нити могут снова добавлять себя в список ожидающих
	// разблокировки
	//
	TAILQ_HEAD (, Fiber) waiters;
	TAILQ_INIT (&waiters);
	TAILQ_CONCAT (&waiters, &_lock->waiters, wake_link);

	//
	// Разблокируем все нити из списка. Кто не смог захватить блокировку
	// снова добавят себя туда
	//
	while (!TAILQ_EMPTY (&waiters))
	{
		Fiber* f = TAILQ_FIRST (&waiters);
		assert (f && (f->flags&FIBER_FLAGS_WAIT_RWLOCK));

		//
		// Убираем нить из очереди на разблокировку
		//
		TAILQ_REMOVE (&waiters, f, wake_link);
		f->wake_link.tqe_prev = NULL;

		//
		// И добавляем нить в очередь асинхронной передачи управления
		// с уникальным параметром для контроля, но без контроля флага
		// RWLOCK_WAIT
		//
		_fiber_wake (f, (void*)g_rwlock_msg);
	}
}

void
wlock (struct rwlock* _lock)
{
	//
	// FIXME: здесь проблема, что делать, если нить хочет захватить блокировку,
	//        но при этом уже находится в списк ожидающих асинхронной передачи
	//        управления? И вернуть управления нельзя, так как блокировки то
	//        нет. И если блокировку захватить не удалось, то нельзя встать
	//        в очередь на разблокировку, так как получит управление упадёт
	//        на assert, так как это будет передача не от нити, которая
	//        освободила блокировку
	//
	//        Пока решил чисто организационно разрешить передавать управление
	//        нитям, которые могут ожидать разблокировки управление, только
	//        синхронно через resume. Это поможет застраховаться от такой
	//        проблемы, так как либо нить будет висеть не на ожидании
	//        разблокировки, либо resume вернёт false. Поддержу это ассертом
	//        на наличие нити в очереди асинхронной передачи управления
	//
	assert (!fiber->wake_link.tqe_prev);

	//
	// Пока захвачена исключительная блокировка продолжаем ждать
	//
	while (_lock->writer)
		rwcond_wait (_lock);

	//
	// Захватываем исключительную блокировку
	//
	_lock->writer = fiber;

	//
	// Пока захвачена разделяемая блокировка ждём
	//
	while (_lock->readers > 0)
		rwcond_wait (_lock);
}

void
wunlock (struct rwlock* _lock)
{
	assert (_lock->writer);

	//
	// Освобождаем исключительную блокировку
	//
	_lock->writer = nil;

	//
	// Уведомляем ожидающие нити о возможности попробовать захватить
	// блокировку
	//
	if (!TAILQ_EMPTY (&_lock->waiters))
		rwbroadcast (_lock);
}

void
rlock (struct rwlock* _lock)
{
	assert (_lock->readers >= 0);
	assert (!fiber->wake_link.tqe_prev);

	//
	// Пока захвачена исключительная блокировка продолжаем ждать
	//
	while (_lock->writer)
		rwcond_wait (_lock);

	//
	// Захватываем разделяемую блокировку
	//
	++_lock->readers;
}

void
runlock (struct rwlock* _lock)
{
	assert (_lock->readers > 0);

	//
	// Освобождаем разделяемую блокировку
	//
	--_lock->readers;

	//
	// Если это последняя нить, которая освободила разделяемую блокировку,
	// то уведомляем ожидающие нити о возможности попробовать захватить
	// блокировку
	//
	if ((_lock->readers == 0) && !TAILQ_EMPTY (&_lock->waiters))
		rwbroadcast (_lock);
}

register_source ()
