/**
 * @file
 * @brief Управление нитями (сопроцедурами)
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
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
 * @brief Восстановление интервала накопления событий ввода/вывода
 *
 * Восстановление делаем через асинхронный вызов соответствующей функции.
 * Данный вызов должен быть сделан обязательно на каждый вызов zero_io_collect_interval,
 * так как там выполняется подсчёт пар вызовов zero/unzero.
 */
ev_async g_wake_unzero_io_collect_interval;

/**
 * @brief Флаг взведения запуска восстановления интервала накопления событий
 *        ввода/вывода
 */
static int g_wake_unzero_io_collect_interval_sent = 1;

/**
 * @brief Установка флага в конце цикла обработки событий
 */
static ev_check g_wake_unzero_io_collect_interval_check;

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

#ifdef FIBER_EV_DEBUG
void
fiber_ev_cb (const char* _p, Fiber* _to, void* _arg)
{
	const char* to = (_to && _to->name) ? _to->name : "NULL";

	say_debug ("%s >>= %s (%p)", _p, to, _arg);
}
#endif

void
#ifdef FIBER_DEBUG
fiber_resume (struct Fiber* _f, void* _w)
#else
resume (struct Fiber* _f, void* _w)
#endif
{
	assert (_f != sched);
	assert (_f != fiber);
	assert (_f && !fiber_is_zombie (_f));
	assert (!_f->caller);

	Fiber* caller = fiber;
	fiber         = _f;
	fiber->caller = caller;
	fiber->coro.w = _w;

	oc_coro_transfer (&caller->coro.ctx, &fiber->coro.ctx);
}

void*
#ifdef FIBER_DEBUG
fiber_yield (void)
#else
yield (void)
#endif
{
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
	assert (_f && !fiber_is_zombie (_f));

	//
	// Устанавливаем признак завершения нити
	//
	fiber_flags_add (_f, FIBER_IS_CANCELLED);

	//
	// Нить находится на ожидании событий и ей можно синхронно передать
	// управление
	//
	bool ony = on_yield (_f);

	//
	// Если нить не находится в цепочке передачи управления, то передаём
	// ей управление, чтобы она максимально быстро могла отреагировать на
	// запрос о её завершении. В качестве параметра передаём NULL, что
	// может для нити являться дополнительным признаком запроса остановки
	//
	if (ony)
		resume (_f, NULL);

	//
	// Проверяем, что нить, которой синхронно передали управление,
	// завершилась
	//
	assert (!ony || fiber_is_zombie (_f));
}

bool
fiber_is_cancelled (struct Fiber* _f)
{
	assert (_f && !fiber_is_zombie (_f));

	return !!(_f->flags&FIBER_IS_CANCELLED);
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
	if (!g_wake_unzero_io_collect_interval_sent)
	{
		//
		// Планируем запуск восстановления интервала накопления событий
		// ввода/вывода
		//
		g_wake_unzero_io_collect_interval_sent = 1;
		ev_async_send (&g_wake_unzero_io_collect_interval);

		//
		// Сбрасываем интервал накопления событий ввода/вывода в 0
		//
		zero_io_collect_interval ();
	}
}

/**
 * @brief Заблокировать запуск восстановления интервала накопления событий
 *        ввода/вывода
 *
 * Данный флаг будет разблокирован в начале цикла обработки событий в
 * fiber_wake_up.
 *
 * FIXME: что-то я не понимаю, зачем нужен это финт --- установка флага без
 *        собственно планирования запуска. При следующем запуске fiber_wake_up
 *        в начале цикла обработки событий этот флаг по любому будет сброшен.
 */
static void
fiber_wake_unzero_io_collect_interval_disable (ev_check* ev _unused_, int events _unused_)
{
	assert (fiber == sched);

	g_wake_unzero_io_collect_interval_sent = 1;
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
			resume (f, wake);
		}
	}

	//
	// Разрешаем сброс интервала накопления событий ввода/вывода до 0
	//
	g_wake_unzero_io_collect_interval_sent = 0;
	//
	// Если очередь после всех итераций не пуста, то сами его и уменьшаем.
	// Если очередь пуста, то он будет уменьшен первым же fiber_wake
	//
	if (!TAILQ_EMPTY (&g_wake_list))
		fiber_wake_zero_io_collect_interval ();
}

int
fiber_wake (struct Fiber* _f, void* _arg)
{
	//
	// Нити --- диспетчеру событий нельзя передать управление асинхронно
	//
	assert (_f != sched);
	assert (_f && !fiber_is_zombie (_f) && !fiber_is_cancelled (_f));

	//
	// Если заданная нить уже находится в списке ожидающих асинхронной
	// передачи управления, то ничего не делаем
	//
	if (_f->wake != g_fiber_wake_nil)
		return 0;

#ifdef FIBER_DEBUG
	say_debug ("%s: %i/%s arg:%p", __func__, _f->fid, _f->name, _arg);
#endif

	//
	// Чтобы быть помещённой в список ожидающих асинхронной передачи управления
	// нить не может находится в списке, связанном через wake_link (например
	// находится в списке ожидающих освобождения блокировки)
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

	//
	// Уменьшаем интервал накопления событий ввода/вывода библиотекой libev
	// для того, чтобы ускорить запуск асинхронной передачи управления
	//
	fiber_wake_zero_io_collect_interval ();

	return 1;
}

int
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
		return 0;

	//
	// Иначе нить ожидает асинхронной передачи управления через очередь
	// fiber_wake, удаляем её оттуда
	//
	assert (_f->wake_link.tqe_prev);
	TAILQ_REMOVE (&g_wake_list, _f, wake_link);
	--g_wake_list_count;

	_f->wake = (void*)g_fiber_wake_nil;
	_f->wake_link.tqe_prev = NULL;

	return 1;
}

int
fiber_sleep (double _timeout)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_zombie (fiber) && !fiber_is_cancelled (fiber));

	ev_timer timeout = { .coro = 1 };
	ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
	if (_timeout > 0.0)
		ev_timer_start (&timeout);

	void* w = yield ();

	fiber_wake_cancel (fiber);
	ev_timer_stop (&timeout);

	if (!w)
		return -1;
	if (w == &timeout)
		return 0;

	@throw (id)w;
}

int
fiber_idle ()
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_zombie (fiber) && !fiber_is_cancelled (fiber));

	//
	// Используем ev_prepare. Попытка использовать ev_idle привела к тому,
	// что функция, повисшая на fiber_idle никогда не получала управления
	// обратно из-за большого потока событий в цикле их обработки
	//
	ev_prepare idle = { .coro = 1 };
	ev_prepare_init (&idle, (void*)fiber);

	//
	// Пропускаем один цикл обработки событий. То есть по факту idle
	// работает как fiber_sleep, но только не по времени, а по количеству
	// циклов обработки событий
	//
	// Так сделано, чтобы дать возможность поработать другим нитям (в
	// частности ввода/вывода) до того, как управление вернётся данной
	// нити
	//
	for (int i = 0; i < 2; ++i)
	{
		ev_prepare_start (&idle);
		void* w = yield ();
		ev_prepare_stop (&idle);

		//
		// На случай, если данной нити передали управление через fiber_wake,
		// но до реального запуска сработал ещё и prepare
		//
		fiber_wake_cancel (fiber);
		//
		// Если пришёл сигнал о прерывании, то сразу завершаем ожидание
		//
		if (!w)
			return -1;
		//
		// Если пришло неизвестное событие, то тоже сразу прерываемся
		// выбросом исключения
		//
		if (w != &idle)
			@throw (id)w;
	}

	//
	// Два раза сработало idle событие
	//
	return 0;
}

int
fiber_io_ready (int _fd, int _events, double _timeout)
{
	assert (_fd >= 0);
	assert (_events != 0);
	assert (fiber != sched);
	assert (fiber && !fiber_is_zombie (fiber) && !fiber_is_cancelled (fiber));

	ev_io io = { .coro = 1 };
	ev_io_init (&io, (void*)fiber, _fd, _events);
	ev_io_start (&io);

	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
	if (_timeout > 0.0)
		ev_timer_start (&timeout);

	void* w = yield ();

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
wait_for_child (pid_t _pid)
{
	assert (fiber != sched);
	assert (fiber && !fiber_is_zombie (fiber) && !fiber_is_cancelled (fiber));

	ev_child child = { .coro = 1 };
	ev_child_init  (&child, (void*)fiber, _pid, 0);
	ev_child_start (&child);

	void* w = yield ();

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
 * @brief Получить указатель на нить по её идентификатору
 */
static struct Fiber*
fid2fiber (uint32_t _fid)
{
	u32 k = mh_i32_get (g_fibers_registry, _fid);
	if (k == mh_end (g_fibers_registry))
		return NULL;
	return mh_i32_value (g_fibers_registry, k);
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
		@catch (id)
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
		free (c);
	}

	//
	// Освобождаем объекты в текущем блоке нити, которые были созданы после
	// заданной точки в нём
	//
	autorelease_chain_to (_f->autorelease.current, _pool->pos);
}

/**
 * @brief Установить нить в начальное состояние
 *
 * Выполняет начальную инициализацию и сброс памяти для нити. Используется
 * и при создании новых нитей и при переводе нитей в режим "зомби".
 */
static void
fiber_reset (struct Fiber* _f)
{
	assert (_f);

	//
	// Инициализация пула памяти нити
	//
	if (!_f->pool)
	{
		struct palloc_config pool_cfg = {.name = _f->name};
		_f->pool = palloc_create_pool (pool_cfg);
	}

	//
	// Инициализация списка автоосвобождения объектов
	//
	if (!_f->autorelease.current)
	{
		_f->autorelease.top.prev = &_f->autorelease.top;
		_f->autorelease.current  = &_f->autorelease.top;
	}

	//
	// Инициализация интерпретаторов для нити
	//
#if CFG_lua_path
	extern void lua_fiber_init (struct Fiber*);
	if (!_f->L)
		lua_fiber_init (_f);
#endif
#if CFG_caml_path
	if (fiber->ML.last_retaddr == 0)
		fiber->ML.last_retaddr = 1;
#endif

	//
	// Инициализируем значение для асинхронной передачи управления
	//
	_f->wake = (void*)g_fiber_wake_nil;

	//
	// Сбрасываем все установленные флаги
	//
	_f->flags = 0;

	//
	// Полностью чистим память нити
	//
	struct autorelease_pool top = {.chain = &_f->autorelease.top, .pos = 0};
	autorelease_for (_f, &top);
	prelease (_f->pool);
}

/**
 * @brief Перевести нить в режим "зомби"
 */
static void
fiber_zombificate (struct Fiber* _f)
{
	assert (_f != sched);
	assert (_f && !fiber_is_zombie (_f));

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
	// Полностью чистим ресурсы для заданной нити
	//
	fiber_reset (_f);

	//
	// Сбрасываем в начальные значения параметры запуска нити
	//
	palloc_name (_f->pool, "zombi_fiber");
	_f->name = "zombi_fiber";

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
		@catch (id)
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
		new = [Fiber alloc];
		if (!oc_coro_create (&new->coro, fiber_loop, NULL))
			panic_syserror ("fiber_create");
		fiber_reset (new);
		SLIST_INSERT_HEAD (&g_fibers, new, fiber_link);

		++g_fibers_count;
	}

	new->name = _name;
	palloc_name (new->pool, new->name);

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
	while (fid2fiber (g_last_used_fid) != NULL);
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
	// размера области данных
	//
	size_t* np = palloc (fiber->pool, _ns + sizeof (size_t));
	//
	// Сохраняем размер области данных в начале блока
	//
	*np = _ns;

	//
	// Копируем данные из предыдущего блока в новый
	//
	if (op)
		memcpy ((void*)(np + 1), (void*)(op + 1), MIN (*op, *np));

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
fiber_destroy_all ()
{
	//
	// Переводим в режим "зомби" все активные нити, кроме вызвавшей данную
	// функцию, чтобы максимально освободить ресурсы
	//
	Fiber* fb;
	SLIST_FOREACH (fb, &g_fibers, fiber_link)
	{
		//
		// Нить-диспетчер не останавливается, так как её нет в списке g_fibers
		//
		assert (fb != sched);

		//
		// Не останавливаем нить, которая вызвала данную функцию
		//
		if (fb == fiber)
			continue;

		//
		// Пока для нити установлен флаг критической секции постоянно
		// передаём ей управление
		//
		while (fb->flags&FIBER_FLAGS_CRITICAL_D)
			resume (fb, NULL);

		//
		// Если нить всё ещё активна, то переводим её в состояние
		// "зомби", освобождая часть ресурсов
		//
		if (!fiber_is_zombie (fb))
			fiber_zombificate (fb);
	}

	//
	// Для всех "зомби"
	//
	while (!SLIST_EMPTY (&g_fibers_zombie))
	{
		//
		// Извлекаем из списка "зомби" очередную нить
		//
		Fiber* zmb = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE_HEAD (&g_fibers_zombie, zombie_link);

		//
		// Освобождаем все оставшиеся у нити ресурсы
		//
		palloc_destroy_pool (zmb->pool);
		oc_coro_destroy (&zmb->coro);

		//
		// Удаляем нить из общего списка нитей и удаляем её саму
		//
		SLIST_REMOVE (&g_fibers, zmb, Fiber, fiber_link);
		[zmb free];
	}
}

void
fiber_flags_add (struct Fiber* _f, u32 _flags)
{
	assert (_f && !fiber_is_zombie (_f));
	assert ((_f->flags&_flags) == 0);

	_f->flags |= _flags;
}

void
fiber_flags_remove (struct Fiber* _f, u32 _flags)
{
	assert (_f);
	assert ((_f->flags&_flags) == _flags);

	_f->flags &= ~_flags;
}

void
fiber_info (struct tbuf* _out)
{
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
fiber_recv (int _fd, struct tbuf* _rbuf)
{
	ssize_t r;
	for (;;)
	{
		tbuf_ensure (_rbuf, 16*1024);
		if ((r = tbuf_recv (_rbuf, _fd)) <= 0)
		{
			if (r < 0)
			{
				if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				{
					//
					// Бесконечно ждём появления данных на сокете. Если ожидание
					// было прервано с помощью resume (..., NULL), то завершаем
					// приём данных с последним результатом
					//
					if (fiber_io_ready (_fd, EV_READ, 0) < 0)
						break;
					continue;
				}

				say_syserror ("%s: read", __func__);
			}

			else if (r == 0)
			{
				say_warn ("%s: fd:%i eof", __func__, _fd);
			}
		}

		break;
	}

	return r;
}

ssize_t
fiber_read (int _fd, void* _buf, size_t _size)
{
	ssize_t done = 0;
	while (done < _size)
	{
		ssize_t r;
		if ((r = read (_fd, _buf + done, _size - done)) <= 0)
		{
			if (r < 0)
			{
				if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				{
					//
					// Бесконечно ждём появления данных на сокете. Если ожидание
					// было прервано с помощью resume (..., NULL), то завершаем
					// приём данных с последним результатом
					//
					if (fiber_io_ready (_fd, EV_READ, 0) < 0)
						break;
					continue;
				}

				say_syserror ("%s: read", __func__);
			}

			else if (r == 0)
			{
				say_warn ("%s: fd:%i eof", __func__, _fd);
			}

			break;
		}

		done += r;
	}

	return done;
}

ssize_t
fiber_write (int _fd, const void* _buf, size_t _size)
{
	ssize_t done = 0;
	while (done < _size)
	{
		ssize_t r;
		if ((r = write (_fd, _buf + done, _size - done)) < 0)
		{
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
			{
				//
				// Бесконечно ждём готовности сокета для отправки данных. Если
				// ожидание было прервано с помощью resume (..., NULL), то
				// завершаем приём данных с последним результатом
				//
				if (fiber_io_ready (_fd, EV_WRITE, 0) < 0)
					break;
				continue;
			}

			say_syserror ("%s: write", __func__);
			break;
		}

		done += r;
	}

	return done;
}

ssize_t
fiber_writev (int _fd, struct netmsg_head* _wbuf)
{
	ssize_t done = 0;
	while (_wbuf->bytes > 0)
	{
		ssize_t r;
		if ((r = netmsg_writev (_fd, _wbuf)) < 0)
		{
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
			{
				//
				// Бесконечно ждём готовности сокета для отправки данных. Если
				// ожидание было прервано с помощью resume (..., NULL), то
				// завершаем приём данных с последним результатом
				//
				if (fiber_io_ready (_fd, EV_WRITE, 0) < 0)
					break;
				continue;
			}

			say_syserror ("%s: write", __func__);
			break;
		}

		done += r;
	}

	return done;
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
	fiber = sched = [Fiber alloc];
	sched->fid  = 1;
	sched->name = _sched_name ?: "sched";
	fiber_reset (sched);

	//
	// Идентификаторы остальных нитей начинаются с 101
	//
	g_last_used_fid = 100;

	//
	// Настраиваем запуск функций обслуживания подсистемы
	//
	ev_prepare_init (&g_wake_up, (void*)fiber_wake_up);
	ev_set_priority (&g_wake_up, -1);
	ev_prepare_start (&g_wake_up);
	ev_async_init (&g_wake_unzero_io_collect_interval, (void*)unzero_io_collect_interval);
	ev_async_start (&g_wake_unzero_io_collect_interval);
	ev_check_init (&g_wake_unzero_io_collect_interval_check, (void*)fiber_wake_unzero_io_collect_interval_disable);
	ev_check_start (&g_wake_unzero_io_collect_interval_check);

	//
	// Инициализация интерпретаторов выполняется в самом конце, так как там
	// могут использоваться функции, которые требуют уже инициализированной
	// подсистемы управления нитями
	//
#if CFG_lua_path
	extern void luaO_init ();
	luaO_init ();
#endif

#if CFG_caml_path
	extern void fiber_caml_init ();
	fiber_caml_init ();
#endif

	//
	// Регистрируем статистику по нитям
	//
	stat_register_any ("fiber", fiber_stat_cb, NULL, g_fiber_stat_ops, nelem (g_fiber_stat_ops));

	say_debug ("%s: done", __func__);
}

struct Fiber*
current_fiber ()
{
	return fiber;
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
	// Текущий блок в списке автоосвобождения объектов
	//
	struct autorelease_chain* current = fiber->autorelease.current;
	assert (current->cnt <= nelem (current->objs));

	//
	// Если текущий блок полностью заполнен, то создаём новый и добавляем
	// в начало списка (полную очистку нового блока гарантирует xcalloc)
	//
	if (current->cnt == nelem (current->objs))
	{
		struct autorelease_chain* c = xcalloc (1, sizeof (struct autorelease_chain));
		c->prev = current;
		current = c;
	}

	//
	// Добавляем объект в следующую свободную позицию блока
	//
	return current->objs[current->cnt++] = obj;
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
	palloc_cutoff (fiber->pool);
}

void
autorelease_top ()
{
	struct autorelease_pool top = {.chain = &fiber->autorelease.top, .pos = 0};
	autorelease_pop (&top);
}

@implementation Fiber
-(void)
setValue:(id)_val
{
	assert ((self->flags&FIBER_FLAGS_VALUE_D) == 0);

	fiber_flags_add (self, FIBER_FLAGS_VALUE_D);
	fiber_wake (self, _val);
}

-(void)
setError:(id)_err
{
	assert ((self->flags&FIBER_FLAGS_VALUE_D) == 0);

	fiber_wake (self, _err);
}

-(id)
yield
{
	id res = yield ();

	fiber_wake_cancel (self);
	if (self->flags&FIBER_FLAGS_VALUE_D)
	{
		if (res)
			[res autorelease];

		fiber_flags_remove (self, FIBER_FLAGS_VALUE_D);
		return res;
	}

	@throw res;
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
	// передачи управления
	//
	assert (!fiber->wake_link.tqe_prev);

	//
	// Добавляем себя в конец списка нитей, ожидающих разблокировку
	//
	TAILQ_INSERT_TAIL (&_lock->waiters, fiber, wake_link);

	//
	// Здесь нас может прервать не только rwbroadcast, но и неопределённое
	// количество других событий
	//
	void* w = yield ();
	assert (fiber && !fiber_is_zombie (fiber));

	//
	// Если это не сигнал от rwbroadcast, то выбрасываем исключение, чтобы
	// ожидающая блокировки функция могла среагировать на данную ситуацию
	//
	if (w != g_rwlock_msg)
	{
		//
		// В случае передачи управления не через rwbroadcast данная нить
		// должна находиться либо в списке ожидающих разблокировки либо
		// в списке ожидающих асинхронной передачи управления (второе
		// возможно если какое-то событие вклинилось между rwbroadcast
		// и запуском асинхронной передачи управления данной нити)
		//
		assert (fiber->wake_link.tqe_prev);

		//
		// Сначала вычищаем себя из списка асинхронной передачи управления.
		// Если в этом списке данной нити нет, то значит она находится в
		// списке нитей, ожидающих разблокировки
		//
		// У очереди асинхронной передачи управления есть свой способ
		// определения нахождения нити в очереди не зависящий от wake_link,
		// поэтому данную проверку используем первой
		//
		if (!fiber_wake_cancel (fiber))
		{
			TAILQ_REMOVE (&_lock->waiters, fiber, wake_link);
			fiber->wake_link.tqe_prev = NULL;
		}

		//
		// Выбрасываем исключение с передачей в качестве параметра того,
		// что вернул yield. В данном случае это не указатель на объект,
		// а просто некий параметр, который вызывающая функция может как-то
		// интерпретировать (например проверить на NULL или на сработавший
		// таймер при реализации захвата блокировки с таймаутом)
		//
		@throw (id)w;
	}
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
	//
	// Переносим список во временный, так как нити могут снова добавлять
	// себя в список ожидающих разблокировки
	//
	// На самом деле это не обязательно, так как передача управления нитям
	// будет выполняться асинхронно и до тех пор, пока весь список не будет
	// обработан в него никто не добавится, но для гарантии делаем, поскольку
	// это почти ничего не стоит из-за реализации TAILQ_CONCAT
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
		assert (f);

		TAILQ_REMOVE (&waiters, f, wake_link);
		f->wake_link.tqe_prev = NULL;

		if (!fiber_wake (f, (void*)g_rwlock_msg))
			panic ("%s: can't add fiber %s into wake queue", __func__, f->name);
	}
}

void
wlock (struct rwlock* _lock)
{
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
