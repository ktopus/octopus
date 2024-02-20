/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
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

static struct SFiber g_fibers;
static struct SFiber g_fibers_zombie;

struct Fiber* sched = nil;
#ifdef THREADS
__thread struct Fiber *fiber = nil;
__thread int coro_switch_cnt;
#else
struct Fiber* fiber = nil;
int coro_switch_cnt;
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
TAILQ_HEAD(, Fiber) g_wake_list;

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
static const char* g_fiber_create_dummy_msg = "fiber create dummy msg";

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
static const char* g_rwlock_dummy_msg = "rwlock dummy msg";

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
fiber_resume (struct Fiber* _callee, void* _w)
#else
resume (struct Fiber* _callee, void* _w)
#endif
{
	assert (_callee != sched);
	assert (_callee != fiber);
	assert (!_callee->caller);

	Fiber* caller = fiber;
	_callee->caller = caller;
	_callee->coro.w = _w;
	fiber = _callee;

	oc_coro_transfer (&caller->coro.ctx, &_callee->coro.ctx);
}

void*
#ifdef FIBER_DEBUG
fiber_yield (void)
#else
yield (void)
#endif
{
	assert (fiber->caller);
	assert ((fiber->caller == sched) || fiber->caller->f);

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
	assert (_f);
	assert (_f != sched);

	return (_f != fiber) && !_f->caller;
}

void
fiber_cancel (struct Fiber** _f)
{
	assert (_f);

	//
	// Если нить запущена
	//
	if (*_f)
	{
		//
		// Запоминаем текущее значение
		//
		Fiber* f = *_f;

		//
		// Устанавливаем признак необходимости завершиться для нити
		//
		*_f = nil;

		//
		// Если нить не находится в цепочке передачи управления для данной
		// нити, то прерываем её с помощью resume (..., NULL), иначе она
		// должна отреагировать на установку *_f в nil, когда ей управление
		// вернётся обратно
		//
		if (on_yield (f))
			resume (f, NULL);
	}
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
	// Данная процедура может вызываться только из нити --- диспетчера событий
	//
	assert (fiber == sched);

	//
	// Очередь обрабатывается не более 10 раз или пока не будет полностью
	// обработана
	//
	for (int i = 0; (i < 10) && !TAILQ_EMPTY (&g_wake_list); ++i)
	{
		//
		// Помещаем нить --- диспетчер событий в конец очереди. Так как она
		// не может появиться в этой очереди сама, то будет служить маркером
		// завершения одной итерации обработки, поскольку запускаемые асинхронно
		// нити могут сами себя помещать обратно и без этого маркера мы не
		// сможем точно разграничить итерации обработки очереди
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
			// Запускаем нить с передачей ей заданного аргумента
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
	_f->wake = (void*)g_fiber_wake_nil;
	_f->wake_link.tqe_prev = NULL;

	return 1;
}

int
fiber_sleep (double _timeout)
{
	assert (fiber != sched);

	ev_timer timeout = { .coro = 1 };
	if (_timeout > 0.0)
	{
		ev_timer_init  (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	void* w = yield ();

	fiber_wake_cancel (fiber);
	if (_timeout > 0.0)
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

	ev_io io = { .coro = 1 };
	ev_io_init (&io, (void*)fiber, _fd, _events);
	ev_io_start (&io);

	ev_timer timeout = {.coro = 1};
	if (_timeout > 0.0)
	{
		ev_timer_init (&timeout, (void*)fiber, _timeout, 0);
		ev_timer_start (&timeout);
	}

	void* w = yield ();

	fiber_wake_cancel (fiber);
	if (_timeout > 0.0)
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
	ev_child child = { .coro = 1 };
	ev_child_init (&child, (void*)fiber, _pid, 0);
	ev_child_start (&child);

	void* w = yield ();

	fiber_wake_cancel (fiber);
	ev_child_stop (&child);

	if (w == &child)
		return WEXITSTATUS (child.rstatus);
	if (!w)
		return 0xff00;
	return 0xff01;
}

/**
 * @brief Зарегистрировать активную нить
 */
static void
register_fid (struct Fiber* _fiber)
{
	mh_i32_put(g_fibers_registry, _fiber->fid, _fiber, NULL);
}

/**
 * @brief Отменить регистрацию активной нити
 */
static void
unregister_fid (struct Fiber* _fiber)
{
	mh_i32_remove(g_fibers_registry, _fiber->fid, NULL);
}

/**
 * @brief Получить указатель на нить по её идентификатору
 */
static struct Fiber*
fid2fiber (int _fid)
{
	u32 k = mh_i32_get (g_fibers_registry, _fid);
	if (k == mh_end (g_fibers_registry))
		return NULL;
	return mh_i32_value (g_fibers_registry, k);
}

/**
 * @brief Инициализация нити
 *
 * Данная инициализация должна выполняться как для заново созданных нитей, так и
 * для нитей, извлечённых из пула zombie.
 */
static void
fiber_alloc (struct Fiber* _fiber)
{
	if (!_fiber->pool)
		_fiber->pool = palloc_create_pool ((struct palloc_config){.name = _fiber->name});

	if (!_fiber->autorelease.current)
	{
		_fiber->autorelease.current  = &_fiber->autorelease.top;
		_fiber->autorelease.top.prev = &_fiber->autorelease.top;
	}

#if CFG_lua_path
	extern void lua_fiber_init (struct Fiber*);
	if (!_fiber->L)
		lua_fiber_init (_fiber);
#endif
#if CFG_caml_path
	if (fiber->ML.last_retaddr == 0)
		fiber->ML.last_retaddr = 1;
#endif

	prelease (_fiber->pool);
}

void
fiber_gc ()
{
	autorelease_top ();

	if (palloc_allocated (fiber->pool) < 128 * 1024)
		return;

	palloc_gc (fiber->pool);
}

static void
fiber_zombificate (struct Fiber* _f)
{
	autorelease_top ();
	palloc_name (_f->pool, "zombi_fiber");
	_f->name = "zombi_fiber";
	_f->f = NULL;
	unregister_fid (_f);
	_f->fid = 0;
	fiber_alloc (_f);

	SLIST_INSERT_HEAD (&g_fibers_zombie, _f, zombie_link);
}

static void
fiber_loop (void* _data _unused_)
{
	for (;;)
	{
		assert (fiber);
		assert (fiber->f);
		assert (fiber->fid != 0);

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
		// Помещаем нить в пул zombie
		//
		fiber_zombificate (fiber);

		//
		// Отдаём управление диспетчеру, он нас запустит снова, как только
		// переведёт нас в разряд рабочих нитей. На assert гарантируем, что
		// нас здесь может запустить только fiber_create
		//
		void* w = yield ();
		assert (w == g_fiber_create_dummy_msg);
		(void)w;
	}
}

//
// Нить никогда не удаляется, только переводится в пул zombie
//
struct Fiber*
fiber_create (const char* _name, void (*_f)(va_list va), ...)
{
	Fiber* new = NULL;

	if (!SLIST_EMPTY (&g_fibers_zombie))
	{
		new = SLIST_FIRST (&g_fibers_zombie);
		SLIST_REMOVE_HEAD (&g_fibers_zombie, zombie_link);
	}
	else
	{
		new = [Fiber alloc];
		if (!octopus_coro_create (&new->coro, fiber_loop, NULL))
			panic_syserror ("fiber_create");

		fiber_alloc (new);
		SLIST_INSERT_HEAD (&g_fibers, new, link);
	}

	new->wake   = (void*)g_fiber_wake_nil;
	new->ushard = -1;
	new->name   = _name;
	palloc_name (new->pool, _name);

	//
	// fids from 0 to 100 are reserved
	//
	do
		++g_last_used_fid;
	while ((g_last_used_fid <= 100) || (fid2fiber (g_last_used_fid) != NULL));

	new->fid = g_last_used_fid;
	register_fid (new);

	//
	// Запускаем нить с передачей специального параметра для контроля
	//
	new->f = _f;
	va_start (new->ap, _f);
	resume (new, (void*)g_fiber_create_dummy_msg);
	va_end (new->ap);

	//
	// Проверяем, что нам вернули управление переводом запущенной нити в статус
	// zombie. То есть вызванная функция сама не вызвала yield и нить по сути не
	// запустилась, хотя и отработала
	//
	if (new->fid == 0)
		return NULL;

	//
	// Новая нить запустилась и повисла где-то на ожидании событий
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

void
fiber_destroy_all ()
{
	Fiber* fb;
	Fiber* tmp;
	SLIST_FOREACH_SAFE (fb, &g_fibers, link, tmp)
	{
		assert (fb != sched);

		//
		// Не останавливаем нить, которая вызвала данную функцию
		//
		if (fb == fiber)
			continue;

		//
		// Не останавливаем нити --- диспетчеры событий
		//
		// FIXME: вообще-то такие нити не добавляются в список нитей, так как
		//        по сути являются представлением основного процесса. Так что
		//        зачем нужна подобная проверка мне не понятно
		//
		// FIXME: раньше здесь была проверка на f->name && (strcmp (f->name, "sched") == 0),
		//        но я не понял, нафига эта сложность нужна
		//
//		if (fb == sched)
//			continue;

		//
		// Остальные нити останавливаем без передачи им управления
		//
		palloc_destroy_pool (fb->pool);
		octopus_coro_destroy (&fb->coro);
		[fb free];
	}
}

void
fiber_info (struct tbuf* _out)
{
	tbuf_append_lit (_out, "fibers:"CRLF);

	Fiber* fiber;
	SLIST_FOREACH (fiber, &g_fibers, link)
	{
		void* stack_top = fiber->coro.stack + fiber->coro.stack_size;

		tbuf_printf (_out, "  - fid: %4i"CRLF, fiber->fid);
		tbuf_printf (_out, "    name: %s"CRLF, fiber->name);
		tbuf_printf (_out, "    stack: %p"CRLF, stack_top);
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
				say_debug ("%s: fd:%i eof", __func__, _fd);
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
	while (done  < _size)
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
				say_debug ("%s: fd:%i eof", __func__, _fd);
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

void
fiber_init (const char* _sched_name)
{
	SLIST_INIT (&g_fibers);
	SLIST_INIT (&g_fibers_zombie);
	TAILQ_INIT (&g_wake_list);

	g_fibers_registry = mh_i32_init (xrealloc);

	sched = [Fiber alloc];
	sched->fid = 1;
	sched->name = _sched_name ?: "sched";
	sched->ushard = -1;
	fiber_alloc (sched);

	fiber = sched;
	g_last_used_fid = 100;

	ev_prepare_init (&g_wake_up, (void*)fiber_wake_up);
	ev_set_priority (&g_wake_up, -1);
	ev_prepare_start (&g_wake_up);
	ev_async_init (&g_wake_unzero_io_collect_interval, (void*)unzero_io_collect_interval);
	ev_async_start (&g_wake_unzero_io_collect_interval);
	ev_check_init (&g_wake_unzero_io_collect_interval_check, (void*)fiber_wake_unzero_io_collect_interval_disable);
	ev_check_start (&g_wake_unzero_io_collect_interval_check);

#if CFG_lua_path
	extern void luaO_init ();
	luaO_init ();
#endif

#if CFG_caml_path
	extern void fiber_caml_init ();
	fiber_caml_init ();
#endif

	say_debug ("fibers initialized");
}

struct Fiber*
current_fiber ()
{
	return fiber;
}

int
fiber_switch_cnt ()
{
	return coro_switch_cnt;
}

//
// ObjectiveC autorelease functions
//
id
autorelease (id obj)
{
	struct autorelease_chain* chain = fiber->autorelease.current;
	chain->objs[chain->cnt++] = obj;
	if (chain->cnt == AUTORELEASE_CHAIN_CAPA)
	{
		chain = xcalloc (1, sizeof(*chain));
		chain->prev = fiber->autorelease.current;
		fiber->autorelease.current = chain;
	}
	return obj;
}

static inline void
object_release (id _obj)
{
#ifdef OCT_OBJECT
	uintptr_t ptr = (uintptr_t)_obj;
	if ((ptr & 1) != 0)
	{
		ptr &= ~(uintptr_t)1;
		struct tnt_object* tnt = (void*)ptr;
		object_decr_ref (tnt);
	}
	else
#endif
	{
		[_obj release];
	}
}

void
autorelease_pop (struct autorelease_pool* _pool)
{
	struct autorelease_chain* prev;
	struct autorelease_chain* current = fiber->autorelease.current;

	u32 i;
	while (current != _pool->chain)
	{
		i = current->cnt;
		while(i)
		{
			--i;
			@try
			{
				object_release (current->objs[i]);
			}
			@catch(Error* e)
			{
				panic_exc (e);
			}
			@catch(id)
			{
				panic ("exception during autorelease");
			}
		}

		fiber->autorelease.current = prev = current->prev;
		assert (current != &fiber->autorelease.top);
		free (current);
		current = prev;
	}

	i = current->cnt;
	while(i > _pool->pos)
	{
		--i;
		@try
		{
			object_release (current->objs[i]);
		}
		@catch (Error* e)
		{
			panic_exc (e);
		}
		@catch (id)
		{
			panic("exception during autorelease");
		}
	}

	current->cnt = i;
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
	wake_flag = WAKE_VALUE;
	fiber_wake (self, [_val retain]);
}

-(void)
setError:(id)_err
{
	wake_flag = WAKE_ERROR;
	fiber_wake (self, [_err retain]);
}

-(id)
yield
{
	id res = nil;

	if (wake_flag != 0)
	{
		fiber_wake_cancel (self);
		res = wake;
	}
	else
	{
		res = yield ();
	}

	if (wake_flag == WAKE_VALUE)
	{
		wake_flag = 0;
		return [res autorelease];
	}

	if (wake_flag == WAKE_ERROR)
	{
		wake_flag = 0;
		@throw res;
	}

	panic ("unknown fiber wake flag %d", wake_flag);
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

	//
	// Если это не сигнал от rwbroadcast, то выбрасываем исключение, чтобы
	// ожидающая блокировки функция могла среагировать на данную ситуацию
	//
	if (w != g_rwlock_dummy_msg)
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

		if (!fiber_wake (f, (void*)g_rwlock_dummy_msg))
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
