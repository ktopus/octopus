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
	_f->link_worker.sle_next = NULL;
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
 * @brief Доставка сигналов
 *
 * Гарантируется, что сигналы будут доставляться в том же порядке, что и были
 * помещены в эту очередь.
 */
static void
fiber_wakeup (void)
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
		assert (!sched->link_wake.tqe_prev);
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

			//
			// Удаляем её из списка ожидающих
			//
			TAILQ_REMOVE (&g_wake_list, f, link_wake);
			f->link_wake.tqe_prev = NULL;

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
			void* v = f->wake;
			f->wake = (void*)g_fiber_wake_nil;

			//
			// Передаём управление нити с заданным сообщением если не установлен
			// флаг CRITICAL или установлен флаг WAKE_FORCE
			//
			u32 flags = fiber_flags (f);
			if ((flags&FIBER_FLAGS_WAKEUP_FORCE) || !(flags&FIBER_FLAGS_CRITICAL))
			{
				//
				// Если установлен флаг завершения нити, то отправляемый сигнал
				// выбрасываем
				//
				if (!(flags&FIBER_FLAGS_IS_CANCELLED))
					fiber_resume (f, v);
			}
			//
			// Иначе перемещаем нить в конец очереди передачи сигналов,
			// передадим его позже, когда будет снят флаг CRITICAL
			//
			else
			{
				fiber_wake (f, v);
			}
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

bool
fiber_wake (struct Fiber* _f, void* _arg)
{
	assert (_f && !fiber_is_cancelled (_f));
	assert (_f != sched);

	//
	// Если нить уже находится в очереди на доставку сигнала
	//
	if (_f->wake != g_fiber_wake_nil)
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
	if (!_f->link_wake.tqe_prev)
	{
		TAILQ_INSERT_TAIL (&g_wake_list, _f, link_wake);
		++g_wake_list_count;
	}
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
	assert (_f->link_wake.tqe_prev);
	TAILQ_REMOVE (&g_wake_list, _f, link_wake);
	--g_wake_list_count;

	_f->wake = (void*)g_fiber_wake_nil;
	_f->link_wake.tqe_prev = NULL;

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

	void* w = fiber_yield ();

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
	int optval;

	//
	// Создаём сокет
	//
	int fd = socket (AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
	{
		say_syserror ("socket");
		return -3;
	}

	//
	// Переключаем его в неблокирующий режим
	//
	optval = 1;
	if (ioctl (fd, FIONBIO, &optval) < 0)
	{
		say_syserror ("ioctl");
		close (fd);
		return -3;
	}

	//
	// Устанавливаем переиспользование адреса
	//
	optval = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("setsockopt");
		close (fd);
		return -3;
	}

	//
	// Запускаем соединение с заданным адресом
	//
	if (connect (fd, (struct sockaddr*)_addr, sizeof (*_addr)) < 0)
	{
		if (errno != EINPROGRESS)
		{
			say_syserror ("connect");
			close (fd);
			return -3;
		}
	}

	//
	// Установку соединения (или ошибку) определяем по готовности сокета
	// для записи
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
	// Проверяем отсутствие ошибок соединения
	//
	socklen_t optlen = sizeof (optval);
	if (getsockopt (fd, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0)
	{
		say_syserror ("getsockopt");
		close (fd);
		return -3;
	}
	if (optval != 0)
	{
		errno = optval;
		say_syserror ("%s: connect", __func__);
		close (fd);
		return -3;
	}

	//
	// Настраиваем размер буфера для приёма данных. Внимание!!! При задании
	// маленького буфера приём данных начинает дико тормозить. Явное задание
	// размера буфера осталось исторически, сейчас и с настройками сокета
	// по умолчанию всё быстро работает
	//
	optval = 256*1024;
	if (setsockopt (fd, SOL_SOCKET, SO_RCVBUF, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (fd);
		return -3;
	}

	//
	// Настраиваем сохранение соединения после обмена данными
	//
	optval = 1;
	if (setsockopt (fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (fd);
		return -3;
	}

#ifdef HAVE_TCP_KEEPIDLE
	optval = 20;
	if (setsockopt (fd, IPPROTO_TCP, TCP_KEEPIDLE, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (fd);
		return -3;
	}

	optval = 3;
	if (setsockopt (fd, IPPROTO_TCP, TCP_KEEPCNT, &optval, sizeof (optval)) < 0)
	{
		say_syserror ("%s: setsockopt", __func__);
		close (fd);
		return -3;
	}
#endif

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
	// прерывании нитей в функции fiber_destroy_all могут прерываться и
	// нити ожидающие разблокировки и это нормально
	//
	fiber_wake_cancel (_f);

	//
	// Полностью чистим объекты
	//
	fiber_autorelease_top (_f);

	//
	// Освобождаем память
	//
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
		assert (!fiber->link_wake.tqe_prev);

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
		new->link_zombie.sle_next = NULL;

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
	while (!new->epoch)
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
	fiber_autorelease_top (fiber);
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
		SLIST_REMOVE_HEAD (&g_fibers_zombie, link_zombie);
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

	Fiber* fiber;
	SLIST_FOREACH (fiber, &g_fibers, link_fiber)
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
	// Настраиваем запуск функции обслуживания очереди асинхронной передачи
	// управления
	//
	ev_prepare_init (&g_wake_up, (void*)fiber_wakeup);
	ev_prepare_start (&g_wake_up);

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
	if (!oc_coro_create (&coro, fiber_loop, NULL))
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
	assert (!pool);

	--g_fibers_count;
	SLIST_REMOVE (&g_fibers, self, Fiber, link_fiber);

	oc_coro_destroy (&coro);
	return [super free];
}
@end

void
cond_signal (struct cond* _c, void* _v)
{
	assert (_c);

	struct fiber_consumer* c = TAILQ_FIRST (&_c->waiters);
	if (c)
		fiber_wake (c->fiber, _v);
}

void
cond_broadcast (struct cond* _c, void* _v)
{
	assert (_c);

	struct fiber_consumer* c;
	TAILQ_FOREACH (c, &_c->waiters, link)
		fiber_wake (c->fiber, _v);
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
	// Повисаем на ожидании сигнала о разблокировке отключив возможность
	// посылать нити сообщение и включив принудительную доставку сигналов
	// от fiber_signal_broadcast
	//
	fiber_flags_add (fiber, FIBER_FLAGS_CRITICAL|FIBER_FLAGS_WAKEUP_FORCE);
	void* sgn = cond_wait (&_lock->waiting, 0);
	assert (sgn == g_rwlock_sgn);
	fiber_flags_del (fiber, FIBER_FLAGS_CRITICAL|FIBER_FLAGS_WAKEUP_FORCE);
}

void
wlock (struct rwlock* _lock)
{
	//
	// Если нить встала на блокировку до того, как ей придёт уже находящийся
	// в очереди на отправку сигнал быть не должно, так как здесь будет
	// установлен флаг CRITICAL и доставка сигнала заблокируется пока не
	// данный флаг не будет очищен
	//
	// FIXME: в силу того, что снять теперь нить с ожидания может только
	//        *unlock с помощью fiber_wake, предыдущий сигнал гарантировано
	//        не будет доставлен из-за того, что будет перезаписан новым
	//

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

void
rlock (struct rwlock* _lock)
{
	assert (_lock->shared >= 0);
	assert (!fiber->link_wake.tqe_prev);

	//
	// Пока захвачена исключительная блокировка продолжаем ждать
	//
	while (_lock->exclusive)
		rwlock_wait (_lock);

	//
	// Захватываем разделяемую блокировку
	//
	++_lock->shared;
}

void
runlock (struct rwlock* _lock)
{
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
