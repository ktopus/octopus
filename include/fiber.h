/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2016 Yuriy Vostrikov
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
#ifndef FIBER_H
#define FIBER_H

#include <util.h>
#include <coro.h>
#include <objc.h>
#include <cfg/defs.h>

#include <third_party/queue.h>

#include <stdint.h>
#include <stdbool.h>
#include <unistd.h>
#include <sys/uio.h>
#include <stdarg.h>

struct tbuf; /* forward declaration */

#ifdef THREADS
extern __thread struct Fiber* fiber;
#else
extern struct Fiber* fiber;
#endif

/**
 * @brief Нить, в рамках которой выполняется обработка событий
 *
 * На процесс может существовать только одна такая нить. Данная нить является
 * псевдо-нитью, так как для неё не определена функция, которая в ней выполняется.
 * Она определяет контекст, в котором работает основная программа.
 */
extern struct Fiber* sched;

@interface Fiber : Object <Waiter> {
@public
	struct octopus_coro coro;
	struct Fiber *caller;
	struct palloc_pool *pool;
	uint32_t fid;

	SLIST_ENTRY(Fiber) link, zombie_link, worker_link;
	TAILQ_ENTRY(Fiber) wake_link;
	void *wake;
	enum {WAKE_VALUE=1, WAKE_ERROR} wake_flag;
	int   ushard;
	void *txn;

#if CFG_lua_path
	struct lua_State *L;
#endif
#if CFG_caml_path
	struct caml_state {
		char * top_of_stack;          /* Top of stack for this thread (approx.) */
		char * bottom_of_stack;       /* Saved value of caml_bottom_of_stack */
		uintptr_t last_retaddr;         /* Saved value of caml_last_return_address */
		intptr_t * gc_regs;              /* Saved value of caml_gc_regs */
		char * exception_pointer;     /* Saved value of caml_exception_pointer */
		struct caml__roots_block * local_roots; /* Saved value of local_roots */

		int backtrace_pos;            /* Saved backtrace_pos */
		void ** backtrace_buffer;    /* Saved backtrace_buffer */
		intptr_t backtrace_last_exn;     /* Saved backtrace_last_exn (root) */
	} ML;
#endif
	struct {
		struct autorelease_chain *current;
		struct autorelease_chain top;
	} autorelease;

	const char *name;
	void (*f)(va_list ap);
	va_list ap;
}
- (void) setValue: (id)val;
- (void) setError: (id)err;
- (id) yield;
@end

/**
 * @brief Инициализация подсистемы управления нитями
 */
void fiber_init (const char* _sched_name);

/**
 * @brief Создать нить с заданной функцией и набором параметров
 */
struct Fiber* fiber_create (const char *_name, void (*_f)(va_list va), ...);

/**
 * @brief Принудительно прервать все нити, кроме той, которая вызвала данную
 *        функцию и псевдо-нити диспетчеризации событий
 */
void fiber_destroy_all ();

/**
 * @brief Ожидание завершения заданного дочернего процесса
 */
int wait_for_child (pid_t _pid);

#ifdef FIBER_EV_DEBUG
void fiber_ev_cb (const char* _p, struct Fiber* _to, void* _arg);
#endif

#ifdef FIBER_DEBUG
void fiber_resume (struct Fiber* _callee, void* _w);
void* fiber_yield (void);

#define resume(_callee, _w)                                                             \
	({                                                                                  \
		Fiber* __0_callee = _callee;                                                    \
		void*  __0_w      = _w;                                                         \
		say_info ("resume: %i/%s -> %i/%s arg:%p",                                     \
					fiber->fid, fiber->name, __0_callee->fid, __0_callee->name, __0_w); \
		fiber_resume (__0_callee, __0_w);                                               \
	})

#define yield()                                               \
	({                                                        \
		say_debug ("yield: %i/%s -> %i/%s",                   \
					fiber->fid, fiber->name,                  \
					fiber->caller->fid, fiber->caller->name); \
		void* yield_ret = fiber_yield ();                     \
		say_info ("yield: return arg:%p", yield_ret);        \
		yield_ret;                                            \
	})
#else

/**
 * @brief Синхронная передача управления заданной нити с заданным параметром
 *
 * После завершения нити, которой передано управление или явном вызове в ней
 * yield управление вернётся обратно в точку вызова resume.
 *
 * Нитям нельзя передавать управление рекурсивно. То есть если нить получила
 * управление с помощью resume или от нити --- диспетчера событий (sched) и
 * затем передала управление другой нити с помощью resume, то такой нити нельзя
 * опять передать управление с помощью resume. Необходимо, чтобы она сначала
 * получила управление обратно в точке вызова resume с помощью yiled и сама
 * вернула управление с помощью yield, то есть перешла в режим ожидания событий.
 *
 * Проверить в каком режиме ожидания находится заданная нить --- ожидания
 * события или возврата управления по yield можно с помощью функции on_yield.
 */
void resume (struct Fiber* _callee, void* _w);

/**
 * @brief Отдать управление и ждать обратной передачи от нити управления
 *        событиями или с помощью resume
 *
 * В качестве результата будет возвращён либо указатель на событие, которое
 * вызвало передачу управления либо параметр вызова из resume.
 */
void* yield (void);
#endif

/**
 * @brief Проверить, находится ли заданная нить на ожидании события или нет
 *
 * Управление нитям передаётся из цикла обработки событий или с помощью resume.
 * После передачи управления по resume управление должно вернуться к вызвавшей
 * нити в эту же точку, поэтому снять нить с точки передачи управления по resume
 * другим способом нельзя, только вернув ей управление по yield и перейдя в режим
 * ожидания событий.
 *
 * Проверять данное состояние можно только для нитей, отличных от sched, так
 * как для sched данное состояние не определено.
 *
 * Если нить проверяет сама себя с помощью данной функции, то она всегда даст
 * false, так как нить находится в работе, а значит получила управление и точно
 * не висит на ожидании событий.
 */
bool on_yield (struct Fiber* _f);

/**
 * @brief Прервать нить, указатель на которую находится в заданной переменной,
 *        со сбросом данной переменной в nil
 *
 * Общим способом прерывания нити принята передача ей управления с помощью
 * resume (..., NULL) с одновременной установкой какой-то переменной, в которой
 * запомнен указатель на неё, в nil. Нить должна корректно реагировать на оба
 * способа прерывания, так как в случае прерывания нити из последовательности
 * передачи управления с помощью resume вызывать resume для нити, уже находящейся
 * в данной цепочке, нельзя (см. комментарии к on_yield).
 *
 * @warning В некоторых случаях прерывание нити с помощью resume (..., NULL)
 *          используется для выполнения какого-то действия вне очереди. Например
 *          такой приём используется для принудительного запуска процедуры
 *          перевыборов в RAFT-модуле. Для различения прерывания и принудительного
 *          запуска как раз используется сброс указателя на нить в nil.
 */
void fiber_cancel (struct Fiber** _f);

/**
 * @brief Поместить заданную нить в список ожидающих асинхронной передачи
 *        управления с заданным параметром
 */
int fiber_wake (struct Fiber* _f, void* _arg);

/**
 * @brief Удалить нить из списка ожидающих асинхронной передачи управления
 *
 * Данная функция может безопасно вызываться и для нитей, не находящихся в
 * этом списке.
 *
 * Хорошей практикой будет всегда вызывать fiber_cancel_wake после yield. Это
 * гарантирует поведение программы вне зависимости от того, как было передано
 * управление нити, синхронно или асинхронно. Данный метод можно не вызывать
 * только там, где есть гарантия, что нить не может быть вызвана асинхронно.
 */
int fiber_wake_cancel (struct Fiber* _f);

/**
 * @brief Очистить пул памяти нити
 */
void fiber_gc (void);

/**
 * @brief Минимальное время ожидания для таймера
 *
 * Прибито гвоздями, так как я пока не нашёл как получить доступ к
 * loop->backend_mintime. Для epoll данный параметр равен 1e-3 и это
 * максимальное значение для всех бакендов, поэтому его и используем.
 */
#define BACKEND_MINTIME 1e-3

/**
 * @brief Задержка выполнения нити на заданное время
 *
 * @return 0, если истёк таймаут, -1, если ожидание прервали с помощью
 *         resume (..., NULL)
 *
 * Если @a _timeout равен 0, то нить будет ждать бесконечно, пока не будет
 * явно прервана. В случае возникновения любого другого события кроме таймаута
 * и NULL будет выброшено исключение с передачей в качестве параметра указателя
 * на прервавшее ожидание события.
 */
int fiber_sleep (double _timeout);

/**
 * @brief Приостановить выполнение нити и отдать управление до начала
 *        одного из следующих циклов обработки событий
 *
 * @return 0, если ожидание завершилось, -1, если ожидание прервали с помощью
 *         resume (..., NULL)
 *
 * Данная функция реализована так, чтобы гарантировать возврат управления через
 * несколько циклов обработки событий вне зависимости от их потока. В случае
 * возникновения любого другого события кроме таймаута и NULL будет выброшено
 * исключение с передачей в качестве параметра указателя на прервавшее ожидание
 * события.
 */
int fiber_idle ();

/**
 * @brief Ожидание явного прерывания, готовности сокета для заданных событий
 *        или заданного таймаута
 *
 * @return 0, если истёк таймаут, -1, если ожидание прервали с помощью
 *         resume (..., NULL) или список возникших на сокете событий
 *
 * Если @a _timeout равен 0, то нить будет ждать либо явного прерывания, либо
 * готовности сокета для заданных событий. В случае возникновения любого другого
 * события кроме заданного события ввода/вывода, таймаута или NULL будет выброшено
 * исключение с передачей в качестве параметра указателя на прервавшее ожидание
 * события.
 */
int fiber_io_ready (int _fd, int _events, double _timeout);

/**
 * @brief Вывести информацию обо всех активных нитях в заданный буфер
 */
void fiber_info (struct tbuf* _out);

/**
 * @brief Текущая нить в контексте которой выполняется код
 */
struct Fiber* current_fiber ();

/**
 * @brief Текущий счётчик переключения контекста между нитями
 *
 * Может использоваться для контроля, что в процессе выполнения какого-то
 * кода не было переключения на другие нити.
 */
int fiber_switch_cnt ();

#ifdef THREADS
/* create and destroy fake fiber for working threads */
void fiber_create_fake(const char* name);
void fiber_destroy_fake();
#endif

//
// Преобъявление структуры, чтобы не тянуть *.h целиком
//
struct netmsg_head;

/**
 * @brief Прочитать данные из сокета в буфер
 *
 * Если данных нет, то нить повистен на ожидании прихода данных. Если данные есть,
 * то они будут добавлены в буфер и их размер будет возвращён как результат работы
 * функции. Буфер, при необходимости будет увеличен. Ошибки так же возвращаются
 * как результат работы функции. Ожидании нити может быть прервано с помощью
 * resume (..., NULL), в этом случае в качестве результата будет возвращён 0.
 */
ssize_t fiber_recv (int _fd, struct tbuf* _rbuf);

/**
 * @brief Прочитать данные заданного размера из сокета в буфер
 *
 * Если данных нет или ещё не прочитаны данные заданного размера (@a _count), то нить
 * повиснет на ожидании прихода данных. Возврат из функции произойдёт при ошибке или
 * при прерывании с помощью resume (..., NULL). В этом случае будет возвращено число
 * ранее прочитанных данных в буфере (< @a _count).
 */
ssize_t fiber_read (int _fd, void* _buf, size_t _count);

/**
 * @brief Записать данные заданного размера в сокет из буфера
 *
 * Если сокет не готов к приёму данных, то нить повиснет на ожидании готовности сокета.
 * Возврат из функции произойдёт при ошибке или при прерывании с помощью resume (..., NULL).
 * В этом случае будет возвращено число ранее прочитанных данных в буфере (< @a _count).
 */
ssize_t fiber_write (int _fd, const void *_buf, size_t _count);

/**
 * @brief Записать данные заданного размера в сокет из буфера
 *
 * Если сокет не готов к приёму данных, то нить повиснет на ожидании готовности сокета.
 * Возврат из функции произойдёт при ошибке или при прерывании с помощью resume (..., NULL).
 * В этом случае будет возвращено число ранее прочитанных данных в буфере (< @a _count).
 */
ssize_t fiber_writev (int _fd, struct netmsg_head* _head);

/**
 * @brief Исключительная/разделяемая блокировка
 */
struct rwlock {
	/**
	 * @brief Признак захвата исключительной блокировки заданной нитью
	 *
	 * Данную блокировку может захватить только одна нить.
	 */
	Fiber* writer;

	/**
	 * @brief Счётчик нитей, захвативших разделяемую блокировку
	 *
	 * Данную блокировку может захватить множество нитей.
	 */
	int readers;

	/**
	 * @brief Список нитей, ожидающих разблокировки
	 *
	 * Для некоторых задач (например сохранения записей на диске) нам требуется,
	 * чтобы разблокировка нитей шла в строго определённом порядке, поэтому
	 * используем TAILQ, а не SLIST и соответствующим образом реализовываем
	 * работу с блокировкой.
	 *
	 * Fiber не может одновременно висеть на rwlock и на wake, поэтому для
	 * включения в данный список используем поле wake_link из Fiber.
	 */
	TAILQ_HEAD(, Fiber) waiters;
};

/**
 * @brief Инициализация переменной при объявлении
 */
#define RWLOCK_INITIALISER(__rw_lock) {nil, 0, TAILQ_HEAD_INITIALIZER((__rw_lock).waiters)}

/**
 * @brief Инициализация ранее объявленной переменной
 */
#define RWLOCK_INIT(__rw_lock)                    \
	do                                            \
	{                                             \
		struct rwlock* __rw_lock_0 = (__rw_lock); \
												  \
		__rw_lock_0->writer = nil;                \
		__rw_lock_0->readers = 0;                 \
		TAILQ_INIT (&__rw_lock_0->waiters);       \
	}                                             \
	while (0)

/**
 * @brief Захватить исключительную блокировку
 *
 * В случае прерывания нити в процессе ожидания захвата блокировки будет
 * выброшено исключение, которому в качестве параметра будет передано то,
 * что вернулось на yield. Прерывание может быть любым, например с помощью
 * resume (..., NULL) или по заранее настроенному таймеру, если в течении
 * заданного времени не удалось захватить блокировку. Оно может делаться
 * как с помощью resume, так и fiber_wake, все такие ситуации обрабатываются
 * корректно.
 */
void wlock (struct rwlock* _lock);

/**
 * @brief Освободить исключительную блокировку
 */
void wunlock (struct rwlock* _lock);

/**
 * @brief Захватить разделяемую блокировку
 *
 * Прерывание ожидания захвата блокировки работает аналогично wlock.
 */
void rlock (struct rwlock* _lock);

/**
 * @brief Освободить разделяемую блокировку
 */
void runlock (struct rwlock* _lock);

#endif
