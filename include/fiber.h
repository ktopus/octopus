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

extern coro_context *sched_ctx;
#ifdef THREADS
extern __thread struct Fiber *fiber;
#else
extern struct Fiber* fiber;
#endif
extern struct Fiber* sched; /* fiber running ev callbacks */
static inline bool is_sched(struct Fiber* fib) { return fib == sched; }
static inline bool not_sched(struct Fiber* fib) { return fib != sched; }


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

SLIST_HEAD(SFiber, Fiber);

extern struct SFiber fibers, zombie_fibers;

void fiber_init (const char* _sched_name);
struct Fiber* fiber_create (const char *_name, void (*_f)(va_list va), ...);
void fiber_destroy_all ();

/**
 * @brief Ожидание завершения заданного дочернего процесса
 */
int wait_for_child (pid_t _pid);

#ifdef FIBER_DEBUG
void fiber_resume(struct Fiber *callee, void *w);
void *fiber_yield(void);
#define resume(callee, w) ({						\
	say_debug("resume: %i/%s -> %i/%s arg:%p",			\
		  fiber->fid, fiber->name, callee->fid, callee->name, w); \
	fiber_resume(callee, w);					\
	})
#define yield() ({						\
	say_debug("yield: %i/%s -> %i/%s",			\
		  fiber->fid, fiber->name,			\
		  fiber->caller->fid, fiber->caller->name);	\
	void *yield_ret = fiber_yield();			\
	say_debug("yield: return arg:%p", yield_ret);	\
	yield_ret;						\
	})
#else
/**
 * @brief Синхронная передача управления заданной нити с заданным
 *        результатом
 *
 * После завершения нити, которой передано управление или вызове в ней
 * yield управление вернётся обратно в точку вызова resume.
 */
void resume (struct Fiber* _callee, void* _w);

/**
 * @brief Отдать управление и ждать обратной передачи
 */
void* yield (void);
#endif

/**
 * @brief Поместить заданную нить в список ожидающих получения управления
 *        с заданным результатом без передачи управления
 */
int fiber_wake (struct Fiber* _f, void* _arg);

/**
 * @brief Безусловно удалить нить из списка ожидающих получения управления
 *
 * Данная функция может безопасно вызываться и для нитей, не находящихся в
 * этом списке.
 */
int fiber_cancel_wake (struct Fiber* _f);

void fiber_gc(void);

/**
 * @brief Минимальное время для таймера
 *
 * Прибито гвоздями, так как я пока не нашёл как получить доступ к
 * loop->backend_mintime. Для epoll данный параметр равен 1e-3 и это
 * максимальное значение для всех бакендов.
 */
#define BACKEND_MINTIME 1e-3

/**
 * @brief Задержка выполнения нити на заданное время
 *
 * @return 0, если надо продолжить работу нити и -1, если работа должна быть
 *         прервана.
 *
 * Если @a _timeout равен 0, то нить будет ждать бесконечно, пока не будет
 * явно прервана.
 */
int fiber_sleep (double _timeout);

/**
 * @brief Приостановить выполнение нити до следующего цикла обработки событий
 *        и дать сработать другим обработчикам
 *
 * @return 0, если надо продолжить работу нити и -1, если работа должна быть
 *         прервана.
 */
int fiber_idle ();

/**
 * @brief Ожидание явного прерывания, готовности сокета для заданных событий
 *        или заданного таймаута
 *
 * @return 1, если на сокете возникло заданное событие, 0, если истёк заданный
 *         таймаут и -1, если ожидание прервали с помощью resume (..., NULL)
 *
 * Если @a _timeout равер 0, то нить будет ждать либо явного прерывания, пока
 * либо готовности сокета для заданных событий.
 */
int fiber_io_ready (int _fd, int _events, double _timeout);

/**
 * @brief Вывести информацию обо всех активных нитях в заданный буфер
 */
void fiber_info (struct tbuf* _out);

struct Fiber* current_fiber();
int fiber_switch_cnt();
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
	 * @brief Признак захвата исключительной блокировки
	 *
	 * Данную блокировку может захватить только одна нить.
	 */
	bool writer;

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
#define RWLOCK_INITIALISER(__rw_lock) {false, 0, TAILQ_HEAD_INITIALIZER(__rw_lock.waiters)}

/**
 * @brief Инициализация ранее объявленной переменной
 */
#define RWLOCK_INIT(__rw_lock)                    \
	do                                            \
	{                                             \
		struct rwlock* __rw_lock_0 = (__rw_lock); \
												  \
		__rw_lock_0->writer = false;              \
		__rw_lock_0->readers = 0;                 \
		TAILQ_INIT (&__rw_lock_0->waiters);       \
	}                                             \
	while (0)


/**
 * @brief Захватить исключительную блокировку
 */
void wlock (struct rwlock* _lock);

/**
 * @brief Освободить исключительную блокировку
 */
void wunlock (struct rwlock* _lock);

/**
 * @brief Захватить разделяемую блокировку
 */
void rlock (struct rwlock* _lock);

/**
 * @brief Освободить разделяемую блокировку
 */
void runlock (struct rwlock* _lock);

#endif
