/*
 * Copyright (C) 2010, 2011, 2012, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2016 Yuriy Vostrikov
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
#ifndef OCTOPUS_EV_H
#define OCTOPUS_EV_H

#define EV_MULTIPLICITY 0
#ifndef THREADS
#define EV_NO_THREADS 1
#endif
#define EV_CONFIG_H "include/config.h"
#include <coro.h>
#include <fiber.h>

#define EV_STRINGIFY2(x) #x
#define EV_STRINGIFY(x) EV_STRINGIFY2(x)
#define EV_COMMON void *data; char coro; const char *cb_src;
#define ev_set_cb(ev,cb_) (ev_cb_ (ev) = (cb_), memmove (&((ev_watcher *)(ev))->cb, &ev_cb_ (ev), sizeof (ev_cb_ (ev))), (ev)->cb_src = __FILE__ ":" EV_STRINGIFY(__LINE__))
#define EV_CB_DECLARE(type) void (*cb)(struct type *w, int revents);

#ifdef FIBER_EV_DEBUG
#define EV_CB_LOG(_p, _to, _arg) fiber_ev_cb ((_p), (_to), (_arg))
#else
#define EV_CB_LOG(_p, _to, _arg) (void)0
#endif

/**
 * @brief Определяем передачу управления обработчику событий для libev
 *
 * В нашей модели управление может передаваться не только функции обратного
 * вызова, но и нити, которая указана в качестве обратного вызова. За
 * диспетчеризацию отвечает параметр _watcher->core, который должен
 * устанавливать разработчик при настройке события.
 */
#define EV_CB_INVOKE(_watcher, _revents)                        \
	({                                                          \
		if ((_watcher)->coro)                                   \
		{                                                       \
			assert (!((Fiber*)(_watcher)->cb)->caller);         \
			{                                                   \
				fiber         = (Fiber*)(_watcher)->cb;         \
				fiber->coro.w = (_watcher);                     \
				fiber->caller = sched;                          \
				EV_CB_LOG (__func__, fiber, _watcher);          \
				oc_coro_transfer (sched_ctx, &fiber->coro.ctx); \
			}                                                   \
		}                                                       \
		else                                                    \
		{                                                       \
			(_watcher)->cb ((_watcher), (_revents));            \
		}                                                       \
	})

#include "third_party/libev/ev.h"

#endif
