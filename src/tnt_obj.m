/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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

#define OBJECT_FUN_INLINE
#import <salloc.h>
#import <stat.h>
#import <octopus.h>
#import <say.h>
#import <net_io.h>
#import <iproto.h>
#import <util.h>
#import <fiber.h>

#include <stdint.h>

#include <third_party/luajit/src/lua.h>
#include <third_party/luajit/src/lualib.h>
#include <third_party/luajit/src/lauxlib.h>

#if !OCT_OBJECT
#error "This module can be build only with OCT_OBJECT macro defined to 1"
#endif

/**
 * @brief Определение кодов имён для slab-статистики
 */
#define TNT_SLAB_STAT(_)      \
	_(OCT_OBJECTS        , 0) \
	_(OCT_OBJECT_REFS    , 1) \
	_(OCT_OBJECT_REFS_LUA, 2) \
	_(TNT_OBJECTS        , 3)

/**
 * @brief Символические имена для кодов статистических переменных
 */
enum tnt_slab_stat ENUM_INITIALIZER(TNT_SLAB_STAT);

/**
 * @brief Имена для кодов статистических переменных
 */
static const char* const g_tnt_slab_stat[] = ENUM_STR_INITIALIZER(TNT_SLAB_STAT);

static size_t g_oct_objects = 0;
static size_t g_oct_object_refs = 0;
static size_t g_oct_object_refs_lua = 0;
static size_t g_tnt_objects = 0;

/**
 * @brief Статистика по использованию slab-памяти
 */
static void
tnt_mem_cb (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, OCT_OBJECTS        , g_oct_objects        );
	stat_gauge_static (_base, OCT_OBJECT_REFS    , g_oct_object_refs    );
	stat_gauge_static (_base, OCT_OBJECT_REFS_LUA, g_oct_object_refs_lua);
	stat_gauge_static (_base, TNT_OBJECTS        , g_tnt_objects        );
}

struct tnt_object *
object_alloc (u8 _type, int _gc, size_t _size)
{
	struct tnt_object* obj = NULL;

	if (_gc > 0)
	{
		struct gc_oct_object* gco = salloc (sizeof (struct gc_oct_object) + _size);
		if (!gco)
			iproto_raise (ERR_CODE_MEMORY_ISSUE,
							(salloc_error == ESALLOC_NOCACHE) ?
								"bad object size" : "can't allocate object");

		gco->refs = 0;
		obj = &gco->obj;

		++g_oct_objects;
	}
	else
	{
		obj = salloc (sizeof (struct tnt_object) + _size);
		if (!obj)
			iproto_raise (ERR_CODE_MEMORY_ISSUE,
							(salloc_error == ESALLOC_NOCACHE) ?
								"bad object size" : "can't allocate object");

		++g_tnt_objects;
	}

	obj->type  = _type;
	obj->flags = 0;

	say_debug3 ("%s (%zu) = %p", __func__, _size, obj);
	return obj;
}

void
object_free (struct tnt_object* _o)
{
	--g_tnt_objects;

	sfree (_o);
}

void
object_ref (struct tnt_object* _o, int _count)
{
	struct gc_oct_object* gco = container_of (_o, struct gc_oct_object, obj);
	assert ((gco->refs + _count) >= 0);

	g_oct_object_refs += _count;
	gco->refs += _count;
	if (gco->refs == 0)
	{
		--g_oct_objects;
		sfree (gco);
	}
}

void
object_incr_ref (struct tnt_object* _o)
{
	struct gc_oct_object* gco = container_of (_o, struct gc_oct_object, obj);
	assert ((gco->refs + 1) > 0);

	++g_oct_object_refs;
	++gco->refs;
}

void
object_incr_ref_autorelease (struct tnt_object* _o)
{
	//
	// Объект должен быть размещён по адресу, выровненному по двум байтам
	//
	struct gc_oct_object* gco = container_of (_o, struct gc_oct_object, obj);
	assert (((uintptr_t)gco & 1) == 0);
	assert ((gco->refs + 1) > 0);

	++g_oct_object_refs;
	++gco->refs;

	//
	// Чтобы указать, что для заданного объекта при освобождении нужно
	// использовать object_decr_ref (o), а не [o release] устанавливаем
	// младший бит адреса
	//
	fiber_autorelease ((void*)_o, (fiber_release_t)object_decr_ref);
}

void
object_decr_ref (struct tnt_object* _o)
{
	struct gc_oct_object* gco = container_of (_o, struct gc_oct_object, obj);
	assert (gco->refs > 0);

	--g_oct_object_refs;
	if (--gco->refs == 0)
	{
		--g_oct_objects;
		sfree (gco);
	}
}

void
object_ref_lua (struct tnt_object* _o, int _count)
{
	g_oct_object_refs_lua += _count;
	object_ref (_o, _count);
}

void
object_incr_ref_lua (struct tnt_object* _o)
{
	++g_oct_object_refs_lua;
	object_incr_ref (_o);
}

void
object_decr_ref_lua (struct tnt_object* _o)
{
	--g_oct_object_refs_lua;
	object_decr_ref (_o);
}

/**
 * @brief Массив слотов под нити, ожидающие разблокировку объекта
 */
static struct
{
	struct tnt_object* obj;
	struct Fiber* waiter;
}* g_ow = NULL;

/**
 * @brief Общее число слотов в массиве
 */
static int g_ows = 0;

/**
 * @brief Число занятых слотов
 */
static int g_ows_used = 0;

void*
object_yield (struct tnt_object* _o)
{
	assert (_o && (_o->flags&LOCKED));

	//
	// Если исчерпано количество слотов под ожидающие нити,
	// то увеличиваем их число
	//
	if (!g_ow || (g_ows_used == g_ows))
	{
		int ows = g_ows ? g_ows*2 : 128;
		g_ow = xrealloc (g_ow, sizeof (*g_ow)*ows);
		memset (g_ow + g_ows, 0, sizeof (*g_ow)*(ows - g_ows));
		g_ows = ows;
	}

	//
	// Запоминаем текущий fiber в свободном слоте
	//
	g_ow[g_ows_used].obj    = _o;
	g_ow[g_ows_used].waiter = fiber;
	_o->flags |= YIELD;
	++g_ows_used;

	//
	// Отдаём управление и ждём его возврата
	//
	return fiber_yield ();
}

void
object_lock (struct tnt_object* _o)
{
	if (_o->flags&LOCKED)
		iproto_raise (ERR_CODE_NODE_IS_RO, "object is locked");

	say_debug2 ("object_lock(%p)", _o);
	_o->flags |= LOCKED;
}

void
object_unlock (struct tnt_object* _o)
{
	assert (_o && (_o->flags&LOCKED));

	say_debug2 ("object_unlock(%p)", _o);

	//
	// Сбрасываем блокировку
	//
	_o->flags &= ~LOCKED;

	//
	// Если есть нити, которые ожидают разблокировки данного объекта
	//
	if (_o->flags&YIELD)
	{
		//
		// Изначально все слоты списка свободны
		//
		int j = 0;

		//
		// Ищем все нити, которые ожидают разблокировки данного объекта
		// и отправляем их в список асинхронной активации
		//
		for (int i = 0; i < g_ows_used; ++i)
		{
			//
			// Если текущий fiber ожидает не разблокируемый объект, то переносим
			// его в текущий свободный слот
			//
			if (g_ow[i].obj != _o)
			{
				//
				// Если этот fiber следует после fiber, который освободил слот
				//
				if (j < i)
					g_ow[j] = g_ow[i];

				//
				// Смещаем свободный слот после данного fiber (если данный объект
				// не ждёт ни один fiber, то i и j смещаются синхронно и ни один
				// fiber не переносится)
				//
				++j;
				continue;
			}

			//
			// В любом случае сбрасываем флаг ожидания, так как все нити,
			// которые ждут данный объект будут перемещены в очередь на
			// запуск и кто-то из них его захватит, а остальные должны
			// будут опять перейти в режим ожидания
			//
			_o->flags &= ~YIELD;

			//
			// Уведомляем fiber, что объект разблокирован (то есть переносим
			// его в очередь на разблокировку)
			//
			fiber_wake (g_ow[i].waiter, _o);
		}

		//
		// Если были освобождены слоты, то чистим их и меняем общее число
		// занятых слотов
		//
		if (j < g_ows_used)
		{
			memset (g_ow + j, 0, sizeof (*g_ow)*(g_ows_used - j));
			g_ows_used = j;
		}
	}
}

static void
tnt_init ()
{
	//
	// Статистика по использованию slab-памяти данным модулем
	//
	stat_register_any ("mem", tnt_mem_cb, NULL, g_tnt_slab_stat, nelem (g_tnt_slab_stat));
}

static struct tnt_module g_tnt_module =
{
	.name = "tnt_obj",
	.init = tnt_init
};

register_module (g_tnt_module)

register_source()
