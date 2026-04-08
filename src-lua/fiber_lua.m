/**
 * @file
 * @brief Интеграция функций управления нитями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <objc.h>
#include <fiber.h>
#include <iproto.h>

#include "octopus_lua.h"
#include "fiber_lua.h"

/**
 * @brief Враппер для вызова заданной функции LUA в отдельном потоке
 *
 * В качестве аргументов передаётся имя нити, которое распределено в
 * свободной памяти и lua_State* L, на вершине стека которого находится
 * вызываемая в потоке функция LUA без параметров.
 */
static void
luaO_fiber_trampoline (va_list _ap)
{
	char*       name = va_arg (_ap, char*);
	lua_State*  L    = va_arg (_ap, lua_State*);

	@try
	{
		luaO_tcall (L, 0);
	}
	@catch (Error* e)
	{
		say_error ("%s: [%s] %s", __func__, name, [e reason]);
		[e release];
	}
	@catch (...)
	{
		say_error ("%s: [%s] unknown exception", __func__, name);
	}

	free (name);
}

/**
 * @brief LUA fiber.create
 */
static int
luaO_fiber_create (lua_State* _L)
{
	assert (_L);

	//
	// На стеке может быть только один или два параметр
	//
	if ((lua_gettop (_L) != 1) && (lua_gettop (_L) != 2))
	{
		lua_pushliteral (_L, "fiber.create expect only one or two args");
		lua_error (_L);
	}

	//
	// Первым должна быть LUA-функция
	//
	if (!lua_isfunction (_L, 1))
	{
		lua_pushliteral (_L, "fiber.create: first arg is not a function");
		lua_error (_L);
	}

	//
	// Генерируемое имя нити
	//
	char* name = NULL;

	//
	// Второй параметр может отсутствовать или быть nil
	//
	if ((lua_gettop (_L) == 1) || lua_isnil (_L, 2))
	{
		name = strcpy (xmalloc (4), "lua");
	}
	//
	// Или быть строкой
	//
	else if (lua_isstring (_L, 2))
	{
		size_t slen = 0;
		const char* sname = lua_tolstring (_L, 2, &slen);

		name = xmalloc (4 + slen + 1);
		memcpy (name, "lua/", 4);
		memcpy (name + 4, sname, slen);
		name[4 + slen] = '\0';
	}
	//
	// Иначе это ошибка
	//
	else
	{
		lua_pushliteral (_L, "fiber.create: second arg is not a nil or string");
		lua_error (_L);
	}

	//
	// Убираем имя со стека, так как он будет передан в luaO_tcall и
	// должен содержать только одну функцию без параметров
	//
	if (lua_gettop (_L) == 2)
		lua_remove (_L, 2);

	//
	// Запускаем новую нить для вызова функции в потоке LUA с заданным
	// именем, которое распределено в свободной памяти и будет удалено
	// при завершении нити
	//
	Fiber* f = fiber_create (name, luaO_fiber_trampoline, name, _L);
	assert (f);

	//
	// В качестве результата возвращаем идентификатор потока
	//
	lua_pushinteger (_L, f->fid);
	return 1;
}

/**
 * @brief LUA fiber.fiber_yield вторая часть
 */
static int
luaO_fiber_yield0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (lua_gettop (_L) == 0);

	//
	// Ждём прихода сообщения/сигнала/события
	//
	void* msg = fiber_yield ();

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове luaO_fiber_yield
	//
	lua_settop (_L, 0);
	lua_pushlightuserdata (_L, msg);
	return 1;
}

/**
 * @brief LUA fiber.yield первая часть
 */
static int
luaO_fiber_yield (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	luaO_checkctx (_L, "fiber.yield");

	//
	// Функция вызывается без параметров
	//
	if (lua_gettop (_L) != 0)
	{
		lua_pushliteral (_L, "fiber.yield expect no args");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_fiber_yield0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA fiber.idle вторая часть
 */
static int
luaO_fiber_idle0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (lua_gettop (_L) == 0);

	//
	// Выполняем передачу выполнения потока управления на один цикл
	// обработки событий
	//
	int r;
	@try
	{
		r = fiber_idle ();
	}
	@catch (...)
	{
		r = -2;
	}

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове luaO_fiber_idle
	//
	lua_settop (_L, 0);
	lua_pushinteger (_L, r);
	return 1;
}

/**
 * @brief LUA fiber.idle первая часть
 */
static int
luaO_fiber_idle (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	luaO_checkctx (_L, "fiber.idle");

	//
	// Функция вызывается без параметров
	//
	if (lua_gettop (_L) != 0)
	{
		lua_pushliteral (_L, "fiber.idle expect no args");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_fiber_idle0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA fiber.sleep вторая часть
 */
static int
luaO_fiber_sleep0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (lua_gettop (_L) == 1);

	//
	// Выполняем задержку потока выполнения на заданное время
	//
	int r = -1;
	@try
	{
		r = fiber_sleep (lua_tonumber (_L, 1));
	}
	@catch (...)
	{
		r = -2;
	}

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове luaO_fiber_sleep
	//
	lua_settop (_L, 0);
	lua_pushinteger (_L, r);
	return 1;
}

/**
 * @brief LUA fiber.sleep первая часть
 */
static int
luaO_fiber_sleep (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	luaO_checkctx (_L, "fiber.sleep");

	//
	// Функция вызывается с одним параметром
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.sleep expect only one arg");
		lua_error (_L);
	}

	//
	// Параметр должен быть числом
	//
	if (!lua_isnumber (_L, 1))
	{
		lua_pushliteral (_L, "fiber.sleep: arg must be a number");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_fiber_sleep0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA fiber.cancel вторая часть
 */
static int
luaO_fiber_cancel0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (lua_gettop (_L) == 1);

	//
	// Выполняем прерывание заданной нити с ожиданием
	//
	Fiber* f = fiber_byid (lua_tonumber (_L, 1));
	if (f && !fiber_is_cancelled (f))
		fiber_cancel (f);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове luaO_fiber_cancel
	//
	lua_settop (_L, 0);
	return 0;
}

/**
 * @brief LUA fiber.cancel первая часть
 */
static int
luaO_fiber_cancel (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	luaO_checkctx (_L, "fiber.cancel");

	//
	// Функция вызывается с одним параметром
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.cancel expect only one arg");
		lua_error (_L);
	}

	//
	// Параметр должен быть числом
	//
	if (!lua_isnumber (_L, 1))
	{
		lua_pushliteral (_L, "fiber.cancel: arg must be a number");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_fiber_cancel0;
	return lua_yield (_L, lua_gettop (_L));
}

u32
luaO_fiber ()
{
	return fiber->fid;
}

int
luaO_fiber_is_cancelled (u32 _fid)
{
	Fiber* f = fiber_byid (_fid);

	if (!f)
		return -1;
	if (fiber_is_zombie (f))
		return 1;
	return (int)fiber_is_cancelled (f);
}

void
luaO_fiber_wake (u32 _fid, void* _arg)
{
	Fiber* f = fiber_byid (_fid);
	if (f)
		fiber_wake (f, _arg);
}

void
luaO_fiber_wake_cancel (u32 _fid)
{
	Fiber* f = fiber_byid (_fid);
	if (f)
		fiber_wake_cancel (f);
}

void
luaO_fiber_gc ()
{
	if (fiber->txn)
		raise_fast ("don't use fiber.gc inside txn");

	fiber_gc ();
}

/**
 * @brief Инициализация модуля fiber
 */
static void
luaO_module_fiber_init ()
{
	//
	// Функции LUA-модуля fiber
	//
	static const struct luaL_Reg lib [] =
		{
			{"create", luaO_fiber_create},
			{"yield" , luaO_fiber_yield },
			{"idle"  , luaO_fiber_idle  },
			{"sleep" , luaO_fiber_sleep },
			{"cancel", luaO_fiber_cancel},
			{NULL, NULL}
		};

	luaL_register (luaO_getrootL (), "fiber.lib", lib);
	lua_pop (luaO_getrootL (), 1);
}

/**
 * @brief Инициализация модуля fiber
 */
static const char* g_module_depend[] = {"lua/root", NULL};
static struct tnt_module g_module_fiber =
{
	.name   = "lua/fiber",
	.depend = g_module_depend,
	.init   = luaO_module_fiber_init
};

register_module (g_module_fiber)
register_source ()
