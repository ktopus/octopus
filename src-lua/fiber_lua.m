/**
 * @file
 * @brief Интеграция функций управления нитями в LUA
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <objc.h>
#include <fiber.h>

#include "octopus_lua.h"
#include "fiber_lua.h"

/**
 * @brief Проверка контекста вызова функции
 */
static bool
fiber_lua_checkctx (lua_State* _L, const char* _fname)
{
	//
	// Если данный участок LUA-скрипта в данной нити выполняется в рамках
	// транзакции, то передавать управление другим нитям нельзя!!!
	//
	if (cfg.lua_yield_control && fiber->txn)
	{
		if (cfg.lua_yield_exception)
		{
			lua_pushfstring (_L, "%s: can't yield control to other fibers inside transation", _fname);
			lua_error (_L);
		}
		else
		{
			say_warn ("%s: function %s are called inside transaction, ignore it", __func__, _fname);
			return false;
		}
	}

	//
	// Никогда нельзя передавать управление из нити sched, так как это
	// цикл обработки событий
	//
	if (fiber == sched)
	{
		lua_pushfstring (_L, "%s: function %s can't be called from sched fiber", _fname);
		lua_error (_L);
	}

	return true;
}

/**
 * @brief Враппер для запуска LUA-функции в качестве нити
 *
 * При вызове LUA-функции ей не передаётся никаких параметров.
 */
static void
fiber_lua_trampoline (va_list _ap)
{
	struct lua_State* pL = va_arg (_ap, struct lua_State*);
	struct lua_State* L  = fiber->L;

	lua_pushcfunction (L, luaO_traceback);
	lua_xmove (pL, L, 1);
	if (lua_pcall (L, 0, 0, -2))
	{
		say_error ("lua_pcall: %s", lua_tostring (L, -1));
		lua_pop (L, 1);
	}

	lua_pop (L, 1);
}

/**
 * @brief LUA fiber.create
 */
static int
fiber_lua_create (lua_State* _L)
{
	//
	// Должен быть задан ровно один параметр
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.create: only one arg expected");
		lua_error (_L);
	}

	//
	// В качестве первого параметра должна быть задана LUA-функция
	//
	if (!lua_isfunction (_L, 1))
	{
		lua_pushliteral (_L, "fiber.create: arg is not a function");
		lua_error (_L);
	}

	fiber_create ("lua", fiber_lua_trampoline, _L);
	return 0;
}

/**
 * @brief LUA fiber.yield
 */
static int
fiber_lua_yield (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	if (!fiber_lua_checkctx (_L, "fiber.yield"))
		return 0;

	//
	// Функция вызывается без параметров
	//
	if (lua_gettop (_L) != 0)
	{
		lua_pushliteral (_L, "fiber.yield: none args expected");
		lua_error (_L);
	}

	yield ();
	return 0;
}

/**
 * @brief LUA fiber.idle
 */
static int
fiber_lua_idle (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	if (!fiber_lua_checkctx (_L, "fiber.idle"))
		return 0;

	//
	// Функция вызывается без параметров
	//
	if (lua_gettop (_L) != 0)
	{
		lua_pushliteral (_L, "fiber.idle: none args expected");
		lua_error (_L);
	}

	//
	// Выполняем передачу выполнения потока управления на один
	// цикл обработки событий
	//
	int r = -1;
	@try
	{
		r = fiber_idle ();
	}
	@catch (...)
	{
		lua_pushliteral (_L, "fiber.idle: an unexpected event received");
		lua_error (_L);
	}

	//
	// Возвращаем результат работы функции idle
	//
	lua_pushinteger (_L, r);
	return 1;
}

/**
 * @brief LUA fiber.sleep (таймаут в секундах)
 */
static int
fiber_lua_sleep (lua_State* _L)
{
	//
	// Проверяем возможность вызова функции в данном контексте
	//
	if (!fiber_lua_checkctx (_L, "fiber.sleep"))
		return 0;

	//
	// Функция вызывается с одним параметром
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.sleep: only one arg expected");
		lua_error (_L);
	}

	//
	// Выполняем задержку потока выполнения на заданное время
	//
	int r = -1;
	@try
	{
		r = fiber_sleep (luaL_checknumber (_L, 1));
	}
	@catch (...)
	{
		lua_pushliteral (_L, "fiber.sleep: an unexpected event received");
		lua_error (_L);
	}

	//
	// Возвращаем результат работы функции sleep
	//
	lua_pushinteger (_L, r);
	return 1;
}

/**
 * @brief LUA fiber.gc
 */
static int
fiber_lua_gc (lua_State* _L _unused_)
{
	fiber_gc ();
	return 0;
}

int
fiber_lua_openlib (lua_State* _L)
{
	//
	// Функции LUA-модуля fiber
	//
	static const struct luaL_Reg lib [] =
		{
			{"create", fiber_lua_create},
			{"yield" , fiber_lua_yield},
			{"idle"  , fiber_lua_idle},
			{"sleep" , fiber_lua_sleep},
			{"gc"    , fiber_lua_gc},
			{NULL, NULL}
		};

	luaL_register (_L, "fiber", lib);
	lua_pop (_L, 1);
	return 0;
}

register_source ()
