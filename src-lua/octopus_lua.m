/**
 * @file
 * @brief Интеграция LUA в octopus
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <objc.h>
#include <fiber.h>

#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>

#include "fiber_lua.h"
#include "socket_lua.h"
#include "iproto_lua.h"

/**
 * @brief Глобальный LUA-контекст выполнения
 *
 * Все вызовы LUA-функций и скриптов, которые не передают управление другим
 * нитям должны делаться с помощью lua_pcall в этом контексте.
 */
static lua_State* g_rootL = NULL;

/**
 * @brief Вывод текущего LUA-стека в лог
 */
static int
luaO_print (lua_State* _L)
{
	int n = lua_gettop (_L);
	for (int i = 1; i <= n; ++i)
		say_info ("%s", lua_tostring (_L, i));
	return 0;
}

/**
 * @brief Полная остановка выполнения программы при ошибке
 */
static int
luaO_panic (lua_State* _L)
{
	const char* err = "unknown error";
	if (lua_isstring (_L, -1))
		err = lua_tostring (_L, -1);
	panic ("lua failed with: %s", err);
}

/**
 * @brief Генерация исключения при ошибке
 */
static int
luaO_error (lua_State* _L)
{
	const char* err = "unknown lua error";
	if (lua_isstring (_L, -1))
		err = lua_tostring (_L, -1);
	@throw [Error with_reason:err];
}

/**
 * @brief Время создания для заданного файла
 */
static int/* FIXME: FFFI! */
luaO_os_ctime (lua_State* _L)
{
	const char* fname = luaL_checkstring (_L, 1);

	struct stat buf;
	if (stat (fname, &buf) < 0)
		luaL_error (_L, "stat(`%s'): %s", fname, strerror_o (errno));
	lua_pushnumber (_L, buf.st_ctime + (lua_Number)buf.st_ctim.tv_nsec/1.0e9);
	return 1;
}

lua_State*
luaO_getrootL ()
{
	assert (g_rootL);

	return g_rootL;
}

lua_State*
luaO_getL ()
{
	//
	// Если с данной нитью не связан LUA-поток или вызов выполняется из
	// второй части yield процедуры, то возвращаем глобальный контекст
	//
	// Иначе возвращаем контекст выполняющегося LUA-потока
	//
	return (fiber->L && !fiber->Lyield) ? fiber->L : luaO_getrootL ();
}

void
luaO_checkctx (lua_State* _L, const char* _fname)
{
	//
	// Если данный участок LUA-скрипта в данной нити выполняется в рамках
	// транзакции, то передавать управление другим нитям нельзя!!!
	//
	if (fiber->txn)
	{
		lua_pushfstring (_L, "%s: can't yield control to other fibers inside transation", _fname);
		lua_error (_L);
	}

	//
	// Никогда нельзя передавать управление из функций, вызываемых в
	// корневой LUA-машине
	//
	if (_L == luaO_getrootL ())
	{
		lua_pushfstring (_L, "%s: can't be called from root LUA", _fname);
		lua_error (_L);
	}

	//
	// Никогда нельзя передавать управление из основной нити процесса
	//
	if (fiber_is_sched ())
	{
		lua_pushfstring (_L, "%s: can't be called from sched fiber", _fname);
		lua_error (_L);
	}
}

/**
 * @brief Вывод трассировки для виртуальной LUA-машины
 */
int
luaO_traceback (lua_State* _L)
{
	//
	// Если на стеке не LUA-строка
	//
	if (!lua_isstring(_L, 1))
	{
		//
		// Если объект не задан или представляет собой NIL-значение или не
		// удалось вызвать метаметод __tostring для объекта или после его
		// вызова результат всё ещё не является строкой, то вызываем глобальную
		// функцию tostring
		//
		if (lua_isnoneornil (_L, 1) || !luaL_callmeta (_L, 1, "__tostring") || !lua_isstring (_L, -1))
		{
			lua_settop (_L, 1);
			lua_getglobal (_L, "tostring");
			lua_pushvalue (_L, -2);
			lua_call (_L, 1, 0);
		}

		//
		// Замещаем объект результатом вызова его метода __tostring
		//
		lua_remove (_L, 1);
	}

	//
	// Печатаем LUA-строку и стек вызовов
	//
	luaL_traceback (_L, _L, lua_tostring (_L, 1), 1);
	return 1;
}

/**
 * @brief Идентификатор LUA-функции трассировки для ускорения вызова
 */
static int g_traceback_i = 0;

void
luaO_pushtraceback (lua_State* _L)
{
	lua_rawgeti (_L, LUA_REGISTRYINDEX, g_traceback_i);
}

int
luaO_require (const char* _fname)
{
	//
	// Вызываться может и из нити без ассоциированного контекста LUA и
	// из нити с таким контекстом. Поэтому используем luaO_getL
	//
	lua_State* L = luaO_getL ();

	luaO_pushtraceback (L);
	lua_getglobal (L, "require");
	lua_pushstring (L, _fname);
	if (lua_pcall (L, 1, 0, -3) == 0)
	{
		say_info ("Lua module '%s' loaded", _fname);
		lua_pop (L, 1);
		return 1;
	}

	const char* err = lua_tostring (L, -1);
	char buf[64];
	int r = 0;
	snprintf (buf, sizeof (buf), "module '%s' not found", _fname);
	if (strstr (err, buf) == NULL)
	{
		say_debug ("luaO_require(%s): failed with '%s'", _fname, err);
		r = -1;
	}
	lua_remove (L, -2);
	return r;
}

void
luaO_require_or_panic (const char* _fname, bool _panic_on_missing, const char* _fmt)
{
	int r = luaO_require (_fname);
	if (r == 1)
		return;

	if ((r == 0) && !_panic_on_missing)
	{
		lua_pop (luaO_getL (), 1);
		return;
	}

	if (!_fmt)
		_fmt = "unable to load '%s' lua module: %s";

	panic (_fmt, _fname, lua_tostring (luaO_getL (), -1));
}

int
luaO_find_proc ( const char* _fname, u32 _len)
{
	lua_pushvalue (luaO_getL (), LUA_GLOBALSINDEX);
	do
	{
		const char *e = memchr (_fname, '.', _len);
		if (!e)
			e = _fname + _len;

		if (lua_isnil (luaO_getL (), -1))
			return 0;

		lua_pushlstring (luaO_getL (), _fname, e - _fname);
		lua_gettable (luaO_getL (), -2);
		lua_remove (luaO_getL (), -2);

		_len -= e - _fname + 1;
		_fname = e + 1;
	} while (_len > 0);

	return (lua_isnil (luaO_getL (), -1)) ? 0 : 1;
}

void
luaO_init ()
{
	assert (!g_rootL);

	//
	// Создаём корневую LUA-машину
	//
	g_rootL = luaL_newstate ();
	if (!g_rootL)
		panic ("%s: can't create root LUA", __func__);

	//
	// В процессе начальной инициализации LUA все ошибки считаем фатальными
	//
	lua_atpanic (g_rootL, luaO_panic);

	//
	// Инициализация базовых LUA-библиотек
	//
	luaL_openlibs (g_rootL);

	//
	// Запоминаем функцию трассировки в глобальном контексте для быстрого
	// вызова
	//
	lua_pushcfunction (g_rootL, luaO_traceback);
	g_traceback_i = luaL_ref (g_rootL, LUA_REGISTRYINDEX);

	//
	// Регистрация глобальной функций вывода в лог
	//
	lua_register (g_rootL, "print", luaO_print);

	//
	// Инициализация внутренних модулей
	//
	luaO_fiber_openlib (g_rootL);
	luaO_socket_openlib (g_rootL);
	luaO_iproto_openlib (g_rootL);

	//
	// Если в конфигурации заданы пути поиска LUA-скриптов, то настраиваем их
	//
	if (cfg.lua_path)
	{
		lua_getglobal (g_rootL, "package");
		lua_pushstring (g_rootL, cfg.lua_path);
		lua_setfield (g_rootL, -2, "path");
		lua_pop (g_rootL, 1);
	}

	//
	// Регистрируем функцию ctime как часть модуля os
	//
	lua_getglobal (g_rootL, "os");
	lua_pushcfunction (g_rootL, luaO_os_ctime);
	lua_setfield (g_rootL, -2, "ctime");
	lua_pop (g_rootL, 1);

	//
	// Запускаем LUA-скрипт src-lua/prelude.lua с трассировкой ошибок
	//
	luaO_pushtraceback (g_rootL);
	lua_getglobal (g_rootL, "require");
	lua_pushliteral (g_rootL, "prelude");
	if (lua_pcall (g_rootL, 1, 0, -3))
		panic ("%s: can't load prelude.lua with: %s", __func__, lua_tostring (g_rootL, -1));

	//
	// После загрузки базового функционала можно настроить в качестве
	// реакции на ошибку выброс исключения, которая не останавливает
	// работу инстанса
	//
	lua_atpanic (g_rootL, luaO_error);
}

register_source ()
