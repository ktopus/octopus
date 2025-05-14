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

#include "octopus_lua.h"
#include "fiber_lua.h"

/**
 * @brief Вывод текущего LUA-стека в лог
 */
static void
luaO_fiber_stack (lua_State* _L)
{
	for (int i = lua_gettop (_L); i > 0; --i)
	{
		const char* s = lua_tostring (_L, i);
		say_error ("\t%s", s ?: "value can't be converted into string representation");
	}
}

void
luaO_tcall (lua_State* _L, int _nargs)
{
	assert (!fiber_is_sched ());
	assert (!fiber->L);
	assert (!fiber->Lyield);
	assert (lua_gettop (_L) >= (_nargs + 1));
	assert (lua_isfunction (_L, -(_nargs + 1)));

	//
	// Создаём отдельный контекст LUA thread. Он будет помещён на вершину
	// стека _L, но будет находиться в неактивном состоянии. В этом состоянии
	// он ничем не отличается от любой другой LUA переменной
	//
	fiber->L = lua_newthread (_L);

	//
	// Переносим данный контекст со стека _L в глобальную таблицу переменных
	// под сгенерированным именем (эта операция снимает ссылку на контекст
	// со стека и сверху опять окажется функция с аргументами)
	//
	// Здесь нельзя просто убрать контекст со стека, так как он является
	// обычной переменной LUA и может быть удалён сборщиком мусора, если
	// не сохранить на него ссылку
	//
	char lua_thread_name[16];
	sprintf (lua_thread_name, "_fiber:%"PRIu32, fiber->fid);
	lua_setfield (_L, LUA_REGISTRYINDEX, lua_thread_name);

	//
	// Перемещаем на стек созданного LUA контекста вызываемую функцию вместе
	// с аргументами. После перемещения на стеке _L больше не будет
	// функции с аргументами, то есть стек вернётся к некоему исходному
	// состоянию
	//
	lua_xmove (_L, fiber->L, _nargs + 1);

	//
	// Здесь необходимо выполнить возврат управления, так как данная функция
	// может вызываться из нити, которую создала нить, выполняющая код LUA и
	// если сразу начать выполнять заданную LUA функцию, то у нас получатся
	// активными одновременно два контекста выполнения LUA кода, что приведёт
	// к проблемам. Поэтому здесь возвращаем управление, чтобы тот кто передал
	// управление текущей нити завершил свою работу и перешёл в безопасное
	// состояние, а после этого дождёмся возвращения управления обратно через
	// цикл обработки событий и собственно начнём выполнение заданной функции
	// LUA
	//
	// Например такая ситуация возникает при запуске LUA thread с использованием
	// функции luaO_fiber_create
	//
	// Раньше отдавать управление тоже нельзя, так как нам нужно сохранить
	// все переданные через стек _L параметры, поскольку после возврата
	// управления в данную точку сам _L может уже иметь другой стек или
	// вообще быть разрушен. То есть дальше обращаться к _L уже нельзя,
	// теперь вся работа делается только через fiber->L
	//
	if (fiber_idle () < 0)
		return;

	//
	// Ошибка при выполнении функции LUA
	//
	Error* ex = NULL;

	//
	// Передаём управление LUA потоку, который вызовет заданную на стеке
	// функцию при первом переключении или продолжит её выполнение при
	// последующих с передачей в точку продолжения результатов выполнения
	// второй части yield-функции
	//
	int status = LUA_YIELD;
	while ((status = lua_resume (fiber->L, _nargs)) == LUA_YIELD)
	{
		//
		// При выполнении LUA функции была вызвана функция, которая вызвала
		// lua_yield. При этом на стеке LUA контекста будут параметры, которые
		// были туда помещены при вызове этой функции, а в fiber->Lyield
		// записан указатель на функцию, которая должна должна выполнить
		// реальную работу возможно с передачей управления другим нитям
		// и записать на стек результат
		//
		// В данной точке все LUA thread находятся в YIELD состоянии, поэтому
		// можно безопасно переключаться между нитями и вызывать функции из
		// корневого LUA контекста. При этом стек текущего LUA контекста
		// доступен для чтения параметров и записи результата
		//
		assert (fiber->Lyield);
		{
			@try
			{
				_nargs = fiber->Lyield (fiber->L);
			}
			@catch (Error* e)
			{
				status = LUA_ERRRUN;
				ex = e;
				break;
			}
			@catch (...)
			{
				status = LUA_ERRRUN;
				ex = [Error with_format:"%s: unknown exception", __func__];
				break;
			}
			@finally
			{
				fiber->Lyield = NULL;
			}
		}

		//
		// Условия прерывание LUA thread должны проверяться в самом LUA,
		// так как мы заранее не знаем, какие ресурсы были захвачены и как они
		// должны быть очищены. Это делается либо по коду возврата вызываемой
		// функции либо с помощью fiber.is_cancelled
		//
	}

	//
	// Если выполнение LUA функции завершилось ошибкой, но сама ошибка
	// ещё не установлена (находится на вершине стека в виде текстовой
	// строки)
	//
	assert (!fiber->Lyield);
	if ((status != LUA_OK) && !ex)
	{
		if ((lua_gettop (fiber->L) < 1) || !lua_isstring (fiber->L, -1))
		{
			luaO_fiber_stack (fiber->L);
			ex = [Error with_format:"%s: LUA error (gettop = %d) but no stack or error "
									"message on it", __func__, lua_gettop (fiber->L)];
		}
		else
		{
			ex = [Error with_reason:lua_tostring (fiber->L, -1)];
		}
	}

	//
	// Убираем ссылку на LUA thread из глобальной таблицы и отвязываем нить
	// от LUA контекста. После этого все данные LUA контекста будут удалены
	// сборщиком мусора LUA автоматически
	//
	lua_pushnil (fiber->L);
	lua_setfield (fiber->L, LUA_REGISTRYINDEX, lua_thread_name);
	fiber->L = NULL;

	//
	// Если вызов LUA функции завершился ошибкой то выбрасываем исключение
	//
	if (ex)
		@throw ex;
}

/**
 * @brief Враппер для вызова заданной функции LUA в отдельном потоке
 *
 * В качестве аргументов передаётся единственный параметр lua_State* _from,
 * не вершине стека которого находится вызываемая в потоке функция LUA без
 * параметров.
 */
static void
luaO_fiber_trampoline (va_list _ap)
{
	lua_State* L = va_arg (_ap, lua_State*);
	@try
	{
		luaO_tcall (L, 0);
	}
	@catch (Error* e)
	{
		say_error ("%s: %s", __func__, [e reason]);
		[e release];
	}
}

/**
 * @brief LUA fiber.create
 */
static int
luaO_fiber_create (lua_State* _L)
{
	assert (_L);

	//
	// На стеке должен быть только один параметр
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.create expect only one arg");
		lua_error (_L);
	}

	//
	// ... и это должна быть LUA-функция
	//
	if (!lua_isfunction (_L, 1))
	{
		lua_pushliteral (_L, "fiber.create: arg is not a function");
		lua_error (_L);
	}

	//
	// Запускаем новую нить для вызова функции в потоке LUA
	//
	Fiber* f = fiber_create ("lua", luaO_fiber_trampoline, _L);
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
static const char* g_module_fiber_depend_on[] = {"lua/root", NULL};
static struct tnt_module g_module_fiber =
{
	.name      = "lua/fiber",
	.depend_on = g_module_fiber_depend_on,
	.init      = luaO_module_fiber_init
};

register_module (g_module_fiber)
register_source ()
