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

/**
 * @brief Враппер для запуска LUA функции в отдельном LUA потоке
 *
 * При вызове LUA функции потока ей не передаётся никаких параметров.
 *
 * Все функции, вызываемые в рамках потока, которые должны передавать управление
 * другим нитям (как LUA потокам, так и обычным нитям octopus), обязаны состоять
 * из двух частей:
 *     1) часть, которая вызывается в контексте LUA потока и которая должна:
 *            а) проверить правильность передачи параметров и окружения, в
 *               общем все, что можно и нужно сделать до передачи управления
 *            б) установить в fiber->Lyield указатель на вторую часть, которая
 *               собственно должна передать управление другим нитям
 *            в) завершиться вызовом return lua_yield (_L, nargs);
 *     2) часть, которая вызывается вне контекста LUA потока и которая должна:
 *            а) снять со стека параметры вызова и выполнить работу возможно с
 *               перечей управление другим нитям;
 *            б) удалить со стека переданные ей параметры (параметры должны
 *               быть замещены возвращаемыми значениями, так как это всё же
 *               не возврат из обычной функции, а fiber_resume потока)
 *            б) записать на стек результат и вернуть количество возвращённых
 *               параметров.
 *
 * Придумать что-то проще не получается, так как простая передача управления
 * внутри функций, вызванных из LUA-потоков, приводит к совершенно странным
 * ситуациям падений по segfault внутри виртуальной LUA машины, обращениям не
 * к своим локальным переменным и прочим плохим последствиям, возникающим,
 * когда несколько LUA потоков работают параллельно.
 *
 * Если я правильно разобрался, то это происходит потому, что виртуальная
 * машина LUA принципиально однопоточная и где-то глобально хранит текущее
 * состояние потока выполнения. То есть при переключении ей нужно сохранить
 * это состояние для текущего потока, восстановить состояние для потока, на
 * который происходит переключение и продолжить его выполнение дальше.
 *
 * Возможно такой исправленный подход к реализации многопоточной LUA подсистемы
 * в octopus позволит переключиться на более современную ветку luajit-2.1.
 */
static void
luaO_fiber_thread (va_list _ap)
{
	assert (!fiber_is_sched ());
	assert (!fiber->L);
	assert (!fiber->Lyield);

	//
	// LUA поток или корневой контекст LUA, из которого была запущена
	// данная нить
	//
	lua_State* from = va_arg (_ap, lua_State*);

	//
	// Создаём отдельный LUA поток, связанный с текущей нитью как дочерний
	// для корневой LUA машины
	//
	fiber->L = lua_newthread (luaO_getrootL ());

	//
	// Переносим данный "поток" со стека в глобальную таблицу переменных
	// под сгенерированным именем (эта операция снимает ссылку на "поток"
	// со стека)
	//
	// Здесь нельзя просто убрать "поток" со стека, так как он является обычным
	// LUA-объектом и может быть удалён сборщиком мусора, если не сохранить
	// ссылку
	//
	char lua_thread_name[16];
	sprintf (lua_thread_name, "_fiber:%"PRIu32, fiber->fid);
	lua_setfield (luaO_getrootL (), LUA_REGISTRYINDEX, lua_thread_name);

	//
	// Перемещаем на стек созданного LUA-потока вызываемую функцию со стека
	// исходного потока (она не имеет параметров)
	//
	lua_xmove (from, fiber->L, 1);

	//
	// Здесь необходимо выполнить возврат управления потоку, который
	// нас запустил, так как если сразу начать выполнять LUA код, то
	// у нас могут получиться активными два контекста выполнения LUA кода,
	// что приведёт к проблемам. Поэтому здесь возвращаем управление
	// вызвавшему нас потоку, чтобы он завершил свою работу и перешёл
	// в безопасное состояние, а после этого дождёмся возвращения
	// управления обратно и собственно начнём выполнение LUA кода
	//
	if (fiber_idle () < 0)
		return;

	//
	// Передаём управление LUA потоку, который вызовет заданную на стеке
	// функцию при первом переключении или продолжит её выполнение при
	// последующих с передачей в точку продолжения результатов выполнения
	// второй части yield-функции
	//
	int status = LUA_YIELD;
	for (int n = 0; (status = lua_resume (fiber->L, n)) == LUA_YIELD;)
	{
		//
		// При выполнении LUA потока была вызвана функция, которая вызвала
		// lua_yield. При этом на стеке LUA потока будут параметры, которые
		// были туда помещены при вызове этой функции, а в fiber->Lyield
		// записан указатель на функцию, которая должна должна выполнить
		// реальную работу возможно с передачей управления другим нитям
		// и записать на стек результат
		//
		// В данной точке все LUA потоки находятся в YIELD состоянии, поэтому
		// можно безопасно переключаться между нитями и вызывать функции из
		// корневого LUA-контекста. При этом стек LUA потока здесь доступен
		// для чтения параметров и записи результата
		//
		assert (fiber->Lyield);
		{
			@try
			{
				n = fiber->Lyield (fiber->L);
			}
			@catch (Error* e)
			{
				say_error ("%s: %s", __func__, [e reason]);
				status = LUA_ERRRUN;
				break;
			}
			@catch (...)
			{
				say_error ("%s: unknown", __func__);
				status = LUA_ERRRUN;
				break;
			}
			@finally
			{
				fiber->Lyield = NULL;
			}
		}

		//
		// Условия прерывание LUA потока должны проверяться в самом LUA потоке,
		// так как мы заранее не знаем, какие ресурсы были захвачены и как они
		// должны быть очищены. Это делается либо по коду возврата вызываемой
		// функции либо с помощью fiber.is_cancelled
		//
	}

	//
	// При ошибках выводим стек
	//
	if (status != LUA_OK)
	{
		say_error ("%s: (%i) stack of done LUA thread %s:", __func__, status,
				   lua_thread_name);
		luaO_fiber_stack (fiber->L);
	}

	//
	// Убираем ссылку на поток из глобальной таблицы. После этого все данные
	// LUA потока будут удалены сборщиком мусора LUA автоматически
	//
	lua_pushnil (luaO_getrootL ());
	lua_setfield (luaO_getrootL (), LUA_REGISTRYINDEX, lua_thread_name);

	//
	// Отвязываем LUA поток от данной нити и завершаем её
	//
	assert (!fiber->Lyield);
	fiber->L = NULL;
}

/**
 * @brief LUA fiber.create
 */
static int
luaO_fiber_create (lua_State* _L)
{
	assert (_L);

	//
	// Должен быть задан ровно один параметр
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "fiber.create expect only one arg");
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

	//
	// Запускаем новую нить для LUA потока
	//
	Fiber* f = fiber_create ("lua", luaO_fiber_thread, _L);
	assert (f);

	//
	// Возвращаем результат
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

int
luaO_fiber_openlib (lua_State* _L)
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

	luaL_register (_L, "fiber.lib", lib);
	lua_pop (_L, 1);
	return 0;
}

register_source ()
