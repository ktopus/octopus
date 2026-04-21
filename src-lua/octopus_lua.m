/**
 * @file
 * @brief Интеграция LUA в octopus
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdlib.h>

#include <salloc.h>
#include <say.h>
#include <objc.h>
#include <fiber.h>
#include <iproto.h>
#include <log_io_recovery.h>

#include "fiber_lua.h"
#include "socket_lua.h"
#include "iproto_lua.h"

/**
 * @brief Определение кодов имён для статистики
 */
#define LUA_STAT(_)           \
	_(LUA_GC_USED        , 0) \
	_(LUA_GC_ALLOCATED   , 1) \
	_(LUA_GC_FREE        , 2) \
	_(LUA_GC_ALLOC       , 3) \
	_(LUA_GC_REALLOC_HIT , 4) \
	_(LUA_GC_REALLOC_MISS, 5)

/**
 * @brief Символические имена для кодов статистических переменных
 */
enum lua_stat ENUM_INITIALIZER(LUA_STAT);

/**
 * @brief Массив имён для статистических переменных
 *
 * Из-за того, что хочется дать статистическим переменным имена, отличные от
 * наименований констант определяем массив имён вручную без использования
 * ENUM_STR_INITIALIZER. Надо следить за соответствием констант из LUA_STAT
 * позициям имён в этом массиве.
 */
static const char* const g_lua_stat_ops[] =
	{
		"gc_used",
		"gc_allocated",
		"gc_free",
		"gc_alloc",
		"gc_realloc_hit",
		"gc_realloc_miss"
	};

/**
 * @brief Блок статистики
 */
static int g_statbase = -1;

/**
 * @brief Размер памяти, используемой объектами LUA
 */
static size_t g_lua_gc_used = 0;

/**
 * @brief Размер памяти, выделенной под объекты LUA
 */
static size_t g_lua_gc_allocated = 0;

/**
 * @brief Глобальный LUA-контекст выполнения
 *
 * Все вызовы LUA-функций и скриптов, которые не передают управление другим
 * нитям должны делаться с помощью lua_pcall в этом контексте.
 */
static lua_State* g_rootL = NULL;

/**
 * @brief Статистика по использованию slab-памяти
 *
 * В килобайтах для соответствия collectgarbage ("count").
 */
static void
luaO_stat_cb (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, LUA_GC_USED     , (double)g_lua_gc_used/1024.0     );
	stat_gauge_static (_base, LUA_GC_ALLOCATED, (double)g_lua_gc_allocated/1024.0);
}

/**
 * @brief malloc/salloc аллокатор памяти для LUA
 */
static void*
luaO_realloc (void* _ud _unused_, void* _ptr, size_t _osize, size_t _nsize)
{
	if (cfg.lua_use_salloc == 0)
	{
		g_lua_gc_used += _nsize;
		g_lua_gc_used -= _osize;
		g_lua_gc_allocated += _nsize;
		g_lua_gc_allocated -= _osize;

		if (_nsize == 0)
		{
			stat_sum_static (g_statbase, LUA_GC_FREE, 1);
			free (_ptr);
			return NULL;
		}

		if (!_ptr)
		{
			_ptr = malloc (_nsize);
			if (_ptr)
				stat_sum_static (g_statbase, LUA_GC_ALLOC, 1);
			return _ptr;
		}

		_ptr = realloc (_ptr, _nsize);
		if (_ptr)
			stat_sum_static (g_statbase, LUA_GC_REALLOC_MISS, 1);
		return _ptr;
	}

	//
	// Удаление блока памяти
	//
	if (_nsize == 0)
	{
		if (_ptr)
 		{
			g_lua_gc_used      -= _osize;
			g_lua_gc_allocated -= salloc_usable_size (_ptr);
			stat_sum_static (g_statbase, LUA_GC_FREE, 1);

			sfree (_ptr);
		}

		return NULL;
	}

	//
	// Распределение нового блока памяти
	//
	if (!_ptr)
	{
		if (_nsize > 0)
		{
			void* ptr = salloc (_nsize);
			if (!ptr)
			{
				say_error ("%s: can't allocate memory with size:%zu", __func__, _nsize);
				return NULL;
			}

			g_lua_gc_used      += _nsize;
			g_lua_gc_allocated += salloc_usable_size (ptr);
			stat_sum_static (g_statbase, LUA_GC_ALLOC, 1);

			return ptr;
		}

		return NULL;
	}

	//
	// Увеличение блока памяти если не хватает ранее выделенного блока
	//
	if ((_osize < _nsize) && (salloc_usable_size (_ptr) < _nsize ))
	{
		void* ptr = salloc (_nsize);
		if (!ptr)
		{
			say_error ("%s: can't allocate memory with size:%zu", __func__, _nsize);
			return NULL;
		}

		memcpy (ptr, _ptr, MIN (_osize, _nsize));

		g_lua_gc_used += _nsize;
		g_lua_gc_used -= _osize;
		g_lua_gc_allocated += salloc_usable_size (ptr);
		g_lua_gc_allocated -= salloc_usable_size (_ptr);
		stat_sum_static (g_statbase, LUA_GC_REALLOC_MISS, 1);

		sfree (_ptr);
		return ptr;
	}

	//
	// В остальных случаях ничего не делаем, даже если есть возможность
	// уменьшить блок памяти. Предполагаем, что переменные LUA всё же
	// будут удаляться и зависать неиспользуемая память не будет
	//
	g_lua_gc_used += _nsize;
	g_lua_gc_used -= _osize;
	stat_sum_static (g_statbase, LUA_GC_REALLOC_HIT, 1);

	return _ptr;
}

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
luaO_panic_exc (lua_State* _L)
{
	const char* err = "unknown lua error";
	if (lua_isstring (_L, -1))
		err = lua_tostring (_L, -1);
	@throw [Error with_reason:err];
}

/**
 * @brief Замена стандартной функции error
 *
 * Стандартная реализация функции error добавляет в начале сообщения об
 * ошибке имя LUA файла и номер строки в которой была вызвана ошибка. Это
 * не даёт возможности передать iproto-ошибку как строку с формате:
 *     code:<код ошибки> reason:<сообщение>
 *
 * Поэтому заменяем стандартную функцию на свою. В случае если передаётся
 * ошибка в другом формате будет вызываться функция развёртывания стека,
 * что даст возможность понимать где именно возникла ошибка. Таким образом
 * получится сохранить оба функционала.
 */
static int
luaO_error (lua_State* _L)
{
	lua_error (_L);
	return 0;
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
	// Если с данным fiber не связан LUA-thread или вызов выполняется из
	// второй части yield процедуры, то возвращаем глобальный контекст
	//
	// Иначе возвращаем контекст выполняющегося LUA-thread
	//
	return (fiber->L && !fiber->Lyield) ? fiber->L : luaO_getrootL ();
}

void
luaO_checkctx (lua_State* _L, const char* _fname)
{
	//
	// Если данный участок LUA-скрипта в данном fiber выполняется в рамках
	// транзакции, которая уже обратилась к данным, то передавать управление
	// другим fibers нельзя!!!
	//
	if (fiber->txn && (fiber->txn->flags&FIBER_TXN_FLAG_NOYIELD))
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
	// Пытаемся декодировать стек и представить его в виде строки
	// если это не заранее известный формат ошибки
	//
	if (!lua_isstring (_L, -1) || (strncmp (lua_tostring (_L, -1), "code:", 5) != 0))
	{
		//
		// Если на вершине стека размещена не LUA-строка
		//
		if (!lua_isstring (_L, -1))
		{
			//
			// Если объект не задан или представляет собой NIL-значение или не
			// удалось вызвать метаметод __tostring для объекта или после его
			// вызова результат всё ещё не является строкой, то вызываем глобальную
			// функцию tostring
			//
			if (lua_isnoneornil (_L, -1) || !luaL_callmeta (_L, -1, "__tostring") || !lua_isstring (_L, -1))
			{
				lua_getglobal (_L, "tostring");
				lua_pushvalue (_L, -2);
				lua_call (_L, 1, 0);
			}

			//
			// Замещаем объект результатом вызова преобразования
			// в строку
			//
			lua_remove (_L, -2);
		}

		//
		// Декодируем стек
		//
		luaL_traceback (_L, _L, lua_tostring (_L, -1), 1);
	}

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

Error*
luaO_exc (lua_State* _L)
{
	assert (_L);

	//
	// Если описание ошибки не содержит кода, то по умолчанию используем
	// код неизвестной ошибки
	//
	int code = ERR_CODE_UNKNOWN_ERROR;

	//
	// Извлекаем со стека описание ошибки
	//
	const char* reason = lua_tostring (_L, -1);

	//
	// Если описание ошибки содержит её код и описание, то извлекаем их
	// из строки
	//
	if (strncmp (reason, "code:", 5) == 0)
	{
		char* r = strchr (reason, 'r');
		if (r && strncmp (r, "reason:", 7) == 0)
		{
			code   = atoi (reason + 5);
			reason = r + 7;
		}
	}

	//
	// Преобразуем ошибку в исключение
	//
	return iproto_exc (code, reason);
}

void
luaO_getglobal (lua_State* _L, const char* _gname, const char* _fname)
{
	assert (_L);
	assert (_fname);

	if (!_gname)
	{
		lua_getglobal (_L, _fname);
	}
	else
	{
		lua_getglobal (_L, _gname);
		lua_getfield (_L, -1, _fname);
		lua_remove (_L, -2);
	}
}

int
luaO_require (const char* _fname)
{
	//
	// Вызываться может и из нити без ассоциированного контекста LUA и
	// из нити с таким контекстом. Поэтому используем luaO_getL
	//
	lua_State* L = luaO_getL ();

	//
	// Загружаем заданный модуль
	//
	luaO_pushtraceback (L);
	lua_getglobal (L, "require");
	lua_pushstring (L, _fname);
	if (lua_pcall (L, 1, 0, -3) == 0)
	{
		say_info ("lua module '%s' loaded", _fname);
		lua_pop (L, 1);
		return 1;
	}

	//
	// Убираем со стека функцию трассировки
	//
	lua_remove (L, -2);

	//
	// Ошибка загрузки модуля в виде текстового сообщения расположена
	// на вершине стека
	//
	const char* err = lua_tostring (L, -1);

	//
	// Проверяем, что это не ошибка поиска модуля
	//
	{
		char buf[1024];
		snprintf (buf, sizeof (buf), "module '%s' not found", _fname);
		if (err && !strstr (err, buf))
			return -1;
	}

	//
	// Модуль не найден
	//
	return 0;
}

void
luaO_require_or_panic (const char* _fname, bool _panic_on_missing, const char* _fmt)
{
	//
	// Формат сообщения об ошибке по умолчанию
	//
	if (!_fmt)
		_fmt = "unable to load '%s' lua module: %s";

	//
	// Загружаем заданный модуль
	//
	switch (luaO_require (_fname))
	{
		//
		// Всё ok
		//
		case 1:
			return;

		//
		// Модуль не найден
		//
		case 0:
			if (!_panic_on_missing)
			{
				lua_pop (luaO_getL (), 1);
				return;
			}
			break;

		//
		// Прочие ошибки загрузки
		//
		default:
			break;
	}

	//
	// Фатальная ошибка
	//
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
	char lua_thread_name[32];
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
	// Ошибка при выполнении функции LUA
	//
	Error* ex = NULL;

	//
	// Здесь необходимо выполнить возврат управления, так как данная функция
	// может вызываться из fiber, который создал fiber, выполняющий код LUA и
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
	// Если данный fiber прервали, то ничего не запускаем, а всё чистим за
	// собой и выходим
	//
	if ((fiber_idle () == 0) && !fiber_is_cancelled (fiber))
	{
		int status = LUA_YIELD;
		@try
		{
			//
			// Передаём управление в LUA thread, который вызовет заданную на стеке
			// функцию при первом переключении или продолжит её выполнение при
			// последующих с передачей в точку продолжения результатов выполнения
			// второй части yield-функции
			//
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
		}
		@catch (Error* e)
		{
			status = LUA_ERRRUN;
			ex = e;
		}
		@catch (...)
		{
			status = LUA_ERRRUN;
			ex = [Error with_format:"%s: unknown exception", __func__];
		}

		//
		// Если выполнение LUA функции завершилось ошибкой, но сама ошибка
		// ещё не установлена (находится на вершине стека в виде текстовой
		// строки)
		//
		assert (!fiber->Lyield);
		if ((status != LUA_OK) && !ex)
		{
			if (lua_gettop (fiber->L) < 1)
			{
				ex = [Error with_format:"%s: LUA error (gettop = %d) but no stack or error "
										"message on it", __func__, lua_gettop (fiber->L)];
			}
			else
			{
				//
				// Декодируем стек
				//
				luaO_traceback (fiber->L);

				//
				// Преобразуем строку с вершины стека в исключение
				//
				ex = luaO_exc (fiber->L);
			}
		}

		//
		// Если функция вернула какой-то результат и это не ошибка и вызов был
		// из корневого контекста, то возвращаем результат через стек корневого
		// контекст
		//
		// Невозможно гарантировать существование любого другого контекста вызова
		// кроме корневого, поэтому результат функции, выполняемой в параллельном
		// LUA-thread, возвращаем только для него, для других контекстов результаты
		// игнорируем
		//
		if (!ex && (lua_gettop (fiber->L) > 0) && (_L == luaO_getrootL ()))
			lua_xmove (fiber->L, _L, lua_gettop (fiber->L));
	}

	//
	// Убираем ссылку на LUA thread из глобальной таблицы и отвязываем fiber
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
 * @brief Инициализация корневого контекста LUA
 *
 * До запуска всех остальных модулей требуется, чтобы был доступен корневой
 * контекст LUA, в который и будут загружаться все функции и дополнительные
 * модули. По максимуму загружаем туда всё, что не требует запуска других
 * иодулей LUA.
 */
static void
luaO_module_root_init ()
{
	assert (!g_rootL);

	//
	// Регистрируем блок для учёта статистики
	//
	g_statbase = stat_register_any ("lua", luaO_stat_cb, NULL, g_lua_stat_ops, nelem (g_lua_stat_ops));

	//
	// Создаём корневой контекст LUA с нашим аллокатором памяти
	//
	g_rootL = lua_newstate (luaO_realloc, NULL);
	if (!g_rootL)
		panic ("%s: can't create root LUA", __func__);

	//
	// В процессе начальной инициализации LUA все ошибки считаем фатальными
	//
	lua_atpanic (g_rootL, luaO_panic);

	//
	// Инициализация базовых LUA-библиотек из состава luajit
	//
	luaL_openlibs (g_rootL);

	//
	// Регистрация глобальной функции вывода сообщений в лог
	//
	lua_register (g_rootL, "print", luaO_print);

	//
	// Регистрируем функцию ctime как часть модуля os
	//
	lua_getglobal (g_rootL, "os");
	lua_pushcfunction (g_rootL, luaO_os_ctime);
	lua_setfield (g_rootL, -2, "ctime");
	lua_pop (g_rootL, 1);

	//
	// Запоминаем функцию трассировки в глобальном контексте для быстрого
	// вызова
	//
	lua_pushcfunction (g_rootL, luaO_traceback);
	g_traceback_i = luaL_ref (g_rootL, LUA_REGISTRYINDEX);

	//
	// Если в конфигурации заданы пути поиска LUA-скриптов, то устанавливаем
	// их в переменной package.path
	//
	if (cfg.lua_path)
	{
		lua_getglobal (g_rootL, "package");
		lua_pushstring (g_rootL, cfg.lua_path);
		lua_setfield (g_rootL, -2, "path");
		lua_pop (g_rootL, 1);
	}
}

/**
 * @brief Инициализация LUA-подсистемы octopus
 *
 * Заключается в загрузке и выполнении скрипта prelude.lua, который
 * собственно загружает и инициализирует все базовые компоненты.
 */
static void
luaO_module_init ()
{
	//
	// После загрузки базового функционала можно настроить в качестве
	// реакции на ошибку выброс исключения, которая не останавливает
	// работу инстанса
	//
	lua_atpanic (g_rootL, luaO_panic_exc);

	//
	// Регистрация глобальной функций обработки ошибок (замещает
	// стандартную функцию error)
	//
	lua_register (g_rootL, "error", luaO_error);

	//
	// Запускаем встроенный в octopus LUA-скрипт prelude.lua, который
	// обеспечивает загрузку нужного функционала LUA, который не задан
	// в виде C-модулей
	//
	luaO_require_or_panic ("prelude", true, NULL);
}

/**
 * @brief Загрузка init.lua
 */
static void
luaO_module_lua_init ()
{
	//
	// Если есть то запускаем скрипт init.lua, который позволяет
	// администраторам загрузить и запустить всё, что не требует
	// дополнительного функционала модулей (например не зависит
	// от LUA части модуля Box)
	//
	luaO_require_or_panic ("init", false, NULL);
}

/**
 * @brief Загрузка run.lua
 */
static void
luaO_module_lua_run ()
{
	//
	// Если есть то запускаем скрипт run.lua, который позволяет
	// администраторам загрузить и запустить всё, что должно
	// работать после запуска инстанса в нормальном режиме
	//
	if (rcvr_mode () == RCVR_MODE_PRIMARY)
		luaO_require_or_panic ("run", false, NULL);
}

/**
 * @brief Базовая часть инициализации LUA-подсистемы octopus
 */
static struct tnt_module g_module_lua_root =
{
	.name = "lua/root",
	.init = luaO_module_root_init
};

/**
 * @brief Финальная часть инициализации LUA-подсистемы octopus
 */
static const char* g_module_lua_depend[] = {"lua/root",
											"lua/tbuf",
											"lua/fiber",
											"lua/index",
											"lua/socket",
											"lua/iproto",
											NULL};
static struct tnt_module g_module_lua =
{
	.name   = "lua",
	.depend = g_module_lua_depend,
	.init   = luaO_module_init
};

/**
 * @brief Запуск скрипта init.lua
 *
 * Запуск скрипта init.lua сделан отдельным этапом инициализации, чтобы
 * дополнительные модули могли указать, что они должны быть запущены до
 * его выполнения, чтобы их функционал был доступен в нём (для примера
 * смотри stat.m и onlineconf.m задание зависимости before).
 */
static const char* g_module_lua_init_depend[] = {"lua", NULL};
static struct tnt_module g_module_lua_init =
{
	.name   = "lua/init",
	.depend = g_module_lua_init_depend,
	.init   = luaO_module_lua_init
};

/**
 * @brief Запуск скрипта run.lua
 */
static const char* g_module_lua_run_depend[] = {"lua/init", NULL};
static struct tnt_module g_module_lua_run =
{
	.name    = "lua/run",
	.depend  = g_module_lua_run_depend,
	.restart = luaO_module_lua_run
};

register_module (g_module_lua_root)
register_module (g_module_lua)
register_module (g_module_lua_init)
register_module (g_module_lua_run)
register_source ()
