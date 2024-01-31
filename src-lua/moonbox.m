/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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

#import <util.h>
#import <fiber.h>
#import <say.h>
#import <pickle.h>
#import <assoc.h>
#import <net_io.h>
#import <index.h>

#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>

#include <third_party/luajit/src/lj_obj.h> /* for LJ_TCDATA */

#import <src-lua/octopus_lua.h>
#import <mod/box/op.h>
#import <mod/box/box.h>
#import <mod/box/src-lua/moonbox.h>

#import <log_io_recovery.h>

const int object_space_max_idx = MAX_IDX;

/**
 * @brief Получить заданную таблицу с перехватом исключения
 */
struct object_space*
object_space_l (Box* _box, int _n)
{
	//
	// Проверяем класс переданного объекта, чтобы гарантировать, что это
	// именно Box. На тип можно не обращать внимание, так без проверки
	// это просто указатель на некий класс Objective-C
	//
	if ((id)([_box class]) != [Box class])
		return NULL;

	@try
	{
		return object_space (_box, _n);
	}
	@catch (Error* e)
	{
		return NULL;
	}
}

/**
 * @brief Следующий за заданным (по увеличению значения идентификатора) шард
 *        типа Box, для которого данный инстанс является лидером
 */
int
shard_box_next_primary_n (int _n)
{
	//
	// Если _n < 0, то начинаем поиск шарда с нулевого индекса, иначе начинаем
	// поиск со следующего за заданным
	//
	if (++_n < 0)
		_n = 0;

	//
	// Проходим по всем шардам (за это отвечает переменная цикла i), пока не
	// найдём следующий подходящий (включая тот, который был нам передан, если
	// он единственный шард в списке)
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i, ++_n)
	{
		//
		// Замыкаем список шардов в кольцо
		//
		if (_n >= MAX_SHARDS)
			_n = 0;

		//
		// Если подходящий шард найден, то возвращаем его идентификатор
		//
		id<Shard> shard = rcvr_shard (_n);
		if (shard && [shard executor] && ([(id)([shard executor]) class] == [Box class]) &&
				([[shard executor] state] == SHARD_STATE_VALID_D) && ([shard role] == SHARD_ROLE_LEADER))
			return _n;
	}

	//
	// Ни одного подходящего шарда в списке нет (список пуст)
	//
	return -1;
}

/**
 * @brief Проверить, находится ли заданный объект состояния на лидере шарда
 */
bool
box_is_primary (Box* _box)
{
	//
	// Проверяем класс переданного объекта, чтобы гарантировать, что это
	// именно Box. На тип можно не обращать внимание, так без проверки
	// это просто указатель на некий класс Objective-C
	//
	if ((id)([_box class]) != [Box class])
		return false;

	return [[_box shard] role] == SHARD_ROLE_LEADER;
}

/**
 * @brief Закешировать длины и позиции полей записи в памяти нити
 */
u32*
box_tuple_cache_update (int _cardinality, const unsigned char* _data)
{
	u32* cache = palloc (fiber->pool, 2*_cardinality*sizeof (u32));

	const unsigned char* field = _data;
	for (int i = 0; i < _cardinality; ++i)
	{
		u32 len = LOAD_VARINT32 (field);

		cache[i*2]     = len;
		cache[i*2 + 1] = field - _data;

		field = field + len;
	}

	return cache;
}

/**
 * @brief Создать копию объекта в пуле памяти нити
 */
struct tnt_object*
box_small_tuple_palloc_clone (struct tnt_object* _obj)
{
	assert (_obj->type == BOX_SMALL_TUPLE);

	int osize = sizeof (struct tnt_object) + sizeof (struct box_small_tuple) + tuple_bsize (_obj);
	struct tnt_object *copy = palloc (fiber->pool, osize);
	return memcpy (copy, _obj, osize);
}

/**
 * @brief Разместить копию объекта на стеке LUA
 */
static int
push_obj (struct lua_State* _L, struct tnt_object* _obj)
{
	assert ((_obj->type == BOX_TUPLE) || (_obj->type == BOX_SMALL_TUPLE));

	switch (_obj->type)
	{
		case BOX_TUPLE:
			object_incr_ref_autorelease (_obj);
			lua_pushlightuserdata (_L, _obj);
			return 1;

		case BOX_SMALL_TUPLE:
			_obj = box_small_tuple_palloc_clone (_obj);
			lua_pushlightuserdata (_L, _obj);
			return 1;
	}

	return 0;
}

/**
 * @brief Извлечь из стека LUA указатель на данные и их размер
 */
static inline const char*
luaT_checkdata (struct lua_State* _L, int _idx, size_t* _len)
{
	char* const* p = lua_topointer (_L, _idx);
	*_len = luaL_checkinteger (_L, _idx + 1);
	return *p;
}

/**
 * @brief Точка входа для изменения данных из LUA-скриптов
 *
 * Добавляет заданную операцию в транзакцию, связанную с данной нитью
 * обработки LUA-скрипта.
 *
 * Требуется, чтобы операции одной транзакции шли последовательно и не
 * перемешивались с операциями других транзакций. Это гарантируется
 * реализацией функций передачи управления fiber.yield и fiber.sleep,
 * которые доступны в LUA-скриптах. См. octopus_lua.m.
 */
static int
luaT_box_dispatch (struct lua_State* _L)
{
	//
	// Модификации доступны только в рамках транзакции
	//
	if (!fiber->txn)
	{
		lua_pushstring (_L, "LUA has no associated transaction");
		lua_error (_L);
		return 0;
	}

	//
	// Код операции размещён в первом параметре функции
	//
	int op = luaL_checkinteger (_L, 1);

	//
	// В следующих одном или двух параметрах размещены данные операции
	//
	const char* req = NULL;
	size_t len = 0;
	if (lua_type (_L, 2) == ~LJ_TCDATA)
		req = luaT_checkdata (_L, 2, &len);
	else
		req = luaL_checklstring (_L, 2, &len);

	@try
	{
		//
		// Объект состояния, который связан с нитью (см. комментарии к
		// box.m:shard_box)
		//
		Box* box = ((struct box_txn*)fiber->txn)->box;
		assert (box);

		//
		// Если для объекта состояния запущена длительная операция, то сообщаем,
		// что изменение данных не может быть выполнено. Проверяем здесь, так
		// как на этапе вызова LUA-скрипта нельзя понять будет ли он только
		// читать данные или будет их ещё и менять, поэтому там данная проверка
		// невозможна
		//
		if ([box opstate]&BOX_OPSTATE_LONG_OPERATION)
			raise_fast ("long operation in progress, data is read only");

		//
		// Выполняем операцию без фиксации тразакции
		//
		struct box_op* bop = box_prepare (fiber->txn, op, req, len);

		//
		// Результат выполнения операции
		//
		return (bop->flags&BOX_RETURN_TUPLE) ? push_obj (_L, bop->ret_obj) : 0;
	}
	@catch (Error* e)
	{
		if ([e respondsTo:@selector (code)])
			lua_pushfstring (_L, "code:%d reason:%s", [(id)e code], e->reason);
		else
			lua_pushstring (_L, e->reason);

		[e release];
		lua_error (_L);
	}

	return 0;
}

static const struct luaL_Reg boxlib [] =
	{
		{"_dispatch", luaT_box_dispatch},
		{NULL, NULL}
	};


void
luaT_openbox (struct lua_State* _L)
{
	lua_getglobal (_L, "package");
	lua_getfield (_L, -1, "path");
	lua_pushliteral (_L, ";mod/box/src-lua/?.lua");
	lua_concat (_L, 2);
	lua_setfield (_L, -2, "path");
	lua_pop (_L, 1);

	luaL_findtable (_L, LUA_GLOBALSINDEX, "box", 0);
	luaL_register (_L, NULL, boxlib);
	lua_pop (_L, 1);

	luaO_pushtraceback (_L);
	lua_getglobal (_L, "require");
	lua_pushliteral (_L, "box_prelude");
	if (lua_pcall (_L, 1, 0, -3) != 0)
		panic ("moonbox: %s", lua_tostring(_L, -1));
	lua_pop (_L, 1);
}

/**
 * @brief Восстановление стека виртуальной LUA-машины, связанной с данной
 *        нитью, в заданное значение
 */
static void
restore_top (int* _top)
{
	lua_settop (fiber->L, *_top - 1);
}

/**
 * @brief Разместить на стеке виртуальной LUA-машины следующий аргумент
 *        LUA-скрипта, прочитанный из буфера
 */
static void
read_push_field (lua_State* _L, struct tbuf* _buf)
{
	//
	// Запоминаем начальное положение указателя на данные в буфере для
	// восстановления в случае ошибки
	//
	void* p = _buf->ptr;
	@try
	{
		//
		// Читаем размер поля
		//
		u32 data_len = read_varint32 (_buf);

		//
		// Помещаем указатель на данные поля на стек виртуальной LUA-машины
		//
		lua_pushlstring (_L, read_bytes (_buf, data_len), data_len);
	}
	@catch (id)
	{
		//
		// Возвращаем буфер в начальное состояние
		//
		_buf->ptr = p;

		//
		// ... и пробрасываем исключение дальше
		//
		@throw;
	}
}

/**
 * @brief Кэшируем идентификатор функции запуска LUA-скриптов для
 *        ускорения последующих вызовов
 */
static int box_entry_i = 0;

void
box_dispach_lua (struct netmsg_head* _wbuf, struct iproto* _request)
{
	WITH_AUTORELEASE;

	struct tbuf data = TBUF (_request->data, _request->data_len, fiber->pool);

	//
	// Игнорируем флаги
	//
	(void)read_u32 (&data);

	//
	// Длина имени Lua-процедуры
	//
	u32 flen  = read_varint32 (&data);
	//
	// Имя Lua-процедуры
	//
	void* fname = read_bytes (&data, flen);
	//
	// Число аргументов Lua-процедуры
	//
	u32 nargs = read_u32 (&data);

	//
	// Виртуальная машина LUA, связанная с данной нитью
	//
	lua_State* L = fiber->L;
	luaO_pushtraceback (L);
	//
	// Запоминаем текущее положение стека виртуальной LUA-машины
	//
	// С помощью специального атрибута устанавливаем функцию восстановления
	// стека виртуальной LUA-машины в запомненное значение при любом выходе
	// из функции
	//
	int __attribute__((cleanup(restore_top))) top = lua_gettop (L);

	//
	// При первом вызове кэшируем идентификатор функции запуска LUA-скриптов
	//
	if (box_entry_i == 0)
	{
		lua_getglobal (L, "box");
		lua_getfield (L, -1, "entry");
		lua_remove (L, -2);

		box_entry_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Настраиваем вызов функции запуска LUA-скриптов с передачей ей в качестве
	// параметров имени запускаемого LUA-скрипта и параметров запроса и буфера
	// для формирования ответа
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, box_entry_i);
	lua_pushlstring (L, fname, flen);
	lua_pushlightuserdata (L, _wbuf);
	lua_pushlightuserdata (L, _request);

	//
	// Проверяем возможность размещения на стеке переданного в запросе числа
	// аргументов LUA-скрипта
	//
	if (!lua_checkstack (L, nargs))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many args to exec_lua");
	//
	// Размещаем аргументы LUA-скрипта на стеке виртуальной машины
	//
	for (int i = 0; i < nargs; ++i)
		read_push_field (L, &data);

	//
	// Запускаем LUA-скрипт через обёртку, если произошла ошибка, то на
	// стеке будет размещего её текстовое описание
	//
	// FIXME: switch to native exceptions?
	//
	if (lua_pcall (L, 3 + nargs, LUA_MULTRET, top))
	{
		//
		// Если описание ошибки не содержит кода, то по умолчанию используем
		// код неверных параметров
		//
		int code = ERR_CODE_ILLEGAL_PARAMS;

		//
		// Извлекаем со стека описание ошибки
		//
		const char* reason = lua_tostring (L, -1);

		//
		// Если описание ошибки содержит её код и описание, то извлекаем их
		// из строки
		//
		if (strncmp (reason, "code:", 5) == 0)
		{
			char* r = strchr (reason, 'r');
			if (r && strncmp (r, "reason:", 7) == 0)
			{
				code = atoi (reason + 5);
				reason = r + 7;
			}
		}

		//
		// Преобразуем ошибку в исключение
		//
		iproto_raise (code, reason);
	}

	//
	// Пытаемся сохранить изменения, сделанные скриптом
	//
	if (fiber->txn && (box_submit (fiber->txn) == -1))
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

	//
	// Новое положение стека
	//
	int newtop = lua_gettop (L);
	//
	// Если положение стека изменилось, значит были возвращены какие-то данные,
	// которые надо передать клиенту иначе ответ уже полностью сформирован в
	// буфере и больше ничего делать не надо
	//
	if (newtop != top)
	{
		//
		// Вернуть можно либо три параметра (имя функции записи результата в
		// выходной буфер (1), код ответа (2) и собственно результат (3)), либо
		// два параметра (имя функции записи результата в выходной буфер (1),
		// код ответа (2) и пустой результат). Во втором случае ничего делать
		// не надо кроме формирования заголовка ответа с соответствующим кодом
		//
		if ((newtop != (top + 3)) && (newtop != (top + 2)))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "illegal return from wrapped function %s", fname);

		//
		// Запоминаем текущую позицию в буфере, чтобы его состояние можно было
		// откатить при ошибке упаковки результата в буфер
		//
		struct netmsg_mark mark;
		netmsg_getmark (_wbuf, &mark);

		//
		// Формируем ответ клиенту с кодом ответа, который вернул LUA-скрипт
		//
		struct iproto_retcode* reply = iproto_reply (_wbuf, _request, lua_tointeger (L, top + 2));
		//
		// Если в качестве результата была возвращена функция записи результата
		// в буфер и результаты вызова LUA-скрипта (иначе результаты не нужны,
		// достаточно кода ответа)
		//
		if ((newtop == (top + 3)) && !lua_isnil (L, top + 3))
		{
			//
			// Удаляем со стека код ответа, он уже использован, а функция
			// записи результата в буфер ожидает только самого результата
			// как первого параметра и второго --- указателя на буфер, в
			// который нужно записать результат
			//
			lua_remove (L, top + 2);
			//
			// Добавляем на стек указатель на буфер
			//
			lua_pushlightuserdata (L, _wbuf);

			//
			// Вызываем функцию записи результата в буфер
			//
			if (lua_pcall (L, 2, 0, top))
			{
				//
				// При ошибке отматываем буфер в начальное состояние полностью
				// вабрасывая ранее сформированный ответ
				//
				netmsg_rewind (_wbuf, &mark);
				//
				// Выбрасываем исключение с указанным сообщением
				//
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, lua_tostring (L, -1));
			}
		}

		//
		// Пересчитываем параметры ответа
		//
		iproto_reply_fixup (_wbuf, reply);
	}
}

register_source ()
