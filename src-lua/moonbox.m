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

#import <src-lua/octopus_lua.h>
#include <third_party/luajit/src/lj_obj.h> /* for LJ_TCDATA */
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
 * @brief Следующий за заданным (по циклу) шард типа Box, для которого данный
 *        инстанс является лидером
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
	// Ни одного подходящего шарда в списке не осталось
	//
	return -1;
}

bool
box_is_primary (Box* box)
{
	return [[box shard] role] == SHARD_ROLE_LEADER;
}

u32 *
box_tuple_cache_update(int cardinality, const unsigned char *data)
{
	u32 *cache = palloc(fiber->pool, 2 * cardinality * sizeof(u32));
	const unsigned char *field = data;
	for (int i = 0; i < cardinality; i++) {
		u32 len = LOAD_VARINT32(field);
		cache[i * 2] = len;
		cache[i * 2 + 1] = field - data;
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
 * @brief Извлечь из стека указатель на данные и их размер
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
 * обработки LUA-скрипта. Требуется, чтобы операции одной транзакции
 * шли последовательно и не перемешивались с операциями других транзакций.
 */
static int
luaT_box_dispatch (struct lua_State* _L)
{
	//
	// Модификации доступны только в рамках транзакции
	//
	if (!fiber->txn)
	{
		lua_pushstring (_L, "lua has not associated transaction");
		lua_error (_L);
		return 0;
	}

	int op = luaL_checkinteger (_L, 1);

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
		// Если объект состояния не валиден, то выполнить изменения данных
		// нельзя
		//
		if ([box state] != SHARD_STATE_VALID_D)
			raise_fmt ("shard:%"PRIu16" is not in valid state", [[box shard] id]);

		//
		// Если запущена длительная операция, то сообщаем, что команда не может
		// быть выполнена
		//
		if ([box opstate]&BOX_OPSTATE_LONG_OPERATION)
			raise_fast ("long operation in progress");

		//
		// Выполняем операцию
		//
		struct box_op* bop = box_prepare (fiber->txn, op, req, len);

		//
		// Результат выполнения операции
		//
		if ((bop->flags&BOX_RETURN_TUPLE) == 0)
			return 0;
		if (bop->ret_obj != NULL)
			return push_obj (_L, bop->ret_obj);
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
luaT_openbox(struct lua_State *L)
{
        lua_getglobal(L, "package");
        lua_getfield(L, -1, "path");
        lua_pushliteral(L, ";mod/box/src-lua/?.lua");
        lua_concat(L, 2);
        lua_setfield(L, -2, "path");
        lua_pop(L, 1);

	luaL_findtable(L, LUA_GLOBALSINDEX, "box", 0);
	luaL_register(L, NULL, boxlib);
	lua_pop(L, 1);

	luaO_pushtraceback(L);
	lua_getglobal(L, "require");
        lua_pushliteral(L, "box_prelude");
	if (lua_pcall(L, 1, 0, -3) != 0)
		panic("moonbox: %s", lua_tostring(L, -1));
	lua_pop(L, 1);
}

static void restore_top(int *top) {
	lua_settop(fiber->L, *top-1);
}

static void
read_push_field(lua_State *L, struct tbuf *buf)
{
	void *p = buf->ptr;
	u32 data_len = read_varint32(buf);

	if (unlikely(buf->ptr + data_len > buf->end)) {
		buf->ptr = p;
		tbuf_too_short();
	} else {
		lua_pushlstring(L, buf->ptr, data_len);
		buf->ptr += data_len;
	}
}

static int box_entry_i = 0;
void
box_dispach_lua (struct netmsg_head* _wbuf, struct iproto* _request)
{
	WITH_AUTORELEASE;

	lua_State* L = fiber->L;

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

	luaO_pushtraceback (L);
	int __attribute__((cleanup(restore_top))) top = lua_gettop (L);

	if (box_entry_i == 0)
	{
		lua_getglobal (L, "box");
		lua_getfield (L, -1, "entry");
		lua_remove (L, -2);
		box_entry_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}
	lua_rawgeti (L, LUA_REGISTRYINDEX, box_entry_i);

	lua_pushlstring (L, fname, flen);
	lua_pushlightuserdata (L, _wbuf);
	lua_pushlightuserdata (L, _request);

	if (!lua_checkstack (L, nargs))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many args to exec_lua");

	for (int i = 0; i < nargs; ++i)
		read_push_field (L, &data);

	//
	// FIXME: switch to native exceptions ?
	//
	if (lua_pcall (L, 3 + nargs, LUA_MULTRET, top))
	{
		const char* reason = lua_tostring (L, -1);
		int code = ERR_CODE_ILLEGAL_PARAMS;

		if (strncmp (reason, "code:", 5) == 0)
		{
			char* r = strchr (reason, 'r');
			if (r && strncmp (r, "reason:", 7) == 0)
			{
				code = atoi (reason + 5);
				reason = r + 7;
			}
		}

		iproto_raise (code, reason);
	}

	if (box_submit (fiber->txn) == -1)
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

	int newtop = lua_gettop(L);
	if (newtop != top)
	{
		if ((newtop != (top + 3)) && (newtop != (top + 2)))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "illegal return from wrapped function %s", fname);

		struct netmsg_mark mark;
		netmsg_getmark (_wbuf, &mark);

		struct iproto_retcode* reply = iproto_reply(_wbuf, _request, lua_tointeger (L, top + 2));
		if ((newtop == (top + 3)) && !lua_isnil (L, top + 3))
		{
			lua_remove (L, top + 2);
			lua_pushlightuserdata (L, _wbuf);

			if (lua_pcall (L, 2, 0, top))
			{
				netmsg_rewind (_wbuf, &mark);

				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, lua_tostring (L, -1));
			}
		}

		iproto_reply_fixup (_wbuf, reply);
	}
}

register_source ()
