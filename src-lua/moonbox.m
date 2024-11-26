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

#import <shard.h>

const int object_space_max_idx = MAX_IDX;

struct object_space *
object_space_l(Box *box, int n)
{
	@try {
		return object_space(box, n);
	}
	@catch (Error *e) {
		return NULL;
	}
}

int
shard_box_next_primary_n(int n)
{
	int i = MAX_SHARD;
	n++;
	if (n < 0) n = 0;
	for (;i>0;n++,i--) {
		if (n >= MAX_SHARD)
			n = 0;
		if (shard_rt[n].shard &&
		    shard_rt[n].shard->executor &&
		    ![shard_rt[n].shard is_replica])
			return n;
	}
	return -1;
}

bool
box_is_primary(Box* box)
{
	return ![box->shard is_replica];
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

struct tnt_object *
box_small_tuple_palloc_clone(struct tnt_object *obj)
{
	assert(obj->type == BOX_SMALL_TUPLE);
	int obj_size = sizeof(struct tnt_object) + sizeof(struct box_small_tuple) + tuple_bsize(obj);
	struct tnt_object *copy = palloc(fiber->pool, obj_size);
	return memcpy(copy, obj, obj_size);
}

static int
push_obj(struct lua_State *L, struct tnt_object *obj)
{
	if (obj)
	{
		switch (obj->type)
		{
			case BOX_TUPLE:
				object_incr_ref_autorelease(obj);
				lua_pushlightuserdata(L, obj);
				return 1;

			case BOX_SMALL_TUPLE:
				obj = box_small_tuple_palloc_clone(obj);
				lua_pushlightuserdata(L, obj);
				return 1;

			default:
				assert (false && "unexpected tuple type");
				break;
		}
	}

	return 0;
}

static int
luaT_box_dispatch(struct lua_State *L)
{
	size_t len;
	const char *req;
	int op = luaL_checkinteger(L, 1);

	if (lua_type(L, 2) == ~LJ_TCDATA) {
		char * const *p = lua_topointer(L, 2);
		req = *p;
		len = luaL_checkinteger(L, 3);
	} else {
		req = luaL_checklstring(L, 2, &len);
	}
	@try {
		struct box_op *bop = box_prepare(fiber->txn, op, req, len);
		if ((bop->flags & BOX_RETURN_TUPLE) == 0)
			return 0;

		if (bop->ret_obj != NULL)
			return push_obj(L, bop->ret_obj);
	}
	@catch (Error *e) {
		if ([e respondsTo:@selector(code)])
			lua_pushfstring(L, "code:%d reason:%s", [(id)e code], e->reason);
		else
			lua_pushstring(L, e->reason);
		[e release];
		lua_error(L);
	}
	return 0;
}

static const struct luaL_Reg boxlib [] = {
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
box_dispach_lua (struct netmsg_head* _wbuf, struct iproto* _req)
{
	WITH_AUTORELEASE;

	struct tbuf data = TBUF (_req->data, _req->data_len, fiber->pool);

	//
	// Игнорируем флаги
	//
	(void)read_u32 (&data);

	//
	// Длина имени lua-скрипта
	//
	u32 flen = read_varint32 (&data);
	//
	// Имя lua-скрипта
	//
	const char* fname = read_bytes (&data, flen);
	//
	// Число аргументов lua-скрипта
	//
	u32 nargs = read_u32 (&data);

	//
	// Инициализируем временный буфер, который будет использоваться для
	// формирования результата работы lua-скрипта с тем же контекстом
	// памяти, что и буфер, в который затем будет перенесено содержание
	// временного буфера для отправки клиенту
	//
	// Отдельный буфер нужен, чтобы можно было сформировать результат не
	// трогая буфер для отправки ответов клиенту. Это позволяет сначала
	// выполнить lua-скрипт и сформировать ответ клиенту, а уже потом
	// попытаться сохранить запись в журнале. При сбое lua-скрипта или
	// записи в журнал буфер будет выброшен и клиенту будет отправлено
	// сообщение об ошибке с использованием общего механизма исключений
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Весь код выполняем в блоке try, чтобы корректно очистить wbuf при
	// выбросе исключения
	//
	@try
	{
		//
		// Виртуальная машина lua, связанная с данной нитью
		//
		lua_State* L = fiber->L;
		luaO_pushtraceback (L);
		//
		// Запоминаем текущее положение стека виртуальной lua-машины
		//
		// С помощью специального атрибута устанавливаем функцию восстановления
		// стека виртуальной LUA-машины в запомненное значение при любом выходе
		// из функции
		//
		int __attribute__((cleanup(restore_top))) top = lua_gettop (L);

		//
		// При первом вызове кэшируем идентификатор функции-обёртки для запуска
		// lua-скриптов
		//
		if (box_entry_i == 0)
		{
			lua_getglobal (L, "box");
			lua_getfield (L, -1, "entry");
			lua_remove (L, -2);

			box_entry_i = luaL_ref (L, LUA_REGISTRYINDEX);
		}

		//
		// Настраиваем вызов функции запуска lua-скриптов с передачей ей в
		// качестве параметров имени запускаемого lua-скрипта и параметров
		// запроса и временного буфера для формирования ответа/результата
		//
		lua_rawgeti (L, LUA_REGISTRYINDEX, box_entry_i);
		lua_pushlstring (L, fname, flen);
		lua_pushlightuserdata (L, &wbuf);
		lua_pushlightuserdata (L, _req);

		//
		// Проверяем возможность размещения на стеке переданного в запросе
		// числа аргументов lua-скрипта
		//
		if (!lua_checkstack (L, nargs))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many args to exec_lua");
		//
		// Размещаем аргументы lua-скрипта на стеке виртуальной машины
		//
		for (int i = 0; i < nargs; ++i)
			read_push_field (L, &data);

		//
		// Запускаем lua-скрипт через обёртку box.entry. При ошибке на стеке
		// будет размещено её текстовое описание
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
		// Новое положение стека
		//
		int newtop = lua_gettop (L);
		//
		// Если положение стека изменилось, значит были возвращены какие-то
		// данные, которые надо передать клиенту иначе ответ уже полностью
		// сформирован во временном буфере и больше ничего делать не надо
		//
		if (newtop != top)
		{
			//
			// Из lua-скрипта можно вернуть либо три параметра (имя функции
			// упаковки результата в выходной буфер (1), код ответа (2) и
			// собственно результат (3)), либо два параметра (имя функции
			// упаковки результата в выходной буфер (1), код ответа (2) и
			// пустой результат). Во втором случае ничего делать не надо
			// кроме формирования заголовка ответа с соответствующим кодом
			//
			if ((newtop != (top + 3)) && (newtop != (top + 2)))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS,
                                                "illegal return from wrapped lua script '%.*s'",
                                                flen,
                                                fname);

			//
			// Формируем во временном буфере ответ клиенту с кодом ответа,
			// который вернул lua-скрипт
			//
			struct iproto_retcode* reply = iproto_reply (&wbuf, _req, lua_tointeger (L, top + 2));
			//
			// Если в качестве результата была возвращена функция упаковки
			// результата в буфер и результаты вызова lua-скрипта (иначе
			// результаты не нужны, достаточно кода ответа)
			//
			if ((newtop == (top + 3)) && !lua_isnil (L, top + 3))
			{
				//
				// Удаляем со стека код ответа, он уже использован, а функция
				// упаковки результата в буфер ожидает только самого результата
				// как первого параметра и второго --- указателя на буфер, в
				// который нужно упаковать результат
				//
				lua_remove (L, top + 2);
				//
				// Добавляем на стек указатель на временный буфер для упаковки
				// результата
				//
				lua_pushlightuserdata (L, &wbuf);

				//
				// Вызываем функцию упаковки результата в буфер. При ошибке
				// выбрасываем исключение с описанием ошибки, которое сохранёно
				// на стеке
				//
				if (lua_pcall (L, 2, 0, top))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, lua_tostring (L, -1));
			}

			//
			// Пересчитываем параметры ответа
			//
			iproto_reply_fixup (&wbuf, reply);
		}

		//
		// Пытаемся сохранить изменения, сделанные lua-скриптом в журнале. В
		// этой точке управление может быть передано другим нитям и могут быть
		// запущены параллельные транзакции
		//
		if (fiber->txn && (box_submit (fiber->txn) == -1))
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

		//
		// Всё ок, переносим данные из временного буфера в буфер для отправки
		// клиенту. Данная процедура именно переносит данные, поэтому чистить
		// wbuf после этого нет необходимости, но для "красоты" вызываем
		// функцию очистки
		//
		// В данной точке уже не будет выброшено никаких исключений, так как
		// при переносе данных из буфера в буфер просто меняются указатели
		//
		netmsg_concat (_wbuf, &wbuf);
		netmsg_head_dealloc (&wbuf);
	}
	@catch (IProtoError* e)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' error[%d]:%s", __func__,
				   flen, fname, [e code], [e reason]);
		@throw;
	}
	@catch (Error* e)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' error:%s", __func__,
				   flen, fname, [e reason]);
		@throw;
	}
	@catch (...)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' unknown error", __func__,
				   flen, fname);
		@throw;
	}
}

register_source ();
