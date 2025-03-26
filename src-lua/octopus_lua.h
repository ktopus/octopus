/**
 * @file
 * @brief Интеграция LUA для работы в составе модуля Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __OCTOPUS_LUA_H
#define __OCTOPUS_LUA_H

#include <third_party/luajit/src/lua.h>
#include <third_party/luajit/src/lualib.h>
#include <third_party/luajit/src/lauxlib.h>

#include <fiber.h>

struct lua_src
{
	const char *name;
	const char *start;
	size_t size;
};

extern struct lua_State* root_L;
extern struct lua_src* lua_src;

void luaO_fiber_init (Fiber* _fiber);
void luaO_init (void);
int luaO_require (const char *filename);
void luaO_require_or_panic (const char *filename, bool panic_on_missing, const char *error_format);
int luaO_find_proc (lua_State *L, const char *fname, i32 len);
int luaO_traceback (lua_State* L);
void luaO_pushtraceback (lua_State* L);

#endif
