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

extern struct lua_State *root_L;
struct lua_src {
	const char *name;
	const char *start;
	size_t size;
};
extern struct lua_src *lua_src;

void luaO_init(void);
int luaO_require(const char *filename);
void luaO_require_or_panic(const char *filename, bool panic_on_missing, const char *error_format);
int luaO_find_proc(struct lua_State *L, const char *fname, i32 len);
int luaO_traceback(struct lua_State* L);
void luaO_pushtraceback(struct lua_State* L);

#endif
