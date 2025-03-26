/**
 * @file
 * @brief Интеграция функций управления нитями в LUA
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __FIBER_LUA_H
#define __FIBER_LUA_H

#include <third_party/luajit/src/lua.h>
#include <third_party/luajit/src/lualib.h>
#include <third_party/luajit/src/lauxlib.h>

/**
 * @brief Регистрация функций библиотеки socket.lib
 */
int fiber_lua_openlib (lua_State* _L);

#endif
