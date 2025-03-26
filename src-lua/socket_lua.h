/**
 * @file
 * @brief Интеграция функций управления сетевыми соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __SOCKET_LUA_H
#define __SOCKET_LUA_H

#include <third_party/luajit/src/lua.h>
#include <third_party/luajit/src/lualib.h>
#include <third_party/luajit/src/lauxlib.h>

/**
 * @brief Регистрация функций библиотеки socket.lib
 */
int socket_lua_openlib (lua_State* _L);

#endif /* __SOCKET_LUA_H */
