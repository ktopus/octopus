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

#include <tbuf.h>

/**
 * @brief Читабельное описание клиента
 *
 * @return указатель на внутренний буфер, поэтому результат должен быть
 *         использован немедленно.
 */
const char* socket_peername (int _fd);

/**
 * @brief Обёртка для fiber_recv, доступная через LUA-ffi
 *
 * Дополнительно к fiber_recv выполняется проверка вызова в рамках транзакции
 * по аналогии с методами LUA-модуля fiber.
 */
ssize_t socket_recv (int _fd, struct tbuf* _rbuf, double _timeout);

/**
 * @brief Обёртка для fiber_write, доступная через LUA-ffi
 *
 * Дополнительно к fiber_write выполняется проверка вызова в рамках транзакции
 * по аналогии с методами LUA-модуля fiber.
 */
ssize_t socket_write (int _fd, const void *_buf, size_t _size, double _timeout);

/**
 * @brief Регистрация функций библиотеки socket.lib
 */
int socket_lua_openlib (lua_State* _L);

#endif /* __SOCKET_LUA_H */
