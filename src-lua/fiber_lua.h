/**
 * @file
 * @brief Интеграция функций управления fibres в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __FIBER_LUA_H
#define __FIBER_LUA_H

#include "octopus_lua.h"

/**
 * @brief Идентификатор текущего выполняемого fiber
 */
u32 luaO_fiber ();

/**
 * @brief Проверить флаг прерывания для заданного fiber
 */
int luaO_fiber_is_cancelled (u32 _fid);

/**
 * @brief Асинхронно пнуть заданный fiber, чтобы она продолжила выполнение
 *
 * Если fiber с заданным id не существует, то будет возвращено false иначе
 * вернётся true и fiber будет поставлен в очередь на получение сигнала.
 */
bool luaO_fiber_wake (u32 _fid, uintptr_t _arg);

/**
 * @brief Отменить доставку сигнала для fiber
 */
void luaO_fiber_wake_cancel (u32 _fid);

/**
 * @brief Сборка мусора
 *
 * Вынесено отдельно, чтобы при неверном использовании в рамках транзакции
 * из LUA не приводить к падению программы на assert или разрушению памяти.
 */
void luaO_fiber_gc ();

#endif
