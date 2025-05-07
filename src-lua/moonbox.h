/**
 * @file
 * @brief Интеграция LUA для работы в составе модуля Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __MOONBOX_H
#define __MOONBOX_H

#include <src-lua/octopus_lua.h>

struct box_txn;
struct tbuf;

/**
 * @brief Доинициализация виртуальной LUA-машины для работы в рамках модуля Box
 */
void luaT_box_openlib (lua_State* _L);

/**
 * @brief Функция запуска LUA-скрипта из iproto-запроса
 *
 * LUA-скрипт запускается через функцию-обёртку box.entry, которая обеспечивает
 * вызов скрипта с передачей правильных параметров (шард + заданные параметры,
 * заданные параметры) и упаковкой результата работы функции в выходной буфер
 * с помощью функции box.append (либо без упаковки если это фукции не надо).
 *
 * Подробности смотри в box.lua.
 */
void box_dispatch_lua (struct net_wbuf* _wbuf, const struct iproto* _req);

#endif
