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

/**
 * @brief Дополнительная настройка корневого контекста LUA для модуля Box
 */
void luaT_box_init ();

/**
 * @brief Указатель на начало поля (на закодированный размер в varint32)
 */
const void* luaT_tuple_field (u32 _bsize, int _cardinality, const void* _data, int _c, const void* _f);

/**
 * @brief Возвращает общий размер памяти, занимаемой полем вместе с памятью
 *        под его длину
 */
u32 luaT_tuple_field_size (const void* _f);

/**
 * @brief Закешировать длины и позиции полей записи в пуле памяти нити
 */
u32* luaT_tuple_cache_update (int _cardinality, const void* _data);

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
