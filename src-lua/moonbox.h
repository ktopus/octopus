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
 * @brief Проверить, находится ли заданный объект состояния на лидере шарда
 */
bool luaT_box_is_primary (Box* _box);

/**
 * @brief Распределить массив бит под список шардов
 *
 * Распределённая память должна быть освобождена с помощью free.
 */
u8* luaT_box_shard_alloc ();

/**
 * @brief Установить бит заданного шарда в заданное значение
 */
void luaT_box_shard_set (u8* _shards, int _sid, bool _v);

/**
 * @brief Следующий за заданным (по увеличению значения идентификатора) шард
 *        типа Box, для которого данный инстанс является лидером
 */
int luaT_box_next_primary_n (int _n, u8* _shards);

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
 * @brief Длина области данных поля
 */
u32 luaT_tuple_field_len (const void* _f);

/**
 * @brief Указатель на начало области данных поля
 */
const void* luaT_tuple_field_data (const void* _f);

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
