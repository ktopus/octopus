/**
 * @file
 * @brief Вспомогательные функций работы с индексами из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __INDEX_LUA_H
#define __INDEX_LUA_H

#include <index.h>

//
// Конфигурация индекса
//
const struct index_conf* luaO_index_conf (const struct Index* _ix);
//
// Буфер для генерации ключа поиска
//
struct index_node* luaO_index_searchpattern (const struct Index* _ix);

//
// Общие методы для всех типов индексов
//
struct tnt_object* luaO_index_find_node (const struct Index* _ix, const struct index_node* _node);
u32 luaO_index_size (const struct Index* _ix);
u32 luaO_index_slots (const struct Index* _ix);
struct tnt_object* luaO_index_iterator_next (const struct Index* _ix);
void luaO_index_iterator_init (const struct Index* _ix);
void luaO_index_iterator_init_with_node (const struct Index* _ix, const struct index_node* _n);
void luaO_index_iterator_init_with_object (const struct Index* _ix, struct tnt_object* _o);

//
// Дополнительные методы для Tree-индексов
//
void luaO_index_iterator_init_with_direction (const struct Index* _ix, enum iterator_direction _d);
void luaO_index_iterator_init_with_node_direction (const struct Index* _ix, const struct index_node* _n, enum iterator_direction _d);
void luaO_index_iterator_init_with_object_direction (const struct Index* _ix, struct tnt_object* _o, enum iterator_direction _d);

//
// Дополнительные методы для PosTree-индексов
//
u32 luaO_index_position_with_node (const struct Index* _ix, const struct index_node* _n);
u32 luaO_index_position_with_object (const struct Index* _ix, struct tnt_object* _o);

//
// Дополнительные методы для HASH-индексов
//
struct tnt_object* luaO_index_get (const struct Index* _ix, u32 _i);
u32 luaO_index_cur_iter (const struct Index* _ix);
void luaO_index_iterator_init_pos (const struct Index* _ix, u32 _i);

#endif /* __INDEX_LUA_H */
