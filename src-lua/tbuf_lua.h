/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __TBUF_LUA_H
#define __TBUF_LUA_H

#include <tbuf.h>

/**
 * @brief Инициализация динамического буфера
 */
void tbuf_init (struct tbuf* _b);

/**
 * @brief Очистка буфера
 */
void tbuf_destroy (struct tbuf* _b);

#endif /* __TBUF_LUA_H */
