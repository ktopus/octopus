/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __TBUF_LUA_H
#define __TBUF_LUA_H

#include <vbuf.h>

/**
 * @brief Инициализация динамического буфера только для чтения
 */
void luaO_vbuf_roinit (struct vbuf* _b, const void* _ptr, int _size);

/**
 * @brief Инициализация динамического буфера для чтения и записи
 */
void luaO_vbuf_rwinit (struct vbuf* _b);

/**
 * @brief Инициализация динамического буфера для чтения и записи,
 *        который использует заданную внешнюю память
 */
void luaO_vbuf_fxinit (struct vbuf* _b, void* _ptr, int _size);

/**
 * @brief Поиск в буфере заданной последовательности байт начиная с
 *        позиции @a _i
 *
 * @return позицию за найденной последовательностью байт в буфере или -1
 *         если последовательность байт не найдена
 */
int luaO_vbuf_find (struct vbuf* _b, int _i, const void* _p, int _sz);

#endif /* __TBUF_LUA_H */
