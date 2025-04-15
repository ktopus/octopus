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
 * @brief Инициализация динамического буфера только для чтения
 */
void luaO_tbuf_roinit (struct tbuf* _b, void* _ptr, size_t _size);

/**
 * @brief Инициализация динамического буфера
 */
void luaO_tbuf_rwinit (struct tbuf* _b);

/**
 * @brief Очистка буфера
 */
void luaO_tbuf_destroy (struct tbuf* _b);

/**
 * @brief Указатель на область актуальных данных в буфере
 */
void* luaO_tbuf_data (struct tbuf* _b);

/**
 * @brief Текущий размер занятой области буфера
 */
int luaO_tbuf_len (struct tbuf* _b);

/**
 * @brief Поиск в буфере заданной последовательности байт начиная с
 *        позиции @a _i
 *
 * @return позицию за найденной последовательностью байт в буфере или -1
 *         если последовательность байт не найдена
 */
int luaO_tbuf_find (struct tbuf* _b, int _i, const void* _p, int _sz);

/**
 * @brief Прочитать из буфера 8-битное целое без знака
 */
u8 luaO_read_u8 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 16-битное целое без знака
 */
u16 luaO_read_u16 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 32-битное целое без знака
 */
u32 luaO_read_u32 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 64-битное целое без знака
 */
u64 luaO_read_u64 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 8-битное целое без знака
 */
i8 luaO_read_i8 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 16-битное целое без знака
 */
i16 luaO_read_i16 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 32-битное целое без знака
 */
i32 luaO_read_i32 (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 64-битное целое без знака
 */
i64 luaO_read_i64 (struct tbuf* _b);

#endif /* __TBUF_LUA_H */
