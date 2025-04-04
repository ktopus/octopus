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
void tbuf_roinit (struct tbuf* _b, void* _ptr, size_t _size);

/**
 * @brief Инициализация динамического буфера
 */
void tbuf_rwinit (struct tbuf* _b);

/**
 * @brief Очистка буфера
 */
void tbuf_destroy (struct tbuf* _b);

/**
 * @brief Указатель на область актуальных данных в буфере
 */
void* tbuf_data_nl (struct tbuf* _b);

/**
 * @brief Текущий размер занятой области буфера
 */
int tbuf_len_nl (struct tbuf* _b);

/**
 * @brief Поиск в буфере заданной последовательности байт начиная с
 *        позиции @a _i
 *
 * @return позицию за найденной последовательностью байт в буфере или -1
 *         если последовательность байт не найдена
 */
int tbuf_find (struct tbuf* _b, int _i, const void* _p, int _sz);

/**
 * @brief Прочитать из буфера 8-битное целое без знака
 */
u8 read_u8_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 16-битное целое без знака
 */
u16 read_u16_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 32-битное целое без знака
 */
u32 read_u32_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 64-битное целое без знака
 */
u64 read_u64_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 8-битное целое без знака
 */
i8 read_i8_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 16-битное целое без знака
 */
i16 read_i16_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 32-битное целое без знака
 */
i32 read_i32_nl (struct tbuf* _b);

/**
 * @brief Прочитать из буфера 64-битное целое без знака
 */
i64 read_i64_nl (struct tbuf* _b);

#endif /* __TBUF_LUA_H */
