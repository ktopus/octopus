/*
 * Copyright (C) 2010, 2011, 2012 Mail.RU
 * Copyright (C) 2010, 2011, 2012 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

#ifndef STAT_H
#define STAT_H

#include <util.h>
#include <tbuf.h>

void stat_init (void);

/**
 * @brief Пользовательская функция для сбора статистики
 */
typedef void (*stat_get_current_callback) (int _base, void* _data);

/**
 * @brief Зарегистрировать пользовательскую функцию для сбора статистики в
 *        заданном блоке
 *
 * Данная функция будет однократно вызываться в начале каждого периода сбора
 * статистики.
 *
 * Данный вариант сбора статистики следует использовать когда статистические
 * данные накапливаются во внешних переменных и от подсистемы статистики
 * требуется только периодически делать их срез.
 */
int stat_register_callback (const char* _base_name, stat_get_current_callback _cb, void* _cb_data);

/**
 * @brief Зарегистрировать блок статистики для сбора статистики с использованием
 *        неопределённого набора статистических переменных
 *
 * Рекомендуется для использования в том случае, если имена статистических
 * переменных формируются динамически и не могут быть вычислены заранее.
 */
int stat_register_named (const char* _base_name);

/**
 * @brief Зарегистрировать блок статистики для сбора статистики с использованием
 *        предопределённого набора статистических переменных
 *
 * Рекомендуется для использования в том случае, если имена статистических
 * переменных могут быть вычислены заранее и им могут быть присвоены целочисленные
 * индексы. Это позволяет ускорить работу статистических функций.
 */
int stat_register_static (const char* _base_name, const char* const* _opnames, size_t _count);

/**
 * @brief Удалить ранее зарегистрированный блок статистических переменных
 */
void stat_unregister (int _base);

/**
 * @name API для сбора статистики с использованием динамических имён
 */
/** @{*/
/**
 * @brief Добавить новое значение к уже имеющемуся в заданном блоке динамических
 *        переменных
 *
 * В данном случае копится простая сумма значений за период сбора статистики.
 */
void stat_sum_named (int _base, const char* _name, int _len, double _value);

/**
 * @brief Заменить уже имеющееся в заданном блоке динамических переменных
 *        значение на новое
 */
void stat_gauge_named (int _base, const char* _name, int _len, double _value);

/**
 * @brief Добавить новое значение к уже имеющемуся в заданном блоке динамических
 *        переменных
 *
 * В данном случае копится количество значений, сумма значений и максимальное и
 * минимальное значение за период сбора статистики. Количество и сумма позволяют
 * в последствии вычислить среднее за период значение.
 *
 * Дополнительно подсчитывается количество значение, попавших в предопределённый
 * набор диапазонов.
 */
void stat_aggregate_named (int _base, const char* _name, int _len, double _value);
/** @}*/

/**
 * @name Дополнение к API с использованием динмических имён, но с использованием
 *       заранее обработанных имён
 *
 * Работает несколько быстрее простого динамического API за счёт предварительного
 * и вычисления хэш значений имён. Следует использовать если имена хоть и формируются
 * динамически, но могут быть сохранены для последующего повторного использования.
 */
/** @{*/
struct stat_name;
const struct stat_name* stat_malloc_name (const char* _name, int _len);
void stat_sum_fastnamed (int _base, const struct stat_name* _name, double _value);
void stat_gauge_fastnamed (int _base, const struct stat_name* _name, double _value);
void stat_aggregate_fastnamed (int _base, const struct stat_name* _name, double _value);
/** @}*/

/**
 * @name По функционало аналогично предыдущим API, но с использованием
 *       предопределённого массива статистических переменных
 *
 * В данном случае статистические переменные определяются не по именам, а по
 * индексам в заранее распределённом их массиве. Поэтому скорость получается
 * наивысшей.
 *
 * При возможности выбора рекомендуется использовать именно этот API.
 */
/** @{*/
void stat_sum_static (int _base, int _name, double _value);
void stat_gauge_static (int _base, int _name, double _value);
void stat_aggregate_static (int _base, int _name, double _value);
/** @}*/

/**
 * @name API для сбора статистики в рамках вызова пользовательской функции
 *
 * Данные функции не выполняют агрегирование, а просто заполняют соответствующие
 * переменные с установкой из типа. Предыдущие значения, если были, полностью
 * теряются.
 */
void stat_report_sum (int _base, const char* _name, int _len, double _value);
void stat_report_gauge (int _base, const char* _name, int _len, double _value);
void stat_report_aggregate (int _base, const char* _name, int _len, double _sum, i64 _cnt, double _min, double _max);
/** @}*/

/**
 * @brief Макро для упрощения вызова функций статистики
 *
 * Например: stat_sum_named (base, STAT_STR ("statname"), value);
 */
#define STAT_STR(str) (str), strlen(str)

/**
 * @name API для обратной совместимости
 */
/**
 * @brief Аналог stat_register_static ("stat", _opnames, _count);
 */
int stat_register (const char* const* _opnames, size_t _count);
/**
 * @brief Аналог stat_sum_static (_base, _name, _value)
 */
void stat_collect (int _base, int _name, i64 _value);
/**
 * @brief Аналог stat_aggregate_static (_base, _name, _value)
 */
void stat_collect_double (int _base, int _name, double _value);
/** @}*/

/**
 * @brief Вывод накопленной статистики в заданный буфер
 *
 * Статистика будет объединена по именам блоков, переменные перед выводом
 * упорядочены по именам.
 */
void stat_print (struct tbuf* _buf);

#if CFG_lua_path
void stat_lua_callback (int _base, void* _data);
#endif

#endif
