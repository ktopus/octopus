/**
 * @file
 * @brief Реализация подсистемы сбора статистики
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * Все функции из данного заголовочного файла вносятся в cdef.lua скриптом
 * gen_cdef.sh. Для этого необходимо, чтобы всё объявления были расположены
 * на отдельных строках без переносов.
 *
 * @copyright Mail.RU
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
 * @brief Зарегистрировать блок сбора статистики
 *
 * Универсальная функция регистрации блока сбора статистики. Она регистрирует
 * блок, для которого будет вызываться заданная пользовательская функция, могут
 * использоваться и статические и динамические переменные для сбора статистики.
 *
 * Пользовательская функция позволяет накапливать статистические данные во
 * внешних переменных и подсистема статистики периодически вызывает её для
 * сброса накопленных данных в текущий срез. Данная функция может использовать
 * любые методы добавления данных в срез.
 *
 * Если имена статистических переменных могут быть вычислены заранее и им могут
 * быть присвоены целочисленные индексы, то их предварительная регистрация
 * позволяет ускорить работу функций добавления данных.
 */
int stat_register_any (char const* _base_name, stat_get_current_callback _cb, void* _cb_data, char const* const* _opnames, size_t _count);

/**
 * @brief Зарегистрировать пользовательскую функцию для сбора статистики в
 *        заданном блоке
 *
 * Регистрируется блок, для которого будет вызываться пользовательская функция
 * и могут использоваться только динамические переменные для сбора статистики.
 */
int stat_register_callback (const char* _base_name, stat_get_current_callback _cb, void* _cb_data);

/**
 * @brief Зарегистрировать блок статистики для сбора статистики с использованием
 *        только динамических переменных для сбора статистики
 */
int stat_register_named (const char* _base_name);

/**
 * @brief Зарегистрировать блок статистики для сбора статистики с использованием
 *        предопределённого набора статистических переменных
 *
 * В данном статистическом блоке можно сохранять не только статические, но и
 * динамические переменные.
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
 *
 * В данном случае значение является единственным значением за период.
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
 *       имён с заранее расчитанными хэш-значениями
 *
 * Работает несколько быстрее простого динамического API за счёт предварительного
 * вычисления хэш значений имён. Следует использовать если имена хоть и формируются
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
 * @name По функционалу аналогично предыдущим API, но с использованием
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
 * @name Выполнить замену заданных динамических переменных на новые значения
 *
 * Данные функции не выполняют агрегирование, а просто заполняют соответствующие
 * динамические переменные. Предыдущие значения, если были, полностью теряются.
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
