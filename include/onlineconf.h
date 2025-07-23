/**
 * @brief Модуль динамической конфигурации
 *
 * Данный модуль обеспечивает работу с дополнительными конфигурациями в
 * форматах CKV_TEXT_WITH_FORMAT и CKV_CDB_BYTEFORMAT. Для работы модулей,
 * которые используют только базовую конфигурацию, данный модуль не требуется.
 *
 * @author Yuriy Sokolov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __ONLINECONF_H
#define __ONLINECONF_H

#include <inttypes.h>

#include <third_party/ckv/ckv.h>

/**
 * @brief Получить нетипизированное значение из заданной конфигурации
 *
 * @return 1 если заданный ключ существует в заданной конфигурации и 0 -- если
 *         нет. Если значение отсутствует, то @a _result будет сброщен в нулевые
 *         значения.
 */
int onlineconf_get (const char* _name, const char* _key, struct ckv_str* _result);

/**
 * @brief Получить значение типа JSON
 */
int onlineconf_get_json (const char* _name, const char* _key, struct ckv_str* _result);

/**
 * @brief Получить значение типа int, если значение отсутвует, то будет возвращён
 *        @a _default
 */
int onlineconf_geti (const char* _name, const char* _key, int _default);

/**
 * @brief Получить значение типа int64, если значение отсутвует, то будет возвращён
 *        @a _default
 */
int64_t onlineconf_geti64 (const char* _name, const char* _key, int64_t _default);

/**
 * @brief Получить значение типа ищщд, если значение отсутвует, то будет возвращён
 *        false
 */
bool onlineconf_get_bool (const char* _name, const char* _key);

/**
 * @brief Тип функции для реагирования на изменение конфигураций
 *
 * Функция сама должна отбирать нужные конфигурации, так как она будет
 * вызываться при изменении любой из них с передачей соответствующего
 * имени.
 *
 * Все функции вызываются в нити sched, поэтому они не могут прямо или
 * косвенно передавать управление с использованием fiber_yield.
 */
typedef void (*onlineconf_cb_f) (const char* _name);

/**
 * @brief Проверить наличие конфигурации с заданным именем
 */
bool onlineconf_registered (const char* _name);

/**
 * @brief Зарегистрировать функцию реакции на изменение конфигураций
 */
void onlineconf_register (onlineconf_cb_f _cb);

/**
 * @brief Отменить регистрацию функции реакции на изменение конфигурации
 */
void onlineconf_unregister (onlineconf_cb_f _cb);

#endif
