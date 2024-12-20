/**
 * @file
 * @brief Подсистема отправки данных в Графит
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * Все функции в данном модуле реализованы как неблокирующиеся, поэтому их
 * можно вызывать непосредственно из цикла обработки событий не запуская
 * отдельные нити.
 *
 * @copyright Mail.RU
 */
#ifndef GRAPHITE_H
#define GRAPHITE_H

/**
 * @brief Запуск или перезапуск подсистемы отправки данных в Графит
 */
void graphite_restart (void);

/**
 * @brief Будут ли оправляться данные в Графит
 *
 * Эта функция позволяет несколько оптимизировать процесс. Вызов функций
 * graphite_send* даже в случае невозможности отправить данные в Графит ни
 * к каким отрицательным последствиям не приведёт. Просто будет тратиться
 * процессорное время на форматирование данных.
 */
bool graphite_is_active ();

/**
 * @brief Отправить в Графит значение с ключём "${_name}"
 */
void graphite_send1 (char const* _name, double _value);

/**
 * @brief Отправить в Графит значение с ключём "${_base}.${_name}"
 */
void graphite_send2 (char const* _base, char const* _name, double _value);

/**
 * @brief Отправить в Графит значение с ключём "${_base}.${_name}.${_sfx}"
 */
void graphite_send3 (char const* _base, char const* _name, char const* _sfx, double _value);

#endif
