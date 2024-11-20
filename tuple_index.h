/**
 * @file
 * @brief Конфигурирования и использования индексов для записей Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __BOX_TUPLE_INDEX_H
#define __BOX_TUPLE_INDEX_H

#include <index.h>
#include <octopus.h>

/**
 * @brief Набор конструкторов ключей индексов из записей таблиц
 */
struct dtor_conf* box_tuple_dtor (void);

/**
 * @brief Преобразование описания индекса из формата конфигурации во
 *        внутренний формат
 *
 * Возвращает описатель, распределённый в свободной памяти, поэтому требует
 * явного освобождения. Приходится делать так, поскольку данная функция может
 * вызываться до инициализации подсистемы нитей при загрузке конфигурации.
 */
struct index_conf* cfg_box2index_conf (struct octopus_cfg_object_space_index* c,
									   int sno, int ino, int panic);

#endif
