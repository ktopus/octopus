/**
 * @file
 * @brief Реализация пулов памяти с подсчётом ссылок
 * @author Roman Tokarev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __PALLOC_REF_H
#define __PALLOC_REF_H

#include <third_party/palloc/palloc.h>

/**
 * @brief Создать пул памяти с подсчётом ссылок
 */
struct palloc_pool* palloc_pool_ref_create (struct palloc_config _cfg);

/**
 * @brief Захватить ссылку на заданный пул памяти
 */
void palloc_pool_ref_retain (struct palloc_pool* _pool);

/**
 * @brief Освободить ссылку на заданный пул памяти
 *
 * Если это последняя ссылка, то пул памяти будет удалён.
 */
void palloc_pool_ref_release (struct palloc_pool* _pool);

#endif
