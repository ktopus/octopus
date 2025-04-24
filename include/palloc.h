#ifndef __PALLOC_H
#define __PALLOC_H

#include <config.h>
#include <third_party/palloc/palloc.h>

/**
 * @brief Создать пул управления памятью с подсчётом ссылок
 */
struct palloc_pool* palloc_pool_ref_create (struct palloc_config _cfg);

/**
 * @brief Захватить ссылку на заданный пул памяти нити
 */
void palloc_pool_ref_retain (struct palloc_pool* _pool);

/**
 * @brief Освободить ссылку на заданный пул памяти нити
 *
 * Если это последняя ссылка, то пул памяти будет удалён.
 */
void palloc_pool_ref_release (struct palloc_pool* _pool);

#endif
