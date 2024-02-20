/**
 * @file
 * @brief Надстройка над libcoro для упрощения её использования
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#ifndef	OCTOPUS_CORO_H
#define OCTOPUS_CORO_H

#include <third_party/libcoro/coro.h>

/**
 * @brief Контекст выполнения нити
 */
struct octopus_coro {
	struct coro_stack stack;
	struct coro_context ctx;
	void* w;
};

/**
 * @brief Инициализировать контекст выполнения нити
 */
struct octopus_coro* octopus_coro_create (struct octopus_coro* _ctx, void (*_f)(void*), void* _data);

/**
 * @brief Освободить ресурсы, распределённые для контекста нити
 */
void octopus_coro_destroy (struct octopus_coro* _coro);

/**
 * @brief Переключить контекст из @a _from в @a _to
 */
void oc_coro_transfer (coro_context* _from, coro_context* _to);

/**
 * @brief Текущий счётчик переключения контекста между нитями
 *
 * Может использоваться для контроля, что в процессе выполнения какого-то
 * кода не было переключения на другие нити.
 */
int fiber_switch_cnt ();

#endif
