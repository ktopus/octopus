/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <tbuf.h>
#include <palloc.h>
#include <fiber.h>

#include "tbuf_lua.h"

void
tbuf_init (struct tbuf* _b)
{
	assert (_b);

	//
	// Повторно инициализировать буфер нельзя
	//
	if (_b->pool)
		raise_fast ("tbuf_init: buffer allready inited");

	//
	// Привязываем буфер к пулу памяти текущей нити и защищаем используемую
	// память буфера от освобождения при сбоке мусора
	//
	*_b = TBUF (NULL, 0, fiber->pool);
	if (_b->pool)
	{
		fiber_pool_ref (_b->pool);
		palloc_register_gc_root (_b->pool, _b, tbuf_gc);
	}
}

void
tbuf_destroy (struct tbuf* _b)
{
	assert (_b);

	//
	// Отключаем буфер от связанного с ним пула памяти
	//
	if (_b->pool)
	{
		palloc_unregister_gc_root (_b->pool, _b);
		fiber_pool_unref (_b->pool);
	}
	*_b = TBUF (NULL, 0, NULL);
}

register_source ()
