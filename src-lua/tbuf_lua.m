/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <string.h>

#include <say.h>
#include <tbuf.h>
#include <pickle.h>
#include <palloc.h>
#include <fiber.h>

#include "tbuf_lua.h"

void
luaO_tbuf_roinit (struct tbuf* _b, void* _ptr, size_t _size)
{
	assert (_b);

	//
	// Проверяем, чтобы указатель существовал
	//
	if (!_ptr && (_size > 0))
		raise_fast ("tbuf_roinit: buffer must exist");

	//
	// Нельзя переинициализировать буфер, который предназначен для
	// чтения/записи
	//
	if (_b->pool)
		raise_fast ("tbuf_roinit: buffer is in read/write mode");

	//
	// Инициализация буфера
	//
	*_b = TBUF (_ptr, _size, NULL);
}

void
luaO_tbuf_rwinit (struct tbuf* _b)
{
	assert (_b);

	//
	// Нельзя переинициализировать буфер, который предназначен только для
	// чтения
	//
	if (_b->ptr && !_b->pool)
		raise_fast ("tbuf_rwinit: buffer is in read only mode");

	//
	// Разрушаем текущий буфер
	//
	luaO_tbuf_destroy (_b);

	//
	// Инициализация буфера
	//
	*_b = TBUF (NULL, 0, fiber->pool);

	//
	// Привязываем буфер к пулу памяти текущей нити и защищаем используемую
	// память буфера от освобождения при сбоке мусора
	//
	if (_b->pool)
	{
		palloc_pool_ref_retain (_b->pool);
		palloc_register_gc_root (_b->pool, _b, tbuf_gc);
	}
}

void
luaO_tbuf_destroy (struct tbuf* _b)
{
	assert (_b);

	//
	// Отключаем буфер от связанного с ним пула памяти
	//
	if (_b->pool)
	{
		palloc_unregister_gc_root (_b->pool, _b);
		palloc_pool_ref_release (_b->pool);
	}

	//
	// Очистка буфера
	//
	*_b = TBUF (NULL, 0, NULL);
}

int
luaO_tbuf_len (struct tbuf* _b)
{
	assert (_b);

	return tbuf_len (_b);
}

int
luaO_tbuf_find (struct tbuf* _b, int _i, const void* _p, int _sz)
{
	assert (_b);
	assert (_i >= 0);
	assert (_p);
	assert (_sz >= 0);

	if (_b->ptr)
	{
		for (void* p = _b->ptr + _i; (p + _sz) <= _b->end; ++p)
		{
			if (memcmp (p, _p, _sz) == 0)
				return (p + _sz) - _b->ptr;
		}
	}

	return -1;
}

u8
luaO_read_u8 (struct tbuf* _b)
{
	assert (_b);

	return read_u8 (_b);
}

u16
luaO_read_u16 (struct tbuf* _b)
{
	assert (_b);

	return read_u16 (_b);
}

u32
luaO_read_u32 (struct tbuf* _b)
{
	assert (_b);

	return read_u32 (_b);
}

u64
luaO_read_u64 (struct tbuf* _b)
{
	assert (_b);

	return read_u64 (_b);
}

i8
luaO_read_i8 (struct tbuf* _b)
{
	assert (_b);

	return read_i8 (_b);
}

i16
luaO_read_i16 (struct tbuf* _b)
{
	assert (_b);

	return read_i16 (_b);
}

i32
luaO_read_i32 (struct tbuf* _b)
{
	assert (_b);

	return read_i32 (_b);
}

i64
luaO_read_i64 (struct tbuf* _b)
{
	assert (_b);

	return read_i64 (_b);
}

/**
 * @brief Инициализация модуля tbuf
 *
 * Вообще говоря данная библиотека не требует специальной инициализации,
 * но всё равно резервируем под неё место для правильного порядка.
 */
static const char* g_module_tbuf_depend_on[] = {"lua/root", NULL};
static struct tnt_module g_module_tbuf =
{
	.name      = "lua/tbuf",
	.depend_on = g_module_tbuf_depend_on
};

register_module (g_module_tbuf)
register_source ()
