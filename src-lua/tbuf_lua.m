/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <string.h>

#include <say.h>
#include <palloc.h>
#include <fiber.h>

#include "tbuf_lua.h"

void
luaO_vbuf_roinit (struct vbuf* _b, const void* _ptr, int _size)
{
	assert (_b);

	//
	// Проверяем, чтобы указатель существовал
	//
	if (!_ptr && (_size > 0))
		raise_fast ("vbuf_roinit: buffer memory must exist");

	//
	// Нельзя переинициализировать буфер, который предназначен для
	// чтения/записи
	//
	if (!vbuf_isro (_b))
		raise_fast ("vbuf_roinit: buffer in read/write mode");

	//
	// Инициализация буфера
	//
	vbuf_ro (_b, _ptr, _size);
}

void
luaO_vbuf_rwinit (struct vbuf* _b)
{
	assert (_b);

	//
	// Нельзя переинициализировать буфер, который предназначен только для
	// чтения
	//
	if (_b->ptr && vbuf_isro (_b))
		raise_fast ("vbuf_rwinit: buffer in read only mode");

	//
	// Разрушаем текущий буфер
	//
	vbuf_destroy (_b);

	//
	// Инициализация буфера
	//
	vbuf_rwchunk (_b);
}

void
luaO_vbuf_fxinit (struct vbuf* _b, void* _ptr, int _size)
{
	assert (_b);
	assert (_ptr && (_size > 0));

	//
	// Нельзя переинициализировать буфер, который предназначен только для
	// чтения
	//
	if (_b->ptr && vbuf_isro (_b))
		raise_fast ("vbuf_fxinit: buffer in read only mode");

	//
	// Разрушаем текущий буфер
	//
	vbuf_destroy (_b);

	//
	// Инициализация буфера
	//
	vbuf_rwfixed (_b, _ptr, _size);
}

int
luaO_vbuf_find (struct vbuf* _b, int _i, const void* _p, int _sz)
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

/**
 * @brief Инициализация модуля tbuf
 *
 * Вообще говоря данная библиотека не требует специальной инициализации,
 * но всё равно резервируем под неё место для правильного порядка.
 */
static const char* g_module_depend[] = {"lua/root", NULL};
static struct tnt_module g_module_tbuf =
{
	.name   = "lua/tbuf",
	.depend = g_module_depend
};

register_module (g_module_tbuf)
register_source ()
