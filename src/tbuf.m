/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2016 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

#include <util.h>
#include <objc.h>
#include <palloc.h>
#include <pickle.h>
#include <tbuf.h>

#include <third_party/luajit/src/lua.h>
#include <third_party/luajit/src/lauxlib.h>

#include <string.h>
#include <stddef.h>
#include <stdio.h>
#include <stdarg.h>
#include <sys/types.h>
#include <sys/socket.h>

#ifdef POISON
#  define TBUF_POISON
#endif

#if defined(TBUF_POISON) || defined(TBUF_PARANOIA)
#  define poison(ptr, len) memset((ptr), 'A', (len))
static void
tbuf_assert(const struct tbuf *b)
{
	(void)b;
	assert(tbuf_len(b) <= tbuf_size(b));
}
#else
#  define poison(ptr, len) (void)0
#  define tbuf_assert(b) (void)0
#endif

/**
 * Максимальный размер буфера
 */
#define TBUF_SIZE_MAX (256*1024*1024)

struct tbuf *
tbuf_alloc(struct palloc_pool *pool)
{
	struct tbuf *e = palloc(pool, sizeof(*e));
	e->free = 16;
	e->ptr = palloc(pool, 16);
	e->end = e->ptr;
	e->pool = pool;
	return e;
}

void
tbuf_ensure_resize (struct tbuf* _e, int _required)
{
	tbuf_assert(_e);
	assert (_e->pool != NULL); /* attemp to resize fixed size tbuf */

	int sze = tbuf_size (_e);
	int len = tbuf_len (_e);
	int req = _required - _e->free;
	int diff = sze/2;
	if (diff < req)
		diff = req + _required/2;

	assert ((sze + diff) < TBUF_SIZE_MAX);
	void *p = prealloc (_e->pool, _e->ptr, sze, sze + diff);

	_e->ptr = p;
	_e->end = p + len;
	_e->free += diff;

	tbuf_assert (_e);
}

/**
 * @brief Проверка, что добавление данных заданного размера в буфер не приведёт
 *        к возникновению assert'а
 *
 * @param[in] _e буфер для проверки
 * @param[in] _required размер данных, добавляемых в буфер
 * @return 0 - если добавление данных в буфер приведёт к assert'у и 1 - если нет
 *
 * Выделение отдельной функции для проверки вызвано тем, что необходимо сохранить
 * поведение самой функции tbuf_append (завершение программы на assert, если размер
 * буфера превысит максимально допустимый). Это нужно, чтобы выявлять места, где ещё
 * будет наблюдаться "выжирание" памяти в буфере и исправлять такие места по мере
 * выявления не пытаясь сейчас исправить всё.
 */
int
tbuf_enough (struct tbuf* _e, int _required)
{
	//
	// Не используем логику проверки приращения размера буфера для
	// случая, когда места там достаточно для размещаемых данных,
	// так как в этом случае tbuf_ensure_resize вызываться не будет
	// и попытки нарастить буфер так же делаться не будет
	//
	if (_required <= (int)_e->free)
		return 1;

	//
	// Дальше логика в точности повторяет логику вычисления приращения
	// буфера в tbuf_ensure_resize. Они должны быть полностью
	// синхронизированы, так как задача данной функции в том, чтобы
	// гарантировать, что tbuf_ensure_resize не упадёт на assert при
	// вычислении приращения буфера
	//
	int size = tbuf_size (_e);
	int req = _required - (int)_e->free;
	int diff = size/2;
	if (diff < req)
		diff = req + _required/2;

	return (size + diff) < TBUF_SIZE_MAX;
}

void
tbuf_willneed (struct tbuf* _b, int _required)
{
	assert (tbuf_len (_b) <= tbuf_size (_b));

	if (unlikely (tbuf_free (_b) < _required))
		tbuf_ensure_resize (_b, _required);
}

struct tbuf *
tbuf_clone(struct palloc_pool *pool, const struct tbuf *orig)
{
	struct tbuf *clone = tbuf_alloc(pool);
	tbuf_assert(orig);
	tbuf_append(clone, orig->ptr, tbuf_len(orig));
	return clone;
}

void
tbuf_gc(struct palloc_pool* _pool, void* _p)
{
	struct tbuf* b = _p;
	tbuf_assert (b);

	//
	// Размер памяти для распределения в новом пуле
	//
	// Здесь учитываем и ещё не занятую память буфера, так
	// как для буферов для записи пользователь мог заранее
	// задать нужный объём памяти
	//
	int bsz = tbuf_size (b);

	//
	// Если ничего переносить не требуется
	//
	if (bsz == 0)
	{
		b->ptr = b->end = NULL;
	}
	else
	{
		//
		// Распределяем память для буфера в новом пуле
		//
		void* data = palloc (_pool, bsz);

		//
		// Размер реальных данных для переноса
		//
		int blen = tbuf_len (b);

		//
		// Копируем реальные данные в новый пул и настраиваем
		// указатели на новый блок памяти (free настраивать не
		// надо, так как размер памяти под буфер не поменялся)
		//
		memcpy (data, b->ptr, blen);
		b->ptr = data;
		b->end = data + blen;
	}

	//
	// Теперь старый пул можно удалять, данные буфера
	// перенесены в новый и он перенастроен
	//
}

struct tbuf *
tbuf_split (struct tbuf* _b, int _at)
{
	tbuf_assert (_b);
	assert(_at <= tbuf_len (_b));

	struct tbuf *h = palloc (_b->pool, sizeof (*h));
	h->ptr  = _b->ptr;
	h->end  = _b->ptr + _at;
	h->free = 0;
	h->pool = _b->pool;

	tbuf_ltrim (_b, _at);
	return h;
}

void
tbuf_reset (struct tbuf* _b)
{
	tbuf_assert (_b);
	poison (_b->ptr, tbuf_len (_b));
	_b->free += tbuf_len (_b);
	_b->end = _b->ptr;
}

void
tbuf_reset_to (struct tbuf *_b, int _len)
{
	tbuf_assert (_b);

	int len = tbuf_len (_b);
	assert (len >= _len);
	poison (_b->ptr + _len, len - _len);
	_b->free += len - _len;
	_b->end = _b->ptr + _len;
}

void*
tbuf_append (struct tbuf* _b, const void* _data, int _len)
{
	tbuf_assert (_b);

	//
	// Гарантируем наличие свободного места в буфере
	//
	tbuf_ensure (_b, _len + 1);

	//
	// Если заданы данные
	//
	if (_data)
	{
		//
		// Копируем их в буфер
		//
		memcpy (_b->end, _data, _len);

		//
		// Замыкаем данные в буфере (после добавления новых данных этот
		// ноль будет перезаписан)
		//
		*(((char*)_b->end) + _len) = '\0';
	}

	//
	// Начало области данных в буфере
	//
	void* p = _b->end;

	//
	// Маркируем данную область буфера как занятую
	//
	_b->end  += _len;
	_b->free -= _len;

	//
	// Возвращаем указатель на начало области данных
	//
	return p;
}

void*
tbuf_expand (struct tbuf* _b, int _len)
{
	tbuf_assert (_b);
	tbuf_ensure (_b, _len);

	void* res = _b->end;
	_b->end  += _len;
	_b->free -= _len;
	return res;
}

void*
tbuf_append_field (struct tbuf* _b, void* _f)
{
	void* s = _f;
	u32 size = LOAD_VARINT32 (_f);
	void* next = (u8*)_f + size;
	return tbuf_append (_b, s, next - s);
}

void
tbuf_ltrim (struct tbuf* _b, int _diff)
{
	tbuf_assert (_b);
	assert (_diff <= tbuf_len (_b));

	_b->ptr += _diff;
}

void
tbuf_rtrim (struct tbuf* _b, int _diff)
{
	tbuf_assert (_b);
	assert(_diff <= tbuf_len (_b));

	_b->end  -= _diff;
	_b->free += _diff;
}

void*
tbuf_vprintf (struct tbuf *_b, const char *_format, va_list _ap)
{
	int printed_len;
	int free_len = tbuf_free (_b);
	va_list ap_copy;

	va_copy (ap_copy, _ap);

	tbuf_assert (_b);
	printed_len = vsnprintf ((char *)_b->end, free_len, _format, _ap);

	/*
	 * if buffer too short, resize buffer and
	 * print it again
	 */
	if (free_len < printed_len + 1)
	{
		tbuf_ensure (_b, printed_len + 1);
		free_len = tbuf_free (_b);
		printed_len = vsnprintf ((char*)_b->end, free_len, _format, ap_copy);
	}

	void* p = tbuf_append (_b, NULL, printed_len);

	va_end (ap_copy);
	return p;
}

void*
tbuf_printf (struct tbuf* _b, const char* _format, ...)
{
	va_list args;

	va_start (args, _format);
	void* p = tbuf_vprintf (_b, _format, args);
	va_end (args);

	return p;
}

/*void
tbuf_putc(struct tbuf *b, char c)
{
	tbuf_ensure(b, 2);
	char *end = b->end;
	*end = c;
	*(end + 1) = '\0';
	b->end += 1;
	b->free -= 1;
}*/

static const char *hex = "0123456789ABCDEF";
void
tbuf_putx(struct tbuf *b, char c)
{
	tbuf_ensure(b, 3);
	char *end = b->end;
	*end = hex[(u8)c >> 4];
	*(end + 1) = hex[(u8)c & 0x0f];
	*(end + 2) = 0;
	b->end += 2;
	b->free -= 2;
}

void
tbuf_putxs(struct tbuf *b, const char *s, size_t len)
{
	tbuf_ensure(b, len*2+1);
	char *pos = b->end, *end = b->end + len*2;
	for (;pos != end; s++, pos+=2) {
		pos[0] = hex[(u8)(*s) >> 4];
		pos[1] = hex[(u8)(*s) & 0x0f];
	}
	*end = 0;
	b->end = end;
	b->free -= len*2;
}

ssize_t
tbuf_recv (struct tbuf* _buf, int _fd)
{
	ssize_t r = recv (_fd, _buf->end, tbuf_free (_buf), 0);
	if (r > 0)
	{
		_buf->end  += r;
		_buf->free -= r;
	}

	return r;
}

/* for debug printing */
char*
tbuf_to_hex (const struct tbuf* _b, struct palloc_pool* _pool)
{
	assert (_b && _pool);

	const unsigned char* data = _b->ptr;
	int len = tbuf_len (_b);

	char* out = palloc (_pool, len*3 + 1);

	char* p = out;
	for (int i = 0; i < len; ++i, p += 3)
	{
		u8 c = *(data + i);
		p[0] = hex[c>>4];
		p[1] = hex[c&15];
		p[2] = ' ';
	}

	p[0] = '\0';

	return out;
}

static inline void
tbuf_putu_imp(struct tbuf *b, uint32_t u, bool zeropad)
{
	char d[] = "0000000000";
	uint32_t n;
	int p=9;
	do {
		n = u/10;
		d[p] = (u - n*10) + '0';
		u = n;
		p--;
	} while (u > 0);
	if (!zeropad)
		tbuf_append(b, d+p+1, 9-p);
	else
		tbuf_append(b, d+1, 9);
}

void
tbuf_putu(struct tbuf *b, uint32_t u)
{
	tbuf_putu_imp(b, u, false);
}

void
tbuf_puti(struct tbuf *b, int32_t i)
{
	if (i < 0) {
		tbuf_putc(b, '-');
		i = -i;
	}
	tbuf_putu_imp(b, (uint32_t)i, false);
}

void
tbuf_putul(struct tbuf *b, uint64_t u)
{
	const uint64_t e9 = (uint64_t)1e9;
	bool zeropad = false;
	if(u >= e9*e9) {
		uint64_t v = u/(e9*e9);
		u -= v*(e9*e9);
		tbuf_putu_imp(b, (uint32_t)v, false);
		zeropad = true;
	}
	if(u >= e9) {
		uint64_t v = u/e9;
		u -= v*e9;
		tbuf_putu_imp(b, (uint32_t)v, zeropad);
		zeropad = true;
	}
	tbuf_putu_imp(b, (uint32_t)u, zeropad);
}

void
tbuf_putl(struct tbuf *b, int64_t i)
{
	if (i < 0) {
		tbuf_putc(b, '-');
		i = -i;
	}
	tbuf_putul(b, (uint64_t)i);
}
