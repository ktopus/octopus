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

#ifndef TBUF_H
#define TBUF_H

#include <util.h>

#include <stdarg.h>
#include <string.h>

/**
 * @brief Динамический буфер
 *
 * @warning Чтобы корректно работала автогенерация cdef.lua фигурная скобка
 *          должна идти на той же строке, что и имя типа.
 */
struct tbuf {
	/**
	 * @brief Указатель на начало актуальных данных в буфере
	 */
	void* ptr;

	/**
	 * @brief Указатель за концом актуальныъ данных в буфере
	 */
	void* end;

	/**
	 * @brief Размер свободной области буфера для записи новых данных
	 */
	uint32_t free;

	/**
	 * @brief Пул памяти, в которой распределяется память для буфера
	 */
	struct palloc_pool* pool;
};

/**
 * @brief Инициализация объявления буфера с пулом памяти и заданным
 *        началом и размером блока памяти
 *
 * Следует использовать всегда, когда объявляется переменная буфер для
 * чтения данных из блока памяти или когда объявляется буфер для записи,
 * который не предполагается возвращать как результат работы процедуры.
 *
 * При объявлении буфера для записи как правило используется конструкция:
 * @code
 *     struct tbuf buf = TBUF (NULL, 0, pool);
 * @endcode
 *
 * При объявлении буфера для чтения:
 * @code
 *     struct tbuf buf = TBUF (data, data_len, NULL);
 * @endcode
 */
#define TBUF(d, l, p) (struct tbuf){ .free = 0, .ptr = (char *)(d), .end = (char *)(d) + (l), .pool = (p) }

/**
 * @brief Текущий размер данных в буфере
 */
static inline int __attribute__((pure)) tbuf_len (const struct tbuf* _b)
{
#ifdef TBUF_PARANOIA
	assert (_b != NULL);
	assert (_b->end >= _b->ptr);
#endif
	return _b->end - _b->ptr;
}

/**
 * @brief Общий размер блока памяти в буфере с учётом данных и оставшегося
 *        свободного места
 *
 * С учётом того, что при чтении данных из буфера @a _b->ptr корректируется,
 * то данная функция возвращает не общий размер памяти изначально распределённой
 * в буфере
 */
static inline int __attribute__((pure)) tbuf_size (const struct tbuf* _b)
{
#ifdef TBUF_PARANOIA
	assert(_b != NULL);
#endif
	return _b->end - _b->ptr + _b->free;
}

/**
 * @brief Размер свободной области буфера
 */
static inline int __attribute__((pure)) tbuf_free (const struct tbuf* b)
{
#ifdef TBUF_PARANOIA
	assert(b != NULL);
#endif
	return b->free;
}

/**
 * @brief Распределить буфер в заданном пуле памяти и настроить его на
 *        работу с ним
 *
 * Данную функцию следует использовать, когда распределяется буфер для
 * записи, который предполагается вернуть в качестве результата.
 */
struct tbuf* tbuf_alloc (struct palloc_pool* _pool);

/**
 * @brief При необходимости изменить размер буфера чтобы вместить данные
 *        заданного размера
 */
void tbuf_ensure_resize (struct tbuf* _b, int _req);

/**
 * @brief Проверка, что добавление данных заданного размера в буфер не приведёт
 *        к возникновению assert'а
 *
 * @param[in] _b буфер для проверки
 * @param[in] _req размер данных, добавляемых в буфер
 * @return 0 - если добавление данных в буфер приведёт к assert'у и 1 - если нет
 *
 * Выделение отдельной функции для проверки вызвано тем, что необходимо сохранить
 * поведение самой функции tbuf_append (завершение программы на assert, если размер
 * буфера превысит максимально допустимый). Это нужно, чтобы выявлять места, где ещё
 * будет наблюдаться "выжирание" памяти в буфере и исправлять такие места по мере
 * выявления не пытаясь сейчас исправить всё.
 */
int tbuf_enough (struct tbuf* _b, int _req);

static __attribute__((always_inline)) inline void tbuf_ensure (struct tbuf* _e, int _required)
{
#ifdef TBUF_PARANOIA
	assert (tbuf_len (_e) <= tbuf_size (_e));
#endif
	if (unlikely (tbuf_free (_e) < _required))
		tbuf_ensure_resize (_e, _required);
}

/**
 * @brief Аналог tbuf_ensure, но только без встраивания и с дополнительной
 *        проверкой возможности распределить заданный объём памяти в буфере
 */
void tbuf_willneed (struct tbuf* _b, int _required);

struct tbuf *tbuf_clone(struct palloc_pool *pool, const struct tbuf *orig);

/**
 * @brief Функция для регистрации в palloc_register_gc_root
 *
 * Данная функция предназначена для переноса невычитанной памяти
 * буфера в блок при чистке в fiber_gc.
 */
void tbuf_gc (struct palloc_pool* _pool, void* _p);

struct tbuf* tbuf_split (struct tbuf* _b, int _at);
void tbuf_reset (struct tbuf *_b);
void tbuf_reset_to (struct tbuf* _b, int _len);
void tbuf_ltrim (struct tbuf* _b, int _diff);
void tbuf_rtrim (struct tbuf* _b, int _diff);

/**
 * @brief Добавить в буфер данные заданного размера и вернуть указатель на
 *        начало этих данных в буфере
 */
void* tbuf_append (struct tbuf *_b, const void *_data, int _len);

void* tbuf_expand (struct tbuf* _b, int _len);
#define tbuf_add_dup(b, data) do { \
	memcpy(tbuf_expand((b), sizeof(*(data))), (data), sizeof(*(data))); \
} while(0)
static inline void*
tbuf_append_lit (struct tbuf* _b, const char* _s)
{
	assert (_b);
	assert (_s);

	int len = (int)strlen (_s);
	tbuf_ensure (_b, len + 1);

	void* p = _b->end;
	memcpy (_b->end, _s, len + 1);
	_b->end  += len;
	_b->free -= len;
	return p;
}

void* tbuf_append_field (struct tbuf* _b, void* _f);
void* tbuf_vprintf (struct tbuf* _b, const char* _format, va_list _ap) __attribute__ ((format(FORMAT_PRINTF, 2, 0)));
void* tbuf_printf (struct tbuf* _b, const char* _format, ...) __attribute__ ((format(FORMAT_PRINTF, 2, 3)));

/**
 * @brief Сформировать строку в заданном буфере в соответствии с заданным
 *        форматом и вернуть указатель на её начало
 *
 * Идея состоит в постоянном переиспользовании для форматирования одного и того
 * же буфера, чтобы обеспечить минимальное количество перераспределений памяти
 * буфера за счёт её повторного использования.
 */
#define TBUF_PRINTF(_b, _fmt, ...) ({              \
		struct tbuf* __0_b = (_b);                 \
		tbuf_reset  (__0_b);                       \
		tbuf_printf (__0_b, (_fmt), __VA_ARGS__);  \
		(const char*)__0_b->ptr;                   \
	})

static inline void
tbuf_putc(struct tbuf *b, char c)
{
	tbuf_ensure(b, 2);
	char *end = b->end;
	*end = c;
	*(end + 1) = '\0';
	b->end += 1;
	b->free -= 1;
}
void tbuf_putc(struct tbuf *b, char c);
void tbuf_putx(struct tbuf *b, char c);
void tbuf_putxs(struct tbuf *b, const char *s, size_t len);
void tbuf_putu(struct tbuf *b, uint32_t u);
void tbuf_puti(struct tbuf *b, int32_t i);
void tbuf_putul(struct tbuf *b, uint64_t u);
void tbuf_putl(struct tbuf *b, int64_t i);

ssize_t tbuf_recv (struct tbuf* _buf, int _fd);
char* tbuf_to_hex (const struct tbuf* _b, struct palloc_pool* _pool);

#endif
