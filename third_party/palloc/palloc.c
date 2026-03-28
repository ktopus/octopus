/**
 * @file
 * @brief Реализация подсистемы управления памятью для хранения временных
 *        данных
 * @author Roman Tokarev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifdef OCTOPUS
#include <util.h>
#include <palloc.h>
#include <say.h>
#include <tbuf.h>
#include <stat.h>
#else
#include "palloc.h"
#endif

#if HAVE_THIRD_PARTY_QUEUE_H
# include <third_party/queue.h>
#elif HAVE_UTIL
# include "../include/queue.h"
#else
# include "queue.h"
#endif

#include <assert.h>
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/mman.h>

#include <sanitizer/asan_interface.h>

#ifndef PALLOC_CHUNK_TTL
#define PALLOC_CHUNK_TTL 4096
#endif

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif

#ifndef nelem
#define nelem(x) (sizeof((x))/sizeof((x)[0]))
#endif

#ifndef MIN
#define MIN(_a, _b) ({ __typeof__(_a) a_ = (_a), b_ = (_b); a_ <= b_ ? a_ : b_; })
#endif

/**
 * @brief Начало области адресов для palloc
 *
 * Немного памяти оставляем для malloc, а palloc отводим память от malloc до
 * salloc. Память в palloc достаточно небольшая и активно переиспользуеся.
 */
#if SIZEOF_VOID_P == 8
#define PALLOC_MMAP_HINT_ADDR ((void*)((uintptr_t)0x80000ULL))
#else
#define PALLOC_MMAP_HINT_ADDR (NULL)
#endif

#if defined(__SANITIZE_ADDRESS__) || defined(PALLOC_DEBUG)
static uint8_t g_red_zone[8] = {0xfb, 0xfb, 0xfb, 0xfb, 0xfb, 0xfb, 0xfb, 0xfb};
#else
static uint8_t g_red_zone[0] = {};
#endif

#if defined(__SANITIZE_ADDRESS__)
#define PALLOC_ALIGN (8)
#else
#define PALLOC_ALIGN (0)
#endif

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        меньшую сторону или не менять, если оно уже выровнено или
 *        выравнивание не задано
 */
#define ALIGN_LO(_v, _a)                   \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		if (__0_a)                         \
			__0_v &= ~(__0_a - 1);         \
		(__typeof__ (_v))__0_v;            \
	})

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        большую сторону или не менять, если оно уже выровнено или
 *        выравнивание не задано
 */
#define ALIGN_UP(_v, _a)                   \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		uintptr_t __0_n = __0_v;           \
		if (__0_a)                         \
		{                                  \
			__0_n &= ~(__0_a - 1);         \
			if (__0_n < __0_v)             \
				__0_n += __0_a;            \
		}                                  \
		(__typeof__ (_v))__0_n;            \
	})

struct chunk;

/**
 * @brief Список чанков
 */
typedef TAILQ_HEAD(chunk_list, chunk) chunk_list;

/**
 * @brief Список свободных чанков заданного размера
 */
struct chunk_klass
{
	/**
	 * @brief Размер чанков в данном классе (вместе с заголовками)
	 */
	size_t size;

	/**
	 * @brief Список свободых чанков, отсортированный в порядке
	 *        возрастания времени последнего использования
	 */
	struct chunk_list chunks;

	/**
	 * @brief Общее количество свободных чанков в списке
	 */
	int chunks_cnt;
};

/**
 * @brief Чанк для распределения блоков памяти
 */
struct chunk
{
	/**
	 * @brief Метка чанка
	 */
	uint64_t magic;

	/**
	 * @brief Класс, к которому относится данный чанк
	 */
	struct chunk_klass* klass;

	/**
	 * @brief Размер области памяти для данного чанка вместе с заголовком
	 */
	size_t size;

	/**
	 * @brief Указатель на начало свободной области чанка
	 */
	void* brk;

	/**
	 * @brief Время последнего использования данного чанка
	 *
	 * Время замеряем как значение счётчика g_palloc_release_cnt на момент
	 * выполнения операции.
	 */
	uint64_t last_use;

	/**
	 * @brief Поле для связывания чанков в список
	 *
	 * Используется либо для привязки чанка к пулу либо к классу.
	 */
	TAILQ_ENTRY(chunk) link;
};

/**
 * @brief Функтор копирования данных в новый пул памяти
 */
struct gc_root
{
	/**
	 * @brief Указатель на внешний объект, который будет передав в функцию
	 *        копирования вместе с новым пулом памяти
	 */
	void* ptr;

	/**
	 * @brief Функция копирования, которая будет вызвана для заданного
	 *        указателя и нового пула памяти
	 */
	void (*copy) (struct palloc_pool*, void*);

	/**
	 * @brief Поле для связывания функторовв простой список.
	 */
	SLIST_ENTRY(gc_root) link;
};

/**
 * @brief Список функторов
 */
typedef SLIST_HEAD(gc_list, gc_root) gc_list;

/**
 * @brief Пул памяти
 */
struct palloc_pool
{
	/**
	 * @brief Конфигурация пула
	 */
	struct palloc_config cfg;

	/**
	 * @brief Список чанков пула
	 */
	struct chunk_list chunks;

	/**
	 * @brief Список функторов копирования пула
	 */
	struct gc_list gc_list;

	/**
	 * @brief Общее количество памяти, распределённое в пуле
	 */
	size_t allocated;

	/**
	 * @brief Поле для связывания пулов в список
	 */
	TAILQ_ENTRY(palloc_pool) link;
};

typedef TAILQ_HEAD(palloc_pool_list, palloc_pool) palloc_pool_list;
static struct palloc_pool_list g_palloc_pools = TAILQ_HEAD_INITIALIZER (g_palloc_pools);

#define ALMOST_UNLIMITED ((size_t)-1)
static struct chunk_klass g_chunk_klasses[] =
{
	{ .size = 32  *1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[0].chunks), .chunks_cnt = 0 },
	{ .size = 64  *1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[1].chunks), .chunks_cnt = 0 },
	{ .size = 128 *1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[2].chunks), .chunks_cnt = 0 },
	{ .size = 256 *1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[3].chunks), .chunks_cnt = 0 },
	{ .size = 512 *1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[4].chunks), .chunks_cnt = 0 },
	{ .size = 1024*1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[5].chunks), .chunks_cnt = 0 },
	{ .size = 2048*1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[6].chunks), .chunks_cnt = 0 },
	{ .size = 4096*1024       , .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[7].chunks), .chunks_cnt = 0 },
	{ .size = ALMOST_UNLIMITED, .chunks = TAILQ_HEAD_INITIALIZER (g_chunk_klasses[8].chunks), .chunks_cnt = 0 }
};

const uint64_t PALLOC_CHUNK_MAGIC = 0xafafafafafafafafULL;

static size_t g_palloc_allocated = 0;

static uint64_t g_palloc_release_cnt = 0;

/**
 * @brief Свободная область чанка
 */
static inline size_t
chunk_free (struct chunk* _chunk)
{
	assert (_chunk && (((void*)_chunk + _chunk->size) >= _chunk->brk));

	return ((void*)_chunk + _chunk->size) - _chunk->brk;
}

/**
 * @brief Создать новый пустой чанк для объекта заданного размера в заданном
 *        пуле
 */
static struct chunk*
chunk_for (struct palloc_pool* _pool, size_t _size)
{
	assert (_pool);
	assert (_size > 0);

	//
	// Минимальный размер необходимого чанка
	//
	size_t need_size = sizeof (struct chunk) + 2*sizeof (g_red_zone) + ALIGN_UP (_size, PALLOC_ALIGN);

	//
	// Сначала смотрим класс, который использовался для предыдущего чанка пула,
	// предполагая, что характер использования памяти в пределах пула более-менее
	// равномерен
	//
	struct chunk*       chunk = TAILQ_FIRST (&_pool->chunks);
	struct chunk_klass* klass = chunk ? chunk->klass : NULL;

	//
	// Если необходимый размер сильно меньше размера чанка, то смещаемся
	// к предыдущему чанку. Таким образом если характер использования памяти
	// изменится к уменьшению размеров распределяемых объектов то постепенно
	// мы переедем на чанки меньшего размера
	//
	// Если в последнем чанке использовался ALMOST_ULIMITED класс, то здесь
	// мы всегда переходим к предыдущему классу
	//
	if (klass && (klass != g_chunk_klasses) && ((4*need_size) < klass->size))
		--klass;

	//
	// Ищем минимальный класс чанков, в котором можно распределить блок
	// памяти нужного размера. Отдельно на ALMOST_UNLIMITED не проверяем,
	// так как его размер и так гарантировано больше необходимого
	//
	if (!klass)
		klass = g_chunk_klasses;
	while (klass->size < need_size)
		++klass;

	//
	// Проверяем возможность расширения пула
	//
	if (_pool->cfg.size > 0)
	{
		if (klass->size < ALMOST_UNLIMITED)
		{
			if ((_pool->allocated + klass->size) > _pool->cfg.size)
				return NULL;
		}
		else
		{
			if ((_pool->allocated + ALIGN_UP (need_size, 4096)) > _pool->cfg.size)
				return NULL;
		}
	}

	//
	// Забираем свободный чанк из выбранного класса
	//
	chunk = TAILQ_FIRST (&klass->chunks);
	if (chunk)
	{
		ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);
		TAILQ_REMOVE (&klass->chunks, chunk, link);
	}
	//
	// Если свободных чанков в классе нет, то создаём новый
	//
	else
	{
		size_t size = (klass->size < ALMOST_UNLIMITED) ? klass->size : ALIGN_UP (need_size, 4096);
		chunk = mmap (PALLOC_MMAP_HINT_ADDR, size, PROT_READ|PROT_WRITE,
					  MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
		if (chunk == MAP_FAILED)
			return NULL;

		chunk->magic = PALLOC_CHUNK_MAGIC;
		chunk->size  = size;
		chunk->brk   = NULL;
		memcpy ((void*)chunk + sizeof (*chunk), g_red_zone, sizeof (g_red_zone));

		chunk->klass = klass;
		++klass->chunks_cnt;

		g_palloc_allocated += chunk->size;
	}

	assert (chunk && (chunk->magic == PALLOC_CHUNK_MAGIC) && (chunk->brk == NULL));
	ASAN_POISON_MEMORY_REGION (&chunk->magic, sizeof (chunk->magic));
	ASAN_POISON_MEMORY_REGION ((void*)chunk + sizeof (*chunk), chunk->size - sizeof (*chunk));

	//
	// Весь чанк свободен
	//
	chunk->brk = (void*)chunk + sizeof (*chunk) + sizeof (g_red_zone);
	assert (ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

	//
	// Привязываем чанк к пулу
	//
	TAILQ_INSERT_HEAD (&_pool->chunks, chunk, link);
	_pool->allocated += chunk->size;
	return chunk;
}

/**
 * @brief Попытаться распределить блок памяти заданного размера в заданном
 *        чанке
 *
 * Если памяти в чанке не хватает, то будет возвращён NULL.
 */
static void*
chunk_alloc (struct chunk* _chunk, size_t _size)
{
	assert (_chunk && _chunk->brk);
	assert (ALIGN_LO (_chunk->brk, PALLOC_ALIGN) == _chunk->brk);
	assert (_size > 0);

	_size = ALIGN_UP (_size, PALLOC_ALIGN) + sizeof (g_red_zone);
	if (chunk_free (_chunk) < _size)
		return NULL;

	void* ptr = _chunk->brk;

	_chunk->brk += _size;
	assert (ALIGN_LO (_chunk->brk, PALLOC_ALIGN) == _chunk->brk);

	ASAN_UNPOISON_MEMORY_REGION (ptr, _size);
	memcpy (ptr + _size - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
	ASAN_POISON_MEMORY_REGION (ptr + _size - sizeof (g_red_zone), sizeof (g_red_zone));

	return ptr;
}

static void
release_chunk (struct chunk* _chunk)
{
	assert (_chunk);

	if (_chunk->klass->size < ALMOST_UNLIMITED)
	{
		ASAN_POISON_MEMORY_REGION ((void*)_chunk + sizeof (*_chunk), _chunk->size - sizeof (*_chunk));
		_chunk->brk = NULL;

		//
		// Добавляем чанк в список чанков класса (он уже должен быть
		// отвязан от пула)
		//
		TAILQ_INSERT_HEAD (&_chunk->klass->chunks, _chunk, link);
		_chunk->last_use = g_palloc_release_cnt;
	}
	else
	{
		assert (_chunk->klass->chunks_cnt > 0);
		--_chunk->klass->chunks_cnt;

		g_palloc_allocated -= _chunk->size;
		ASAN_UNPOISON_MEMORY_REGION (_chunk, _chunk->size);
		munmap (_chunk, _chunk->size);
	}
}

/**
 * @brief Удалить все чанки из заданного списка
 */
static void
release_chunks (struct chunk_list* _chunks)
{
	struct chunk* chunk;
	struct chunk* tvar;

	//
	// Сначала полностью чистим заданный список от всех чанков
	//
	TAILQ_FOREACH_SAFE (chunk, _chunks, link, tvar)
	{
		//
		// Отвязываем чанк от пула
		//
		TAILQ_REMOVE (_chunks, chunk, link);

		//
		// Освобождаем чанк
		//
		release_chunk (chunk);
	}

	//
	// Сборку мусора делаем только каждый 256-й вызов
	//
	if (++g_palloc_release_cnt%256)
		return;

	//
	// Проходим по всем классам
	//
	for (uint32_t i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];
		if (klass->size < ALMOST_UNLIMITED)
		{
			TAILQ_FOREACH_REVERSE_SAFE (chunk, &klass->chunks, chunk_list, link, tvar)
			{
				if ((g_palloc_release_cnt - chunk->last_use) < PALLOC_CHUNK_TTL)
					break;

				TAILQ_REMOVE (&klass->chunks, chunk, link);
				assert (klass->chunks_cnt > 0);
				--klass->chunks_cnt;

				g_palloc_allocated -= chunk->size;
				ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);
				munmap (chunk, chunk->size);
			}
		}
	}
}

static void*
palloc_slow (struct palloc_pool* _pool, size_t _size)
{
	struct chunk* chunk = chunk_for (_pool, _size);
	if (!chunk)
	{
		if (_pool->cfg.nomem_cb)
			_pool->cfg.nomem_cb (_pool, (void*)_pool->cfg.ctx);
		return NULL;
	}

	return chunk_alloc (chunk, _size);
}

static void*
prealloc_slow (struct palloc_pool* _pool, void* _ptr, size_t _osize, size_t _nsize)
{
	assert (_pool);

	void* ptr = palloc (_pool, _nsize);
	if (ptr)
		memcpy (ptr, _ptr, MIN (_osize, _nsize));
	return ptr;
}

struct palloc_pool*
palloc_create_pool (struct palloc_config _cfg)
{
	struct palloc_pool* pool = malloc (sizeof (struct palloc_pool));
	assert (pool);

	pool->cfg = _cfg;
	pool->allocated = 0;
	TAILQ_INIT (&pool->chunks);
	SLIST_INIT (&pool->gc_list);

	TAILQ_INSERT_TAIL (&g_palloc_pools, pool, link);
	return pool;
}

void
palloc_destroy_pool (struct palloc_pool* _pool)
{
	assert (_pool);

	TAILQ_REMOVE (&g_palloc_pools, _pool, link);
	prelease (_pool);
	free (_pool);
}

void*
palloc (struct palloc_pool* _pool, size_t _size)
{
	void* ptr = NULL;

	struct chunk* chunk = TAILQ_FIRST (&_pool->chunks);
	if (chunk)
		ptr = chunk_alloc (chunk, _size);
	if (!ptr)
		ptr = palloc_slow (_pool, _size);
	return ptr;
}

void*
p0alloc (struct palloc_pool* _pool, size_t _size)
{
	assert (_pool);

	void* ptr = palloc (_pool, _size);
	if (ptr)
		bzero (ptr, _size);
	return ptr;
}

void*
palloca (struct palloc_pool* _pool, size_t _size, size_t _align)
{
	assert (_pool);

	void* ptr = palloc (_pool, _size + _align);
	if (ptr)
		ptr = ALIGN_UP (ptr, _align);
	return ptr;
}

void*
prealloc (struct palloc_pool* _pool, void* _ptr, size_t _osize, size_t _nsize)
{
	assert (_pool);

	if (!_ptr)
		return palloc (_pool, _nsize);

	if (_nsize == 0)
		return NULL;

	struct chunk* chunk = TAILQ_FIRST (&_pool->chunks);
	assert (chunk);
	assert (ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

	size_t osize = ALIGN_UP (_osize, PALLOC_ALIGN) + sizeof (g_red_zone);
	size_t nsize = ALIGN_UP (_nsize, PALLOC_ALIGN) + sizeof (g_red_zone);

	if (nsize <= osize)
	{
		if ((nsize < osize) && (_ptr + osize) == chunk->brk)
		{
			chunk->brk = _ptr + nsize;
			assert (ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

			ASAN_UNPOISON_MEMORY_REGION (_ptr, osize);
			memcpy (_ptr + nsize - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
			ASAN_POISON_MEMORY_REGION (_ptr + nsize - sizeof (g_red_zone), (osize - nsize) + sizeof (g_red_zone));
		}

		return _ptr;
	}

	if (((nsize - osize) <= chunk_free (chunk)) && ((_ptr + osize) == chunk->brk))
	{
		chunk->brk = _ptr + nsize;
		assert (ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

		ASAN_UNPOISON_MEMORY_REGION (_ptr, nsize);
		memcpy (_ptr + nsize - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
		ASAN_POISON_MEMORY_REGION (_ptr + nsize - sizeof (g_red_zone), sizeof (g_red_zone));
		return _ptr;
	}

	return prealloc_slow (_pool, _ptr, _osize, _nsize);
}

void
palloc_register_gc_root (struct palloc_pool* _pool, void* _ptr, void (*_copy)(struct palloc_pool*, void *))
{
	assert (_pool);
	assert (_ptr);
	assert (_copy);

	palloc_unregister_gc_root (_pool, _ptr);

	struct gc_root* root = palloc (_pool, sizeof (*root));
	root->ptr  = _ptr;
	root->copy = _copy;
	SLIST_INSERT_HEAD (&_pool->gc_list, root, link);
}

void
palloc_unregister_gc_root (struct palloc_pool* _pool, void* _ptr)
{
	struct gc_root* root;
	SLIST_FOREACH (root, &_pool->gc_list, link)
	{
		if (root->ptr == _ptr)
			SLIST_REMOVE (&_pool->gc_list, root, gc_root, link);
	}
}

void
palloc_gc (struct palloc_pool* _pool)
{
	assert (_pool);

	//
	// Переносим список чанков пула во временный список
	//
	struct chunk_list chunks;
	TAILQ_INIT (&chunks);
	TAILQ_CONCAT (&chunks, &_pool->chunks, link);
	_pool->allocated = 0;

	//
	// Переносим все зарегистрированные функции релокации
	// используемой памяти в новые блоки памяти
	//
	struct gc_list list = SLIST_HEAD_INITIALIZER (list);
	struct gc_root* from;
	SLIST_FOREACH (from, &_pool->gc_list, link)
	{
		struct gc_root* to = palloc (_pool, sizeof (struct gc_root));
		memcpy (to, from, sizeof (struct gc_root));
		SLIST_INSERT_HEAD (&list, to, link);
	}

	//
	// Замещаем старый список новым
	//
	memcpy (&_pool->gc_list, &list, sizeof (list));

	//
	// Запускаем релокацию для всей используемой памяти в
	// новые блоки
	//
	struct gc_root* root;
	SLIST_FOREACH (root, &_pool->gc_list, link)
		root->copy (_pool, root->ptr);

	//
	// Удаляем все старые чанки
	//
	release_chunks (&chunks);
}

void
prelease (struct palloc_pool* _pool)
{
	assert (_pool);

	release_chunks (&_pool->chunks);
	TAILQ_INIT (&_pool->chunks);
	SLIST_INIT (&_pool->gc_list);
	_pool->allocated = 0;
}

void
prelease_after (struct palloc_pool* _pool, size_t _after)
{
	assert (_pool);

	if (_pool->allocated > _after)
		prelease (_pool);
}

const char*
palloc_name (struct palloc_pool* _pool, const char* _name)
{
	assert (_pool);

	const char* name = _pool->cfg.name;
	if (_name)
		_pool->cfg.name = _name;
	return name;
}

void*
palloc_ctx (struct palloc_pool* _pool, const void* _ctx)
{
	assert (_pool);

	void* ctx = (void *)_pool->cfg.ctx;
	if (_ctx)
		_pool->cfg.ctx = _ctx;
	return ctx;
}

palloc_nomem_cb_t
palloc_nomem_cb (struct palloc_pool* _pool, palloc_nomem_cb_t _cb)
{
	assert (_pool);

	palloc_nomem_cb_t cb = _pool->cfg.nomem_cb;
	if (_cb)
		_pool->cfg.nomem_cb = _cb;
	return cb;
}

size_t
palloc_size (struct palloc_pool* _pool, size_t* _size)
{
	assert (_pool);

	size_t size = _pool->cfg.size;
	if (_size)
		_pool->cfg.size = *_size;
	return size;
}

size_t
palloc_allocated (struct palloc_pool* _pool)
{
	assert (_pool);

	return _pool->allocated;
}

bool
palloc_exists (struct palloc_pool* _pool)
{
	assert (_pool);

	struct palloc_pool* pool;
	TAILQ_FOREACH (pool, &g_palloc_pools, link)
	{
		if (pool == _pool)
			return true;
	}

	return false;
}

bool
palloc_owner (struct palloc_pool* _pool, void* _ptr, size_t _size)
{
	assert (_pool);
	assert (_ptr);

	struct chunk* chunk;
	TAILQ_FOREACH (chunk, &_pool->chunks, link)
	{
		void* beg = (void*)chunk + sizeof (struct chunk) + sizeof (g_red_zone);
		if ((beg <= _ptr) && ((_ptr + _size) <= chunk->brk))
			return true;
	}

	return false;
}

void
palloc_unmap_unused (void)
{
	for (uint32_t i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];

		struct chunk* chunk;
		struct chunk* tvar;
		TAILQ_FOREACH_SAFE (chunk, &klass->chunks, link, tvar)
		{
			TAILQ_REMOVE (&klass->chunks, chunk, link);
			assert (klass->chunks_cnt > 0);
			--klass->chunks_cnt;

			g_palloc_allocated -= chunk->size;
			ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);
			munmap (chunk, chunk->size);
		}

		TAILQ_INIT (&klass->chunks);
	}
}

#ifdef OCTOPUS
void
palloc_info (struct tbuf* _buf)
{
	int chunks[nelem (g_chunk_klasses)];

	tbuf_printf (_buf, "palloc:" CRLF);
	tbuf_printf (_buf, "  allocated: %zu" CRLF, g_palloc_allocated);
	tbuf_printf (_buf, "  redz_size: %zu" CRLF, sizeof (g_red_zone));
	tbuf_printf (_buf, "  classes:" CRLF);
	for (int i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];

		int free_chunks_cnt = 0;

		struct chunk* chunk;
		TAILQ_FOREACH (chunk, &klass->chunks, link)
			++free_chunks_cnt;

		if (klass->size < ALMOST_UNLIMITED)
			tbuf_printf (_buf, "    - { size: %zu, chunks: %i, free_chunks: %i }" CRLF,
						 klass->size, klass->chunks_cnt, free_chunks_cnt);
		else
			tbuf_printf (_buf, "    - { size: unlimited, chunks: %i, free_chunks: %i }" CRLF,
						 klass->chunks_cnt, free_chunks_cnt);
	}

	tbuf_printf (_buf, "  pools:" CRLF);

	struct palloc_pool* pool;
	TAILQ_FOREACH (pool, &g_palloc_pools, link)
	{
		bzero (chunks, sizeof (chunks));

		tbuf_printf (_buf, "    - name: %s\n      allocated: %zu" CRLF,
					 pool->cfg.name, pool->allocated);

		if (pool->allocated > 0)
		{
			tbuf_printf (_buf, "      classes:" CRLF);

			struct chunk* chunk;
			TAILQ_FOREACH (chunk, &pool->chunks, link)
				++chunks[chunk->klass - &g_chunk_klasses[0]];

			for (int i = 0; i < nelem (g_chunk_klasses); ++i)
			{
				if (chunks[i] == 0)
					continue;

				struct chunk_klass* klass = &g_chunk_klasses[i];
				tbuf_printf (_buf, "        - { size: %zu, chunks: %i }" CRLF,
							 klass->size, chunks[i]);
			}
		}
	}
}

register_source ()
#endif
