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
#include <sys/mman.h>
#include <assert.h>
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

#include <sanitizer/asan_interface.h>

#ifdef OCTOPUS
#include <util.h>
#include <say.h>
#include <vbuf.h>
#include <stat.h>
#endif

#if HAVE_THIRD_PARTY_QUEUE_H
#include <third_party/queue.h>
#else
#include "queue.h"
#endif

#include <palloc.h>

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

//
// В рабочем режиме используем выравнивание по одному байту чтобы эффективно
// работали алгоритмы слияния памяти в net_buf.m
//
#if defined(__SANITIZE_ADDRESS__)
#define PALLOC_ALIGN (8)
#else
#define PALLOC_ALIGN (1)
#endif

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        меньшую сторону или не менять, если оно уже выровнено
 */
#define PALLOC_ALIGN_LO(_v, _a)                   \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		__0_v &= ~(__0_a - 1);             \
		(__typeof__ (_v))__0_v;            \
	})

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        большую сторону или не менять, если оно уже выровнено
 */
#define PALLOC_ALIGN_UP(_v, _a)                   \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		uintptr_t __0_n = __0_v;           \
		__0_n &= ~(__0_a - 1);             \
		if (__0_n < __0_v)                 \
			__0_n += __0_a;                \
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
 * @brief Заголовок чанка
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
	 * выполнения операции освобождения чанка.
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
	 * @brief Общее количество памяти, распределённое в пуле
	 */
	size_t allocated;

	/**
	 * @brief Поле для связывания пулов в список
	 */
	TAILQ_ENTRY(palloc_pool) link;
};

/**
 * @brief Список пулов
 */
typedef TAILQ_HEAD(palloc_pool_list, palloc_pool) palloc_pool_list;

/**
 * @brief Метка чанка
 */
const uint64_t PALLOC_CHUNK_MAGIC = 0xafafafafafafafafULL;

/**
 * @brief Размер страницы памяти системы
 *
 * Здесь имеется в виду базовый размер страницы, а не HUGEPAGE. На Linux
 * системах, как правило, равен 4096 байт.
 */
static size_t g_pagesize = 0;

/**
 * @brief Список активных пулов памяти
 */
static struct palloc_pool_list g_pools = TAILQ_HEAD_INITIALIZER (g_pools);

/**
 * @brief Идентификатор класса для чанков произвольных размеров
 */
#define ALMOST_UNLIMITED ((size_t)-1)

/**
 * @brief Список классов чанков
 *
 * Не пытаемся сильно мельчить с памятью, так как у нас существует ограничение
 * на количество участков, выделяемых с помощью mmap. Соответственно выгоднее
 * использовать несколько крупных чанков для временных данных а не множество
 * мелких.
 *
 * Чанки под буфера и прочие нужды (pchunk) распределяем всегда в классе
 * ALMOST_UNLIMITED начиная от минимально возможного размера в одну страницу.
 * Для них реализован отдельный сильно оптимизированный алгоритм изменения
 * размера.
 *
 * Количество диапазонов mmap, которые могут быть выделены процессу в Linux
 * регулируется параметром vm.max_map_count и он на наших системах находится
 * в районе 65530.
 */
static struct chunk_klass g_chunk_klasses[9];

/**
 * @brief Список чанков, распределённых через pchunk_alloc
 *
 * Считаем этот список ещё одним специфическим пулом. В статистике он выводится
 * как пул с именем palloc/chunks.
 */
struct chunk_list g_chunks = TAILQ_HEAD_INITIALIZER (g_chunks);

/**
 * @brief Общий размер памяти в подсистеме
 */
static size_t g_allocated = 0;

/**
 * @brief Свободной памяти из общей
 *
 * Считается по свободным блокам. То есть чтобы получить количество памяти,
 * распределённой по пулам, нужно из g_allocated вычесть g_allocated_unused.
 */
static size_t g_allocated_unused = 0;

/**
 * @brief Реально использованной памяти из распределённой по пулам
 *
 * Чтобы получить коэффициент эффективности использования распределённой по
 * пулам памяти нужно вязть отношение g_allocated_used/(g_allocated -
 * g_allocated_unused). А чтобы получить эффективность использования общей
 * памяти нужно взять отношение g_allocated_used/g_allocated.
 */
static size_t g_allocated_used = 0;

/**
 * @brief Счётчик освобождений чанков для сбора мусора
 */
static uint64_t g_release_cnt = 0;

/**
 * @brief Инициализация модуля
 */
__attribute__((constructor)) static void
__palloc_init (void)
{
#if HAVE_PAGE_SIZE
	g_pagesize = PAGE_SIZE;
#elif HAVE_SYSCONF
	g_pagesize = sysconf (_SC_PAGESIZE);
#else
	g_pagesize = 0x1000;
#endif

	assert (g_pagesize > 0);
	assert ((sizeof (struct chunk) + sizeof (g_red_zone)) < g_pagesize);

	bzero (g_chunk_klasses, sizeof (g_chunk_klasses));
	for (size_t i = 0 ; i < (nelem (g_chunk_klasses) - 1); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];
		klass->size = (i == 0) ? 8*g_pagesize : 2*g_chunk_klasses[i - 1].size;
		TAILQ_INIT (&klass->chunks);
	}

	struct chunk_klass* klass = &g_chunk_klasses[nelem (g_chunk_klasses) - 1];
	klass->size = ALMOST_UNLIMITED;
	TAILQ_INIT (&klass->chunks);
}

/**
 * @brief Минимально необходимый полный размер чанка не выровненый по
 *        размеру страницы
 */
static inline size_t
chunk_need_size (size_t _size)
{
	return sizeof (struct chunk) + 2*sizeof (g_red_zone) + PALLOC_ALIGN_UP (_size, PALLOC_ALIGN);
}

/**
 * @brief Получить новый чанк для заданного класса
 */
static void*
chunk_for_klass (struct chunk_klass* _klass, size_t _size)
{
	assert (_klass);
	assert (_size > 0);
	assert (g_pagesize > 0);

	//
	// Забираем свободный чанк из выбранного класса
	//
	struct chunk* chunk = TAILQ_FIRST (&_klass->chunks);
	if (chunk)
	{
		ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);
		TAILQ_REMOVE (&_klass->chunks, chunk, link);
		bzero (&chunk->link, sizeof (chunk->link));
		g_allocated_unused -= chunk->size;
	}
	//
	// Если свободных чанков в классе нет, то создаём новый
	//
	else
	{
		size_t size = (_klass->size < ALMOST_UNLIMITED) ? _klass->size : PALLOC_ALIGN_UP (_size, g_pagesize);
		chunk = mmap (PALLOC_MMAP_HINT_ADDR, size, PROT_READ|PROT_WRITE,
					  MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
		if (chunk == MAP_FAILED)
		{
#if OCTOPUS
			say_syserror ("%s: mmap failed for size:%zu", __func__, size);
#endif
			return NULL;
		}

		assert (PALLOC_ALIGN_LO (chunk, g_pagesize) == chunk);
		chunk->magic = PALLOC_CHUNK_MAGIC;
		chunk->size  = size;
		chunk->brk   = NULL;
		bzero (&chunk->link, sizeof (chunk->link));
		memcpy ((void*)chunk + sizeof (*chunk), g_red_zone, sizeof (g_red_zone));

		chunk->klass = _klass;
		++_klass->chunks_cnt;

		g_allocated += chunk->size;
	}

	assert (chunk && (chunk->magic == PALLOC_CHUNK_MAGIC) && (chunk->brk == NULL));
	ASAN_POISON_MEMORY_REGION (&chunk->magic, sizeof (chunk->magic));
	ASAN_POISON_MEMORY_REGION ((void*)chunk + sizeof (*chunk), chunk->size - sizeof (*chunk));

	//
	// Весь чанк свободен
	//
	chunk->brk = (void*)chunk + sizeof (*chunk) + sizeof (g_red_zone);
	assert (PALLOC_ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

	return chunk;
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
	size_t need_size = chunk_need_size (_size);

	//
	// Сначала смотрим класс, который использовался для предыдущего чанка
	// пула, предполагая, что характер использования памяти в пределах пула
	// резко не меняется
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
			if ((_pool->allocated + PALLOC_ALIGN_UP (need_size, g_pagesize)) > _pool->cfg.size)
				return NULL;
		}
	}

	//
	// Получить чанк для выбранного класса и привязать его к пулу
	//
	if ((chunk = chunk_for_klass (klass, need_size)))
	{
		TAILQ_INSERT_HEAD (&_pool->chunks, chunk, link);
		_pool->allocated += chunk->size;
	}

	return chunk;
}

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
 * @brief Попытаться распределить блок памяти заданного размера в заданном
 *        чанке
 *
 * Если памяти в чанке не хватает, то будет возвращён NULL.
 */
static void*
chunk_alloc (struct chunk* _chunk, size_t _size)
{
	assert (_chunk && _chunk->brk);
	assert (PALLOC_ALIGN_LO (_chunk->brk, PALLOC_ALIGN) == _chunk->brk);
	assert (_size > 0);

	_size = PALLOC_ALIGN_UP (_size, PALLOC_ALIGN) + sizeof (g_red_zone);
	if (chunk_free (_chunk) < _size)
		return NULL;

	void* ptr = _chunk->brk;

	_chunk->brk += _size;
	assert (PALLOC_ALIGN_LO (_chunk->brk, PALLOC_ALIGN) == _chunk->brk);
	g_allocated_used += _size;

	ASAN_UNPOISON_MEMORY_REGION (ptr, _size);
	memcpy (ptr + _size - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
	ASAN_POISON_MEMORY_REGION (ptr + _size - sizeof (g_red_zone), sizeof (g_red_zone));

	return ptr;
}

static void
release_chunk (struct chunk* _chunk)
{
	assert (_chunk);
	assert (!_chunk->link.tqe_prev);

	g_allocated_used -= _chunk->brk - (void*)_chunk - sizeof (*_chunk) - sizeof (g_red_zone);
	if (_chunk->klass->size < ALMOST_UNLIMITED)
	{
		ASAN_POISON_MEMORY_REGION ((void*)_chunk + sizeof (*_chunk), _chunk->size - sizeof (*_chunk));
		_chunk->brk = NULL;

		//
		// Добавляем чанк в список чанков класса (он уже должен быть
		// отвязан от пула)
		//
		g_allocated_unused += _chunk->size;
		TAILQ_INSERT_HEAD (&_chunk->klass->chunks, _chunk, link);
		_chunk->last_use = g_release_cnt;
	}
	else
	{
		assert (_chunk->klass->chunks_cnt > 0);
		--_chunk->klass->chunks_cnt;

		g_allocated -= _chunk->size;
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
	//
	// Сначала полностью чистим заданный список от всех чанков
	//
	struct chunk* chunk;
	struct chunk* tvar;
	TAILQ_FOREACH_SAFE (chunk, _chunks, link, tvar)
	{
		//
		// Отвязываем чанк от пула
		//
		TAILQ_REMOVE (_chunks, chunk, link);
		bzero (&chunk->link, sizeof (chunk->link));

		//
		// Освобождаем чанк
		//
		release_chunk (chunk);
	}

	//
	// Собираем мусор
	//
	palloc_gc (false);
}

/**
 * @brief Распределение памяти в новом чанке
 */
static void*
palloc_slow (struct palloc_pool* _pool, size_t _size)
{
	struct chunk* chunk = chunk_for (_pool, _size);
	if (chunk)
		return chunk_alloc (chunk, _size);

	if (_pool->cfg.nomem_cb)
		_pool->cfg.nomem_cb (_pool, (void*)_pool->cfg.ctx);
	return NULL;
}

/**
 * @brief Перераспределение памяти с копированием в новую область
 */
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
palloc_pool_create (struct palloc_config _cfg)
{
	struct palloc_pool* pool = malloc (sizeof (struct palloc_pool));
	assert (pool);

	pool->cfg = _cfg;
	pool->allocated = 0;
	TAILQ_INIT (&pool->chunks);

	TAILQ_INSERT_TAIL (&g_pools, pool, link);
	return pool;
}

void
palloc_pool_destroy (struct palloc_pool* _pool)
{
	assert (_pool);

	TAILQ_REMOVE (&g_pools, _pool, link);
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
		ptr = PALLOC_ALIGN_UP (ptr, _align);
	return ptr;
}

void*
prealloc (struct palloc_pool* _pool, void* _ptr, size_t _osize, size_t _nsize)
{
	assert (_pool);

	if (_nsize == 0)
		return NULL;

	if (!_ptr)
		return palloc (_pool, _nsize);

	struct chunk* chunk = TAILQ_FIRST (&_pool->chunks);
	assert (chunk);
	assert (PALLOC_ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);

	size_t osize = PALLOC_ALIGN_UP (_osize, PALLOC_ALIGN) + sizeof (g_red_zone);
	size_t nsize = PALLOC_ALIGN_UP (_nsize, PALLOC_ALIGN) + sizeof (g_red_zone);

	if (nsize <= osize)
	{
		if ((nsize < osize) && (_ptr + osize) == chunk->brk)
		{
			chunk->brk = _ptr + nsize;
			assert (PALLOC_ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);
			g_allocated_used -= osize - nsize;

			ASAN_UNPOISON_MEMORY_REGION (_ptr, osize);
			memcpy (_ptr + nsize - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
			ASAN_POISON_MEMORY_REGION (_ptr + nsize - sizeof (g_red_zone), (osize - nsize) + sizeof (g_red_zone));
		}

		return _ptr;
	}

	if (((nsize - osize) <= chunk_free (chunk)) && ((_ptr + osize) == chunk->brk))
	{
		chunk->brk = _ptr + nsize;
		assert (PALLOC_ALIGN_LO (chunk->brk, PALLOC_ALIGN) == chunk->brk);
		g_allocated_used += nsize - osize;

		ASAN_UNPOISON_MEMORY_REGION (_ptr, nsize);
		memcpy (_ptr + nsize - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
		ASAN_POISON_MEMORY_REGION (_ptr + nsize - sizeof (g_red_zone), sizeof (g_red_zone));
		return _ptr;
	}

	return prealloc_slow (_pool, _ptr, _osize, _nsize);
}

void
prelease (struct palloc_pool* _pool)
{
	assert (_pool);

	release_chunks (&_pool->chunks);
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
	TAILQ_FOREACH (pool, &g_pools, link)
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

/**
 * @brief Получить минимальный класс чанков для блока памяти заданного размера
 */
static inline struct chunk_klass*
chunk_klass_for (size_t _size)
{
	//
	// Минимальный размер необходимого чанка
	//
	size_t need_size = chunk_need_size (_size);

	//
	// Ищем подходящий класс чанков
	//
	// FIXME: lowerbound как для salloc?
	//
	struct chunk_klass* klass = NULL;
	for (size_t i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		if (need_size <= g_chunk_klasses[i].size)
		{
			klass = &g_chunk_klasses[i];
			break;
		}
	}

	return klass;
}

/**
 * @brief Получить адрес чанка по заданному указателю
 *
 * Данный метод работает только для памяти, распределённой с помощью
 * pchunk_alloc.
 */
static inline struct chunk*
chunk_of (void* _ptr)
{
	assert (_ptr);

	//
	// Чанки выровнены по размеру страницы (так распределяет память mmap) и
	// при этом _ptr должен быть сразу за заголовком чанка + red-зоной и
	// этот адрес должен быть в пределах страницы
	//
	struct chunk* chunk = PALLOC_ALIGN_LO (_ptr, g_pagesize);
	assert (((void*)chunk + sizeof (*chunk) + sizeof (g_red_zone)) == _ptr);
	ASAN_UNPOISON_MEMORY_REGION (&chunk->magic, sizeof (chunk->magic));
	assert (chunk->magic == PALLOC_CHUNK_MAGIC);
	ASAN_POISON_MEMORY_REGION (&chunk->magic, sizeof (chunk->magic));

	return chunk;
}

/**
 * @brief Максимальный шаг уменьшения размера чанка
 */
#define PCHUNK_MAX_DSIZE (4*g_pagesize)

void*
pchunk_realloc (void* _ptr, size_t _osize _unused_, size_t _nsize)
{
	//
	// Если ничего не надо ни удалять ни создавать ни изменять то
	// ничего и не делаем
	//
	if (!_ptr && (_nsize == 0))
		return NULL;

	//
	// Удаление чанка
	//
	if (_nsize == 0)
	{
		if (_ptr)
		{
			struct chunk* chunk = chunk_of (_ptr);
			TAILQ_REMOVE (&g_chunks, chunk, link);
			bzero (&chunk->link, sizeof (chunk->link));
			release_chunk (chunk);
			palloc_gc (false);
		}

		return NULL;
	}

	//
	// Чанки данного вида всегда распределяются в классе ALMOST_UNLIMITED
	//
	struct chunk_klass* new_klass = &g_chunk_klasses[nelem (g_chunk_klasses) - 1];

	//
	// Если нужно создание нового чанка
	//
	if (!_ptr)
	{
		//
		// Получаем память и настраиваем чанк для пользователя
		//
		struct chunk* new_chunk = chunk_for_klass (new_klass, chunk_need_size (_nsize));
		if (new_chunk)
		{
			//
			// Весь чанк отдаём пользователю
			//
			void* ptr = chunk_alloc (new_chunk, chunk_free (new_chunk) - sizeof (g_red_zone));
			assert (ptr);

			TAILQ_INSERT_TAIL (&g_chunks, new_chunk, link);
			return ptr;
		}

		return NULL;
	}

	//
	// Старый чанк
	//
	struct chunk* chunk = chunk_of (_ptr);

	//
	// Размеры старого и нового чанков
	//
	size_t osize = chunk->size;
	size_t nsize = PALLOC_ALIGN_UP (chunk_need_size (_nsize), g_pagesize);

	//
	// Если размер чанка не меняется, то ничего не делаем
	//
	if (osize == nsize)
		return _ptr;

#if PCHUNK_REALLOC_SIMPLE
	//
	// Простейший вариант: создаём новый чанк и переносим туда заданные данные,
	// а старый чанк удаляем
	//
	// Данный вариант работает для небольших или почти пустых чанков. Как только
	// размер чанка и его заполненность данными становятся велики, то этот код
	// начинает сильно тормозить из-за необходимости перемещать большие куски
	// памяти
	//
	struct chunk* new_chunk = chunk_for_klass (new_klass, chunk_need_size (_nsize));
	if (new_chunk)
	{
		//
		// Весь новый чанк отдаём пользователю
		//
		void* ptr = chunk_alloc (new_chunk, chunk_free (new_chunk) - sizeof (g_red_zone));
		assert (ptr);

		//
		// Переносим туда данные
		//
		memmove (ptr, _ptr, MIN (_osize, _nsize));

		//
		// Добавляем новый чанк в список
		//
		TAILQ_INSERT_TAIL (&g_chunks, new_chunk, link);

		//
		// Освобождаем старый чанк
		//
		TAILQ_REMOVE (&g_chunks, chunk, link);
		bzero (&chunk->link, sizeof (chunk->link));
		release_chunk (chunk);
		palloc_gc (false);
		return ptr;
	}

	return NULL;

#else
	//
	// Для больших чанков лучше использовать вариант с ремаппингом памяти
	// Вместо копирования. Это гораздо быстрее -- пересоздать табличку
	// страниц, а не копировать данные страниц туда-сюда
	//
	// mremap не копирует данные, а пересоздаёт таблицу страниц оставляя сами
	// страницы не тронутыми. Если mremap не подерживается, то эмулируем его
	// поведение с помощью mmap (полностью конечно не сможем так как к внутренним
	// таблицам страниц доступа не имеем) но некоторую оптимизацию сможем
	// реализовать
	//

	//
	// Если размер чанка уменьшается, то отрезаем хвост чанка
	//
	if (nsize < osize)
	{
		//
		// Сглаживаем скорость уменьшения размера чанка и блокируем уменьшение
		// меньше чем PCHUNK_MAX_DSIZE. Исходим из того, что если чанк однажды
		// вырос то оптимальнее держать его более-менее большого размера. Однако
		// если для чанка большого размера памяти не требуется, то и лишний раз
		// увеличивать его не нужно (это решается по коду выше)
		//
		if ((osize - nsize) > PCHUNK_MAX_DSIZE)
		{
			nsize = osize - PCHUNK_MAX_DSIZE;

			size_t dsize = osize - nsize;
			assert ((dsize > 0) && PALLOC_ALIGN_LO (dsize, g_pagesize) == dsize);

			chunk->size = nsize;
			chunk->brk  = (void*)chunk + nsize;
			ASAN_UNPOISON_MEMORY_REGION (chunk->brk - sizeof (g_red_zone),
										 dsize + sizeof (g_red_zone));
			munmap (chunk->brk, dsize);
			memcpy (chunk->brk - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));
			ASAN_POISON_MEMORY_REGION (chunk->brk - sizeof (g_red_zone), sizeof (g_red_zone));

			g_allocated      -= dsize;
			g_allocated_used -= dsize;
		}

		return _ptr;
	}

	//
	// Убираем старый чанк из списка, так как он может переехать
	// по новому адресу и ссылки на него повиснут
	//
	g_allocated      -= chunk->size;
	g_allocated_used -= chunk->size - sizeof (*chunk) - sizeof (g_red_zone);
	TAILQ_REMOVE (&g_chunks, chunk, link);
	bzero (&chunk->link, sizeof (chunk->link));
	ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);

#if HAVE_MREMAP
	//
	// Наиболее оптимальный вариант, когда ядро за нас делает всю работу
	// при этом только перераспределяя/дополняя/обрезая таблицу страниц
	// памяти не копируя сами страницы с данными с места на место
	//
	struct chunk* new_chunk = mremap (chunk, osize, nsize, MREMAP_MAYMOVE);
	if (new_chunk == MAP_FAILED)
	{
#if OCTOPUS
		say_syserror ("%s: mremap failed for osize:%zu and nsize:%zu",
					  __func__, osize, nsize);
#endif
		new_chunk = NULL;
	}
#else
	struct chunk* new_chunk = NULL;
	//
	// Пытаемся добавить к старому чанку дополнительный кусок памяти
	// нужного размера
	//
	{
#if HAVE_MAP_FIXED_NOREPLACE
		//
		// Нормальный вариант с фейлом, если не удалось добавить память
		// по заданному адресу без разрушения того, что уже есть по
		// этому адресу. Недостаток только в необходимости вручную
		// перенести данные из одного места в другое (правда это
		// очень существенный недостаток с точки зрения того, ради
		// чего всё затевалось)
		//
		void* chunk_add = mmap ((void*)chunk + osize, nsize - osize, PROT_READ|PROT_WRITE,
									MAP_PRIVATE|MAP_ANONYMOUS|MAP_FIXED_NOREPLACE, -1, 0);
#else
		//
		// Самый плохой вариант, когда мы только надеемся, что память
		// будет распределена так, как нужно. Ставить флаг MAX_FIXED
		// нельзя, так как если память уже используется в заданной
		// зоне то она будет разрушена. Это приведёт к проблемам,
		// которые сложно обнаруживать. ASAN здесь не поможет
		//
		void* chunk_add = mmap ((void*)chunk + osize, nsize - osize, PROT_READ|PROT_WRITE,
									MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
#endif
		if (chunk_add != MAP_FAILED)
		{
			if (((void*)chunk + (nsize - osize)) == chunk_add)
				new_chunk = chunk;
			else
				munmap (chunk_add, nsize - osize);
		}
	}

	//
	// Если по каким-то причинам добавить память не удалось, то
	// распределяем под новый чанк новую память и переносим туда
	// заданные данные из старого
	//
	if (!new_chunk)
	{
		//
		// Получаем память и настраиваем чанк для пользователя
		//
		struct chunk* new_chunk = chunk_for_klass (new_klass, chunk_need_size (_nsize));
		if (new_chunk)
		{
			//
			// Весь чанк отдаём пользователю
			//
			void* ptr = chunk_alloc (new_chunk, chunk_free (new_chunk) - sizeof (g_red_zone));
			assert (ptr);

			//
			// Переносим туда данные
			//
			memmove (ptr, _ptr, MIN (_osize, _nsize));

			//
			// Добавляем новый чанк в список. Здесь статистику корректировать
			// не надо, она скорректирована в chunk_for_klass/chunk_alloc
			//
			TAILQ_INSERT_TAIL (&g_chunks, new_chunk, link);

			//
			// Освобождаем старый чанк предварительно восстановив его
			// статистику для корректного отката в release_chunk
			//
			g_allocated      += chunk->size;
			g_allocated_used += chunk->size - sizeof (*chunk) - sizeof (g_red_zone);
			release_chunk (chunk);
			palloc_gc (false);
			return ptr;
		}
	}
#endif

	//
	// Если новый чанк создан то это полная копия старого чанка но её надо
	// донастроить и добавить в список. Данные переносить не надо, за это
	// и боролись. При этом старого чанка уже нет!
	//
	if (new_chunk)
	{
		assert (PALLOC_ALIGN_LO (new_chunk, g_pagesize) == new_chunk);
		assert (new_chunk->magic == PALLOC_CHUNK_MAGIC);
		assert (new_chunk->size  == osize);
		assert (new_chunk->brk   == ((void*)chunk + osize));
		assert (!new_chunk->link.tqe_prev);

		//
		// Настраиваем новый чанк
		//
		new_chunk->size = nsize;
		new_chunk->brk  = (void*)new_chunk + nsize;
		memcpy (new_chunk->brk - sizeof (g_red_zone), g_red_zone, sizeof (g_red_zone));

		//
		// Добавляем новый чанк в список
		//
		g_allocated      += new_chunk->size;
		g_allocated_used += new_chunk->size - sizeof (*new_chunk) - sizeof (g_red_zone);
		TAILQ_INSERT_TAIL (&g_chunks, new_chunk, link);

		//
		// Настраиваем доступ
		//
		ASAN_POISON_MEMORY_REGION (&new_chunk->magic, sizeof (new_chunk->magic));
		ASAN_POISON_MEMORY_REGION ((void*)new_chunk + sizeof (*new_chunk), sizeof (g_red_zone));
		ASAN_POISON_MEMORY_REGION (new_chunk->brk - sizeof (g_red_zone), sizeof (g_red_zone));

		//
		// Новый указатель на данные. Если повезло, то он не изменился
		//
		return (void*)new_chunk + sizeof (*new_chunk) + sizeof (g_red_zone);
	}
	//
	// FIXME: Надеюсь, что если *mmap сфейлился, то старую память
	//        он не тронул. Надо восстановить старый чанк и вернуть
	//        NULL
	//
	else
	{
		assert (PALLOC_ALIGN_LO (chunk, g_pagesize) == chunk);
		assert (chunk->magic == PALLOC_CHUNK_MAGIC);
		assert (chunk->size  == osize);
		assert (chunk->brk   == ((void*)chunk + osize));
		assert (!chunk->link.tqe_prev);

		//
		// Добавляем старый чанк обратно в список
		//
		g_allocated      += chunk->size;
		g_allocated_used += chunk->size - sizeof (*chunk) - sizeof (g_red_zone);
		TAILQ_INSERT_TAIL (&g_chunks, chunk, link);

		//
		// Настраиваем доступ
		//
		ASAN_POISON_MEMORY_REGION (&chunk->magic, sizeof (chunk->magic));
		ASAN_POISON_MEMORY_REGION ((void*)chunk + sizeof (*chunk), sizeof (g_red_zone));
		ASAN_POISON_MEMORY_REGION (chunk->brk - sizeof (g_red_zone), sizeof (g_red_zone));
	}

	return NULL;
#endif
}

size_t
pchunk_usable (void* _ptr)
{
	if (!_ptr)
		return 0;

	return chunk_of (_ptr)->brk - _ptr - sizeof (g_red_zone);
}

void
pchunk_dontneed (void* _ptr _unused_, size_t _off _unused_, size_t _size _unused_)
{
#if HAVE_MADVISE
	assert (_ptr);

	struct chunk* chunk = chunk_of (_ptr);
	void* pb = PALLOC_ALIGN_UP (_ptr + _off, g_pagesize);
	void* pe = PALLOC_ALIGN_LO (_ptr + _off + _size, g_pagesize);
	if (pb < PALLOC_ALIGN_LO (chunk->brk - sizeof (g_red_zone), g_pagesize))
	{
		if (pe > PALLOC_ALIGN_LO (chunk->brk - sizeof (g_red_zone), g_pagesize))
			pe = PALLOC_ALIGN_LO (chunk->brk - sizeof (g_red_zone), g_pagesize);

		if (pb < pe)
			madvise (pb, pe - pb, MADV_DONTNEED);
	}
#endif
}

void
palloc_gc (bool _force)
{
	//
	// Сборку мусора делаем только каждый 1024-й вызов
	//
	if (!_force && (++g_release_cnt%1024))
		return;

	//
	// Проходим по всем классам
	//
	for (uint32_t i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];

		struct chunk* chunk;
		struct chunk* tvar;
		TAILQ_FOREACH_REVERSE_SAFE (chunk, &klass->chunks, chunk_list, link, tvar)
		{
			if (!_force && ((g_release_cnt - chunk->last_use) < PALLOC_CHUNK_TTL))
				break;

			TAILQ_REMOVE (&klass->chunks, chunk, link);
			bzero (&chunk->link, sizeof (chunk->link));
			assert (klass->chunks_cnt > 0);
			--klass->chunks_cnt;

			g_allocated_unused -= chunk->size;
			g_allocated -= chunk->size;
			ASAN_UNPOISON_MEMORY_REGION (chunk, chunk->size);
			munmap (chunk, chunk->size);
		}
	}
}

void
palloc_total (size_t* _arena, size_t* _allocated, size_t* _used)
{
	assert (_arena);
	assert (_allocated);
	assert (_used);

	*_arena     = g_allocated;
	*_allocated = g_allocated - g_allocated_unused;
	*_used      = g_allocated_used;
}

#ifdef OCTOPUS
void
palloc_info (struct vbuf* _out)
{
	size_t chunks[nelem (g_chunk_klasses)];

	vbuf_printf (_out, "palloc:" CRLF);
	vbuf_printf (_out, "  arena: %zu"CRLF, g_allocated);
	if (g_allocated > 0)
	{
		vbuf_printf (_out, "  arena_used: %.2f"CRLF, 100.0*(double)(g_allocated - g_allocated_unused)/g_allocated);
		vbuf_printf (_out, "  used: %.2f"      CRLF, 100.0*(double)g_allocated_used/g_allocated);
	}
	else
	{
		vbuf_printf (_out, "  arena_used: %.2f"CRLF, 0.0);
		vbuf_printf (_out, "  used: %.2f"      CRLF, 0.0);
	}
	vbuf_printf (_out, "  page_size: %zu" CRLF, g_pagesize);
	vbuf_printf (_out, "  head_size: %zu" CRLF, sizeof (struct chunk));
	vbuf_printf (_out, "  redz_size: %zu" CRLF, sizeof (g_red_zone));
	vbuf_printf (_out, "  align: %d"      CRLF, PALLOC_ALIGN);

	vbuf_printf (_out, "  classes:" CRLF);
	for (int i = 0; i < nelem (g_chunk_klasses); ++i)
	{
		struct chunk_klass* klass = &g_chunk_klasses[i];

		int free_chunks_cnt = 0;

		struct chunk* chunk;
		TAILQ_FOREACH (chunk, &klass->chunks, link)
			++free_chunks_cnt;

		if (klass->size < ALMOST_UNLIMITED)
			vbuf_printf (_out, "    - { size: %zu, chunks: %i, free_chunks: %i }" CRLF,
						 klass->size, klass->chunks_cnt, free_chunks_cnt);
		else
			vbuf_printf (_out, "    - { size: unlimited, chunks: %i, free_chunks: %i }" CRLF,
						 klass->chunks_cnt, free_chunks_cnt);
	}

	vbuf_printf (_out, "  pools:" CRLF);

	//
	// Глобальные чанки
	//
	{
		bzero (chunks, sizeof (chunks));
		size_t allocated = 0;

		struct chunk* chunk;
		TAILQ_FOREACH (chunk, &g_chunks, link)
		{
			++chunks[chunk->klass - &g_chunk_klasses[0]];
			allocated += chunk->size;
		}

		vbuf_printf (_out, "    - name: palloc/chunks\n      allocated: %zu" CRLF,
					 allocated);
		if (allocated > 0)
		{
			vbuf_printf (_out, "      classes:" CRLF);
			for (size_t i = 0; i < nelem (g_chunk_klasses); ++i)
			{
				if (chunks[i] == 0)
					continue;

				struct chunk_klass* klass = &g_chunk_klasses[i];
				if (klass->size < ALMOST_UNLIMITED)
					vbuf_printf (_out, "    - { size: %zu, chunks: %zu }" CRLF,
								 klass->size, chunks[i]);
				else
					vbuf_printf (_out, "    - { size: unlimited, chunks: %zu }" CRLF,
								 chunks[i]);
			}
		}
	}

	//
	// Пулы памяти
	//
	struct palloc_pool* pool;
	TAILQ_FOREACH (pool, &g_pools, link)
	{
		vbuf_printf (_out, "    - name: %s\n      allocated: %zu" CRLF,
					 pool->cfg.name, pool->allocated);

		bzero (chunks, sizeof (chunks));
		if (pool->allocated > 0)
		{
			struct chunk* chunk;
			TAILQ_FOREACH (chunk, &pool->chunks, link)
				++chunks[chunk->klass - &g_chunk_klasses[0]];

			vbuf_printf (_out, "      classes:" CRLF);
			for (size_t i = 0; i < nelem (g_chunk_klasses); ++i)
			{
				if (chunks[i] == 0)
					continue;

				struct chunk_klass* klass = &g_chunk_klasses[i];
				if (klass->size < ALMOST_UNLIMITED)
					vbuf_printf (_out, "    - { size: %zu, chunks: %zu }" CRLF,
								 klass->size, chunks[i]);
				else
					vbuf_printf (_out, "    - { size: unlimited, chunks: %zu }" CRLF,
								 chunks[i]);
			}
		}
	}
}

void
palloc_report (int _base, void* _data _unused_)
{
	assert (_base >= 0);

	stat_gauge_named (_base, "palloc.size", 12, (double)g_allocated);
	if (g_allocated > 0)
	{
		stat_gauge_named (_base, "palloc.arena_used", 17, 100.0*(double)(g_allocated - g_allocated_unused)/g_allocated);
		stat_gauge_named (_base, "palloc.used"      , 11, 100.0*(double)g_allocated_used/g_allocated);
	}
}

register_source ()
#endif
