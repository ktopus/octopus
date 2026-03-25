/**
 * @file
 * @brief Реализация подсистемы управления памятью для хранения постоянных
 *        данных
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifdef OCTOPUS
#include <util.h>
#include <tbuf.h>
#include <say.h>
#include <salloc.h>
#else
#include "salloc.h"
#endif

#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/mman.h>
#ifdef HAVE_SYS_PARAM_H
# include <sys/param.h>
#endif

#include <sanitizer/asan_interface.h>

#if defined(__SANITIZE_ADDRESS__) || defined(SLAB_DEBUG)
uint8_t g_red_zone[8] = {0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa};
#else
uint8_t g_red_zone[0] = {};
#endif

#ifndef MMAP_HINT_ADDR
# define MMAP_HINT_ADDR NULL
#endif
#ifndef MAX
# define MAX(a,b) (((a)>(b))?(a):(b))
#endif
#ifndef nelem
# define nelem(x) (sizeof((x))/sizeof((x)[0]))
#endif

#ifndef MAP_ANONYMOUS
# define MAP_ANONYMOUS MAP_ANON
#endif
\
#ifndef OCTOPUS
# define panic(...) abort()
# define panic_syserror(...) abort()
# define say_syserror(...) (void)0;
# define say_info(...) (void)0;
#endif

//
// По умолчанию SLAB_SIZE равен 2Мб
//
#ifndef SLAB_SIZE
# define SLAB_SIZE (1 << 22)
#endif

/**
 * @brief Выровнять указатель по границе блока
 */
#define SLAB_ALIGN_PTR(_ptr) ((void*)((uintptr_t)(_ptr) & ~(SLAB_SIZE - 1)))

/**
 * @brief Размер страницы памяти системы
 *
 * Здесь имеется в виду базовый размер страницы, а не HUGEPAGE.
 */
static size_t g_pagesize;

/**
 * @brief Код ошибки распределения памяти
 */
int salloc_error;

/**
 * @brief Для котроля вся распределяемая память помечается специальным числом
 *
 * Оно же служит red-зоной для контроля заползания в заголовок.
 */
static const uint64_t SLAB_MAGIC = 0xafafafafafafafaf;

/**
 * @brief Максимальный размер блока памяти, который может быть распределён
 *        в подсистеме такой чтобы в одном slab-блоке можно было разместить
 *        четыре таких блока памяти
 */
#define MAX_SLAB_ITEM ((SLAB_SIZE - sizeof (struct slab) - sizeof (g_red_zone))/4 - sizeof (g_red_zone))

/**
 * @brief Связывание свободных блоков памяти в slab-блоке в список
 */
struct slab_item
{
	struct slab_item* next;
};

/**
 * @brief Заголовок slab-блока
 */
struct slab
{
	/**
	 * @brief Признак того, что это память slab-блока
	 */
	uint64_t magic;

	/**
	 * @brief Размер использованной памяти slab-блока
	 */
	size_t used;

	/**
	 * @brief Количество распределённых блоков памяти в slab-блоке
	 */
	size_t items;

	/**
	 * @brief Список свободных блоков памяти slab-блока размером item_size
	 */
	struct slab_item* free;

	/**
	 * @brief Кэш, к которому привязан данный slab-блок
	 */
	struct slab_cache* cache;

	/**
	 * @brief Начало свободной оласти slab-блока
	 */
	void* brk;

#if HAVE_MADVISE
	/**
	 * @brief Нужно ли при полном освобождении slab-блока пытаться вернуть
	 *        физическую память системе
	 */
	bool do_dontneed;
#endif

	/**
	 * @brief Поле для связывания slab-блоков кэша в общий список
	 */
	SLIST_ENTRY(slab) link;

	/**
	 * @brief Поле для связывание полностью свободных slab-блоков в общий
	 *        список, доступный для всех кэшей
	 */
	SLIST_ENTRY(slab) free_link;

	/**
	 * @brief Поле для связывания slab-блоков в список частично занятых
	 *        блоков кэша
	 */
	TAILQ_ENTRY(slab) cache_partial_link;

	/**
	 * @brief Поле для связывания slab-блоков в полный список блоков кэша
	 */
	TAILQ_ENTRY(slab) cache_link;
};

typedef SLIST_HEAD(slab_slist_head, slab) slab_slist_head;
typedef SLIST_HEAD(slab_cache_head, slab_cache) slab_cache_head;

/**
 * @brief Арена для распределения памяти
 */
struct arena
{
	/**
	 * @brief Арена активна и может быть использована для распределения
	 *        памяти
	 */
	bool inited;

	/**
	 * @brief Базовый адрес памяти арены
	 */
	void* base;

	/**
	 * @brief Адрес свободной области арены
	 */
	char* brk;

	/**
	 * @brief Текущий общий размер арены
	 */
	size_t size;

	/**
	 * @brief Общий реально используемый размер арены
	 */
	size_t used;

	/**
	 * @brief Общий размер использованных элеметов арены
	 */
	size_t item_used;

	/**
	 * @brief Счётчик свободных slab-блоков арены
	 */
	int free_slabs_cnt;

	/**
	 * @brief Общий список slab-блоков арены
	 */
	struct slab_slist_head slabs;

	/**
	 * @brief Список полностью свободных slab-блоков арены
	 */
	struct slab_slist_head free_slabs;
};

/**
 * @brief Серия кэшей с возрастающим размером элементов
 *
 * Данная серия кэшей размещается в арене фиксированного размера, если она
 * задана или в арене динамического размера, если арена фиксированного размера
 * не задана. Эти кэши никогда не имеют имени.
 *
 * Эти кэши предназначены для распределения памяти под элементы произвольного
 * размера вплоть до MAX_SLAB_ITEM. Память распределяется в кэше, наименьшим
 * размером элементов вмещающих память заданного размера.
 */
static struct slab_cache g_slab_cache_series[256];

/**
 * @brief Общее число серии кэшей
 */
static uint32_t g_slab_cache_series_count = 0;

/**
 * @brief Глобальный список всех именованных кэшей во всех аренах
 */
static struct slab_cache_head g_slab_named_caches = SLIST_HEAD_INITIALIZER (&g_slab_named_caches);

/**
 * @brief Резервируем память под арены
 */
static struct arena g_arena[2];

/**
 * @brief Арена фиксированного размера
 */
static struct arena* g_fixed_arena = &g_arena[0];

/**
 * @brief Арена динамического размера
 */
static struct arena* g_grow_arena = &g_arena[1];

/**
 * @brief Вычислить адрес slab-блока в котором распределён заданный
 *        элемент
 *
 * Данная магия основана на том, что у нас всегда память под элементы
 * распределяется внутри slab-блока, который выровнен по его размеру и
 * имеет определённый размер. Без этого данная функция работать не будет.
 */
static struct slab*
slab_of_ptr (const void* _ptr)
{
	assert (_ptr);

	struct slab* slab = SLAB_ALIGN_PTR (_ptr);
	ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
	assert (slab->magic == SLAB_MAGIC);
	ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

	return slab;
}

/**
 * @brief Кэш, в котором расположен заданный адрес
 */
struct slab_cache*
slab_cache_of_ptr (const void* _ptr)
{
	return slab_of_ptr (_ptr)->cache;
}

/**
 * @brief Размер памяти по заданному адресу, которую можно использовать
 */
size_t
salloc_usable_size (const void* _ptr)
{
	return slab_cache_of_ptr (_ptr)->item_size;
}

void
slab_cache_init (struct slab_cache* _cache, size_t _item_size, enum arena_type _type, const char* _name)
{
	assert (_cache);
	assert (_item_size <= MAX_SLAB_ITEM);

	//
	// Кэш должен быть либо именован и находиться вне серии кэшей либо
	// неименован и быть следующим свободным в серии кэшей
	//
	assert ((_name && (((_cache + 1) <= g_slab_cache_series) || ((_cache - g_slab_cache_series) >= nelem (g_slab_cache_series)))) ||
			(!_name && (_cache == (g_slab_cache_series + g_slab_cache_series_count))));

	_cache->item_size = (_item_size > sizeof (struct slab_item)) ? _item_size : sizeof (struct slab_item);
	_cache->name = _name;
	_cache->ctor = _cache->dtor = NULL;

	switch (_type)
	{
		case SLAB_FIXED:
			assert (g_fixed_arena->brk);
			_cache->arena = g_fixed_arena;
			break;

		case SLAB_GROW:
			_cache->arena = g_grow_arena;
			break;

		default:
			panic ("%s: unknown arena type %d", __func__, _type);
	}

	//
	// Инициализируем списки slab-блоков кэша
	//
	TAILQ_INIT (&_cache->slabs);
	TAILQ_INIT (&_cache->partial_populated_slabs);

	//
	// Добавляем кэш в глобальный список именованных кэшей если он имеет имя
	//
	if (_name)
		SLIST_INSERT_HEAD (&g_slab_named_caches, _cache, link);
}

/**
 * @brief Инициализация серии кэшей в заданной арене
 */
static void
slab_cache_series_init (enum arena_type _arena_type, size_t _minimal, double _factor)
{
	assert (g_slab_cache_series_count == 0);

	const size_t ptr_size = sizeof (void*);

	size_t size = (_minimal & ~(ptr_size - 1));
	while ((g_slab_cache_series_count < (nelem (g_slab_cache_series) - 1)) && (size < (MAX_SLAB_ITEM - sizeof (g_red_zone))))
	{
		//
		// Кэши в серии никогда не имеют имени
		//
		slab_cache_init (&g_slab_cache_series[g_slab_cache_series_count], size, _arena_type, NULL);
		++g_slab_cache_series_count;

		//
		// Размер элементов следующего кэша в серии
		//
		size = MAX ((size_t)(size*_factor) & ~(ptr_size - 1), (size + ptr_size) & ~(ptr_size - 1));
	}

	//
	// Всегда замыкаем серию кэшей кэшем для элементов с максимально возможным
	// размером
	//
	slab_cache_init (&g_slab_cache_series[g_slab_cache_series_count], MAX_SLAB_ITEM - sizeof (g_red_zone), _arena_type, NULL);
	++g_slab_cache_series_count;
}

/**
 * @brief Распределить память заданного размера с выравниванием по границам
 *        блока заданного размера
 *
 * Заданный размер памяти должен быть кратен размеру заданного блока для
 * выравнивания. Выравнивание должно быть обязательно задано.
 */
static void*
mmapa (size_t _size, size_t _align)
{
	assert (_size > 0);
	assert (_align > 0);
	assert ((_size%_align) == 0);

	//
	// Распределяем память с запасом под выравнивание
	//
	// Память будет выровнена так, как это посчитает нужным операционная
	// система. Скорее всего по границам page_size (4Кб), но не обязательно
	// _align
	//
	void* ptr = mmap (MMAP_HINT_ADDR, _size + _align, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
	if (ptr == MAP_FAILED)
	{
		say_syserror ("%s: mmap failed", __func__);
		return NULL;
	}

	//
	// Вычисляем ближайший к началу выделенного блока адрес внутри выделенного
	// пространства выровненный по _align
	//
	void* aptr = (void*)(((uintptr_t)(ptr) & ~(_align - 1)) + _align);
	//
	// Вычисляем размер памяти от начала выделенного пространства до начала
	// выровненного
	//
	size_t pad_begin = aptr - ptr;
	//
	// Вычисляем размер памяти после выровненного пространства размера _size
	// и до конца выделенного пространства
	//
	size_t pad_end = _align - pad_begin;

	//
	// Отрезаем начало выделенного пространства по начало выровненного
	//
	if (pad_begin > 0)
		munmap (ptr, pad_begin);
	//
	// Новый адрес выделенного пространства
	//
	ptr += pad_begin;
	//
	// Отрезаем конец выделенного пространства от конца выровненного и до
	// конца выделенного
	//
	if (pad_end > 0)
		munmap (ptr + _size, pad_end);

	//
	// Возвращаем адрес выделенного пространства размером _size, которое
	// выровнено по _align
	//
	return ptr;
}

/**
 * @brief Добавить память заданного размера к арене
 *
 * Память всегда выравнивается по размерам slab-блока вне зависимости от того,
 * распределяется ли она для одного slab-блока или для целой группы. На этом
 * основана магия вычисления указателя на slab-блок по заданному указателю
 * на распределённый в нём блок памяти.
 */
static bool
arena_add_mmap (struct arena* _arena, size_t _size)
{
	assert (_arena);

	void* ptr = mmapa (_size, SLAB_SIZE);
	if (!ptr)
		return false;

	_arena->size += _size;
	_arena->brk = _arena->base = ptr;
	return true;
}

/**
 * @brief Начальная инициализация арены
 */
static bool
arena_init (struct arena* _arena, size_t _size)
{
	assert (_arena);
	assert (!_arena->inited);

	if ((_size > 0) && !arena_add_mmap (_arena, _size))
		return false;

	_arena->inited = true;
	SLIST_INIT (&_arena->slabs);
	SLIST_INIT (&_arena->free_slabs);
	return true;
}

/**
 * @brief Распределить новый slab-блок в заданной арене
 */
static void*
arena_alloc (struct arena* _arena)
{
	assert (_arena);
	assert (_arena->inited);

	//
	// Если в заданной арене больше нет свободной памяти
	//
	if ((_arena->size - _arena->used) < SLAB_SIZE)
	{
		//
		// Если это арена фиксированного размера то ничего больше сделать
		// нельзя
		//
		if (_arena == g_fixed_arena)
			return NULL;

		//
		// Иначе это должна быть арена с динамическим размером
		//
		assert (_arena == g_grow_arena);

		//
		// Для арены динамического размера запрашиваем у системы память
		// под новый slab-блок с выравниванием по решению системы
		//
		if (!arena_add_mmap (_arena, SLAB_SIZE))
			panic ("%s: can't enlarge grow_arena", __func__);
	}

	//
	// Адрес нового slab-блока
	//
	void* ptr = _arena->brk;
	//
	// Корректируем начало свободной области арены
	//
	_arena->brk += SLAB_SIZE;
	//
	// Корректируем размер занятой области арены
	//
	_arena->used += SLAB_SIZE;

	//
	// Возвращаем указатель на новый slab-блок
	//
	return ptr;
}

void
salloc_init (size_t _size, size_t _minimal, double _factor, bool _hugepage)
{
#if HAVE_PAGE_SIZE
	g_pagesize = PAGE_SIZE;
#elif HAVE_SYSCONF
	g_pagesize = sysconf (_SC_PAGESIZE);
#else
	g_pagesize = 0x1000;
#endif

	//
	// Проверяем условия работы
	//
	if (sizeof (struct slab) > g_pagesize)
		panic ("%s: SLAB header size:%zu doesn't fit into pagesize:%zu", __func__,
			   sizeof (struct slab), g_pagesize);
	if ((SLAB_SIZE < g_pagesize) || ((SLAB_SIZE%g_pagesize) != 0))
		panic ("%s: can't run with SLAB_SIZE:%zu and pagesize:%zu", __func__,
			   SLAB_SIZE, g_pagesize);

	//
	// Сбрасываем арены в начальное состояние
	//
	memset (g_arena, 0, sizeof (g_arena));

	//
	// Если задан размер арены фиксированного размера
	//
	if (_size > 0)
	{
		//
		// Округляем заданный размер до кратного размеру slab-блока в
		// большую сторону
		//
		_size = (_size/SLAB_SIZE + ((_size%SLAB_SIZE != 0) ? 1 : 0))*SLAB_SIZE;
		//
		// Минимально возможный размер фиксированной памяти не менее двух
		// размеров slab-блока
		//
		if (_size < 2*SLAB_SIZE)
			_size = 2*SLAB_SIZE;

		//
		// Инициализируем арену фиксированного размера
		//
		if (!arena_init (g_fixed_arena, _size))
			panic_syserror ("%s: can't initialize fixed_arena", __func__);

#ifdef HAVE_MADVISE
		//
		// Используем madvise/MADV_HUGEPAGE а не mmap/MAP_HUGETLB, так как для
		// mmap/MAP_HUGETLB требуется, чтобы HUGEPAGE были заранее распределены
		// в системе и представляли собой непрерывную область памяти (через sysctl
		// vm.nr_hugepages), для чего может потребоваться рестарт всей системы.
		// Для madvise/MADV_HUGEPAGE требуется только рестарт программы, что для
		// нас удобнее, хотя и менее надёжно, так как не гарантирует немедленного
		// выделения всей памяти в виде больших страниц если оперативная память
		// на момент запуска программы сильно фрагментирована. Если память
		// фрагментирована, то она будет выделяться стандартными страницами
		// по 4Кб с последующими попытками слияния стандартных страниц в большие
		// специальным фоновым процессом дефрагментации
		//
		// Чтобы выделение больших страниц вместе с дефрагментацией работало и
		// влияло только на явно указанные диапазоны памяти следует установить
		// /sys/kernel/mm/transparent_hugepage/{enabled,defrag} в значение madvise
		//
		// Разрешаем HUGEPAGE только для арены фиксированного размера, так как
		// динамическая арена в основном используется для распределения относительно
		// небольшого количества памяти, поэтому здесь важнее оптимальное её
		// использование а не размер таблицы TLB. арена фиксрованного же размера
		// предназначена для работы с большим объёмом памяти и здесь размер
		// таблицы TLB может играть уже относительно большую роль
		//
		// Чтобы посмотреть текущее количество выделенных HUGEPAGE в системе
		// можно использовать команду: grep Huge /proc/meminfo
		//
		// Для оценки эффективности работы HUGEPAGE можно использовать команду:
		// perf stat -p <pid of octopus> -e 'faults,dTLB-loads,dTLB-load-misses,cache-misses,cache-references'
		//
		if (_hugepage)
		{
			if (madvise (g_fixed_arena->base, g_fixed_arena->size, MADV_HUGEPAGE) != 0)
				say_warn ("%s: can't enable hugepage support for fixed_arena", __func__);
			else
				say_info ("slab allocator enable HUGEPAGE for fixed_arena");
		}
#endif
	}

	//
	// Инициализируем арену динамического размера
	//
	if (!arena_init (g_grow_arena, 0))
		panic_syserror ("%s: can't initialize grow arena", __func__);

	//
	// Привязываем серию кэшей для распределения объектов произвольного
	// размера к фиксированной или динамической арене
	//
	slab_cache_series_init (g_fixed_arena->inited ? SLAB_FIXED : SLAB_GROW,
							MAX (sizeof (void*), _minimal), _factor);

	//
	// Сообщаем о конфигурации
	//
	if (g_fixed_arena->inited)
		say_info ("slab allocator configured, fixed_arena:%.1fGB",
				  (double)g_fixed_arena->size/(1024.0*1024.0*1024.0));
}

void
salloc_destroy (void)
{
	struct slab* slab;
	struct slab* next_slab;
	struct slab_cache*cache;
	struct slab_cache* tmp;

	//
	// Освобождаем память арены фиксированного размера
	//
	if (g_fixed_arena->inited)
		munmap (g_fixed_arena->base, g_fixed_arena->size);
	memset (g_fixed_arena, 0, sizeof (*g_fixed_arena));

	//
	// Арена динамического размера распределяется блоками SLAB_SIZE,
	// поэтому освобождаем память тоже отдельными блоками
	//
	SLIST_FOREACH_SAFE (slab, &g_grow_arena->slabs, link, next_slab)
	{
		SLIST_REMOVE (&g_grow_arena->slabs, slab, slab, link);
		munmap (slab, SLAB_SIZE);
	}
	memset (g_grow_arena, 0, sizeof (*g_grow_arena));

	//
	// slab-блоки серии кэшей очищаются вместе с аренами, поэтому здесь
	// просто помечаем сами кэши
	//
	memset (g_slab_cache_series, 'a', sizeof (g_slab_cache_series));
	g_slab_cache_series_count = 0;
	//
	// ... и неименованные тоже
	//
	SLIST_FOREACH_SAFE (cache, &g_slab_named_caches, link, tmp)
		memset (cache, 'a', sizeof (*cache));
	SLIST_INIT (&g_slab_named_caches);
}

/**
 * @brief Отформатировать новый slab-блок и привязать его к заданному кэшу
 *
 * Форматироваться может как совершенно новый slab-блок, так и взятый из
 * списка свободных slab-блоков арены. Поэтому разблокируем память, которая
 * для взятого из списка блока будет заблокирована. Разблокировка памяти для
 * нового slab-блока ни на что не влияет.
 */
static void
format_slab (struct slab_cache* _cache, struct slab* _slab)
{
	assert (_cache);
	assert (_slab);

	ASAN_UNPOISON_MEMORY_REGION (_slab, sizeof (_slab->magic));
	_slab->magic = SLAB_MAGIC;
	ASAN_POISON_MEMORY_REGION (_slab, sizeof (_slab->magic));

	_slab->free  = NULL;
	_slab->cache = _cache;
	_slab->items = 0;
	_slab->used  = 0;
	_slab->brk   = _slab + 1;

	ASAN_UNPOISON_MEMORY_REGION (_slab->brk, sizeof (g_red_zone));
	memcpy (_slab->brk, g_red_zone, sizeof (g_red_zone));
	ASAN_POISON_MEMORY_REGION (_slab->brk, sizeof (g_red_zone));

	_slab->brk += sizeof (g_red_zone);
	ASAN_POISON_MEMORY_REGION (_slab->brk, SLAB_SIZE - sizeof (*_slab));

	TAILQ_INSERT_HEAD (&_cache->slabs, _slab, cache_link);
	TAILQ_INSERT_HEAD (&_cache->partial_populated_slabs, _slab, cache_partial_link);
}

/**
 * @brief Является ли заданный slab-блок полностью заполненным
 */
static inline bool
fully_populated (const struct slab* _slab)
{
	return !_slab->free && ((_slab->brk + _slab->cache->item_size + sizeof (g_red_zone)) >= ((void*)_slab + SLAB_SIZE));
}

void
slab_validate (void)
{
	for (uint32_t i = 0; i < nelem (g_arena); ++i)
	{
		if (!g_arena[i].inited)
			continue;

		int free_slabs_cnt  = 0;
		int free_slabs_cnt2 = 0;
		struct slab* slab;

		//
		// Проверяем все slab-блоки арены. В этом списке находятся и занятые
		// и свободные slab-блоки арены
		//
		SLIST_FOREACH (slab, &g_arena[i].slabs, link)
		{
			//
			// Проверяем подпись slab-блока, она валидна для любых блоков
			// и занятых и свободных
			//
			ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
			if (slab->magic != SLAB_MAGIC)
				panic ("%s: invalid magic of slab at %p", __func__, slab);
			ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

			//
			// Если это занятый блок, то проверяем его внутреннюю структуру
			//
			if (slab->cache)
			{
				//
				// Проверяем зону после заголовка
				//
				if (memcmp (slab + 1, g_red_zone, sizeof (g_red_zone)))
					panic ("%s: invalid header red zone of slab:%p", __func__, slab);

				//
				// Проверяем корректость slab->cache->arena
				//
				if (slab->cache->arena != &g_arena[i])
					panic ("%s: wrong arena of slab:%p", __func__, slab);

				//
				// Проверяем корректность slab->brk
				//
				if ((slab->brk < ((void*)slab + sizeof (*slab) + sizeof (g_red_zone))) ||
					(slab->brk > ((void*)slab + SLAB_SIZE)))
					panic ("%s: slab->brk out of bounds of slab:%p", __func__, slab);

				//
				// Вся область памяти до slab->brk должна быть размечена на блоки
				// памяти, не важно, заняты они или свободны. Дальше slab->brk
				// не лезем, там память ещё может быть не обеспечена физической
				// памятью и нечего её заватывать
				//
				int formatted_items_cnt = 0;
				for (void* p = (void*)(slab + 1) + sizeof (g_red_zone);
					 (p + slab->cache->item_size + sizeof (g_red_zone)) <= slab->brk;
					 p += slab->cache->item_size + sizeof (g_red_zone))
				{
					++formatted_items_cnt;
					if (memcmp (p + slab->cache->item_size, g_red_zone, sizeof (g_red_zone)) != 0)
						panic ("%s: invalid red zone found of slab:%p at %p",
							   __func__, slab, p);
				}

				//
				// Отформатированных блоков нет, так быть не должно
				//
				if (formatted_items_cnt == 0)
					panic ("%s: no formatted items in slab:%p", __func__, slab);

				//
				// Список свободных блоков памяти должен быть валиден и не должен
				// превышать общее число блоков памяти, которые размечены в
				// slab-блоке
				//
				int free_items_cnt = 0;
				for (struct slab_item* p = slab->free; p;)
				{
					//
					// Проверяем что не все блоки, распределёные в slab-блоке
					// находятся в списке свободных
					//
					if (++free_items_cnt == formatted_items_cnt)
						panic ("%s: fully free slab found in cache:%s at:%p",
							   __func__, slab->cache->name ?: "series", slab);

					//
					// Проверяем что указатель на свободный блок находится в
					// пределах занятой зоны slab-блока
					//
					if (((void*)p < (void*)(slab + 1)) || (((void*)p + slab->cache->item_size + sizeof (g_red_zone)) > slab->brk))
						panic ("%s: invalid slab->free item at %p", __func__, p);

					//
					// Проверяем, что свободный блок завершается корректной
					// red-зоной
					//
					if (memcmp ((void*)p + slab->cache->item_size, g_red_zone, sizeof (g_red_zone)) != 0)
							   panic ("%s: invalid red zone found at %p", __func__, p);

					//
					// Переходим к следующему свободному блоку
					//
					ASAN_UNPOISON_MEMORY_REGION (p, sizeof (p->next));
					p = p->next;
					ASAN_POISON_MEMORY_REGION (p, sizeof (p->next));
				}
			}
			//
			// Если это свободный блок, то проверяем заголовок
			//
			else
			{
				//
				// Проверяем корректность заголовка свободного slab-блока
				//
				if (slab->used || slab->items || slab->free || slab->brk)
					panic ("%s: not clean header found of slab:%p", __func__, slab);

				++free_slabs_cnt;
			}
		}

		SLIST_FOREACH (slab, &g_arena[i].free_slabs, free_link)
		{
			//
			// Проверяем заголовок свободного slab-блока
			//
			ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
			if (slab->magic != SLAB_MAGIC)
				panic ("%s: invalid magic of slab at %p", __func__, slab);
			ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

			//
			// Проверяем корректность заголовка
			//
			if (slab->cache || slab->used || slab->items || slab->free || slab->brk)
				panic ("%s: not clean header found of slab:%p", __func__, slab);

			++free_slabs_cnt2;
		}

		//
		// Проверяем счётчики свободных slab-блоков
		//
		if (free_slabs_cnt2 != g_arena[i].free_slabs_cnt)
			panic ("%s: free slabs of arena:%d mismatch with free slabs:%d",
				   __func__, g_arena[i].free_slabs_cnt, free_slabs_cnt);
		if (free_slabs_cnt2 != g_arena[i].free_slabs_cnt)
			panic ("%s: free slabs of arena:%d mismatch with free slabs in list:%d",
				   __func__, g_arena[i].free_slabs_cnt, free_slabs_cnt);
	}
}

/**
 * @brief Кэш из серии кэшей для элементов заданного размера
 */
static struct slab_cache*
cache_for (size_t _size)
{
	for (uint32_t i = 0; i < g_slab_cache_series_count; ++i)
	{
		if (g_slab_cache_series[i].item_size >= _size)
			return &g_slab_cache_series[i];
	}

	salloc_error = ESALLOC_NOCACHE;
	return NULL;
}

/**
 * @brief Получить slab-блок для распределения элементов в заданном кэше
 */
static struct slab*
slab_of (struct slab_cache* _cache)
{
	//
	// Сначало проверяем список частично заполненных slab-блоков для данного
	// кэша (начинаем с последнего чтобы активнее использовать память одного
	// и того же slab-блока)
	//
	struct slab* slab = TAILQ_LAST (&_cache->partial_populated_slabs, slab_tailq_head);
	if (slab)
	{
		ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
		assert (slab->magic == SLAB_MAGIC);
		ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

		assert (slab->cache == _cache);
		assert (slab->used <= (SLAB_SIZE - sizeof (*slab) - _cache->item_size - sizeof (g_red_zone)));
		return slab;
	}

	//
	// Если блоков со свободной памятью нет, то проверяем глобальный список
	// полностью свободных блоков арены, в которой расположен кэш
	//
	if (!SLIST_EMPTY (&_cache->arena->free_slabs))
	{
		slab = SLIST_FIRST (&_cache->arena->free_slabs);
		ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
		assert (slab->magic == SLAB_MAGIC);
		ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

		SLIST_REMOVE_HEAD (&_cache->arena->free_slabs, free_link);
		--_cache->arena->free_slabs_cnt;

		format_slab (_cache, slab);
		return slab;
	}

	//
	// Если и у арены нет свободных блоков, то пытаемся распределить новый
	// slab-блок в заданной арене
	//
	if ((slab = arena_alloc (_cache->arena)))
	{
		SLIST_INSERT_HEAD (&_cache->arena->slabs, slab, link);
		_cache->arena->item_used += sizeof (struct slab);

		format_slab (_cache, slab);
		return slab;
	}

	salloc_error = ESALLOC_NOMEM;
	return NULL;
}

#ifndef NDEBUG
/**
 * @brief Проверить принадлежность заданного блока памяти заданному slab-блоку
 */
static bool
valid_item (struct slab* _slab, void* _item)
{
	assert (_slab);
	assert (_slab->cache);
	assert (_item);

	if ((_item < (void*)(_slab + 1)) || ((_item + _slab->cache->item_size + sizeof (g_red_zone)) > _slab->brk))
		return false;

	return (memcmp (_item + _slab->cache->item_size, g_red_zone, sizeof (g_red_zone)) == 0);
}
#endif

void*
slab_cache_alloc (struct slab_cache* _cache)
{
	assert (_cache);
	assert (_cache->arena);

	struct slab* slab;
	if (!(slab = slab_of (_cache)))
		return NULL;

	//
	// Если в slab-блоке есть свободные блоки, то используем первый из них
	//
	struct slab_item* item = NULL;
	if (slab->free)
	{
		item = slab->free;
		ASAN_UNPOISON_MEMORY_REGION (item, slab->cache->item_size);
		slab->free = item->next;
	}
	//
	// Если в slab-блоке нет ранее распределённых и освобождённых блоков,
	// то используем свободную область slab-блока
	//
	else
	{
		item = slab->brk;
		slab->brk += _cache->item_size + sizeof (g_red_zone);

		ASAN_UNPOISON_MEMORY_REGION (item, slab->cache->item_size + sizeof (g_red_zone));
		memcpy ((void*)item + _cache->item_size, g_red_zone, sizeof (g_red_zone));
		ASAN_POISON_MEMORY_REGION ((void*)item + slab->cache->item_size, sizeof (g_red_zone));
	}

	assert (valid_item (slab, item));

	//
	// Инициализируем память элемента
	//
	if (_cache->ctor)
		_cache->ctor (item);

	// Если slab-блок полностью заполнился
	//
	if (fully_populated (slab))
	{
		//
		// Убираем его из списка частично заполненных slab-блоков кэша, оставляя
		// только в общем списке slab-блоков кэша
		//
		TAILQ_REMOVE (&_cache->partial_populated_slabs, slab, cache_partial_link);

#if HAVE_MADVISE
		//
		// При полном освобождении данной страницы пометить часть памяти
		// после заголовка как неиспользуемую, чтобы система могла более
		// оптимально использовать физическую память
		//
		// Что-либо освобождать имеет смысл только если у нас slab-блок
		// состоит более чем из одной базовой страницы
		//
		slab->do_dontneed = ((SLAB_SIZE/g_pagesize) > 1);
#endif
	}

	_cache->arena->item_used += _cache->item_size + sizeof (g_red_zone);
	slab->used += _cache->item_size + sizeof (g_red_zone);
	slab->items += 1;

	return (void*)item;
}

void*
salloc (size_t _size)
{
	struct slab_cache* cache;
	if (!(cache = cache_for (_size)))
		return NULL;

	return slab_cache_alloc (cache);
}

void
sfree (void* _ptr)
{
	assert (_ptr);

	struct slab* slab = slab_of_ptr (_ptr);
	struct slab_cache* cache = slab->cache;
	struct slab_item* item = _ptr;

	assert (valid_item (slab, item));

	//
	// Чистим память элемента
	//
	if (cache->dtor)
		cache->dtor (_ptr);

	//
	// Если slab-блок был полностью заполнен то переносим его в список
	// частично заполненных
	//
	if (fully_populated (slab))
		TAILQ_INSERT_TAIL (&cache->partial_populated_slabs, slab, cache_partial_link);

	item->next = slab->free;
	ASAN_POISON_MEMORY_REGION (item, slab->cache->item_size);

	cache->arena->item_used -= cache->item_size + sizeof (g_red_zone);
	slab->used -= cache->item_size + sizeof (g_red_zone);
	slab->items -= 1;
	slab->free = item;

	//
	// Если slab-блок полностью освободился
	//
	if (slab->items == 0)
	{
		ASAN_POISON_MEMORY_REGION (slab + 1, SLAB_SIZE - sizeof (*slab));

		//
		// Удалем его из списка частично заполненных и общего списка блоков
		// кэша
		//
		TAILQ_REMOVE (&cache->partial_populated_slabs, slab, cache_partial_link);
		TAILQ_REMOVE (&cache->slabs, slab, cache_link);

		//
		// Переносим его в список свободных slab-блоков арены
		//
		SLIST_INSERT_HEAD (&cache->arena->free_slabs, slab, free_link);
		++cache->arena->free_slabs_cnt;

		//
		// Очищаем заголовок
		//
		slab->cache = NULL;
		slab->used  = 0;
		slab->items = 0;
		slab->free  = 0;
		slab->brk   = NULL;

#if HAVE_MADVISE
		//
		// Частично освобождаем физическую память и элементы таблицы страниц
		// памяти процесса. Защиту (ASAN_POISON) с памяти slab-блока не снимаем,
		// так как она контролирует доступ к виртуальной памяти, а не к физической
		//
		// Нам здесь нужна только гарантия что система не освободит память,
		// в которой распределён заголовок slab-блока, так как в нём находится
		// поле для связи свободных slab-блоков в список. То, что разрушится
		// внутренняя структура блока не важно, так как перед использованием
		// slab-блок будет заново отформатирован
		//
		// Здесь важно, чтобы указанная память была кратна размеру базовой
		// страницы иначе madvise будет давать ошибку. То что реально могут
		// быть использованы большие страницы не существенно и с этим ядро
		// справляется уже само. Тем более что в случае использования THP мы
		// вообще не не знаем физические страницы какого размера использованы.
		// Они вообще могут быть разными для разных участков slab-блока в
		// зависимости от настроек системы и фрагментации физической памяти
		//
		// Более того, даже в случае использования большой страницы ядро может
		// освободить дополнительную физическую память обрезав страницу под
		// заголовок до базовой страницы
		//
		if (slab->do_dontneed)
		{
			slab->do_dontneed = false;

			if (madvise ((void*)slab + g_pagesize, SLAB_SIZE - g_pagesize, MADV_DONTNEED) != 0)
				say_warn ("%s: can't set memory unused hint", __func__);
		}
#endif
	}
}

void
slab_cache_free (struct slab_cache* _cache _unused_, void* _ptr)
{
	assert (_cache);

	sfree (_ptr);
}

#ifdef OCTOPUS
const char*
arena_type (struct arena* _arena)
{
	if (_arena == g_fixed_arena)
		return "fixed";
	if (_arena == g_grow_arena)
		return "grow";
	return "unknown";
}

/**
 * @brief Вывод статистики по заданному кэшу
 */
static void
cache_stat (struct slab_cache* _cache, struct tbuf* _out)
{
	assert (_cache);
	assert (_out);

	int slabs = 0;
	size_t items = 0;
	size_t used = 0;
	size_t free = 0;

	//
	// Для всех slab-блоков в кэше
	//
	struct slab* slab;
	TAILQ_FOREACH (slab, &_cache->slabs, cache_link)
	{
		//
		// Свободная область кэша равна сумме свободных областей slab-блоков
		// в кэше за исключением их заголовков
		//
		free += SLAB_SIZE - sizeof (*slab) - sizeof (g_red_zone) - slab->used;

		//
		// Количество распределённых элементов в кэше равно сумме распределённых
		// элементов во всех slab-блоках
		//
		items += slab->items;

		//
		// Общий размер распределённой памяти в кэше равен сумме распределённой
		// памяти во всех slab-блоках с учётом их заголовков
		//
		used += sizeof (*slab) + sizeof (g_red_zone) + slab->used;

		//
		// Общее число slab-блоков в кэше
		//
		++slabs;
	}

	//
	// Если в кэше нет вообще занятых хотя бы частично slab-блоков и кэш
	// не именован, то статистику по нему не выводим
	//
	if ((slabs == 0) && !_cache->name)
		return;

	tbuf_printf (_out, "    - { name: %s, arena: %s, item_size: %zu, slabs: %i, items: %zu, "
					"bytes_used: %zu, bytes_free: %zu }" CRLF,
					_cache->name ?: "series", arena_type (_cache->arena), _cache->item_size,
					slabs, items, used, free);
}

void
slab_stat (struct tbuf* _out)
{
	assert (_out);

	tbuf_printf (_out, "slab statistics:" CRLF);

	//
	// Выводим статистику по аренам
	//
	tbuf_printf (_out, "  arenas:" CRLF);
	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (g_arena[i].inited)
		{
			double used = 0.0;
			if (g_arena[i].size > 0)
				used = 100.0*g_arena[i].used/g_arena[i].size;

			tbuf_printf (_out, "    - { type: %s, used: %.2f, size: %zu, free_slabs: %i }" CRLF,
					arena_type (&g_arena[i]), used, g_arena[i].size, g_arena[i].free_slabs_cnt);
		}
	}

	//
	// Выводим статистику по серии кэшей
	//
	tbuf_printf (_out, "  caches:" CRLF);
	for (uint32_t i = 0; i < g_slab_cache_series_count; ++i)
		cache_stat (&g_slab_cache_series[i], _out);

	//
	// Выводим в буфер статистику по всем именованным кэшам
	//
	struct slab_cache* cache;
	SLIST_FOREACH (cache, &g_slab_named_caches, link)
		cache_stat (cache, _out);

	//
	// Суммарные данные
	//
	size_t used       = 0;
	size_t total      = 0;
	size_t size       = 0;
	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (g_arena[i].inited)
		{
			used       += g_arena[i].used - g_arena[i].free_slabs_cnt*SLAB_SIZE;
			total      += g_arena[i].item_used;
			size       += g_arena[i].size;
		}
	}
	tbuf_printf (_out, "  items_used: %.2f" CRLF, (double)total/size*100.0);
	tbuf_printf (_out, "  arena_used: %.2f" CRLF, (double)used/size*100.0);
	tbuf_printf (_out, "  slab_size: %zu" CRLF, SLAB_SIZE);
	tbuf_printf (_out, "  page_size: %zu" CRLF, g_pagesize);
	tbuf_printf (_out, "  redz_size: %zu" CRLF, sizeof (g_red_zone));
	tbuf_printf (_out, "  smax_size: %zu" CRLF, MAX_SLAB_ITEM);
}

static inline int
stradd (char* _d, char const* _s)
{
	return strlen (strcpy (_d, _s));
}

void
slab_stat_report (void (*_report)(char const* _name, int _len, double _value))
{
	assert (_report);

	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (g_arena[i].size == 0)
			continue;

		double used = 0.0;
		char buf[64];

		int len;
		if (&g_arena[i] == g_fixed_arena)
			len = stradd (buf, "fixed.");
		else if (&g_arena[i] == g_grow_arena)
			len = stradd (buf, "grow.");
		else
			len = sprintf (buf, "unknown%i.", i);

		int slen;
		slen = stradd (buf + len, "size");
		_report (buf, len + slen, (double)g_arena[i].size);
		slen = stradd (buf + len, "sys_used");
		_report (buf, len + slen, (double)g_arena[i].used/g_arena[i].size*100.0);
		slen = stradd (buf + len, "arena_used");
		used = g_arena[i].used - g_arena[i].free_slabs_cnt*SLAB_SIZE;
		_report (buf, len + slen, (double)used/g_arena[i].size*100.0);
		slen = stradd (buf + len, "item_used");
		used = g_arena[i].item_used;
		_report (buf, len + slen, (double)used/g_arena[i].size*100.0);
	}
}

register_source ()
#endif

void
slab_cache_stat (struct slab_cache* _cache, uint64_t* _bytes_used, uint64_t* _items)
{
	assert (_cache);
	assert (_bytes_used);
	assert (_items);

	*_bytes_used = *_items = 0;

	struct slab* slab;
	TAILQ_FOREACH (slab, &_cache->slabs, cache_link)
	{
		*_bytes_used += slab->used;
		*_items      += slab->items;
	}
}

void
slab_total_stat (uint64_t* _bytes_used, uint64_t* _items)
{
	assert (_bytes_used);
	assert (_items);

	*_bytes_used = *_items = 0;

	struct slab* slab;
	for (uint32_t i = 0; i < nelem (g_arena); ++i)
	{
		SLIST_FOREACH (slab, &g_arena[i].slabs, link)
		{
			*_bytes_used += slab->used;
			*_items      += slab->items;
		}
	}
}
