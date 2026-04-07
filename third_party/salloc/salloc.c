/**
 * @file
 * @brief Реализация подсистемы управления памятью для хранения постоянных
 *        данных
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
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

#ifdef OCTOPUS
#include <util.h>
#include <vbuf.h>
#include <say.h>
#include <stat.h>
#endif

#include <salloc.h>

#ifndef MAX
#define MAX(a,b) (((a)>(b))?(a):(b))
#endif

#ifndef nelem
#define nelem(_x) (sizeof (_x)/sizeof ((_x)[0]))
#endif

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif

/**
 * @brief Начало области адресов для slab-блоков
 *
 * Оставляем для salloc самую большую область вверху виртуального адресного
 * пространства
 */
#if SIZEOF_VOID_P == 8
#define SALLOC_MMAP_HINT_ADDR ((void*)((uintptr_t)0x100000000ULL))
#else
#define SALLOC_MMAP_HINT_ADDR (NULL)
#endif

#if defined(__SANITIZE_ADDRESS__) || defined(SALLOC_DEBUG)
static uint8_t g_red_zone[8] = {0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa, 0xfa};
#else
static uint8_t g_red_zone[0] = {};
#endif
\
#ifndef OCTOPUS
#define panic(...) abort()
#define panic_syserror(...) abort()
#define say_syserror(...) (void)0;
#define say_info(...) (void)0;
#endif

//
// По умолчанию SLAB_SIZE равен 4Мб
//
#ifndef SALLOC_PAGE_SIZE
#define SALLOC_PAGE_SIZE ((size_t)1 << 22)
#endif

/**
 * @brief Размер страницы памяти системы
 *
 * Здесь имеется в виду базовый размер страницы, а не HUGEPAGE.
 */
static size_t g_pagesize = 0;

/**
 * @brief Текущее значение подсказки для mmap
 *
 * Стараемся сделать так, чтобы mmap сразу выделял память под следующие
 * slab-блоки выровненной по SLAB_SIZE. Если получится, то используем всю
 * выделенную память, если нет, то выроняем сами вернув часть памяти
 * обратно системе.
 */
static void* g_mmap_hint_address = 0x0;

/**
 * @brief Код ошибки распределения памяти
 */
int salloc_error;

/**
 * @brief Для котроля все slab-блоки помечаются специальным числом
 *
 * Оно же служит red-зоной для контроля заползания в заголовок.
 */
static const uint64_t SALLOC_SLAB_MAGIC = 0xafafafafafafafaf;

/**
 * @brief Максимальный размер блока памяти, который может быть распределён
 *        в подсистеме такой чтобы в одном slab-блоке можно было разместить
 *        четыре таких блока памяти
 */
#define MAX_SLAB_ITEM ((SALLOC_PAGE_SIZE - sizeof (struct salloc_slab) - sizeof (g_red_zone))/4 - sizeof (g_red_zone))

/**
 * @brief Связывание свободных блоков памяти в slab-блоке в список
 */
struct salloc_slab_item
{
	struct salloc_slab_item* next;
};

/**
 * @brief Заголовок slab-блока
 */
struct salloc_slab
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
	struct salloc_slab_item* free;

	/**
	 * @brief Кэш, к которому привязан данный slab-блок
	 *
	 * Для свободных блоков памяти, которые привязаны к арене всегда NULL.
	 */
	struct salloc_cache* cache;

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
	SLIST_ENTRY(salloc_slab) link;

	/**
	 * @brief Поле для связывание полностью свободных slab-блоков в общий
	 *        список, доступный для всех кэшей
	 */
	SLIST_ENTRY(salloc_slab) free_link;

	/**
	 * @brief Поле для связывания slab-блоков в список частично занятых
	 *        блоков кэша
	 */
	TAILQ_ENTRY(salloc_slab) cache_partial_link;

	/**
	 * @brief Поле для связывания slab-блоков в полный список блоков кэша
	 */
	TAILQ_ENTRY(salloc_slab) cache_link;
};

typedef SLIST_HEAD(salloc_slab_slist, salloc_slab) salloc_slab_slist;
typedef SLIST_HEAD(salloc_slab_cache_slist, salloc_cache) salloc_slab_cache_slist;

/**
 * @brief Арена для распределения памяти
 */
struct salloc_arena
{
	/**
	 * @brief Арена активна и может быть использована для распределения
	 *        памяти
	 */
	bool inited;

	/**
	 * @brief Использовать большие страницы для данной арены
	 */
	bool hugepage;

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
	struct salloc_slab_slist slabs;

	/**
	 * @brief Список полностью свободных slab-блоков арены
	 */
	struct salloc_slab_slist free_slabs;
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
static struct salloc_cache g_slab_cache_series[256];

/**
 * @brief Массив указателей для быстрого поиска подходящего кэша
 */
static struct salloc_cache* g_slab_cache_seriesp[nelem (g_slab_cache_series)] = {NULL};

/**
 * @brief Общее число серии кэшей
 */
static uint32_t g_slab_cache_series_count = 0;

/**
 * @brief Глобальный список всех именованных кэшей во всех аренах
 */
static struct salloc_slab_cache_slist g_slab_named_caches = SLIST_HEAD_INITIALIZER (&g_slab_named_caches);

/**
 * @brief Резервируем память под арены
 */
static struct salloc_arena g_arena[2];

/**
 * @brief Арена фиксированного размера
 */
static struct salloc_arena* g_fixed_arena = &g_arena[0];

/**
 * @brief Арена динамического размера
 */
static struct salloc_arena* g_grow_arena = &g_arena[1];

/**
 * @brief Вычислить адрес slab-блока в котором распределён заданный
 *        элемент
 *
 * Данная магия основана на том, что у нас всегда память под элементы
 * распределяется внутри slab-блока, который выровнен по его размеру и
 * имеет определённый размер. Без этого данная функция работать не будет.
 */
static struct salloc_slab*
salloc_slab_of (const void* _ptr)
{
	assert (_ptr);

	const struct salloc_slab* slab = SALLOC_ALIGN_LO (_ptr, SALLOC_PAGE_SIZE);
	ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
	assert (slab->magic == SALLOC_SLAB_MAGIC);
	ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

	return (void*)slab;
}

/**
 * @brief Кэш, в котором расположен заданный адрес
 */
struct salloc_cache*
salloc_cache_of (const void* _ptr)
{
	return salloc_slab_of (_ptr)->cache;
}

/**
 * @brief Размер памяти по заданному адресу, которую можно использовать
 */
size_t
salloc_usable_size (const void* _ptr)
{
	return salloc_cache_of (_ptr)->item_size;
}

size_t
salloc_cache_init (struct salloc_cache* _cache, size_t _item_size, enum salloc_arena_type _type, const char* _name)
{
	assert (_cache);
	assert (_item_size <= MAX_SLAB_ITEM);

	//
	// Кэш должен быть либо именован и находиться вне серии кэшей либо
	// неименован и быть следующим свободным в серии кэшей
	//
	assert ((_name && (((_cache + 1) <= g_slab_cache_series) || ((_cache - g_slab_cache_series) >= nelem (g_slab_cache_series)))) ||
			(!_name && (_cache == (g_slab_cache_series + g_slab_cache_series_count))));

	//
	// Выравниваем заданый размер
	//
	_cache->item_size = SALLOC_ALIGN_UP (_item_size, SALLOC_ALIGN);
	if (_cache->item_size < sizeof (struct salloc_slab_item))
		_cache->item_size = sizeof (struct salloc_slab_item);

	_cache->name = _name;
	_cache->ctor = _cache->dtor = NULL;

	switch (_type)
	{
		case SALLOC_ARENA_FIXED:
			assert (g_fixed_arena->brk);
			_cache->arena = g_fixed_arena;
			break;

		case SALLOC_ARENA_GROW:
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

	return _cache->item_size;
}

/**
 * @brief Инициализация серии кэшей в заданной арене
 */
static void
salloc_cache_series_init (enum salloc_arena_type _arena_type, size_t _minimal, double _factor)
{
	assert (g_slab_cache_series_count == 0);

	size_t size = SALLOC_ALIGN_UP (_minimal, SALLOC_ALIGN);
	while ((g_slab_cache_series_count < (nelem (g_slab_cache_series) - 1)) && (size < MAX_SLAB_ITEM))
	{
		//
		// Кэши в серии никогда не имеют имени
		//
		size = salloc_cache_init (&g_slab_cache_series[g_slab_cache_series_count], size, _arena_type, NULL);
		g_slab_cache_seriesp[g_slab_cache_series_count] = &g_slab_cache_series[g_slab_cache_series_count];
		++g_slab_cache_series_count;

		//
		// Размер элементов следующего кэша в серии
		//
		size = SALLOC_ALIGN_UP ((size_t)(size*_factor), SALLOC_ALIGN);
		size = MAX (size, SALLOC_ALIGN_UP (size + SALLOC_ALIGN, SALLOC_ALIGN));
	}

	//
	// Всегда замыкаем серию кэшей кэшем для элементов с максимально возможным
	// размером
	//
	salloc_cache_init (&g_slab_cache_series[g_slab_cache_series_count], MAX_SLAB_ITEM, _arena_type, NULL);
	g_slab_cache_seriesp[g_slab_cache_series_count] = &g_slab_cache_series[g_slab_cache_series_count];
	++g_slab_cache_series_count;
}

/**
 * @brief Тип арены
 */
static const char*
salloc_arena_type (struct salloc_arena* _arena)
{
	if (_arena == g_fixed_arena)
		return "fixed";
	if (_arena == g_grow_arena)
		return "grow";
	return "unknown";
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
salloc_arena_add_mmap (struct salloc_arena* _arena, size_t _size)
{
	assert (_arena);
	assert (_arena->inited);
	assert ((_size%SALLOC_PAGE_SIZE) == 0);

	//
	// Распределяем память с запасом под возможное выравнивание по границе
	// SALLOC_PAGE_SIZE
	//
	void* ptr = mmap (g_mmap_hint_address, _size + SALLOC_PAGE_SIZE, PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_ANONYMOUS, -1, 0);
	if (ptr == MAP_FAILED)
	{
		say_syserror ("%s: mmap failed", __func__);
		return false;
	}

	//
	// Если выделенное нам адресное пространство уже выровнено так как
	// нужно, то его полностью и используем ничего не возвращая системе
	//
	if (SALLOC_ALIGN_LO (ptr, SALLOC_PAGE_SIZE) == ptr)
	{
		//
		// Корректируем размер выделенной памяти
		//
		_size += SALLOC_PAGE_SIZE;
	}
	//
	// Иначе выделенная нам память не выровнена по SALLOC_PAGE_SIZE и мы
	// вовращаем системе кусок памяти из начала до границы, выровненной
	// по SALLOC_PAGE_SIZE и кусок памяти в конце, после полного блока
	// размером SALLOC_PAGE_SIZE. В итоге получаем одну кусок памяти
	// размером SALLOC_PAGE_SIZE, выровненный по SALLOC_PAGE_SIZE
	//
	else
	{
		//
		// Вычисляем ближайший к началу выделенного блока адрес внутри выделенного
		// пространства выровненный по SLAB_SIZE и больший ptr
		//
		void* aptr = SALLOC_ALIGN_UP (ptr, SALLOC_PAGE_SIZE);
		//
		// Вычисляем размер памяти от начала выделенного пространства до начала
		// выровненного
		//
		size_t pad_begin = aptr - ptr;
		//
		// Вычисляем размер памяти после выровненного пространства размера _size
		// и до конца выделенного пространства
		//
		size_t pad_end = SALLOC_PAGE_SIZE - pad_begin;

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
	}

	//
	// Корректируем подсказку. Адрес выровнен по SALLOC_PAGE_SIZE и если
	// никто не вмешается, то следующее распределение будет тоже выровнено
	// по SALLOC_PAGE_SIZE
	//
	g_mmap_hint_address = ptr + _size;

	//
	// Задаём новую область распределения страниц памяти аллокатора
	//
	_arena->base = ptr;
	_arena->brk  = ptr;

	//
	// Увеличиваем общий размер арены
	//
	_arena->size += _size;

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
	// Для того, чтобы grow арена так же могла эффективно работать с HUGEPAGE
	// желательно, чтобы размер страницы salloc (SALLOC_PAGE_SIZE) был не меньше
	// чем размер страницы в системе (Hugepagesize).
	//
	// Чтобы посмотреть текущее количество выделенных HUGEPAGE в системе
	// и их размер можно использовать команду: grep Huge /proc/meminfo
	//
	// Для оценки эффективности работы HUGEPAGE можно использовать команду:
	// perf stat -p <pid of octopus> -e 'faults,dTLB-loads,dTLB-load-misses,cache-misses,cache-references'
	//
	if (_arena->hugepage)
	{
#if HAVE_MADV_HUGEPAGE
		if (madvise (ptr, _size, MADV_HUGEPAGE) != 0)
			say_syswarn ("%s: can't enable hugepage support for %s arena pages, "
							"disable slab_arena_hugepage", __func__,
							salloc_arena_type (_arena));
#else
		say_error ("%s: MADV_HUGEPAGE is not supported on this system, disable "
					"slab_arena_hugepage", __func__);
#endif
	}
#endif

	return true;
}

/**
 * @brief Начальная инициализация арены
 */
static bool
salloc_arena_init (struct salloc_arena* _arena, size_t _size, bool _hugepage)
{
	assert (_arena);
	assert (!_arena->inited);

	_arena->inited   = true;
	_arena->hugepage = _hugepage;
	if ((_size > 0) && !salloc_arena_add_mmap (_arena, _size))
	{
		_arena->inited   = false;
		_arena->hugepage = false;
		return false;
	}

	SLIST_INIT (&_arena->slabs);
	SLIST_INIT (&_arena->free_slabs);
	return true;
}

/**
 * @brief Распределить новый slab-блок в заданной арене
 */
static void*
salloc_arena_alloc (struct salloc_arena* _arena)
{
	assert (_arena);
	assert (_arena->inited);

	//
	// Если в заданной арене больше нет свободной памяти
	//
	if ((_arena->size - _arena->used) < SALLOC_PAGE_SIZE)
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
		if (!salloc_arena_add_mmap (_arena, SALLOC_PAGE_SIZE))
			panic ("%s: can't enlarge grow_arena", __func__);
	}

	//
	// Адрес нового slab-блока
	//
	void* ptr = _arena->brk;
	//
	// Корректируем начало свободной области арены
	//
	_arena->brk += SALLOC_PAGE_SIZE;
	//
	// Корректируем размер занятой области арены
	//
	_arena->used += SALLOC_PAGE_SIZE;

	//
	// Возвращаем указатель на новый slab-блок
	//
	return ptr;
}

void
salloc_init (size_t _fxsize, size_t _minimal, double _factor, bool _hugepage)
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
	if (SALLOC_ALIGN_LO (sizeof (struct salloc_slab), SALLOC_ALIGN) != sizeof (struct salloc_slab))
		panic ("%s: SLAB header size:%zu is not aligned to %d byte", __func__,
			   sizeof (struct salloc_slab), SALLOC_ALIGN);
	if (sizeof (struct salloc_slab) > g_pagesize)
		panic ("%s: SLAB header size:%zu doesn't fit into pagesize:%zu", __func__,
			   sizeof (struct salloc_slab), g_pagesize);
	if ((SALLOC_PAGE_SIZE < g_pagesize) || ((SALLOC_PAGE_SIZE%g_pagesize) != 0))
		panic ("%s: can't run with SALLOC_PAGE_SIZE:%zu and pagesize:%zu", __func__,
			   SALLOC_PAGE_SIZE, g_pagesize);

	//
	// Выставляем начальный адрес для распределения страниц
	//
	g_mmap_hint_address = SALLOC_MMAP_HINT_ADDR;

	//
	// Сбрасываем арены в начальное состояние
	//
	memset (g_arena, 0, sizeof (g_arena));

	//
	// Если задан размер арены фиксированного размера
	//
	if (_fxsize > 0)
	{
		//
		// Округляем заданный размер до кратного размеру slab-блока в
		// большую сторону
		//
		_fxsize = SALLOC_ALIGN_UP (_fxsize, SALLOC_PAGE_SIZE);
		//
		// Минимально возможный размер фиксированной памяти не менее двух
		// размеров slab-блока
		//
		if (_fxsize < 2*SALLOC_PAGE_SIZE)
			_fxsize = 2*SALLOC_PAGE_SIZE;

		//
		// Инициализируем арену фиксированного размера
		//
		if (!salloc_arena_init (g_fixed_arena, _fxsize, _hugepage))
			panic_syserror ("%s: can't initialize fixed_arena", __func__);
	}

	//
	// Инициализируем арену динамического размера
	//
	if (!salloc_arena_init (g_grow_arena, 0, _hugepage))
		panic_syserror ("%s: can't initialize grow arena", __func__);

	//
	// Привязываем серию кэшей для распределения объектов произвольного
	// размера к фиксированной или динамической арене
	//
	salloc_cache_series_init (g_fixed_arena->inited ? SALLOC_ARENA_FIXED : SALLOC_ARENA_GROW,
								MAX (sizeof (void*), _minimal), _factor);

	//
	// Сообщаем о конфигурации
	//
	// О конфигурации только с grow ареной не сообщаем, так как это
	// не очень хорошо совместимо с режимом запуска octopus как
	// утилиты для чтения журнала или конфигурации, так как в
	// этих режимах fixed арена не конфигурируется
	//
	if (g_fixed_arena->inited)
		say_info ("slab allocator configured with fixed arena:%.1fGB",
				  (double)g_fixed_arena->size/(1024.0*1024.0*1024.0));
}

void
salloc_destroy (void)
{
	struct salloc_slab* slab;
	struct salloc_slab* next_slab;
	struct salloc_cache*cache;
	struct salloc_cache* tmp;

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
		SLIST_REMOVE (&g_grow_arena->slabs, slab, salloc_slab, link);
		munmap (slab, SALLOC_PAGE_SIZE);
	}
	memset (g_grow_arena, 0, sizeof (*g_grow_arena));

	//
	// slab-блоки серии кэшей очищаются вместе с аренами, поэтому здесь
	// просто помечаем сами кэши
	//
	memset (g_slab_cache_series, 'a', sizeof (g_slab_cache_series));
	memset (g_slab_cache_seriesp, 0, sizeof (g_slab_cache_seriesp));
	g_slab_cache_series_count = 0;
	//
	// ... и неименованные тоже
	//
	SLIST_FOREACH_SAFE (cache, &g_slab_named_caches, link, tmp)
		memset (cache, 'a', sizeof (*cache));
	SLIST_INIT (&g_slab_named_caches);

	//
	// Сбрасываем адрес подсказки для mmap
	//
	g_mmap_hint_address = 0x0;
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
salloc_slab_format (struct salloc_cache* _cache, struct salloc_slab* _slab)
{
	assert (_cache);
	assert (_slab);

	ASAN_UNPOISON_MEMORY_REGION (_slab, sizeof (_slab->magic));
	_slab->magic = SALLOC_SLAB_MAGIC;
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
	ASAN_POISON_MEMORY_REGION (_slab->brk, SALLOC_PAGE_SIZE - sizeof (*_slab));

	TAILQ_INSERT_HEAD (&_cache->slabs, _slab, cache_link);
	TAILQ_INSERT_HEAD (&_cache->partial_populated_slabs, _slab, cache_partial_link);
}

/**
 * @brief Является ли заданный slab-блок полностью заполненным
 */
static inline bool
salloc_slab_fully_populated (const struct salloc_slab* _slab)
{
	assert (_slab);

	return !_slab->free && ((_slab->brk + _slab->cache->item_size + sizeof (g_red_zone)) >= ((void*)_slab + SALLOC_PAGE_SIZE));
}

void
salloc_validate (void)
{
	for (uint32_t i = 0; i < nelem (g_arena); ++i)
	{
		if (!g_arena[i].inited)
			continue;

		int free_slabs_cnt  = 0;
		int free_slabs_cnt2 = 0;
		struct salloc_slab* slab;

		//
		// Проверяем все slab-блоки арены. В этом списке находятся и занятые
		// и свободные slab-блоки арены
		//
		SLIST_FOREACH (slab, &g_arena[i].slabs, link)
		{
			//
			// Проверяем выровненность slab-блоков
			//
			if (SALLOC_ALIGN_LO (slab, SALLOC_PAGE_SIZE) != slab)
				panic ("%s: slab:%p is NOT aligned by SLAB_SIZE:%zu", __func__,
					   slab, SALLOC_PAGE_SIZE);

			//
			// Проверяем подпись slab-блока, она валидна для любых блоков
			// и занятых и свободных
			//
			ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
			if (slab->magic != SALLOC_SLAB_MAGIC)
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
					(slab->brk > ((void*)slab + SALLOC_PAGE_SIZE)))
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
				for (struct salloc_slab_item* p = slab->free; p;)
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
			if (slab->magic != SALLOC_SLAB_MAGIC)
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
static struct salloc_cache*
salloc_cache_for (size_t _size)
{
	size_t i = salloc_cache_lowerbound (g_slab_cache_seriesp, g_slab_cache_series_count, _size);
	if (i < g_slab_cache_series_count)
		return g_slab_cache_seriesp[i];

	salloc_error = ESALLOC_NOCACHE;
	return NULL;
}

/**
 * @brief Получить slab-блок для распределения элементов в заданном кэше
 */
static struct salloc_slab*
salloc_slab_for (struct salloc_cache* _cache)
{
	assert (_cache);

	//
	// Сначало проверяем список частично заполненных slab-блоков для данного
	// кэша (начинаем с последнего чтобы активнее использовать память одного
	// и того же slab-блока)
	//
	struct salloc_slab* slab = TAILQ_LAST (&_cache->partial_populated_slabs, salloc_slab_list);
	if (slab)
	{
		ASAN_UNPOISON_MEMORY_REGION (slab, sizeof (slab->magic));
		assert (slab->magic == SALLOC_SLAB_MAGIC);
		ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

		assert (slab->cache == _cache);
		assert (slab->used <= (SALLOC_PAGE_SIZE - sizeof (*slab) - _cache->item_size - sizeof (g_red_zone)));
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
		assert (slab->magic == SALLOC_SLAB_MAGIC);
		ASAN_POISON_MEMORY_REGION (slab, sizeof (slab->magic));

		SLIST_REMOVE_HEAD (&_cache->arena->free_slabs, free_link);
		--_cache->arena->free_slabs_cnt;

		salloc_slab_format (_cache, slab);
		return slab;
	}

	//
	// Если и у арены нет свободных блоков, то пытаемся распределить новый
	// slab-блок в заданной арене
	//
	if ((slab = salloc_arena_alloc (_cache->arena)))
	{
		SLIST_INSERT_HEAD (&_cache->arena->slabs, slab, link);
		_cache->arena->item_used += sizeof (struct salloc_slab);

		salloc_slab_format (_cache, slab);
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
salloc_item_valid (struct salloc_slab* _slab, void* _item)
{
	assert (_slab);
	assert (_slab->cache);
	assert (_item);

	if ((_item < ((void*)(_slab + 1) + sizeof (g_red_zone))) ||
			((_item + _slab->cache->item_size + sizeof (g_red_zone)) > _slab->brk))
		return false;

	return (memcmp (_item + _slab->cache->item_size, g_red_zone, sizeof (g_red_zone)) == 0);
}
#endif

void*
salloc_cache_alloc (struct salloc_cache* _cache)
{
	assert (_cache);
	assert (_cache->arena);

	struct salloc_slab* slab;
	if (!(slab = salloc_slab_for (_cache)))
		return NULL;

	//
	// Если в slab-блоке есть свободные блоки, то используем первый из них
	//
	struct salloc_slab_item* item = NULL;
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

	assert (salloc_item_valid (slab, item));

	//
	// Инициализируем память элемента
	//
	if (_cache->ctor)
		_cache->ctor (item);

	// Если slab-блок полностью заполнился
	//
	if (salloc_slab_fully_populated (slab))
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
		slab->do_dontneed = ((SALLOC_PAGE_SIZE/g_pagesize) > 1);
#endif
	}

	_cache->arena->item_used += _cache->item_size + sizeof (g_red_zone);
	slab->used += _cache->item_size + sizeof (g_red_zone);
	slab->items += 1;

	return (void*)item;
}

void
salloc_cache_free (struct salloc_cache* _cache _unused_, void* _ptr)
{
	assert (_cache);
	assert (_ptr);
	assert (salloc_cache_of (_ptr) == _cache);

	sfree (_ptr);
}

void*
salloc (size_t _size)
{
	struct salloc_cache* cache;
	if (!(cache = salloc_cache_for (_size)))
		return NULL;

	//
	// Пользователю разрешено использовать всю память в пределах item_size,
	// даже если он изначально запросил меньше. Сколько можно использовать
	// можно узнать через salloc_usable_size. Это удобно для оптимизации
	// realloc
	//
	return salloc_cache_alloc (cache);
}

void
sfree (void* _ptr)
{
	assert (_ptr);

	struct salloc_slab* slab = salloc_slab_of (_ptr);
	struct salloc_cache* cache = slab->cache;
	struct salloc_slab_item* item = _ptr;

	assert (salloc_item_valid (slab, item));

	//
	// Чистим память элемента
	//
	if (cache->dtor)
		cache->dtor (_ptr);

	//
	// Если slab-блок был полностью заполнен то переносим его в список
	// частично заполненных
	//
	if (salloc_slab_fully_populated (slab))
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
		ASAN_POISON_MEMORY_REGION (slab + 1, SALLOC_PAGE_SIZE - sizeof (*slab));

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

			if (madvise ((void*)slab + g_pagesize, SALLOC_PAGE_SIZE - g_pagesize, MADV_DONTNEED) != 0)
				say_warn ("%s: can't set memory unused hint", __func__);
		}
#endif
	}
}

void
salloc_cache_total (struct salloc_cache* _cache, size_t* _bytes_used, size_t* _items)
{
	assert (_cache);
	assert (_bytes_used);
	assert (_items);

	*_bytes_used = *_items = 0;

	struct salloc_slab* slab;
	TAILQ_FOREACH (slab, &_cache->slabs, cache_link)
	{
		*_bytes_used += slab->used;
		*_items      += slab->items;
	}
}

void
salloc_total (size_t *_arena, size_t* _bytes_used, size_t* _items)
{
	assert (_arena);
	assert (_bytes_used);
	assert (_items);

	*_arena = *_bytes_used = *_items = 0;
	for (uint32_t i = 0; i < nelem (g_arena); ++i)
	{
		if (g_arena[i].inited)
		{
			*_arena += g_arena[i].size;

			struct salloc_slab* slab;
			SLIST_FOREACH (slab, &g_arena[i].slabs, link)
			{
				*_bytes_used += slab->used;
				*_items      += slab->items;
			}
		}
	}
}

#ifdef OCTOPUS
/**
 * @brief Вывод статистики по заданному кэшу
 */
static void
salloc_cache_info (struct salloc_cache* _cache, struct vbuf* _out)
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
	struct salloc_slab* slab;
	TAILQ_FOREACH (slab, &_cache->slabs, cache_link)
	{
		//
		// Свободная область кэша равна сумме свободных областей slab-блоков
		// в кэше за исключением их заголовков
		//
		free += SALLOC_PAGE_SIZE - sizeof (*slab) - sizeof (g_red_zone) - slab->used;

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

	vbuf_printf (_out, "    - { name: %s, arena: %s, item_size: %zu, slabs: %i, items: %zu, "
					"bytes_used: %zu, bytes_free: %zu }" CRLF,
					_cache->name ?: "series", salloc_arena_type (_cache->arena), _cache->item_size,
					slabs, items, used, free);
}

void
salloc_info (struct vbuf* _out)
{
	assert (_out);

	vbuf_printf (_out, "salloc:" CRLF);
	//
	// Суммарные данные
	//
	{
		size_t arena      = 0;
		size_t arena_used = 0;
		size_t item_used  = 0;
		for (int i = 0; i < nelem (g_arena); ++i)
		{
			if (g_arena[i].inited)
			{
				arena      += g_arena[i].size;
				arena_used += g_arena[i].used - (size_t)g_arena[i].free_slabs_cnt*SALLOC_PAGE_SIZE;
				item_used  += g_arena[i].item_used;
			}
		}
		vbuf_printf (_out, "  arena: %zu" CRLF, arena);
		if (arena > 0)
		{
			vbuf_printf (_out, "  arena_used: %.2f"CRLF, 100.0*(double)arena_used/arena);
			vbuf_printf (_out, "  item_used: %.2f" CRLF, 100.0*(double)item_used/arena);
		}
		else
		{
			vbuf_printf (_out, "  arena_used: %.2f"CRLF, 0.0);
			vbuf_printf (_out, "  item_used: %.2f" CRLF, 0.0);
		}
		vbuf_printf (_out, "  slab_size: %zu"CRLF, SALLOC_PAGE_SIZE);
		vbuf_printf (_out, "  smax_size: %zu"CRLF, MAX_SLAB_ITEM);
		vbuf_printf (_out, "  page_size: %zu"CRLF, g_pagesize);
		vbuf_printf (_out, "  head_size: %zu"CRLF, sizeof (struct salloc_slab));
		vbuf_printf (_out, "  redz_size: %zu"CRLF, sizeof (g_red_zone));
		vbuf_printf (_out, "  align: %d"     CRLF, SALLOC_ALIGN);
	}

	//
	// Выводим статистику по аренам
	//
	vbuf_printf (_out, "  arenas:" CRLF);
	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (g_arena[i].inited)
		{
			double arena_used = 0.0;
			double items_used = 0.0;
			if (g_arena[i].size > 0)
			{
				arena_used = 100.0*((double)(g_arena[i].used - (size_t)g_arena[i].free_slabs_cnt*SALLOC_PAGE_SIZE))/g_arena[i].size;
				items_used = 100.0*((double)g_arena[i].item_used)/g_arena[i].size;
			}

			vbuf_printf (_out, "    - { type: %s, size: %zu, free_slabs: %i, arena_used: %.2f, items_used: %.2f }" CRLF,
				salloc_arena_type (&g_arena[i]), g_arena[i].size, g_arena[i].free_slabs_cnt, arena_used, items_used);
		}
	}

	//
	// Выводим статистику по серии кэшей
	//
	vbuf_printf (_out, "  caches:" CRLF);
	for (uint32_t i = 0; i < g_slab_cache_series_count; ++i)
		salloc_cache_info (g_slab_cache_seriesp[i], _out);

	//
	// Выводим в буфер статистику по всем именованным кэшам
	//
	struct salloc_cache* cache;
	SLIST_FOREACH (cache, &g_slab_named_caches, link)
		salloc_cache_info (cache, _out);
}

static inline int
stradd (char* _d, char const* _s)
{
	return strlen (strcpy (_d, _s));
}

void
salloc_report (int _base, void* _data _unused_)
{
	assert (_base >= 0);

	size_t size       = 0;
	size_t arena_used = 0;
	size_t item_used  = 0;
	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (!g_arena[i].inited)
			continue;

		size       += g_arena[i].size;
		arena_used += g_arena[i].used;
		item_used  += g_arena[i].item_used;

		int  nlen = 0;
		char name[64];
		if (&g_arena[i] == g_fixed_arena)
			nlen = snprintf (name, sizeof (name) - 1, "%s", "salloc.fixed.");
		else if (&g_arena[i] == g_grow_arena)
			nlen = snprintf (name, sizeof (name) - 1, "%s", "salloc.grow.");
		else
			nlen = snprintf (name, sizeof (name) - 1, "salloc.unknown%i.", i);

		int slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "size");
		stat_gauge_named (_base, name, nlen + slen, (double)g_arena[i].size);

		if (g_arena[i].size > 0)
		{
			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "sys_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)g_arena[i].used/g_arena[i].size);

			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "arena_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)(g_arena[i].used - g_arena[i].free_slabs_cnt*SALLOC_PAGE_SIZE)/g_arena[i].size);

			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "item_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)g_arena[i].item_used/g_arena[i].size);
		}
	}

	stat_gauge_named (_base, "salloc.size"      , 11, size);
	stat_gauge_named (_base, "salloc.arena_used", 17, 100.0*(double)arena_used/size);
	stat_gauge_named (_base, "salloc.item_used" , 16, 100.0*(double)item_used/size);
}

void
salloc_report_v0 (int _base, void* _data _unused_)
{
	assert (_base >= 0);

	for (int i = 0; i < nelem (g_arena); ++i)
	{
		if (!g_arena[i].inited)
			continue;

		int  nlen = 0;
		char name[64];
		if (&g_arena[i] == g_fixed_arena)
			nlen = snprintf (name, sizeof (name) - 1, "%s", "fixed.");
		else if (&g_arena[i] == g_grow_arena)
			nlen = snprintf (name, sizeof (name) - 1, "%s", "grow.");
		else
			nlen = snprintf (name, sizeof (name) - 1, "unknown%i.", i);

		int slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "size");
		stat_gauge_named (_base, name, nlen + slen, (double)g_arena[i].size);

		if (g_arena[i].size > 0)
		{
			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "sys_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)g_arena[i].used/g_arena[i].size);

			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "arena_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)(g_arena[i].used - g_arena[i].free_slabs_cnt*SALLOC_PAGE_SIZE)/g_arena[i].size);

			slen = snprintf (name + nlen, sizeof (name) - nlen - 1, "%s", "item_used");
			stat_gauge_named (_base, name, nlen + slen, 100.0*(double)g_arena[i].item_used/g_arena[i].size);
		}
	}
}

register_source ()
#endif
