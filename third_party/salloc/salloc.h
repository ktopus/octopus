/**
 * @file
 * @brief Реализация подсистемы управления памятью для хранения постоянных
 *        данных
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __SALLOC_H
#define __SALLOC_H

#ifdef OCTOPUS
#include <util.h>
#include <vbuf.h>
#endif

#include <stddef.h>
#include <stdint.h>
#include <assert.h>

#if HAVE_THIRD_PARTY_QUEUE_H
# include <third_party/queue.h>
#else
# include "queue.h"
#endif

//
// Выравнивание размеров
//
// FIXME: Используем выравнивание не менее чем по 8 байт, иначе программа
//        падает в недрах LUAJIT. Похоже он генерирует инструкции, которые
//        работают только с выровненными данными. Пробовал запустить только
//        в режиме интерпретации. В этом случае работает выравнивание начиная
//        от 4-х байт
//
// ВНИМАНИЕ!!! Это же выравнивание должны использовать индексы twltree и nihree,
//             чтобы они могли находить кэши для своих страниц (см. src/index/
//             twltree.m и src/index/nihtree.m)
//
#if defined(__SANITIZE_ADDRESS__)
#define SALLOC_ALIGN (8)
#else
#define SALLOC_ALIGN (8)
#endif

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        меньшую сторону или не менять, если оно уже выровнено
 */
#define SALLOC_ALIGN_LO(_v, _a)            \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		assert (__0_a > 0);                \
		__0_v &= ~(__0_a - 1);             \
		(__typeof__ (_v))__0_v;            \
	})

/**
 * @brief Выровнять заданное значение @a _v по заданной границе @a _a в
 *        большую сторону или не менять, если оно уже выровнено
 */
#define SALLOC_ALIGN_UP(_v, _a)            \
	({                                     \
		uintptr_t __0_v = (uintptr_t)(_v); \
		uintptr_t __0_a = (uintptr_t)(_a); \
		uintptr_t __0_n = __0_v;           \
		assert (__0_a > 0);                \
		__0_n &= ~(__0_a - 1);             \
		if (__0_n < __0_v)                 \
			__0_n += __0_a;                \
		(__typeof__ (_v))__0_n;            \
	})

struct salloc_arena;
struct salloc_slab;

/**
 * @brief salloc_slab_list
 */
typedef TAILQ_HEAD(salloc_slab_list, salloc_slab) salloc_slab_list;

/**
 * @brief Память для распределения блоков заданного размера
 */
struct salloc_cache
{
	/**
	 * @brief Имя данного кэша
	 */
	const char* name;

	/**
	 * @brief Арена, в которой размешена память данного кэша
	 */
	struct salloc_arena* arena;

	/**
	 * @brief Размер блоков, которые распределяются в данном кэше
	 */
	size_t item_size;

	/**
	 * @brief Общий список блоков памяти размером SLAB_SIZE, которые используются
	 *        для хранения блоков размером item_size в данном кэше
	 */
	struct salloc_slab_list slabs;

	/**
	 * @brief Список не полностью заполненных блоков размером SLAB_SIZE для
	 *        данного кэша
	 */
	struct salloc_slab_list partial_populated_slabs;

	/**
	 * @brief Конструктор блока памяти
	 *
	 * Если задан, то вызывается для каждого распределяемого блока памяти
	 * перед возвратом указателя на него. В качестве аргумента передаётся
	 * указатель на блок памяти.
	 */
	void (*ctor)(void*);

	/**
	 * @brief Деструктор блока памяти
	 *
	 * Если задан, то вызывается для каждого освобождаемого блока памяти
	 * перед его удалением. После этого данную память использовать нельзя.
	 * В качестве аргумента передаётся указатель на блок памяти.
	 */
	void (*dtor)(void*);

	/**
	 * @brief Поле для связывания кэшей в список
	 */
	SLIST_ENTRY(salloc_cache) link;
};

/**
 * @brief Тип арены для распределения кэшей
 */
enum salloc_arena_type
{
	/**
	 * @brief Арена фиксированного размера
	 *
	 * Распределяется при старте программы, имеет заданный в конфигурации
	 * размер, может использовать HUGEPAGE.
	 */
	SALLOC_ARENA_FIXED,

	/**
	 * @brief Арена динамического размера
	 *
	 * При старте программы имеет нулевой размер, может использовать HUGEPAGE.
	 */
	SALLOC_ARENA_GROW
};

/**
 * @brief Ошибки распределения памяти
 */
enum salloc_error
{
	ESALLOC_NOCACHE,
	ESALLOC_NOMEM
};

/**
 * @brief Код ошибки, если функция salloc вернула NULL
 */
extern int salloc_error;

/**
 * @brief Инициализация арен
 *
 * Данная функция используется для инициализации обоих типов арен. Для
 * инициализации арены фиксированного размера вместе с ареной динамического
 * размера следует задать @a _fxsize больше нуля.
 *
 * Для инициализации только арены динамического размера нужно задать параметр
 * @a _fxsize равным нулю.
 *
 * Параметр @a _hugepage подсказывает что для запрашиваемой у системы памяти
 * следует установить режим использования больших страниц.
 */
void salloc_init (size_t _fxsize, size_t _minimal, double _factor, bool _hugepage);

/**
 * @brief Освобождение всей памяти, распределённой для арен
 */
void salloc_destroy (void);

/**
 * @brief Инициализация кэша для элементов заданного размера в заданной арене
 *
 * Внешний кэш обязан иметь имя. Возвращает реальный размер блоков памяти кэша.
 */
size_t salloc_cache_init (struct salloc_cache* _cache, size_t _item_size, enum salloc_arena_type _type, const char* _name);

/**
 * @brief Распределить память в заданном кэше
 */
void* salloc_cache_alloc (struct salloc_cache* _cache);

/**
 * @brief Освободить память в заданном кэше
 */
void salloc_cache_free (struct salloc_cache* _cache, void* _ptr);

/**
 * @brief Распределить память заданного размера в подходящем кэше
 */
void* salloc (size_t _size);

/**
 * @brief Освободить заданную память
 */
void sfree (void* _ptr);

/**
 * @brief Указатель на кэш по указателю на распределённый в нём блок памяти
 */
struct salloc_cache* salloc_cache_of (const void* _ptr);

/**
 * @brief Размер блока памяти, который можно использовать
 */
size_t salloc_usable_size (const void* _ptr);

/**
 * @brief Проверить валидность структуры памяти
 *
 * В случае обнаружения проблем в структуре распределённой памяти программа
 * упадёт с сообщением. Но это лучше, чем работать с неисправной памятью.
 */
void salloc_validate ();

/**
 * @brief Статистика по заданному кэшу
 */
void salloc_cache_total (struct salloc_cache* _cache, size_t* _bytes_used, size_t* _items);

/**
 * @brief Данные по фиксированной арене распределения памяти
 *
 * Следить нужно именно за этой ареной: по внешним метрикам её состояние
 * не видно — она выглядит как обычная занятая память процесса, и нельзя
 * понять, сколько в ней осталось запаса.
 */
size_t salloc_fixed (size_t* _allocated, size_t* _aused, size_t* _used);

#ifdef OCTOPUS
/**
 * @brief Вывести информацию по подсистеме управления памятью в заданный буфер
 */
void salloc_info (struct vbuf* _out);

/**
 * @brief Функция вывода статистики
 */
void salloc_report (int _base, void* _data);

/**
 * @brief Функция вывода статистики для совместимости со старыми тулзами
 *        мониторинга
 */
void salloc_report_v0 (int _base, void* _data);
#endif

/**
 * @brief Поиск в заданном списке индекса кэша, начиная с которого элементы
 *        кэшей не меньше чем заданный размер
 */
static inline size_t
salloc_cache_lowerbound (struct salloc_cache** _slabs, size_t _slabs_n, size_t _size)
{
	//
	// Сразу проверяем крайние случаи
	//
	if (!_slabs)
		return _slabs_n;
	if (_size <= _slabs[0]->item_size)
		return 0;
	if (_size > _slabs[_slabs_n - 1]->item_size)
		return _slabs_n;

	//
	// Индексы первого и последнего элементов списка
	//
	size_t low  = 0;
	size_t high = _slabs_n;

	//
	// Пока диапазон поиска не пуст
	//
	while (low < high)
	{
		//
		// Средний элемент диапазона
		//
		size_t mid = low + (high - low)/2;

		//
		// Если заданный размер меньше или равен размеру
		// элементов кэшей слева, то корректируем правую
		// границу диапазона
		//
		if (_size <= _slabs[mid]->item_size)
			high = mid;

		//
		// Иначе корректируем левую границу диапазона на
		// +1, так как точно известно, что mid меньше чем
		// заданный _size
		//
		else
			low = mid + 1;
	}

	assert ((low > 0) && (low < _slabs_n));
	return low;
}

#endif /* __SALLOC_H */
