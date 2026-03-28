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
#include <tbuf.h>
#endif

#include <stddef.h>
#include <stdint.h>

#if HAVE_THIRD_PARTY_QUEUE_H
# include <third_party/queue.h>
#else
# include "queue.h"
#endif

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
	 * При старте программы имеет нулевой размер, никогда не использует
	 * HUGEPAGE.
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
 * размера следует задать _size больше нуля. При распределении арены
 * фиксированного размера будет учтён параметр _hugepage.
 *
 * Для инициализации только арены динамического размера нужно задать параметр
 * @a _size равным нулю. В этом случае параметр @a _hugepage будет проигнорирован
 * и использовать в дальнейшем арену фиксированного размера будет нельзя.
 */
void salloc_init (size_t _size, size_t _minimal, double _factor, bool _hugepage);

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

#ifdef OCTOPUS
/**
 * @brief Вывести статистику по подсистеме управления памятью в заданный буфер
 */
void salloc_stat (struct tbuf* _out);

/**
 * @brief Задать функцию для вывода статистики
 */
void salloc_stat_report (void (*_report) (char const* _name, int _len, double _value));
#endif

/**
 * @brief Статистика по заданному кэшу
 */
void salloc_cache_stat (struct salloc_cache* _cache, uint64_t* _bytes_used, uint64_t* _items);

/**
 * @brief Общая статистика по подсистеме управления памятью
 */
void salloc_total_stat (uint64_t* _bytes_used, uint64_t* _items);

#endif /* __SALLOC_H */
