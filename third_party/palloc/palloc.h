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
#ifndef __PALLOC_H
#define __PALLOC_H

#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>

struct palloc_pool;

/**
 * @brief Функция пользователя, вызываемая при нехватке памяти
 */
typedef void (*palloc_nomem_cb_t) (struct palloc_pool*, void*);

/**
 * @brief Конфигурация пула распределения памяти
 */
struct palloc_config
{
	/**
	 * @brief Наименование пула
	 *
	 * Имена не обязаны быть уникальными.
	 */
	const char* name;

	/**
	 * @brief Дополнительные данные, связанные с пулом
	 *
	 * В пределах пула памяти никак не используются.
	 */
	const void* ctx;

	/**
	 * @brief Функция пользователя, вызываемая при нехватке памяти или
	 *        достижения заданного предельного размера пула
	 */
	palloc_nomem_cb_t nomem_cb;

	/**
	 * @brief Максимальный размер памяти, которая может быть распределена
	 *        в данном пуле
	 *
	 * Если равен 0, то ограничений нет. Если органичение задано и оно
	 * достигнуто, то вызывается заданная в конфигурации функция и
	 * возвращается NULL.
	 */
	size_t size;
};

/**
 * @brief Создать пул памяти с заданной конфигурацией
 */
struct palloc_pool* palloc_create_pool (struct palloc_config _cfg);

/**
 * @brief Удалить заданный пул памяти
 */
void palloc_destroy_pool (struct palloc_pool* _pool);

/**
 * @brief Распределить в пуле блок памяти заданного размера
 */
void* palloc (struct palloc_pool* _pool, size_t _size);

/**
 * @brief Распределить в пуле блок памяти заданного размера с начальной
 *        инициализацией в 0
 */
void* p0alloc (struct palloc_pool* _pool, size_t _size);

/**
 * @brief Распределить в пуле блок памяти заданного размера с выравниванием
 *        начала блока
 */
void* palloca (struct palloc_pool* _pool, size_t _size, size_t _align);

/**
 * @brief Изменить размер заданного блока памяти
 */
void* prealloc (struct palloc_pool* _pool, void* _ptr, size_t _osize, size_t _nsize);

/**
 * @brief Зарегистрировать функцию копирования памяти из старого пула в новый
 *        для заданного объекта
 *
 * Данная функция вызывается в процессе palloc_gc и позволяет сохранить данные,
 * распределённые в пуле при сборке мусора. Она вызывается для нового пула
 * памяти и заданного при регистрации внешнего объекта.
 *
 * Данная функция должна распределить память в новом пуле памяти и
 * скопировать туда данные из памяти, связанной с объектом переустановив
 * внутренние указатели на новую память.
 */
void palloc_register_gc_root (struct palloc_pool* _pool, void* _ptr, void (*_copy) (struct palloc_pool*, void*));

/**
 * @brief Отменить функцию копирования
 */
void palloc_unregister_gc_root (struct palloc_pool* _pool, void* _ptr);

/**
 * @brief Очистка заданного пула памяти
 */
void palloc_gc (struct palloc_pool* _pool);

/**
 * @brief Полная очистка заданного пула памяти
 *
 * Функции копирования тоже удаляются.
 */
void prelease (struct palloc_pool* _pool);

/**
 * @brief Полная очистка заданного пула памяти в случае превышения заданного
 *        размера
 *
 * Функции копирования тоже удаляются.
 */
void prelease_after (struct palloc_pool* _pool, size_t _after);

/**
 * @brief Получить текущее имя пула и если задано, то установить новое
 */
const char* palloc_name (struct palloc_pool* _pool, const char* _name);

/**
 * @brief Получить текущий контекст пула и если задано, то установить новый
 */
void* palloc_ctx (struct palloc_pool *, const void *);

/**
 * @brief Получить текущую функцию реакции на нехватку памяти и если задано,
 *        то установить новую
 */
palloc_nomem_cb_t palloc_nomem_cb (struct palloc_pool* _pool, palloc_nomem_cb_t _cb);

/**
 * @brief Получить текущее ограничение на размер пула и если задано, то
 *        установить новое
 */
size_t palloc_size (struct palloc_pool* _pool, size_t* _size);

/**
 * @brief Размер памяти, распределённой в пуле
 */
size_t palloc_allocated (struct palloc_pool* _pool);

/**
 * @brief Проверить существование заданного пула памяти
 */
bool palloc_exists (struct palloc_pool* _pool);

/**
 * @brief Проверить существование заданного пула памяти и принадлежность ему
 *        заданного блока
 */
bool palloc_owner (struct palloc_pool* _pool, void* _ptr, size_t _size);

/**
 * @brief Сброс всех свободных блоков памяти во всех классах
 *
 * Память, привязанная к пулам памяти не освобождается.
 */
void palloc_unmap_unused (void);

#ifdef OCTOPUS
struct tbuf;

/**
 * @brief Вывести статистику по подсистеме в заданный буфер
 */
void palloc_stat (struct tbuf* _buf);
#endif

#endif /* __PALLOC_H */
