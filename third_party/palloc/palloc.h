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
	 * Имена не обязаны быть уникальными. Имя пула не копируется, сохраняется
	 * только указатель на него.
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
	 *
	 * Если функция не задана то по умолчанию при нехватке памяти функции
	 * распределения возвращают NULL. Данная функция может изменить данное
	 * поведение на выброс исключения или делать какую-то дополнительную
	 * работу. Однако следует иметь в виду, что повторной попытки распределить
	 * память после вызова данной функции выполняться не будет и будет
	 * возвращён NULL.
	 */
	palloc_nomem_cb_t nomem_cb;

	/**
	 * @brief Максимальный размер памяти, которая может быть распределена
	 *        в данном пуле
	 *
	 * Если равен 0, то ограничений нет. Если органичение задано и оно
	 * достигнуто, то вызывается заданная в конфигурации функция нехватки
	 * памяти и возвращается NULL. Проверка на заданное ограничение
	 * выполняется до распределения памяти и учитывается не размер,
	 * который запрашивает пользователь, а тот, который будет реально
	 * распределён для пула (по размерам классов страниц памяти).
	 */
	size_t size;
};

/**
 * @brief Создать пул памяти с заданной конфигурацией
 */
struct palloc_pool* palloc_pool_create (struct palloc_config _cfg);

/**
 * @brief Удалить заданный пул памяти
 */
void palloc_pool_destroy (struct palloc_pool* _pool);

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
 * @brief Изменить размер чанка
 *
 * @param[in] _ptr   указатель на ранее выделенный блок памяти
 * @param[in] _osize размер данных начиная от @ _ptr, которые нужно перенести
 *                   в новый блок памяти
 * @param[in] _nsize размер нового блока памяти. Если памяти в новом блоке не
 *                   хватает для переноса заданного размера @a _osize, то
 *                   будет перенесено ровно столько данных, сколько задано
 *                   в @a _nsize
 */
void* pchunk_realloc (void* _ptr, size_t _osize, size_t _nsize);

/**
 * @brief Максимальный размер блока памяти, который можно использовать в
 *        ранее распределённом чанке
 */
size_t pchunk_usable (void* _ptr);

/**
 * @brief Сборка мусора в системе palloc
 *
 * Если задан флаг @a _force, то вся неиспользуемая память освобождается.
 * Если флаг не задан, то освобождение оптимизируется по количеству вызовов
 * и заданному времени жизни чанков.
 *
 * Явно вызывать данную функцию нужно только при необходимости максимально
 * освободить память. При обычной работе данная функция вызывается при каждом
 * освобождении явно выделенного чанка или пула.
 */
void palloc_gc (bool _force);

/**
 * @brief Общая статистика по подсистеме управления памятью
 *
 * @param[out] _arena     общее количество памяти, распределённой в подсистеме
 * @param[out] _allocated количество памяти, распределённой по пулам
 * @param[out] _used      количество реально использованной памяти
 */
void palloc_total (size_t* _arena, size_t* _allocated, size_t* _used);

#ifdef OCTOPUS
struct vbuf;

/**
 * @brief Вывести информацию по подсистеме в заданный буфер
 */
void palloc_info (struct vbuf* _out);

/**
 * @brief Функция вывода статистики
 */
void palloc_report (int _base, void* _data);
#endif

#endif /* __PALLOC_H */
