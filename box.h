/**
 * @file
 * @brief Реализация модуля
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __BOX_H
#define __BOX_H

#include <index.h>

#include <iproto.h>
#include <net_io.h>
#include <objc.h>

#include <log_io.h>
#include <log_io_executor.h>

#include <mod/box/common.h>
#include <mod/box/tuple.h>

@class Box;

/**
 * @brief Тип транзакции по изменению структуры данных
 */
#define BOX_META_OP_TXN_TYPE (1)

/**
 * @brief Мета-транзакция
 *
 * Мета-транзакции выполняют изменения структуры данных. Мета-транзакции
 * выполняются строго по одной. При выполнении мета-транзакции никакие другие
 * команды модификации выполняться не могут. Это с одной стороны гарантируется
 * соответствующей блокировкой шарда до вызова обработчика команды, как результат
 * её регистрации с флагом @a IPROTO_WLOCK, а с другой стороны - корректной
 * обработкой флага opstate в реакциях на запросы (пока выполняется длительная
 * транзакция клиенту сообщается о том, что шард находится в режиме
 * только-чтение).
 */
struct box_meta_txn
{
	/**
	 * @brief Для привязки транзакции к нити
	 */
	struct fiber_txn txn;

	/**
	 * @brief Выполняемая операция
	 */
	u16 op;

	/**
	 * @brief Флаги выполняемой операции
	 */
	u32 flags;

	/**
	 * @brief Объект состояния, в котором выполняется мета-транзакция
	 */
	Box* box;

	/**
	 * @brief Таблица, для которой выполняется транзакция
	 */
	struct object_space* object_space;

	/**
	 * @brief Индекс, для которого выполняется транзакция
	 */
	Index<BasicIndex>* index;
};

/**
 * @brief Запись в журнале
 */
struct box_snap_row
{
	/**
	 * @brief Идентификатор таблицы
	 */
	u32 object_space;

	/**
	 * @brief Размер записи
	 */
	u32 tuple_size;

	/**
	 * @brief Размер данных
	 */
	u32 data_size;

	/**
	 * @brief Начало блока данных
	 */
	u8 data[];
} __attribute((packed));

/**
 * @name Флаги состояния выполнения операций
 *
 * Если не задан дополнительный флаг блокировки операции выборки данных, то
 * блокируются только операции модификации данных.
 */
/** @{*/
/**
 * @brief Для объекта состояния запущена нить выполнения длительной операции
 */
#define BOX_OPSTATE_LONG_OPERATION (1 << 0)

/**
 * @brief Дополнительно блокировать операции выборки данных
 */
#define BOX_OPSTATE_BLOCK_SELECT (1 << 1)
/** @}*/

/**
 * @brief Реализация модуля нереляционной базы данных
 */
@interface Box : DefaultExecutor
	{
	@public
		/**
		 * @brief Общая статистика по операциям
		 */
		int statbase;

		/**
		 * @brief Список таблиц для данных
		 */
		struct object_space* object_space_registry[OBJECT_SPACE_MAX];

		/**
		 * @brief Резервируем место под мета-транзакцию
		 */
		struct box_meta_txn mtxn;

		/**
		 * @brief Флаги выполнения длительной операции
		 */
		u8 long_opstate;

		/**
		 * @brief Нить выполнения длительной операции
		 */
		Fiber* long_op;

		/**
		 * @brief Версия структуры данных
		 *
		 * Увеличивается каждый раз при выполнении мета-команд.
		 */
		int version;
	}

	/**
	 * @brief Инициализация модуля
	 */
	-(Box*) init_with_shard:(id<Shard>)_shard;

	/**
	 * @brief Реализация интерфейса Executor
	 */
	 /** @{*/
	-(const struct tnt_module*) module;
	-(u8) opstate;
	-(bool) needwlock:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source;
	-(void) info:(struct vbuf*)_out ind:(u8)_ind;
	-(u64) snapshot:(XLog*)_snap ssn:(u64)_ssn;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Объект состояния для заданного шарда
 */
Box* box_getSelfByID (u16 _sid, bool _nothrow);

/**
 * @brief Объект состояния, для которого выполняется транзакция в текущей нити
 */
Box* shard_box ();

/**
 * @brief Идентификатор шарда для текущей транзакции нити
 */
int shard_box_id ();

/**
 * @brief Идентификатор шарда для заданного объекта состояния
 */
int box_shard_id (Box* _box);

/**
 * @brief Функция, возвращающая версию записи в зависимости от режима работы
 *        транзакции
 *
 * Для транзакций "RO" возвращается закоммиченная версия записи, для транзакций
 * "RW" возвращается актуальная версия записи. Таким образом вместе с box_submit
 * гарантируется уровень SERIALIZABLE изоляции транзакций в том числе и для
 * LUA-скриптов.
 */
struct tnt_object* box_tuple_visible (struct tnt_object* _obj, const Index* _idx);

/**
 * @brief Статус выполнения длительной операции
 */
int box_opstate (Box* _box);

/**
 * @brief Версия текущей структуры данных
 */
int box_version ();

/**
 * @brief Таблица с заданным номером
 */
struct object_space* object_space (Box* _box, int n);

#endif // __BOX_H
