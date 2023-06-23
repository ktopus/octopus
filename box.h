/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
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
#ifndef __BOX_H
#define __BOX_H

#include <index.h>

#import <iproto.h>
#import <net_io.h>
#import <objc.h>

#import <log_io.h>
#import <log_io_executor.h>

#import <mod/box/common.h>
#import <mod/box/tuple.h>

@class Box;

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
 * @brief Получение записи журнала из буфера
 */
#define box_snap_row(_t) ((struct box_snap_row*)(_t)->ptr)

/**
 * @brief Загрузака данных из снапшота в память
 */
void snap_insert_row (struct object_space* _osp, size_t _cardinality, const void* _data, u32 _len);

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
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx;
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

/**
 * @brief Аргументы операции вывода дубликатов
 */
struct print_dups_arg
{
	int space;
	int index;
	struct tbuf* positions;
};

/**
 * @brief Функция реагирования на найденный дубликат
 *
 * @param[in] _varg аргументы сортировки
 * @param[in] _a предыдущий дубликат
 * @param[in] _b найденный дубликат
 * @param[in] _pos позиция дубликата в массиве узлов
 */
void box_idx_print_dups (void* _varg, struct index_node* _a, struct index_node* _b, uint32_t _pos);

#endif // __BOX_H
