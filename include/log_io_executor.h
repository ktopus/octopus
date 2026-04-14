/**
 * @file
 * @brief Базовая реализация объекта состояния шарда
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __LOG_IO_EXECUTOR_H
#define __LOG_IO_EXECUTOR_H

#include <config.h>

#include <log_io.h>

/**
 * @brief Базовая реализация объекта состояния шарда
 */
@interface DefaultExecutor : Object<Executor>
	{
		/**
		 * @brief Шард, с которым связан данный объект состояния
		 *
		 * Сохраняется указатель без захвата ссылки, поскольку объект состояния
		 * является частью шарда и он же управляет его временем жизни.
		 * Гарантируется, что пока существует объект состояния существует и
		 * связанный с ним шард.
		 */
		id<Shard> m_shard;

		/**
		 * @brief Глобальное состояние
		 */
		i8 m_state;
	}

	/**
	 * @brief Инициализация объекта состояния
	 */
	-(id) init_with_shard:(id<Shard>)_shard;

	/**
	 * @brief Реализация протокола Executor
	 */
	/** @{*/
	-(const struct tnt_module*) module;
	-(id<Shard>) shard;
	-(i8) state;
	-(u8) opstate;
	-(bool) needwlock:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source;
	-(void) info:(struct tbuf*)_out ind:(u8)_ind;
	-(u64) snapshot:(XLog*)_snap ssn:(u64)_ssn;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Проверка на валидность
 *
 * Без вызова виртуальных функций для большей скорости. Допустим nil как
 * параметр.
 */
bool executor_is_valid (DefaultExecutor* _executor);

#endif
