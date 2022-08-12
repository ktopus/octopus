/**
 * @file
 * @brief Базовая реализация объекта состояния шарда
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#ifndef LOG_IO_EXECUTOR_H
#define LOG_IO_EXECUTOR_H

#import <log_io.h>

/**
 * @brief Базовая реализация объекта состояния шарда
 */
@interface DefaultExecutor : Object<Executor>
	{
		/**
		 * @brief Шард, с которым связан данный объект состояния
		 *
		 * Сохраняется указатель без захвата ссылки, поскольку объект
		 * состояния является частью шарда и он же управляет его временем
		 * жизни. Гарантируется, что пока существует объект состояния
		 * существует и связанный с ним шард.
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
	-(DefaultExecutor*) init_with_shard:(id<Shard>)_shard;

	/**
	 * @brief Реализация протокола Executor
	 */
	/** @{*/
	-(const char*) module;
	-(id<Shard>) shard;
	-(i8) state;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_buf;
	-(int) snapshot;
	-(id) free;
	/** @}*/
@end

#endif
