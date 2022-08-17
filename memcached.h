/**
 * @file
 * @brief Модуль реализации объекта состояния Memcached
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @todo Реализация мета-команд протокола Memcached.
 *
 * @copyright Mail.RU
 */
#ifndef __OCTOPUS_MEMCACHED_H
#define __OCTOPUS_MEMCACHED_H

#include <util.h>
#include <index.h>

#import <net_io.h>
#import <fiber.h>
#import <log_io.h>
#import <log_io_executor.h>

/**
 * @brief Параметры команды
 */
struct MC_Params
{
	/**
	 * @brief Указатель на ключ или набор ключей
	 */
	char* keys;

	/**
	 * @brief Признак того, что клиент не ожидает ответов от сервера
	 */
	bool noreply;

	/**
	 * @brief Аргумент для команд CAS и INCR/DECR
	 */
	u64 value;

	/**
	 * @brief Флаги значения
	 */
	u32 flags;

	/**
	 * @brief Время жизни значения
	 */
	u32 exptime;

	/**
	 * @brief Задержка выполнения команды flush_all
	 */
	i32 delay;

	/**
	 * @brief Размер данных, связанных с командой
	 */
	u32 bytes;

	/**
	 * @brief Указатель на данные
	 */
	char* data;
};

/**
 * @brief In Memory хранилище ключ/объект с возможностью восстановления состояния после перезапуска
 *
 * FIXME: перенести сюда объявление реализуемых методов
 */
@interface Memcached : DefaultExecutor
	{
		/**
		 * @brief Индекс, в котором хранятся все данные
		 */
		CStringHash* m_index;

		/**
		 * @brief Нить для периодического обхода индекса и вычистки
		 *        устаревших данных
		 */
		Fiber* m_expire;
	}

	-(Memcached*) init_with_shard:(id<Shard>) _shard;

	/**
	 * @name Реализация интерфейса Executor
	 */
	/** @{*/
	-(const char*) module;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_buf;
	-(int) snapshot;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Вывод сообщения в буфер
 *
 * Используем макроопределение ради вычисления размера выводимой строки на этапе
 * компиляции (соответственно работает только для константных строк)
 */
#define MEMCACHED_ADD_IOV_LITERAL(_noreply, _wbuf, _s) \
	({ \
		if (!(_noreply)) \
			net_add_iov ((_wbuf), (_s), sizeof (_s) - 1); \
	})

/**
 * @brief Преобразование строки в беззнаковое 64-битовое целое
 */
u64 memcached_natoq (const char* _start, const char* _end);

/**
 * @brief Конструктор набора параметров команды
 */
void memcached_paramInit (struct MC_Params* _params);

/**
 * @brief Передать клиенту сообщение об ошибке разбора команды
 */
void memcached_parseError (const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Добавить к статистике количество прочитанных байт
 */
void memcached_statsAddRead (u64 _bytes);

/**
 * @brief Реализация команды SET протокола memcached
 */
void memcached_setNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды ADD протокола memcached
 */
void memcached_addNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды REPLACE протокола memcached
 */
void memcached_replaceNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды (C)heck (A)nd (S)et протокола memcached
 */
void memcached_casNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд APPEND и PREPEND протокола memcached
 */
void memcached_appendNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _back);

/**
 * @brief Реализация команд INCR и DECR протокола memcached
 */
void memcached_incNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf, int _sign);

/**
 * @brief Реализация команды TOUCH
 *
 * В отличии от оригинального протокола мы разрешаем указывать в команде touch
 * множество ключей. Операция установки заданного времени жизни будет выполнена
 * либо для всех объектов либо ни для одного из них.
 */
void memcached_touchNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды DELETE протокола memcached
 *
 * В отличии от стандартной реализации может принимать на вход несколько
 * ключей. Объекты будут удалены только все вместе, либо не будет удалён
 * ни один.
 */
void memcached_delNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GET/GETS протокола memcached
 */
void memcached_getNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas);

/**
 * @brief Реализация команд GAT/GATS протокола memcached
 */
void memcached_gatNoThrow (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas);

/**
 * @brief Реализация команды FLUSH_ALL протокола memcached
 */
void memcached_flushAllNoThrow (Memcached* _memc, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды STATS протокола memcached
 */
void memcached_stats (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды VERSION протокола memcached
 */
void memcached_version (Memcached* _self, const struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Парсер и диспетчер команд
 *
 * Реализован в memcached-proto.rl с использованием Ragel
 */
int memcached_dispatch (Memcached* _memc, int _fd, struct tbuf* _rbuf, struct netmsg_head* _wbuf);

#endif /* __OCTOPUS_MEMCACHED_H */
