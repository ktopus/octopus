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
 * @brief Вывод сообщения в буфер
 *
 * Используем макроопределение ради вычисления размера выводимой строки
 * на этапе компиляции (соответственно работает только для константных
 * строк)
 */
#define MC_ADD_IOV_LIT(_msg, _wbuf) \
	net_add_iov ((_wbuf), (_msg), sizeof (_msg) - 1)

/**
 * @brief Вывод сообщения в буфер с проверкой флага
 */
#define MC_ADD_IOV_LIT_NR(_noreply, _msg, _wbuf) \
	{ \
		if (!(_noreply)) \
		{ \
			MC_ADD_IOV_LIT ((_msg), (_wbuf)); \
		} \
	}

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
void memcached_parseError (struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Добавить к статистике количество полученных байт
 */
void memcached_statsAddRead (u64 _bytes);

/**
 * @brief Добавить к статистике количество переданных байт
 */
void memcached_statsAddWritten (u64 _bytes);

/**
 * @brief Реализация команды SET протокола memcached
 */
void memcached_set (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды ADD протокола memcached
 */
void memcached_add (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды REPLACE протокола memcached
 */
void memcached_replace (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды (C)heck (A)nd (S)et протокола memcached
 */
void memcached_cas (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд APPEND и PREPEND протокола memcached
 */
void memcached_append (u16 _sid, struct MC_Params* _params, i8 _back, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд INCR и DECR протокола memcached
 */
void memcached_inc (u16 _sid, struct MC_Params* _params, i8 _sign, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды TOUCH
 *
 * В отличии от оригинального протокола мы разрешаем указывать в команде touch
 * множество ключей. Операция установки заданного времени жизни будет выполнена
 * либо для всех объектов либо ни для одного из них.
 */
void memcached_touch (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды DELETE протокола memcached
 *
 * В отличии от стандартной реализации может принимать на вход несколько
 * ключей. Объекты будут удалены только все вместе, либо не будет удалён
 * ни один.
 */
void memcached_del (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GET/GETS протокола memcached
 */
void memcached_get (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GAT/GATS протокола memcached
 */
void memcached_gat (u16 _sid, struct MC_Params* _params, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды FLUSH_ALL протокола memcached
 */
void memcached_flushAll (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды STATS протокола memcached
 */
void memcached_stats (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды VERSION протокола memcached
 */
void memcached_version (u16 _sid, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Парсер и диспетчер команд
 *
 * Реализован в memcached-parse.rl с использованием Ragel
 */
int memcached_dispatch (u16 _sid, int _fd, struct tbuf* _rbuf, struct netmsg_head* _wbuf);

#endif /* __OCTOPUS_MEMCACHED_H */
