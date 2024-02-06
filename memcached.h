/**
 * @file
 * @brief Модуль реализации объекта состояния Memcached
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @todo Реализация мета-команд протокола Memcached.
 *
 * @copyright Mail.RU
 */
#ifndef __MEMCACHED_H
#define __MEMCACHED_H

#include <config.h>

#include <util.h>
#include <net_io.h>

/**
 * @brief Параметры команды
 */
struct MC_Param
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
	u16 uflags;

	/**
	 * @brief Время жизни значения
	 */
	u32 exptime;

	/**
	 * @brief Шард для выполнения команды flush_all
	 */
	u16 sid;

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
#define MC_ADD_IOV_LIT(__msg, __wbuf) \
	net_add_iov ((__wbuf), (__msg), sizeof (__msg) - 1)

/**
 * @brief Вывод сообщения в буфер с проверкой флага
 */
#define MC_ADD_IOV_LIT_NR(__noreply, __msg, __wbuf) \
	{ \
		if (!(__noreply)) \
		{ \
			MC_ADD_IOV_LIT ((__msg), (__wbuf)); \
		} \
	}

/**
 * @brief Преобразование строки в беззнаковое 64-битовое целое
 */
u64 memcached_natoq (const char* _start, const char* _end);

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
void memcached_set (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды ADD протокола memcached
 */
void memcached_add (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды REPLACE протокола memcached
 */
void memcached_replace (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды (C)heck (A)nd (S)et протокола memcached
 */
void memcached_cas (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд APPEND и PREPEND протокола memcached
 */
void memcached_append (u16 _sid, struct MC_Param* _param, i8 _back, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд INCR и DECR протокола memcached
 */
void memcached_inc (u16 _sid, struct MC_Param* _param, i8 _sign, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды TOUCH
 */
void memcached_touch (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды DELETE протокола memcached
 */
void memcached_del (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GET/GETS протокола memcached
 */
void memcached_get (u16 _sid, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GAT/GATS ((G)et (A)nd (T)ouch) протокола memcached
 */
void memcached_gat (u16 _sid, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды FLUSH_ALL протокола memcached
 *
 * Данная команда работает только для отдельного шарда, который задаётся в
 * @a _param.
 */
void memcached_flushAll (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды STATS протокола memcached
 */
void memcached_stats (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды VERSION протокола memcached
 */
void memcached_version (u16 _sid, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Парсер и диспетчер команд
 *
 * Реализован в memcached-parse.rl с использованием Ragel
 *
 * В мультишардинговой конфигурации в эту функцию должна передаваться полная
 * конфигурация отдельного мемкеша.
 */
int memcached_dispatch (u16 _sid, int _fd, struct tbuf* _rbuf, struct netmsg_head* _wbuf);

#endif /* __MEMCACHED_H */
