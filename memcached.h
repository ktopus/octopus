/**
 * @file
 * @brief Модуль реализации Memcached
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
 * @brief Конфигурация одного распределённого мемкэша
 *
 * Шарды в конфигурациях не должны ни повторятся в рамках одной конфигурации
 * ни пересекаться в разных конфигурациях.
 *
 * С помощью механизма подсчёта ссылок реализована "горячая" перезагрузка
 * конфигураций, когда часть кода ещё работает со старой конфигурацией, а
 * часть --- уже с перезагруженной. Это нужно, чтобы гарантировать валидность
 * памяти пока конфигурация где-то используется.
 */
struct MC_Config
{
	/**
	 * @brief Нить приёма входящих запросов на порт
	 */
	struct Fiber* acceptor;

	/**
	 * @brief Статистика
	 */
	int statbase;

	/**
	 * @brief Число открытых соединений в рамках данной конфигурации
	 */
	int connections;

	/**
	 * @brief Алгоритм отнесения объекта к шарду
	 */
	int algo;

	/**
	 * @brief Данный мемкэш на данном инстансе работает в режиме read-only
	 */
	bool read_only;

	/**
	 * @brief Запрашивать ли данные только с лидеров шардов
	 */
	bool leader_only;

	/**
	 * @brief Нужно ли запрашивать данные со всех инстансов вне зависимости
	 *        от значения ключей
	 */
	bool query_all;

	/**
	 * @brief Число активных шардов в конфигурации мемкэша
	 */
	u16 scount;

	/**
	 * @brief Общее число шардов в конфигурации мемкэша
	 *
	 * В это число входят активные и заблокированные шарды.
	 */
	u16 scount_all;

	/**
	 * @brief Списки идентификаторов шардов
	 *
	 * Данный список состоит из трёх частей:
	 *     * u16 sids[0] --- содержит мастер-шард для данного списка шардов;
	 *
	 *     * u16 {sids[1], ..., sids[scount - 1]} -- содержит идентификаторы
	 *       активных шардов. Данный список отсортирован в порядке возрастания
	 *       значений. Это обязательно нужно, чтобы привязка версий объектов
	 *       к шардам работала одинаково на разных инстансах;
	 *
	 *     * u16 {sids[scount], ..., sids[scount_all - 1]} --- содержит идентификаторы
	 *       неактивных шардов. Данный список отсортирован в порядке возрастания
	 *       значений.
	 */
	u16 sids[0];
};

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
	({ \
		if (!(__noreply)) \
		{ \
			MC_ADD_IOV_LIT ((__msg), (__wbuf)); \
		} \
	})

/**
 * @name Преобразование строки в десятичном формате в беззнаковое целое
 *       заданного типа с проверкой на переполнение
 */
/** @{*/
bool memcached_na2u16 (const char* _start, const char* _end, u16* _out);
bool memcached_na2u32 (const char* _start, const char* _end, u32* _out);
bool memcached_na2u64 (const char* _start, const char* _end, u64* _out);
/** @}*/

/**
 * @brief Добавить к статистике количество полученных байт
 */
void memcached_statsAddRead (const struct MC_Config* _config, u64 _bytes);

/**
 * @brief Добавить к статистике количество переданных байт
 */
void memcached_statsAddWritten (const struct MC_Config* _config, u64 _bytes);

/**
 * @brief Реализация команды SET протокола memcached
 */
void memcached_set (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды ADD протокола memcached
 */
void memcached_add (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды REPLACE протокола memcached
 */
void memcached_replace (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды (C)heck (A)nd (S)et протокола memcached
 */
void memcached_cas (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд APPEND и PREPEND протокола memcached
 */
void memcached_append (const struct MC_Config* _config, struct MC_Param* _param, i8 _back, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд INCR и DECR протокола memcached
 */
void memcached_inc (const struct MC_Config* _config, struct MC_Param* _param, i8 _sign, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды TOUCH
 */
void memcached_touch (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды DELETE протокола memcached
 */
void memcached_del (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GET/GETS протокола memcached
 */
void memcached_get (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GAT/GATS ((G)et (A)nd (T)ouch) протокола memcached
 */
void memcached_gat (const struct MC_Config* _config, struct MC_Param* _param, i8 _nover, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды FLUSH_ALL протокола memcached
 *
 * Данная команда работает только для отдельного шарда, который задаётся в
 * @a _param.
 */
void memcached_flushAll (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды STATS протокола memcached
 */
void memcached_stats (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды VERSION протокола memcached
 */
void memcached_version (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды GETSID
 *
 * Данная команда не входит в протокол Memcached и предназначена только для
 * тестирования. Она является аналогом команды GETS с дополнительным первым
 * параметром <номер шарда> и позволяет запросить данные с шарда, расположенного
 * на данном инстансе.
 */
void memcached_getsid (const struct MC_Config* _config, struct MC_Param* _param, struct netmsg_head* _wbuf);

/**
 * @brief Разобрать и выполнить одну команду
 *
 * @return -1, если необходимо закрыть соединение с клиентом, 0, если
 *         необходимо дождаться от клиента дополнительные данные и повторить
 *         попытку разобрать и выполнить команду и 1, если команда так или
 *         иначе разобрана и так или иначе выполнена
 *
 * Реализован в memcached-parse.rl с использованием Ragel
 */
int memcached_dispatch (const struct MC_Config* _config, struct tbuf* _rbuf, struct netmsg_head* _wbuf);

#endif /* __MEMCACHED_H */
