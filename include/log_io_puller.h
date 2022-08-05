/*
 * FIXME: данный файл будет удалён, пока используется для референса
 */
#ifndef LOG_IO_PULLER_H
#define LOG_IO_PULLER_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io.h>

/**
 * @brief Типы фильтров
 */
enum feeder_filter_type
{
	/**
	 * @brief Фильтр задан с помощью идентификатора
	 */
	FILTER_TYPE_ID = 0,

	/**
	 * @brief Фильтр реализован в виде LUA-процедуры и идентифицируется
	 *        именем процедуры
	 */
	FILTER_TYPE_LUA = 1,

	/**
	 * @brief Фильтр реализован в виде C-процедуры и идентифицируется именем
	 *        в таблице
	 */
	FILTER_TYPE_C   = 2,

	/**
	 * @brief Количество типов фильтров
	 */
	FILTER_TYPE_MAX = 3
};

/**
 * @brief Максимальный размер имени фильтра
 */
#define REPLICATION_FILTER_NAME_LEN 32

/**
 * @brief Базовый набор полей для протокола установления связи
 *        для репликации данных с мастера
 */
#define replication_handshake_base_fields \
	u32 ver; \
	i64 scn; \
	char filter[REPLICATION_FILTER_NAME_LEN]

/**
 * @brief Фиксированный заголовок протокола
 *
 * Используется для контроля размера принятых данных.
 */
struct replication_handshake_base
{
	replication_handshake_base_fields;
} __attribute__((packed));

/**
 * @brief Первая версия протокола
 */
#define replication_handshake_v1 replication_handshake_base

/**
 * @brief Вторая версия протокола установления связи
 *
 * Дополнительно передаются тип фильтра и его аргументы.
 */
struct replication_handshake_v2
{
	replication_handshake_base_fields;
	u32 filter_type;
	u32 filter_arglen;
	char filter_arg[];
} __attribute__((packed));

/**
 * @brief Параметры соединения с мастером для репликации данных
 */
struct feeder_param
{
	/**
	 * @brief Адрес и порт для соединения с мастером
	 */
	struct sockaddr_in addr;

	/**
	 * @brief Версия протокола репликации
	 */
	u32 ver;

	/**
	 * @brief Параметры для фильтрации данных на мастере
	 */
	struct feeder_filter
	{
		/**
		 * @brief Тип фильтра
		 */
		u32 type;

		/**
		 * @brief Размер параметров
		 */
		u32 arglen;

		/**
		 * @brief Имя фильтра
		 */
		char* name;

		/**
		 * @brief Параметры
		 */
		void* arg;
	} filter;
};

@interface WLogPuller : Object<WLogPuller, WLogPullerAsync>
	{
		/**
		 * @brief Дескриптор соединения с мастером
		 */
		int fd;

		/**
		 * @brief Буфер для обмена данными с мастером
		 */
		struct tbuf rbuf;

		/**
		 * @brief Версия протокола, которая поддерживается я feeder'ом,
		 *        с которого мы получаем данные
		 *
		 * FIXME: Сейчас реализована поддержка версий 11, 12 и надо добавить
		 *        поддержку версии 14.
		 *
		 * FIXME: полноценная работа в режимах мультишардинга с использованием
		 *        протокола RAFT возможна только в версии 14.
		 */
		u32 version;

		/**
		 * @brief
		 */
		bool abort;

		/**
		 * @brief Корутина, в которой выполняется приём данных
		 */
		struct Fiber* in_recv;

		/**
		 * @brief Параметры соединения с мастером
		 */
		struct feeder_param* feeder;

		/**
		 * @brief Буфер для формирования сообщения об ошибке
		 */
		char errbuf[64];
	}

	-(id) init;
	-(id) init:(struct feeder_param*)_feeder;

	-(ssize_t) recv;
	-(void) abort_recv;

	-(void) feeder_param:(struct feeder_param*)_feeder;

	/**
	 * @brief Запуск установления связи с мастером с заданными параметрами
	 *
	 * @return -1 если связь установить не удалось. Загрузчик будет зарыт.
	 */
	-(int) handshake:(i64)_scn;

	-(const char*)error;
@end

/**
 * @brief Сравнение двух наборов параметров репликации
 */
bool feeder_param_eq (struct feeder_param* _this, struct feeder_param* _that);

/**
 * @brief Установить адрес мастера из строки
 */
bool feeder_param_set_addr (struct feeder_param* _param, const char* _addr);

#endif
