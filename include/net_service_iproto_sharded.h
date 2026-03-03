/**
 * @brief Сервис шардированных сообщений для протокола TCP/iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#ifndef __NET_SERVICE_IPROTO_SHARDED_H
#define __NET_SERVICE_IPROTO_SHARDED_H

#include <log_io.h>
#include <net_service_iproto.h>

@class net_service_iproto_sharded;

/**
 * @brief Входящее соединение с шардированным TCP/iproto сервисом
 *
 * Обеспечивает возможность задания персональной трансляции шардов для данного
 * клиента.
 *
 * По умолчанию сервис net_service_iproto_sharded использует только глобальную
 * таблицу трансляции шардов, однако можно дополнительно поднять tcp_acceptor
 * на отдельном порту и принимая входящие соединения создавать объекты данного
 * типа с привязкой к ним специальной таблицы трансляции и, например, сервиса,
 * запущенного на primary-порту octopus. В этом случае сервис будет обслуживать
 * данного клиента так же как и всех остальных но транслировать шарды для него
 * по привязанной к нему таблице.
 */
@interface net_ingress_iproto_sharded : net_ingress_iproto
	/**
	 * @brief Конструктор
	 */
	-(id) init_with_fd:(int)_fd service:(net_service_iproto_sharded*)_s
			ctx:(const struct iproto_shard_translate_t*)_ctx;

	/**
	 * @brief Конструктор
	 */
	-(id) init_with_io:(net_io*)_io service:(net_service_iproto_sharded*)_s
			ctx:(const struct iproto_shard_translate_t*)_ctx;

	/**
	 * @brief Деструктор
	 */
	-(id) free;
@end

/**
 * @brief Запрос может быть обработан только локально на данном инстансе
 *        и не должен проксироваться
 */
#define NET_SERVICE_IPROTO_SHARDED_LOCAL (1 << (NET_SERVICE_IPROTO_UNUSED + 0))

/**
 * @brief Запрос может быть обработан только лидером шарда
 *
 * Если данный инстанс не является лидером, запрос не помечен как
 * @a LOCAL и у шарда на данном инстансе открыто соединение с лидером,
 * то запрос будет переслан на лидер шарда и клиенту будет возвращён
 * от него ответ.
 */
#define NET_SERVICE_IPROTO_SHARDED_ONLEADER (1 << (NET_SERVICE_IPROTO_UNUSED + 1))

/**
 * @brief Выполнение запросов к шарду в разделяемом или исключительном
 *        режиме
 *
 * Если данный флаг установлен, то перед запуском обработчика будет
 * захвачена исключительная блокировка шарда, если нет - разделяемая.
 */
#define NET_SERVICE_IPROTO_SHARDED_WLOCK (1 << (NET_SERVICE_IPROTO_UNUSED + 2))

/**
 * @brief Если данный флаг установлен, то перед обработкой запроса НЕ
 *        будет выполняться трансляция идентификатора шарда даже если
 *        это задано параметром конфигурации shards_translate
 *
 * Данный параметр предназначен для корректной работы внутренних протоколов
 * octopus. Для обработчиков с таким параметром не выполняется трансляция
 * шардов даже если запрос идёт к шарду, который задан в таблицах трансляции.
 */
#define NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE (1 << (NET_SERVICE_IPROTO_UNUSED + 3))

/**
 * @brief Шардированный TCP/iproto сервис
 *
 * Отличается от базового TCP/iproto сервиса дополнительными флагами
 * обработчиков и механизмом трансляции идентификаторов шардов и
 * маршрутизации сообщений между инстансами кластера. По сути вся
 * логика пре и постпроцессинга у данного сервиса своя. От реализации
 * net_service_iproto остаётся по сути только управление обработчиками.
 * Кое-где код дублирует логику из net_service_iproto но так оказалось
 * удобнее, чем пытаться съэкономить.
 *
 * Данный сервис доступен только внутри самого octopus, из LUA его
 * переопределять нет смысла (разве что была бы идея делать на LUA
 * новые типы шардов, но это пока из области извращений. На текущий
 * момент вполне достаточно Box, который как раз LUA-расширяемый да
 * ещё и с поддержкой транзакций).
 */
@interface net_service_iproto_sharded : net_service_iproto
	{
		/**
		 * @brief Порт для проксирования запросов
		 */
		enum PortType m_ptype;
	}

	/**
	 * @brief Конструктор
	 */
	-(id) init_with_addr:(const char*)_addr clients:(int)_climit workers:(int)_wlimit ptype:(enum PortType)_ptype;

	/**
	 * @brief Принять входящее соединение
	 */
	-(net_io*) accept_with_fd:(int)_fd;

	/**
	 * @brief Принять входящее соединение
	 */
	-(net_io*) accept_with_io:(net_io*)_io;

	/**
	 * @brief Принять входящее соединение с заданной таблицей трансляции шардов
	 */
	-(net_io*) accept_with_fd:(int)_fd ctx:(const struct iproto_shard_translate_t*)_ctx;
@end

#endif
