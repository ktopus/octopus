/**
 * @brief Сервис сообщений для протокола TCP/iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#ifndef __NET_SERVICE_IPROTO_H
#define __NET_SERVICE_IPROTO_H

#include <iproto.h>
#include <net_service.h>

@class net_service_iproto;

/**
 * @brief Входящее соединение с сервисом по протоколу TCP/iproto
 *
 * Регистрирует статистику ввода/вывода в разрезе протокола TCP/iproto
 * и включает/выключает поток данных от клиента балансируя нагрузку на
 * сервис.
 */
@interface net_ingress_iproto : net_ingress
	{
		/**
		 * @brief Список дескрипторов сообщений, ответы на которые
		 *        ожидаются для пересылки клиенту по данному
		 *        соединению
		 */
		iproto_future_list m_waiting;
	}

	/**
	 * @brief Конструктор
	 */
	-(net_ingress_iproto*) init_with_fd:(int)_fd service:(net_service_iproto*)_s;

	/**
	 * @brief Деструктор
	 */
	-(id) free;

	/**
	 * @brief Явно закрыть соединение
	 */
	-(void) close;

	/**
	 * @name Переопределяем реакции на ввод/вывод для регистрации
	 *       статистики по объёмам данных
	 */
	/** @{*/
	-(bool) received:(int)_bytes;
	-(bool) sended:(int)_bytes;
	/** @}*/
@end

/**
 * @brief Добавить дескриптор сообщения к списку ожидания для заданного
 *        соединения
 */
void net_ingress_iproto_future (net_ingress_iproto* _self, struct iproto_future* _f);

/**
 * @brief Обработчик сообщения не будет ожидать каких-либо условий и
 *        может выполняться в цикле препроцессинга
 */
#define NET_SERVICE_IPROTO_NONBLOCK (1 << 0)

/**
 * @brief Начиная с данного флага можно определять дополнительные флаги
 *        iproto-обработчиков
 */
#define NET_SERVICE_IPROTO_UNUSED (1)

/**
 * @brief Тип для определения обработчика сообщений
 *
 * @param[in] _wbuf буфер для формирования ответного сообщения. Данный буфер
 *                  не связан непосредственно с буфером вывода соединения
 * @param[in] _msg  входящее сообщение
 * @param[in] _data дополнительные данные, заданные при регистрации
 *                  обработчика
 *
 * Для сигнализации об ошибках обработчик должен выбрасывать исключения,
 * основанные на Error/IProtoError. Исключение будет корректно перехвачено
 * и по нему будет сформировано iproto-сообщение об ошибке. Так же
 * корректно обрабатываются и исключения любых других типов, просто
 * в этом случае клиенту передаётся меньше информации.
 *
 * Если обработчик зарегистрирован с заданием @a _data, то функция @a _cb
 * используется и как деструктор при удалении таблицы дескрипторов. При
 * вызове её как деструктора параметры @a _wbuf и @a _msg равны NULL. Это
 * конечно не идеальное решение, но позволяет обойтись одним обработчиком
 * для двух разных задач не регистрируя отдельную функцию освобождения.
 *
 * А освобождение может понадобиться например если в data передавать
 * индекс глобальной переменной LUA, которую надо будет отправить в
 * мусор при удалении обработчика.
 *
 * Для обработчиков LUA способ, которым они должны вызываться, определяется
 * флагом NET_SERVICE_IPROTO_NONBLOCK. Если он установлен, то обработчик
 * должен вызываться через lua_pcall и не предполагать переключения между
 * нитями. Любая такая попытка будет прерывать выполнение функции как
 * ошибка. Если данный флаг не установлен, то обработчик должен вызываться
 * через luaO_tcall и может в процессе выполнения предавать управление
 * другим нитям. При этом не важно вызывается ли NONBLOCK обработчик в
 * фазе preprocess или в фазе postprocess (хотя для net_service_iproto
 * гарантируется, что NONBLOCK обработчик всегда будет вызываться только
 * в фазе preprocess). Для обработчиков с неустановленным NONBLOCK всегда
 * гарантирутся вызов только в отдельной нити-исполнителе в фазе postprocess.
 */
typedef void (*net_service_iproto_cb) (struct net_wbuf* _wbuf, const struct iproto* _msg,
									   void* _data);

/**
 * @brief Дескриптор обработчика
 *
 * Нужен, чтобы реализовывать более специализированные версии сервисов
 * TCP/iproto (например net_service_iproto_sharded) с определением
 * дополнительных флагов обработчиков.
 */
struct net_service_iproto_d
{
	/**
	 * @brief Имя обработчика
	 *
	 * Чаще всего используется для вывода статистики, поэтому храним
	 * как stat_name с уже предрасчитанным хэшем. Это не мешает
	 * использованию и как обычной строки
	 */
	const struct stat_name* name;

	/**
	 * @brief Код сообщений, которые обрабатывает обработчик
	 */
	int msg_code;

	/**
	 * @brief Обработчик сообщений
	 */
	net_service_iproto_cb cb;

	/**
	 * @brief Дополнительные данные для обработчика
	 *
	 * При задании @a data отличным от NULL при разрушении таблицы
	 * обработчиков для неё будет вызван cb с передачей в качестве
	 * @a _wbuf и @a _msg NULL. В этом случае cb должен удалить
	 * ресурсы, которые идентифицируются @a data
	 */
	void* data;

	/**
	 * @brief Флаги обработчика
	 */
	u16 flags;
};

/**
 * @brief TCP/iproto сервис
 */
@interface net_service_iproto : net_service
	{
		/**
		 * @brief Таблица обработчиков
		 */
		struct net_service_iproto_d* m_d;
		int m_d_size;
		int m_d_mask;

		/**
		 * @brief Обработчик для сообщений с незаданным обработчиком
		 */
		struct net_service_iproto_d m_default;
	}

	/**
	 * @brief Конструктор
	 *
	 * По умолчанию никакие команды не устанавливаются, даже обработка
	 * ошибок.
	 */
	-(net_service_iproto*) init_with_addr:(const char*)_addr workers:(int)_wlimit batch:(int)_blimit;

	/**
	 * @brief Деструктор
	 */
	-(id) free;

	/**
	 * @brief Принять входящее соединение
	 */
	-(void) accept:(int)_fd;

	/**
	 * @brief Препроцессирование входящих сообщений
	 */
	-(u16) preprocess:(net_io*)_io;

	/**
	 * @brief Обработка сообщений в отдельных исполнителях
	 */
	-(void) postprocess:(net_io*)_io;
@end

/**
 * @brief Найти обработчик для заданного кода сообщения
 */
const struct net_service_iproto_d* net_service_iproto_find (net_service_iproto* _self, int _msg_code);

/**
 * @brief Регистрация обработчика для заданного кода сообщения
 */
void net_service_iproto_register_full (net_service_iproto* _self, int _msg_code, const char* _name,
									   net_service_iproto_cb _cb, void* _data, u16 _flags);

/**
 * @brief Сокращённая версия регистрации обработчика для заданного кода
 *        сообщения
 */
void net_service_iproto_register (net_service_iproto* _self, int _msg_code, net_service_iproto_cb _cb,
								  int _flags);

/**
 * @brief Проверить входящее сообщение для заданного соединения
 *
 * Проверяются: размер, установка бита трансляции шарда и выход номера
 * шарда за ограничения.
 *
 * Если ограничения нарушены, то соединение закрывается и возвращается
 * false, если нет возможности проверить ограничения или они не нарушены,
 * то возвращается true.
 *
 * Для проверки нужен только заголовок сообщения. Проверяется только
 * один заголовок из начала входного буфера соединения.
 */
bool net_service_iproto_msg_is_valid (net_io* _io);

/**
 * @brief Уведомление о невозможности обработать команду
 */
void net_service_iproto_erro (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data);

/**
 * @brief Отклик на команду ping
 */
void net_service_iproto_ping (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data);

#endif
