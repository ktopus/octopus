/**
 * @file
 * @brief Интеграция функций управления сетевыми соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __SOCKET_LUA_H
#define __SOCKET_LUA_H

#include <tbuf.h>
#include <fiber.h>

/**
 * @brief Сокет
 */
struct luaO_socket
{
	int fd;
};

/**
 * @brief Инициализация сокета
 */
void luaO_socket_init (struct luaO_socket* _s);

/**
 * @brief Читабельное описание клиента
 *
 * @return указатель на внутренний буфер, поэтому результат должен быть
 *         использован немедленно.
 */
const char* luaO_socket_peername (struct luaO_socket* _s);

/**
 * @brief Связать файловый дескриптор с сокетом
 */
void luaO_socket_assignf (struct luaO_socket* _s, int _fd);

/**
 * @brief Отсоединить дескриптор от сокета
 */
int luaO_socket_detach (struct luaO_socket* _s);

/**
 * @brief Чтение данных из сокета в буфер
 *
 * Буфер должен иметь свободную память. Данная функция не передаёт управление
 * другим нитям, поэтому вызывается через ffi API.
 */
ssize_t luaO_socket_read (struct luaO_socket* _s, struct tbuf* _buf);

/**
 * @brief Закрыть сокет
 */
void luaO_socket_close (struct luaO_socket* _s);

/**
 * @brief Список сокетов для отслеживания событий
 *
 * Внимание: предполагается, что количество параллельных соединений относительно
 * невелико (не более пары десятков), поэтому они организованы в обычный список
 * и выполняется линейный поиск при проверках.
 *
 * Список сокетов можно использовать из любой нити, так как никакой привязки
 * к контексту нити у него нет.
 */
struct luaO_sbox
{
	TAILQ_HEAD(luaO_sbox_tailq, luaO_sbox_entry) list;

	Fiber* fb;
	uint32_t epoch;
};

/**
 * @brief Инициализация списка сокетов
 */
void luaO_sbox_init (struct luaO_sbox* _sb);

/**
 * @brief Добавить сокет в список для реакции на заданные события
 */
void luaO_sbox_add (struct luaO_sbox* _sb, int _fd, int _events);

/**
 * @brief Удалить сокет из списка
 */
void luaO_sbox_rm (struct luaO_sbox* _sb, int _fd);

/**
 * @brief Запустить прослушивание событий на сокетах из списка
 */
void luaO_sbox_restart (struct luaO_sbox* _sb);

/**
 * @brief Остановить прослушивание событий на сокетах из списка
 */
void luaO_sbox_stop (struct luaO_sbox* _sb);

/**
 * @brief Число сокетов в списке
 */
int luaO_sbox_count (struct luaO_sbox* _sb);

/**
 * @brief Очистить список сокетов
 */
void luaO_sbox_reset (struct luaO_sbox* _sb);

/**
 * @brief Переменная для реализации TCP-акцептора на LUA
 */
struct luaO_tcp_acceptor
{
	/**
	 * @brief Нить обработки запросов на входящие соединения
	 */
	Fiber* acceptor;

	/**
	 * @brief Указатель на пользовательскую LUA-функцию обработки входящих
	 *        соединений
	 */
	int user_callback;
};

/**
 * @brief Инициализация TCP-сервера
 */
void luaO_tcp_acceptor_init (struct luaO_tcp_acceptor* _s);

#endif /* __SOCKET_LUA_H */
