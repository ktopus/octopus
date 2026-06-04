/**
 * @brief Общие определения и функции сетевой подсистемы octopus
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#ifndef __NET_H
#define __NET_H

#include <sys/uio.h>
#include <sys/un.h>
#include <netinet/in.h>

#include <stdint.h>
#include <stdbool.h>
#include <stdarg.h>

int atosin (const char* _in, struct sockaddr_in* _out);

int atosun (const char* _in, struct sockaddr_un* _out);

int atosaddr (const char* _in, struct sockaddr* _out);

/**
 * @brief Преобразовать заданный адрес в строковое представление
 *
 * @param[out] _buf. Если не задан, то возвращается указатель на внутренний
 *                   статический буфер, который будет перезаписан при следующем
 *                   вызове. Можно задать внешний буфер, но он должен быть не
 *                   меньше чем размер статического (22 символа). Функция гарантирует,
 *                   что в него будет записано не больше чем это число символов.
 */
const char* sintoa (const struct sockaddr_in* _addr, char* _buf);

const char* saddrtoa (const struct sockaddr* _addr, char* _buf);

const char* net_fd_name (int _fd);

const char* net_sin_name (const struct sockaddr_in* _addr);

/**
 * @brief Проверка строки на наличие распознаваемого адреса
 */
bool net_addr_is_valid (const char* _addr);

/**
 * @brief Перезапись порта, заданного для адреса заданным портом
 *
 * @return 1 - порт дописан к адресу, 0 - исправления не потребовались
 *         -1 - заданный порт переопределил порт, заданный для адреса
 *
 * @a _addr должен указывать на указатель на строку, которая прямо или
 * косвенно распределена в свободной памяти через malloc.
 */
int net_fixup_addr (char** _addr, int _port);

/**
 * @name Соединение с заданным адресом
 *
 * Асинхронное соединение выполняется в три этапа:
 *     1) запуск соединения preconnect
 *     2) ожидание на сокете события готовности к записи или таймаута
 *     3) финализация соединения postconnect
 *
 * Данный алгоритм и функции pre/postconnect используются при
 * соединении с заданным адресом в методах класса net_egress и
 * функции fiber_connect (чтобы посмотреть как это работает эта
 * функция подходит лучше всего).
 *
 * Для входящих TCP соединений функция tcp_accept так же использует
 * postconnect для дополнительной настройки.
 */
/** @{*/
int preconnect (const struct sockaddr_in* _addr);
int postconnect (const struct sockaddr_in* _addr, int _fd);
/** @}*/

/**
 * @brief Тип функции для приёма входящих TCP соединений
 */
typedef void (*tcpaccept) (int _cfd, void* _data);

/**
 * @brief Тип функции для приёма входящих UDP сообщений
 */
typedef void (*udpaccept) (const void* _msg, ssize_t _size, void* _data);

/**
 * @brief Нить приёма входящих TCP соединений по заданному адресу
 *
 * @param[in] addr адрес приёма входящих соединений в виде строки в
 *                 формате atosaddr
 * @param[in] h указатель на пользовательскую функцию типа tcpaccept
 * @param[in] data дополнительные пользовательские данные, которые
 *                 будут переданы в качестве второго параметра в
 *                 функцию tcpaccept
 *
 * Если адрес приёма входяших TCP соединений занят, то данная нить будет
 * повторять попытки встать на заданный адрес пока не будет явно прервана.
 */
void tcp_acceptor (va_list _ap);

/**
 * @brief Нить приёма входящих UDP сообщений по заданному адресу
 *
 * @param[in] addr адрес приёма входящих сообщений в виде строки в
 *                 формате atosin
 * @param[in] h указатель на пользовательскую функцию типа udpaccept
 * @param[in] data дополнительные пользовательские данные, которые
 *                 будут переданы в качестве третьего параметра в
 *                 функцию udpaccept
 *
 * Если адрес приёма входяших UDP сообщений занят, то данная нить будет
 * повторять попытки встать на заданный адрес пока не будет явно прервана.
 */
void udp_acceptor (va_list _ap);

#endif
