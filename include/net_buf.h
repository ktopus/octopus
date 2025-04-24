/**
 * @brief Реализация буферов ввода/вывода
 *
 * Память для буферов ввода/вывода освобождается автоматически по мере сдвига
 * буферов ввода/вывода и исчезновения ссылок на данные. Поэтому специальных
 * дополнительных мер предпринимать не нужно.
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 */
#ifndef __NET_BUF_H
#define __NET_BUF_H

#include <sys/uio.h>

#include <third_party/queue.h>

#include <tbuf.h>
#include <octopus.h>

/**
 * @brief Блок векторов данных
 *
 * Определяется в net_buf.m.
 */
struct netmsg;

/**
 * @brief Очередь блоков для буфера вывода
 */
typedef TAILQ_HEAD(netmsg_queue, netmsg) netmsg_queue;

/**
 * @brief Буфер вывода
 */
typedef struct netmsg_wbuf
{
	/**
	 * @brief Очередь блоков данных в буфере
	 */
	struct netmsg_queue q;

	/**
	 * @brief Последний добавленный вектор для попытки объединения кусков
	 *        памяти, распределённых последовательно вместо добавления
	 *        нового вектора
	 */
	struct iovec* last_used_iov;

	/**
	 * @brief Общий размер данных в буфере
	 */
	size_t bytes;
} netmsg_wbuf;

/**
 * @brief Маркер текущей свободной области в буфере
 */
struct netmsg_mark
{
	struct netmsg* m;
	struct iovec iov;
	int offset;
};

/**
 * @brief Получить ссылку на объект в заданной позиции блока векторов
 *        данных
 */
uintptr_t netmsg_get_ref (struct netmsg* _m, int _i);

/**
 * @brief Инициализация буфера вывода с заданным контекстом памяти
 *
 * Если контекст не задан, то будет использован контекст по умолчанию.
 */
void netmsg_wbuf_init (struct netmsg_wbuf* _wbuf);

/**
 * @brief Сброс буфера вывода в начальное состояние
 */
void netmsg_wbuf_reset (struct netmsg_wbuf* _wbuf);

/**
 * @brief Очистка буфера вывода и освобождение памяти
 */
void netmsg_wbuf_dealloc (struct netmsg_wbuf* _wbuf);

/**
 * @brief Перенести весь контент из @a _src в @a _dst
 *
 * После данной операции @a _src будет полностью очищен.
 */
struct netmsg_wbuf* netmsg_wbuf_concat (struct netmsg_wbuf* _dst, struct netmsg_wbuf* _src);

/**
 * @brief Запомнить текущую позицию свободной области буфера вывода
 */
void netmsg_wbuf_getmark (struct netmsg_wbuf* _wbuf, struct netmsg_mark* _mark);

/**
 * @brief Откатить буфер вывода к заданной позиции
 *
 * Откат можно делать только тогда, когда между getmark и rewind не было передачи
 * управления. Иначе буфер может быть уже изменён и позиция недействительна.
 */
void netmsg_wbuf_rewind (struct netmsg_wbuf* _wbuf, const struct netmsg_mark* _mark);

/**
 * @brief Добавить заданную область памяти для передачи в составе буфера
 *        вывода
 *
 * Вызывающий код должен гарантировать существование памяти до момента
 * передачи буфера по назначению.
 */
const void* netmsg_wbuf_add_iov (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len);

/**
 * @brief Распределить блок памяти заданного размера в буфере вывода
 *
 * @return указатель на распределённый блок памяти для заполнения.
 */
void* netmsg_wbuf_add_alloc (struct netmsg_wbuf* _wbuf, size_t _len);

/**
 * @brief Скопировать заданный блок памяти в буфер вывода
 */
void* netmsg_wbuf_add_iov_dup (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len);

/**
 * @brief Упрощённый вызов netmsg_wbuf_add_iov_dup для объектов, размер
 *        которых может быть вычислен на этапе компиляции
 */
#define netmsg_wbuf_add_dup (_wbuf, _buf) netmsg_wbuf_add_iov_dup ((_wbuf), (_buf), sizeof (*(_buf)))

#if OCT_OBJECT
/**
 * @brief Добавить заданный блок памяти в буфер вывода с запоминанием связанной
 *        с ним ссылки на объект
 *
 * При удалении буфера для данной ссылки будет вызван object_decr_ref. При
 * добавлении object_incr_ref не вызывается!
 */
const void* netmsg_wbuf_add_iov_ref (struct netmsg_wbuf* _wbuf, uintptr_t _o, const void* _buf, size_t _len);

/**
 * @brief Добавить заданный блок памяти в буфер вывода с запоминанием связанной
 *        с ним ссылки на объект с автоматическим увеличением его счётчика ссылок
 */
const void* netmsg_wbuf_add_iov_obj (struct netmsg_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len);
#endif

/**
 * @brief Отправить заданный буфер вывода в заданный дескриптор
 *
 * По результатам записи буфер будет скорректирован. В качестве результата
 * будет возвращён общий размер записанных данных.
 *
 * В отличии от fiber_writev, данная функция может вызываться в том числе
 * и из sched. Поэтому так же в отличии от fiber_writev данная функция не
 * использует ожидание готовности сокета, а просто возвращает какой-то
 * результат. Ожидание готовности сокета должен выполнять вызывающий код.
 */
ssize_t netmsg_wbuf_writev (int _fd, struct netmsg_wbuf* _wbuf);

/**
 * @brief Перенести заданный буфер вывода в заданный tbuf
 *
 * @a return указатель на начало области буфера @a _buf, занятой перенесёнными
 *           данными
 */
void* netmsg_wbuf2buf (struct netmsg_wbuf* _wbuf, struct tbuf* _buf);

/**
 * @brief Начальная инициализация буфера ввода
 */
void netmsg_rbuf_init (struct tbuf* _rbuf);

/**
 * @brief Сбросить буфер ввода в начальное состояние
 */
void netmsg_rbuf_reset (struct tbuf* _rbuf);

/**
 * @brief Удалить из начала буфера ввода блок заданного размера
 */
void netmsg_rbuf_ltrim (struct tbuf* _rbuf, int _size);

/**
 * @brief Гарантировать наличие в буфере ввода свободной памяти не менее
 *        заданного размера
 */
void netmsg_rbuf_ensure (struct tbuf* _rbuf, int _size);

/**
 * @brief Загрузить данные из сокета в буфер ввода с гарантией наличия
 *        свободного места перед загрузкой не менее заданного размера
 *
 * Данная функция работает без ожидание в случае отсутствия данных.
 */
ssize_t netmsg_rbuf_recv (int _fd, struct tbuf* _rbuf, int _size);

#endif
