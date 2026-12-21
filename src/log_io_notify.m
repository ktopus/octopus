/**
 * @file
 * @brief Подсистема отправки широковещательных уведомлений на все инстансы
 *        кластера
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * Код реализован по той же схеме, что и код отправки сообщений в Графит
 * (graphite.[hm]).
 *
 * @copyright Mail.RU
 */
#include <cfg/defs.h>
#include <unistd.h>
#include <stdlib.h>

#include <say.h>
#include <stat.h>
#include <octopus_ev.h>
#include <vbuf.h>
#include <net.h>
#include <net_io.h>

#include <log_io.h>
#include <log_io_recovery.h>
#include <log_io_notify.h>

/**
 * @brief Максимальный размер отправляемого блока
 *
 * Все уведомления, отправляемые получателям объединяются в блоки, содержащие
 * целое число уведомлений, но не больше заданного общего размера блока.
 */
#define MTU_SIZE (1400)

/**
 * @brief Обработчик входящих UDP-сообщений
 */
static Fiber* g_notify_handler = nil;

/**
 * @brief Сокет для рассылки блоков
 */
static int g_sock = -1;

/**
 * @name Буфер, в котором накапливаются уведомления для отправки
 *
 * Данный буфер служит для нарезки сообщений по максимальному размеру UDP-пакета
 * для того, чтобы не отправлять в сеть мелкие блоки. Сообщения нарезаются только
 * целиком, чтобы каждый UDP-пакет содержал только полные сообщения.
 */
/** @{*/
static char g_buf[MTU_SIZE];
static u32  g_buf_len  = 0;
static u32  g_buf_ntfs = 0;
/** @}*/

/**
 * @name Список адресов пиров для отправки уведомлений
 *
 * Общее число пиров всегда равно cfg_peers_count () и не меняется, пока не
 * будет перезагружена конфигурация. Поэтому в этом массиве кэшируем адреса
 * инстансов, чтобы каждый раз не парсить конфигурацию. При перезагрузке
 * конфигурации данный массив удаляется, что приводит к автоматическому его
 * пересозданию при следующей отправке уже в соответствии с новой конфигурацией.
 */
/** @{*/
struct sockaddr_in* g_peer_addrs = NULL;
/** @}*/

/**
 * @brief Очередь блоков для отправки
 *
 * Очередь представляет собой список блоков, каждый из которых состоит из
 * размера (u32) блока, который служит только для вычитывания блока из
 * очереди и не отправляется и самого блока, который отправляется.
 */
static struct vbuf g_block_queue;

/**
 * @brief Нить отправки блоков
 */
static Fiber* g_block_send_fb = nil;

/**
 * @brief Сообщение для запуска отправки блоков "размазыванием" по циклам
 *        обработки событий
 *
 * Такое "размазывание" позволяет гарантировать, что fiber отправки UDP-пакетов
 * будет занимать не более определённого времени. Это важно для фоновой задачи.
 *
 * Само "размазывание" реализуется ожиданием готовности UDP-сокета отправки
 * на запись. Заодно такой режим позволяет реагировать и на собственно занятость
 * сокета и таким образом решает обе задачи без дополнительного кода.
 */
static const char* g_block_send_msg = "block/send";

/**
 * @brief Сообщение для запуска отправки блоков без "размазывания" по циклам
 *        обработки событий
 *
 * Служит для отправки сообщений в том же цикле обработки событий, что и вызов
 * notify. Это нужно, чтобы в случае остановки программы уведомления о потере
 * лидерства были отправлены до её завершения и фолловеры смогли на них
 * среагировать.
 */
static const char* g_block_send_msg_nowait = "block/send/nowait";

/**
 * @brief Событие для принудительной отправки блока по завершению формирования
 *        блоков
 */
static ev_io g_flush_ev;

/**
 * @brief Обработчик уведомлений на стороне получателя
 */
struct NHDL
{
	/**
	 * @brief Код уведомлений
	 */
	u16 code;

	/**
	 * @brief Функция обработки уведомлений
	 */
	notify_cb cb;
};

/**
 * @name Массив обработчиков уведомлений
 */
/** @{*/
/**
 * @brief Количество элементов, добавляемых к исходному для увеличения размера
 *        массива обработчиков
 */
#define NHS_DEFAULT_SIZE 8

/**
 * @brief Массив слотов для регистрации обработчиков
 */
static struct NHDL* g_nhdls = NULL;

/**
 * @brief Текущее количество зарегистрированных обработчиков
 */
static u16 g_nhdls_cnt = 0;

/**
 * @brief Текущее общее количество слотов под обработчики
 */
static u16 g_nhdls_len = 0;
/** @}*/

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики по отправляемым данным
 *
 * Размер блока, количество уведомлений в блоке и количество блоков,
 * не отправленных из-за ошибок.
 */
#define NOTIFY_STAT(_) \
	_(SEND_BLOCK_SIZE, 0) \
	_(SEND_BLOCK_MSGS, 1) \
	_(SEND_BLOCK_ERRS, 2)

/**
 * @brief Определяем константы для статических переменных
 */
enum notify_stat ENUM_INITIALIZER (NOTIFY_STAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_notify_statnames[] = ENUM_STR_INITIALIZER (NOTIFY_STAT);

/**
 * @brief Идентификатор блока статистики для данной подсистемы
 */
static int g_notify_statbase = -1;

/**
 * @brief Сравнение двух обработчиков для сортировки с использованием qsort
 *        и поиска с использованием bsearch
 */
static int
notify_handler_cmp (const void* _a, const void* _b)
{
	const struct NHDL* a = (const struct NHDL*)_a;
	const struct NHDL* b = (const struct NHDL*)_b;

	if (a->code < b->code)
		return -1;

	if (a->code > b->code)
		return +1;

	return 0;
}

void
notify_handler_register (u16 _code, notify_cb _cb)
{
	assert (_cb);

	//
	// Если больше нет слотов для регистрации обработчика, то увеличиваем
	// размер массива с шагом NHS_DEFAULT_SIZE
	//
	if (g_nhdls_cnt == g_nhdls_len)
	{
		g_nhdls_len += NHS_DEFAULT_SIZE;
		g_nhdls = xrealloc (g_nhdls, sizeof (struct NHDL)*g_nhdls_len);
	}

	//
	// Регистрируем новый обработчик
	//
	g_nhdls[g_nhdls_cnt].code = _code;
	g_nhdls[g_nhdls_cnt].cb   = _cb;
	++g_nhdls_cnt;

	//
	// Сортируем обработчики по коду для быстрого поиска
	//
	if (g_nhdls_cnt > 1)
		qsort (g_nhdls, g_nhdls_cnt, sizeof (struct NHDL), notify_handler_cmp);
}

/**
 * @brief Обработчик уведомлений по умолчанию
 */
static void
notify_handler_default (struct iproto* _req)
{
	assert (_req);

	say_warn ("%s: unknown NOTIFY with code %"PRIu16, __func__, _req->msg_code);
}

/**
 * @brief Найти обработчик для заданного кода уведомления
 */
static notify_cb
notify_handler_find (u16 _code)
{
	if (g_nhdls_cnt > 0)
	{
		assert (g_nhdls);

		struct NHDL fhdl = {_code, NULL};
		const struct NHDL* hdl = bsearch (&fhdl, g_nhdls, g_nhdls_cnt,
										  sizeof (struct NHDL),
										  notify_handler_cmp);
		if (hdl)
		{
			assert ((hdl->code == _code) && hdl->cb);
			return hdl->cb;
		}
	}

	return notify_handler_default;
}

/**
 * @brief Обработчик входящих блоков, содержащих @a iproto уведомления
 */
static void
notify_acceptor (const void* _buf, ssize_t _len, void* _data _unused_)
{
	//
	// Число обработанных уведомлений блока
	//
	u16 mcount = 0;

	//
	// При чтении данных из буфера тоже могут возникать исключения, поэтому
	// делаем это в блоке try/catch. Это фатальная ошибка, поэтому обработку
	// блока завершаем
	//
	@try
	{
		//
		// Буфер для разбора и контроля размеров уведомлений
		//
		struct vbuf buf;
		vbuf_ro (&buf, _buf, _len);
		while (vbuf_len (&buf) > 0)
		{
			//
			// Очередное уведомление
			//
			struct iproto* msg = vbuf_read_bytes (&buf, sizeof (struct iproto));
			//
			// ... и его данные
			//
			(void)vbuf_read_bytes (&buf, msg->data_len);

			//
			// Ищем обработчик уведомления, если его нет, то сообщение
			// выбрасываем
			//
			notify_cb cb = notify_handler_find (msg->msg_code);
			if (!cb)
			{
				say_debug ("%s: discard UDP notify:%"PRIu16, __func__, msg->msg_code);
				continue;
			}

			//
			// Обрабатываем уведомление с перехватом исключений. Исключение
			// в одном обработчике не должно прерывать обработку остальных
			// уведомлений в блоке
			//
			@try
			{
				cb (msg);
			}
			@catch (IProtoError* e)
			{
				say_error ("%s: reason[%"PRIu32": %s]: '%s'",
						   __func__, [e code], errcode_desc ([e code]), [e reason]);
				[e release];
			}
			@catch (Error* e)
			{
				say_error ("%s: reason: '%s'", __func__, [e reason]);
				[e release];
			}
			@catch (...)
			{
				say_error ("%s: reason: '%s'", __func__, "unknown error");
			}

			//
			// Общее число уведомлений блока
			//
			++mcount;
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s: reason[%"PRIu32": %s]: '%s'",
				   __func__, [e code], errcode_desc ([e code]), [e reason]);
		[e release];
	}
	@catch (Error* e)
	{
		say_error ("%s: reason: '%s'", __func__, [e reason]);
		[e release];
	}
	@catch (...)
	{
		say_error ("%s: reason: '%s'", __func__, "unknown error");
	}

	//
	// Выводим сообщение о числе уведомлений в блоке
	//
	say_debug ("%s: got %"PRIu32" UDP notify messages", __func__, mcount);
}

/**
 * @brief Запланированная принудительная рассылка блока уведомлений
 *
 * В данном случае запускаем принудительную отправку с "размазыванием" по циклу
 * обработки событий, чтобы уменьшить нагрузку на один цикл обработки событий
 * от фоновой задачи.
 */
static void
notify_flush_cb (ev_io* _w, int _revents _unused_)
{
	assert (_w);

	struct iproto hdr = {.data_len = 0};
	notify (&hdr, NULL, 0);
}

/**
 * @brief Перезагрузка конфигурации
 */
static void
notify_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	//
	// Сбрасываем список адресов пиров
	//
	free (g_peer_addrs);
	g_peer_addrs = NULL;

	//
	// Останавливаем обработчик входящих сообщений
	//
	if (g_notify_handler)
	{
		fiber_cancel (g_notify_handler);
		g_notify_handler = nil;
	}

	//
	// Закрываем сокет отправки сообщений
	//
	if (g_sock >= 0)
	{
		ev_io_stop (&g_flush_ev);
		close (g_sock);
		g_sock = -1;
	}

	//
	// Запуск подсистемы возможен только для основного процесса, чтобы startup
	// и standby/* режимы не засирали логи и не перехватывали сокет получения
	// сообщений у primary-процесса)
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return;

	//
	// Открываем сокет оправки сообщений
	//
	g_sock = socket (PF_INET, SOCK_DGRAM, 0);
	if (g_sock < 0)
	{
		say_error ("%s: can't open UDP socket for notifies", __func__);
		return;
	}

	//
	// Настраиваем возможность запуска принудительной отправки блоков
	// по готовности сокета
	//
	ev_io_init (&g_flush_ev, notify_flush_cb, g_sock, EV_WRITE);

	//
	// Запускаем fiber обработки уведомлений от других инстансов
	//
	// Поскольку на одном адресе и порту могут висеть обработчики и
	// TCP и UDP сообщений параллельно, то используем для получения
	// уведомлений тот же адрес и порт, что и для обработчика
	// остальных @a iproto запросов
	//
#if CFG_primary_addr
	if (_new->primary_addr)
		g_notify_handler = fiber_create ("notify/receiver", udp_acceptor, _new->primary_addr,
										 notify_acceptor, NULL);
#endif
}

/**
 * @brief Общий размер блока в очереди
 */
#define BLK_SIZE(_blk) ((int)(sizeof (*(_blk)) + *(_blk)))

/**
 * @brief Нить рассылки блоков в виде UDP-пакетов из очереди получателям
 *
 * Нить выполняет отправку всех блоков из очереди и завершается. В режиме
 * "размазывания" в очередь в процессе отправки могут добавляться новые блоки
 * и нить будет работать пока все не отправит. Это нормально, так и задумано.
 *
 * Нить запускается строго после завершения шага накопления уведомлений. При
 * принудительной отправке без "размазывания", если накоплено уведомлений больше,
 * чем может вместить буфер сокета, нить автоматически переходит в режим
 * "размазывания", и часть сообщений при завершении работы программы может быть
 * потеряна. Считаем данный размен приемлемым. Проблемы могут возникнуть только
 * при очень большом количестве шардов, для которых данный инстанс является
 * лидером.
 */
static void
block_send_fb (va_list _ap)
{
	//
	// Признак синхронной или асинхронной отправки блоков
	//
	const void* w = va_arg (_ap, void*);

	//
	// Устанавливаем признак работы нити
	//
	g_block_send_fb = fiber;

	//
	// Пока не пуста очередь блоков для отправки
	//
	while (vbuf_len (&g_block_queue) != 0)
	{
		//
		// В очереди должен находиться как минимум один полный блок
		//
		assert (vbuf_len (&g_block_queue) > (int)sizeof (u32));
		assert (vbuf_len (&g_block_queue) >= BLK_SIZE ((u32*)g_block_queue.ptr));

		//
		// Проверяем что сокет открыт. Если сокет закрыт, то нить просто
		// синхронно очистит всю очередь и завершится
		//
		if (g_sock >= 0)
		{
			//
			// Проходим по всему списку инстансов в конфигурации
			//
			for (u8 i = 0; i < cfg_peers_count ();)
			{
				//
				// Себе уведомления не отправляем
				//
				if ((i + 1) != cfg_hostname_id ())
				{
					//
					// Если не задана отправка блоков без ожидания то ждём пока
					// сокет не будет готов для записи. Помимо собственно ожидания
					// готовности сокета это:
					//    1) даёт возможность поработать другим нитям параллельно
					//       отправке блоков
					//    2) делает нагрузку на сеть более равномерной и даёт
					//       возможность получателям блоков обработать их все
					//       за счёт перерывов между отправкой блоков (особенно
					//       актуально может быть если на сервисы идёт большой
					//       поток блоков от множества инстансов и если не
					//       делать перерывы, то часть блоков может оказаться
					//       отброшенной на уровне ядра из-за переполнения
					//       буфера принимающего сокета)
					//
					// То есть в режиме "размазывания" у нас здесь получается
					// отправка одного блока одному получателю за один цикл
					// обработки событий. Если размазывания нет, то пишем в
					// буфер сокета всё, что возможно из накопленного
					//
					if ((w != g_block_send_msg_nowait) && (fiber_io_ready (g_sock, EV_WRITE, 0.0) <= 0))
						goto DONE;

					//
					// Если список адресов инстансов пуст, то генерируем его
					//
					if (!g_peer_addrs)
						g_peer_addrs = xcalloc (cfg_peers_count (), sizeof (struct sockaddr_in));

					//
					// Если адрес инстанса ещё не задан
					//
					if (g_peer_addrs[i].sin_family == AF_UNSPEC)
					{
						//
						// Загружаем адрес из конфигурации
						//
						const struct sockaddr_in* addr = peer_addr (cfg_peer_name (i + 1), PORT_PRIMARY);
						if (!addr || (addr->sin_family == AF_UNSPEC))
						{
							say_error ("%s: bad addr for peer '%s'", __func__, cfg_peer_name (i + 1));
							continue;
						}

						//
						// Кэшируем адрес в массиве
						//
						g_peer_addrs[i] = *addr;
					}

					//
					// Начало очередного блока в очереди (пока блок не отправлен
					// всем инстансам его не удаляем и каждый раз указатель берём
					// заново, так как в процессе ожидания готовности сокета очередь
					// могла переехать в другую область памяти)
					//
					u32* block = (u32*)g_block_queue.ptr;

					//
					// Отправляем содержимое блока очередному инстансу без
					// блокировки и не дожидаясь готовности сокета
					//
					ssize_t r = sendto (g_sock, block + 1, *block, MSG_DONTWAIT,
										(struct sockaddr*)&g_peer_addrs[i],
										sizeof (g_peer_addrs[i]));

					//
					// В случае невозможности отправить очередной блок данных
					//
					if (r < 0)
					{
						//
						// Если это реальная ошибка сокета, то чистим очередь и
						// завершаем нить. Пытаться отправить новые блоки
						// бесполезно, а если очередь не чистить, то она будет
						// бесконтрольно расти
						//
						if ((errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
						{
							stat_sum_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
							say_syserror ("%s: can't send block to '%s'", __func__,
										  sintoa (&g_peer_addrs[i], NULL));
							vbuf_reset (&g_block_queue);
							goto DONE;
						}

						//
						// Если нас попросили подождать, то переходим к ожиданию
						// готовности сокета и повторной отправке блока этому же
						// инстансу, то есть включаем режим "размазывания". Ничего
						// лучше мы здесь уже не сделаем
						//
						w = g_block_send_msg;
						continue;
					}
					//
					// Иначе при ошибке EOF для конкретного инстанса сообщаем о
					// ней и продолжаем рассылку для других
					//
					else if (r == 0)
					{
						stat_sum_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
						say_error ("%s: can't send block to '%s' due EOF", __func__,
								   sintoa (&g_peer_addrs[i], NULL));
					}
				}

				//
				// Переходим к отправке блока следующему инстансу
				//
				++i;
			}
		}

		//
		// Блок так или иначе обработан, убираем его из очереди
		//
		vbuf_read_bytes (&g_block_queue, BLK_SIZE ((u32*)g_block_queue.ptr));
	}

DONE:
	g_block_send_fb = nil;
}

/**
 * @brief Запуск или перезапуск подсистемы нотификации
 */
static void
notify_restart (void)
{
	notify_reload (NULL, &cfg);
}

/**
 * @brief Инициализация подсистемы рассылки уведомлений
 */
static void
notify_init ()
{
	//
	// Регистрируем блок переменных для сбора статистики по отправке
	// уведомлений
	//
	g_notify_statbase = stat_register_static ("notify", g_notify_statnames, nelem (g_notify_statnames));

	//
	// Инициализируем глобальную очередь блоков для отправки
	//
	vbuf_rwchunk (&g_block_queue);
}

/**
 * @brief Общий размер iproto сообщения
 */
#define MSG_SIZE(_msg) (sizeof (*(_msg)) + (_msg)->data_len)

void
notify (struct iproto* _hdr, struct iovec* _iov, size_t _iovlen)
{
	assert (vbuf_type (&g_block_queue) == VBUF_TYPE_RWCHUNK);
	assert (!_hdr || (_hdr->data_len == 0) || ((_hdr->data_len > 0) && (MSG_SIZE (_hdr) <= sizeof (g_buf))));

	//
	// Если в буфере нарезки сообщений по размеру UDP-пакетов накоплено какое-то
	// количество сообщений и либо задан запуск отправки сообщений либо новое
	// сообщение не влезает в буфер нарезки
	//
	if ((g_buf_len > 0) && (!_hdr || (_hdr->data_len == 0) || ((g_buf_len + MSG_SIZE (_hdr)) > sizeof (g_buf))))
	{
		//
		// Если есть через что отправлять данные
		//
		if (g_sock >= 0)
		{
			//
			// Помещаем новый блок в очередь отправки сообщений
			//
			vbuf_ensure (&g_block_queue, sizeof (g_buf_len) + g_buf_len + 1);
			vbuf_append (&g_block_queue, &g_buf_len, sizeof (g_buf_len));
			vbuf_append (&g_block_queue, g_buf, g_buf_len);
			//
			// Регистрируем статистику по поставленным в очередь блокам
			//
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_SIZE, g_buf_len);
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_MSGS, g_buf_ntfs);

			//
			// Если задана принудительная отправка сообщений
			//
			// Отправка сообщений запускается только когда закончен полный цикл
			// накопления. И либо все накопленные блоки будут отправлены принудительно,
			// либо все они будут "размазаны" по циклу обработки событий. Таким
			// образом мы делим весь процесс отправки на циклы: накопление с
			// нарезкой сообщений на блоки -> отправка в заданном режиме
			//
			if (!_hdr || (_hdr->data_len == 0))
			{
				//
				// Если задана принудительная отправка сообщений без "размазывания",
				// то останавливаем предыдущий вариант отправки (это возможно только
				// если отправка сейчас выполняется в "размазанном" режиме и ждёт на
				// готовности сокета)
				//
				if (g_block_send_fb && !_hdr)
					fiber_cancel (g_block_send_fb);

				//
				// Если отправка не работала или остановлена, то запускаем её в
				// заданном режиме
				//
				// FIXME: Вся схема с принудительной рассылкой уведомлений сейчас
				//        рассчитана на то, что сигнал придёт когда sender либо
				//        висит на ожидании, либо не запущен. На самом деле
				//        сигнал может придти и между инструкциями в block_send_fb
				//        и в этом случае fiber_cancel будет только выставлять
				//        флаг (сигнал будет обрабатываться в текущем fiber) и
				//        никакой принудительной рассылки не получится. Неприятно,
				//        но в данном случае несмертельно. Однако нужно быть
				//        готовым к тому, что MSG_PING_NL могут "пропадать"
				//
				// FIXME: сам fiber_create из обработчиков сигналов приводит к
				//        созданию пулов памяти, распределению стека и прочим
				//        сложностям, которые плохо совместимы с async-signal-safety.
				//        Расчёт пока на то, что вызов notify будет выполняться
				//        только из "хороших" сигналов нормального завершения,
				//        когда память процесса в рабочем состоянии
				//
				if (!g_block_send_fb)
					fiber_create ("notify/sender", block_send_fb, (void*)(_hdr ? g_block_send_msg : g_block_send_msg_nowait));
			}
		}

		//
		// Выбрасываем уведомления из буфера нарезки в любом случае, не зависимо
		// от того, отправились они или нет. Это нужно, чтобы подсистема работала
		// и при отсутствии соединения и не копила данные без ограничений
		//
		g_buf_len  = 0;
		g_buf_ntfs = 0;
	}

	//
	// Если есть, то добавляем новое уведомление в буфер нарезки
	//
	if (_hdr && (_hdr->data_len > 0))
	{
		memcpy (g_buf + g_buf_len, _hdr, sizeof (*_hdr));
		g_buf_len += sizeof (*_hdr);
		++g_buf_ntfs;

		for (size_t i = 0; i < _iovlen; ++i)
		{
			memcpy (g_buf + g_buf_len, _iov[i].iov_base, _iov[i].iov_len);
			g_buf_len += _iov[i].iov_len;
		}
	}

	//
	// Если буфер не пуст, то настраиваем запуск принудительной рассылки
	// в режиме "размазывания" после передачи управления в цикл обработки
	// событий
	//
	if (g_sock >= 0)
	{
		if (g_buf_len > 0)
			ev_io_start (&g_flush_ev);
		else
			ev_io_stop (&g_flush_ev);
	}
}

//
// Инициализация модуля отправки/получения нотификаций
//
static struct tnt_module g_notify_module =
{
	.name          = "notify",
	.init          = notify_init,
	.restart       = notify_restart,
	.reload_config = notify_reload
};

register_module (g_notify_module)
register_source ()
