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

#include <net_io.h>
#include <say.h>
#include <stat.h>
#include <octopus_ev.h>
#include <tbuf.h>
#include <pickle.h>
#include <net.h>

#include <log_io.h>
#include <log_io_recovery.h>
#include <log_io_nofify.h>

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
 * Очередь глобальная, но управляет ею нить отправки блоков. Очередь
 * представляет собой список блоков, каждый из которых состоит из
 * размера (u32) блока, который служит только для вычитывания блока
 * из очереди и не отправляется и самого блока, который отправляется.
 */
static struct tbuf g_block_queue = TBUF (NULL, 0, NULL);

/**
 * @brief Нить отправки блоков
 */
static Fiber* g_block_send_fb = nil;

/**
 * @brief Сообщение для запуска отправки блоков
 */
static const char* g_block_send_msg = "block/send";

/**
 * @brief Событие для принудительной отправки блока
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
		struct tbuf buf = TBUF (_buf, _len, NULL);
		while (tbuf_len (&buf) > 0)
		{
			//
			// Очередное уведомление
			//
			struct iproto* msg = read_bytes (&buf, sizeof (struct iproto));
			//
			// ... и его данные
			//
			(void)read_bytes (&buf, msg->data_len);

			//
			// Ищем обработчик уведомления, если его нет, то сообщение
			// выбрасываем
			//
			notify_cb cb = notify_handler_find (msg->msg_code);
			if (!cb)
			{
				say_debug ("%s: discard UPD notify:%"PRIu16, __func__, msg->msg_code);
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
 */
static void
notify_flush_cb (ev_io* _w, int _revents _unused_)
{
	assert (_w);

	notify (NULL, NULL, 0);
}

/**
 * @brief Перезагрузка конфигурации
 */
static void
notify_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	//
	// Запуск подсистемы возможен только для основного процесса, чтобы startup
	// и standby/* режимы не засирали логи и не перехватывали сокет получения
	// сообщений у primary)
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return;

	switch (rcvr_mode ())
	{
		case RCVR_MODE_STARTUP:
		case RCVR_MODE_STANDBY_LOCAL:
		case RCVR_MODE_STANDBY_REMOTE:
		case RCVR_MODE_STANDBY_BEHOLDER:
			return;

		default:
			break;
	}

	//
	// Сбрасываем список адресов пиров
	//
	free (g_peer_addrs);
	g_peer_addrs = NULL;

	//
	// Останавливаем обработчик входящий сообщений
	//
	if (g_notify_handler)
	{
		fiber_cancel (g_notify_handler);
		g_notify_handler = nil;
	}

	//
	// Останавливаем сокет отправки сообщений
	//
	if (g_sock >= 0)
	{
		ev_io_stop (&g_flush_ev);
		close (g_sock);
		g_sock = -1;
	}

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
	//
	ev_io_init (&g_flush_ev, notify_flush_cb, g_sock, EV_WRITE);

	//
	// Запускаем нить обработки уведомлений от других инстансов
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
#define BLK_SIZE(_blk) (sizeof (*(_blk)) + *(_blk))

/**
 * @brief Нить отправки блоков из очереди получателям
 */
static void
block_send_fb (va_list _ap _unused_)
{
	//
	// Саязываем глобальную очередь с пулом памяти данной нити
	//
	g_block_queue = TBUF (NULL, 0, fiber->pool);

	//
	// Данный обработчик работает бесконечно (но всё же реализуем возможность
	// его прерывания для порядка)
	//
	palloc_register_gc_root (fiber->pool, &g_block_queue, tbuf_gc);
	for (;;)
	{
		//
		// Если очередь блоков пуста
		//
		if (tbuf_len (&g_block_queue) == 0)
		{
			//
			// Перед тем как встать на ожидание чистим память
			//
			fiber_gc ();

			//
			// Встаём на ожидании новых блоков
			//
			g_block_send_fb = fiber;
			void* w = fiber_yield ();
			assert (!w || (w == (void*)g_block_send_msg));

			//
			// Уходим на отправку новых блоков или на завершение нити
			//
			g_block_send_fb = nil;
			if (!w)
				goto DONE;
		}

		//
		// Если сокет готов к работе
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
					// Ждём пока сокет не будет готов для отправки блоков. Помимо
					// собственно ожидания готовности сокета это:
					//    1) даёт возможность нити отправки уведомлений отправить все
					//       необходимые уведомления и сформировать полный список
					//       блоков в очереди до того, как начнётся реальная отправка
					//    2) даёт возможность поработать другим нитям параллельно
					//       отправке блоков
					//    3) делает нагрузку на сеть более равномерной и даёт
					//       возможность получателям блоков обработать их все
					//       за счёт перерывов между отправкой блоков (особенно
					//       актуально может быть если на сервисы идёт большой
					//       поток блоков от множества инстансов и если не
					//       делать перерывы, то часть блоков может оказаться
					//       отброшенной)
					//
					// То есть у нас здесь получается отправка одного блока
					// одному получателю за один цикл обработки событий
					//
					if (fiber_io_ready (g_sock, EV_WRITE, 0.0) <= 0)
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
					assert (BLK_SIZE (block) <= tbuf_len (&g_block_queue));

					//
					// Отправляем содержимое блока очередному инстансу без
					// блокировки
					//
					ssize_t r = sendto (g_sock, block + 1, *block, MSG_DONTWAIT,
										(struct sockaddr*)&g_peer_addrs[i],
										sizeof (g_peer_addrs[i]));

					//
					// Если нас попросили подождать, то снова переходим к ожиданию
					// готовности сокета и повторной отправке блока этому же инстансу
					//
					if ((r < 0) && ((errno == EINTR) || (errno == EAGAIN) || (errno == EWOULDBLOCK)))
						continue;

					//
					// При ошибках сообщаем о них
					//
					if (r == 0)
					{
						stat_sum_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
						say_error ("%s: can't send block to '%s' due EOF", __func__,
								   sintoa (&g_peer_addrs[i], NULL));
					}
					else if (r < 0)
					{
						stat_sum_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
						say_syserror ("%s: can't send block to '%s'", __func__,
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
		assert (tbuf_len (&g_block_queue) > sizeof (u32));
		read_bytes (&g_block_queue, BLK_SIZE ((u32*)g_block_queue.ptr));
	}

DONE:
	palloc_unregister_gc_root (fiber->pool, &g_block_queue);
	g_block_queue = TBUF (NULL, 0, NULL);
}

void
notify_restart (void)
{
	notify_reload (&cfg, &cfg);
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
	// Запускаем нить отправки блоков
	//
	fiber_create ("notify/sender", block_send_fb);
}

/**
 * @brief Общий размер iproto сообщения
 */
#define MSG_SIZE(_msg) (sizeof (*(_msg)) + (_msg)->data_len)

void
notify (struct iproto* _hdr, struct iovec* _iov, size_t _iovlen)
{
	assert (!_hdr || ((_hdr->data_len > 0) && (MSG_SIZE (_hdr) <= sizeof (g_buf))));

	//
	// Если есть уведомления для отправки и либо задана принудительная отправка,
	// либо новое уведомление не влезает в буфер, то отправляем накопленные
	// уведомления (без присоединения нового, так как нам нужно отправить
	// уведомления целиком, а не порубленные на куски между блоками)
	//
	if ((g_buf_len > 0) && (!_hdr || ((g_buf_len + MSG_SIZE (_hdr)) > sizeof (g_buf))))
	{
		//
		// Если есть через что отправлять данные
		//
		if (g_sock >= 0)
		{
			//
			// Помещаем блок в очередь
			//
			assert (g_block_queue.pool);
			tbuf_ensure (&g_block_queue, sizeof (g_buf_len) + g_buf_len);
			tbuf_append (&g_block_queue, &g_buf_len, sizeof (g_buf_len));
			tbuf_append (&g_block_queue, g_buf, g_buf_len);

			//
			// Если нить отправки блоков простаивает, то снимаем её с ожидания.
			// Для гарантии того, что пока нить не начала работу новые блоки в
			// очередь не добавляются используем fiber_resume, а не fiber_wake
			//
			if (g_block_send_fb)
				fiber_resume (g_block_send_fb, (void*)g_block_send_msg);

			//
			// Регистрируем статистику по поставленным в очередь блокам
			//
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_SIZE, g_buf_len);
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_MSGS, g_buf_ntfs);
		}

		//
		// Выбрасываем уведомления из буфера в любом случае, не зависимо от
		// того, отправились они или нет. Это нужно, чтобы подсистема работала
		// и при отсутствии соединения
		//
		g_buf_len  = 0;
		g_buf_ntfs = 0;
	}

	//
	// Если есть, то добавляем новое уведомление в буфер
	//
	if (_hdr)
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
	// Если буфер не пуст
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
// Данный модуль не имеет имени и запускается только при полной инициализации
// основного процесса
//
static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_notify_module =
{
	.depend_on     = g_module_depend_on,
	.init          = notify_init,
	.reload_config = notify_reload
};

register_module (g_notify_module)
register_source ()
