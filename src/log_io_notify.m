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
#include <net_io.h>

#include <log_io.h>
#include <log_io_nofify.h>

/**
 * @brief Максимальный размер отправляемого UDP-пакета
 */
#define MTU_SIZE (1400)

/**
 * @brief Сокет для рассылки UDP-пакетов
 */
static int g_sock = -1;

/**
 * @name Буфер, в котором накапливаются данные для отправки
 */
/** @{*/
static char g_buf[MTU_SIZE];
static int  g_buf_len  = 0;
static int  g_buf_ntfs = 0;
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
 * @brief Событие для запуска процедуры принудительной рассылки
 */
static ev_io g_flush;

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
 * Размер пакета и количество уведомлений в пакете.
 */
#define NOTIFY_STAT(_) \
	_(SEND_BLOCK_SIZE   , 0) \
	_(SEND_BLOCK_MSGS   , 1) \
	_(SEND_BLOCK_DELAYED, 2) \
	_(SEND_BLOCK_ERRS   , 3)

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
 * @brief Обработчик входящих UDP-пакетов, содержащих @a iproto уведомления
 */
static void
notify_hadler (void* _buf, ssize_t _len, void* _revents _unused_)
{
	//
	// Число обработанных уведомлений пакета
	//
	u16 mcount = 0;

	//
	// При чтении данных из буфера тоже могут возникать исключения, поэтому
	// делаем это в блоке try/catch. Это фатальная ошибка, поэтому обработку
	// пакета завершаем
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
			// уведомлений пакета
			//
			@try
			{
				cb (msg);
			}
			@catch (IProtoError* e)
			{
				say_error ("%s: reason[%"PRIu32": %s]: '%s'",
						   __func__, e->code, errcode_desc (e->code), [e reason]);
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
			// Общее число уведомлений пакета
			//
			++mcount;
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s: reason[%"PRIu32": %s]: '%s'",
				   __func__, e->code, errcode_desc (e->code), [e reason]);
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
	// Выводим общее сообщение о числе уведомлений в пакете
	//
	say_debug ("%s: got %"PRIu32" UDP notify messages", __func__, mcount);
}

/**
 * @brief Запланированная принудительная рассылка пакета уведомлений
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
notify_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new _unused_)
{
	//
	// Сбрасываем список адресов пиров
	//
	free (g_peer_addrs);
	g_peer_addrs = NULL;
}

/**
 * @brief Инициализация подсистемы рассылки уведомлений
 */
static void
notify_init ()
{
	//
	// Открываем сокет для рассылки уведомлений
	//
	g_sock = socket (PF_INET, SOCK_DGRAM, 0);
	if (g_sock < 0)
		panic ("%s: can't open UDP socket for notifies", __func__);

	//
	// Регистрируем блок переменных для сбора статистики по отправке
	// уведомлений
	//
	g_notify_statbase = stat_register_static ("notify", g_notify_statnames, nelem (g_notify_statnames));

	//
	// Настраиваем возможность запуска принудительной отправки пакета
	//
	ev_io_init (&g_flush, notify_flush_cb, g_sock, EV_WRITE);
	ev_set_priority (&g_flush, EV_MINPRI);

	//
	// Запускаем нить обработки уведомлений от других инстансов
	//
	// Поскольку на одном адресе и порту могут висеть обработчики и
	// TCP и UDP сообщений параллельно, то используем для получения
	// уведомлений тот же адрес и порт, что и для обработчика
	// остальных @a iproto запросов
	//
#if CFG_primary_addr
	if (cfg.primary_addr)
		fiber_create ("notify/receiver", udp_server, cfg.primary_addr, notify_hadler, NULL, NULL);
#endif
}

/**
 * @brief Нить для отправки данных при занятости сокета
 *
 * FIXME: нужно установить защиту на количество запущенных нитей, чтобы
 *        предотвратить его неограниченный рост.
 */
static void
notify_send_fb (va_list _ap)
{
	//
	// Буфер для отправки
	//
	const char* sbuf = va_arg (_ap, const char*);
	int         slen = va_arg (_ap, int);
	int         ntfs = va_arg (_ap, int);
	//
	// Адрес для отправки
	//
	struct sockaddr_in addr = *va_arg (_ap, struct sockaddr_in*);

	//
	// Копируем его локально
	//
	char* dbuf = memcpy (palloc (fiber->pool, slen), sbuf, slen);

	//
	// Пока данные не будут отправлены или ожидание отправки не будет
	// прервано
	//
	for (;;)
	{
		//
		// Ждём готовности сокета для отправки данных. Если ожидание прервано,
		// или завершилось таймаутом, то выходим
		//
		if (fiber_io_ready (g_sock, EV_WRITE, 0.0) <= 0)
		{
			say_warn ("%s: can't send notify to '%s', cancelled", __func__,
					  sintoa (&addr));
			break;
		}

		//
		// Пишем данные в сокет в неблокирующемся режиме
		//
		ssize_t r = sendto (g_sock, dbuf, slen, MSG_DONTWAIT,
							(struct sockaddr*)&addr, sizeof (addr));
		//
		// Если все успешно отправлено, то регистрируем статистику и завершаем
		// нить отправки
		//
		if (r > 0)
		{
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_SIZE, slen);
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_MSGS, ntfs);
			break;
		}

		//
		// Если возникла ошибка отправки, не связанная с блокировкой сокета
		//
		if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
		{
			stat_aggregate_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
			say_syserror ("%s: can't send notify to '%s'", __func__, sintoa (&addr));
			break;
		}

		//
		// В остальных случаях повторяем попытку отправить данные
		//
	}
}

/**
 * @brief Общий размер iproto сообщения
 */
#define MSG_SIZE(_msg) (sizeof (*(_msg)) + (_msg)->data_len)

void
notify (struct iproto* _hdr, struct iovec* _iov, size_t _iovlen)
{
	assert (!_hdr || ((_hdr->data_len > 0) && (MSG_SIZE (_hdr) < sizeof (g_buf))));

	//
	// Если есть уведомления для отправки и либо задана принудительная отправка,
	// либо новое уведомление не влезает в буфер, то отправляем накопленные
	// уведомления (без присоединения нового, так как нам нужно отправить
	// уведомления целиком, а не порубленные на куски между пакетами)
	//
	if ((g_buf_len > 0) && (!_hdr || ((g_buf_len + MSG_SIZE (_hdr)) > sizeof (g_buf))))
	{
		//
		// Если есть через что отправлять данные
		//
		if (g_sock >= 0)
		{
			//
			// Проходим по всему списку инстансов в конфигурации
			//
			for (u8 i = 0; i < cfg_peers_count (); ++i)
			{
				//
				// Себе уведомления не отправляем
				//
				if ((i + 1) == cfg_hostname_id ())
					continue;

				//
				// При первом проходе генерируем список адресов инстансов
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
				// Отправляем накопленные сообщения очередному инстансу без
				// блокировки
				//
				ssize_t r = sendto (g_sock, g_buf, g_buf_len, MSG_DONTWAIT,
									(struct sockaddr*)&g_peer_addrs[i],
									sizeof (g_peer_addrs[i]));

				//
				// Если данные успешно отправлены, то регистрируем статистику по
				// отправленному блоку
				//
				if (r > 0)
				{
					stat_aggregate_static (g_notify_statbase, SEND_BLOCK_SIZE, g_buf_len);
					stat_aggregate_static (g_notify_statbase, SEND_BLOCK_MSGS, g_buf_ntfs);
				}
				//
				// При ошибке отправке данных
				//
				else
				{
					//
					// Если возникла ошибка отправки, не связанная с блокировкой сокета
					//
					if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
					{
						stat_aggregate_static (g_notify_statbase, SEND_BLOCK_ERRS, 1);
						say_syserror ("%s: can't send notify to '%s'", __func__,
									  sintoa (&g_peer_addrs[i]));
					}
					//
					// Иначе запускаем отдельную нить отправки данных по готовности
					// сокета
					//
					else
					{
						stat_aggregate_static (g_notify_statbase, SEND_BLOCK_DELAYED, 1);
						fiber_create ("notify/send", notify_send_fb, g_buf, g_buf_len, g_buf_ntfs, &g_peer_addrs[i]);
					}
				}
			}
		}

		//
		// Выбрасываем данные из буфера в любом случае, не зависимо от того,
		// отправились они или нет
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
	if ((g_sock >= 0) && (g_buf_len > 0))
	{
		if (!ev_is_active (&g_flush))
			ev_io_start (&g_flush);
	}
	else
	{
		if (ev_is_active (&g_flush))
			ev_io_stop (&g_flush);
	}
}

static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_notify_module =
{
	.depend_on     = g_module_depend_on,
	.init          = notify_init,
	.reload_config = notify_reload
};

register_module (g_notify_module)
register_source ()
