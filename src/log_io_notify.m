/**
 * @file
 * @brief Реализация подсистемы отправки нотификаций на инстансы
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <cfg/defs.h>
#include <unistd.h>
#include <net_io.h>
#include <say.h>
#include <stat.h>
#include <octopus_ev.h>

#include <log_io.h>
#include <log_io_nofify.h>

/**
 * @brief Максимальный размер отправляемого UDP-пакета
 */
#define MTU_SIZE (1400)

/**
 * @brief Сокет для отправки UDP-пакетов
 */
static int g_sock = -1;

/**
 * @name Буфер, в котором накапливаются данные для отправки
 */
/** @{*/
static char g_buf[MTU_SIZE];
static int  g_buf_len = 0;
/** @}*/

/**
 * @name Список адресов пиров для отправки сообщений
 *
 * Общее число пиров всегда равно cfg_peers_count ().
 */
/** @{*/
struct sockaddr_in* g_peer_addrs = NULL;
/** @}*/

/**
 * @brief Событие для запуска процедуры принудительной отправки буфера
 */
static ev_check g_flush;

/**
 * @brief Запланированная принудительная отправка данных в Графит
 */
static void
notify_flush_cb (ev_check* _w, int _revents _unused_)
{
	assert (_w);
	ev_check_stop (_w);

	notify (NULL, NULL, 0);
}

/**
 * @brief Перезагрузить конфигурацию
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
 * @brief Инициализация подсистемы отправки данных в Графит
 */
static void
notify_init ()
{
	//
	// Открываем сокет для рассылки сообщений
	//
	g_sock = socket (PF_INET, SOCK_DGRAM, 0);
	if (g_sock < 0)
		panic ("%s: can't open notify UDP socket", __func__);

	//
	// Настраиваем возможность запуска принудительной отправки буфера
	//
	ev_check_init (&g_flush, notify_flush_cb);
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
	// Если есть данные для отправки и либо задана принудительная отправка
	// данных, либо новые данные не влезают в буфер, то отправляем накопленные
	// данные (без присоединения новых, так как нам нужно отправить переменные
	// целиком, а не порубленные на куски между пакетами)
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
				// Себя пропускаем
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
					// Запоминаем адрес в массиве
					//
					g_peer_addrs[i] = *addr;
				}

				//
				// Отправляем накопленные данные конкретному инстансу
				//
				sendto (g_sock, g_buf, g_buf_len, MSG_DONTWAIT,
						(struct sockaddr*)&g_peer_addrs[i],
						sizeof (g_peer_addrs[i]));
			}
		}

		//
		// Выбрасываем данные из буфера в любом случае, не зависимо от того,
		// отправились они или нет
		//
		g_buf_len = 0;
	}

	//
	// Если есть, то добавляем новые данные в буфер
	//
	if (_hdr)
	{
		memcpy (g_buf + g_buf_len, _hdr, sizeof (*_hdr));
		g_buf_len += sizeof (*_hdr);

		for (size_t i = 0; i < _iovlen; ++i)
		{
			memcpy (g_buf + g_buf_len, _iov[i].iov_base, _iov[i].iov_len);
			g_buf_len += _iov[i].iov_len;
		}
	}

	//
	// Если буфер не пуст и ещё не была запланирована принудительная отправка
	// данных из него, то планируем её
	//
	if ((g_buf_len > 0) && !ev_is_active (&g_flush))
		ev_check_start (&g_flush);
}

static struct tnt_module g_notify_module =
{
	.name          = "log_io_notify",
	.init          = notify_init,
	.reload_config = notify_reload
};

register_module (g_notify_module)
register_source ()
