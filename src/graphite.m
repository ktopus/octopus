/**
 * @file
 * @brief Подсистема отправки данных в Графит
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <cfg/defs.h>
#include <unistd.h>
#include <net_io.h>
#include <say.h>
#include <stat.h>
#include <fiber.h>
#include <octopus_ev.h>

#include <graphite.h>

/**
 * @brief Максимальный размер отправляемого в Графит UDP-пакета
 */
#define MTU_SIZE (1400)

/**
 * @brief Сокет для отправки UDP-пакетов
 */
static int g_sock = -1;

/**
 * @brief Адрес Графита, куда отправляем пакеты
 */
static struct sockaddr_in g_addr = {0};

/**
 * @name Буфер, в котором накапливаются данные для отправки
 */
/** @{*/
static char g_buf[MTU_SIZE];
static int  g_buf_len  = 0;
static int  g_buf_vars = 0;
/** @}*/

/**
 * @brief Временный буфер для формирования переменной для отправки
 *
 * Делаем его статическим, чтобы не забивать стек. @a g_gvbuf_pfx указывает
 * на первый свободный символ после общего заголовка для всех переменных.
 */
/** {*/
static char g_vbuf[sizeof (g_buf)/4];
static int  g_vbuf_pfx_len = 0;
/** }*/

/**
 * @brief Событие для запуска процедуры принудительной отправки буфера
 */
static ev_io g_flush;

/**
 * @brief Событие для периодической отправки версии
 */
static ev_periodic g_version;

/**
 * @brief Версия octopus в виде числа
 */
long long g_ver = -1;

/**
 * @brief Версия octopus в виде строки
 */
extern const char octopus_bundle_string[];

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики по отправляемым в Графит данным
 *
 * Размер пакета и количество переменных в пакете.
 */
#define GRAPHITE_STAT(_) \
	_(SEND_BLOCK_SIZE, 0) \
	_(SEND_BLOCK_VARS, 1) \
	_(SEND_BLOCK_WBLK, 2) \
	_(SEND_BLOCK_ERRS, 3)

/**
 * @brief Определяем константы для статических переменных
 */
enum graphite_stat ENUM_INITIALIZER (GRAPHITE_STAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_graphite_statnames[] = ENUM_STR_INITIALIZER (GRAPHITE_STAT);

/**
 * @brief Идентификатор блока статистики для данной подсистемы
 */
static int g_graphite_statbase = -1;

/**
 * @brief Нить для отправки данных при занятости сокета
 *
 * FIXME: нужно установить защиту на количество запущенных нитей, чтобы
 *        предотвратить его неограниченный рост.
 */
static void
graphite_send_fb (va_list _ap)
{
	//
	// Буфер для отправки
	//
	const char* sbuf = va_arg (_ap, const char*);
	int         slen = va_arg (_ap, int);
	int         vcnt = va_arg (_ap, int);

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
			say_warn ("%s: can't send packet to '%s', cancelled", __func__,
					  sintoa (&g_addr));
			break;
		}

		//
		// Пишем данные в сокет в неблокирующемся режиме
		//
		ssize_t r = sendto (g_sock, dbuf, slen, MSG_DONTWAIT,
							(struct sockaddr*)&g_addr, sizeof (g_addr));
		//
		// Если все успешно отправлено, то регистрируем статистику и завершаем
		// нить отправки
		//
		if (r > 0)
		{
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_SIZE, slen);
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_VARS, vcnt);
			break;
		}

		//
		// Если возникла ошибка отправки, не связанная с блокировкой сокета
		//
		if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
		{
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
			say_syserror ("%s: can't send packet to '%s'", __func__, sintoa (&g_addr));
			break;
		}

		//
		// В остальных случаях повторяем попытку отправить данные
		//
	}
}

/**
 * @brief Отправить данные в Графит
 *
 * Переменные накапливаются во внутреннем буфере, пока их общий размер не
 * превысит его величину. Отправка пакетов всегда ведётся полными списками
 * переменных. Отправка переменной по частям с разбивкой по пакетам не
 * происходит. Таким образом даже если пакеты теряются в Графит всегда
 * поступают валидные списки переменных и он может показать хотя бы что-то.
 *
 * Для принудительной отправки данных нужно задать @a _vbuf == NULL.
 */
static void
graphite_send (const char* _vbuf, int _vlen)
{
	assert (!_vbuf || ((_vlen > 0) && (_vlen < sizeof (g_buf))));

	//
	// Если есть данные для отправки и либо задана принудительная отправка
	// данных, либо новые данные не влезают в буфер, то отправляем накопленные
	// данные (без присоединения новых, так как нам нужно отправить переменные
	// целиком, а не порубленные на куски между пакетами)
	//
	if ((g_buf_len > 0) && (!_vbuf || ((g_buf_len + _vlen) > sizeof (g_buf))))
	{
		//
		// Если связи нет, то ничего не отправляем
		//
		if (graphite_is_active ())
		{
			//
			// Отправка выполняется в неблокирующемся режиме
			//
			ssize_t r = sendto (g_sock, g_buf, g_buf_len, MSG_DONTWAIT,
								(struct sockaddr*)&g_addr, sizeof (g_addr));

			//
			// Если данные успешно отправлены, то регистрируем статистику по
			// отправленному блоку
			//
			if (r > 0)
			{
				stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_SIZE, g_buf_len);
				stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_VARS, g_buf_vars);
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
					stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
					say_syserror ("%s: can't send packet to '%s'", __func__, sintoa (&g_addr));
				}
				//
				// Иначе запускаем отдельную нить отправки данных по готовности
				// сокета
				//
				else
				{
					stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_WBLK, 1);
					fiber_create ("graphite/send", graphite_send_fb, g_buf, g_buf_len, g_buf_vars);
				}
			}
		}

		//
		// Выбрасываем данные из буфера в любом случае, не зависимо от того,
		// отправились они или нет
		//
		g_buf_len  = 0;
		g_buf_vars = 0;
	}

	//
	// Если есть, то добавляем новые данные в буфер
	//
	if (_vbuf && (_vlen > 0))
	{
		memcpy (g_buf + g_buf_len, _vbuf, _vlen);
		g_buf_len += _vlen;
		++g_buf_vars;
	}

	//
	// Если буфер не пуст и ещё не была запланирована принудительная отправка
	// данных из него, то планируем её
	//
	if (graphite_is_active () && (g_buf_len > 0))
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

/**
 * @brief Запланированная принудительная отправка данных в Графит
 */
static void
graphite_flush_cb (ev_io* _w, int _revents _unused_)
{
	assert (_w);

	graphite_send (NULL, 0);
}

/**
 * @brief Функция периодической отправки версии
 */
static void
graphite_version_cb (ev_periodic* _w _unused_, int _revents _unused_)
{
	if (g_ver > 0)
		graphite_send2 ("version", "version", g_ver);
}

bool
graphite_is_active ()
{
	return (g_sock > -1) && (g_addr.sin_family == AF_INET);
}

void
graphite_send1 (char const* _name, double _value)
{
	int vlen = snprintf (g_vbuf + g_vbuf_pfx_len, sizeof (g_vbuf) - g_vbuf_pfx_len,
						 "%s %.3f %d\n", _name, _value, (u32)ev_now ());
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < sizeof (g_vbuf)))
		graphite_send (g_vbuf, g_vbuf_pfx_len + vlen);
	else
		say_error ("%s: graphite variable '%.*s.%s %.3f %d' doesn't fit into "
				   "buffer with %zu size", __func__, g_vbuf_pfx_len, g_vbuf,
				   _name, _value, (u32)ev_now (), sizeof (g_vbuf));
}

void
graphite_send2 (char const* _base, char const* _name, double _value)
{
	int vlen = snprintf (g_vbuf + g_vbuf_pfx_len, sizeof (g_vbuf) - g_vbuf_pfx_len,
						 "%s.%s %.3f %d\n", _base, _name, _value, (u32)ev_now ());
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < sizeof (g_vbuf)))
		graphite_send (g_vbuf, g_vbuf_pfx_len + vlen);
	else
		say_error ("%s: graphite variable '%.*s.%s.%s %.3f %d' doesn't fit into "
				   "buffer with %zu size", __func__, g_vbuf_pfx_len, g_vbuf,
				   _base, _name, _value, (u32)ev_now (), sizeof (g_vbuf));
}

void
graphite_send3 (char const* _base, char const* _name, char const* _sfx, double _value)
{
	int vlen = snprintf (g_vbuf + g_vbuf_pfx_len, sizeof (g_vbuf) - g_vbuf_pfx_len,
						 "%s.%s.%s %.3f %d\n", _base, _name, _sfx, _value, (u32)ev_now ());
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < sizeof (g_vbuf)))
		graphite_send (g_vbuf, g_vbuf_pfx_len + vlen);
	else
		say_error ("%s: graphite variable '%.*s.%s.%s.%s %.3f %d' doesn't "
				   "fit into buffer with %zu size", __func__, g_vbuf_pfx_len, g_vbuf,
				   _base, _name, _sfx, _value, (u32)ev_now (), sizeof (g_vbuf));
}

/**
 * @brief Перезагрузка конфигурации
 */
static void
graphite_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Каждая перезагрузка конфигурации переоткрывает сокет
	//
	// Вообще-то это не так важно для UDP-соединений, поскольку они не зависят
	// от адреса, но на всякий случай делаем. Вдруг понадобится принудительно
	// переоткрыть сокет не останавливая программу
	//
	if (g_sock > -1)
	{
		if (ev_is_active (&g_flush))
			ev_io_stop (&g_flush);
		close (g_sock);
		g_sock = -1;
	}

	//
	// Преобразуем адрес Графита во внутренний формат
	//
	bool valid = false;
	if (_new->graphite_addr && (_new->graphite_addr[0] != '\0'))
	{
		valid = !atosin (_new->graphite_addr, &g_addr);
		if (!valid)
			say_warn ("%s: '%s' is invalid", __func__, _new->graphite_addr);
	}

	//
	// Заново открываем соединение
	//
	if (valid && (g_sock < 0))
	{
		g_sock = socket (PF_INET, SOCK_DGRAM, 0);
		if (g_sock < 0)
		{
			say_syserror ("%s: can't open UDP socket", __func__);
		}
		else
		{
			ev_io_init (&g_flush, graphite_flush_cb, g_sock, EV_WRITE);
			ev_set_priority (&g_flush, EV_MINPRI);
			graphite_send (NULL, 0);
		}
	}
}

/**
 * @brief Инициализация подсистемы отправки данных в Графит
 */
static void
graphite_init ()
{
	//
	// Один раз в самом начале пытаемся инициализировать версию. Если не
	// получилось, то пытаться бессмыслено
	//
	g_ver = atoll (octopus_bundle_string);

	//
	// Имя машины, на которой запущен инстанс
	//
	char hostname[65] = {};
	if (gethostname (hostname, sizeof (hostname)) < 0)
		strcpy (hostname,  "unknown");

	//
	// Адрес, на котором инстанс слушает входящие @a iproto запросы (для
	// идентификации инстанса в рамках машины)
	//
	char* addr = NULL;
#if CFG_primary_addr
	addr = cfg.primary_addr;
#endif

	//
	// Выводим в буфер для форматирования переменных общий префикс
	//
	static const char g_pfx[] = "my.octopus4.";
	g_vbuf_pfx_len = snprintf (g_vbuf, sizeof (g_vbuf) - 1, "%s%s%s%s%s.",
							   g_pfx, hostname, addr ? ":" : "",
							   addr ?: "", cfg.custom_proc_title ?: "");
	//
	// Если префикс получился больше четверти размера буфера для переменной, то
	// используем вместо него префикс g_pfx + pid, чтобы хоть как-то различать
	// переменные отдельных инстансов
	//
	if (g_vbuf_pfx_len > (sizeof (g_vbuf)/4))
		g_vbuf_pfx_len = snprintf (g_vbuf, sizeof (g_vbuf) - 1, "%s.%d.",
								   g_pfx, (int)getpid ());

	//
	// Заменяем недопустимые символы в префиксе на '_' (без последней точки)
	//
	for (int i = sizeof (g_pfx) - 1; i < (g_vbuf_pfx_len - 1); ++i)
	{
		switch (g_vbuf[i])
		{
			case ' ':
			case '.':
			case '(':
			case ')':
				g_vbuf[i] = '_';
				break;

			default:
				break;
		}
	}

	//
	// Регистрируем блок переменных для сбора статистики
	//
	g_graphite_statbase = stat_register_static ("graphite", g_graphite_statnames,
												nelem (g_graphite_statnames));

	//
	// Перезагружаем конфигурацию
	//
	graphite_reload (NULL, &cfg);

	//
	// Настраиваем возможность запуска принудительной отправки буфера
	//
	ev_prepare_init (&g_flush, graphite_flush_cb);

	//
	// Запускаем периодическую отправку версии в конце каждой минуты
	// реальной шкалы времени
	//
	ev_periodic_init (&g_version, graphite_version_cb, 59.999, 60, 0);
	ev_periodic_start (&g_version);
}

static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_graphite_module =
{
	.depend_on     = g_module_depend_on,
	.init          = graphite_init,
	.reload_config = graphite_reload
};

register_module (g_graphite_module)
register_source ()
