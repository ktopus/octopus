/**
 * @file
 * @brief Реализация подсистемы отправки данных в Графит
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
#include <octopus_ev.h>

#include <graphite.h>

/**
 * @brief Максимальный размер отправляемого в Графит UDP-пакета
 */
#define MTU_SIZE (1400)

/**
 * @brief Сокет для отправки UDP-пакетов
 */
static int g_gsock = -1;

/**
 * @brief Адрес Графита, куда отправляем пакеты
 */
static struct sockaddr_in g_gaddr = {};

/**
 * @name Буфер, в котором накапливаются данные для отправки
 */
/** @{*/
static char g_gbuf[MTU_SIZE];
static int  g_gbuf_len  = 0;
static int  g_gbuf_vars = 0;
/** @}*/

/**
 * @brief Временный буфер для формирования переменной для отправки
 *
 * Делаем его статическим, чтобы не забивать стек. @a g_gvbuf_pfx указывает
 * на первый свободный символ после общего заголовка для всех переменных.
 */
/** {*/
static char g_gvbuf[sizeof (g_gbuf)/4];
static char g_gvbuf_pfx_len = 0;
/** }*/

/**
 * @brief Событие для запуска процедуры принудительной отправки буфера
 */
static ev_prepare g_ev_gflush;

/**
 * @brief Событие для периодической отправки версии
 */
static ev_periodic g_ev_gversion;

/**
 * @brief Версия octopus в виде числа
 */
long long g_gver = -1;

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
	_(SEND_BLOCK_VARS, 1)

/**
 * @brief Определяем числовые значения имён статистических переменных
 */
enum graphite_stat ENUM_INITIALIZER (GRAPHITE_STAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_graphite_statnames[] = ENUM_STR_INITIALIZER (GRAPHITE_STAT);

/**
 * @brief Идентификатор блока переменных
 */
static int g_graphite_statbase = -1;

/**
 * @brief Отправить данные в Графит
 *
 * Данные накапливаются во внутреннем буфере, пока их размер не превысит его
 * величину. Отправка данных всегда ведётся полными списками переменных. Отправка
 * переменной по частям с разбивкой по пакетам не происходит. Таким образом
 * даже если пакеты теряются в Графит всегда поступают валидные списки переменных
 * и он может показать хотя бы что-то.
 *
 * Для принудительной отправки данных нужно задать @a _vbuf == NULL.
 */
static void
graphite_send (const char* _vbuf, int _vlen)
{
	assert (!_vbuf || ((_vlen > 0) && (_vlen < sizeof (g_gbuf))));

	//
	// Если есть данные для отправки и либо задана принудительная отправка
	// данных, либо новые данные не влезают в буфер, то отправляем накопленные
	// данные (без присоединения новых, так как нам нужно отправить переменные
	// целиком, а не порубленные на куски между пакетами)
	//
	if ((g_gbuf_len > 0) && (!_vbuf || ((g_gbuf_len + _vlen) > sizeof (g_gbuf))))
	{
		//
		// Если связи нет, то ничего не отправляем
		//
		if (graphite_is_active ())
		{
			//
			// Отправка выполняется в неблокирующем режиме
			//
			sendto (g_gsock, g_gbuf, g_gbuf_len, MSG_DONTWAIT,
					(struct sockaddr*)&g_gaddr, sizeof (g_gaddr));

			//
			// Регистрируем статистику по отправленному блоку
			//
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_SIZE, g_gbuf_len);
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_VARS, g_gbuf_vars);
		}

		//
		// Выбрасываем данные из буфера в любом случае, не зависимо от того,
		// отправились они или нет
		//
		g_gbuf_len  = 0;
		g_gbuf_vars = 0;
	}

	//
	// Если есть, то добавляем новые данные в буфер
	//
	if (_vbuf && (_vlen > 0))
	{
		memcpy (g_gbuf + g_gbuf_len, _vbuf, _vlen);
		g_gbuf_len += _vlen;
		++g_gbuf_vars;
	}

	//
	// Если буфер не пуст и ещё не была запланирована принудительная отправка
	// данных из него, то планируем её
	//
	if ((g_gbuf_len > 0) && !ev_is_active (&g_ev_gflush))
		ev_prepare_start (&g_ev_gflush);
}

/**
 * @brief Запланированная принудительная отправка данных в Графит
 */
static void
graphite_flush_cb (ev_prepare* _w, int _revents _unused_)
{
	assert (_w);
	ev_prepare_stop (_w);

	graphite_send (NULL, 0);
}

/**
 * @brief Функция периодической отправки версии
 */
static void
graphite_version_cb (ev_periodic* _w _unused_, int _revents _unused_)
{
	if (g_gver > 0)
		graphite_send2 ("version", "version", g_gver);
}

bool
graphite_is_active ()
{
	return (g_gsock > -1) && (g_gaddr.sin_family == AF_INET);
}

void
graphite_send1 (char const* _name, double _value)
{
	int vlen = snprintf (g_gvbuf + g_gvbuf_pfx_len, sizeof (g_gvbuf) - g_gvbuf_pfx_len,
						 "%s %.3f %d\n", _name, _value, (u32)ev_now ());
	graphite_send (g_gvbuf, g_gvbuf_pfx_len + vlen);
}

void
graphite_send2 (char const* _base, char const* _name, double _value)
{
	int vlen = snprintf (g_gvbuf + g_gvbuf_pfx_len, sizeof (g_gvbuf) - g_gvbuf_pfx_len,
						 "%s.%s %.3f %d\n", _base, _name, _value, (u32)ev_now ());
	graphite_send (g_gvbuf, g_gvbuf_pfx_len + vlen);
}

void
graphite_send3 (char const* _base, char const* _name, char const* _sfx, double _value)
{
	int vlen = snprintf (g_gvbuf + g_gvbuf_pfx_len, sizeof (g_gvbuf) - g_gvbuf_pfx_len,
						 "%s.%s.%s %.3f %d\n", _base, _name, _sfx, _value, (u32)ev_now ());
	graphite_send (g_gvbuf, g_gvbuf_pfx_len + vlen);
}

/**
 * @brief Перезагрузить конфигурацию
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
	if (g_gsock > -1)
	{
		close (g_gsock);
		g_gsock = -1;
	}

	//
	// Преобразуем адрес Графита во внутренний формат
	//
	bool valid = false;
	if (_new->graphite_addr && (_new->graphite_addr[0] != '\0'))
	{
		valid = !atosin (_new->graphite_addr, &g_gaddr);
		if (!valid)
			say_warn ("%s: '%s' is invalid", __func__, _new->graphite_addr);
	}

	//
	// Заново открываем соединение
	//
	if (valid && (g_gsock < 0))
	{
		g_gsock = socket (PF_INET, SOCK_DGRAM, 0);
		if (g_gsock < 0)
			say_syserror ("%s: can't open UDP socket", __func__);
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
	g_gver = atoll (octopus_bundle_string);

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
	static const char g_pfx[] = "my.octopus.";
	g_gvbuf_pfx_len = snprintf (g_gvbuf, sizeof (g_gvbuf) - 1, "%s%s%s%s%s.", g_pfx,
							hostname, addr ? ":" : "", addr ?: "", cfg.custom_proc_title ?: "");
	//
	// Если префикс получился больше четверти размера буфера для переменной, то
	// используем вместо него префикс g_pfx + pid, чтобы хоть как-то различать
	// переменные
	//
	if (g_gvbuf_pfx_len > (sizeof (g_gvbuf)/4))
		g_gvbuf_pfx_len = snprintf (g_gvbuf, sizeof (g_gvbuf) - 1, "%s.%d.", g_pfx, (int)getpid ());

	//
	// Заменяем недопустимые символы в префиксе на '_' (без последней точки)
	//
	for (int i = sizeof (g_pfx) - 1; i < (g_gvbuf_pfx_len - 1); ++i)
	{
		switch (g_gvbuf[i])
		{
			case ' ':
			case '.':
			case '(':
			case ')':
				g_gvbuf[i] = '_';
				break;

			default:
				break;
		}
	}

	//
	// Регистрируем блок переменных для сбора статистики
	//
	g_graphite_statbase = stat_register_static ("graphite", g_graphite_statnames, nelem (g_graphite_statnames));

	//
	// Перезагружаем конфигурацию
	//
	graphite_reload (NULL, &cfg);

	//
	// Настраиваем возможность запуска принудительной отправки буфера
	//
	ev_prepare_init (&g_ev_gflush, graphite_flush_cb);

	//
	// Запускаем периодическую отправку версии в конце каждой минуты
	// реальной шкалы времени
	//
	ev_periodic_init (&g_ev_gversion, graphite_version_cb, 59.999, 60, 0);
	ev_periodic_start (&g_ev_gversion);
}

static struct tnt_module g_graphite_module =
{
	.name          = "graphite",
	.init          = graphite_init,
	.reload_config = graphite_reload
};

register_module (g_graphite_module)
register_source ()
