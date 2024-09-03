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
#include <tbuf.h>
#include <pickle.h>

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
static u32  g_buf_len  = 0;
static u32  g_buf_vars = 0;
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
 * @brief Очередь пакетов для отправки
 *
 * Очередь глобальная, но управляет ею нить отправки пакетов. Очередь
 * представляет собой список пакетов, каждый из которых состоит из
 * размера (u32) пакета и самого пакета, который отправляется.
 */
static struct tbuf g_block_queue = TBUF (NULL, 0, NULL);

/**
 * @brief Нить отправки пакетов
 */
static Fiber* g_block_send_fb = nil;

/**
 * @brief Сообщение для запуска отправки пакетов
 */
static const char* g_block_msg = "block/send";

/**
 * @brief Событие для запуска процедуры принудительной отправки буфера
 */
static ev_prepare g_flush;

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики по отправляемым в Графит данным
 *
 * Размер пакета, количество сообщений в пакете и количество пакетов,
 * не отправленных из-за ошибок.
 */
#define GRAPHITE_STAT(_) \
	_(SEND_BLOCK_SIZE, 0) \
	_(SEND_BLOCK_VARS, 1) \
	_(SEND_BLOCK_ERRS, 2)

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
 * @brief Общий размер пакета в очереди
 */
#define BLK_SIZE(_blk) (sizeof (*(_blk)) + *(_blk))

/**
 * @brief Нить отправки пакетов из очереди
 *
 * Данная нить гарантирует, что пакеты не будут потеряны из-за неготовности
 * сокета и обязательно будут отправлены в Графит. Дополнительно данная нить
 * немного распределяет отправку блоков во времени (отправка делается каждый
 * цикл обработки событий по одному блоку за один раз), что позволяет снизить
 * пиковую загрузку получателя пакетов.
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
		// Если очередь пакетов пуста
		//
		if (tbuf_len (&g_block_queue) == 0)
		{
			//
			// Перед тем как встать на ожидание чистим память
			//
			fiber_gc ();

			//
			// Встаём на ожидании новых пакетов
			//
			g_block_send_fb = fiber;
			void* w = yield ();
			assert (!w || (w == (void*)g_block_msg));

			//
			// Уходим на обработку новых пакетов или на завершение нити
			//
			g_block_send_fb = nil;
			if (!w)
				break;
		}

		//
		// Если сокет готов к работе
		//
		if (graphite_is_active ())
		{
			//
			// Ждём пока сокет не будет готов для отправки данных. Помимо
			// собственно ожидания готовности сокета это:
			//    1) даёт возможность нити отправки сообщений отправить все
			//       необходимые сообщения и сформировать полный список
			//       пакетов в очереди до того, как начнётся реальная
			//       отправка
			//    2) даёт возможность поработать другим нитям параллельно
			//       отправке пакетов
			//    3) делает нагрузку на сеть более равномерной и даёт
			//       возможность получателю пакетов обработать их все
			//       за счёт перерывов между отправкой пакетов (особенно
			//       актуально может быть если на сервис идёт большой
			//       поток пакетов от множества инстансов и если не
			//       делать перерывы, то часть пакетов может оказаться
			//       отброшенной)
			//
			// То есть у нас здесь получается отправка одного пакета
			// одному получателю за один цикл обработки событий
			//
			if (fiber_io_ready (g_sock, EV_WRITE, 0.0) <= 0)
				break;

			//
			// Начало очередного пакета в очереди (пока пакет не отправлен
			// всем инстансам его не удаляем и каждый раз указатель берём
			// заново, так как в процессе ожидания готовности сокета очередь
			// могла переехать в другую область памяти)
			//
			u32* block = (u32*)g_block_queue.ptr;
			assert (BLK_SIZE (block) <= tbuf_len (&g_block_queue));

			//
			// Отправляем содержимое пакета очередному инстансу без
			// блокировки
			//
			ssize_t r = sendto (g_sock, block + 1, *block, MSG_DONTWAIT,
								(struct sockaddr*)&g_addr, sizeof (g_addr));

			//
			// Если нас попросили подождать, то снова переходим к ожиданию
			// готовности сокета и повторной отправке пакета
			//
			if ((r < 0) && ((errno == EINTR) || (errno == EAGAIN) || (errno == EWOULDBLOCK)))
				continue;

			//
			// При ошибках сообщаем о них
			//
			if (r == 0)
			{
				stat_sum_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
				say_error ("%s: can't send block to '%s' due EOF", __func__,
						   sintoa (&g_addr));
			}
			else if (r < 0)
			{
				stat_sum_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
				say_syserror ("%s: can't send block to '%s'", __func__,
							  sintoa (&g_addr));
			}

			//
			// Пакет так или иначе обработан, убираем его из очереди
			//
			assert (tbuf_len (&g_block_queue) > sizeof (u32));
			read_bytes (&g_block_queue, BLK_SIZE ((u32*)g_block_queue.ptr));
		}
	}

	palloc_unregister_gc_root (fiber->pool, &g_block_queue);
	g_block_queue = TBUF (NULL, 0, NULL);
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
			// Помещаем пакет в очередь
			//
			assert (g_block_queue.pool);
			tbuf_ensure (&g_block_queue, sizeof (g_buf_len) + g_buf_len);
			tbuf_append (&g_block_queue, &g_buf_len, sizeof (g_buf_len));
			tbuf_append (&g_block_queue, g_buf, g_buf_len);

			//
			// Если нить отправки пакетов простаивает, то снимаем её с ожидания.
			// Для гарантии того, что пока нить не начала работу новые пакеты в
			// очередь не добавляются используем resume, а не fiber_wake
			//
			if (g_block_send_fb)
				resume (g_block_send_fb, (void*)g_block_msg);

			//
			// Регистрируем статистику по постевленным в очередь пакетам
			//
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_SIZE, g_buf_len);
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_VARS, g_buf_vars);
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
			ev_prepare_start (&g_flush);
	}
	else
	{
		if (ev_is_active (&g_flush))
			ev_prepare_stop (&g_flush);
	}
}

/**
 * @brief Запланированная принудительная отправка данных в Графит
 */
static void
graphite_flush_cb (ev_prepare* _w _unused_, int _revents _unused_)
{
	assert (_w);

	graphite_send (NULL, 0);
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
			ev_prepare_stop (&g_flush);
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
			ev_prepare_init (&g_flush, graphite_flush_cb);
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
	// Запускаем нить отправки пакетов
	//
	fiber_create ("graphite/sender", block_send_fb);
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
