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

#include <say.h>
#include <stat.h>
#include <fiber.h>
#include <octopus_ev.h>
#include <vbuf.h>
#include <net.h>
#include <net_io.h>

#include <log_io_recovery.h>
#include <graphite.h>

/**
 * @brief Максимальный размер отправляемого в Графит блока
 *
 * Все метрики, отправляемые в Графит объединяются в блоки, содержащие
 * целое число метрик, но не больше заданного общего размера блока.
 */
#define MTU_SIZE (1400)

/**
 * @brief Сокет для отправки блоков
 */
static int g_sock = -1;

/**
 * @brief Адрес Графита, куда отправляем блоки
 */
static struct sockaddr_in g_addr = {0};

/**
 * @name Буфер, в котором накапливаются метрики для отправки
 */
/** @{*/
static char g_buf[MTU_SIZE];
static u32  g_buf_len  = 0;
static u32  g_buf_vars = 0;
/** @}*/

/**
 * @brief Временный буфер для формирования метрики для отправки
 *
 * Делаем его статическим, чтобы не забивать стек. @a g_gvbuf_pfx указывает
 * на первый свободный символ после общего заголовка для всех метрик.
 */
/** @{*/
static char g_vbuf[sizeof (g_buf)/4];
static int  g_vbuf_pfx_len = 0;
/** @}*/

/**
 * @brief Очередь блоков для отправки
 *
 * Очередь глобальная, но управляет ею fiber отправки блоков. Очередь
 * представляет собой список блоков, каждый из которых состоит из
 * размера (u32) блока, который служит только для вычитывания блока
 * из очереди и не отправляется и самого блока, который отправляется.
 */
static struct vbuf g_block_queue;

/**
 * @brief Нить отправки блоков
 */
static Fiber* g_block_send_fb = nil;

/**
 * @brief Сообщение для запуска отправки блоков
 */
static const char* g_block_send_msg = "block/send";

/**
 * @brief Событие для запуска процедуры принудительной отправки буфера
 */
static ev_prepare g_flush_ev;

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики по отправляемым в Графит данным
 *
 * Размер блока, количество сообщений в блоке и количество блоков, не
 * отправленных из-за ошибок.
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
 * @brief Общий размер блока в очереди
 */
#define BLK_SIZE(_blk) ((int)(sizeof (*(_blk)) + *(_blk)))

/**
 * @brief Нить отправки блоков из очереди
 *
 * Данный fiber гарантирует, что блоки не будут потеряны из-за неготовности
 * сокета и обязательно будут отправлены в Графит. Дополнительно данный fiber
 * немного распределяет отправку блоков во времени (отправка делается каждый
 * цикл обработки событий по одному блоку за один раз), что позволяет снизить
 * пиковую нагрузку на получателя блоков.
 */
static void
block_send_fb (va_list _ap _unused_)
{
	//
	// Инициализируем глобальную очередь
	//
	vbuf_rwchunk (&g_block_queue);

	//
	// Данный обработчик работает бесконечно (но всё же реализуем возможность
	// его прерывания для порядка)
	//
	for (;;)
	{
		//
		// Если очередь блоков пуста
		//
		if (vbuf_len (&g_block_queue) == 0)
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
			//    1) даёт возможность нити отправки метрики отправить все
			//       необходимые метрики и сформировать полный список
			//       блоков в очереди до того, как начнётся реальная
			//       отправка
			//    2) даёт возможность поработать другим нитям параллельно
			//       отправке блоков
			//    3) делает нагрузку на сеть более равномерной и даёт
			//       возможность получателю блоков обработать их все
			//       за счёт перерывов между отправкой блоков (особенно
			//       актуально может быть если на сервис идёт большой
			//       поток блоков от множества инстансов и если не
			//       делать перерывы, то часть блоков может оказаться
			//       отброшенной)
			//
			// То есть у нас здесь получается отправка одного блока
			// за один цикл обработки событий
			//
			if (fiber_io_ready (g_sock, EV_WRITE, 0.0) <= 0)
				break;

			//
			// Начало очередного блока в очереди (пока блок не отправлен
			// всем инстансам его не удаляем и каждый раз указатель берём
			// заново, так как в процессе ожидания готовности сокета очередь
			// могла переехать в другую область памяти)
			//
			u32* block = (u32*)g_block_queue.ptr;
			assert (BLK_SIZE (block) <= vbuf_len (&g_block_queue));

			//
			// Отправляем содержимое блока без блокировки
			//
			errno = 0;
			ssize_t r = sendto (g_sock, block + 1, *block, MSG_DONTWAIT,
								(struct sockaddr*)&g_addr, sizeof (g_addr));

			//
			// Если нас попросили подождать, то снова переходим к ожиданию
			// готовности сокета и повторной отправке того же блока
			//
			if ((r <= 0) && ((errno == EINTR) || (errno == EAGAIN) || (errno == EWOULDBLOCK)))
				continue;

			//
			// При ошибках сообщаем о них
			//
			if (r == 0)
			{
				stat_sum_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
				say_error ("%s: can't send block to '%s' due EOF", __func__,
						   sintoa (&g_addr, NULL));
			}
			else if (r < 0)
			{
				stat_sum_static (g_graphite_statbase, SEND_BLOCK_ERRS, 1);
				say_syserror ("%s: can't send block to '%s'", __func__,
							  sintoa (&g_addr, NULL));
			}
		}

		//
		// Блок так или иначе обработан, убираем его из очереди
		//
		assert (vbuf_len (&g_block_queue) > (int)sizeof (u32));
		vbuf_read_bytes (&g_block_queue, BLK_SIZE ((u32*)g_block_queue.ptr));
	}

	vbuf_destroy (&g_block_queue);
}

/**
 * @brief Отправить метрику в Графит
 *
 * Метрики накапливаются во внутреннем буфере, пока их общий размер не
 * превысит его величину. Отправка метрик всегда ведётся полными списками
 * метрик. Отправка метрики по частям с разбивкой по разным блокам не
 * происходит. Таким образом даже если блоки теряются в Графит всегда
 * поступают валидные списки метрик и он может показать хотя бы что-то.
 *
 * Для принудительной отправки метрик до заполнения полного блока нужно
 * задать @a _vbuf == NULL.
 */
static void
graphite_send (const char* _vbuf, int _vlen)
{
	assert (!_vbuf || ((_vlen > 0) && (_vlen < (int)sizeof (g_buf))));

	//
	// Если есть метрики для отправки и либо задана принудительная отправка
	// метрик, либо новая метрика не влезает в буфер, то отправляем накопленные
	// метрики (без присоединения новых, так как нам нужно отправить метрики
	// целиком, а не порубленные на куски между Блоками)
	//
	if ((g_buf_len > 0) && (!_vbuf || ((g_buf_len + _vlen) > sizeof (g_buf))))
	{
		//
		// Если связи нет то ничего не отправляем
		//
		if (graphite_is_active ())
		{
			//
			// Помещаем блок в очередь
			//
			vbuf_ensure (&g_block_queue, sizeof (g_buf_len) + g_buf_len + 1);
			vbuf_append (&g_block_queue, &g_buf_len, sizeof (g_buf_len));
			vbuf_append (&g_block_queue, g_buf, g_buf_len);

			//
			// Если fiber отправки блоков простаивает, то снимаем его с ожидания.
			// Для гарантии того, что пока fiber не начал работу новые блоки в
			// очередь не добавляются используем fiber_resume, а не fiber_wake
			//
			if (g_block_send_fb)
				fiber_resume (g_block_send_fb, (void*)g_block_send_msg);

			//
			// Регистрируем статистику по поставленным в очередь блокам и
			// метрикам в них
			//
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_SIZE, g_buf_len);
			stat_aggregate_static (g_graphite_statbase, SEND_BLOCK_VARS, g_buf_vars);
		}

		//
		// Выбрасываем метрики из буфера в любом случае, не зависимо от того,
		// отправились они в Графит или нет. Это нужно, чтобы подсистема
		// работала и при отсутствии соединения с Графитом
		//
		g_buf_len  = 0;
		g_buf_vars = 0;
	}

	//
	// Если задано, то добавляем новую метрику в буфер
	//
	if (_vbuf && (_vlen > 0))
	{
		memcpy (g_buf + g_buf_len, _vbuf, _vlen);
		g_buf_len += _vlen;
		++g_buf_vars;
	}

	//
	// Если буфер не пуст то планируем принудительную отправку. Это нужно,
	// чтобы как только завершена запись метрик все они были отправлены в
	// Графит вне зависимости от того, сформирован полный блок метрик или
	// нет
	//
	// На счёт совсем уж "немедленной" отправки с использованием ev_idle
	// здесь не заморачиваемся -- плюс/минус доли секунды здесь роли не
	// сыграют
	//
	if (graphite_is_active ())
	{
		if (g_buf_len > 0)
			ev_prepare_start (&g_flush_ev);
		else
			ev_prepare_stop (&g_flush_ev);
	}
}

/**
 * @brief Запланированная принудительная отправка метрик в Графит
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
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < (int)sizeof (g_vbuf)))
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
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < (int)sizeof (g_vbuf)))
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
	if ((vlen > 0) && ((g_vbuf_pfx_len + vlen) < (int)sizeof (g_vbuf)))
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
		ev_prepare_stop (&g_flush_ev);
		close (g_sock);
		g_sock = -1;
	}

	//
	// Запуск подсистемы возможен только в нормальном режиме и режимах
	// standby/local, standby/remote, чтобы startup и standby/beholder
	// режимы не засирали Графит)
	//
	switch (rcvr_mode ())
	{
		case RCVR_MODE_STARTUP:
		case RCVR_MODE_STANDBY_BEHOLDER:
			return;

		default:
			break;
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
			ev_prepare_init (&g_flush_ev, graphite_flush_cb);
			graphite_send (NULL, 0);
		}
	}
}

/**
 * @brief Запуск или перезапуск подсистемы отправки данных в Графит
 */
static void
graphite_restart (void)
{
	graphite_reload (NULL, &cfg);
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
							   g_pfx, cfg.custom_proc_title ?: "",
							   hostname, addr ? ":" : "", addr ?: "");

	//
	// Если префикс не слишком большой, то заменяем недопустимые символы в
	// префиксе начиная с имени хоста на '_' (без последней точки). За
	// валидность custom_proc_title отвечает администратор
	//
	if (g_vbuf_pfx_len < (int)(sizeof (g_vbuf)/2))
	{
		for (int i = strlen (g_pfx) + (cfg.custom_proc_title ? strlen (cfg.custom_proc_title) : 0);
			 i < (g_vbuf_pfx_len - 1); ++i)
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
	}
	//
	// Если префикс получился больше половины размера буфера для метрики, то
	// используем вместо него префикс g_pfx + pid, чтобы хоть как-то различать
	// метрики отдельных инстансов. В этом случае дерево метрик теряет уровни
	// кластера, инстанса и сервера, а имя серии меняется при каждом перезапуске
	// контейнера (pid), поэтому предупреждение должно позволять разобраться,
	// не читая код: сколько получилось, сколько допустимо и что будет вместо.
	//
	else
	{
		say_warn ("%s: metric prefix is too long (%d, limit %d), "
				  "metrics will be sent as %s<pid>.*", __func__,
				  g_vbuf_pfx_len, (int)(sizeof (g_vbuf)/2), g_pfx);

		g_vbuf_pfx_len = snprintf (g_vbuf, sizeof (g_vbuf) - 1, "%s.%d.",
								   g_pfx, (int)getpid ());
	}

	//
	// Регистрируем блок переменных для сбора статистики
	//
	g_graphite_statbase = stat_register_static ("graphite", g_graphite_statnames,
												nelem (g_graphite_statnames));

	//
	// Настраиваем возможность запуска принудительной отправки буфера
	//
	ev_prepare_init (&g_flush_ev, graphite_flush_cb);

	//
	// Запускаем fiber отправки блоков
	//
	fiber_create ("graphite/sender", block_send_fb);
}

//
// Инициализация модуля отправки данных в графит
//
static struct tnt_module g_graphite_module =
{
	.name          = "graphite",
	.init          = graphite_init,
	.restart       = graphite_restart,
	.reload_config = graphite_reload
};

register_module (g_graphite_module)
register_source ()
