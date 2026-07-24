/**
 * @file
 * @brief HTTP-сервер для Prometheus
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 *
 * Выбор варианта реализации HTTP Server для Prometheus
 *
 * 1. Custom parser (Ragel/самописный код)
 *    За: полный контроль, можно оптимизировать под конкретные нужды
 *    Против: значительные затраты времени относительно других вариантов,
 *            риск багов, повторная разработка уже реализованного
 *    Резюме: нет смысла в такой работе
 *
 * 2. http_parser (Joyent/Node.js) [ВЫБРАН]
 *    За: зрелая библиотека (10+ лет в production), простой API,
 *        инкрементальный парсинг, поддержка keep-alive/pipelining, MIT
 *        лицензия, уже используется в проектах компании (imagine-my),
 *        работает исключительно на внешнем буфере (не распределяет память)
 *    Против: не развивается активно, нет HTTP/2 (не критично для Prometheus)
 *    Резюме: выбран для текущей реализации
 *
 * 3. llhttp (Node.js)
 *
 *    llhttp создан как замена http_parser.
 *
 *    За: современный, активно развивается, быстрее http_parser
 *    Против: требует TypeScript toolchain, сложнее сборка, нет готовой
 *            сборки под CentOS 6
 *    Резюме: использовать сейчас нет смысла, держать как вариант для
 *            будущего
 *
 * Условия перехода на llhttp:
 *     * завершение поддержки CentOS 6 для работы octopus и переход на
 *       дистрибутивы где сборка llhttp есть в репозитории
 *     * проблемы с производительностью http_parser (не предвидится)
 */
//
// На текущий момент подключаем библиотеку так, поскольку проще и
// используется только здесь. Если будет использоваться в других
// местах, то просто выделим в отдельный модуль сборки
//
#include <third_party/http/http_parser.h>
#include <third_party/http/http_parser.c>

#include <say.h>
#include <util.h>
#include <stat.h>
#include <net.h>
#include <net_service.h>
#include <log_io_recovery.h>

/**
 * @name Дополнительные состояния при разборе HTTP-запросов
 */
/** @{*/
#define PROMETEUS_URL_OVERFLOW     (1 << 0)
#define PROMETEUS_NEED_MORE_DATA   (1 << 1)
#define PROMETEUS_REQUEST_COMPLETE (1 << 2)
#define PROMETEUS_URL_HAS_PARAMS   (1 << 3)
/** @}*/

/**
 * @brief Контекст HTTP-соединения
 */
struct prometeus_ingress_state
{
	/**
	 * @brief Соединение к которому привязано данное состояние
	 */
	net_io* io;

	/**
	 * @brief Таймер для отслеживания неактивности клиента
	 */
	ev_timer timeout;

	/**
	 * @name Параметры и текущее состояние парсера запросов
	 */
	/** @{*/
	http_parser_settings settings;
	http_parser parser;
	/** @}*/

	/**
	 * @brief URL для маршрутизации запросов
	 *
	 * Это то, ради чего мы собственно парсим запрос от Prometeus. Пока нам
	 * даже параметры не нужны, но под них всё равно отводим место, чтобы
	 * внятно сообщить об ошибке. Мы при разборе контролируем переполнение
	 * URL, так что проблем с фиксированным буфером не будет.
	 */
	struct
	{
		char data[256];
		size_t len;
	} url;

	/**
	 * @brief Состояние контекста
	 *
	 * Дополняет состояние парсера.
	 */
	unsigned int state;
};

/**
 * @brief Вызывается парсером при появлении данных для URL
 *
 * Может вызываться не один раз и каждый раз с новыми данными,
 * которые дополняют предыдущие.
 */
static int
prometeus_on_url (http_parser* _parser, const char* _at, size_t _len)
{
	struct prometeus_ingress_state* state = (struct prometeus_ingress_state*)_parser->data;

	//
	// Проверяем переполнение URL
	//
	if ((state->url.len + _len) >= sizeof (state->url.data))
		state->state |= PROMETEUS_URL_OVERFLOW;

	//
	// Добавляем к URL новую часть
	//
	if (state->state == 0)
	{
		memcpy (state->url.data + state->url.len, _at, _len);
		state->url.len += _len;
		state->url.data[state->url.len] = '\0';
	}

	return (state->state != 0) ? -1 : 0;
}

/**
 * @brief Вызывается парсером, когда он считает, что обработка запроса
 *        завершена
 */
static int
prometeus_on_message_complete (http_parser* _parser)
{
	assert (_parser);

	struct prometeus_ingress_state* state = (struct prometeus_ingress_state*)_parser->data;
	state->state |= PROMETEUS_REQUEST_COMPLETE;

	//
	// Проверяем что URL соответствует нашим ожиданиям. На текущий
	// момент: query parameters not allowed
	//
	// Пока в качестве признака наличия параметров просто ищем
	// символ '?', сложный разбор не делаем, нет смысла
	//
	if ((state->url.len > 0) && (memchr (state->url.data, '?', state->url.len) != NULL))
		state->state |= PROMETEUS_URL_HAS_PARAMS;

	return ((state->state&~PROMETEUS_REQUEST_COMPLETE) == 0) ? 0 : -1;
}

/**
 * Инициализация HTTP-парсера
 */
static void
prometeus_state_reset (struct prometeus_ingress_state* _state)
{
	assert (_state);

	http_parser_settings_init (&_state->settings);
	_state->settings.on_url = prometeus_on_url;
	_state->settings.on_message_complete = prometeus_on_message_complete;

	http_parser_init (&_state->parser, HTTP_REQUEST);
	_state->parser.data = _state;

	_state->url.len = 0;
	_state->url.data[0] = '\0';
	_state->state = 0;
}

/**
 * @brief Удаление контекста HTTP-соединения
 */
static void
prometeus_state_release (void* _s)
{
	assert (_s);

	struct prometeus_ingress_state* s = _s;
	ev_timer_stop  (&s->timeout);

	prometeus_state_reset (s);
	free (s);
}

/**
 * @brief Реакция на таймаут соединения
 *
 * При закрытии соединения связанное с ним состояние будет автоматически
 * удалено с помощью admin_ingress_state_release.
 */
static void
prometeus_timeout (ev_timer* _ev, int _events _unused_)
{
	assert (_ev);

	if (cfg.prometeus_timeout_log != 0)
		say_info ("%s: prometeus connection timeout, close it", __func__);
	struct prometeus_ingress_state* s = container_of (_ev, struct prometeus_ingress_state, timeout);
	net_io_flush (s->io);
	[s->io close];
}

/**
 * @brief Получить текущее состояние клиента
 *
 * При необходимости с клиентом будет связано новое состояние.
 */
static struct prometeus_ingress_state*
prometeus_state_get (net_io* _io)
{
	assert (_io);

	struct prometeus_ingress_state* s = net_ingress_state_get ((net_ingress*)_io);
	if (!s)
	{
		s = xmalloc (sizeof (struct prometeus_ingress_state));
		bzero (s, sizeof (*s));

		s->io = _io;
		ev_init (&s->timeout, prometeus_timeout);
		prometeus_state_reset (s);

		net_ingress_state_set ((net_ingress*)_io, s, prometeus_state_release);
	}

	//
	// Всегда перезапускаем таймер на новый период
	//
	ev_timer_stop  (&s->timeout);
	ev_timer_set   (&s->timeout, MAX (cfg.prometeus_timeout, 2*cfg.batch_delay), 0);
	ev_timer_start (&s->timeout);

	return s;
}

/**
 * @brief Роутинг запросов
 *
 * Для простоты дальнейшей обработки преобразуем известные запросы в
 * однобуквенные коды.
 */
static char
prometeus_route (struct prometeus_ingress_state* _state)
{
	if (_state->url.len > 0)
	{
		if (strcmp (_state->url.data, "/metrics") == 0)
			return 'm';
		if (strcmp (_state->url.data, "/-/ready") == 0)
			return 'r';
		if (strcmp (_state->url.data, "/-/healthy") == 0)
			return 'h';
	}

	return '\0';
}

/**
 * @brief Обработка запроса после on_message_complete
 *
 * @return признак продолжения обработки запросов от клиента.
 *
 * На самом деле все пляски вокруг /-/ready и /-/healthy здесь не имеют
 * особого смысла и реализованы чисто для соответствия протоколу. Сам
 * HTTP-обработчик будет запущен только в режиме полноценной работы
 * инстанса (в prometeus_restart), то есть когда инстанс уже полностью
 * готов обрабатывать все запросы.
 *
 * @todo Можно подумать за тем, чтобы следить за наличием статистики
 *       и включать /-/ready только когда есть что отдавать. Но пока
 *       не вижу в этом смысла. Просто если статистика не готова то
 *       и будут отдаваться пустые ответы, отдельной обработки такой
 *       ситуации не требуется.
 */
static bool
prometeus_do (struct prometeus_ingress_state* _state)
{
	assert (_state);

	//
	// Поддерживаем только GET
	//
	if (_state->parser.method != HTTP_GET)
	{
		static const char resp[] =
			"HTTP/1.1 405 Method Not Allowed"CRLF
			"Content-Type: text/plain"CRLF
			"Content-Length: 18"CRLF
			CRLF
			"Method Not Allowed";
		net_wbuf_add_dup (net_io_wbuf (_state->io), resp, sizeof(resp) - 1);
		return true;
	}

	//
	// Ответ по умолчанию
	//
	const char* resp =
		"HTTP/1.1 500 Error"CRLF
		"Content-Type: text/plain"CRLF
		"Content-Length: 21"CRLF
		CRLF
		"Internal Server Error";

	//
	// Роутинг
	//
	char handler = prometeus_route (_state);

	//
	// Запрос статистики
	//
	if (handler == 'm')
	{
		//
		// Накапливаем статистику в буфере
		//
		struct vbuf out;
		vbuf_rwchunk (&out);

		//
		// Реальную статистику отдаём только когда инстанс полностью
		// запущен. В остальных случаях быстро возвращаем пустой
		// ответ
		//
		if (rcvr_mode () != RCVR_MODE_STARTUP)
		{
			for (int batch = 0; batch >= 0;)
			{
				vbuf_ensure (&out, cfg.prometeus_bufsize);
				batch = stat_info (&out, batch, 0, IFMT_PROMETEUS, NULL);
				if (batch >= 0)
				{
					//
					// Перезапускаем таймер активности, чтобы  гарантировать
					// что нас не остановят прямо в процессе отдачи данных
					//
					// Заданное для таймера время гарантировано больше чем
					// 2*cfg.batch_delay. Это обеспечивается в функции
					// prometeus_state_get
					//
					[_state->io retain];
					@try
					{
						prometeus_state_get (_state->io);
						if (fiber_sleep (cfg.batch_delay) < 0)
						{
							vbuf_destroy (&out);
							say_info ("%s: prometeus data collect and transfer cancelled, close connection", __func__);

							if (!net_io_is_closed (_state->io))
							{
								net_wbuf_add_dup (net_io_wbuf (_state->io), resp, strlen (resp));
								net_io_flush (_state->io);
								[_state->io close];
							}
							return false;
						}
					}
					@finally
					{
						[_state->io release];
					}
				}
			}
		}

		//
		// Отправляем ответ клиенту
		//
		char metrics[256];
		snprintf (metrics, sizeof (metrics),
			"HTTP/1.1 200 OK"CRLF
			"Content-Type: text/plain"CRLF
			"Content-Length: %d"CRLF
			CRLF, vbuf_len (&out));

		net_wbuf_add_dup (net_io_wbuf (_state->io), metrics, strlen (metrics));
		if (vbuf_len (&out) > 0)
			net_wbuf_add_vbuf (net_io_wbuf (_state->io), &out);

		//
		// Буфер явно разрушаем в любом случае, так как нужно освободить
		// распределённую в vbuf_ensure память. Если буфер был передан
		// в net_buf и данная переменная уже разрушена, то повторный
		// вызов будет просто проигнорирован
		//
		vbuf_destroy (&out);
		return true;
	}

	//
	// Служебные и неизвестные запросы
	//
	switch (handler)
	{
		case 'r':
			//
			// Инстанс отвечает на запросы статистики только после запуска
			//
			if (rcvr_mode () != RCVR_MODE_STARTUP)
				resp =
					"HTTP/1.1 200 OK"CRLF
					"Content-Type: text/plain"CRLF
					"Content-Length: 2"CRLF
					CRLF
					"ok";
			else
				resp =
					"HTTP/1.1 503 Service Unavailable"CRLF
					"Content-Type: text/plain"CRLF
					"Content-Length: 31"CRLF
					CRLF
					"Service Temporarily Unavailable";
			break;

		case 'h':
			//
			// На запрос о том, что инстанс в принципе работает отвечаем
			// всегда
			//
			resp =
				"HTTP/1.1 200 OK"CRLF
				"Content-Type: text/plain"CRLF
				"Content-Length: 2"CRLF
				CRLF
				"ok";
			break;

		case '\0':
			//
			// Кроме запроса метрик и двух служебных больше ничего пока
			// не обрабатываем
			//
			resp =
				"HTTP/1.1 404 Not Found"CRLF
				"Content-Type: text/plain"CRLF
				"Content-Length: 9"CRLF
				CRLF
				"Not Found";
			break;
	}

	net_wbuf_add_dup (net_io_wbuf (_state->io), resp, strlen (resp));
	return true;
}

/**
 * @brief Максимально быстро проверяем наличие данных для обработки и
 *        подключаем и настраиваем таймаут соединения
 */
static u16
prometeus_preprocess (net_service* _s _unused_, net_io* _io)
{
	assert (_io);

	//
	// Текущее состояние соединения с клиентом (либо получаем текущее либо
	// инициализируем новое)
	//
	prometeus_state_get (_io);

	//
	// В зависимости от наличия данных отправляем соединение на постпроцессинг.
	// То есть приём входящего соединения (без данных) будет обработан максимально
	// быстро и воркеры без необходимости запускаться не будут
	//
	return (vbuf_len (net_io_rbuf (_io)) > 0) ? NET_SERVICE_POSTPROCESS : 0;
}

/**
 * @brief Основная функция обработки запросов от клиента выполняется в
 *        отдельном fiber
 */
static void
prometeus_postprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);
	assert (vbuf_len (net_io_rbuf (_io)) != 0);

	//
	// Получение состояния клиента (перезапускаем таймер активности)
	//
	struct prometeus_ingress_state* state = prometeus_state_get (_io);

	//
	// Проверяем признак закрытия соединения Ctrl-D
	//
	// Это расширение протокола просто для удобства интерактивной отладки
	// через telnet. В самом Prometeus такой команды нет. Поэтому проверяем
	// только первый байт после очередного чтения данных от клиента. В
	// интерактивном режиме он всегда будет в начале очередной порции
	// данных и дальше ничего обрабатывать не нужно. Это просто аналог
	// команды quit
	//
	if (*(char*)(net_io_rbuf (_io)->ptr) == 0x04/*Ctrl-D*/)
	{
		say_info ("%s: got Ctrl-D, closing connection", __func__);

		net_io_flush (_io);
		[_io close];
		return;
	}

	//
	// Цикл для обработки пакетов запросов в режиме keep-alive
	//
	while (!net_io_is_closed (_io))
	{
		//
		// Инкрементный парсинг: читаем до полного запроса
		//
		while (!(state->state&PROMETEUS_REQUEST_COMPLETE))
		{
			//
			// Если буфер пуст или больше не удалось разобрать ни одного
			// символа, то отправляем что набрали и ждём новых данных от
			// клиента. Статус требования новых данных сбрасываем, так
			// как нам нужно, чтобы при повторном вызове данной функции
			// этот статус не стоял и управление сразу прошло на разбор
			//
			if ((vbuf_len (net_io_rbuf (_io)) == 0) || (state->state&PROMETEUS_NEED_MORE_DATA))
			{
				state->state &= ~PROMETEUS_NEED_MORE_DATA;
				return;
			}

			//
			// Парсим данные в буфере
			//
			size_t parsed = http_parser_execute (&state->parser, &state->settings, net_io_rbuf (_io)->ptr,
												 vbuf_len (net_io_rbuf (_io)));

			//
			// Если в процессе разбора запроса возникла ошибка
			//
			if (state->parser.http_errno)
			{
				say_error ("%s: http parser error: %d, state:%u", __func__, state->parser.http_errno, state->state);
				if (state->state&PROMETEUS_URL_OVERFLOW)
				{
					static const char resp[] =
						"HTTP/1.1 414 Request-URI Too Long"CRLF
						"Content-Type: text/plain"CRLF
						"Content-Length: 0"CRLF
						CRLF;
					net_wbuf_add_dup (net_io_wbuf (_io), resp, sizeof (resp) - 1);
				}
				else if (state->state&PROMETEUS_URL_HAS_PARAMS)
				{
					static const char resp[] =
						"HTTP/1.1 400 Bad Request"CRLF
						"Content-Type: text/plain"CRLF
						"Content-Length: 26"CRLF
						CRLF
						"Query params not supported";
					net_wbuf_add_dup (net_io_wbuf (_io), resp, sizeof (resp) - 1);
				}
				else
				{
					static const char resp[] =
						"HTTP/1.1 400 Bad Request"CRLF
						"Content-Type: text/plain"CRLF
						"Content-Length: 0"CRLF
						CRLF;
					net_wbuf_add_dup (net_io_wbuf (_io), resp, sizeof (resp) - 1);
				}

				//
				// Полностью зачищаем входной буфер, но соединение не закрываем.
				// Поскольку это ошибка разбора, то что находится в буфере дальше
				// мы не знаем и поэтому переводим буфер известное начальное
				// состояние
				//
				prometeus_state_reset (state);
				vbuf_reset (net_io_rbuf (_io));
				net_io_start (state->io, EV_WRITE);
				return;
			}

			//
			// Убираем из буфера то, что разобрал парсер
			//
			vbuf_ltrim (net_io_rbuf (_io), parsed);

			//
			// Если не удалось разобрать ни одного нового байта то ждём
			// дополнительные данные от клиента или завершаем запрос
			//
			if (parsed == 0)
				state->state |= PROMETEUS_NEED_MORE_DATA;
		}

		//
		// Отправляем клиенту ответ
		//
		// Если prometeus_do вернул признак завершения обработки, то
		// прерываем её. Это необходимо чтобы исключить двойной close,
		// так как соединение могло быть удалено при первом (хотя в
		// текущей реализации такого и не будет, но проще защититься
		// чем потом искать ошибку если что-то изменится)
		//
		if (!prometeus_do (state))
			return;

		//
		// Закрываем соединение только если клиент явно попросил
		// (Connection: close). Иначе ждём следующего запроса.
		//
		if (state->parser.flags&F_CONNECTION_CLOSE)
		{
			net_io_flush (state->io);
			[state->io close];
			return;
		}

		//
		// Keep-alive: готовимся к следующему запросу
		//
		// Парсер уже в s_start_req_or_res после on_message_complete,
		// а буфер пуст или содержит данные следующих запросов
		//
		prometeus_state_reset (state);
	}
}

/**
 * @brief Сервис, принимающий соединения
 */
static net_service* g_prometeus = nil;

/**
 * @brief Презапуск модуля с запуском/остановкой сервисов обслуживания портов
 *        в зависимости от текущего состояния процесса
 */
static void
prometeus_restart (void)
{
	int prometeus_limit = MIN (cfg.prometeus_limit, 1024);

	//
	// Останавливаем уже запущенный сервис
	//
	if (g_prometeus)
	{
		struct sockaddr_in addr;
		bzero (&addr, sizeof (addr));
		if (cfg.prometeus_addr)
		{
			if (atosin (cfg.prometeus_addr, &addr) < 0)
				say_error ("%s: can't parse prometeus_addr = %s", __func__, cfg.prometeus_addr);
		}

		//
		// Останавливаем уже запущенный Prometeus только если не придётся
		// его снова запускать на новом адресе
		//
		if ((rcvr_mode () != RCVR_MODE_PRIMARY) || (memcmp (net_service_addr (g_prometeus), &addr, sizeof (addr)) != 0))
		{
			net_service_stop (g_prometeus);
			[g_prometeus release];
			g_prometeus = nil;
		}
	}

	//
	// Запуск Prometeus возможен только для основного процесса, чтобы
	// startup и standby/* режимы не засирали логи и не перехватывали
	// сокеты)
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return;

	//
	// Запускаем Prometeus
	//
	if (!g_prometeus && cfg.prometeus_addr)
	{
		say_info ("%s: ...", __func__);
		g_prometeus = [[net_service alloc] init_with_addr:cfg.prometeus_addr clients:prometeus_limit workers:1024];
		net_service_set (g_prometeus, prometeus_preprocess, prometeus_postprocess);
		say_info ("%s: done", __func__);
	}
}

/**
 * @brief Инициализация модуля
 */
static void
prometeus_init (void)
{
	prometeus_restart ();
}

/**
 * @brief Приводим адреса к стандартному виду
 */
static int
prometeus_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	if (net_fixup_addr (&_new->prometeus_addr, _new->prometeus_port) < 0)
	{
		say_error ("%s: option 'prometeus_addr' is overridden by 'prometeus_port'", __func__);
		++errors;
	}

	//
	// Проверяем таймаут
	//
	if (_new->prometeus_timeout < 1.0)
	{
		say_error ("%s: prometeus_timeout can't be less than 1 second", __func__);
		++errors;
	}

	//
	// Проверяем размер буфера
	//
	if (_new->prometeus_bufsize < 1024)
	{
		say_error ("%s: prometeus_bufsize can't be less than 1Кб", __func__);
		++errors;
	}

	return (errors > 0) ? -1 : 0;
}

static const char* g_module_depend[] = {"net/service", NULL};
static struct tnt_module g_prometeus_module =
{
	.name         = "prometeus",
	.depend       = g_module_depend,
	.init         = prometeus_init,
	.restart      = prometeus_restart,
	.check_config = prometeus_config_check
};

register_module (g_prometeus_module)
register_source ()
