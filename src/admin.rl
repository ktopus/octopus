/**
 * @file
 * @brief Реализация интерфейса администратора
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <stdio.h>
#include <stdbool.h>
#include <unistd.h>
#include <stdlib.h>

#include <util.h>
#include <palloc.h>
#include <salloc.h>
#include <fiber.h>
#include <stat.h>
#include <vbuf.h>
#include <net.h>
#include <say.h>

#include <log_io.h>
#include <log_io_recovery.h>
#include <net_service.h>

#include <octopus.h>
#include <src-lua/octopus_lua.h>

/**
 * @brief Подсказка по командам
 *
 * Команда show stat имеет отличный от YAML формат вывода. Это нужно, чтобы
 * тестировать оба варианта вывода статистики. По умолчанию используется
 * стандартный формат YAML.
 */
static const char help[] =
	"available commands:"CRLF
	" - h[elp]"CRLF
	" - e[xit]"CRLF
	" - sh[ow] in[fo] [<sid1> <sid2> ... <sidN>|brief|net]"CRLF
	" - sh[ow] fi[ber]"CRLF
	" - sh[ow] co[nfiguration]"CRLF
	" - sh[ow] sl[ab] (deprecated)"CRLF
	" - sh[ow] sa[lloc]"CRLF
	" - sh[ow] pa[lloc]"CRLF
	" - sh[ow] ma[lloc]"CRLF
	" - sh[ow] st[at] [yaml|stat|prom] [<name of stat block>|<prefix of stat block>[*]]"CRLF
	" - sh[ow] sh[ard]"CRLF
	" - en[able] co[redump]"CRLF
	" - sa[ve] co[redump]"CRLF
	" - sa[ve] sn[apshot]"CRLF
	" - ex[ec] mo[d] <command>"CRLF
	" - ex[ec] lu[a] <code>"CRLF
	" - inc[r] log[_level]"CRLF
	" - dec[r] log[_level]"CRLF
	" - inc[r] log[_level] source_name"CRLF
	" - dec[r] log[_level] source_name"CRLF
	" - ch[eck] sl[ab] (deprecated)"CRLF
	" - ch[eck] sa[lloc]"CRLF
	" - re[load] co[nfiguration]"CRLF;

/**
 * @brief Сообщение о неизвестной команде
 */
static const char unknown_command[] = "Unknown command. Try typing help." CRLF;

%%{
	machine admin;
	write   data;
}%%

static void
start (struct vbuf* _out, u8 _fmt)
{
	if (_fmt == IFMT_YAML)
		vbuf_printf (_out, "---"CRLF);
}

static void
end (struct vbuf* _out, u8 _fmt)
{
	if (_fmt == IFMT_YAML)
		vbuf_printf (_out, "..."CRLF);
	else if (_fmt == IFMT_STAT)
		vbuf_printf (_out, "END"CRLF);

	//
	// Хак для сборки с clang
	//
	(void)admin_error;
	(void)admin_en_main;
	(void)admin_first_final;
}

static void
msg (struct vbuf* _out, const char* _code, const char* _msg)
{
	assert (_out);
	assert (_code);

	start (_out, IFMT_YAML);
	vbuf_printf (_out, "%s%s%s" CRLF, _code, _msg ? ": " : "", _msg ? _msg : "");
	end (_out, IFMT_YAML);
}

static void
ok (struct vbuf* _out, const char* _msg)
{
	msg (_out, "ok", _msg);
}

static void
fail (struct vbuf* _out, const char* _err, int _len)
{
	start (_out, IFMT_YAML);
	vbuf_printf (_out, "fail:%.*s" CRLF, _len, _err);
	end (_out, IFMT_YAML);
}

static void
malloc_infov (struct vbuf* _out)
{
	assert (_out);

	double arena_used = 0.0;
	double used       = 0.0;
	size_t size = malloc_usage (&used, &arena_used);

	vbuf_printf (_out, "malloc:" CRLF);
	vbuf_printf (_out, "  size: %zu"CRLF, size);
	vbuf_printf (_out, "  arena_used: %.2f"CRLF, arena_used);
	vbuf_printf (_out, "  used: %.2f"      CRLF, used);
}

#if CFG_lua_path
/**
 * @brief Запустить заданный LUA код
 */
static void
exec_lua (const char* _code, int _len, struct vbuf* _out)
{
	assert (_code);
	assert (_out);
	assert (!fiber->L);

	if (!cfg.admin_exec_lua)
	{
		vbuf_printf (_out, "error: command is disabled" CRLF);
		return;
	}

	//
	// Для формирования вызова используем корневой LUA контекст
	//
	lua_State* L = luaO_getrootL ();
	//
	// Исходное состояние стека
	//
	int top = lua_gettop (L);

	//
	// Формируем C-строку завершённую '\0'
	//
	struct vbuf code;
	vbuf_rwpool (&code, fiber->pool);
	vbuf_append (&code, _code, _len);
	vbuf_putc   (&code, '\0');

	//
	// Компилируем LUA код и помещаем его как функцию без параметров
	// на стек
	//
	// Код компилируется как отдельная функция. Для того, чтобы он
	// что-то вернул необходимо использовать return. Например:
	//     return 2+3
	//     return meta_truncate(0, 0)
	//
	// Если return не использовать то ничего и не будет возвращено. При
	// возврате нескольких значений выведено будет только последнее.
	// Например:
	//     return 2+3, 4+5
	// выведет только 9
	//
	int r = luaL_loadstring (L, code.ptr);
	switch (r)
	{
		case LUA_ERRSYNTAX:
			vbuf_printf (_out, "error: syntax, %s" CRLF, lua_tostring (L, -1));
			lua_settop (L, top);
			return;

		case LUA_ERRMEM:
			vbuf_printf (_out, "error: memory, %s" CRLF, lua_tostring (L, -1));
			lua_settop (L, top);
			return;

		default:
			break;
	}

	//
	// Выполняем LUA код в отдельном LUA-thread, чтобы дать возможность
	// запускать функции передающие управление
	//
	@try
	{
		luaO_tcall (L, 0);
	}
	@catch (Error* e)
	{
		vbuf_printf (_out, "error: %s" CRLF, [e reason]);
		lua_settop (L, top);
		[e release];
		return;
	}
	@catch (...)
	{
		vbuf_append_lit (_out, "error: unknown" CRLF);
		lua_settop (L, top);
		return;
	}

	//
	// Пишем в буфер результат, возвращённый вызванной функцией
	//
	if (lua_gettop (L) > top)
	{
		size_t len;
		const char* rs = lua_tolstring (L, -1, &len);
		if (rs && (len > 0))
		{
			vbuf_append     (_out, rs, len);
			vbuf_append_lit (_out, CRLF);
		}
	}

	lua_settop (L, top);
}
#endif

static void
log_level (struct vbuf* _out, const char* _strstart, const char* _strend, int _diff)
{
	static const char* too_long  = "too long source";
	static const char* not_found = "unknown source";

	int len = _strend ? (_strend - _strstart) : (int)strlen (_strstart);
	if (len > 64)
	{
		fail (_out, too_long, sizeof (too_long) - 1);
	}
	else
	{
		char* filename = alloca (len + 1);
		memcpy (filename, _strstart, len);
		filename[len] = '\0';
		if (say_level_source (filename, _diff))
			ok (_out, NULL);
		else
			fail (_out, not_found, sizeof (not_found) - 1);
	}
}

/**
 * @brief Интерпретировать приходящие от клиента строки как код LUA
 */
#define ADMIN_INGRESS_STATE_FLAGS_LUA_REPL (1 << 0)

/**
 * @brief Состояние, связанное с входящим соединением клиента
 */
struct admin_ingress_state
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
	 * @brief Текущий набор флагов состояния
	 */
	u32 flags;
};

/**
 * @brief Удаление состояния клиента
 */
static void
admin_ingress_state_release (void* _s)
{
	assert (_s);

	struct admin_ingress_state* s = _s;
	ev_timer_stop  (&s->timeout);

	free (s);
}

/**
 * @brief Реакция на таймаут соединения
 *
 * При закрытии соединения связанное с ним состояние будет автоматически
 * удалено с помощью admin_ingress_state_release.
 */
static void
admin_ingress_timeout (ev_timer* _ev, int _events _unused_)
{
	assert (_ev);

	say_info ("%s: admin connection timeout, close it", __func__);

	struct admin_ingress_state* s = container_of (_ev, struct admin_ingress_state, timeout);
	net_io_flush (s->io);
	[s->io close];
}

/**
 * @brief Получить текущее состояние клиента
 *
 * При необходимости с клиентом будет связано новое состояние.
 */
static struct admin_ingress_state*
admin_ingress_state_get (net_io* _io)
{
	assert (_io);

	struct admin_ingress_state* s = net_ingress_state_get ((net_ingress*)_io);
	if (!s)
	{
		s = xmalloc (sizeof (struct admin_ingress_state));
		bzero (s, sizeof (*s));

		s->io = _io;
		ev_init (&s->timeout, admin_ingress_timeout);

		net_ingress_state_set ((net_ingress*)_io, s, admin_ingress_state_release);
	}

	//
	// Всегда перезапускаем таймер на новый период
	//
	ev_timer_stop  (&s->timeout);
	ev_timer_set   (&s->timeout, MAX (cfg.admin_timeout, 2*cfg.batch_delay), 0);
	ev_timer_start (&s->timeout);

	return s;
}

/**
 * @brief Вернуть указатель на первый символ '\r' или '\n' во входном буфере
 */
static char*
admin_getline (net_io* _io)
{
	assert (_io);

	struct vbuf* rbuf = net_io_rbuf (_io);

	//
	// Проверяем не только наличие данных в буфере, но и подключение
	// клиента к сервису, так как отсутствие такого подключения является
	// признаком принудительного закрытия соединения с клиентом (например
	// при остановке сервиса)
	//
	if (net_ingress_service ((net_ingress*)_io) && (vbuf_len (rbuf) > 0))
	{
		char* ptr = rbuf->ptr;
		char* end = rbuf->end;
		while ((ptr != end) && (*ptr != '\r') && (*ptr != '\n'))
			++ptr;

		if (ptr != end)
			return ptr;
	}

	return NULL;
}

/**
 * @brief Максимально быстро проверяем наличие данных для обработки и
 *        подключаем и настраиваем таймаут соединения
 */
static u16
admin_preprocess (net_service* _s _unused_, net_io* _io)
{
	assert (_io);

	//
	// Текущее состояние соединения с клиентом (либо получаем текущее либо
	// инициализируем новое)
	//
	admin_ingress_state_get (_io);

	//
	// В зависимости от наличия данных отправляем соединение на постпроцессинг.
	// То есть приём входящего соединения (без данных) будет обработан максимально
	// быстро и воркеры без необходимости запускаться не будут
	//
	return (vbuf_len (net_io_rbuf (_io)) > 0) ? NET_SERVICE_POSTPROCESS : 0;
}

/**
 * @brief Основная процедура обработки запросов от клиента
 *
 * Запрос представляет собой строку, завершающуюся символами '\r' и/или '\n'.
 *
 * Поскольку время выполнения запроса в данном случае не очень важно то чтобы
 * не городить огород все запросы обрабатываем в фазе постпроцессинга. Это так
 * же гарантирует что ответы на запросы будут отправляться клиенту строго в
 * порядке их поступления и при получении команды закрытия соединения все
 * результаты выполненных ранее команд будут отправлены клиенту.
 */
static void
admin_postprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);
	assert (vbuf_len (net_io_rbuf (_io)) != 0);

	//
	// Получение состояния клиента (перезапускаем таймер активности)
	//
	struct admin_ingress_state* state = admin_ingress_state_get (_io);

	//
	// Проверяем признак закрытия соединения Ctrl-D
	//
	if (*(char*)(net_io_rbuf (_io)->ptr) == 0x04/*Ctrl-D*/)
	{
		say_info ("%s: got Ctrl-D, closing connection", __func__);

		net_io_flush (_io);
		[_io close];
		return;
	}

	//
	// Останавливаем приём данных от клиента чтобы пока мы обрабатываем
	// пришедшие запросы новые данные от клиента во входной буфер не
	// поступали и его память не перераспределялась
	//
	net_io_stop (_io, EV_READ);

	//
	// Пока есть запросы во входном буфере
	//
	char* pe;
	while ((pe = admin_getline (_io)))
	{
		//
		// Буфер для ответов клиенту. Поскольку мы после каждого цикла используем
		// fiber_gc, то каждый раз создаём буфер заново (fiber_gc может очистить
		// память которую использует буфер)
		//
		struct vbuf out;
		vbuf_rwpool (&out, fiber->pool);

		//
		// Количество записанных в этом цикле в буфер net_io_wbuf данных.
		// Ответ может переноситься в выходной буфер по частям если он
		// очень большой (например вывод статистики)
		//
		int wbytes = 0;

		//
		// Заменяем все '\r' и '\n' на '\0' и находим конец буфера или начало
		// следующего запроса
		//
		while ((pe != net_io_rbuf (_io)->end) && ((*pe == '\r') || (*pe == '\n')))
			*(pe++) = '\0';
		//
		// Извлекаем весь запрос из входного буфера (включая все '\0')
		//
		char* p = vbuf_read_bytes (net_io_rbuf (_io), (void*)pe - net_io_rbuf (_io)->ptr);
		//
		// Ищем конец запроса пропуская все '\0'
		//
		while ((pe != p) && (*(pe - 1) == '\0'))
			--pe;
		//
		// Если есть какая-то команда
		//
		if (p != pe)
		{
			//
			// Если клиент перевёл соединение в режим обработки потока LUA-команд
			//
			if (state->flags&ADMIN_INGRESS_STATE_FLAGS_LUA_REPL)
			{
				//
				// Если это признак завершения потока LUA-команд
				//
				if (strcmp (p, "###") == 0)
				{
					state->flags &= ~ADMIN_INGRESS_STATE_FLAGS_LUA_REPL;
					end (&out, IFMT_YAML);
				}
				//
				// Иначе это LUA-команда
				//
				else
				{
					//
					// Выполняем её
					//
					exec_lua (p, pe - p, &out);
					//
					// Снова выводим промпт
					//
					vbuf_append_lit (&out, "> ");
				}

				//
				// Устанавливаем признак обработки всей команды
				//
				p = pe;
			}
			//
			// Иначе запускаем парсер
			//
			else
			{
				char* eof         = pe;
				char* strstart    = NULL;
				char* strend      = NULL;
				int   info_net    = 0;
				u8    format      = IFMT_YAML;
				u8    stat_prefix = 0;
				int   info_string = 0;

				int cs;
				%%{
					action show_configuration {
						start (&out, IFMT_YAML);
						vbuf_append_lit (&out, "configuration:"CRLF);

						char* key;
						char* value;
						octopus_cfg_iterator_t* i = octopus_cfg_iterator_init ();
						while ((key = octopus_cfg_iterator_next (i, &cfg, &value)))
						{
							if (value)
							{
								struct vbuf vb;
								vbuf_rwpool (&vb, fiber->pool);
								for (const char* v = value; *v; ++v)
								{
									switch (*v)
									{
										case '\\':
										case '"':
											vbuf_putc (&vb, '\\');
										default:
											vbuf_putc (&vb, *v);
									}
								}
								free (value);

								vbuf_printf (&out, "  %s: \"%*s\""CRLF, key, vbuf_len (&vb), (const char*)vb.ptr);
							}
							else
							{
								vbuf_printf (&out, "  %s: (null)"CRLF, key);
							}
						}

						end (&out, IFMT_YAML);
					}

					action show_info {
						start (&out, IFMT_YAML);
						if (info_net)
						{
							rcvr_info (&out, 0, "net");
						}
						else if (info_string)
						{
							char buf[strend - strstart + 1];
							memcpy (buf, strstart, strend - strstart);
							buf[strend - strstart] = '\0';

							for (int batch = 0; batch >= 0;)
							{
								batch = rcvr_info (&out, batch, buf);
								if (batch >= 0)
								{
									if (vbuf_len (&out) > 1*1024*1024)
									{
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										vbuf_reset (&out);

										wbytes += vbuf_len (&out);
									}

									//
									// Перезапускаем таймер активности, чтобы  гарантировать
									// что нас не остановят прямо в процессе отдачи данных
									//
									[_io retain];
									admin_ingress_state_get (_io);
									if (fiber_sleep (cfg.batch_delay) < 0)
									{
										say_info ("%s: admin data collect and transfer cancelled, close connection", __func__);
										if (!net_io_is_closed (_io))
										{
											end (&out, format);
											net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
											net_io_flush (_io);
											[_io close];
										}
										[_io release];
										return;
									}
									[_io release];
								}
							}
						}
						else
						{
							for (int batch = 0; batch >= 0;)
							{
								batch = rcvr_info (&out, batch, NULL);
								if (batch >= 0)
								{
									if (vbuf_len (&out) > 1*1024*1024)
									{
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										vbuf_reset (&out);

										wbytes += vbuf_len (&out);
									}

									//
									// Перезапускаем таймер активности, чтобы  гарантировать
									// что нас не остановят прямо в процессе отдачи данных
									//
									admin_ingress_state_get (_io);
									if (fiber_sleep (cfg.batch_delay) < 0)
									{
										say_info ("%s: admin data collect and transfer cancelled, close connection", __func__);

										end (&out, format);
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										net_io_flush (_io);
										[_io close];
										return;
									}
								}
							}
						}
						end (&out, IFMT_YAML);
					}

					action help {
						start (&out, IFMT_YAML);
						vbuf_append (&out, help, sizeof (help) - 1);
						end (&out, IFMT_YAML);
					}

					action show_stat {
						start (&out, format);
						if (stat_prefix)
						{
							char prefix[strend - strstart + 1];
							memcpy (prefix, strstart, strend - strstart);
							prefix[strend - strstart] = '\0';
							for (int batch = 0; batch >= 0;)
							{
								batch = stat_info (&out, batch, 0, format, prefix);
								if (batch >= 0)
								{
									if (vbuf_len (&out) > 1*1024*1024)
									{
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										vbuf_reset (&out);

										wbytes += vbuf_len (&out);
									}

									//
									// Перезапускаем таймер активности, чтобы  гарантировать
									// что нас не остановят прямо в процессе отдачи данных
									//
									admin_ingress_state_get (_io);
									if (fiber_sleep (cfg.batch_delay) < 0)
									{
										say_info ("%s: admin data collect and transfer cancelled, close connection", __func__);

										end (&out, format);
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										net_io_flush (_io);
										[_io close];
										return;
									}
								}
							}
						}
						else
						{
							for (int batch = 0; batch >= 0;)
							{
								batch = stat_info (&out, batch, 0, format, NULL);
								if (batch >= 0)
								{
									if (vbuf_len (&out) > 1*1024*1024)
									{
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										vbuf_reset (&out);

										wbytes += vbuf_len (&out);
									}

									//
									// Перезапускаем таймер активности, чтобы  гарантировать
									// что нас не остановят прямо в процессе отдачи данных
									//
									admin_ingress_state_get (_io);
									if (fiber_sleep (cfg.batch_delay) < 0)
									{
										say_info ("%s: admin data collect and transfer cancelled, close connection", __func__);

										end (&out, format);
										net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
										net_io_flush (_io);
										[_io close];
										return;
									}
								}
							}
						}
						end (&out, format);
					}

					action show_shard {
						start (&out, IFMT_YAML);
						rcvr_shard_info (&out);
						end (&out, IFMT_YAML);
					}

					action lua_exec {
#if CFG_lua_path
						//
						// Обработка отдельной LUA-команды
						//
						start (&out, IFMT_YAML);
						exec_lua (strstart, strend - strstart, &out);
						end (&out, IFMT_YAML);
#endif
					}

					action lua_repl {
#if CFG_lua_path
						//
						// Выводим YAML признак начала обработки команды
						//
						start (&out, IFMT_YAML);
						//
						// Выводим подсказку и промпт
						//
						vbuf_append_lit (&out, "-- lua repl, type ### to exit" CRLF "> ");
						//
						// Переводим клиента в режим обработки потока LUA-команд
						//
						state->flags |= ADMIN_INGRESS_STATE_FLAGS_LUA_REPL;
#endif
					}

					action reload_configuration {
						if (reload_cfg () < 0)
							fail (&out, cfg_err, cfg_err_len);
						else
							ok (&out, NULL);
					}

					action save_snapshot {
						//
						// Принудительно разрываем журнал и запрашиваем сброс снапшота
						//
						if (rcvr_wlog_cut () && rcvr_snapshot_request ())
							ok (&out, "snapshot requested, will be run later ...");
						else
							msg (&out, "fail", "snapshot request failed, check shard state with shard show command");
					}

					action save_core {
						if (coredump (60) >= 0)
						{
							ok (&out, NULL);
						}
						else
						{
							const char* e = strerror_o (errno);
							fail (&out, e, strlen (e));
						}
					}

					check = "ch"("e"("c"("k")?)?)?;
					configuration = "co"("n"("f"("i"("g"("u"("r"("a"("t"("i"("o"("n")?)?)?)?)?)?)?)?)?)?)?;
					coredump = "co"("r"("e"("d"("u"("m"("p")?)?)?)?)?)?;
					decr = "dec"("r")?;
					enable = "en"("a"("b"("l"("e")?)?)?)?;
					exec = "ex"("e"("c")?)?;
					exit = "e"("x"("i"("t")?)?)? | "q"("u"("i"("t")?)?)?;
					fiber = "fi"("b"("e"("r")?)?)?;
					help = "h"("e"("l"("p")?)?)?;
					incr = "inc"("r")?;
					info = "in"("f"("o")?)?;
					log = "log"("_"("l"("e"("v"("e"("l")?)?)?)?)?)?;
					lua = "lu"("a")?;
					slab = "sl"("a"("b")?)?;
					salloc = "sa"("l"("l"("o"("c")?)?)?)?;
					palloc = "pa"("l"("l"("o"("c")?)?)?)?;
					malloc = "ma"("l"("l"("o"("c")?)?)?)?;
					reload = "re"("l"("o"("a"("d")?)?)?)?;
					save = "sa"("v"("e")?)?;
					shard = "sh"("a"("r"("d")?)?)?;
					show = "sh"("o"("w")?)?;
					snapshot = "sn"("a"("p"("s"("h"("o"("t")?)?)?)?)?)?;
					stat = "st"("a"("t")?)?;
					string = [^\r\n]+ >{strstart = p;} %{ strend = p; };
					net = "n"("e"("t")?)? %{ info_net = 1;};

					info_string = string %{ info_string = 1;};
					info_opt = (" "+ (net | info_string))?;

					format_yaml = "yaml" %{ format = IFMT_YAML; };
					format_stat = "stat" %{ format = IFMT_STAT; };
					format_prom = "prom" %{ format = IFMT_PROMETEUS; };
					format = (" "+ (format_yaml | format_stat | format_prom));

					st_prefix_opt = (" "+ string)? %{ stat_prefix = 1; };
					stat_opt = (format? | format st_prefix_opt);

					commands = (
						help                      %help                                                                     |
						exit                      %{ net_io_flush (_io); [_io close]; return; }                             |
						show " "+ info info_opt   %show_info                                                                |
						show " "+ fiber           %{ start (&out, IFMT_YAML); fiber_info (&out); end (&out, IFMT_YAML); }   |
						show " "+ configuration   %show_configuration                                                       |
						show " "+ slab            %{ start (&out, IFMT_YAML); salloc_info (&out); end (&out, IFMT_YAML); }  |
						show " "+ salloc          %{ start (&out, IFMT_YAML); salloc_info (&out); end (&out, IFMT_YAML); }  |
						show " "+ palloc          %{ start (&out, IFMT_YAML); palloc_info (&out); end (&out, IFMT_YAML); }  |
						show " "+ malloc          %{ start (&out, IFMT_YAML); malloc_infov (&out); end (&out, IFMT_YAML); } |
						show " "+ stat stat_opt   %show_stat                                                                |
						show " "+ shard           %show_shard                                                               |
						enable " "+ coredump      %{ maximize_core_rlimit (); ok (&out, NULL); }                            |
						save " "+ coredump        %save_core                                                                |
						save " "+ snapshot		  %save_snapshot                                                            |
						incr " "+ log         	  %{log_level (&out, "ALL", NULL, 1); }                                     |
						decr " "+ log         	  %{log_level (&out, "ALL", NULL, -1); }                                    |
						incr " "+ log " "+ string %{log_level (&out, strstart, strend, 1); }                                |
						decr " "+ log " "+ string %{log_level (&out, strstart, strend, -1); }                               |
						exec " "+ lua " "+ string %lua_exec                                                                 |
						exec " "+ lua             %lua_repl                                                                 |
						check " "+ slab           %{ salloc_validate (); ok (&out, NULL); }                                 |
						check " "+ salloc         %{ salloc_validate (); ok (&out, NULL); }                                 |
						reload " "+ configuration %reload_configuration
					);

					main := space* commands <: space*;

					write init;
					write exec;
				}%%
			}

			//
			// Если команду не удалось полностью разобрать
			//
			if (p != pe)
			{
				start (&out, IFMT_YAML);
				vbuf_append (&out, unknown_command, sizeof (unknown_command) - 1);
				end (&out, IFMT_YAML);
			}
		}

		//
		// Если нет данных для ответа, то сообщаем об ошибке
		//
		if ((wbytes + vbuf_len (&out)) == 0)
			msg (&out, "warn", "empty output ...");
		//
		// Копируем оставшуюся часть ответа на запрос в выходной буфер
		//
		if (vbuf_len (&out) > 0)
			net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, vbuf_len (&out));
		//
		// Если накоплены какие-то данные то запускаем их отправку клиенту
		// чтобы пока мы ждём завершения какой-либо операции данные уже
		// отправлялись
		//
		net_io_start (_io, EV_WRITE);

		//
		// Перед следующим циклом чистим мусор, накопленный в fiber
		//
		fiber_gc ();
	}

	//
	// Снова запускаем приём данных от клиента
	//
	net_io_start (_io, EV_READ);
}

/**
 * @brief Сервис, принимающий соединения на основном порту администратора
 */
static net_service* g_admin = nil;

/**
 * @brief Сервис, принимающий соединения на дополнительном порту администратора
 */
static net_service* g_admin2 = nil;

/**
 * @brief Презапуск модуля с запуском/остановкой сервисов обслуживания портов
 *        администратора в зависимости от текущего состояния процесса
 */
static void
admin_restart (void)
{
	int admin_limit = MIN (cfg.admin_limit, 1024);

	//
	// Сервис на основном порту запускаем если данный процесс смог стать
	// основным. Это позволяет запустить обслуживание запросов как можно
	// раньше при старте программы, чтобы в процессе загрузки процесс уже
	// мог отвечать на запросы администратора
	//
	if (!g_admin && cfg.admin_addr && primary_pid_locked ())
	{
		g_admin = [[net_service alloc] init_with_addr:cfg.admin_addr clients:admin_limit workers:1024];
		net_service_set (g_admin, admin_preprocess, admin_postprocess);
	}

	//
	// Если разрешён запуск в режиме локальной копии, то возможно придётся
	// использовать дополнительный порт, так как основной будет занят
	// другим процессом
	//
	if (cfg.local_hot_standby)
	{
		//
		// Если сервис на дополнительном порту уже запущен, то проверяем
		// условия его остановки
		//
		if (g_admin2)
		{
			//
			// Останавливаем сервис сразу же как только удалось стать основным
			// процессом не важно в каком режиме
			//
			if (primary_pid_locked ())
			{
				net_service_stop (g_admin2);
				[g_admin2 release];
				g_admin2 = nil;
			}
		}
		//
		// Иначе проверяем условия запуска сервиса на дополнительном
		// порту
		//
		else
		{
			//
			// Условием запуска сервиса администрирования на дополнительном
			// порту является запуск второго процесса на той же конфигурации.
			// В остальных случаях администраторы должны сами разводить
			// инстансы по разным портам, если им это надо
			//
			if (cfg.admin_addr2 && !primary_pid_locked ())
			{
				g_admin2 = [[net_service alloc] init_with_addr:cfg.admin_addr2 clients:admin_limit workers:1024];
				net_service_set (g_admin2, admin_preprocess, admin_postprocess);
			}
		}
	}
}

/**
 * @brief Инициализация модуля
 */
static void
admin_init (void)
{
	admin_restart ();
}

/**
 * @brief Приводим адреса к стандартному виду
 */
static int
admin_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	if (net_fixup_addr (&_new->admin_addr, _new->admin_port) < 0)
	{
		say_error ("%s: option 'admin_addr' is overridden by 'admin_port'", __func__);
		++errors;
	}

	if (net_fixup_addr (&_new->admin_addr2, _new->admin_port2) < 0)
	{
		say_error ("%s: option 'admin_addr2' is overridden by 'admin_port2'", __func__);
		++errors;
	}

	//
	// Проверяем таймаут
	//
	if (_new->admin_timeout < 1.0)
	{
		say_error ("%s: admin_timeout can't be less than 1 second", __func__);
		++errors;
	}

	return (errors > 0) ? -1 : 0;
}

static const char* g_module_depend[] = {"net/service", NULL};
static struct tnt_module g_admin_module =
{
	.name         = "admin",
	.depend       = g_module_depend,
	.init         = admin_init,
	.restart      = admin_restart,
	.check_config = admin_config_check
};

register_module (g_admin_module)
register_source ()
