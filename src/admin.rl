/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */
#include <config.h>

#include <stdio.h>
#include <stdbool.h>
#include <unistd.h>
#include <stdlib.h>

#include <third_party/luajit/src/lua.h>

#include <util.h>
#include <fiber.h>
#include <palloc.h>
#include <salloc.h>
#include <stat.h>
#include <tbuf.h>
#include <net.h>
#include <pickle.h>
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
	" - sh[ow] sl[ab]"CRLF
	" - sh[ow] pa[lloc]"CRLF
	" - sh[ow] st[at] [yaml|stat] [<name of stat block>|<prefix of stat block>[*]]"CRLF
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
	" - ch[eck] sl[ab]"CRLF
	" - re[load] co[nfiguration]"CRLF;

static const char unknown_command[] = "Unknown command. Try typing help." CRLF;

%%{
	machine admin;
	write data;
}%%

static void
start (struct tbuf* _out, u8 _fmt)
{
	if (_fmt == IFMT_YAML)
		tbuf_printf (_out, "---"CRLF);
}

static void
end (struct tbuf* _out, u8 _fmt)
{
	if (_fmt == IFMT_YAML)
		tbuf_printf (_out, "..."CRLF);
	else
		tbuf_printf (_out, "END"CRLF);

	/* dirty hack to compile with clang */
	(void)admin_error;
	(void)admin_en_main;
	(void)admin_first_final;
}

static void
msg (struct tbuf* _out, const char* _code, const char* _msg)
{
	assert (_out);
	assert (_code);

	start (_out, IFMT_YAML);
	tbuf_printf (_out, "%s%s%s" CRLF, _code, _msg ? ": " : "", _msg ? _msg : "");
	end (_out, IFMT_YAML);
}

static void
ok (struct tbuf* _out, const char* _msg)
{
	msg (_out, "ok", _msg);
}

static void
fail (struct tbuf* _out, const struct tbuf* _err)
{
	start (_out, IFMT_YAML);
	tbuf_printf (_out, "fail:%.*s" CRLF, (int)tbuf_len(_err), (char*)_err->ptr);
	end (_out, IFMT_YAML);
}

#if CFG_lua_path
/**
 * @brief Запустить заданный LUA код
 */
static void
exec_lua (const char* _code, int _len, struct tbuf* _out)
{
	assert (_code);
	assert (_out);
	assert (!fiber->L);

	if (!cfg.admin_exec_lua)
	{
		tbuf_printf (_out, "error: command is disabled" CRLF);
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
	// Формируем C-строку завершённую '\0' (tbuf_append добавит его
	// автоматически)
	//
	struct tbuf code = TBUF (NULL, 0, fiber->pool);
	tbuf_append (&code, _code, _len);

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
			tbuf_printf (_out, "error: syntax, %s" CRLF, lua_tostring (L, -1));
			lua_settop (L, top);
			return;

		case LUA_ERRMEM:
			tbuf_printf (_out, "error: memory, %s" CRLF, lua_tostring (L, -1));
			lua_settop (L, top);
			return;

		default:
			break;
	}

	//
	// Выполняем LUA код в отдельном потоке
	//
	@try
	{
		luaO_tcall (L, 0);
	}
	@catch (Error* e)
	{
		tbuf_printf (_out, "error: %s" CRLF, [e reason]);
		lua_settop (L, top);
		[e release];
		return;
	}
	@catch (...)
	{
		tbuf_printf (_out, "error: unknown" CRLF);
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
			tbuf_append (_out, rs, len);
			tbuf_append (_out, CRLF, 2);
		}
	}

	lua_settop (L, top);
}
#endif

static void
log_level(struct tbuf *out, const char *strstart, const char *strend, int diff)
{
	const char *too_long = "too long source";
	const char *not_found = "unknown source";
	int len = strend ? strend - strstart : strlen(strstart);
	if (len > 64) {
		fail(out, &TBUF(too_long, strlen(too_long), NULL));
	} else {
		char *filename = alloca(len + 1);
		memcpy(filename, strstart, len);
		filename[len] = 0;
		if (say_level_source(filename, diff))
			ok (out, NULL);
		else
			fail (out, &TBUF (not_found, strlen (not_found), NULL));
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
	ev_timer_set   (&s->timeout, 60.0, 0);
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

	//
	// Проверяем не только наличие данных в буфере, но и подключение
	// клиента к сервису, так как отсутствие такого подключения является
	// признаком принудительного закрытия соединения с клиентом (например
	// при остановке сервиса)
	//
	if (net_ingress_service ((net_ingress*)_io) && (tbuf_len (net_io_rbuf (_io)) > 0))
	{
		char* ptr = net_io_rbuf (_io)->ptr;
		char* end = net_io_rbuf (_io)->end;
		while ((ptr != end) && (*ptr != '\r') && (*ptr != '\n'))
			++ptr;

		if (ptr != end)
			return ptr;
	}

	return NULL;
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
admin_dispatch (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);

	//
	// Получение состояния клиента (при подключении клиента состояние создаётся,
	// в остальных случаях только перезапускается таймер активности)
	//
	struct admin_ingress_state* state = admin_ingress_state_get (_io);

	//
	// Проверяем наличие данных в буфере (буфер может быть пуст если это
	// реакция на подключение клиента)
	//
	if (tbuf_len (net_io_rbuf (_io)) == 0)
		return;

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
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		struct tbuf err = TBUF (NULL, 0, fiber->pool);

		//
		// Заменяем все '\r' и '\n' на '\0' и находим конец буфера или начало
		// следующего запроса
		//
		while ((pe != net_io_rbuf (_io)->end) && ((*pe == '\r') || (*pe == '\n')))
			*(pe++) = '\0';
		//
		// Извлекаем запрос из входного буфера
		//
		char* p = read_bytes (net_io_rbuf (_io), (void*)pe - net_io_rbuf (_io)->ptr);
		//
		// Ищем конец запроса
		//
		while (*(pe - 1) == '\0')
			--pe;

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
				tbuf_append_lit (&out, "> ");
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
			int   cs;
			char* eof         = pe;
			char* strstart    = NULL;
			char* strend      = NULL;
			int   info_net    = 0;
			u8    format      = IFMT_YAML;
			u8    stat_prefix = 0;
			int   info_string = 0;

			%%{
				action show_configuration {
					start (&out, IFMT_YAML);
					tbuf_append_lit (&out, "configuration:"CRLF);

					char* key;
					char* value;
					octopus_cfg_iterator_t* i = octopus_cfg_iterator_init ();
					while ((key = octopus_cfg_iterator_next (i, &cfg, &value)))
					{
						if (value)
						{
							tbuf_printf (&out, "  %s: \"%s\""CRLF, key, value);
							free (value);
						}
						else
						{
							tbuf_printf (&out, "  %s: (null)"CRLF, key);
						}
					}

					end (&out, IFMT_YAML);
				}

				action show_info {
					start (&out, IFMT_YAML);
					if (info_net)
					{
						rcvr_info (&out, "net");
					}
					else if (info_string)
					{
						char buf[strend - strstart];
						memcpy (buf, strstart, strend - strstart);
						buf[strend - strstart] = '\0';
						rcvr_info (&out, buf);
					}
					else
					{
						rcvr_info (&out, NULL);
					}
					end (&out, IFMT_YAML);
				}

				action help {
					start (&out, IFMT_YAML);
					tbuf_append (&out, help, sizeof (help) - 1);
					end (&out, IFMT_YAML);
				}

				action show_stat {
					start (&out, format);
					if (stat_prefix)
					{
						char prefix[strend - strstart + 1];
						memcpy (prefix, strstart, strend - strstart);
						prefix[strend - strstart] = '\0';
						stat_info (&out, 0, format, prefix);
					}
					else
					{
						stat_info (&out, 0, format, NULL);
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
					tbuf_append_lit (&out, "-- lua repl, type ### to exit" CRLF "> ");
					//
					// Переводим клиента в режим обработки потока LUA-команд
					//
					state->flags |= ADMIN_INGRESS_STATE_FLAGS_LUA_REPL;
#endif
				}

				action mod_exec {
					//
					// FIXME: реализовать возможность запуска команды для заданного
					//        модуля а не только для модуля по умолчанию
					//
					start (&out, IFMT_YAML);
					if (module (NULL)->exec)
						module (NULL)->exec (strstart, strend - strstart, &out);
					else
						tbuf_printf (&out, "unimplemented" CRLF);
					end (&out, IFMT_YAML);
				}

				action reload_configuration {
					if (reload_cfg() < 0)
						fail (&out, &TBUF (cfg_err, cfg_err_len, NULL));
					else
						ok (&out, NULL);
				}

				action save_snapshot {
					//
					// Принудительно разрываем журнал
					//
					rcvr_wlog_cut ();
					//
					// Запрашиваем сброс снапшота с задержкой в 2*nop_hb_delay
					//
					if (rcvr_snapshot_request ())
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
						tbuf_printf (&err, "%s", strerror_o (errno));
						fail (&out, &err);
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
				mod = "mo"("d")?;
				palloc = "pa"("l"("l"("o"("c")?)?)?)?;
				reload = "re"("l"("o"("a"("d")?)?)?)?;
				save = "sa"("v"("e")?)?;
				shard = "sh"("a"("r"("d")?)?)?;
				show = "sh"("o"("w")?)?;
				slab = "sl"("a"("b")?)?;
				snapshot = "sn"("a"("p"("s"("h"("o"("t")?)?)?)?)?)?;
				stat = "st"("a"("t")?)?;
				string = [^\r\n]+ >{strstart = p;} %{ strend = p; };
				net = "n"("e"("t")?)? %{ info_net = 1;};

				info_string = string %{ info_string = 1;};
				info_opt = (" "+ (net | info_string))?;

				format_yaml = "yaml" %{ format = IFMT_YAML; };
				format_stat = "stat" %{ format = IFMT_STAT; };
				format_opt = (" "+ (format_yaml | format_stat))?;

				st_prefix_opt = (" "+ string)? %{ stat_prefix = 1; };
				stat_opt = format_opt st_prefix_opt;

				commands = (
					help                      %help                                                                         |
					exit                      %{ net_io_flush (_io); [_io close]; return; }                                 |
					show " "+ info info_opt   %show_info                                                                    |
					show " "+ fiber           %{ start (&out, IFMT_YAML); fiber_info (&out); end (&out, IFMT_YAML); }       |
					show " "+ configuration   %show_configuration                                                           |
					show " "+ slab            %{ start (&out, IFMT_YAML); slab_stat (&out); end (&out, IFMT_YAML); }        |
					show " "+ palloc          %{ start (&out, IFMT_YAML); palloc_stat_info (&out); end (&out, IFMT_YAML); } |
					show " "+ stat stat_opt   %show_stat                                                                    |
					show " "+ shard           %show_shard                                                                   |
					enable " "+ coredump      %{ maximize_core_rlimit (); ok (&out, NULL); }                                |
					save " "+ coredump        %save_core                                                                    |
					save " "+ snapshot		  %save_snapshot                                                                |
					incr " "+ log         	  %{log_level (&out, "ALL", NULL, 1); }                                         |
					decr " "+ log         	  %{log_level (&out, "ALL", NULL, -1); }                                        |
					incr " "+ log " "+ string %{log_level (&out, strstart, strend, 1); }                                    |
					decr " "+ log " "+ string %{log_level (&out, strstart, strend, -1); }                                   |
					exec " "+ mod " "+ string %mod_exec                                                                     |
					exec " "+ lua " "+ string %lua_exec                                                                     |
					exec " "+ lua             %lua_repl                                                                     |
					check " "+ slab           %{ slab_validate (); ok (&out, NULL); }                                       |
					reload " "+ configuration %reload_configuration
				);

				main := space* commands <: space*;

				write init;
				write exec;
			}%%
		}

		if (p != pe)
		{
			start (&out, IFMT_YAML);
			tbuf_append (&out, unknown_command, sizeof (unknown_command) - 1);
			end (&out, IFMT_YAML);
		}

		//
		// Пишем ответ на запрос в выходной буфер
		//
		net_wbuf_add_dup (net_io_wbuf (_io), out.ptr, tbuf_len (&out));
		//
		// Если накоплены какие-то данные то запускаем их отправку клиенту
		// чтобы пока мы ждём завершения какой-либо операции данные уже
		// отправлялись
		//
		net_io_start (_io, EV_WRITE);

		//
		// Перед следующим циклом чистим мусор, накопленный нитью
		//
		fiber_gc ();
	}

	//
	// Снова запускаем приём данных от клиента
	//
	net_io_start (_io, EV_READ);
}

/**
 * @brief Сервис, принимающий соединения на основном порту
 */
static net_service* g_admin = nil;

/**
 * @brief Сервис, принимающий соединения на втором порту
 */
static net_service* g_admin2 = nil;

void
admin2_restart (void)
{
	if (cfg.local_hot_standby)
	{
		if (g_admin2)
		{
			if ((rcvr_mode () != RCVR_MODE_STARTUP) &&
				(rcvr_mode () != RCVR_MODE_STANDBY_LOCAL) &&
				(rcvr_mode () != RCVR_MODE_STANDBY_BEHOLDER))
			{
				net_service_stop (g_admin2);
				[g_admin2 release];
				g_admin2 = nil;
			}
		}
		else
		{
			if ((!primary_pid_locked () && (rcvr_mode () == RCVR_MODE_STARTUP)) ||
				(rcvr_mode () == RCVR_MODE_STANDBY_LOCAL) ||
				(rcvr_mode () == RCVR_MODE_STANDBY_BEHOLDER))
			{
				if (cfg.admin_addr2)
				{
					g_admin2 = [[net_service alloc] init_with_addr:cfg.admin_addr2 clients:16 workers:16];
					net_service_set (g_admin2, NULL, admin_dispatch);
				}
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
	if (cfg.admin_addr)
	{
		g_admin = [[net_service alloc] init_with_addr:cfg.admin_addr clients:16 workers:16];
		net_service_set (g_admin, NULL, admin_dispatch);
	}

	admin2_restart ();
}

/**
 * @brief Приводим адреса к стандартному виду
 */
static int
admin_fixup_addr(struct octopus_cfg* _new)
{
	extern void out_warning (int v, char *format, ...);

	if (net_fixup_addr (&_new->admin_addr, _new->admin_port) < 0)
		out_warning (0, "Option 'admin_addr' is overridden by 'admin_port'");

	if (net_fixup_addr (&_new->admin_addr2, _new->admin_port2) < 0)
		out_warning (0, "Option 'admin_addr2' is overridden by 'admin_port2'");

	return 0;
}

static const char* g_admin_depend_on[] = {"?onlineconf", "net/service", NULL};
static struct tnt_module g_admin_module =
{
	.depend_on    = g_admin_depend_on,
	.init         = admin_init,
	.check_config = admin_fixup_addr
};

register_module (g_admin_module)
register_source ()
