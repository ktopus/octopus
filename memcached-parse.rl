/**
 * @file
 * @brief Модуль разбора команд протокола Memcached
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <octopus_ev.h>
#include <fiber.h>
#include <util.h>
#include <tbuf.h>
#include <net_io.h>
#include <say.h>

#include "memcached.h"

/**
 * @name Ответы Memcached
 */
/** @{*/
static const char g_ERROR[] = "ERROR"CRLF;
static const char g_CLIENT_ERROR[] = "CLIENT_ERROR"CRLF;
static const char g_CRLF[] = CRLF;
/** @}*/

/**
 * @brief Конструктор набора параметров команды
 */
static void
memcached_paramInit (struct MC_Param* _params)
{
	assert (_params);

	_params->keys     = NULL;
	_params->noreply  = false;
	_params->value    = 0;
	_params->uflags   = 0;
	_params->exptime  = 0;
	_params->sid      = 0;
	_params->bytes    = 0;
	_params->data     = NULL;
}

/**
 * @brief Передать клиенту сообщение об ошибке разбора команды
 */
static void
memcached_parseError (struct MC_Param *_params, struct netmsg_head* _wbuf)
{
	say_warn ("%s: memcached parse error", __func__);

	MC_ADD_IOV_LIT_NR (_params->noreply, g_ERROR, _wbuf);
}

/**
 * @brief Квотирование символов '\r', '\n' и непечатных символов
 *
 * Результат работы функции сохраняется во внутреннем буфере и возвращается
 * указатель на него
 */
static const char *
memcached_quote (const char* _p, int _len)
{
	static char buf[40*2 + 3 + 1]; /* 40*2 + '...' + \0 */

	char* b = buf;

	for (int i = 0; i < MIN (_len, 40); ++i)
	{
		if ((' ' <= _p[i]) && (_p[i] <= 'z'))
		{
			*b++ = _p[i];
		}

		else if (_p[i] == '\r')
		{
			*b++ = '\\';
			*b++ = 'r';
		}

		else if (_p[i] == '\n')
		{
			*b++ = '\\';
			*b++ = 'n';
		}
		else
		{
			*b++ = '?';
		}
	}

	if (_len > 40)
	{
		*b++ = '.';
		*b++ = '.';
		*b++ = '.';
	}

	*b = '\0';

	return buf;
}

%%machine memcached;
%%write data;

int
memcached_dispatch (const struct MC_Config* _config, int _fd, struct tbuf* _rbuf,
					struct netmsg_head* _wbuf)
{
	assert (_config);
	assert (_rbuf);
	assert (_wbuf);

	//
	// Переменная состояния для конечного автомата, сгенерированного Ragel
	//
	int cs;

	//
	// Начало анализируемого буфера (используется конечным автоматом Ragel)
	//
	char* p = (char*)_rbuf->ptr;

	//
	// Конец анализируемого буфера (используется конечным автоматом Ragel)
	//
	char* pe = (char*)_rbuf->end;

	//
	// Признак завершения обработки команды
	//
	bool done = false;

	//
	// Вспомогательный маркер начала значения
	//
	const char* mark;

	//
	// Параметры выполняемой команды
	//
	struct MC_Param params;
	memcached_paramInit (&params);

	say_debug ("%s, %s'", __func__, memcached_quote (p, (int)(pe - p)));

	%%{
		#
		# Одиночный ключ представляет собой любую последовательность байт,
		# которые не являются ' ', '\r', '\n'
		#
		action kmark
		{
			//
			// Запоминаем начало ключа
			//
			params.keys = p;

			//
			// Проматываем указатель так, чтобы он указывал на последний символ
			// перед символом, который не входит в ключ. Это необходимо, чтобы
			// корректно сработал анализатор при дальнейшем разборе входного
			// потока
			//
			while (((p + 1) < pe) && (p[1] != ' ') && (p[1] != '\r') && (p[1] != '\n'))
				++p;

			//
			// Если вышли за границы буфера, то возвращаем указатель в начальное положение
			//
			if ((p + 1) == pe)
				p = params.keys;
		}

		#
		# Список ключей представляет собой последовательность любых байт,
		# кроме '\r' и '\n'
		#
		action ksmark
		{
			//
			// Запоминаем начало списка ключей, разделённых пробелами
			//
			params.keys = p;

			//
			// Проматываем указатель так, чтобы он указывал на последний символ
			// перед символом, который не входит в список ключей (пробел входит).
			// Это необходимо, чтобы корректно сработал анализатор при дальнейшем
			// разборе входного потока
			//
			while (((p + 1) < pe) && (p[1] != '\r') && (p[1] != '\n'))
				++p;

			//
			// Если вышли за границы буфера, то возвращаем указатель в начальное положение
			//
			if ((p + 1) == pe)
				p = params.keys;
		}

		action exptime
		{
			//
			// Из memcached/protocol.txt (Expiration times)
			//
			// Время может быть задано либо как Unix Time (число секунд, начиная с
			// 1 января 1970 года), либо как число секунд, начиная от текущего времени.
			// Во втором случае число не может превышать 30 дней (60*60*24*30 секунд).
			// Если число превышает заданное значение, то это означает, что время задано
			// как Unux Time
			//
			params.exptime = memcached_natoq (mark, p);
			if ((params.exptime > 0) && (params.exptime <= 60*60*24*30))
				params.exptime += ev_now ();
		}

		action read
		{
			//
			// Размер уже разобранных данных (нужно для правильного восстановления
			// указателей парсера после добавления данных в буфер и перераспределения
			// памяти)
			//
			size_t parsed = p - (char*)_rbuf->ptr;

			//
			// Пока не все указанные в команде данные прочитаны (+ \r\n)
			//
			while ((tbuf_len (_rbuf) - parsed) < (params.bytes + 2))
			{
				//
				// Загружаем данные в буфер (здесь память буфера может быть при необходимости
				// переаллоцирована)
				//
				ssize_t r = fiber_recv (_fd, _rbuf);
				if (r <= 0)
				{
					say_debug ("%s: read returned %"PRIi64", closing connection", __func__, r);
					return -1;
				}
			}

			//
			// Из-за того, что буфер может переаллоцироваться при получении новых
			// данных необходимо восстановить правильные указатели
			//
			p  = _rbuf->ptr + parsed;
			pe = _rbuf->end;

			//
			// Если данные не завершаются \r\n, то завершаем обработку команды с ошибкой
			//
			if (strncmp ((char *)(p + params.bytes), g_CRLF, sizeof (g_CRLF) - 1) != 0)
			{
				memcached_parseError (&params, _wbuf);
				return 0;
			}

			//
			// Данные команды
			//
			params.data = p;

			//
			// Перематываем указатель за пределы прочитанных данных
			//
			p += params.bytes + 2;
		}

		action done
		{
			memcached_statsAddRead (_config, p - (char*)_rbuf->ptr);
			tbuf_ltrim (_rbuf, p - (char*)_rbuf->ptr);

			done = true;
		}

		printable = [^ \t\r\n];
		key       = printable >kmark;
		keys      = printable >ksmark;
		exptime   = digit+ >{ mark = p; } %exptime;
		uflags    = digit+ >{ mark = p; } %{ params.uflags = memcached_natoq (mark, p); };
		bytes     = digit+ >{ mark = p; } %{ params.bytes = memcached_natoq (mark, p); };
		value     = digit+ >{ mark = p; } %{ params.value = memcached_natoq (mark, p); };
		sid       = digit+ >{ mark = p; } %{ params.sid = memcached_natoq (mark, p); };
		eol       = "\r\n" @{ ++p; };
		spc       = " "+;
		noreply   = (spc "noreply"i %{ params.noreply = true; })?;
		store     = spc key spc uflags spc exptime spc bytes noreply spc? eol;
		store_cas = spc key spc uflags spc exptime spc bytes spc value noreply spc? eol;

		#
		# Стандартные команды протокола Memcached
		#
		set       = "set"i store @read @done @{ memcached_set (_config, &params, _wbuf); };
		add       = "add"i store @read @done @{ memcached_add (_config, &params, _wbuf); };
		replace   = "replace"i store @read @done @{ memcached_replace (_config, &params, _wbuf); };
		cas       = "cas"i store_cas @read @done @{ memcached_cas (_config, &params, _wbuf); };
		append    = "append"i store @read @done @{ memcached_append (_config, &params, 1, _wbuf); };
		prepend   = "prepend"i store @read @done @{ memcached_append (_config, &params, -1, _wbuf); };
		incr      = "incr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &params, 1, _wbuf); };
		decr      = "decr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &params, -1, _wbuf); };
		touch     = "touch"i spc key spc exptime noreply spc? eol @done @{ memcached_touch (_config, &params, _wbuf); };
		del       = "delete"i spc key noreply spc? eol @done @{ memcached_del (_config, &params, _wbuf); };
		get       = "get"i spc keys spc? eol @done @{ memcached_get (_config, &params, 1, _wbuf); };
		gets      = "gets"i spc keys spc? eol @done @{ memcached_get (_config, &params, -1, _wbuf); };
		gat       = "gat"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &params, 1, _wbuf); };
		gats      = "gats"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &params, -1, _wbuf); };
		flush_all = "flush_all"i spc sid noreply spc? eol @done @{ memcached_flushAll (_config, &params, _wbuf); };
		stats     = "stats"i eol @done @{ memcached_stats (_config, &params, _wbuf); };
		version   = "version"i eol @done @{ memcached_version (_config, &params, _wbuf); };
		quit      = "quit"i eol @done @{ return -1; };

		#
		# Внутренняя команда. Только для использования в тестах
		#
		getsid = "getsid"i spc sid spc keys spc? eol @done @{ memcached_getsid (_config, &params, _wbuf); };

		main := set       |
				add       |
				replace   |
				cas       |
				append    |
				prepend   |
				incr      |
				decr      |
				touch     |
				del       |
				get       |
				gets      |
				gat       |
				gats      |
				flush_all |
				stats     |
				version   |
				quit      |
				getsid;
	}%%

	%%write init;
	%%write exec;

	if (!done)
	{
		say_debug ("%s: parse failed at: '%s'", __func__, memcached_quote (p, (int)(pe - p)));
		MC_ADD_IOV_LIT_NR (params.noreply, g_CLIENT_ERROR, _wbuf);
		return -1;
	}

	return 1;
}

register_source ()
