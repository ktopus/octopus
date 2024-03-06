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
 * @brief Длина строки CRLF
 */
#define g_CRLF_LEN (sizeof (g_CRLF) - 1)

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
	struct MC_Param param;
	memcached_paramInit (&param);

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
			param.keys = p;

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
				p = param.keys;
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
			param.keys = p;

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
				p = param.keys;
		}

		action exptime
		{
			param.exptime = memcached_natoq (mark, p);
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
			while ((tbuf_len (_rbuf) - parsed) < (param.bytes + g_CRLF_LEN))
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
			// Если данные не завершаются \r\n, то завершаем обработку команды с
			// ошибкой, но при этом обработку команд не завершаем, а учитываем
			// прочитанные данные в статистике и выбрасываем весь буфер (то есть
			// переходим к ожиданию данных от клиента)
			//
			if (strncmp ((char *)(p + param.bytes), g_CRLF, g_CRLF_LEN) != 0)
			{
				memcached_statsAddRead (_config, tbuf_len (_rbuf));
				tbuf_ltrim (_rbuf, tbuf_len (_rbuf));

				memcached_parseError (&param, _wbuf);
				return 0;
			}

			//
			// Данные команды
			//
			param.data = p;

			//
			// Перематываем указатель за пределы прочитанных данных
			//
			p += param.bytes + g_CRLF_LEN;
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
		uflags    = digit+ >{ mark = p; } %{ param.uflags = memcached_natoq (mark, p); };
		bytes     = digit+ >{ mark = p; } %{ param.bytes = memcached_natoq (mark, p); };
		value     = digit+ >{ mark = p; } %{ param.value = memcached_natoq (mark, p); };
		sid       = digit+ >{ mark = p; } %{ param.sid = memcached_natoq (mark, p); };
		eol       = "\r\n" @{ ++p; };
		spc       = " "+;
		noreply   = (spc "noreply"i %{ param.noreply = true; })?;
		store     = spc key spc uflags spc exptime spc bytes noreply spc? eol;
		store_cas = spc key spc uflags spc exptime spc bytes spc value noreply spc? eol;

		#
		# Стандартные команды протокола Memcached
		#
		set       = "set"i store @read @done @{ memcached_set (_config, &param, _wbuf); };
		add       = "add"i store @read @done @{ memcached_add (_config, &param, _wbuf); };
		replace   = "replace"i store @read @done @{ memcached_replace (_config, &param, _wbuf); };
		cas       = "cas"i store_cas @read @done @{ memcached_cas (_config, &param, _wbuf); };
		append    = "append"i store @read @done @{ memcached_append (_config, &param, 1, _wbuf); };
		prepend   = "prepend"i store @read @done @{ memcached_append (_config, &param, -1, _wbuf); };
		incr      = "incr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &param, 1, _wbuf); };
		decr      = "decr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &param, -1, _wbuf); };
		touch     = "touch"i spc key spc exptime noreply spc? eol @done @{ memcached_touch (_config, &param, _wbuf); };
		del       = "delete"i spc key noreply spc? eol @done @{ memcached_del (_config, &param, _wbuf); };
		get       = "get"i spc keys spc? eol @done @{ memcached_get (_config, &param, 1, _wbuf); };
		gets      = "gets"i spc keys spc? eol @done @{ memcached_get (_config, &param, -1, _wbuf); };
		gat       = "gat"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &param, 1, _wbuf); };
		gats      = "gats"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &param, -1, _wbuf); };
		flush_all = "flush_all"i spc sid noreply spc? eol @done @{ memcached_flushAll (_config, &param, _wbuf); };
		stats     = "stats"i eol @done @{ memcached_stats (_config, &param, _wbuf); };
		version   = "version"i eol @done @{ memcached_version (_config, &param, _wbuf); };
		quit      = "quit"i eol @done @{ return -1; };

		#
		# Внутренняя команда. Только для использования в тестах
		#
		getsid = "getsid"i spc sid spc keys spc? eol @done @{ memcached_getsid (_config, &param, _wbuf); };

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

	//
	// Если возникла проблема с обработкой входного потока
	//
	if (!done)
	{
		//
		// Выбрасываем из буфера данные до точки, в которой возникла ошибка
		//
		memcached_statsAddRead (_config, p - (char*)_rbuf->ptr);
		tbuf_ltrim (_rbuf, p - (char*)_rbuf->ptr);

		//
		// Выводим предупреждение в лог с места, в котором не удалось разобрать
		// данные, и до конца буфера
		//
		say_warn ("%s: parse failed at: '%s'", __func__, memcached_quote (_rbuf->ptr, tbuf_len (_rbuf)));

		//
		// Пытаемся найти в оставшихся в буфере данных CRLF выбрасывая из буфера
		// по одному символу
		//
		while ((tbuf_len (_rbuf) >= g_CRLF_LEN) && (strncmp (_rbuf->ptr, g_CRLF, g_CRLF_LEN) != 0))
		{
			memcached_statsAddRead (_config, 1);
			tbuf_ltrim (_rbuf, 1);
		}

		//
		// Если нашли, то выбрасываем только оставшийся в буфере CRLF (то есть
		// вместе с предыдущим поиском по сути выбрасываем строку, в которой
		// была найдена ошибка)
		//
		if (tbuf_len (_rbuf) >= g_CRLF_LEN)
		{
			memcached_statsAddRead (_config, g_CRLF_LEN);
			tbuf_ltrim (_rbuf, g_CRLF_LEN);
		}
		//
		// Если не нашли, то выбрасываем весь оставшийся буфер (то есть переходим
		// к ожиданию данных от клиента)
		//
		else
		{
			memcached_statsAddRead (_config, tbuf_len (_rbuf));
			tbuf_ltrim (_rbuf, tbuf_len (_rbuf));
		}

		//
		// Пишем в ответ клиенту, что сервер его не понял, но соединение не
		// закрываем и переходим к попытке повторного разбора данных с новой
		// строки или ожиданию данных от клиента
		//
		memcached_parseError (&param, _wbuf);
	}

	return 1;
}

register_source ()
