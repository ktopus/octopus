/**
 * @file
 * @brief Модуль разбора команд протокола Memcached
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>
#include <ctype.h>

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
 * @brief Найти последовательность символов '\r''\n' в строке, заданной
 *        указателями начала и конца
 *
 * @return указатель на символ после первой найденной последовательности
 *         '\r''\n' или на конец буфера
 */
static char*
memcached_find_CRLF (char* _b, char* _e)
{
	assert (_b <= _e);

	//
	// Пытаемся найти CRLF от места ошибки и до конца буфера
	//
	char* p = _b;
	while (((_e - p) >= g_CRLF_LEN) && (strncmp (p, g_CRLF, g_CRLF_LEN) != 0))
		++p;

	//
	// Если нашли, то выставляем pp на первый символ после CRLF
	//
	if ((_e - p) >= g_CRLF_LEN)
		p += g_CRLF_LEN;
	//
	// Если не нашли, то выставляем pp на конец буфера
	//
	else
		p = _e;

	//
	// Возвращаем первый символ после '\r''\n' или конец буфера
	//
	return p;
}

/**
 * @brief Квотирование символов '\r', '\n' и непечатных символов
 *
 * Результат работы функции сохраняется во внутреннем буфере и возвращается
 * указатель на него
 */
static const char *
memcached_quote (char* _out, const char* _p, int _len)
{
	static char buf[40*2 + 3 + 1]; /* 40*2 + '...' + \0 */

	char* b = _out ?: buf;

	for (int i = 0; i < MIN (_len, 40); ++i)
	{
		//
		// Чтобы отличить символы [] в составе данных и в маркере ошибки
		// выводим перед ними '\'
		//
		if ((_p[i] == '[') || (_p[i] == ']'))
		{
			*b++ = '\\';
			*b++ = _p[i];
		}
		//
		// Выводим в печатном виде символы возврата каретки и перевода строки
		//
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
		//
		// Все печатные символы выводим как есть
		//
		else if (isprint (_p[i]))
		{
			*b++ = _p[i];
		}
		//
		// Вместо непечатных символов выводим знак вопроса
		//
		else
		{
			*b++ = '?';
		}
	}

	if (_len >= 40)
	{
		*b++ = '.';
		*b++ = '.';
		*b++ = '.';
	}

	*b = '\0';

	return _out ?: buf;
}

/**
 * @brief Вывести в лог сообщение об ошибке и передать клиенту соответствующий
 *        код
 */
static void
memcached_parseError (struct tbuf* _buf _unused_, struct MC_Param *_params,
					  struct netmsg_head* _wbuf,
					  const char* _b, const char* _p, const char* _e,
					  const char* _msg)
{
	static char prefix[40*2 + 3 + 1];
	static char errorm[40*2 + 3 + 1];
	static char suffix[40*2 + 3 + 1];

	assert ((char*)_buf->ptr <= _b);
	assert (_b <= _p);
	assert (_p <= _e);
	assert (_e <= (char*)_buf->end);

	say_warn ("%s: parse failed at: '%s[%s]%s' %s", __func__,
			  memcached_quote (prefix, _b, (int)(_p - _b)),
			  (_p       < _e) ? memcached_quote (errorm, _p, 1) : "",
			  ((_p + 1) < _e) ? memcached_quote (suffix, _p + 1, (int)(_e - (_p + 1))) : "",
			  _msg);

	MC_ADD_IOV_LIT_NR (_params->noreply, g_ERROR, _wbuf);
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

	say_debug ("%s, %s'", __func__, memcached_quote (NULL, p, (int)(pe - p)));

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
				// Загружаем данные в буфер (здесь память буфера может быть при
				// необходимости переаллоцирована)
				//
				ssize_t r = fiber_recv (_fd, _rbuf);
				if (r <= 0)
				{
					say_debug ("%s: read returned %"PRIi64", closing connection", __func__, r);
					return -1;
				}
			}

			//
			// Из-за того, что буфер может переаллоцироваться при получении
			// новых данных необходимо восстановить правильные указатели
			//
			p  = _rbuf->ptr + parsed;
			pe = _rbuf->end;

			//
			// Проверяем, что данные завершаются CRLF
			//
			char* pp = memcached_find_CRLF (p + param.bytes, pe);
			if (pp != (p + param.bytes + g_CRLF_LEN))
			{
				//
				// Выводим сообщение об ошибке в лог и отправляем соответствующий
				// код клиенту
				//
				memcached_parseError (_rbuf, &param, _wbuf, _rbuf->ptr, p + param.bytes, pp,
									  "no CRLF found after given amount of bytes");

				//
				// Выбрасываем из буфера данные до точки, с которой можно попытаться
				// снова попробовать разбор команды или ждать данные от клиента
				//
				memcached_statsAddRead (_config, (int)(pp - (char*)_rbuf->ptr));
				tbuf_ltrim (_rbuf, (int)(pp - (char*)_rbuf->ptr));
				return 1;
			}

			//
			// Данные команды
			//
			param.data = p;

			//
			// Перематываем указатель за пределы прочитанных данных
			//
			p = pp;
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
		// Пытаемся найти CRLF от места ошибки и до конца буфера
		//
		char* pp = memcached_find_CRLF (p, pe);

		//
		// Выводим сообщение об ошибке в лог и отправляем соответствующий
		// код клиенту
		//
		memcached_parseError (_rbuf, &param, _wbuf, _rbuf->ptr, p, pp,
							  "can't parse command");

		//
		// Выбрасываем из буфера данные до точки, с которой можно попытаться
		// снова попробовать разбор команды или ждать данные от клиента
		//
		memcached_statsAddRead (_config, (int)(pp - (char*)_rbuf->ptr));
		tbuf_ltrim (_rbuf, (int)(pp - (char*)_rbuf->ptr));
	}

	return 1;
}

register_source ()
