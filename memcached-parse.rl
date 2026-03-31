/**
 * @file
 * @brief Модуль разбора команд протокола Memcached
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>
#include <ctype.h>

#include <octopus_ev.h>
#include <fiber.h>
#include <util.h>
#include <vbuf.h>
#include <net_io.h>
#include <say.h>
#include <log_io_xlog.h>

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
#define g_CRLF_LEN ((ssize_t)sizeof (g_CRLF) - 1)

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
		// Выводим в печатном виде символы возврата каретки, перевода строки
		// и табуляции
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
		else if (_p[i] == '\t')
		{
			*b++ = '\\';
			*b++ = 't';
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
 * @brief Вывести в лог сообщение об ошибке, обрезать буфер и передать
 *        клиенту соответствующий код и сообщение
 */
static void
memcached_parseError (const struct MC_Config* _config, struct MC_Param* _param,
					  struct vbuf* _rbuf, struct net_wbuf* _wbuf, const char* _b,
					  const char* _p, const char* _e, const char* _msg)
{
	static char prefix[40*2 + 3 + 1];
	static char errorm[40*2 + 3 + 1];
	static char suffix[40*2 + 3 + 1];

	//
	// Проверяем, что все указатели находятся в пределах буфера и правильно
	// расположены по отношению друг к другу
	//
	assert ((char*)_rbuf->ptr <= _b);
	assert (_b <= _p);
	assert (_p <= _e);
	assert (_e <= (char*)_rbuf->end);

	//
	// Сообщение об ошибке
	//
	struct vbuf msg;
	vbuf_rwpool (&msg, fiber->pool);
	vbuf_printf (&msg, "parse failed at: '%s[%s]%s' %s",
				 memcached_quote (prefix, _b, (int)(_p - _b)),
				 (_p       < _e) ? memcached_quote (errorm, _p, 1) : "",
				 ((_p + 1) < _e) ? memcached_quote (suffix, _p + 1, (int)(_e - (_p + 1))) : "",
				 _msg);

	//
	// Выводим сообщение об ошибке в лог
	//
	say_warn ("%s: %.*s", __func__, vbuf_len (&msg), (char*)msg.ptr);

	//
	// Выбрасываем из буфера данные до точки, с которой можно попытаться
	// снова попробовать разбор команды или ждать данные от клиента
	//
	memcached_statsAddRead (_config, _e - _b);
	vbuf_ltrim (_rbuf, _e - _b);

	//
	// Отдаём сообщение клиенту
	//
	if (!_param->noreply)
	{
		int g_ERROR_LEN = sizeof (g_ERROR) - 1;

		if (!memcached_parseAdv ())
		{
			net_wbuf_add (_wbuf, g_ERROR, g_ERROR_LEN);
		}
		else
		{
			g_ERROR_LEN -= g_CRLF_LEN;

			struct vbuf out;
			vbuf_rwpool (&out, fiber->pool);
			vbuf_printf (&out, "%.*s: %.*s"CRLF, g_ERROR_LEN, g_ERROR,
						 vbuf_len (&msg), (char*)msg.ptr);
			net_wbuf_add_dup (_wbuf, out.ptr, vbuf_len (&out));
		}
	}
}

%%machine memcached;
%%write data;

int
memcached_dispatch (const struct MC_Config* _config, struct vbuf* _rbuf,
					struct net_wbuf* _wbuf)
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

	say_debug ("%s: parse and execute %s", __func__, memcached_quote (NULL, p, pe - p));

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
			for (int len = 0; ((p + 1) < pe) && !isblank (p[1]) && (p[1] != '\r') && (p[1] != '\n'); ++p, ++len)
			{
				//
				// Проверяем текущий размер ключа
				//
				if (len > 256)
				{
					//
					// Пытаемся найти CRLF от текущего места (ошибки) и до конца
					// буфера
					//
					pe = memcached_find_CRLF (p, pe);

					//
					// Выводим сообщение об ошибке в лог, обрезаем буфер и
					// отправляем соответствующий код клиенту
					//
					memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
										  "key size exceeded limit of 256 bytes");
					return 1;
				}
			}

			//
			// Если вышли на границу буфера, то запрашиваем дополнительные
			// данные
			//
			if ((p + 1) == pe)
				return 0;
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
			// перед символом, который не входит в список ключей (символы ' ' и
			// '\t' входят). Это необходимо, чтобы корректно сработал анализатор
			// при дальнейшем разборе входного потока
			//
			for (int len = 0; ((p + 1) < pe) && (p[1] != '\r') && (p[1] != '\n'); ++p, ++len)
			{
				//
				// Если найден разделитель ключей
				//
				if (isblank (*p))
					len = 0;

				//
				// Проверяем текущий размер ключа
				//
				if (len > 256)
				{
					//
					// Пытаемся найти CRLF от текущего места (ошибки) и до конца
					// буфера
					//
					pe = memcached_find_CRLF (p, pe);

					//
					// Выводим сообщение об ошибке в лог, обрезаем буфер и
					// отправляем соответствующий код клиенту
					//
					memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
										  "key size exceeded limit of 256 bytes");
					return 1;
				}
			}

			//
			// Если вышли на границу буфера, то запрашиваем дополнительные
			// данные
			//
			if ((p + 1) == pe)
				return 0;
		}

		action uflags
		{
			if (!na2u16 (mark, p, &param.uflags))
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "uflags exceeded limit of u16 type");
				return 1;
			}
		}

		action exptime
		{
			if (!na2u32 (mark, p, &param.exptime))
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "exptime exceeded limit of u32 type");
				return 1;
			}
		}

		action bytes
		{
			if (!na2u32 (mark, p, &param.bytes))
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "value size exceeded limit of u64 type");
				return 1;
			}

			//
			// Проверяем размер данных в param.bytes
			//
			if (param.bytes > 1*1024*1024)
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "value size too large");
				return 1;
			}
		}

		action value
		{
			if (!na2u64 (mark, p, &param.value))
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "value exceeded limit of u64 type");
				return 1;
			}
		}

		action sid
		{
			if (!na2u16 (mark, p, &param.sid))
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "sid exceeded limit of u16 type");
				return 1;
			}

			//
			// Проверяем ограничение на количество шардов
			//
			if (param.sid >= MAX_SHARDS)
			{
				//
				// Пытаемся найти CRLF от текущего места (ошибки) и до конца
				// буфера
				//
				pe = memcached_find_CRLF (p, pe);

				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
									  "sid value too large");
				return 1;
			}
		}

		action read
		{
			//
			// Если в буфере недостаточно данных, то запрашиваем дополнительные
			// данные
			//
			if ((pe - p) < (param.bytes + g_CRLF_LEN))
				return 0;

			//
			// Проверяем, что данные завершаются CRLF
			//
			char* pp = memcached_find_CRLF (p + param.bytes, pe);
			if (pp != (p + param.bytes + g_CRLF_LEN))
			{
				//
				// Выводим сообщение об ошибке в лог, обрезаем буфер и
				// отправляем соответствующий код клиенту
				//
				memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p + param.bytes, pp,
									  "no CRLF found after given amount of bytes");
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
			vbuf_ltrim (_rbuf, p - (char*)_rbuf->ptr);

			done = true;
		}

		anysymbol = [^\r\n];
		printable = [^ \t\r\n];
		key       = printable >kmark;
		keys      = printable >ksmark;
		uflags    = digit+ >{ mark = p; } %uflags;
		exptime   = digit+ >{ mark = p; } %exptime;
		bytes     = digit+ >{ mark = p; } %bytes;
		value     = digit+ >{ mark = p; } %value;
		sid       = digit+ >{ mark = p; } %sid;
		eol       = "\r\n" @{ ++p; };
		spc       = [ \t]+;
		noreply   = (spc "noreply"i %{ param.noreply = true; })?;
		store     = spc key spc uflags spc exptime spc bytes noreply spc? eol;
		store_cas = spc key spc uflags spc exptime spc bytes spc value noreply spc? eol;

		#
		# Стандартные команды протокола Memcached
		#
		set       = spc? "set"i store @read @done @{ memcached_set (_config, &param, _wbuf); };
		add       = spc? "add"i store @read @done @{ memcached_add (_config, &param, _wbuf); };
		replace   = spc? "replace"i store @read @done @{ memcached_replace (_config, &param, _wbuf); };
		cas       = spc? "cas"i store_cas @read @done @{ memcached_cas (_config, &param, _wbuf); };
		append    = spc? "append"i store @read @done @{ memcached_append (_config, &param, 1, _wbuf); };
		prepend   = spc? "prepend"i store @read @done @{ memcached_append (_config, &param, -1, _wbuf); };
		incr      = spc? "incr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &param, 1, _wbuf); };
		decr      = spc? "decr"i spc key spc value noreply spc? eol @done @{ memcached_inc (_config, &param, -1, _wbuf); };
		touch     = spc? "touch"i spc key spc exptime noreply spc? eol @done @{ memcached_touch (_config, &param, _wbuf); };
		del       = spc? "delete"i spc key noreply spc? eol @done @{ memcached_del (_config, &param, _wbuf); };
		get       = spc? "get"i spc keys spc? eol @done @{ memcached_get (_config, &param, 1, _wbuf); };
		gets      = spc? "gets"i spc keys spc? eol @done @{ memcached_get (_config, &param, -1, _wbuf); };
		gat       = spc? "gat"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &param, 1, _wbuf); };
		gats      = spc? "gats"i spc exptime spc keys spc? eol @done @{ memcached_gat (_config, &param, -1, _wbuf); };
		flush_all = spc? "flush_all"i spc sid noreply spc? eol @done @{ memcached_flushAll (_config, &param, _wbuf); };
		stats     = spc? "stats"i eol @done @{ memcached_stats (_config, &param, _wbuf); };
		version   = spc? "version"i anysymbol* eol @done @{ memcached_version (_config, &param, _wbuf); };
		quit      = spc? "quit"i eol @done @{ return -1; };

		#
		# Внутренняя команда. Только для использования в тестах
		#
		getsid = spc? "getsid"i spc sid spc keys spc? eol @done @{ memcached_getsid (_config, &param, _wbuf); };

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
		// Если упёрлись в конец буфера не найдя ошибок, то запрашиваем
		// ожидание дополнительных данных от клиента
		//
		if (p == pe)
			return 0;

		//
		// Пытаемся найти CRLF от места ошибки и до конца буфера
		//
		pe = memcached_find_CRLF (p, pe);

		//
		// Выводим сообщение об ошибке в лог, обрезаем буфер и отправляем
		// соответствующий код клиенту
		//
		memcached_parseError (_config, &param, _rbuf, _wbuf, _rbuf->ptr, p, pe,
							  "can't parse command due sytax error");
	}

	return 1;
}

register_source ()
