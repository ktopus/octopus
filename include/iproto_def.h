/*
 * Copyright (C) 2011, 2012, 2013 Mail.RU
 * Copyright (C) 2011, 2012, 2013 Yuriy Vostrikov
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
/*
 * This file is shared between libiproto and octopus, C and Objective-C
 */
#ifndef IPROTO_DEF_H
#define IPROTO_DEF_H

#include <stdint.h>

/**
 * @brief Общий заголовок протокола
 *
 * Данный заголовок должен быть идентичен и для запросов и для ответов.
 */
struct iproto {
	/**
	 * @brief Код запроса
	 */
	uint16_t msg_code;

	/**
	 * @brief Идентификатор шарда
	 *
	 * Такие сложности нужны чтобы минимально затрагивать код, который
	 * обрабатывает запросы (он как и раньше работает с полем shard_id
	 * не используя признак shard_id_translated). При этом необходимо
	 * полностью сохранить бинарную совместимость протокола iproto с
	 * предыдущими версиями библиотек и клиентов, которые ничего не знают
	 * о возможности трансляции идентификаторов шардов. Так же нужно иметь
	 * возможность при формировании ответа на запрос определять нужна ли
	 * обратная трансляция идентификатора шарда или нет.
	 *
	 * Важным исключением из этого правила является инициализация @a iproto
	 * запросов, если там не используется memset для инициализации памяти.
	 * В этом случае следует использовать shard_id_full, чтобы автоматически
	 * устанавливать бит трансляции шарда, который если этого не сделать может
	 * содержать мусорную единичку.
	 *
	 * Так же необходимо помнить, что SHARD_ID_UNDEFINED определена как
	 * UINT16_MAX, то есть все единицы включая бит трансляции идентификатора
	 * шарда. Менять эту константу не вариант, так как она используется и
	 * при работе с записями на диске, которые не имеют бита трансляции
	 * идентификатора шарда. Это надо иметь в виду при преобразовании
	 * идентификаторов шардов из запросов в записи и обратно. К счастью
	 * такая задача практически никогда не возникает.
	 */
	union
	{
		/**
		 * @brief Идентификатор шарда вместе с признаком трансляции
		 */
		uint16_t shard_id_full;

		/**
		 * @brief Раскладка на идентификатор шарда и признак трансляции
		 *
		 * Младшие 15 бит 16-ти битного поля отводятся под собственно
		 * идентификатор шарда, а старший бит --- под признак трансляции
		 * идентификатора шарда.
		 *
		 * Данная форма используется только внутри octopus. Такое разделение
		 * сделано, чтобы обработчики iproto-запросов в модулях не заморачивались
		 * на предмет была ли выполнена трансляция идентификатора шарда или нет.
		 * Они, как и прежде, могут пользоваться только shard_id или shard_id_full.
		 */
		struct
		{
			/**
			 * @brief Шард, к которому относится запрос
			 */
			uint16_t shard_id:15;

			/**
			 * @brief Признак того, что идентификатор шарда был преобразован
			 *        при приёме запроса
			 */
			uint16_t shard_id_translated:1;
		};
	};

	/**
	 * @brief Размер данных (начиная с data)
	 */
	uint32_t data_len;

	/**
	 * @brief Идентификатор запроса для связи с ответом
	 *
	 * Поскольку обмен по одному соединению может выполняться в несколько
	 * нитей, то нужен идентификатор, который позволил бы отправить ответ
	 * именно тому, кто отправил запрос.
	 */
	uint32_t sync;

	/**
	 * @brief Начало блока данных запроса
	 */
	uint8_t data[0];
} __attribute__((packed));

/**
 * @brief Заголовок ответа с кодом
 *
 * Наиболее часто используемый вариант ответного сообщения с кодом, который
 * позволяет различать сообщения с результатами и сообщения об ошибках.
 *
 * Заголовок ответа включает общий заголовок протокола, при этом размер
 * данных (@a data_len) считается вместе с @a ret_code. То есть:
 * @code
 * data_len == sizeof (ret_code) + <размер данных, начиная с data>
 * @endcode
 */
struct iproto_retcode {
	/**
	 * @name Заголовок iproto
	 *
	 * Должен полностью повторять определение iproto. Сделано так для того,
	 * чтобы с точки зрения кода можно было использовать iproto_retcode
	 * ровно так же как и iproto.
	 */
	/** @{*/
	uint16_t msg_code;
	union
	{
		uint16_t shard_id_full;
		struct
		{
			uint16_t shard_id:15;
			uint16_t shard_id_translated:1;
		} __attribute__((packed));
	} __attribute__((packed));
	uint32_t data_len;
	uint32_t sync;
	/** @}*/

	/**
	 * @brief Код ответа на запрос
	 *
	 * Входит в @a data_len, так как начинается с поля @a data заголовка
	 * @a iproto.
	 */
	uint32_t ret_code;

	/**
	 * @brief Дополнительные данные ответа
	 */
	uint8_t data[0];
} __attribute__((packed));

union iproto_any_header {
	struct iproto header;
	struct iproto_retcode header_retcode;
};

/**
 * @brief Коды ошибок
 *
 * При назначении кодов ошибок следует придерживаться правила: ошибки,
 * завершающиеся на 1 говорят клиенту, что он может попробовать повторить
 * запрос. При ошибках, завершающихся 2 клиент может запрос даже не пробовать
 * повторять, всё равно он выполнен не будет до вмешательства админов. Коды,
 * завершающиеся на 0 - это не ошибки, они говорят, что запрос выполнен, но
 * возможны варианты.
 */
#define ERROR_CODES(_) \
	_(ERR_CODE_OK,                    0x00000000, "ok") \
	_(ERR_CODE_NONMASTER,             0x00000102, "non leader connection, but it should be") \
	_(ERR_CODE_ILLEGAL_PARAMS,        0x00000202, "illegal parametrs") \
	_(ERR_CODE_BAD_UID,               0x00000302, "uid not from this storage range") \
	_(ERR_CODE_NODE_IS_RO,            0x00000401, "node is marked as read-only") \
	_(ERR_CODE_NODE_IS_NOT_LOCKED,    0x00000501, "node isn't locked") \
	_(ERR_CODE_NODE_IS_LOCKED,        0x00000601, "node is locked") \
	_(ERR_CODE_MEMORY_ISSUE,          0x00000701, "some memory issues") \
	_(ERR_CODE_BAD_INTEGRITY,         0x00000802, "bad integrity") \
	_(ERR_CODE_UNSUPPORTED_COMMAND,   0x00000a02, "unsupported command") \
	/* gap due to silverproxy */ \
	_(ERR_CODE_CANNOT_REGISTER,       0x00001801, "can't register new user") \
	_(ERR_CODE_CANNOT_INIT_ALERT_ID,  0x00001a01, "can't generate alert id") \
	_(ERR_CODE_CANNOT_DEL,            0x00001b02, "can't del node") \
	_(ERR_CODE_USER_NOT_REGISTERED,   0x00001c02, "user isn't registered") \
	/* silversearch error codes */ \
	_(ERR_CODE_SYNTAX_ERROR,          0x00001d02, "syntax error in query") \
	_(ERR_CODE_WRONG_FIELD,           0x00001e02, "unknown field") \
	_(ERR_CODE_WRONG_NUMBER,          0x00001f02, "number value is out of range") \
	_(ERR_CODE_DUPLICATE,             0x00002002, "insert already existing object") \
	_(ERR_CODE_UNSUPPORTED_ORDER,     0x00002202, "can not order result") \
	_(ERR_CODE_MULTIWRITE,            0x00002302, "multiple to update/delete") \
	_(ERR_CODE_NOTHING,               0x00002400, "nothing to do (not an error)") \
	_(ERR_CODE_UPDATE_ID,             0x00002502, "id's update") \
	_(ERR_CODE_WRONG_VERSION,         0x00002602, "unsupported version of protocol") \
	/* other generic error codes */ \
	_(ERR_CODE_UNKNOWN_ERROR,         0x00002702, "unknown error") \
	_(ERR_CODE_NODE_NOT_FOUND,        0x00003102, "node isn't found")      \
	_(ERR_CODE_NODE_FOUND,            0x00003702, "node is found") \
	_(ERR_CODE_INDEX_VIOLATION,       0x00003802, "some index violation occur") \
	_(ERR_CODE_NO_SUCH_NAMESPACE,     0x00003902, "there is no such namespace") \
	_(ERR_CODE_NAUTH_OK,              0x00004000, "non authoritative ok") \
	_(ERR_CODE_REDIRECT,              0x00004102, "redirect")	\
	_(ERR_CODE_LEADER_UNKNOW,         0x00004202, "leader unknown") \
	_(ERR_CODE_SERVER_TIMEOUT,        0x00004301, "server timeout") \
 	_(ERR_CODE_BAD_CONNECTION,        0x00004402, "connect to other server is bad") \
	/* rlimit error codes */ \
	_(ERR_CODE_RATE_LIMIT_REACHED,    0x00005002, "rate limit is reached")


/* Macros to define enum and corresponding strings. */
#ifndef ENUM_INITIALIZER
#  define ENUM_DEF(s, v, d...) s = v,
#  define ENUM_INITIALIZER(define) { define(ENUM_DEF) }
#endif
#ifndef ENUM_STR_INITIALIZER
#  define ENUM_STR_DEF(s, v, d...) [s] = #s,
#  define ENUM_STR_INITIALIZER(define) { define(ENUM_STR_DEF) }
#endif

extern void errcode_add_desc(u_int32_t errcode, const char *desc);
extern const char* errcode_desc(u_int32_t errcode);
#ifndef ERRCODE_ADD
#  define ERRCODE_DESCRIPTION(s, v, d ...) errcode_add_desc((v), (d));
#  define ERRCODE_STRINGIFY(s, v) errcode_add_desc((v), #s);
#  define ERRCODE_ADD(how, define) do { define(how) } while(0)
#endif

#endif
