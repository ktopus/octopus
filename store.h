/*
 * Copyright (C) 2010, 2011, 2012, 2013 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013 Yuriy Vostrikov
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
 *
 * FIXME: проверить реализацию в связи с новой схемой мультишардинга
 */
#ifndef __OCTOPUS_MEMCACHED_H
#define __OCTOPUS_MEMCACHED_H

#include <util.h>
#include <index.h>

#import <net_io.h>
#import <fiber.h>
#import <log_io.h>
#import <log_io_executor.h>

/**
 * @brief Параметры команды
 */
struct MC_Params
{
	/**
	 * @brief Указатель на ключ или набор ключей
	 */
	char* keys;

	/**
	 * @brief Признак того, что клиент не ожидает ответов от сервера
	 */
	bool noreply;

	/**
	 * @brief Аргумент для команд CAS и INCR/DECR
	 */
	u64 value;

	/**
	 * @brief Флаги значения
	 */
	u32 flags;

	/**
	 * @brief Время жизни значения
	 */
	u32 exptime;

	/**
	 * @brief Задержка выполнения команды flush_all
	 */
	i32 delay;

	/**
	 * @brief Размер данных, связанных с командой
	 */
	u32 bytes;

	/**
	 * @brief Указатель на данные
	 */
	char* data;
};

/**
 * @brief In Memory хранилище ключ/объект с возможностью восстановления состояния после перезапуска
 *
 * FIXME: перенести сюда объявление реализуемых методов
 */
@interface Memcached : DefaultExecutor
	{
		/**
		 * @brief Индекс, в котором хранятся все данные
		 */
		CStringHash* m_index;

		/**
		 * @brief Нить для периодического обхода индекса и вычистки
		 *        устаревших данных
		 */
		Fiber* m_expire;
	}

	-(Memcached*) init_with_shard:(id<Shard>) _shard;

	/**
	 * @name Реализация интерфейса Executor
	 */
	/** @{*/
	-(const char*) module;
	-(void) apply:(u16)_tag len:(u32)_len data:(const void*)_data;
	-(void) print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_buf;
	-(int) snapshot;
	-(id) free;
	/** @}*/
@end

/**
 * @brief Вывод сообщения в буфер
 *
 * Используем макроопределение ради вычисления размера выводимой строки на этапе
 * компиляции (соответственно работает только для константных строк)
 */
#define MEMCACHED_ADD_IOV_LITERAL(_noreply, _wbuf, _s) \
	({ \
		if (!(_noreply)) \
			net_add_iov ((_wbuf), (_s), sizeof (_s) - 1); \
	})

/**
 * @brief Преобразование строки в беззнаковое 64-битовое целое
 */
u64 memcached_natoq (const char* _start, const char* _end);

/**
 * @brief Конструктор набора параметров команды
 */
void memcached_paramInit (struct MC_Params* _params);

/**
 * @brief Вывести сообщение об ошибке протокола
 */
void memcached_protoError (struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Добавить к статистике количество прочитанных байт
 */
void memcached_statsAddRead (u64 _bytes);

/**
 * @brief Реализация команды SET протокола memcached
 */
void memcached_set (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды ADD протокола memcached
 */
void memcached_add (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды REPLACE протокола memcached
 */
void memcached_replace (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды CAS протокола memcached
 */
void memcached_cas (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд APPEND и PREPEND протокола memcached
 */
void memcached_append (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, bool _back);

/**
 * @brief Реализация команд INCR и DECR протокола memcached
 */
void memcached_inc (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, int _sign);

/**
 * @brief Реализация команды DELETE протокола memcached
 */
void memcached_delete (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команд GETS и GET протокола memcached
 */
void memcached_get (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf, bool _show_cas);

/**
 * @brief Реализация команды FLUSH_ALL протокола memcached
 */
void memcached_flushAll (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды STATS протокола memcached
 */
void memcached_stats (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Реализация команды VERSION протокола memcached
 */
void memcached_version (Memcached* _self, struct MC_Params* _params, struct netmsg_head* _wbuf);

/**
 * @brief Парсер и диспетчер команд
 *
 * Реализован в proto.rl с использованием Ragel
 */
int memcached_dispatch (Memcached* _memc, int _fd, struct tbuf* _rbuf, struct netmsg_head* _wbuf);

#endif /* __OCTOPUS_MEMCACHED_H */
