/*
 * Copyright (C) 2015, 2016 Mail.RU
 * Copyright (C) 2015, 2016 Yuriy Vostrikov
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
#ifndef LOG_IO_SHARD_H
#define LOG_IO_SHARD_H

#import <log_io.h>

@interface Shard : Object<Shard>
	{
		/**
		 * @brief Счётчик ссылок на шард
		 *
		 * В настоящее время управление шардом на основе подсчёта ссылок не
		 * используется.
		 */
		int m_rc;

		/**
		 * @brief Время последней загрузки данных с мастера
		 */
		ev_tstamp m_last_update_tstamp;

		/**
		 * @brief Задержка между временем обновления данных на мастере и
		 *        данной реплике
		 */
		ev_tstamp m_lag;

		/**
		 * @brief Накопленная контрольная сумма по всем записям шарда
		 */
		u32 m_run_crc_log;

		/**
		 * @brief Буфер для хранения накопленных контрольных сумм для сверки
		 */
		struct run_crc m_run_crc_state;

		/**
		 * @brief Буфер для хранения статуса шарда в текстовом виде
		 */
		char m_status_buf[64];

		/**
		 * @brief Тип шарда
		 */
		char m_type;

	@public
		/**
		 * @brief Идентификатор шарда
		 */
		int id;

		/**
		 * @brief Движок для управления данными шарда
		 */
		id<Executor> executor;

		/**
		 * @brief Номер последней записи, обработанной шардом
		 */
		i64 scn;

		/**
		 * @brief Признак DUMMY-шарда
		 *
		 * DUMMY-шард - это шард с нулевым идентификатором, и кроме которого больше
		 * шардов не существует. Конфигурация данного шарда может загружаться из
		 * конфигурационного файла. Данная конструкция сделана для совместимости с
		 * версиями octopus и их клиентами без поддержки мультишардинга.
		 */
		bool dummy;

		/**
		 * @brief Шард находится в процессе загрузки данных
		 */
		bool loading;

		/**
		 * @brief Загрузка снапшота завершена
		 */
		bool snap_loaded;

		/**
		 * @brief Конфигурация шарда
		 */
		char peer[5][16];
	}

	-(id) init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy;

	-(void) recover_row:(struct row_v12*)_row;

	-(int) id;
	-(i64) scn;
	-(bool) is_dummy;
	-(bool) is_loading;
	-(id<Executor>)executor;
	-(ev_tstamp) run_crc_lag;
	-(const char*) run_crc_status;
	-(u32) run_crc_log;
	-(int) submit_run_crc;
	-(void) status_update:(const char*)fmt, ...;
	-(const char*)status;

	-(ev_tstamp) lag;
	-(ev_tstamp) last_update_tstamp;

	-(struct shard_op*)snapshot_header;
	-(const struct row_v12*)snapshot_write_header:(XLog*)snap;

	-(void) alter:(struct shard_op*)sop;
	-(void) wal_final_row;
	-(void) enable_local_writes;

	/**
	 * @brief Шард должен размещаться на данном инстансе octopus
	 */
	-(bool) our_shard;

	/**
	 * @brief Данный инстанс является мастером для шарда
	 */
	-(bool) master;

	/**
	 * @brief Инстанс с заданным именем является мастером для шарда
	 */
	-(bool) master_of_shard:(const char*)_name;

	/**
	 * @brief Шард на данном инстансе является репликой
	 */
	-(bool) is_replica;

	-(void) set_executor:(id)executor_;

	-(void) fill_feeder_param:(struct feeder_param*)feeder peer:(int)i;
	-(i64) handshake_scn;
	-(int) load_from_remote;
	-(int) prepare_remote_row:(struct row_v12*)row offt:(int)offt;

	/**
	 * @brief Задать начальное значение накопленной контрольной сумму шарда
	 */
	-(void) set_run_crc:(u32)_crc;

	/**
	 * @brief Пересчитать накопленную контрольную сумму для заданных
	 *        данных
	 */
	-(void) update_run_crc:(i64)_scn len:(u32)_len data:(const void*)_data;

	/**
	 * @brief Сверить пришедшую контрольную сумму с локальной
	 */
	-(void) run_crc_verify:(struct tbuf*) _buf;
@end

/**
 * @brief Типы шардов
 */
enum shard_type
{
	SHARD_TYPE_POR,
	SHARD_TYPE_RAFT,
	SHARD_TYPE_PART
} ;

/**
 * @brief Запись в таблице маршрутизации с данными заданного шарда
 */
struct shard_route
{
	/**
	 * @brief Шард
	 */
	Shard<Shard>* shard;

	/**
	 * @brief Ссылка на соединение с мастером для шарда
	 *
	 * Одно и то же соединение может использоваться параллельно
	 * несколькими шардами. При этом гарантируется, что соединения,
	 * распределённые в контексте соединений с мастерами не будет
	 * пересекаться с соединениями для других подсистем.
	 */
	struct iproto_egress* proxy;

	/**
	 * @brief Время прихода последнего UDP-сообщения от мастера
	 */
	ev_tstamp proxy_alive;

	/**
	 * @brief Блокировка шарда на время загрузки данных
	 */
	struct rwlock lock;
};

struct shard_conf {
	int id;
	const char *mod_name;
	enum shard_type type;
	const struct feeder_param *feeder_param;
};

extern struct shard_route shard_rt[MAX_SHARD];

/**
 * @brief Перенастроить соединение с мастером заданного шарда
 *
 * @param _sid    идентификатор шарда
 * @param _shard  шард, для которого настраивается маршрутизация
 * @param _master имя инстанса, который является мастером для
 *                данного шарда
 */
void update_route (int _sid, Shard<Shard>* _shard, const char* _master);

enum port_type { PORT_PRIMARY, PORT_REPLICATION };

/**
 * @brief Преобразовать заданное имя пира в адрес
 */
const struct sockaddr_in* peer_addr (const char* _name, enum port_type _port_type);

void shard_log(const char *msg, int shard_id);
void route_info(const struct shard_route *route, struct tbuf *buf);

#endif
