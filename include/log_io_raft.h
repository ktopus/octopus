/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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
#ifndef LOG_IO_RAFT_H
#define LOG_IO_RAFT_H

#import <log_io_shard.h>

#define RAFT_CODE(_)               \
	_(RAFT_REQUEST_VOTE,   0xffa1) \
	_(RAFT_APPEND_ENTRIES, 0xffa2) \
	_(RAFT_PULL_ENTRIES,   0xffa3)

enum raft_msg_code ENUM_INITIALIZER(RAFT_CODE);

/**
 * @brief Шард, реализующий RAFT-алгоритм синхронной репликации с
 *        кворумом и автоматическим переконфигурированием
 */
@interface Raft : Shard<Shard>
	{
	@public
		/**
		 * @brief Список коннектов с остальными инстансами даннго шарда
		 *        в виде массива
		 */
		struct iproto_egress* remotes[5 - 1];

		/**
		 * @brief Список коннектов с остальными инстансами данного шарда
		 *        в виде списка
		 *
		 * Нужно для передачи в функцию инициализации списка рассылки
		 * сообщений.
		 */
		struct iproto_egress_list remotes_list;

		/**
		 * @brief Общее число коннектов с остальными инстансами
		 */
		int remote_count;

		/**
		 * @brief Список нитей, которые синхронизируют данные с соответствующими
		 *        фолловерами
		 */
		struct Fiber* catchup[5 - 1];

		/**
		 * @brief Нить подтверждения новой конфигурации
		 *
		 * Пока эта нить работает никакие новые записи в логе не должны
		 * появляться.
		 */
		struct Fiber* commit_sop;

		/**
		 * @brief Нить, реализующая слежение за доступностью лидера и
		 *        организующая новый выборный цикл
		 */
		struct Fiber* election;

		/**
		 * @brief Индекс лидера в конфигурации шарда
		 *
		 * FIXME: нужно переделывать на общую схему управления конфигурацией -
		 *        первый инстанс в конфигурации является лидером. Идентификация
		 *        инстансов только по именам.
		 */
		int leader_id;

		/**
		 * @brief Индекс данного инстанса в конфигурации
		 *
		 * FIXME: аналогично @a leader_id - надо использовать cfg.hostname
		 */
		int peer_id;

		/**
		 * @brief Список записей лога, находящихся в оперативной памяти
		 *
		 * В этом списке находятся все добавленные лидером, но незакоммиченные
		 * им записи. По сути - это копия куска журнала, который хранится на диске,
		 * но с некоторыми дополнительными полями.
		 *
		 * В дальнейшем для простоты при ссылке на данный список будет говорить - лог,
		 * а для ссылки на данные на диске - журнал.
		 */
		TAILQ_HEAD(log_tailq, log_entry) log;

		/**
		 * @brief Указатель на последнюю, подтверждённую лидером запись, в логе
		 *
		 * Данная запись обязательно должна существовать в памяти. Она формируется
		 * либо как пустышка при старте программы если нет журнала, либо при загрузке
		 * журнала при старте программы, либо в процессе работы при подтверждении
		 * записи лидером.
		 */
		struct log_entry* commited;

		/**
		 * @brief Роли, которые может играть данный инстанс
		 */
		enum
		{
			FOLLOWER,
			CANDIDATE,
			LEADER
		} role;

		/**
		 * @brief Текущий выборный цикл, который установлен для данного инстанса
		 */
		i64 term;

		/**
		 * @brief Время до которого лидер должен подтвердить свои полномочия
		 */
		ev_tstamp deadline;

		/**
		 * @brief Индекс инстанса в конфигурации, за которого проголосовал данный
		 *        инстанс в текущей конфигурации
		 */
		int voted_for;

		/**
		 * @brief @a scn последней добавленной в журнал записи
		 *
		 * Используем для контроля добавляемых записей.
		 */
		i64 last_wal_append;
	}

	-(id) init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy;
	-(struct shard_op*) snapshot_header;
	-(const struct row_v12*) snapshot_write_header:(XLog*)_snap;
	-(bool) master;
	-(bool) is_replica;
	-(void) adjust_route;
	-(int) prepare_remote_row:(struct row_v12*)_row offt:(int)_offt;
	-(void) recover_row:(struct row_v12*)_row;
	-(int) submit:(const void*)_data len:(u32)_len tag:(u16)_tag;
	-(void) wal_final_row;
@end

/**
 * @brief Регистрация обработчиков протокола
 */
void raft_services (struct iproto_service* _s);

/**
 * @brief Регистрация обработчиков протокола в режиме игнорирования
 */
void raft_services_ignore (struct iproto_service* _s);

#endif
