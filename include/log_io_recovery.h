/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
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
#ifndef __LOG_IO_RECOVERY_H
#define __LOG_IO_RECOVERY_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io.h>
#import <log_io_writers.h>
#import <log_io_reader.h>
#import <log_io_shard.h>

/**
 * @brief Перенастроить соединение с мастером заданного шарда
 *
 * @param _sid    идентификатор шарда
 * @param _shard  шард, для которого настраивается маршрутизация
 * @param _master имя инстанса, который является мастером для
 *                данного шарда
 */
void update_route (int _sid, Shard* _shard, const char* _master);

void shard_log (const char* _msg, int _id);

@interface Recovery : Object<RecoveryState, RecoverRow>
	{
		XLogReader* reader;
		bool initial_snap;
		bool remote_loading;

		ev_timer snapshot_timer;

	@public
		id<XLogWriter> writer;
		bool snapshot_running;
		struct rwlock snapshot_lock;
		i64 last_snapshot_lsn;
		struct mbox_void_ptr run_crc_mbox;
		struct mbox_void_ptr rt_notify_mbox;
		Class default_exec_class;
	}

	-(id) init;

	/**
	 * @brief Реализация интерфейса RecoveryState
	 */
	/** @{*/
	-(i64) lsn;
	-(i64) scn:(unsigned)_shard_id;
	/** @}*/

	/**
	 * @brief Журнал для сохранения записей
	 */
	-(id<XLogWriter>) writer;

	/**
	 * @brief Вернуть интерфейс заданного шарда
	 */
	-(id<Shard>) shard:(int)_id;

	/**
	 * @brief Соединение с мастером заданного шарда
	 */
	-(struct iproto_egress*) proxy:(int)_id;

	/**
	 * @brief Глобальная блокировка шарда
	 */
	-(struct rwlock*) lock:(int)_id;

	/**
	 * @brief Создать шард заданного типа, запись в журнал не выполняется
	 */
	-(void) shard_create:(int)_id scn:(i64)_scn sop:(const struct shard_op*)_sop;

	/**
	 * @brief Создать шард для эмуляции пердыдущих версий octopus
	 */
	-(void) shard_create_dummy:(const struct row_v12*)_row;

	-(void) shard_alter_type:(int)_id sop:(struct shard_op*)_sop;

	-(void) shard_op_create:(int)_shard_id sop:(struct shard_op*)_sop;
	-(void) shard_op_alter_peer:(int)_id sop:(struct shard_op*)_sop;
	-(void) shard_op_alter_type:(int)_id type:(char)_type;

	-(void) recover_row:(struct row_v12*)_r;
	-(i64) load_from_local; /* load from local snap+wal */
	-(int) load_from_remote;

	-(void) simple:(struct iproto_service*)_service;
	-(void) lock; /* lock wal_dir & snap_dir */

	-(void) enable_local_writes;
	-(void) configure_wal_writer:(i64)_lsn;

	-(int) write_initial_state;
	-(void) request_snapshot;
	-(int) fork_and_snapshot;

	-(const char*) status;
	-(void) shard_info:(struct tbuf*)_buf;
@end

void fork_and_snapshot (va_list _ap);

/* this method were exported for non-sharded configuration
 * (ie when only dummy shard #0)
 * It should be called in [executor wal_final_row] to setup
 * iproto_service for primary port, so some management
 * service commands will be registered */
void set_recovery_service (struct iproto_service* _service);

//@interface Recovery (Deprecated)
//- (void) apply:(struct tbuf *)op tag:(u16)tag;
//@end

//@interface Recovery (Fold)
//- (int) snapshot_fold;
//@end

//
// FIXME: Разобраться
//
extern i64 fold_scn;

//
// Для удаления
//
extern Recovery* recovery;

#endif
