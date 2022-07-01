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
#ifndef LOG_IO_EXECUTOR_H
#define LOG_IO_EXECUTOR_H

#import <log_io.h>

/**
 * @brief Базовая реализация протокола Executor
 */
@interface DefaultExecutor : Object<Executor>
	{
		id<Shard> shard;
	}

	-(id) init;

	/**
	 * @brief Реализация протокола Executor
	 */
	/** @{*/
	-(id<Shard>) shard;
	-(void) set_shard:(id<Shard>)_shard;
	-(void) apply:(struct tbuf*)_data tag:(u16)_tag;
	-(void) print:(const struct row_v12*)_row into:(struct tbuf*)_buf;
	-(void) wal_final_row;
	-(void) snap_final_row;
	-(void) status_changed;
	-(u32) snapshot_estimate;
	-(void) snapshot_write_rows:(XLog*)_snap;
	-(int) snapshot_fold;
	/** @}*/
@end

@interface DefaultExecutor (SnapFinal)
	-(void) snap_final_row;
@end

#endif
