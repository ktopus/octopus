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
#ifndef __LOG_IO_READER_H
#define __LOG_IO_READER_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io.h>

@interface XLogReader : Object
	{
		i64 lsn;
		id<RecoverRow> recovery;
		ev_timer wal_timer;

	@public
		XLog* current_wal;
	}

	-(id) init_recovery:(id<RecoverRow>)recovery;
	-(i64) lsn;

	-(void) recover_row_stream:(XLog*)_stream;
	-(i64) recover_snap:(XLog*)_snap;
	-(void) close_current_wal;
	-(XLog*)open_next_wal;

	-(i64) load_full:(XLog*)_preferred_snap;
	-(i64) load_incr:(XLog*)_initial_xlog;
	-(void) hot_standby;

	-(void) recover_follow:(ev_tstamp)_wal_dir_rescan_delay;
	-(i64) recover_snap;
	-(void) recover_remaining_wals;
	-(i64) recover_finalize;
@end

#endif
