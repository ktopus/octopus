/*
 * Copyright (C) 2010-2014 Mail.RU
 * Copyright (C) 2010-2014 Yuriy Vostrikov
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
#ifndef __MOD_FEEDER_H
#define __MOD_FEEDER_H

#import <log_io.h>
#import <log_io_reader.h>
#import <log_io_puller.h>

typedef struct row_v12 *(*filter_callback)(struct row_v12 *r, const char *arg, int arglen);

@interface Feeder : Object<RecoveryRow>
	{
		int fd;
		filter_callback filter;
		i64 min_scn, min_lsn;
		int shard_id;

		XLogReader *reader;

		/* flag is set to 1 when initial full_load to replica is done and keepalive fiber is started */
		bool keepalive_fiber_enabled;
	}

	+ (void) register_filter:(const char*)_name call: (filter_callback)_filter;
@end

void feeder_services (struct iproto_service* _s);

#endif /*OCTOPUS_FEEDER_H*/

