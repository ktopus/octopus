/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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

#import <util.h>
#import <palloc.h>
#import <say.h>
#import <fiber.h>
#import <log_io.h>
#import <pickle.h>

static void follow_file (ev_stat*, int);

static void
follow_dir (ev_timer* _w, int _events __attribute__((unused)))
{
	XLogReader* reader = _w->data;

	static int tick = 5;

	//
	// reread directory 5 times faster if current_wal is unknown.
	// e.g. avoid feeder start delay after initial loading
	//
	// FIXME: что-то мне эта логика не понятна
	//
	if (reader->current_wal && (tick-- > 0))
		return;

	tick = 5;

	say_debug2 ("%s: current_wal:%s", __func__, reader->current_wal ? reader->current_wal->filename : NULL);

	[reader recover_remaining_wals];
	[reader->current_wal follow:follow_file data:reader];
}

static void
follow_file (ev_stat* _w, int _events __attribute__((unused)))
{
	XLogReader* reader = _w->data;

	say_debug2 ("%s: current_wal:%s", __func__, reader->current_wal ? reader->current_wal->filename : NULL);

	[reader recover_row_stream:reader->current_wal];

	if ([reader->current_wal eof])
	{
		say_info ("done `%s' LSN:%"PRIi64, reader->current_wal->filename, [reader lsn]);

		[reader close_current_wal];
		follow_dir (&(struct ev_timer){.data = reader}, 0);
	}
}

@implementation XLogReader
-(i64)
lsn
{
	return lsn;
}

-(id)
init_recovery:(id<RecoverRow>)_recovery
{
	recovery = _recovery;
	wal_timer.data = self;

	return self;
}

-(void)
recover_row_stream:(XLog*)_stream
{
	@try
	{
		unsigned row_count = 0;
		unsigned estimated_snap_rows = 0;
		struct row_v12* row;

		//
		// Устанавливаем отсечку для освобождения памяти
		//
		palloc_register_cut_point (fiber->pool);

		//
		// Если это каталог снапшотов, то проверяем и пропускаем
		// первую запись
		//
		if (_stream->dir == snap_dir)
		{
			row = [_stream fetch_row];
			if (row && ((row->tag & TAG_MASK) == snap_initial))
			{
				struct tbuf row_data = TBUF(row->data, row->len, NULL);

				//
				// not a dummy row
				//
				if (row->len == (sizeof (u32)*3))
				{
					estimated_snap_rows = read_u32 (&row_data);
					(void)read_u32 (&row_data);
					(void)read_u32 (&row_data); /* ignore run_crc_mod */
				}

				if (row->len > (sizeof (u32)*3))
				{
					int ver = read_u8 (&row_data);
					if (ver == 0)
						estimated_snap_rows = read_u32 (&row_data);
					else
						say_warn ("unknown snap_initial format");
				}
			}
		}
		else
		{
			//
			// Находим запись, LSN которой больше LSN ранее обработанных записей
			//
			while ((row = [_stream fetch_row]))
			{
				if (row->lsn > lsn)
					break;
			}
		}

		//
		// Загружаем все новые записи
		//
		for (; row; row = [_stream fetch_row])
		{
			//
			// Запускаем обработку записи глобальным обработчиком
			//
			[recovery recover_row:row];

			//
			// Проверяем, что нет пропущенных записей
			//
			if (unlikely (((row->lsn - lsn) > 1) && cfg.panic_on_lsn_gap))
				panic ("LSN sequence has gap after %"PRIi64 " -> %"PRIi64, lsn, row->lsn);

			//
			// Запоминаем LSN загруженной записи
			//
			lsn = row->lsn;

			//
			// Счётчик загруженных записей
			//
			++row_count;

			//
			// Каждые 512 записей сбрасываем использованную память и заново
			// устанавливаем отсечку
			//
			if ((row_count & 0x1ff) == 0x1ff)
			{
				palloc_cutoff (fiber->pool);
				palloc_register_cut_point (fiber->pool);
			}

			//
			// Каждые 1M записей выводим в лог процентовку загрузки
			//
			if ((row_count & 0x1ffff) == 0x1ffff)
			{
				if (estimated_snap_rows && (row_count <= estimated_snap_rows))
				{
					float pct = 100.0*row_count/estimated_snap_rows;
					say_info ("%.1fM/%.2f%% rows recovered", row_count/1000000.0, pct);
					title ("loading %.2f%%", pct);
				}
				else
				{
					say_info ("%.1fM rows recovered", row_count/1000000.0);
				}
			}
		}
	}
	@finally
	{
		//
		// При любом завершении процедуры очищаем использованную память
		//
		palloc_cutoff (fiber->pool);
	}
}

-(i64)
recover_snap:(XLog*)_snap
{
	@try
	{
		//
		// Устанавливаем отсечку для освобождения памяти
		//
		palloc_register_cut_point (fiber->pool);

		//
		// Если задано восстановление последнего снапшота
		//
		if (_snap == nil)
		{
			//
			// LSN последнего снапшота
			//
			i64 snap_lsn = [snap_dir greatest_lsn];

			//
			// Если такого нет, то что-то не так с настройками или
			// инициализацией снапшота
			//
			if (snap_lsn == -1)
				raise_fmt ("snap_dir reading failed");

			//
			// Если это начальный снапшот, то читать нечего
			//
			if (snap_lsn < 1)
				return 0;

			//
			// Открываем последний снапшот
			//
			_snap = [snap_dir open_for_read:snap_lsn];
			if (_snap == nil)
				raise_fmt ("can't find/open snapshot");
		}

		say_info ("recover from `%s'", _snap->filename);

		//
		// Проверяем параметры конфигурации, необходимые при загрузке из старых
		// v11 снапшотов
		//
		bool legacy_snap = ![_snap isKindOf:[XLog12 class]];
		if (legacy_snap && !cfg.sync_scn_with_lsn)
			panic ("sync_scn_with_lsn is required when loading from v11 snapshots");

		lsn = _snap->lsn;

		//
		// Для старых снапшотов v11 имитируем начало снапшота
		//
		if (legacy_snap)
			[recovery recover_row:dummy_row (_snap->lsn, _snap->lsn, snap_initial|TAG_SYS)];

		//
		// Загружаем снапшот
		//
		[self recover_row_stream:_snap];

		//
		// Для старых v11 снапшотов имитируем конец снапшота
		//
		// Для них scn == lsn из имени файла
		//
		if (legacy_snap)
			[recovery recover_row:dummy_row (_snap->lsn, _snap->lsn, snap_final|TAG_SYS)];

		//
		// Если снапшот не был полностью загружен
		//
		if (![_snap eof])
			raise_fmt ("unable to fully read snapshot");

		say_info ("close `%s' LSN:%"PRIi64, _snap->filename, lsn);
	}
	@finally
	{
		palloc_cutoff (fiber->pool);

		[_snap free];
		_snap = nil;
	}

	say_info ("snapshot recovered, LSN:%"PRIi64, lsn);
	return lsn;
}

-(i64)
recover_snap
{
	return [self recover_snap:nil];
}

-(void)
close_current_wal
{
	if (current_wal == nil)
		return;

	if (![current_wal eof])
		say_warn ("WAL `%s' wasn't correctly closed", current_wal->filename);

	say_info ("close `%s' LSN:%"PRIi64, current_wal->filename, lsn);

	[current_wal free];
	current_wal = nil;
}

-(XLog*)
open_next_wal
{
	[self close_current_wal];

	current_wal = [wal_dir open_for_read:(lsn + 1)];
	if (current_wal != nil)
		say_info ("recover from `%s'", current_wal->filename);
	return current_wal;
}

//
// this function will not close current_wal if recovery was successful
//
-(void)
recover_remaining_wals
{
	assert (lsn > 0);

	say_debug ("%s: LSN:%"PRIi64, __func__, lsn);

	i64 wal_greatest_lsn = [wal_dir greatest_lsn];
	if (wal_greatest_lsn == -1)
		raise_fmt ("wal_dir reading failed");

	//
	// if the caller already opened WAL for us, recover from it first
	//
	if (current_wal != nil)
	{
		say_debug ("%s: current_wal:%s", __func__, current_wal->filename);
		[self recover_row_stream:current_wal];
	}

	while (lsn < wal_greatest_lsn)
	{
		//
		// either no more WALs or current one is broken
		//
		if ([self open_next_wal] == nil)
			break;

		[self recover_row_stream:current_wal];
	}

	fiber_gc ();

	//
	// empty WAL or borken header encountered: unable to parse remaining WALs
	//
	if (wal_greatest_lsn > lsn)
		raise_fmt ("not all WALs have been successfully read greatest_LSN:%"PRIi64" LSN:%"PRIi64" diff:%"PRIi64,
					wal_greatest_lsn, lsn, wal_greatest_lsn - lsn);
}

-(i64)
load_full:(XLog*)_preferred_snap
{
	if (([wal_dir greatest_lsn] == 0) && ([snap_dir greatest_lsn] == 0))
	{
		say_info ("local state is empty: no snapshot and xlog found");
		return 0;
	}

	say_debug ("snap greatest LSN:%"PRIi64 ", wal greatest LSN:%"PRIi64, [snap_dir greatest_lsn], [wal_dir greatest_lsn]);

	say_info ("local full recovery start");
	if ([(id)recovery respondsTo:@selector(status_update:)])
		[(id)recovery status_update:"loading/local"];

	//
	// Загружаем данные, начиная с заданного снапшота
	//
	i64 snap_lsn = [self recover_snap:_preferred_snap];
	assert (lsn > 0);

	//
	// Ищем минимальный журнал, LSN которого меньше прочитанного из снапшота
	// и загружаем данные начиная с него
	//
	current_wal = [wal_dir find_with_lsn:(lsn + 1)];
	if (current_wal != nil)
		say_info ("recover from `%s'", current_wal->filename);
	[self recover_remaining_wals];
	say_info ("WALs recovered, LSN:%"PRIi64, lsn);

	//
	// Проверяем, что из журналов были загружены дополнительные данные
	//
	if ((snap_lsn == lsn) && (current_wal != nil) && ([current_wal last_read_lsn] < snap_lsn))
		raise_fmt ("last WAL is missing or truncated: snapshot LSN:%"PRIi64" > last WAL row LSN:%"PRIi64,
				   snap_lsn, [current_wal last_read_lsn]);

	return lsn;
}

-(i64)
load_incr:(XLog*)_initial_xlog
{
	say_info ("local incremental recovery start");

	current_wal = _initial_xlog;

	//
	// valid lsn is vital for [recover_follow]: [open_next_wal] relies on valid LSN
	//
	lsn = current_wal->lsn - 1;

	say_info ("recover from `%s'", current_wal->filename);

	[self recover_remaining_wals];

	say_info ("WALs recovered, LSN:%"PRIi64, lsn);
	return lsn;
}

-(void)
recover_follow:(ev_tstamp)_wal_dir_rescan_delay
{
	ev_timer_init (&wal_timer, follow_dir, _wal_dir_rescan_delay/5, _wal_dir_rescan_delay/5);
	ev_timer_start (&wal_timer);
	if (current_wal != nil)
		[current_wal follow:follow_file data:self];
}

-(i64)
recover_finalize
{
	ev_timer_stop (&wal_timer);

	//
	// [currert_wal follow] cb will be stopped by [current_wal close] called
	// by [self close_current_wal]
	//

	if (lsn > 0)
	{
		[self recover_remaining_wals];
		[self close_current_wal];
	}
	else
	{
		assert (current_wal == nil);
	}

	return lsn;
}

-(void)
hot_standby
{
	[self recover_follow:cfg.wal_dir_rescan_delay];
	if ([(id)recovery respondsTo:@selector(status_update:)])
		[(id)recovery status_update:"hot_standby/local"];
}

-(id)
free
{
	ev_timer_stop (&wal_timer);
	[self close_current_wal];

	return [super free];
}
@end

int
read_log (const char* _filename, void (*_handler)(struct tbuf* _out, u16 _tag, struct tbuf* _row))
{
	XLog* log = [XLog open_for_read_filename:_filename dir:NULL];
	if (log == nil)
	{
		say_syserror ("unable to open filename `%s'", _filename);
		return -1;
	}

	palloc_register_cut_point (fiber->pool);

	const struct row_v12* row;
	int row_count = 0;
	while ((row = [log fetch_row]))
	{
		struct tbuf out = TBUF(NULL, 0, fiber->pool);
		print_row (&out, row, _handler);

		if (tbuf_len (&out) > 0)
		{
			write_i8 (&out, '\n');
			fwrite (out.ptr, 1, tbuf_len (&out), stdout);
		}

		if (row_count++ > 1024)
		{
			palloc_cutoff (fiber->pool);
			palloc_register_cut_point (fiber->pool);
			row_count = 0;
		}
	}

	palloc_cutoff (fiber->pool);

	if (![log eof])
	{
		say_error ("binary log `%s' wasn't correctly closed", _filename);
		return -1;
	}

	return 0;
}

register_source();
