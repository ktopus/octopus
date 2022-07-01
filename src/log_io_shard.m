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
#import <iproto.h>
#import <say.h>
#import <tbuf.h>

#import <cfg/defs.h>

#import <log_io.h>
#import <log_io_shard.h>

@implementation Shard
-(void)
recover_row:(struct row_v12*)_row
{
	(void)_row;

	//
	// Реализуется в субклассах
	//
	abort ();
}

-(int)
id
{
	return self->id;
}

-(i64)
scn
{
	return scn;
}

-(bool)
is_dummy
{
	return dummy;
}

-(bool)
is_loading
{
	return loading;
}

-(id<Executor>)
executor
{
	return executor;
}

-(ev_tstamp)
lag
{
	return m_lag;
}

-(ev_tstamp)
last_update_tstamp
{
	return m_last_update_tstamp;
}

-(const char*)
name
{
	return [[self class] name];
}

-(const char*)
status
{
	return m_status_buf;
}

-(ev_tstamp)
run_crc_lag
{
	return run_crc_lag (&m_run_crc_state);
}

-(const char*)
run_crc_status
{
	return run_crc_status (&m_run_crc_state);
}

-(u32)
run_crc_log
{
	return m_run_crc_log;
}

-(id)
retain
{
	++m_rc;

	return self;
}

-(void)
release
{
	if (--m_rc == 0)
		[self free];
}

static void
shard_info(Shard *shard, struct tbuf *buf)
{
	tbuf_printf(buf, "SHARD:%d, SCN: %"PRIi64", type: %s, ", [shard id], [shard scn], [shard name]);
	tbuf_printf(buf, "peer: [%s", shard->peer[0]);
	for (int i = 1; i < nelem(shard->peer) && shard->peer[i][0]; i++)
		tbuf_printf(buf, ", %s", shard->peer[i]);
	tbuf_printf(buf, "]");
}

void
route_info (const struct shard_route* route, struct tbuf* buf)
{
	tbuf_printf (buf, "mode: ");

	if ((route->shard == nil) && (route->proxy == NULL))
		tbuf_printf (buf, "NONE");
	else if (route->shard && route->shard->loading)
		tbuf_printf (buf, "LOADING");
	else if (route->shard && route->shard->dummy)
		tbuf_printf (buf, "LEGACY");
	else if (route->shard && route->shard->executor == nil)
		tbuf_printf (buf, "INVALID");
	else if (route->shard && route->proxy)
		tbuf_printf (buf, "PARTIAL_PROXY");
	else if (route->proxy)
		tbuf_printf (buf, "PROXY");
	else
		tbuf_printf (buf, "LOCAL");

	if (route->shard && !route->shard->loading)
	{
		tbuf_printf (buf, ", ");
		shard_info (route->shard, buf);
	}

	if (route->proxy && (route->proxy != (void *)0x1))
		tbuf_printf (buf, ", proxy_addr: '%s'", net_sin_name (&route->proxy->ts.daddr));
}

void
shard_log(const char *msg, int shard_id)
{
	int old_ushard = fiber->ushard;
	fiber->ushard = shard_id;

	struct tbuf *buf = tbuf_alloc(fiber->pool);
	route_info(shard_rt + shard_id, buf);
	tbuf_printf(buf, " => %s", msg);
	say_info("META %s", (char *)buf->ptr);
	fiber->ushard = old_ushard;
}

-(id)
free
{
	[(id)executor free];

	if (shard_rt[self->id].shard == self)
	{
		update_route (self->id, nil, NULL);

		//
		// Отсылаем журналу сообщение, что отслеживать состояние данного
		// шарда и писать его в заголовки файлов журналов на данном
		// инстансе больше не нужно
		//
		if ([recovery writer])
		{
			struct row_v12 row;
			memset (&row, 0, sizeof (row));
			row.shard_id = self->id;

			struct wal_pack pack;
			[[recovery writer] wal_pack_prepare:&pack];
			[[recovery writer] wal_pack_append:&pack row:&row];
			[[recovery writer] wal_pack_append:&pack data:NULL len:0];
			const struct wal_reply* reply = [[recovery writer] wal_pack_submit:&pack];

			//
			// Запись всегда должна быть успешна
			//
			(void)reply;
			assert ((reply->row_count == 1) && (reply->lsn == -1) && (reply->scn == -1));
		}

		shard_log ("removed", self->id);
	}

	return [super free];
}

- (void)
set_executor:(id)_executor
{
	executor = _executor;

	if (executor)
		[executor set_shard:self];
}

-(id)
init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy
{
	[super init];

	//
	// cfg.hostname может быть пустым только при создании dummy шарда
	//
	assert (_dummy || cfg.hostname);

	m_rc          = 1;
	loading       = true;
	self->id      = _shard_id;
	scn           = _scn;
	m_run_crc_log = _sop->run_crc_log;
	m_type        = _sop->type;
	dummy         = _dummy;

	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strlen (_sop->peer[i]) == 0)
			break;

		//
		// FIXME: это данные из сети
		//
		strncpy (peer[i], _sop->peer[i], sizeof (peer[i]));
	}

	//
	// Проверяем, что класс движка управления данными, который пришёл
	// из сети доступен в данном инстансе octopus
	//
	if (!objc_lookUpClass (_sop->mod_name))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad mod name '%s'", _sop->mod_name);

	return self;
}

-(void)
adjust_route
{
	//
	// Реализуется в субклассах
	//
	abort();
}

-(void)
alter:(struct shard_op*)_sop
{
	//
	// Копируем новые имена пиров в конфигурацию шарда
	//
	for (int i = 0; i < nelem (_sop->peer); ++i)
		strncpy (peer[i], _sop->peer[i], sizeof (peer[i]));

	//
	// Если шард не находится в процессе загрузки, то переключаем
	// перенаправление команд и репликацию данных
	//
	// Если шард находится в процессе загрузки, то adjust_route
	// будет вызван после неё
	//
	if (!loading)
		[self adjust_route];
}

-(struct shard_op*)
snapshot_header
{
	static struct shard_op sop;

	memset (&sop, 0, sizeof (sop));
	sop.ver         = 0;
	sop.type        = m_type;
	sop.row_count   = [executor snapshot_estimate];
	sop.run_crc_log = m_run_crc_log;
	strncpy (sop.mod_name, [[(id)executor class] name], 16);

	for (int i = 0; i < nelem (peer) && peer[i]; ++i)
		strncpy (sop.peer[i], peer[i], sizeof (sop.peer[i]));

	return &sop;
}

-(const struct row_v12*)
snapshot_write_header:(XLog*)_snap
{
	(void)_snap;

	//
	// Реализуется в субклассах
	//
	abort ();

	return NULL;
}

-(int)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag
{
	(void)_data;
	(void)_len;
	(void)_tag;

	//
	// Реализуется в субклассах
	//
	abort ();
}

-(int)
submit_run_crc
{
	//
	// Буфер для создания записи о конрольной сумме в журнале
	//
	struct tbuf* b = tbuf_alloc (fiber->pool);

	//
	// Добавляем в буфер текущий @a scn шарда (до него просчитана
	// контрольная сумма)
	//
	tbuf_append (b, &scn, sizeof (scn));

	//
	// Добавляем в запись накопленную контрольную сумму
	//
	tbuf_append (b, &m_run_crc_log, sizeof (m_run_crc_log));

	//
	// Добаляем пустышку
	//
	typeof(m_run_crc_log) run_crc_mod = 0;
	tbuf_append (b, &run_crc_mod, sizeof (run_crc_mod));

	//
	// Сбрасываем запись о контрольной сумме на диск
	//
	return [self submit:b->ptr len:tbuf_len(b) tag:run_crc|TAG_SYS];
}

-(void)
set_run_crc:(u32)_crc
{
	//
	// Устанавливаем новое значение накопленной контрольной суммы
	//
	m_run_crc_log = _crc;

	//
	// Сбрасываем буфер накопленных контрольных сумм для сверки
	//
	memset (&m_run_crc_state, 0, sizeof (m_run_crc_state));
}

-(void)
update_run_crc:(i64)_scn len:(u32)_len data:(const void*)_data
{
	//
	// Пересчитываем накопленную контрольную сумму с учётом новых данных
	//
	run_crc_calc (&m_run_crc_log, 0, _data, _len);

	//
	// Сохраняем контрольную сумму в истории для сверки
	//
	run_crc_record (&m_run_crc_state, (struct run_crc_entry){.scn = _scn, .value = m_run_crc_log});
}

-(void)
run_crc_verify:(struct tbuf*) _buf
{
	run_crc_verify (&m_run_crc_state, _buf);
}

-(void)
status_update:(const char *)fmt, ...
{
	char buf[sizeof(m_status_buf)];
	va_list ap;
	va_start(ap, fmt);
	vsnprintf(buf, sizeof(buf), fmt, ap);
	va_end(ap);

	if (strcmp(buf, m_status_buf) == 0)
		return;

	shard_log(buf, self->id);

	strncpy(m_status_buf, buf, sizeof(m_status_buf));
	m_status_buf[sizeof(m_status_buf)-1] = '\0';
	title(NULL);

	[executor status_changed];
}

- (bool)
our_shard
{
	//
	// Dummy шард всегда расположен на всех инстансах кластера
	//
	if (dummy)
		return 1;

	//
	// Проверяем, включён ли данный инстанс в список пиров шарда
	//
	for (int i = 0; i < nelem (peer); ++i)
	{
		if (strncmp (peer[i], cfg.hostname, sizeof (peer[i])) == 0)
			return 1;
	}

	return 0;
}

-(bool)
master
{
	//
	// Реализуется в субклассах
	//
	abort ();

	return false;
}

-(bool)
master_of_shard:(const char*)_name
{
	(void)_name;

	//
	// Реализуется в субклассах
	//
	abort ();

	return false;
}

-(bool)
is_replica
{
	//
	// Реализуется в субклассах
	//
	abort ();

	return false;
}

-(void)
wal_final_row
{
	if (loading)
	{
		loading = false;

		//
		// Настраиваем маршрутизацию команд шарда после загрузки
		// и репликацию
		//
		[self adjust_route];

		//
		// В процесе загрузки мы не удаляем шард по команде удаления, а просто
		// меняем его параметры. Если в конце обработки журналов конфигурация
		// шарда не включает данный инстанс, то удаляем шард с него
		//
		if (![self our_shard])
		{
			[self release];
			return;
		}

		//
		// Сообщаем бэку о том, что загрузка снапшота/журнала завершена
		//
		[executor wal_final_row];

		shard_log ("wal_final_row", self->id);
	}
}

- (void)
enable_local_writes
{
	[self wal_final_row];
}

- (void)
fill_feeder_param:(struct feeder_param*)feeder peer:(int)i
{
	void *filter_arg = feeder->filter.arg;
	*feeder = (struct feeder_param){
		.ver = 2,
		.addr = *peer_addr(peer[i], PORT_REPLICATION),
		.filter = {.type = FILTER_TYPE_C,
			   .name = "shard",
			   .arg = filter_arg,
			   .arglen = 1 + sprintf(filter_arg, "%i", self->id) }
	};
}

-(i64)
handshake_scn
{
	return scn + 1;
}

-(int)
load_from_remote
{
	//
	// Настраиваем параметры загрузки данных с мастера
	//
	char feeder_param_arg[16];
	struct feeder_param feeder = { .filter = { .arg = feeder_param_arg } };
	[self fill_feeder_param:&feeder peer:0];

	//
	// Загружаем данные с мастера (загрузка ведётся всегда из последнего
	// валидного снапшота на мастере, это жёстко прошито в XLogRemoteReader)
	//
	XLogRemoteReader* reader = [[XLogRemoteReader alloc] init_recovery:(id)self];
	int ret = [reader load_from_remote:&feeder];
	[reader free];

	return ret;
}

- (int)
prepare_remote_row:(struct row_v12*)_row offt:(int)_offt
{
	(void)_row;
	(void)_offt;

	//
	// Базовая реализация, которая не фильтрует записи
	//
	return 1;
}
@end

@implementation DefaultExecutor
-(id)
init
{
	shard = nil;

	return self;
}

-(id<Shard>)
shard
{
	return shard;
}

-(void)
set_shard:(id<Shard>)_shard
{
	shard = _shard;
}

-(void)
apply:(struct tbuf*)_data tag:(u16)_tag
{
	(void)_data;
	(void)_tag;

	//
	// Должно быть реализовано в субклассах
	//
	abort ();
}

-(void)
wal_final_row
{}

-(void)
status_changed
{}

-(void)
print:(const struct row_v12*)_row into:(struct tbuf*)_buf
{
	tbuf_printf (_buf, "%s: row=[%p]", __func__, _row);
}

-(u32)
snapshot_estimate
{
	return 0;
}

-(void)
snapshot_write_rows:(XLog*)_snap
{
	(void)_snap;

	//
	// Должно быть реализовано в субклассах
	//
	abort ();
}
@end

register_source ();
