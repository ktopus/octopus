/*
 * FIXME: данный файл будет удалён, пока используется для референса
 */
#import <util.h>
#import <iproto.h>
#import <say.h>
#import <tbuf.h>

#import <cfg/defs.h>
#import <octopus.h>

#import <log_io.h>
#import <log_io_remote.h>
#import <log_io_shard.h>
#import <log_io_recovery.h>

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
is_ready
{
	return !loading && executor && [executor is_ready];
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

-(id)
free
{
	assert (rcvr_shard (self->id) == self);

	[(id)executor free];

	//
	// Убираем себя из таблицы маршрутизации
	//
	rcvr_shard_reset (self->id);

	//
	// Отсылаем журналу сообщение, что отслеживать состояние данного
	// шарда и писать его в заголовки файлов журналов на данном
	// инстансе больше не нужно
	//
	// Здесь журнал не разрываем - это сделает его мастер у себя, когда
	// будет сбрасывать снапшот после удаления шарда у себя
	//
	if (rcvr_wlog ())
	{
		struct row_v12* row = control_row (self->id, wlog_scn|TAG_SYS, fiber->pool);

		struct wlog_pack pack;
		[rcvr_wlog () pack_prepare:&pack];
		[rcvr_wlog () pack_append:&pack row:row];
		const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

		//
		// Запись всегда должна быть успешна, так как это команда
		//
		if (!reply || (reply->row_count != 1))
			panic ("can't reset shard scn in wlog");
	}

	rcvr_shard_log ("removed", self->id);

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
init_with_id:(int)_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy;
{
	[super init];

	//
	// cfg.hostname может быть пустым только при создании dummy шарда
	//
	assert (_dummy || cfg.hostname);

	//
	// Проверяем, что модуль управления состоянием, который пришёл
	// по сети доступен в данном инстансе octopus
	//
	if (!module (_sop->mod_name))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad mod name '%s'", _sop->mod_name);

	m_rc          = 1;
	loading       = true;
	self->id      = _id;
	scn           = _scn;
	m_run_crc_log = _sop->run_crc;
	m_type        = _sop->mode;
	dummy         = _dummy;

	strncpy (mod_name, _sop->mod_name, sizeof (mod_name));

	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strlen (_sop->peer[i]) == 0)
			break;

		//
		// FIXME: это данные из сети, надо проверить хотя бы по
		//        конфигурации
		//
		strncpy (peer[i], _sop->peer[i], sizeof (peer[i]));
	}

	executor = module (mod_name)->create (self);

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
sop:(size_t)_aux_len
{
	//
	// Распределяем память под базовую конфигурацию плюс запрошенную
	// дополнительную память
	//
	struct shard_op* sop = p0alloc (fiber->pool, sizeof (sop) + _aux_len);

	sop->ver         = 0;
	sop->mode        = m_type;
	sop->row_count   = [executor snapshot_estimate];
	sop->run_crc_log = m_run_crc_log;
	strncpy (sop->mod_name, mod_name, sizeof (mod_name));
	for (int i = 0; i < nelem (peer) && peer[i]; ++i)
		strncpy (sop->peer[i], peer[i], sizeof (sop->peer[i]));
	sop->aux_len = _aux_len;

	return sop;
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
	struct tbuf b = TBUF (0, NULL, fiber->pool);

	//
	// Сразу резервируем нужный объём памяти, чтобы лишний раз её
	// не перераспределять
	//
	tbuf_ensure (&b, sizeof (self->m_commited->ssn) + 2*sizeof (self->m_run_crc));

	//
	// Добавляем в буфер текущий @a scn шарда (до него просчитана
	// контрольная сумма)
	//
	tbuf_append (&b, &self->m_commited->ssn, sizeof (self->m_commited->ssn));

	//
	// Добавляем в запись накопленную контрольную сумму
	//
	tbuf_append (&b, &self->m_run_crc, sizeof (self->m_run_crc));

	//
	// Добавляем пустышку в качестве алгоритма расчёта контрольной суммы.
	// Это задел на будущее, если появятся разные алгоритмы контроля, пока
	// нам хватает CRC32
	//
	typeof(self->m_run_crc) run_crc_mod = 0;
	tbuf_append (&b, &run_crc_mod, sizeof (run_crc_mod));

	//
	// Данная запись является "обычной" записью журнала
	//
	return [self submit:run_crc|TAG_WLOG len:tbuf_len (b) data:b->ptr];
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
status_update:(const char *)_status
{
	strncpy (m_status_buf, buf, sizeof (m_status_buf));
	rcvr_shard_log (m_status_buf, self->id);

	[executor status_changed];

	title (NULL);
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
is_master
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

		rcvr_shard_log ("wal_final_row", self->id);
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
		.addr = *peer_addr(peer[i], PORT_WAL_FEEDER),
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
	XLogRemoteReader* reader = [[XLogRemoteReader alloc] init_recovery:self];
	int ret = [reader load_from_remote:&feeder];
	[reader free];

	return ret;
}

- (int)
prepare_remote_row:(struct row_v12*) offt:(int)
{
	//
	// Базовая реализация, которая не фильтрует записи
	//
	return 1;
}
@end

register_source ()
