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
#include <string.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <pickle.h>
#import <tbuf.h>
#import <say.h>

#import <log_io_por.h>

/**
 * @brief Запись изменяет состояние POR-шарда
 */
static inline bool
change_shard_state (u16 _tag)
{
	//
	// Тип тэга
	//
	u16 tag_type = _tag&~TAG_MASK;

	//
	// Значение тэга
	//
	u16 tag = _tag&TAG_MASK;

	return
		(tag_type == TAG_WAL) || // все записи из журнала изменяют SCN шарда
		(tag == nop)          || // любая запись Not OPeration изменяет SCN шарда
		(tag == run_crc)      || // любая запись промежуточной контрольной суммы изменяет SCN шарда
		(tag == shard_create) || // любая запись о создании шарда изменяет SCN шарда
		(tag == shard_alter)  || // любая запись об изменении конфигурации шарда изменяет SCN шарда
		(tag == snap_final);     // запись о завершении снапшота изменяет SCN шарда
}

@implementation POR
-(id)
init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy
{
	[super init_id:_shard_id scn:_scn sop:_sop dummy:_dummy];

	m_feeder.filter.arg = m_feeder_param_arg;
	if (m_type == SHARD_TYPE_PART)
		m_partial_replica = true;

	wet_scn = self->scn;

	return self;
}

-(const char*)
name
{
	if (m_partial_replica)
		return "POR/PART";
	else
		return "POR";
}

-(bool)
master
{
	//
	// Для случая шарда, создаваемого из конфигурации проверяем
	// настройки мастера в конфигурации
	//
	if (dummy)
		return feeder_param_fill_from_cfg (&m_feeder, NULL) || (m_feeder.addr.sin_family == AF_UNSPEC);

	//
	// Для случая мультишардинга проверяем конфигурацию шарда
	//
	return (strncmp (peer[0], cfg.hostname, sizeof (peer[0])) == 0);
}

-(bool)
master_of_shard:(const char*)_name
{
	//
	// FIXME: перенести в log_io_shard.m, так как это общая реализация
	//        для любого типа шарда
	//
	assert (!dummy);

	return (strncmp (peer[0], _name, sizeof (peer[0])) == 0);
}

-(bool)
is_replica
{
	//
	// Проверяем, что данный шард на данном инстансе octopus является
	// репликой
	//
	if (![self master])
		return 1;

	if (recovery->writer == nil)
		return 1;

	return 0;
}

-(i64)
handshake_scn
{
	if (m_partial_replica)
	{
		assert (m_remote_scn > 0);

		//
		// Для частичной реплики загрузка записей должна начаться с SCN
		// последней полученной с мастера записи
		//
		return m_remote_scn + 1;
	}

	return [super handshake_scn];
}

-(const struct row_v12*)
snapshot_write_header:(XLog*)_snap
{
	//
	// Здесь можно не копировать shard_op на стек, так как все операции
	// в append_row выполняются в синхронном режиме и второго вызова
	// self snapshot_header не будет
	//
	struct shard_op* sop = [self snapshot_header];

	//
	// Инициализируем заголовок записи
	//
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn      = scn;
	row.tm       = ev_now ();
	row.tag      = shard_create|TAG_SYS;
	row.shard_id = self->id;
	row.len      = sopsz (sop);
	if (m_partial_replica)
	{
		assert (sop->type == SHARD_TYPE_PART);

		memcpy (row.remote_scn, &m_remote_scn, sizeof (row.remote_scn));
	}

	//
	// Пишем данные в снапшот
	//
	return xlog_append_row (_snap, &row, sop);
}

-(int)
prepare_remote_row:(struct row_v12*)_row offt:(int)_offt
{
	//
	// Для частичной реплики нужна специальная обработка счётчиков
	// scn и remote_scn, так как удалённая последовательность данных
	// может как опережать локальную, так и отставать от неё
	//
	if (m_partial_replica)
	{
		//
		// Если SCN записи, полученной с мастера меньше чем SCN последней,
		// полученной с него записи, то пропускаем её
		//
		if (_row->scn <= m_remote_scn)
			return 0;

		//
		// Запоминаем исходный SCN полученной записи в самой записи
		//
		memcpy (&_row->remote_scn, &_row->scn, 6);

		//
		// Делаем последовательность SCN для записей частичной реплики
		// непрерывной. Здесь scn - это номер последней записи, сохранённой
		// на реплике, соответственно номер новой записи должен быть на
		// единицу больше последней сохранённой записи плюс индекс новой
		// записи в обрабатываемом пакете. Таким образом учитывается, что
		// на частичной реплике может быть как пропуск записей с мастера
		// так и добавление записей относительно мастера за счёт команд
		// управления конфигурацией частичной реплики
		//
		_row->scn = scn + 1 + _offt;
	}

	//
	// Сохраняем запись локально если это загрузка снапшота или SCN записи
	// больше SCN последней записи сохранённой локально (для частичной реплики
	// это скорректированный scn, который всегда больше последнего локально
	// сохранённого по способу его вычисления)
	//
	return !snap_loaded || (_row->scn > scn);
}

-(void)
recover_row:(struct row_v12*)_row
{
	say_debug3 ("%s", __func__);

	assert ((_row->scn <= 0) ||
			((_row->tag&TAG_MASK) == snap_data) ||
			((_row->tag&TAG_MASK) == wal_data) ||
			((_row->tag&TAG_MASK) == snap_initial) ||
			((_row->tag&TAG_MASK) == snap_final) ||
			(_row->shard_id == self->id));

	int save_ushard = fiber->ushard;
	fiber->ushard  = self->id;

	//
	// Для полной реплики проверяем ряд условий, которым должна соответствовать
	// полученная от мастера записб
	//
	if (!m_partial_replica_loading)
	{
		//
		// Проверяем, что LSN синхронизирован с SCN записи (работает только
		// для DUMMY-шарда, который существует в кластере в единственном
		// экземпляре, для мультишардинга _row->lsn не обязательно равен
		// _row->scn)
		//
		if (unlikely (cfg.sync_scn_with_lsn && dummy && (_row->lsn != _row->scn)))
			panic ("LSN != SCN : %"PRIi64 " != %"PRIi64, _row->lsn, _row->scn);

		//
		// Проверяем, что последовательность локальных записей шарда в журнале
		// непрерывна
		//
		if (unlikely (((_row->scn - scn) != 1) && ((_row->tag&~TAG_MASK) == TAG_WAL) && cfg.panic_on_scn_gap))
			panic ("SCN sequence has gap after %"PRIi64 " -> %"PRIi64, scn, _row->scn);
	}

	//
	// Применяем запись к внутреннему состоянию шарда
	//
	switch (_row->tag&TAG_MASK)
	{
		case snap_initial:
			break;

		case snap_final:
			if (dummy || m_partial_replica)
				snap_loaded = true;

			if (dummy && [(id)executor respondsTo:@selector (snap_final_row)])
				[(id)executor snap_final_row];
			break;

		case run_crc:
			//
			// Для частичных реплик и в случае отключения данного механизма
			// контроля в конфиге проверку не делаем. В этом случае остаётся
			// только проверка целостности каждой из получаемых записей
			// отдельно
			//
			if (cfg.ignore_run_crc || m_partial_replica)
				break;

			//
			// Контролируем размер данных записи о контрольной сумме
			//
			// FIXME: надо ли здесь выводить предупреждение?
			//
			if (_row->len != (sizeof (i64) + 2*sizeof (u32)))
			{
				say_error ("got wrong crc with size %d instead %d", _row->len, (int)(sizeof (i64) + 2*sizeof (u32)));
				break;
			}

			//
			// Проверяем контрольную сумму по истории
			//
			[self run_crc_verify:&TBUF (_row->data, _row->len, NULL)];
			break;

		case nop:
			break;

		case wal_final:
			assert (false);

		case shard_create:
			//
			// При создании шарда на данном инстансе нам нужно запомнить
			// накопленную контрольную сумму, которая соответствует его
			// @a scn
			//
			[self set_run_crc:((struct shard_op*)_row->data)->run_crc_log];
			break;

		case shard_alter:
		{
			//
			// Конфигурация шарда, которая актуализируется командой
			//
			struct shard_op* sop = (struct shard_op*)_row->data;

			//
			// Если текущий шард является частичной репликой, то к нему применимы
			// только конфигурации, относящиеся к самой частичной реплике. Все остальные
			// игнорируем, хотя они могут приходить при изменении конфигурации основного
			// шарда при загрузке данных
			//
			// Этим игнором мы так же решаем проблему с тем, что в основной шард по
			// недосмотру админов может быть внесена реплика, на которой уже создана
			// частичная реплика, как основная реплика и она даже может стать мастером,
			// однако из-за этого игнора эти команды никак не повлияют на саму частичную
			// реплику
			//
			// FIXME: реализация автоматического слежения частичного шарда
			//        за сменой мастера шарда
			//
			if (m_partial_replica && (sop->type != SHARD_TYPE_PART))
			{
				//
				// FIXME: возможно здесь следует автоматически реагировать на смену
				//        мастера для шарда. Однако надо проверить, насколько это будет
				//        согласовываться с командой смены мастера для частичной реплики
				//

				//
				// Проверяем конфигурацию и сообщаем о странностях
				//
				for (int i = 0; i < nelem (sop->peer); ++i)
				{
					if (strncmp (sop->peer[i], cfg.hostname, sizeof (sop->peer[i])) == 0)
					{
						say_error ("partial replica %s can't appear as peer in main shard %d[%d] configuration",
								   cfg.hostname, _row->shard_id, i);
						break;
					}
				}

				break;
			}

			//
			// Если шард полный, то к нему применимы только конфигурации не
			// относящиеся к частичным шардам
			//
			// Вообще так быть не должно, поэтому диагностируем ошибку. Но
			// assert ставить ссыкотно, поэтому просто выводим информацию
			// в лог
			//
			if (!m_partial_replica && (sop->type == SHARD_TYPE_PART))
			{
				say_error ("try alter shard %d with no PART type with PART configuration", _row->shard_id);
				break;
			}

			//
			// Применяем новую конфигурацию шарда
			//
			[self alter:sop];

			//
			// Если загрузка шарда закончена и шард не находится на данном инстансе,
			// то удаляем его из памяти. В процессе загрузки надо продолжить обработку
			// записей, так как возможно впереди встретится команда повторного включения
			// данного инстанса в список пиров шарда
			//
			if (!loading && ![self our_shard])
			{
				[self release];

				fiber->ushard = save_ushard;
				return;
			}
			break;
		}

		case shard_final:
			snap_loaded = true;
			break;

		default:
			//
			// Все остальные команды перенаправляем движку модуля
			//
			[executor apply:&TBUF(_row->data, _row->len, fiber->pool) tag:_row->tag];
			break;
	}

	//
	// Если не находимся в режиме загрузки частичной реплики
	//
	if (!m_partial_replica_loading)
	{
		//
		// Время последней загрузки данных с мастера
		//
		m_last_update_tstamp = ev_now ();

		//
		// Вычисляем задержку между созданием записи на мастере и её приходом
		// на реплику
		//
		m_lag = m_last_update_tstamp - _row->tm;

		//
		// Если данная запись изменяет состояние шарда
		//
		if (change_shard_state (_row->tag))
		{
			//
			// Устанавливаем для шарда @a scn записи, которой соответствует его
			// состояние
			//
			scn = _row->scn;

			//
			// Пересчитываем контрольную сумму
			//
			// Пересчёт накопленной контрольной суммы для записи о сверке контрольных
			// сумм должен выполняться после сверки, так как именно так она записывается:
			// сначала сброс контрольной суммы для сверки в журнал, а затем уже учёт
			// сброшенной сверки в накопленной контрольной сумме
			//
			[self update_run_crc:_row->scn len:_row->len data:_row->data];

			//
			// Если это частичная реплика, то запоминаем и @a scn последней загруженной
			// с мастера записи для последующей синхронизации с ним
			//
			if (m_partial_replica)
				[self set_remote_scn:_row];
		}
	}
	else
	{
		//
		// Если находимся в режиме загрузки частичной реплики, то только
		// запоминаем @a scn последней загруженной с мастера записи
		//
		if (change_shard_state (_row->tag))
			[self set_remote_scn:_row];
	}

	fiber->ushard = save_ushard;
}

-(int)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag
{
	//
	// Для отправки сигнала о необходимости расчёта CRC
	//
	static struct msg_void_ptr msg;

	//
	// Общий на все POR/PART шарды счётчик сохранённых в журнале записей
	//
	static unsigned count;

	// Писать команды на диск может либо мастер либо частичная
	// реплика (которая может писать команды создания и изменения
	// своей конфигурации)
	//
	if (![self master] && !(m_partial_replica && (((_tag&TAG_MASK) == shard_create) || ((_tag&TAG_MASK) == shard_alter))))
	{
		say_warn ("not master or partial replica");
		return 0;
	}

	//
	// Если некуда писать
	//
	if (![recovery writer])
	{
		say_warn ("local writes disabled");
		return 0;
	}

	//
	// Если это мастер шарда, то каждые 32 записи запускаем сброс в
	// журнал накопленной контрольной суммы если это ещё не сделано
	//
	// Частичная реплика такие записи не генерирует, так как ей не с чем
	// их сверять, а обычная реплика получает такие записи с мастера и
	// только выполняет их сверку с собственным расчётом
	//
	if ([self master] && (++count%32 == 0) && (msg.link.tqe_prev == NULL))
		mbox_put (&recovery->run_crc_mbox, &msg, link);

	//
	// Создаём и упаковываем запись в пакет
	//
	// Для частичной реплики сохраняем в записи так же m_remote_scn последней
	// полученной записи с мастера, чтобы при восстановлении данных из журнала
	// m_remote_scn так же был корректно восстановлен
	//
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.shard_id = [self id];
	row.scn      = ++wet_scn;
	row.tag      = _tag;
	row.tm       = ev_now ();
	if (m_partial_replica)
		memcpy (row.remote_scn, &m_remote_scn, sizeof (row.remote_scn));

	struct wal_pack pack;
	[[recovery writer] wal_pack_prepare:&pack];
	[[recovery writer] wal_pack_append:&pack row:&row];
	[[recovery writer] wal_pack_append:&pack data:_data len:_len];

	//
	// Пишем данные в журнал
	//
	// За корректный откат при ошибке всех параллельно ждущих записи в журнал
	// сабмитов отвечает реализация XLogWriter, поэтому здесь не паримся
	//
	const struct wal_reply* reply = [[recovery writer] wal_pack_submit:&pack];

	//
	// Если запись удалось успешно сохранить в журнале
	//
	if (reply->row_count == 1)
	{
		//
		// Для записей, которые изменяют состояние шарда
		//
		if (change_shard_state (_tag))
		{
			//
			// Проверяем, что для шарда, эмулирующего поведение предыдущей версии
			// octopus, @a lsn должен быть равен @a scn (они должны представлять
			// собой две эквивалентные монотонно возрастающие последовательности).
			// С учётом того, что они назначаются в разных места и по разной логике
			// это ещё и хорошо проверит согласованность этих логик
			//
			assert (![self is_dummy] || (cfg.sync_scn_with_lsn && (reply->lsn == reply->scn)));

			//
			// Запоминаем @a scn последней записи, которая изменяет состояние
			// шарда (в нормальном режиме без сбоев @a scn будет постепенно догонять
			// @a wet_scn, пока все записи не будут закоммичены)
			//
			scn = reply->scn;

			//
			// Обновляем накопленную контрольную сумму шарда на мастере, она потом
			// будет сброшена в журнал и сверена на репликах в нити run_crc_writer,
			// определённой в log_io_recovery.m
			//
			[self update_run_crc:scn len:_len data:_data];
		}
	}
	//
	// При возникновении ошибки
	//
	else
	{
		assert ((reply->row_count == 0) && (reply->lsn == -1) && (reply->scn == -1));

		//
		// Поскольку записи откатываются в обратном добавлению порядке все за один
		// раз, то мы можем просто уменьшать @a wet_scn на единицу для каждой записи
		// никто в этот процесс отката вклиниться не может
		//
		--wet_scn;
	}

	return reply->row_count;
}

-(void)
fill_feeder_param:(struct feeder_param*)_param peer:(int)_i
{
	[super fill_feeder_param:_param peer:_i];

	if (m_partial_replica)
	{
		//
		// Частичый шард может находиться только на реплике
		//
		assert (_i == 0);

		_param->filter.type = FILTER_TYPE_LUA;
		_param->filter.name = "partial";
	}
}

-(void)
adjust_route
{
	say_debug3 ("%s: shard:%i [self master] = %d, [self our_shard] = %d",
				__func__, [self id], (int)[self master], (int)[self our_shard]);

	//
	// В процессе загрузки данных данный метод вызываться не должен
	//
	assert (!loading);

	//
	// Если данный инстанс octopus является мастером
	//
	if ([self master])
	{
		//
		// Останавливаем репликацию, если она была запущена
		//
		if (recovery->writer)
			[self remote_hot_stop];

		//
		// Отключаем перенаправление команд на мастер
		//
		update_route (self->id, self, NULL);

		//
		// Обновляем свой статус
		//
		[self status_update:"primary"];
	}
	//
	// Если данный инстанс является репликой
	//
	else if ([self our_shard])
	{
		//
		// Включаем перенаправление команд на мастер
		//
		update_route (self->id, self, dummy ? "<dummy_addr>" : peer[0]);

		//
		// Запускаем репликацию
		//
		if (recovery->writer)
			[self remote_hot_standby];

		//
		// Обновляем статус в зависимости от возможности писать
		// данные на диск
		//
		if (!recovery->writer)
			[self status_update:"hot_standby/local"];
	}
	//
	// Если данный инстанс не входит в список пиров шарда
	//
	else
	{
		//
		// Останавливаем репликацию, если она была запущена
		//
		if (recovery->writer)
			[self remote_hot_stop];

		//
		// Отключаем маршрутизацию
		//
		update_route (self->id, nil, NULL);

		//
		// Сам шард будет удалён из памяти после того, как отработает
		// данная процедура в другом коде
		//
	}
}

-(void)
enable_local_writes
{
	if ([self master])
	{
		if (self->loading)
			[self wal_final_row];
		else
			//
			// в случае local/hot_standby [wal_final_row]
			// будет вызван до вызова [enable_local_writes]
			//
			[self adjust_route];
	}
	else
	{
		[self remote_hot_standby];
	}
}

-(void)
set_remote_scn:(const struct row_v12*)_row
{
	memcpy (&m_remote_scn, _row->remote_scn, 6);
}

-(void)
set_feeder:(struct feeder_param*)_new
{
	//
	// Устанавливаем новые параметры для репликации
	//
	if (shard_rt[self->id].shard && [self is_replica])
		[m_remote set_feeder:_new];
}

/**
 * @brief Загрузить данные с мастера шарда для частичной реплики
 */
static void
partial_replica_load (va_list _ap)
{
	//
	// Шард, для которого выполняется загрузка
	//
	POR* shard = va_arg (_ap, POR*);

	//
	// Идентификатор шарда. Поскольку в процессе загрузки шард может
	// быть удалён, то запоминаем отдельно идентификатор шарда, чтобы
	// иметь возможность каждый раз перед вызовом его методов проверять
	// его наличие
	//
	int shard_id = shard->id;

	//
	// Код возврата из процедуры загрузки данных шарда
	//
	int ret = -1;

	//
	// Устанавливаем режим загрузки частичной реплики
	//
	shard->m_partial_replica_loading = true;

	//
	// Повторяем загрузку данных частичного шарда с мастера пока не
	// сможем данные загрузить
	//
	// Пока данные не загрузятся прервать процесс нельзя. То есть данные
	// можно получить только полностью
	//
	do
	{
		//
		// По завершении отдачи самого свежего снапшота feeder мастера передаст
		// все журналы, в которых есть более поздние записи чем данные снапшота,
		// и, в самом конце, передаст wal_final, который будет обработан в
		// XLogRemoteReader::recover_row_stream и запустит Shard::wal_final_row,
		// в которой будет выполнена финальная настройка шарда (или шард будет
		// удалён, если в итоге его конфигурация не соответствует данному инстансу),
		// поэтому никаких специальных донастроек после загрузки делать не надо
		// за исключением перевода в режим remote_hot_standby
		//
		ret = [shard load_from_remote];

		//
		// Если шард больше не доступен, то завершаем цикл загрузки, грузить
		// больше нечего
		//
		if (![recovery shard:shard_id])
			break;

		//
		// Если данные не удалось нормально загрузить
		//
		if (ret < 0)
		{
			//
			// Сообщаем о невозможности загрузить данные в лог, больше просто некуда
			//
			say_error ("can't load data for partial shard %i from master [%s]. "
					   "See master log for details. Retry after 15 sec", shard->id, shard->peer[0]);

			//
			// Ждём 15 секунд и повторяем попытку загрузки данных
			//
			fiber_sleep (15.0);
		}
	}
	while (ret < 0);

	//
	// Если шард нормально загрузился
	//
	if ([recovery shard:shard_id])
	{
		//
		// Сбрасываем режим загрузки чистичной реплики
		//
		shard->m_partial_replica_loading = false;

		//
		// Поскольку в цикле мы находились в режиме m_partial_replica_loading,
		// который будет сброшен только при выходе из него, то по приходе wal_final
		// в режим remote_hot_standby реплика не встанет и необходимо перевести её
		// в него явно
		//
		[shard remote_hot_standby];
	}

	//
	// В любом случае запрашиваем сброс снапшота, чтобы зафиксировать то,
	// что в итоге загрузилось
	//
	[recovery request_snapshot];
}

-(void)
remote_hot_standby
{
	assert (![self master]);

	//
	// Если это частичная реплика и данных ещё нет, то запускаем
	// задачу загрузки данных с мастера. Если уже идёт загрузка
	// данных, то просто выходим
	//
	if (m_partial_replica && ((m_remote_scn == 0) || m_partial_replica_loading))
	{
		if (!m_partial_replica_loading)
			fiber_create ("replica_load", partial_replica_load, self);
		return;
	}

	//
	// Для случая если схема шарда загружена из конфигурации, то
	// загружаем параметры репликации оттуда же
	//
	if (dummy)
	{
		if (feeder_param_fill_from_cfg (&m_feeder, NULL))
			panic ("wrong feeder conf");
	}
	//
	// Иначе загружаем параметры репликации из данных шарда
	//
	else
	{
		[self fill_feeder_param:&m_feeder peer:0];
	}

	//
	// Если репликатор уже запущен, то просто устанавливаем ему
	// новые параметры репликации
	//
	if (m_remote)
	{
		[m_remote set_feeder:&m_feeder];
	}
	//
	// Иначе создаём, конфигурируем и запускаем репликатор
	//
	else
	{
		[self status_update:"hot_standby/%s/init", net_sin_name (&m_feeder.addr)];

		m_remote = [[XLogReplica alloc] init_shard:self];
		[m_remote hot_standby:&m_feeder];
	}
}

-(void)
remote_hot_stop
{
	//
	// Если идёт начальная загрузка частичной реплики, то её никак
	// прервать нельзя. Это решается блокировкой удаления шарда
	// при загрузке данных
	//

	if (m_remote)
		[m_remote abort_and_free];
	m_remote = nil;
}

-(id)
free
{
	[self remote_hot_stop];

	return [super free];
}
@end

register_source();
