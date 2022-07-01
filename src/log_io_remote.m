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
#include <assert.h>

#import <objc.h>
#import <util.h>
#import <fiber.h>
#import <say.h>

#import <log_io.h>
#import <log_io_recovery.h>
#import <log_io_reader.h>
#import <log_io_remote.h>

@implementation XLogRemoteReader
-(id)
init_recovery:(id<RecoverRow>)_recovery
{
	[super init];

	m_recovery = _recovery;

	return self;
}

-(int)
recover_row_stream:(id<XLogPullerAsync>)_puller
{
	//
	// Подсчёт загруженных с мастера записей
	//
	int count = 0;

	//
	// Проверяем поддержку метода фильтрации записей
	//
	// FIXME: непортируемая на C++ реализация. Необходимо переделать на
	//        интерфейс
	//
	int has_prepare = [(id)m_recovery respondsTo:@selector(prepare_remote_row:offt:)];

	//
	// Грузим данные с мастера пока не придёт строка wal_final
	//
	for (;;)
	{
		//
		// Загружаем
		//
		[_puller recv_row];

		struct row_v12* row;
		//
		// Обрабатываем загруженные записи
		//
		while ((row = [_puller fetch_row]))
		{
			//
			// Если пришёл признак того, что записей в журнале на мастере больше
			// нет
			//
			if ((row->tag&TAG_MASK) == wal_final)
			{
				//
				// Если поддерживается метод обработки завершения загрузки журнала,
				// то вызываем его
				//
				// FIXME: непортируемая на C++ реализация. Необходимо переделать на
				//        интерфейс
				//
				if ([(id)m_recovery respondsTo:@selector (wal_final_row)])
					[(id)m_recovery wal_final_row];

				//
				// Возвращаем количество загруженных записей
				//
				return count;
			}

			//
			// Если поддерживается предварительная фильтрация записей
			//
			if (has_prepare && [(id)m_recovery prepare_remote_row:row offt:0] != 1)
				continue;

			//
			// Запускаем обработку записи
			//
			[m_recovery recover_row:row];

			//
			// Увеличиваем счётчик обработанных записей
			//
			++count;
		}

		fiber_gc ();
	}

	return count;
}

-(int)
load_from_remote:(struct feeder_param*)_param
{
	assert (fiber != sched); /* load_from_remote expects being called from fiber */

	say_info ("initial loading from WAL feeder %s", sintoa (&_param->addr));

	XLogPuller* puller = nil;

	@try
	{
		//
		// Создаём и настраиваем загрузчик записей журнала с мастера
		//
		puller = [[XLogPuller alloc] init];
		[puller feeder_param:_param];

		//
		// Делаем пять попыток соединения с мастером с периодом в
		// одну секунду
		//
		int i = 5;
		while (i-- > 0)
		{
			//
			// Если нормально соединились, то прерываем цикл соединений
			//
			if ([puller handshake:0] > 0)
				break;

			//
			// Иначе уходим на ожидание
			//
			fiber_sleep (1.0);
		}

		//
		// Если все попытки соединиться оказались неуспешными
		//
		if (i <= 0)
		{
			say_error ("feeder handshake failed: %s", [puller error]);
			return -1;
		}

		zero_io_collect_interval ();

		//
		// Запускаем загрузку и обработку записей журнала с мастера
		//
		return [self recover_row_stream:puller];
	}
	@catch (Error* e)
	{
		say_error ("load from remote failure: %s at %s:%i", e->reason, e->file, e->line);
		[e release];
	}
	@finally
	{
		[puller free];

		unzero_io_collect_interval ();
	}

	return -1;
}
@end

@implementation XLogReplica
-(id)
init_shard:(id<Shard>)_shard
{
	[super init];

	m_puller = nil;
	mbox_init (&m_mbox);
	m_shard = _shard;

	return self;
}

-(id)
free
{
	if (m_puller)
		[m_puller free];

	return [super free];
}

-(void)
status:(const char*)_status reason:(const char*)_reason
{
	if (!m_shard)
		return;

	if (strcmp (_status, "unconfigured") == 0)
	{
		// assert(local_writes);
		// [shard status_update:"primary"];
		return;
	}

	if (strcmp (_status, "configured") == 0)
	{
		say_info("configured remote hot standby, WAL feeder %s", _reason);
		return;
	}

	[m_shard status_update:"hot_standby/%s/%s%s%s", sintoa (&m_feeder.addr), _status, _reason ? ":" : "", _reason ? _reason: ""];

	if (strcmp ([m_shard status], "fail") == 0)
		say_error ("replication failure: %s", _reason);
}

-(void)
set_feeder:(struct feeder_param*)_feeder
{
	static struct msg_void_ptr msg;

	//
	// Если параметры не меняются, то выходим
	//
	if (feeder_param_eq (&m_feeder, _feeder))
		return;

	//
	// Копируем конфигурацию для репликации
	//
	free (m_feeder.filter.name);
	free (m_feeder.filter.arg);
	m_feeder = *_feeder;
	if (_feeder->filter.name)
		m_feeder.filter.name = strdup (_feeder->filter.name);
	if (_feeder->filter.arg)
	{
		m_feeder.filter.arglen = _feeder->filter.arglen;
		m_feeder.filter.arg = xmalloc (_feeder->filter.arglen);
		memcpy (m_feeder.filter.arg, _feeder->filter.arg, _feeder->filter.arglen);
	}

	//
	// Останавливаем текущий приём данных от мастера
	//
	[m_puller abort_recv];

	//
	// Если установлена не пустая конфигурация для репликации, то заново
	// запускаем закачку данных
	//
	if ([self feeder_addr_configured])
	{
		[self status:"configured" reason:sintoa (&m_feeder.addr)];
		if (msg.link.tqe_prev == NULL)
			mbox_put (&m_mbox, &msg, link);
	}
}

-(bool)
feeder_addr_configured
{
	return m_feeder.addr.sin_family != AF_UNSPEC;
}

-(int)
replicate_row_stream:(id<XLogPullerAsync>)_puller
{
	/* TODO: use designated palloc_pool */
	assert ([recovery writer]);
	assert ([[recovery writer] lsn] > 0);

	struct row_v12* row;
	struct row_v12* final_row = NULL;

	//
	// Массив для накопления пакета записей от мастера
	//
	struct row_v12* rows[WAL_PACK_MAX];
	//
	// Число записей в пакете
	//
	int pack_rows = 0;

	//
	// В старой версии протокола нет отправки wal_final_tag, поэтому перед
	// приёмом нового пакета данных сами отправляем соответствующее сообщение
	// шарду
	//
	if ([_puller version] == 11)
		[m_shard wal_final_row];

	//
	// Загружаем новые записи (записи загружаются только целиком, это гарантирует
	// код загрузчика)
	//
	[_puller recv_row];

	//
	// Пока в буфере есть необработанные записи (их может быть больше одной)
	//
	while ((row = [_puller fetch_row]))
	{
		//
		// Финальная запись в журнале
		//
		if ((row->tag&TAG_MASK) == wal_final)
		{
			final_row = row;
			break;
		}

		//
		// Запускаем предобработку каждой записи, часть записей с мастера здесь
		// может быть пропущена, поскольку не имеют применения на реплик. Это
		// определяется реализацией шарда
		//
		if ([m_shard prepare_remote_row:row offt:pack_rows] == 0)
			continue;

		//
		// Запись должна относиться к соответствующему шарду
		//
		assert ([m_shard id] == row->shard_id);

		//
		// Запоминаем запись в пакете
		//
		rows[pack_rows++] = row;

		//
		// Если достигнуто максимальное число записей в пакете, то прерываем
		// загрузку записей
		//
		// Оптимизация, которая была реализована в прошлом коде, когда прерывание
		// загрузки записей выполнялось так же по получению команды shard_alter
		// больше не применима, так как даже получение такой команды не означает,
		// что она будет применена к шарду (в RAFT применение команд к шарду
		// выполняется в момент коммита, который приходит вместе со следующими
		// записями)
		//
		if (pack_rows == WAL_PACK_MAX)
			break;
	}

	//
	// Если с мастера были получены записи
	//
	if (pack_rows > 0)
	{
		rlock (&recovery->snapshot_lock);

#ifndef NDEBUG
		//
		// SCN первой записи в пакете
		//
		i64 pack_min_scn = rows[0]->scn;
		//
		// SCN последней записи в пакете
		//
		i64 pack_max_scn = rows[pack_rows - 1]->scn;
#endif

		//
		// Проверяем непрерывность возрастания SCN, чтобы гарантировать,
		// что никакие данные не будут пропущены
		//
		assert (!cfg.sync_scn_with_lsn || ([m_shard scn] == (pack_min_scn - 1)));

		//
		// Сохраняем полученные записи в локальном журнале
		//
		// Записи должны быть сохранены в журнале прежде чем они будут
		// применены к шарду, иначе внутреннее состояние шарда может
		// оказаться не соответствующим данным в локальном журнале, что
		// неприемлемо. Лучше, если оно будет отставать от журнала
		//
		{
			//
			// Пока не все записи в пакете скинуты в журнал
			//
			// Здесь зависаем пока не сможем сохранить все записи или нас не
			// убьют админы, так как без рабочего журнала жизни всё равно нет
			//
			for (int confirmed = 0; confirmed < pack_rows;)
			{
				//
				// Открываем новый пакет для накопления записей для сохранения
				// данных в журнале
				//
				struct wal_pack pack;
				[[recovery writer] wal_pack_prepare:&pack];

				//
				// Начиная с первой незаписанной в журнал записи из пакета с
				// предыдущей попытки и до конца пакета добавляем записи в
				// пакет
				//
				// @a lsn записи можно не сбрасывать, он будет жёстко переприсвоен
				// при сохранении записи в журнале, а нам здесь он не важен
				//
				for (int i = confirmed; i < pack_rows; ++i)
					[[recovery writer] wal_pack_append:&pack row:rows[i]];

				//
				// Сбрасываем накопленный блок записей в журнал и ждём он него
				// подтверждения, после чего корректируем число успешно сохранённых
				// записей
				//
				confirmed += [[recovery writer] wal_pack_submit:&pack]->row_count;

				//
				// Если не все записи в пакете сохранены в журнале, то делаем паузу и
				// затем будем повторять попытку
				//
				if (confirmed < pack_rows)
				{
					say_warn ("WAL write failed confirmed:%i != sent:%i", confirmed, pack_rows);
					fiber_sleep (0.05);
				}
			}
		}

		@try
		{
			//
			// Начинаем применение принятого и сохранённого в журнале пакета записей
			// к шардам
			//
			for (int j = 0; j < pack_rows; ++j)
			{
				//
				// Для корректной обработки ошибки запоминаем указатель на текущую
				// обрабатываемую запись в пакете
				//
				row = rows[j];

				//
				// Если это запись об изменении конфигурации шарда, то перенаправляем
				// её движку управления шардами
				//
				// FIXME: Может обработку всех записей делать через recovery, а уже
				//        он пусть разбирается, к чему их применять
				//
				if ((row->tag&TAG_MASK) == shard_alter)
					[recovery recover_row:row];
				//
				// Иначе отправляем запись непосредственно шарду
				//
				else
					[m_shard recover_row:row];
			}
		}
		@catch (Error* e)
		{
			//
			// Если по каким-то причинам мы не смогли привести внутреннее состояние
			// шарда в соответствие с загруженными с мастера записями, то дальнейшая
			// работа бессмыслена, мы не можем гарантировать достоверность результата
			//
			// Так что падаем с сообщением
			//
			panic ("Replication failure: %s at %s:%i remote row lsn:%"PRIi64 " scn:%"PRIi64,
					e->reason, e->file, e->line, row->lsn, row->scn);
			[e release];
		}

		//
		// FIXME: перенёс разблокировку до проверки наличия шарда
		//
		runlock (&recovery->snapshot_lock);

		//
		// Проверяем, что все данные пакета успешно обработаны шардом
		//
		// FIXME: здесь опять же вопрос с командами, которые обрабатываются
		//        не самим шардом!
		//
		assert (!m_shard || ([m_shard scn] == pack_max_scn));
	}

	fiber_gc ();

	//
	// Если в процессе обработки записей шард был удалён, то завершаем
	// обработку журнала
	//
	if (!m_shard)
		return 2;

	//
	// Обработка сообщения от мастера о финальной записи журнала
	//
	if (final_row)
	{
		[m_shard wal_final_row];
		return 1;
	}

	return 0;
}

-(void)
connect_loop
{
	ev_tstamp reconnect_delay = 0.1;
	ev_tstamp warning_said = 0;
	int wal_final_row = 0;

	//
	// Если ещё не был запущен загрузчик записей, то запускаем его
	//
	if (!m_puller)
		m_puller = [[XLogPuller alloc] init];

	//
	// Начинаем цикл загрузки и обработки данных
	//
	for (;;)
	{
		//
		// Ждём сообщения об установке валидной конфигурации
		//
		mbox_wait (&m_mbox);
		mbox_clear (&m_mbox);

		[self status:"connect" reason:NULL];
		do
		{
			//
			// Шард мог быть сброшен в период ожидания следующего цикла
			//
			if (!m_shard)
				goto done;

			//
			// Если установлен адрес мастера
			//
			if ([self feeder_addr_configured])
			{
				//
				// Перед каждым циклом соединения и обработки записей
				// переустанавливаем параметры соединения, они могли
				// измениться
				//
				[m_puller feeder_param:&m_feeder];

				//
				// Пытаемся соединиться с мастером
				//
				// При неуспешной попытке соединения
				//
				// FIXME: здесь может быть выброшено исключение с отсутствием
				//        данных от сервера?
				//
				if ([m_puller handshake:[m_shard handshake_scn]] <= 0)
				{
					//
					// Если это была первая попытка соединение с мастером, то посылаем
					// шарду сообщение о закрытии предыдущего журнала
					//
					if (!wal_final_row)
					{
						[m_shard wal_final_row];

						wal_final_row = 1;
					}

					//
					// Если в [shard wal_final_row] шард был удалён, то завершаем
					// цикл получения от него данных
					//
					if (!m_shard)
						goto done;

					//
					// Если слишком долго не удаётся соединиться с мастером, то сообщаем
					// об этом
					//
					if ((warning_said == 0.0) || (ev_now() > (warning_said + 300.0)))
					{
						[self status:"fail" reason:[m_puller error]];

						say_warn ("feeder handshake failed: %s", [m_puller error]);
						say_info ("will retry every %.2f second", reconnect_delay);

						warning_said = ev_now();
					}

					//
					// Увеличиваем задержку перед следующей попыткой соединения пока
					// она не достигнет одной минуты
					//
					if (reconnect_delay < 60)
						reconnect_delay *= 1.15;
				}
				else
				{
					//
					// Сбрасываем параметры обработки проблем соединенения в начальные
					// значения
					//
					warning_said = 0.0;
					reconnect_delay = 0.1;

					@try
					{
						[self status:"ok" reason:NULL];

						//
						// Запускаем цикл приёма и обработки данных
						//
						for (;;)
						{
							[self replicate_row_stream:m_puller];

							//
							// В процессе обработки данных шард может быть удалён
							//
							if (!m_shard)
								goto done;
						}
					}
					@catch (Error* e)
					{
						if ([self feeder_addr_configured])
							[self status:"fail" reason:e->reason];
						[e release];
					}
				}

				//
				// Закрываем соединение с мастером, всё равно его надо переустанавливать
				// каждый раз заново
				//
				[m_puller close];

				//
				// Чистим мусор
				//
				fiber_gc ();

				//
				// Встаём на задержку перед следующим соединением
				//
				fiber_sleep (reconnect_delay);
			}
		}
		while ([self feeder_addr_configured]);

		[self status:"unconfigured" reason:NULL];
	}

done:
	say_info ("close");
	[self free];
}

static void
hot_standby (va_list ap)
{
	XLogReplica* r = va_arg (ap, XLogReplica*);
	[r connect_loop];
}

-(void)
hot_standby:(struct feeder_param*)_feeder
{
	assert (recovery->writer != nil);

	[self set_feeder:_feeder];

	fiber_create ("remote_hot_standby", hot_standby, self);
}

-(void)
abort_and_free
{
	if (m_puller)
		[m_puller abort_recv];

	//
	// После установки shard в nil connect_loop() будет завершён и
	// данный объект будет удалён
	//
	m_shard = nil;
}
@end

register_source();
