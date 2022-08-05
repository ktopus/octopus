/*
 * FIXME: данный файл будет удалён, пока используется для референса
 */
#include <assert.h>

#import <objc.h>
#import <util.h>
#import <fiber.h>
#import <say.h>

#import <log_io.h>
#import <log_io_wlog.h>
#import <log_io_reader.h>
#import <log_io_remote.h>
#import <log_io_recovery.h>

@implementation XLogRemoteReader
-(id)
init_recovery:(id<RecoveryRow>)_recovery
{
	[super init];

	m_recovr = _recovery;

	return self;
}

-(int)
recover_row_stream:(id<WLogPullerAsync>)_puller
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
	int has_prepare = [(id)m_recovr respondsTo:@selector(prepare_remote_row:offt:)];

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
			if ((row->tag&TAG_MASK) == wlog_cut)
			{
				//
				// Если поддерживается метод обработки завершения загрузки журнала,
				// то вызываем его
				//
				// FIXME: непортируемая на C++ реализация. Необходимо переделать на
				//        интерфейс
				//
				if ([(id)m_recovr respondsTo:@selector (wal_final_row)])
					[(id)m_recovr wal_final_row];

				//
				// Возвращаем количество загруженных записей
				//
				return count;
			}

			//
			// Если поддерживается предварительная фильтрация записей
			//
			if (has_prepare && [(id)m_recovr prepare_remote_row:row offt:0] != 1)
				continue;

			//
			// Запускаем обработку записи
			//
			[m_recovr recover_row:row];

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

	WLogPuller* puller = nil;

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
	m_recovr = _shard;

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
	if (!m_recovr)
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

	[m_recovr status_update:"hot_standby/%s/%s%s%s", sintoa (&m_feeder.addr), _status, _reason ? ":" : "", _reason ? _reason: ""];

	if (strcmp ([m_recovr status], "fail") == 0)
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
replicate_row_stream:(id<WLogPullerAsync>)_puller
{
	/* TODO: use designated palloc_pool */

	//
	// Проверяем работоспособность локального журнала. Если он не работает,
	// то нас не должны вызывать
	//
	assert (rcvr_wlog () && ([rcvr_wlog () lsn] > 0));

	//
	// Временная переменная под разные нужды
	//
	struct row_v12* row = NULL;

	//
	// Массив для накопления пакета записей от мастера
	//
	struct row_v12* rows[WLOG_PACK_MAX];
	//
	// Число записей в пакете
	//
	int row_count = 0;

	//
	// Устанавливаем отсечку для освобождения памяти после завершения работы
	// процедуры
	//
	palloc_register_cut_point (fiber->pool);

	//
	// При получении данных с предыдущей версии octopus его feeder не будет отправлять
	// нам сообщение с тэгом wal_final о том, что завершилась отдача локальных журналов.
	// Поэтому перед началом приёма записей сами отправляем соответствующее сообщение
	// шарду, чтобы он зафиксировал своё состояние
	//
	if ([_puller version] == 11)
		[m_recovr recover_row:control_row (0, wlog_cut|TAG_SYS, 0, NULL, fiber->pool)];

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
		// Фидер нам прислал сообщение о завершении его локальных журналов
		//
		if (row->tag == wlog_cut|TAG_SYS)
			break;

		//
		// Запускаем предобработку каждой записи, часть записей с мастера здесь
		// может быть пропущена, поскольку не имеют применения на репликах или
		// модифицирована. Это определяется реализацией шарда
		//
		if ((row = [m_recovr prepare_row:row]) == 0)
			continue;

		//
		// Запоминаем запись в пакете
		//
		rows[row_count++] = row;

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
		if (row_count == WLOG_PACK_MAX)
			break;
	}

	//
	// Скидываем записи в локальный журнал и применяем их к шарду
	//
	@try
	{
		//
		// Пока не все записи в принятом пакете скинуты в журнал
		//
		for (int confirmed = 0; confirmed < pack_rows;)
		{
			//
			// Открываем новый пакет для сохранения записей
			//
			struct wlog_pack pack;
			[rcvr_wlog () pack_prepare:&pack];

			//
			// Заполняем пакет ещё не сохранёнными записями
			//
			for (int i = confirmed; i < pack_rows; ++i)
				[rcvr_wlog () pack_append:&pack row:rows[i]];

			//
			// Запрашиваем сохранение пакета в журнале
			//
			// Здесь нам могут вернуть NULL, если мы были принудительно прерваны
			// по resume (..., NULL). В этом случае просто выходим, так как считаем,
			// что запрошено прерывание загрузки журнала
			//
			const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];
			if (!reply)
			{
				say_debug ("%s: fiber cancelled", __func__);
				return -1;
			}

			//
			// Передаём в m_recovr все зафиксированные в локальном журнале записи
			// из полученного пакета
			//
			for (int i = confirmed; i < (confirmed + reply->row_count); ++i)
				[m_recovr recover_row:(row = rows[i])];

			//
			// Запоминаем число подтверждённых записей
			//
			confirmed += reply->row_count;

			//
			// Если не все записи в пакете сохранены в журнале, то делаем паузу в
			// одну секунду и затем будем повторять попытки пока нас не прервут или
			// записи не сохранятся
			//
			if (confirmed < row_count)
			{
				say_warn ("WLOG write failed confirmed:%i != sent:%i", confirmed, pack_rows);
				fiber_sleep (1);
			}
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
	@finally
	{
		//
		// При любом завершении блока @try очищаем распределённую память
		//
		palloc_cutoff (fiber->pool);
	}

	//
	// Выходим с успешным результатом
	//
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
		m_puller = [[WLogPuller alloc] init];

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
			if (!m_recovr)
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
				if ([m_puller handshake:[m_recovr handshake_scn]] <= 0)
				{
					//
					// Если это была первая попытка соединение с мастером, то посылаем
					// шарду сообщение о закрытии предыдущего журнала
					//
					if (!wal_final_row)
					{
						[m_recovr wal_final_row];

						wal_final_row = 1;
					}

					//
					// Если в [shard wal_final_row] шард был удалён, то завершаем
					// цикл получения от него данных
					//
					if (!m_recovr)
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
	assert ([recovery_get () writer]);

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
	m_recovr = nil;
}
@end

register_source();
