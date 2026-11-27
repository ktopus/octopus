/**
 * @file
 * @brief Пул загрузчиков
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <net.h>
#include <util.h>

#include <iproto.h>
#include <log_io_slocker.h>
#include <log_io_recovery.h>
#include <log_io_rpool.h>

/**
 * @brief Таблица загрузчиков
 *
 * Используем таблицу под максимально возможное число инстансов. Загрузчики
 * с индексами 0 и cfg_hostname_id () не используются, хотя и присуствуют
 * в таблице. Оверхэд ради упрощения логики более чем приемлемый.
 */
static struct RPoolReader g_rpool[UINT8_MAX + 1] = {{nil, nil}};

/**
 * @brief Диспетчер записей по шардам с синхронизацией/распараллеливанием
 *        загрузки
 *
 * Данный рекавери не имеет состояния, поэтому может использоваться в одном
 * экземпляре для любого количества загрузчиков данных в шарды.
 */
@interface Recovery : Unknown<RecoverRow>
	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source;
	/** @}*/
@end

/**
 * @brief Для использования в recover_row определяем функцию, которая
 *        возвращает запись или NULL с учётом возможного прерывания нити
 *        или полной блокировки загрузки шардов в результате обработки
 *        записей
 */
static const struct row_v14*
rpool_return_if (const struct row_v14* _row, id<WLogReaderState> _source)
{
	if (fiber_is_cancelled (fiber))
		return NULL;

	if ([_source scount] == 0)
		return NULL;

	return _row;
}

@implementation Recovery
-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source;
{
	assert_row (_row);
	assert (_source);

	@try
	{
		//
		// Захватываем ссылку на источник записи, чтобы его не удалили,
		// пока он нужен в этой нити
		//
		[_source retain];

		//
		// Обработка не привязанных к шардам записей
		//
		 if (_row->shard_id == SHARD_ID_UNDEFINED)
		{
			switch (_row->tag)
			{
				//
				// Начальная запись снапшота
				//
				case snap_initial|TAG_TYPE_SNAP:
					//
					// Вся конвертация файлов предыдущих версий должна выполняться
					// в log_io_xlog и здесь мы должны получать уже только данные
					// 14-ой версии
					//
					assert ((_row->scn == 0) && (_row->ssn == 1));
					assert ((_row->len == sizeof (u8)) && (*(u8*)_row->data == 1));
					break;

				//
				// Финальная запись снапшота
				//
				case snap_final|TAG_TYPE_SNAP:
					assert ((_row->scn == 0) && (_row->ssn > 1));
					assert ((_row->len == sizeof (NO_DATA)) && (*(const u16*)_row->data) == NO_DATA);

					//
					// Рассылаем данный тэг для всех имеющихся и неотфильтрованных
					// шардов. Делаем это через shard locker для синхронизации и
					// распараллеливания
					//
					for (u16 i = 0; i < MAX_SHARDS; ++i)
					{
						if (rcvr_shard (i) && ([_source wstate]->scn[i] < UINT64_MAX))
						{
							//
							// Если синхронизатор прервал работу нити загрузки,
							// то завершаем её
							//
							if (!slocker_recover_row (i, _row, _source))
							{
								say_debug ("%s: shard:%"PRIu16" row:%s processing cancelled",
										   __func__, i, xlog_tag_to_a (_row->tag, NULL));
								return NULL;
							}
						}
					}
					break;

				//
				// Если завершён очередной этап загрузки, то отправляем команду
				// wlog_cut
				//
				case wlog_cut|TAG_TYPE_SYS:
					//
					// Рассылаем данный тэг для всех имеющихся и неотфильтрованных
					// шардов
					//
					for (u16 i = 0; i < MAX_SHARDS; ++i)
					{
						if (rcvr_shard (i) && ([_source wstate]->scn[i] < UINT64_MAX))
						{
							if (!slocker_recover_row (i, _row, _source))
							{
								say_debug ("%s: shard:%"PRIu16" row:%s processing cancelled",
										   __func__, i, xlog_tag_to_a (_row->tag, NULL));
								return NULL;
							}
						}
					}
					break;

				default:
					panic ("%s: unknown tag:%s", __func__, xlog_tag_to_a (_row->tag, NULL));
					break;
			}

			//
			// Возвращаем запись с проверкой остановки нити и отключения всех
			// шардов от загрузчика
			//
			return rpool_return_if (_row, _source);
		}

		//
		// Если получена запись для шарда, в который транслируются записи из
		// другого шарда
		//
		{
			u64 sfrom = iproto_shard_from (_row->shard_id, NULL);
			if (sfrom != _row->shard_id)
			{
				//
				// Текущее состояние загрузчика
				//
				const struct wlog_state* wstate = [_source wstate];

				//
				// Если обнаружено смешивание записей двух шардов
				//
				// Если смешения нет, то появление таких записей может быть и
				// нормальной ситуацией, когда инстанс загружается уже с новыми
				// данными, но без исключения соответствующего конфигурационного
				// параметра (для трансляции запросов)
				//
				if ((wstate->scn[_row->shard_id] > 0) && (wstate->scn[_row->shard_id] < UINT64_MAX) &&
					(wstate->scn[sfrom]          > 0) && (wstate->scn[sfrom]          < UINT64_MAX))
				{
					//
					// Если смешивание происходит при загрузке снапшота или для
					// команды создания шарда, то такую ситуацию блокируем безусловно,
					// иначе блокируем такую ситуацию, если это запрещено в конфигурации
					//
					// Смешивание записей возможно, если после трансляции данных
					// из одного шарда в другой инстанс успел поработать сохранив
					// данные уже для нового шарда, а затем что-то пошло не так
					// и он упал не успев сохранить снапшот (или забыли или был
					// сбой оборудования). В этом случае при повторной загрузке
					// со старого снапшота и на старых журналах с добавлением
					// новых записей мы и получим такую ситуацию
					//
					if (((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP) ||
						(_row->tag == (shard_create|TAG_TYPE_XLOG))  ||
						(cfg.disable_mixed_rows != 0))
					{
						panic ("%s: row:%"PRIu64" can't load xlogs with mixed rows of shards %"PRIu16" and %"PRIu16,
							   __func__, _row->lsn, _row->shard_id, iproto_shard_from (_row->shard_id, NULL));
					}

					say_warn ("%s: row:%"PRIu64" load xlogs with mixed rows of shards %"PRIu16" and %"PRIu16,
							  __func__, _row->lsn, _row->shard_id, iproto_shard_from (_row->shard_id, NULL));
				}
			}
		}

		//
		// Если задано, то транслируем идентификатор шарда
		//
		struct row_v14* row = (void*)_row;
		if (iproto_shard_to (_row->shard_id, NULL) != _row->shard_id)
		{
			row = row_dup (row, fiber->pool);
			row->shard_id = iproto_shard_to (_row->shard_id, NULL);
		}

		//
		// Шард, к которому будет применяться запись
		//
		id<Shard> shard = rcvr_shard (row->shard_id);

		//
		// Команда создания шарда в снапшоте или журнале
		//
		if ((row->tag == (shard_create|TAG_TYPE_SNAP)) || (row->tag == (shard_create|TAG_TYPE_XLOG)))
		{
			//
			// Возможно это повторная загрузка, так что шард сам должен понять,
			// что ему делать с этой записью. А вот если шарда нет, что нужно
			// создать для него заготовку
			//
			if (!shard)
			{
				//
				// Проверяем конфигурацию шарда из записи
				//
				struct ShardOp* sop = sop_validate (row->len, row->data, 0);
				if (!sop || (sop->peers_crc != 0))
				{
					if (row->tag == (shard_create|TAG_TYPE_SNAP))
						panic ("%s: snap:%"PRIu64" row:%"PRIu64" SHARD_CREATE has invalid sop:[%s]",
							   __func__, row->lsn, row->ssn, buf2hex (row->len, row->data, NULL));

					panic ("%s: row:%"PRIu64" SHARD_CREATE has invalid sop:[%s]", __func__,
						   row->lsn, buf2hex (row->len, row->data, NULL));
				}

				shard = rcvr_shard_create_stub (row->shard_id, sop->type);
			}
		}

		//
		// Обнаружен "хвост" от несуществующих на инстансе шардов. Такое возможно,
		// если сначала перетранслировали шард в новый, немного поработали так,
		// чтобы начали сохранятся данные для нового шарда, а потом без сохранения
		// снапшота отключили трансляцию и перезапустили инстанс
		//
		if (!shard)
		{
			//
			// В случае, если это запись снапшота, то такое сразу обрубаем
			//
			if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
				panic ("%s: found tail snap:%"PRIu64" row:%"PRIu64" '%s' for shard:%"PRIu16, __func__,
					   row->lsn, row->ssn, xlog_tag_to_a (row->tag, NULL), row->shard_id);

			//
			// Для записей журнала возможны варианты
			//
			if (cfg.disable_tail_rows != 0)
				panic ("%s: found tail row:%"PRIu64" '%s' for shard:%"PRIu16, __func__,
					   row->lsn, xlog_tag_to_a (row->tag, NULL), row->shard_id);

			say_warn ("%s: skip tail row:%"PRIu64" '%s' for shard:%"PRIu16, __func__,
					  row->lsn, xlog_tag_to_a (row->tag, NULL), row->shard_id);
			return rpool_return_if (row, _source);
		}

		//
		// Передаём шарду запись для обработки через синхронизатор/параллелизатор
		//
		if (!slocker_recover_row (row->shard_id, row, _source))
		{
			say_debug ("%s: shard:%"PRIu16" row:%s processing cancelled", __func__,
					   row->shard_id, xlog_tag_to_a (_row->tag, NULL));
			return NULL;
		}

		return rpool_return_if (row, _source);
	}
	@finally
	{
		[_source release];
	}
}
@end

/**
 * @brief Остановить загрузку
 */
void
rpool_stop (struct RPoolReader* _r)
{
	assert (_r);

	if (_r->hot_standby)
	{
		if (!fiber_is_cancelled (_r->hot_standby))
			fiber_cancel (_r->hot_standby);
	}

	//
	// Данная функция может вызываться непосредственно из нити
	// загрузки, в этом случае она вернётся до того, как будет
	// сброшена переменная, но в этом случае для нити должен
	// быть установлен флаг FIBER_IS_CANCELLED
	//
	assert (!_r->hot_standby || fiber_is_cancelled (_r->hot_standby));
}

void
rpool_free (struct RPoolReader* _r)
{
	assert (_r);

	rpool_stop (_r);
	if (_r->reader)
		[_r->reader release];
	_r->reader = nil;
	_r->hot_standby = nil;
}

/**
 * @brief Время ожидания при отсутствии активности соединения
 */
#define RPOOL_TIMEOUT (cfg.nop_hb_treshold + 2*cfg.nop_hb_delay)

void
rpool_hot_standby (va_list _ap)
{
	struct RPoolReader* r = va_arg (_ap, struct RPoolReader*);
	assert (r && r->reader && !r->hot_standby);

	//
	// Время между попытками повторить загрузку данных при переходе
	// загрузчика в состояние RETRY_LATER
	//
	ev_tstamp retry_later_delay = 1.0;

	//
	// Захватываем ссылку на загрузчик, чтобы гарантировать, что он
	// не будет удалён пока данный fiber не завершится
	//
	// Здесь нельзя пользоваться r->reader, так как он может быть
	// сброшен в NULL в процессе обработки записей
	//
	id<WLogReader> reader = [r->reader retain];

	//
	// Определяем откуда берёт данные загрузчик для более внятных сообщений
	// в лог
	//
	char peer[/*22*/sizeof ("xxx.xxx.xxx.xxx:yyyyy")]; /* strlen(xxx.xxx.xxx.xxx:yyyyy) + 1 */
	if ([reader source] == SHARD_ROW_LOCAL)
		strcpy (peer, "local");
	else
		strcpy (peer, sintoa ([(WLogReaderRemote*)reader peer], NULL));

	//
	// Начинаем работу нити загрузки
	//
	r->hot_standby = fiber;

	//
	// Сразу отдаём управление. Здесь нас могут сразу же прервать и тогда
	// ничего грузиться по факту не будет. Это очень важно при начальной
	// загрузке, чтобы упростить логику rcvr_run. В остальных случаях
	// такой приём позволяет максимально быстро завершиться запускающей
	// функции
	//
	if (fiber_idle () == 0)
	{
		say_debug ("%s: loading from [%s] start (state:%"PRIu16")", __func__,
				   peer, [reader state]);

		//
		// Повторно запускаем цикл загрузки данных, пока fiber не будет
		// остановлен и есть что загружать
		//
		while (!fiber_is_cancelled (fiber) && ([reader scount] > 0))
		{
			//
			// Запускаем очередную загрузку данных. При этом должны автоматически
			// обрабатываться все переустановления связи или перенастройка фидера
			//
			// Нештатные причины остановки загрузки обрабатываем в порядке,
			// обратном важности проблемы
			//
			if (![reader load:rpool_recovery () timeout:RPOOL_TIMEOUT])
			{
				u8 state = [reader state];

				//
				// Если загрузчик остановил загрузку по ошибке, то паникуем.
				// Это какая-то системная невосстановимая ошибка. Во всех
				// случаях проблем со связью загрузчик будет устанавливать
				// RETRY_LATER и закрывать соединение
				//
				if (state&WLOG_READER_STATE_FAIL)
					panic ("%s: loading from [%s] FAIL", __func__, peer);

				//
				// Вторым проверяем состояние прерывания, так как остальные
				// проверки зацикливают работу загрузчика
				//
				if (state&WLOG_READER_STATE_ABORT)
				{
					say_info ("%s: loading from [%s] CANCELLED", __func__, peer);
					break;
				}

				//
				// Состояние RETRY_LATER говорит о том, что у загрузчика возникли
				// временные проблемы и надо попробовать повторить загрузку. Для
				// того, чтобы дать время на решение проблем повторное соединение
				// делаем с задержкой, которая постепенно увеличивается до
				// максимального значения в одну минуту если проблема не решается
				//
				if (state&WLOG_READER_STATE_RETRY_LATER)
				{
					//
					// Увеличиваем таймаут ожидания при повторном получении RETRY_LATER
					//
					if (retry_later_delay < 60.0)
						retry_later_delay *= 1.15;

					//
					// Ждём заданное время. При явном прерывании ожидания завершаем
					// загрузку данных
					//
					say_warn ("%s: loading from [%s] RETRY_LATER after %0.3f seconds",
							  __func__, peer, retry_later_delay);
					if (fiber_sleep (retry_later_delay) != 0)
					{
						say_info ("%s: loading from [%s] RETRY_LATER delay cancelled",
								  __func__, peer);
						break;
					}
					continue;
				}

				//
				// При таймауте выдаём предупреждение и начинаем загрузку с лидера
				// заново. Таймаут может вылететь при временной недоступности лидера
				// на фолловере (например при сбое сети)
				//
				if (state&WLOG_READER_STATE_TIMEOUT)
				{
					say_warn ("%s: loading from [%s] TIMEOUT (%0.3f seconds)",
							  __func__, peer, RPOOL_TIMEOUT);
					continue;
				}

				//
				// Инстанс может периодически присылать nop|TAG_SYS для поддержки
				// связи однако не присылать никаких реальных данных из-за наложенных
				// фильтров. Ситуация полностью нормальная, продолжаем загрузку
				//
				if (state&WLOG_READER_STATE_NDTIMEOUT)
				{
					say_info ("%s: loading from [%s] NDTIMEOUT (%0.3f seconds)",
							  __func__, peer, RPOOL_TIMEOUT);
					continue;
				}

				assert ("must be not reached" && false);
			}

			//
			// Получили данные, восстанавливаем время между попытками загрузки
			// данных на RETRY_LATER
			//
			retry_later_delay = 1.0;

			//
			// Закончился очередной блок данных, сообщаем об этом всем, кто
			// к нам всё ещё подключён
			//
			// Здесь может быть вызван останов данной нити, если шард удалит
			// себя из загрузки, например при переходе в RAFT режим. Поскольку
			// останов будет вызван из той же нити, то просто будет проставлен
			// флаг. Мы уйдём на цикл и обнаружив, что fiber остановлен даже
			// ничего не загружая выйдем из цикла на завершение
			//
			[rpool_recovery () recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
														0, NULL, fiber->pool) source:reader];
		}

		say_info ("%s: loading from [%s] done (state:%"PRIu16")", __func__,
				  peer, [reader state]);
	}

	//
	// Если слот загрузчика всё ещё связан с данным fiber
	//
	if (r->hot_standby == fiber)
	{
		//
		// Отмечаем остановку fiber загрузки данных
		//
		r->hot_standby = nil;

		//
		// Если слот загрузчика всё ещё связан с нашим загрузчиком и
		// если с данного инстанса больше ничего не грузится, то очищаем
		// соответствующий слот загрузчика
		//
		if ((r->reader == reader) && ([reader scount] == 0))
		{
			//
			// Очищаем слот, если он находится в пределах массива g_rpool. В
			// следующий раз загрузка начнётся с "чистого листа"
			//
			// Проверка обязательна, так как данная функция универсальная
			// и запускается как для загрузчиков в списке слотов данного
			// модуля, так и для слотов вне данного модуля (например в
			// log_io_recovery.m). В этих случаях эти модули управляют
			// загрузчиками сами
			//
			if ((r >= g_rpool) && (r < &g_rpool[nelem (g_rpool)]))
				rpool_free (r);
		}
	}

	[reader release];
}

void
rpool_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new _unused_)
{
	//
	// Останавливаем все загрузки
	//
	// По другому сделать не получается, так как в новой конфигурации могут
	// быть изменены не только имена, но и адреса и реализовывать здесь
	// логику переноса/закрытия загрузчиков сложно. Операции перезагрузки
	// конфигурации это не штатный режим работы и проще всё остановить, а
	// потом то что нужно перезапустить заново при перезапуске шардов
	// после успешного обновления конфигурации
	//
	for (u16 i = 1; i < nelem (g_rpool); ++i)
		rpool_free (&g_rpool[i]);
}

u8
rpool_load_from (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	for (u16 i = 1; i < nelem (g_rpool); ++i)
	{
		struct RPoolReader* r = &g_rpool[i];
		if (r->reader)
		{
			if ([r->reader wstate]->scn[_sid] < UINT64_MAX)
				return (u8)i;
		}
	}

	return 0;
}

id<RecoverRow>
rpool_recovery ()
{
	static Recovery* g_rpool_recovery = nil;
	if (!g_rpool_recovery)
		g_rpool_recovery = [[Recovery alloc] init];
	return g_rpool_recovery;
}

bool
rpool_set (u16 _sid, u8 _peer, u64 _scn)
{
	assert (_sid < MAX_SHARDS);
	assert (_peer != cfg_hostname_id ());
	assert ((_peer == 0) || cfg_peer_name (_peer));

	//
	// Ищем загрузчик, который грузит заданный шард
	//
	u8 peer = rpool_load_from (_sid);

	//
	// Если загрузка выполнялась и задана загрузка с другого инстанса,
	// то нужно остановить загрузку. Если загрузка выполнялась и задана
	// её остановка (_scn == UINT64_MAX), то это нужно сделать в любом
	// случае
	//
	if ((peer != 0) && ((peer != _peer) || (_scn == UINT64_MAX)))
	{
		say_info ("%s: disconnect shard:%"PRIu16" from %s", __func__,
				   _sid, cfg_peer_name (peer));

		struct RPoolReader* r = &g_rpool[peer];

		//
		// В set: scn: загрузчик может передать управление на handshake,
		// поэтому захватываем ссылку
		//
		id<WLogReader> reader = r->reader;
		[reader retain];

		//
		// Выключаем загрузку для данного шарда с данного инстанса
		//
		[reader set:_sid scn:UINT64_MAX];

		//
		// Если слот всё ещё связан с данным загрузчиком и если с
		// данного инстанса больше ничего не грузится, то выключаем
		// загрузку и удаляем загрузчик
		//
		if ((r->reader == reader) && ([reader scount] == 0))
			rpool_free (r);
		[reader release];
	}

	//
	// Если загрузка шарда была остановлена или не выполнялась и задана
	// загрузка с другого инстанса (кроме 0), то нужно запустить загрузку
	//
	if ((_peer != 0) && (_peer != peer) && (_scn < UINT64_MAX))
	{
		say_info ("%s: connect shard:%"PRIu16" to %s", __func__,
				   _sid, cfg_peer_name (_peer));

		struct RPoolReader* r = &g_rpool[_peer];

		//
		// Если загрузчика ещё нет, то создаём его. Здесь загрузчик мог
		// остаться от предыдущей загрузки с закрытым соединением и с
		// полностью зафильтрованным списком шардов при переносе шарда
		// с одного инстанса на другой в процессе обработки записей
		//
		if (!r->reader)
		{
			//
			// Параметры соединения с feeder'ом инстанса
			//
			const struct sockaddr_in* feeder = peer_addr (cfg_peer_name (_peer), PORT_FEEDER);
			if (!feeder)
			{
				say_error ("%s: shard:%"PRIu16" can't resolve peer with id %"PRIu8" and name '%s'",
						   __func__, _sid, _peer, cfg_peer_name (_peer));
				return false;
			}

			//
			// Создаём загрузчик данных с заданного инстанса
			//
			r->reader = [[WLogReaderRemote alloc] init_with_peer:feeder ver:3];

			//
			// Изначально задаём фильтр по всем шардам без задания lsn
			//
			struct wlog_state* wstate = palloc (fiber->pool, sizeof (*wstate));
			memset (wstate->scn, UINT8_MAX, sizeof (wstate->scn));
			wstate->lsn = 0;
			[r->reader restart_with_wstate:wstate];
		}

		//
		// Здесь загрузчик в любом случае есть, просто передаём ему новый scn
		//
		[r->reader set:_sid scn:_scn];

		//
		// Если fiber загрузки ещё не запущен, то запускаем его
		//
		if (!r->hot_standby)
		{
			if (!fiber_create ("rpool/hot_standby", rpool_hot_standby, r))
				panic ("%s: can't start hot standby of %"PRIu8" reader", __func__, _peer);
		}
	}

#ifndef NDEBUG
	//
	// Проверяем, что заданный шард грузится не более чем с одного инстанса
	//
	{
		u8 scount = 0;
		for (u16 i = 1; i < nelem (g_rpool); ++i)
		{
			struct RPoolReader* r = &g_rpool[i];
			if (r->reader)
			{
				if ([r->reader wstate]->scn[_sid] < UINT64_MAX)
					++scount;
			}
		}

		assert (((_scn == UINT64_MAX) && (scount == 0)) ||
				((_scn != UINT64_MAX) && (scount == 1)));
	}

	//
	// Проверяем что для активных загрузчиков запущен fiber загрузки, а для
	// неактивных --- остановлен
	//
	for (u16 i = 1; i < nelem (g_rpool); ++i)
	{
		struct RPoolReader* r = &g_rpool[i];
		assert (((!r->reader || ([r->reader scount] == 0)) &&
					(!r->hot_standby || fiber_is_cancelled (r->hot_standby))) ||
				(r->reader && ([r->reader scount] > 0) &&
					r->hot_standby && !fiber_is_cancelled (r->hot_standby)));
	}
#endif

	return true;
}

register_source ()
