/**
 * @file
 * @brief Пул загрузчиков
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <log_io_slocker.h>
#include <log_io_recovery.h>
#include <log_io_rpool.h>

/**
 * @brief Таблица загрузчиков
 *
 * Используем таблицу под максимально возможное число ридеров. Загрузчики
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
	if (fiber_is_done (fiber))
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
		// пока он нам нужен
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
					// Вся конвертация файлов предыдущих версий должна выполняться в
					// log_io_xlog и здесь мы должны получать только корректные данные
					// уже 14-ой версии
					//
					assert ((_row->scn == 0) && (_row->ssn == 1));
					assert ((_row->len == sizeof (u8)) && (*(u8*)_row->data == 1));
					break;

				//
				// Финальная запись снапшота
				//
				case snap_final|TAG_TYPE_SNAP:
					//
					// Вся конвертация файлов предыдущих версий должна выполняться в
					// log_io_xlog и здесь мы должны получать только корректные данные
					//
					assert (_row->scn == 0);
					assert ((_row->len == sizeof (NO_DATA)) && (*(const u16*)_row->data) == NO_DATA);

					//
					// Рассылаем данный тэг для всех имеющихся и неотфильтрованных
					// шардов. Они обязаны его обработать. Делаем это через shard
					// locker, чтобы была корректно учтена параллелизация обработки
					// записей шардами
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
					// шардов. Они обязаны его обработать. Делаем это через shard
					// locker, чтобы была корректно учтена параллелизация обработки
					// записей шардами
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

				default:
					panic ("%s: unknown tag:%s", __func__, xlog_tag_to_a (_row->tag, NULL));
					break;
			}

			//
			// Если в результате обработки записи все шарды были
			// отфильтрованы из загрузчика, то прерываем его работу
			//
			return rpool_return_if (_row, _source);
		}

		//
		// Проверяем, не получили ли мы запись для шарда, который на самом деле
		// должен был быть транслирован из другого. Такое возможно, если мы
		// транслировали данные из одного шарда в другой и даже успели поработать
		// сохранив данные уже для нового шарда, а затем что-то пошло не так и
		// мы упали не успев сохранить снапшот (по каким-либо причинам или забыли
		// или был сбой оборудования). В этом случае при загрузке со старого
		// снапшота и на старых журналах с добавлением новых записей мы и получим
		// такую ситуацию
		//
		// Если же админы сделали странное --- например загрузились с трансляцией,
		// поработали. Затем отменили трансляцию и загрузились со старых данных.
		// Поработали. А затем опять включили трансляцию и захотели стартануть
		// (и всё это без сохранения снапшотов). То скорее всего такой шард придёт
		// в невалидное состояние и запуск программы будет заблокирован, ну или
		// шард придётся удалять установкой флага disable_purge_invalid в 0
		//
		if (rcvr_shard_from (_row->shard_id) != _row->shard_id)
		{
			//
			// Если это запись о создании шарда, то это ошибка в конфигурации, так
			// как если создать шард с данным идентификатором, то загрузить в него
			// данные из правильного шарда не получится, так как там тоже будет
			// команда создания шарда
			//
			if (_row->tag == (shard_create|TAG_TYPE_SNAP))
				panic ("%s: snap:%"PRIu64" row:%"PRIu64" SHARD_CREATE for shard:%"PRIu16" instead shard:%"PRIu16,
					   __func__, _row->lsn, _row->ssn, _row->shard_id, rcvr_shard_from (_row->shard_id));
			if (_row->tag == (shard_create|TAG_TYPE_XLOG))
				panic ("%s: row:%"PRIu64" SHARD_CREATE for shard:%"PRIu16" instead shard:%"PRIu16,
					   __func__, _row->lsn, _row->shard_id, rcvr_shard_from (_row->shard_id));

			//
			// Для записей снапшота аналогичная ситуация --- с наким журналом не
			// стартануть, тем более что ранее должна была быть команда создания
			// шарда из снапшота и мы должны были паниковать раньше. Но на случай
			// очень странных файлов снапшота всё же такую ситуацию проверяем и
			// паникуем
			//
			if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
				panic ("%s: snap:%"PRIu64" row:%"PRIu64" for shard:%"PRIu16" instead shard:%"PRIu16,
					   __func__, _row->lsn, _row->ssn, _row->shard_id, rcvr_shard_from (_row->shard_id));

			//
			// Иначе мы обнаружили смешивание обычных записей шардов из журнала.
			// Разрешаем такое только если админы понимают, что делают и установили
			// соответствующий флаг
			//
			if (cfg.disable_mixed_rows != 0)
				panic ("%s: row:%"PRIu64" can't load xlogs with mixed rows of shards %"PRIu16" and %"PRIu16,
					   __func__, _row->lsn, _row->shard_id, rcvr_shard_from (_row->shard_id));

			say_warn ("%s: row:%"PRIu64" load xlogs with mixed rows of shards %"PRIu16" and %"PRIu16,
					  __func__, _row->lsn, _row->shard_id, rcvr_shard_from (_row->shard_id));
		}

		//
		// Если задано, то транслируем идентификатор шарда
		//
		struct row_v14* row = (void*)_row;
		if (rcvr_shard_to (_row->shard_id) != _row->shard_id)
		{
			row = row_dup (row, fiber->pool);
			row->shard_id = rcvr_shard_to (_row->shard_id);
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
			// Шарда здесь быть не может или он должен находиться в неопределённом
			// состоянии
			//
			if (shard && ([shard scn] > 0))
			{
				if (row->tag == (shard_create|TAG_TYPE_SNAP))
					panic ("%s: snap:%"PRIu64" row:%"PRIu64" SHARD_CREATE but shard:%"PRIu16
						   " allready exists with scn:%"PRIu64, __func__, row->lsn, row->ssn,
						   row->shard_id, [shard scn]);

				panic ("%s: row:%"PRIu64" SHARD_CREATE but shard:%"PRIu16" allready exists "
					   "with scn:%"PRIu64, __func__, row->lsn, row->shard_id, [shard scn]);
			}

			//
			// Проверяем конфигурацию шарда из записи
			//
			struct ShardOp* sop = sop_validate (row->len, row->data);
			if (!sop || (sop->peers_crc != 0))
			{
				if (row->tag == (shard_create|TAG_TYPE_SNAP))
					panic ("%s: snap:%"PRIu64" row:%"PRIu64" SHARD_CREATE has invalid sop:[%s]",
						   __func__, row->lsn, row->ssn, buf_to_hex (row->len, row->data, NULL));

				panic ("%s: row:%"PRIu64" SHARD_CREATE has invalid sop:[%s]", __func__,
					   row->lsn, buf_to_hex (row->len, row->data, NULL));
			}

			//
			// Создаём заготовку шарда с заданным идентификатором. Она будет
			// настроена при обработке записи shard_create
			//
			if (!shard)
				shard = rcvr_shard_create_stub (row->shard_id, sop->type);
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
		assert (!fiber_is_done (_r->hot_standby));
		fiber_cancel (_r->hot_standby);
	}

	//
	// Данная функция может вызываться непосредственно из нити
	// загрузки, в этом случае она вернётся до того, как будет
	// сброшена переменная, но в этом случае для нити должен
	// быть установлен флаг FIBER_IS_CANCELLED
	//
	assert (!_r->hot_standby || fiber_is_done (_r->hot_standby));
}

void
rpool_free (struct RPoolReader* _r)
{
	assert (_r);

	rpool_stop (_r);
	if (_r->reader)
		[_r->reader release];
	_r->reader = nil;
}

/**
 * @brief Начальное значение задержки при таймауте соединения
 */
#define RPOOL_RETRY_LATER_DELAY_INITIALIZER(_init) (_init)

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
	ev_tstamp retry_later_delay = RPOOL_RETRY_LATER_DELAY_INITIALIZER (1.0);

	//
	// Захватываем ссылку на загрузчик, чтобы гарантировать, что он
	// не будет удалён пока данная нить не завершится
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
		strcpy (peer, sintoa ([(WLogReaderRemote*)reader peer]));

	//
	// Начинаем работу нити загрузки
	//
	r->hot_standby = fiber;

	//
	// Однократно отдаём управление, чтобы как можно больше нитей успело
	// отработать и что-то успеть сделать или добавить
	//
	if (fiber_idle () == 0)
	{
		say_debug ("%s: loading from [%s] start (state:%"PRIu16")", __func__,
				   peer, [reader state]);

		//
		// Повторно запускаем цикл загрузки данных, пока нить не будет
		// остановлена и есть что загружать
		//
		while (!fiber_is_done (fiber) && ([reader scount] > 0))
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
					say_debug ("%s: loading from [%s] CANCELLED", __func__, peer);
					break;
				}

				//
				// Состояние RETRY_LATER говорит о том, что у загрузчика возникли
				// врЕменные проблемы и надо попробовать повторить загрузку. Для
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
			// Получила данные, восстанавливаем время между попытками загрузки
			// данных на RETRY_LATER
			//
			retry_later_delay = RPOOL_RETRY_LATER_DELAY_INITIALIZER (1.0);

			//
			// Закончился очередной блок данных, сообщаем об этом всем, кто
			// к нам всё ещё подключён
			//
			// Здесь может быть вызван останов данной нити, если шард удалит
			// себя из загрузки, например при переходе в RAFT режим. Поскольку
			// останов будет вызван из той же нити, то просто будет проставлен
			// флаг. Мы уйдём на цикл и обнаружив, что нить остановлена даже
			// ничего не загружая выйдем из цикла на завершение
			//
			[rpool_recovery () recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
														0, NULL, fiber->pool) source:reader];
		}

		say_debug ("%s: loading from [%s] done (state:%"PRIu16")", __func__,
				   peer, [reader state]);
	}

	assert (r->hot_standby == fiber);
	r->hot_standby = nil;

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
			if ([r->reader wstate]->scn[_sid] < UINT8_MAX)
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
	// то нужно остановить загрузку
	//
	// При _peer == 0 и _peer == 0 проверка здесь даст false и остановка
	// загрузки будет пропущена. В случае peer == _peer проверка здесь
	// даст false и остановка загрузки будет пропущена
	//
	if ((peer != 0) && ((peer != _peer) || (_scn == UINT64_MAX)))
	{
		say_debug ("%s: disconnect shard:%"PRIu16" from %s", __func__,
				   _sid, cfg_peer_name (peer));

		struct RPoolReader* r = &g_rpool[peer];

		//
		// Выключаем загрузку для данного шарда с данного инстанса
		//
		[r->reader set:_sid scn:UINT64_MAX];

		//
		// Если с данного инстанса больше ничего не грузится, то
		// выключаем загрузчик
		//
		if ([r->reader scount] == 0)
			rpool_free (r);
	}

	//
	// Если загрузка шарда была остановлена или не выполнялась и задана
	// загрузка с другого инстанса (кроме 0), то нужно запустить загрузку
	//
	// При _peer == 0 и _peer == 0 проверка здесь даст false и запуск
	// загрузки будет пропущен. В случае peer == _peer проверка здесь
	// даст false и запуск загрузки будет пропущен
	//
	// В итоге при _peer == peer ни остановки загрузки ни её запуска не
	// будет и загрузка продолжится как и раньше, а в случае peer == 0
	// загрузка будет только остановлена и далее не продолжится
	//
	if ((_peer != 0) && (_peer != peer) && (_scn < UINT64_MAX))
	{
		say_debug ("%s: connect shard:%"PRIu16" to %s", __func__,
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
		// Если нить загрузки ещё не запущена, то запускаем её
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
				if ([r->reader wstate]->scn[_sid] < UINT8_MAX)
					++scount;
			}
		}

		assert (scount <= 1);
	}

	//
	// Проверяем что для активных загрузчиков запущена нить загрузки, а для
	// неактивных --- остановлена
	//
	for (u16 i = 1; i < nelem (g_rpool); ++i)
	{
		struct RPoolReader* r = &g_rpool[i];
		assert (((!r->reader || ([r->reader scount] == 0)) &&
					(!r->hot_standby || fiber_is_done (r->hot_standby))) ||
				(r->reader && ([r->reader scount] > 0) &&
					r->hot_standby && !fiber_is_done (r->hot_standby)));
	}
#endif

	return true;
}

register_source ()
