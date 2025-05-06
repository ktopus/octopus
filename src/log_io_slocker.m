/**
 * @file
 * @brief Синхронизатор/параллелизатор загрузки данных в шарды
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <say.h>
#include <log_io_wlog.h>
#include <log_io_recovery.h>

#include "log_io_slocker.h"

/**
 * @brief Общее число запущенных исполнителей
 *
 * Здесь учитываются все исполнители --- и свободные и в работе. Это позволяет
 * контролировать число запущенных исполнителей.
 */
static int g_slocker_workers_count = 0;

/**
 * @brief Cписок свободных исполнителей (LIFO)
 *
 * Список глобальный, так как общее число исполнителей для всех синхронизаторов
 * должно быть контролируемым и не должно превышать относительно небольшое
 * заданное число иначе могут возникнуть проблемы с ресурсами.
 *
 * То, что исполнители всегда добавляют себя в начало списка свободных
 * гарантирует, что их всегда будет минимально необходимое количество,
 * так как неиспользуемые исполнители будут вытесняться в конец списка
 * и завершаться по таймауту.
 */
static WorkerList g_slocker_workers = SLIST_HEAD_INITIALIZER (g_slocker_workers);

/**
 * @brief Синхронизатор исполнителей и нитей загрузки записей
 */
static cond g_slocker_sync = COND_INITIALIZER (g_slocker_sync);

/**
 * @brief Параметры вызова обработчика
 */
struct SLWArgs
{
	/**
	 * @brief Шард, которому будет отправлена запись для обработки
	 *
	 * Обрабатываемая запись не обязательно имеет row->shard_id < MAX_SHARDS,
	 * поэтому передаём идентификатор шарда отдельно.
	 */
	u16 sid;

	/**
	 * @brief Запись для обработки
	 *
	 * Запись для обработки изначально размещена в пуле, который не принадлежит
	 * обработчику. Поэтому он обязан гарантировать тем или иным образом, что
	 * запись будет валидна в течении всего цикла обработки.
	 */
	const struct row_v14* row;

	/**
	 * @brief Источник записи
	 */
	id<WLogReaderState> source;
};

/**
 * @brief Обработчик записи шарда
 *
 * В любом случае возвращаем запись как обработанную, так как прерывать
 * или нет дальнейшую загрузку записей решает нить загрузки.
 */
static void
slocker_process_row (u16 _sid, const struct row_v14* _row, id<WLogReaderState> _source)
{
	assert (_sid < MAX_SHARDS);
	assert (_row);
	assert (_source);
	assert (rcvr_shard (_sid));

	//
	// А вот быть отфильтрованным он может например при загрузке множества
	// записей в параллель и переходе в невалидное состояние при обработке
	// одной из них
	//
	if ([_source wstate]->scn[_sid] == UINT64_MAX)
	{
		say_info ("%s: shard:%"PRIu16" is filtered out, don't process row:%s",
				  __func__, _sid, xlog_tag_to_a (_row->tag, NULL));
		return;
	}

	//
	// Обработчик записи сообщил, что дальнейшая отправка записей данному
	// шарду не имеет смысла. Фильтруем данный шард из источника
	//
	if (![rcvr_shard (_sid) recover_row:_row source:_source])
	{
		say_error ("%s: shard:%"PRIu16" row:%s processing error", __func__,
				   _sid, xlog_tag_to_a (_row->tag, NULL));
		[_source set:_sid scn:UINT64_MAX];
	}
}

/**
 * @brief Обработчик записей шарда
 */
static void
slocker_worker (va_list _ap _unused_)
{
	//
	// Исполнитель присоединяется к глобальному списку исполнителей
	//
	assert (g_slocker_workers_count >= 0);
	++g_slocker_workers_count;

	//
	// Счётчик обработанных записей для периодического сброса использованной
	// памяти, чтобы она полностью не забивалась, так как данных может быть
	// очень много
	//
	u64 row_count = 0;

	//
	// Инициализация таймера простоя исполнителя
	//
	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, 0.0, 0.0);

	//
	// Исполнитель работает пока не завершится сам по таймеру простоя
	//
	for (;;)
	{
		//
		// Запускаем таймер простоя исполнителя
		//
		ev_timer_set (&timeout, 2*cfg.nop_hb_delay, 0.0);
		ev_timer_start (&timeout);

		//
		// Добавляем себя в начало списка свободных исполнителей
		//
		fiber_winsert (&g_slocker_workers, fiber);
		//
		// Сообщаем всем, что есть свободный исполнитель (сообщаем сразу
		// всем, так как нам нужна только асинхронная рассылка сообщений,
		// иначе получится цикл из fiber_resume)
		//
		cond_broadcast (&g_slocker_sync, fiber);

		//
		// Ждём сигнала об истечении времени простоя или задания
		//
		void* w = fiber_yield ();
		assert (!fiber_is_cancelled (fiber));
		assert (w && ((fiber == SLIST_FIRST (&g_slocker_workers)) || (w == &timeout)));

		//
		// Удаляем себя из списка свободных исполнителей (из любого места в
		// списке, а не обязательно из начала, так как мы можем удаляться по
		// таймеру не являясь первым в списке. Впрочем данная функция
		// реализована так, что в наиболее частом случае передачи записи
		// для обработки, удаляться будет исполнитель из начала списка, что
		// реализовано с максимальной эффективностью)
		//
		fiber_wremove (&g_slocker_workers, fiber);

		//
		// В любом случае останавливаем таймер простоя. После обработки записи
		// он должен быть перезапущен, так как данный исполнитель был использован
		//
		ev_timer_stop (&timeout);

		//
		// Если закончилось время простоя, то завершаем исполнитель освобождая
		// нить для других задач
		//
		if (w == &timeout)
			break;

		//
		// Параметры вызова
		//
		// Запись для обработки копируем в пул памяти нити, чтобы гарантировать
		// её существование в процессе всего цикла обработки
		//
		u16 sid = ((struct SLWArgs*)w)->sid;
		const struct row_v14* row = row_dup (((struct SLWArgs*)w)->row, fiber->pool);
		id<WLogReaderState> source = ((struct SLWArgs*)w)->source;
		assert (row);
		assert (sid < MAX_SHARDS);
		assert (source);

		//
		// Обрабатываем запись с разделяемой блокировкой шарда
		//
		// Реализация блокировки даёт гарантию, что нити, вставшие на
		// ожидание разблокировки будут получать управление в порядке
		// FIFO. Здесь это крайне важно, чтобы обеспечить обработку
		// записей в порядке их следования
		//
		[source retain];
		rlock (rcvr_lock (sid));
		slocker_process_row (sid, row, source);
		runlock (rcvr_lock (sid));
		[source release];

		//
		// Каждые 1k записей чистим использованную память нити
		//
		if ((++row_count%1024) == 0)
			fiber_gc ();
	}

	//
	// Обработчик исключается из глобального пула обработчиков
	//
	assert (g_slocker_workers_count > 0);
	--g_slocker_workers_count;
}

/**
 * @brief Получить свободный обработчик
 */
static Fiber*
slocker_get_worker (id<WLogReaderState> _source)
{
	assert (_source);

	//
	// Пока не найден свободный обработчик
	//
	Fiber* f = NULL;
	while (!(f = SLIST_FIRST (&g_slocker_workers)))
	{
		//
		// Если ещё не все разрешённые обработчики запущены, то запускаем
		// ещё один. То, что мы его запустили не означает, что его и будем
		// использовать. Использовать будем первый свободный из списка
		//
		if (g_slocker_workers_count < MAX (1, cfg.wal_writer_inbox_size))
		{
			//
			// Запускаемая нить обязательно вернёт нам управление по yield,
			// поэтому паникуем, если этого не произошло
			//
			if (!fiber_create ("slocker/worker", slocker_worker))
				panic ("%s: can't run slocker/worker", __func__);
		}

		//
		// Если свободных обработчиков нет и запущены все возможные, то
		// придётся подождать пока кто-то освободится
		//
		else
		{
			cond_wait (&g_slocker_sync, 0);
		}
	}

	assert (!fiber_is_cancelled (fiber));
	return f;
}

/**
 * @brief Проверить необходимость исключительной блокировки шарда для
 *        обработки записи
 */
static bool
slocker_needwlock (u16 _sid, const struct row_v14* _row, id<WLogReaderState> _source)
{
	assert (_row);
	assert (_row->tag != (wlog_scn|TAG_TYPE_SYS));
	assert (_source);
	assert (([_source source] == SHARD_ROW_LOCAL) || rcvr_wlog ());

	//
	// Если запись не надо сохранять в локальном журнале, то можно
	// захватывать исключительную блокировку, так как все операции
	// будут выполняться синхронно
	//
	if ([_source source] == SHARD_ROW_LOCAL)
		return true;

	//
	// Если журнал не будет передавать управление другим нитям, а будет
	// выполнять операцию синхронно, то можно захватывать исключительную
	// блокировку
	//
	if (!([rcvr_wlog () mode]&WLOG_MODE_SUBMIT_WOULDYIELD))
		return true;

	//
	// Для обработки заданного набора тэгов нужна исключительная блокировка,
	// так как они меняют состояние шарда и нужно, чтобы все следующие перед
	// ними записи были подтверждены
	//
	switch (_row->tag)
	{
		case snap_initial|TAG_TYPE_SNAP:
		case snap_final|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_XLOG:
		case shard_final|TAG_TYPE_SNAP:
		case shard_alter|TAG_TYPE_XLOG:
		case wlog_cut|TAG_TYPE_SYS:
			return true;

		default:
			break;
	}

	//
	// Запрашиваем необходимость исключительной блокировки у объекта состояния
	//
	{
		id<Shard> shard = rcvr_shard (_sid);
		if (shard)
		{
			id<Executor> executor = [shard executor];
			if (executor && [executor needwlock:_row->tag len:_row->len data:_row->data source:[_source source]])
				return true;
		}
	}

	return false;
}

const struct row_v14*
slocker_recover_row (u16 _sid, const struct row_v14* _row, id<WLogReaderState> _source)
{
	assert (_sid < MAX_SHARDS);
	assert (_row);
	assert ((_row->shard_id == SHARD_ID_UNDEFINED) || (_sid == _row->shard_id));
	assert (_source);
	assert (rcvr_shard (_sid));

	@try
	{
		//
		// Захватываем ссылку на источник записи, чтобы его не удалили пока
		// будем болтаться на ожиданиях
		//
		[_source retain];

		//
		// Прежде чем обрабатывать записи для данного шарда нужно дождаться
		// завершения выполнения длительной операции. Данное ожидание будет
		// тормозить всю нить загрузки данных с конкретного инстанса, зато
		// гарантировано порядок записей не будет нарушен. Поскольку записей,
		// запускающих длительные операции очень немного, то ничего страшного
		//
		{
			id<Shard> shard = rcvr_shard (_sid);
			if (shard)
			{
				id<Executor> executor = [shard executor];
				while (executor && ([executor opstate] != 0))
				{
					//
					// Проверяем раз в секунду. Не слишком редко, но и не
					// слишком часто, чтобы не тормозить построение индекса
					//
					if (fiber_sleep (1.0) < 0)
						return NULL;
				}
			}
		}

		//
		// Если для обработки записи нужна исключительная блокировка,
		// то обрабатываем её в этой же нити приостанавливая загрузку
		//
		if (slocker_needwlock (_sid, _row, _source))
		{
			wlock (rcvr_lock (_sid));
			if (fiber_is_cancelled (fiber))
				_row = NULL;
			if (_row)
				slocker_process_row (_sid, _row, _source);
			wunlock (rcvr_lock (_sid));
			return _row;
		}

		//
		// Здесь у нас остались записи, которые можно обрабатывать параллельно,
		// поэтому нам нужен свободный обработчик
		//
		Fiber* worker = slocker_get_worker (_source);
		assert (worker);

		//
		// Передаём запись обработчику. Управление здесь вернётся, как
		// только обработчик встанет на ожидании сохранения данных в
		// журнале
		//
		{
			struct SLWArgs slwargs = {_sid, _row, _source};
			fiber_resume (worker, &slwargs);
		}
	}
	@finally
	{
		[_source release];
	}

	return _row;
}

register_source ()
