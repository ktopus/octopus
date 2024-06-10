/**
 * @file
 * @brief Реализация модуля передачи локальных данных по запросу
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * Данный модуль может работать как через отдельный процесс, так и в составе
 * основного процесса в зависимости от значения переменной конфигурации
 * wal_feeder_spawn. Каждым отдельным соединением можно управлять передавая
 * заново запрос на выборку данных.
 *
 * @note Поскольку запросы к фидеру могут быть только прямые и без трансляции
 *       идентификаторов шардов, то всегда работаем с shard_id_full запроса,
 *       автоматически отбраковывая запросы с установленным битом трансляции
 *       идентификаторов шардов (если это не SHARD_ID_UNDEFINED).
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/ioctl.h>

#include <iproto.h>
#include <tbuf.h>
#include <pickle.h>
#include <say.h>
#include <util.h>
#include <fiber.h>
#include <spawn_child.h>

#include <log_io.h>
#include <log_io_reader.h>
#include <log_io_rpool.h>

#include "feeder_version.h"

/**
 * @brief Число обрабатываемых в рамках данного процесс соединений
 *        с клиентами
 */
static u32 g_feeder_clients = 0;

/**
 * @brief Таймер завершения отдельного процесса фидера при простое
 */
static ev_timer g_feeder_deadline = {.coro = 0};

/**
 * @brief Процедура завершения процесса фидера при простое
 */
static void
feeder_deadline (struct ev_timer* _tm, int _revents _unused_)
{
	assert (_tm && _tm->data);

	say_info ("%s: deadline, exiting", __func__);

	close (*(int*)_tm->data);
	_exit (EXIT_SUCCESS);
}

/**
 * @brief Пересылка данных клиенту от загрузчика локальных данных
 */
@interface Transmitter : Unknown<RecoverRow>
	{
		/**
		 * @brief Сокет клиента
		 */
		int m_cfd;

		/**
		 * @brief @a lsn последней отправленной записи
		 */
		u64 m_lsn;

		/**
		 * @brief Тэг последней отправленной записи
		 */
		u16 m_tag;

		/**
		 * @brief Время отправки последней записи клиенту
		 */
		ev_tstamp m_tm;

		/**
		 * @brief Объём отправленных данных по периодам
		 *
		 * Храним историю за предыдущие несколько периодов для того, чтобы
		 * скорость отправки данных росла или сбрасывалась не очень резко.
		 */
		size_t m_bytess[5];

		/**
		 * @brief Время начала накопления объема отправленных байт
		 *        соответствующего периода
		 *
		 * Размер данного массива должен быть равен размеру массива @a m_bytess.
		 * Если размеры массивов не равны, то в принципе ничего не произойдёт,
		 * просто часть большего массива не будет использоваться.
		 */
		ev_tstamp m_bytest[5];

		/**
		 * @brief Число актуальных предыдущих периодов отправки данных
		 */
		int m_bytesn;
	}

	-(Transmitter*) init_with_fd:(int)_cfd;
	-(id) free;
	-(ev_tstamp) tm;

	/**
	 * @brief Учёт ограничений на скорость отдачи данных клиенту
	 *
	 * @return @a _row, если можно продолжить чтение/запись данных дальше и NULL,
	 *         если необходимо прервать работу из-за прерывания ожидания
	 */
	-(const struct row_v14*) rate_limit:(const struct row_v14*)_row;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_state;
	/** @}*/
@end

/**
 * @brief Отправить клиенту ответ
 *
 * Юра писал, что надо здесь сделать буферизацию. Я попробовал, в общем
 * конкретно здесь буферизация ничего не улучшает, а только приводит к
 * росту лага (правда лаг становится "стабильно" увеличеным). Я это объясняю
 * тем, что скорость отдачи данных упирается в скорость их чтения с диска,
 * а не отправки в сеть, так как операции с диском синхронные. Поэтому
 * вместо того, чтобы как можно быстрее отправить те данные, которые есть,
 * мы их копим в промежуточном буфере и соответственно увеличиваем задержки.
 * При отправке вполне достаточно той буферизации, которая есть в ядре.
 */
static int
send_reply (int _cfd, u32 _code, u16 _sid, u32 _len, const void* _data)
{
	struct iproto_retcode reply;
	memset (&reply, 0, sizeof (reply));
	reply.msg_code      = MSG_REPLICA;
	reply.shard_id_full = _sid;
	reply.data_len      = sizeof (reply) - sizeof (struct iproto) + _len;
	reply.sync          = 0;
	reply.ret_code      = _code;

	struct iovec iov[] = {{&reply, sizeof (reply)}, {(void*)_data, _len}};
	return fiber_writev (_cfd, iov, nelem (iov), 0.0);
}

/**
 * @brief Отправить запись клиенту как @a iproto ответ
 */
static inline int
send_row (int _cfd, const struct row_v14* _row)
{
	return send_reply (_cfd, ERR_CODE_OK, _row->shard_id, sizeof (*_row) + _row->len, _row);
}

@implementation Transmitter
-(Transmitter*)
init_with_fd:(int)_cfd
{
	[super init];

	assert (_cfd >= 0);

	m_cfd = _cfd;
	m_lsn = 0;
	m_tag = TAG_TYPE_INVALID;
	m_tm  = 0;

	return self;
}

-(id)
free
{
	return [super free];
}

-(ev_tstamp)
tm
{
	return m_tm;
}

-(const struct row_v14*)
rate_limit:(const struct row_v14*) _row
{
	assert (_row);

	//
	// Если ограничения на скорость не заданы
	//
	if (cfg.wal_feeder_rate_limit <= 0.0)
		return _row;

	//
	// Общий размер прочитанных/сохранённых данных в текущем периоде учёта
	// ограничений
	//
	m_bytess[0] += sizeof (*_row) + _row->len;

	//
	// Начинаем период расчёта показателей средней скорости чтения/записи
	// данных
	//
	if (m_lsn == 0)
	{
		memset (m_bytess, 0, sizeof (m_bytess));
		memset (m_bytest, 0, sizeof (m_bytest));
		m_bytest[0] = ev_now ();
		m_bytesn    = 1;

		return _row;
	}

	//
	// Интервал времени, прошедший с начала имеющейся истории расчёта
	// средней скорости чтения/сохранения данных. Поскольку запись/чтение
	// могут выполняться синхронно, то используем ev_time
	//
	double dtime = ev_now () - m_bytest[m_bytesn - 1];
	//
	// Если прошло слишком мало времени, то ничего не считаем
	//
	if (dtime < BACKEND_MINTIME)
		return _row;

	//
	// Считаем среднюю скорость сохранения данных на диск за весь период
	// истории
	//
	double bps = 0.0;
	{
		size_t bytes = m_bytess[0];
		for (int i = 1; i < m_bytesn; ++i)
			bytes += m_bytess[i];
		bps = bytes/dtime;
	}

	//
	// Ограничение на скорость обмена данными с диском задано в мегабайтах
	// в секунду, пересчитываем в байты в секунду
	//
	const double rate_limit = cfg.wal_feeder_rate_limit*1024.0*1024.0;

	//
	// Если средняя скорость больше заданного ограничения
	//
	if (bps > rate_limit)
	{
		//
		// Рассчитываем интервал времени (в секундах), которое нужно
		// подождать, чтобы средняя скорость обмена данными с диском
		// снизилась до заданного значения
		//
		double wtime = dtime*(bps - rate_limit)/rate_limit;

		//
		// Для того, чтобы не дёргать функцию слипа со слишком маленьким
		// значением ограничиваем время ожидания снизу
		//
		if (wtime < BACKEND_MINTIME)
			return _row;

		//
		// Выдерживаем рассчитанное время
		//
		if (fiber_sleep (wtime) < 0)
			return NULL;
	}

	//
	// Поскольку чтение/запись могут выполняться синхронно, то используем
	// ev_time
	//
	ev_tstamp now = ev_now ();

	//
	// Если период расчёта средней скорости сохранения данных превысил
	// 0.2 секунды, то переходим к следующему периоду
	//
	if ((m_bytest[0] + 0.2) < now)
	{
		memmove (m_bytess + 1, m_bytess, sizeof (m_bytess) - sizeof (m_bytess[0]));
		memmove (m_bytest + 1, m_bytest, sizeof (m_bytest) - sizeof (m_bytest[0]));

		m_bytess[0] = 0;
		m_bytest[0] = now;

		m_bytesn = MIN (m_bytesn + 1, MIN (nelem (m_bytess), nelem (m_bytest)));
	}

	return _row;
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source
{
	assert (_row);
	assert (_source);
	assert ([_source source] == SHARD_ROW_LOCAL);
	assert (!fiber_is_cancelled (fiber));
	(void)_source;

	//
	// Не отправляем shard_commit и shard_vote, нечего ими забивать канал, на
	// стороне клиента они всё равно будут проигнорированы
	//
	if ((_row->tag == (shard_commit|TAG_TYPE_XLOG)) || (_row->tag == (shard_vote|TAG_TYPE_XLOG)))
		return _row;

	//
	// Исключаем отправку дубликатов wlog_cut|TAG_SYS, поскольку при фильтрации
	// данных по шарду на ожидании данных может по многу раз возникать ситуация,
	// что мы снялись с ожидания, но при этом данные отфильтровались и ничего
	// отправлено не было. Мы же при этом получаем как результат увеличение
	// @a lsn и отправляем wlog_cut|TAG_SYS. Ничего сташного в этом нет, но не
	// хочется гонять бесполезные данные лишний раз туда/сюда
	//
	if ((m_lsn != _row->lsn) || (m_tag != _row->tag) || (_row->tag != (wlog_cut|TAG_TYPE_SYS)))
	{
		//
		// Ограничиваем скорость отправки данных клиенту
		//
		_row = [self rate_limit:_row];
		if (!_row)
			return _row;

		//
		// Отправляем запись клиенту
		//
		int r = send_row (m_cfd, _row);
		//
		// Если запись успешно отправлена
		//
		if (r > 0)
		{
			//
			// nop|TAG_SYS не учитываем как отправленные данные, так как эти
			// сообщения мы отправляем для поддержания канала связи, никакого
			// отношения к работе с журналом они не имеют
			//
			if (_row->tag != (nop|TAG_TYPE_SYS))
			{
				m_lsn = _row->lsn;
				m_tag = _row->tag;
			}

			//
			// При этом время отправки последнего сообщения мы меряем по
			// каждому отправленному сообщению, включая nop|TAG_SYS
			//
			m_tm = ev_now ();
		}
		//
		// Нить прервана или возникли ошибки отправки
		//
		else
		{
			//
			// r == 0, если клиент закрыл соединение и r < 0 если возникла
			// ошибка на сокете или нить была прервана
			//
			if ((r < 0) && !fiber_is_cancelled (fiber))
				say_syserror ("%s: can't send data to client", __func__);
			return NULL;
		}
	}

	return _row;
}
@end

/**
 * @brief Декодировать состояние загрузчика из буфера
 */
static struct wlog_state*
decode_wstate (u16 _sid, struct tbuf* _b)
{
	assert ((_sid == SHARD_ID_UNDEFINED) || (_sid < MAX_SHARDS));
	assert (_b);

	//
	// Изначально все шарды отфильтрованы, lsn читаем из буфера
	//
	struct wlog_state* wstate = palloc (fiber->pool, sizeof (*wstate));
	memset (wstate->scn, UINT8_MAX, sizeof (wstate->scn));
	wstate->lsn = read_u64 (_b);

	//
	// Если задан идентификатор шарда, то в буфере должен быть его scn.
	// При этом если scn равен 0, то можно вообще ничего не присылать
	// кроме заголовка запроса
	//
	if (_sid < MAX_SHARDS)
	{
		wstate->scn[_sid] = 0;
		if (tbuf_len (_b) > 0)
			wstate->scn[_sid] = read_u64 (_b);
		return wstate;
	}

	//
	// Иначе если в буфере ничего нет, и при этом шард не задан, то
	// сбрасываем состояние всех шардов в 0 (просто больше под этот
	// вариант ничего полезного не придумал. Оставлять все шарды
	// зафильтрованными это очень неэффективный вариант, так как
	// для такого случая клиенту проще закрыть соединение, если
	// ему ничего не нужно)
	//
	if (tbuf_len (_b) == 0)
	{
		memset (wstate->scn, 0, sizeof (wstate->scn));
		return wstate;
	}

	//
	// Если буфер не пуст, то читаем из него число пересланных scn
	//
	u16 scount = read_u16 (_b);

	//
	// Если присланное число scn меньше MAX_SHARDS, то следом следует
	// список пар {sid, scn} и нужно их оттуда декодировать. Незаданные
	// шарды остаются отфильтрованными
	//
	if (scount < MAX_SHARDS)
	{
		for (u16 i = 0; i < scount; ++i)
			wstate->scn[read_u16 (_b)] = read_u64 (_b);
	}
	//
	// Иначе далее находится список scn всех шардов, который можно
	// использовать "как есть"
	//
	else
	{
		memcpy (wstate->scn, read_bytes (_b, sizeof (wstate->scn)), sizeof (wstate->scn));
	}

	return wstate;
}

/**
 * @brief Обработка начального запроса
 */
static bool
handshake (int _fd, id<WLogReader> _reader, const struct iproto* _req)
{
	assert (_fd >= 0);
	assert (_reader);
	assert (_req);

	//
	// Буфер для разбора данных запроса
	//
	struct tbuf req_data = TBUF (_req->data, _req->data_len, NULL);
	@try
	{
		//
		// Проверяем код запроса и синхронизации
		//
		if (_req->msg_code != MSG_REPLICA)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong request code:%"PRIu16,
							  _req->msg_code);
		if (_req->sync != 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong sync:%"PRIu32, _req->sync);

		//
		// Версия запроса
		//
		u32 ver = read_u32 (&req_data);
		switch (ver)
		{
			case 3:
			{
				const char* feeder = read_cstring_u8 (&req_data);
				if (!feeder)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong feeder name");

				//
				// Перенастраиваем загрузчик в соответствии с запросом
				//
				if (strcmp (feeder, "wlog") == 0)
				{
					[_reader restart_with_wstate:decode_wstate (_req->shard_id_full,
																&req_data)];
					say_info ("%s: /%s?shard=%"PRIu16"&lsn=%"PRIu64"&scount=%"PRIu16,
							  __func__, feeder, _req->shard_id_full,
							  [_reader wstate]->lsn, [_reader scount]);
					break;
				}

				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown feeder name:%s", feeder);
				break;
			}

			default:
				iproto_raise_fmt (ERR_CODE_WRONG_VERSION, "unsupported version:%"PRIu32, ver);
				break;
		}

		//
		// Проверяем, что загрузчик корректно инициализировался
		//
		if ([_reader state]&WLOG_READER_STATE_FAIL)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't initialize reader (state:%"PRIu16")",
							  [_reader state]);
	}
	@catch (IProtoError* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (send_reply (_fd, e->code, _req->shard_id_full, reason_len, reason) <= 0)
			say_syserror ("%s: can't send data to client", __func__);
		[e release];
		return false;
	}
	@catch (Error* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (send_reply (_fd, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, reason_len, reason) <= 0)
			say_syserror ("%s: can't send data to client", __func__);
		[e release];
		return false;
	}
	@catch (id)
	{
		static const char unknown[] = "unknown error";
		if (send_reply (_fd, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, sizeof (unknown), unknown) <= 0)
			say_syserror ("%s: can't send data to client", __func__);
		return false;
	}

	//
	// В качестве подтверждения принятия запроса отправляем клиенту
	// номер версии данных, которые будут ему отправляться
	//
	if (send_reply (_fd, ERR_CODE_OK, _req->shard_id_full, sizeof (g_version_14), &g_version_14) <= 0)
	{
		say_syserror ("%s: can't send data to client", __func__);
		return false;
	}

	//
	// Загрузчик перенастроен, можно работать дальше
	//
	return true;
}

/**
 * @brief Основной цикл отправки записей для заданного соединения
 */
static void
feeder_hot_standby (va_list _ap)
{
	//
	// Нить, которая запустила отправку данных клиенту
	//
	Fiber* connector = va_arg (_ap, Fiber*);
	assert (connector);

	//
	// Загрузчик локальных данных
	//
	struct RPoolReader* r = va_arg (_ap, struct RPoolReader*);
	assert (r && r->reader && ([r->reader source] == SHARD_ROW_LOCAL) && !r->hot_standby);

	//
	// Сокет для отправки данных клиенту
	//
	int cfd = va_arg (_ap, int);

	//
	// Захватываем ссылку на загрузчик, чтобы гарантировать, что он
	// не будет удалён пока данная нить не завершится
	//
	id<WLogReader> reader = [r->reader retain];
	//
	// Создаём пересыльщика локальных данных клиенту
	//
	Transmitter* transmit = [[Transmitter alloc] init_with_fd:cfd];

	//
	// Начинаем работу нити загрузки
	//
	r->hot_standby = fiber;
	say_debug ("%s: started", __func__);

	//
	// Первый раз таймаут ожидания данных равен минимальному времени,
	// чтобы как можно быстрее оповестить клиента об отсутствии данных
	// в журнале, если их нет
	//
	ev_tstamp timeout = BACKEND_MINTIME;

	//
	// Первый раз сразу отдаём управление, чтобы нить обработки запросов
	// гарантировано получила признак корректного запуска данной нити
	//
	if (fiber_idle () == 0)
	{
		//
		// Уходим в бесконечный цикл, пока данная нить не будет остановлена
		// и можно что-то отправить клиенту
		//
		while (!fiber_is_cancelled (fiber) && ([reader scount] > 0))
		{
			//
			// Если в процессе загрузки данных с лидера, возникло прервание по
			// таймауту, ошибке или запросу
			//
			if (![reader load:transmit timeout:timeout])
			{
				//
				// Если это ошибка чтения локальных данных, то отправляем клиенту
				// сообщение об ошибке и прерываем работу
				//
				if ([reader state]&WLOG_READER_STATE_FAIL)
				{
					static const char msg_err[] = "can't read local wlog, please call admin";
					if (!send_reply (cfd, ERR_CODE_UNKNOWN_ERROR, SHARD_ID_UNDEFINED,
									 sizeof (msg_err), msg_err))
						say_syserror ("%s: can't send error message '%s' to client",
									  __func__, msg_err);
					say_error ("%s: %s", __func__, msg_err);
					break;
				}

				//
				// Если это прерывание загрузки, то просто завершаем работу
				//
				if ([reader state]&WLOG_READER_STATE_ABORT)
					break;

				//
				// Таймауты считаем нормальной ситуацией
				//
			}
			//
			// Если загрузчик прочитал все данные до конца и вернул управление,
			// так как их больше нет, то отправляем wlog_cut|TAG_SYS клиенту.
			//
			else
			{
				//
				// При этом из непрерывной последовательности wlog_cut|TAG_SYS
				// будет отправлен только первый. nop|TAG_SYS данную цепочку
				// не прерывает (то есть если был отправлен wlog_cut|TAG_SYS
				// и после этого был отправлен nop|TAG_SYS, то затем повторно
				// wlog_cut|TAG_SYS не отправляется)
				//
				if (![transmit recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
														0, NULL, fiber->pool) source:reader])
					break;
			}

			//
			// Загрузчик может здесь вернуть управление прочитав весь или
			// часть журнала, но не отправив ничего клиенту из-за фильтра
			// на данные или потому, что новых данных в журнале не появилось.
			//
			// Проверяем задержку отправки данных и если надо, отправляем
			// сообщение для поддержки канала связи
			//
			if ((timeout > BACKEND_MINTIME) && ((ev_now () - [transmit tm]) > timeout))
			{
				if (![transmit recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_TYPE_SYS,
														0, NULL, fiber->pool) source:reader])
					break;
			}

			//
			// Все последующие таймауты
			//
			timeout = cfg.nop_hb_treshold + cfg.nop_hb_delay/2;

			//
			// Полностью чистим память нити перед следующей загрузкой. Хотя
			// это в принципе делает и сам загрузчик, но хуже не будет
			//
			fiber_gc ();
		}
	}

	//
	// Пинаем нить обработки запросов от клиента, что отправка данных
	// клиенту завершилась из-за проблем с загрузкой или отправкой
	//
	// Если данную нить прервала сама нить обработки запросов, то ей
	// ничего не отправляем, сама должна знать
	//
	if (!fiber_is_cancelled (fiber))
		fiber_wake (connector, NULL);

	assert (r->hot_standby == fiber);
	r->hot_standby = nil;
	say_debug ("%s: done", __func__);

	[transmit release];
	[reader release];
}

/**
 * @brief Обработка запросов клиента на передачу данных
 *
 * После запуска нити отправки данных данная нить продолжит слушать
 * запросы от клиента (включая закрытие соединения). Если приходит
 * новый запрос, то процесс передачи локальных данных перенастраивается
 * на новые параметры.
 */
static void
feeder_connect (va_list _ap)
{
	//
	// Сокет для обмена данными с родительским процессом (в данной
	// функции используется для решения о том, что делать, если
	// соединение с клиентом завершилось --- завершать весь процесс
	// или только данную нить)
	//
	int pfd = va_arg (_ap, int);

	//
	// Сокет для обмена данными с клиентом
	//
	int cfd = va_arg (_ap, int);

	//
	// Загрузчик локальных данных и нить отправки данных клиенту.
	// И загрузчик и нить всегда по одному на клиента
	//
	struct RPoolReader reader = {nil, nil};
	//
	// Создаём пустой загрузчик без инициализации, всё равно он будет
	// полностью перенастроен после обработки запроса
	//
	reader.reader = [[WLogReaderLocal alloc] init];

	//
	// Параметры клиента
	//
	char peer[] = "<unknown>\0\0\0\0\0\0\0\0\0\0\0\0\0";
	{
		struct sockaddr_in addr;
		socklen_t addrlen = sizeof (addr);
		if (getpeername (cfd, (struct sockaddr *)&addr, &addrlen) != -1)
		{
			const char* name = sintoa (&addr);
			if (name)
				strcpy (peer, name);
		}
	}

	//
	// Сообщаем о клиенте в лог
	//
	say_info ("%s: %s", __func__, peer);

	//
	// Отмечаем, что прибыл новый клиент
	//
	++g_feeder_clients;
	//
	// Если работаем в отдельном процессе
	//
	if (pfd >= 0)
	{
		//
		// Отправляем новое число клиентов родителю
		//
		if (fiber_write (pfd, &g_feeder_clients, sizeof (g_feeder_clients), 0.0) != sizeof (g_feeder_clients))
		{
			close (pfd);
			close (cfd);

			_exit (EXIT_FAILURE);
		}

		//
		// Если таймер простоя активен, то останавливаем его
		//
		if (ev_is_active (&g_feeder_deadline))
			ev_timer_stop (&g_feeder_deadline);
	}

	//
	// Буфер для накопления запросов от клиента
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);
	for (;;)
	{
		//
		// Принимаем данные от клиента
		//
		ssize_t r = fiber_recv (cfd, &rbuf, 0.0);
		if (r <= 0)
		{
			rpool_free (&reader);
			break;
		}

		//
		// Если пришли данные, то проверяем наличие полного запроса
		//
		struct iproto* req = iproto_parse (&rbuf);
		if (req)
		{
			//
			// Пропускаем все полные запросы до последнего, поскольку загрузка
			// все равно будет настроена по последнему запросу. Это не позволит
			// диагностировать ошибки во всех запросах, зато гораздо эффективнее,
			// например, при старте инстансов, когда могут массово идти запросы
			// на дополнительные шарды, причём вразнобой и не нужно реагировать
			// на все. Причём ошибки в запросе это проблема разработчика, а вот
			// старт, это штатная ситуация. А ошибки загрузчика и на последнем
			// запросе будут корректно диагностированы
			//
			for (struct iproto* nreq = iproto_parse (&rbuf); nreq; nreq = iproto_parse (&rbuf))
				req = nreq;

			//
			// Останавливаем нить чтения/отправки данных, так как нужно
			// отменить ожидание данных если нить вышла не него в процессе
			// загрузки, так как может быть выполнен переход к другому файлу
			//
			rpool_stop (&reader);

			//
			// Перенастраиваем загрузчик в соответствии с запросом. Если
			// запрос некорректен, то переходим на ожидание от клиента
			// следующего запроса или закрытия соединения. Диагностику
			// ошибки клиенту отправит сам handshake
			//
			if (!handshake (cfd, reader.reader, req))
			{
				say_error ("%s: wrong request from %s, stop recovery", __func__, peer);
				continue;
			}

			//
			// Если прислан запрос, который полностью зафильтровал все шарды,
			// то останавливаем отправку данных и переходим на ожидание новых
			// запросов от клиента
			//
			if ([reader.reader scount] == 0)
			{
				say_warn ("%s: no shards for %s requested, stop recovery", __func__, peer);
				continue;
			}

			//
			// Запускаем нить отправки данных клиенту. Если нить не запустилась,
			// то это невосстановимая ошибка, паникуем
			//
			assert (!reader.hot_standby);
			if (!fiber_create ("feeder/hot_standby", feeder_hot_standby, fiber, &reader, cfd))
				panic ("%s: %s can't start fiber, closing connection", __func__, peer);

			//
			// Чистим память данной нити на случай очень долгой работы и
			// неоднократных перенастроек соединения
			//
			fiber_gc ();
		}
	}
	palloc_unregister_gc_root (fiber->pool, &rbuf);

	//
	// Закрываем соединение с клиентом. Это нужно делать всегда, так как
	// соединений в рамках одного процесса может быть много и автоматом
	// они не закроются пока процесс не завершится
	//
	close (cfd);

	//
	// Отмечаем, что клиент убыл
	//
	--g_feeder_clients;
	//
	// Если работаем в отдельном процессе
	//
	if (pfd >= 0)
	{
		//
		// Отправляем новое число клиентов родителю
		//
		if (fiber_write (pfd, &g_feeder_clients, sizeof (g_feeder_clients), 0.0) != sizeof (g_feeder_clients))
		{
			close (pfd);
			_exit (EXIT_FAILURE);
		}

		//
		// Если клиентов больше нет и таймер простоя не активен, то запускаем его
		//
		if ((g_feeder_clients == 0) && !ev_is_active (&g_feeder_deadline))
		{
			ev_tstamp timeout = cfg.wal_feeder_timeout;
			if (timeout < 15.0)
				timeout = 15.0;
			ev_timer_set (&g_feeder_deadline, timeout, 0.0);
			ev_timer_start (&g_feeder_deadline);
		}
	}
}

/**
 * @brief Запустить нить обработки запросов клиента
 */
static void
feeder_connect_run (int _pfd, int _cfd)
{
	assert (_cfd >= 0);

	//
	// Запускаем нить обработки запросов клиента
	//
	if (!fiber_create ("feeder/connect", feeder_connect, _pfd, _cfd))
		panic ("%s: can't start client service", __func__);
}

/**
 * @brief Получить данные от родительского процесса
 *
 * Данная функция полностью аналогична recvfd за исключение того, что может
 * вызываться из нити.
 */
static ssize_t
feeder_recvfd (int _sock, int* _fd, struct iovec* _iov, int _iovlen)
{
	//
	// Буфер для получения файлового дескриптора
	//
	char fdbuf[CMSG_SPACE (sizeof (int))];

	//
	// Буфер для приёма сообщения
	//
	struct msghdr msg =
		{
			.msg_iov        = _iov,
			.msg_iovlen     = _iovlen,
			.msg_control    = fdbuf,
			.msg_controllen = sizeof (fdbuf)
		};

	//
	// Пытаемся получить данные от родительского процесса
	//
	ssize_t r;
	while ((r = recvmsg (_sock, &msg, 0)) <= 0)
	{
		if (errno == EINTR)
			continue;

		if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
		{
			if (fiber_io_ready (_sock, EV_READ, 0) <= 0)
				return -1;
			continue;
		}

		return -1;
	}

	//
	// Если были получены данные
	//
	if (r > 0)
	{
		//
		// Если сообщение не удалось получить полностью
		//
		if (msg.msg_flags&MSG_CTRUNC)
		{
			say_error ("%s: control data truncated", __func__);
			return -1;
		}

		//
		// Полученный дескриптор файла (если передавался)
		//
		struct cmsghdr* cmsg = CMSG_FIRSTHDR (&msg);
		if (cmsg)
			memcpy (_fd, CMSG_DATA (cmsg), sizeof (int));
	}

	return r;
}

/**
 * @brief Монитор родительского процесса
 */
static void
feeder_monitor_parent (va_list _ap)
{
	int pfd = va_arg (_ap, int);

	for (;;)
	{
		//
		// От родительского процесс могут приходить только 0 или сокеты
		//
		int cfd = -1;
		u8 sign = 0;
		struct iovec iov[] = {{ .iov_base = &sign, .iov_len = sizeof (sign) }};
		if (feeder_recvfd (pfd, &cfd, iov, nelem (iov)) <= 0)
			break;

		//
		// Проверяем сокет и "подпись"
		//
		if ((cfd < 0) || (sign != 0x5A))
		{
			if (cfd >= 0)
				close (cfd);
			say_error ("%s: wrong communication with parent", __func__);
			continue;
		}

		//
		// Запускаем обработку соединения с клиентом
		//
		feeder_connect_run (pfd, cfd);
		fiber_gc ();
	}

	close (pfd);
	say_info ("%s: parent gone, exiting", __func__);
	_exit (EXIT_SUCCESS);
}

/**
 * @brief Основная процедура обработки соединений с клиентами в отдельном
 *        процессе
 *
 * @param[in] _pfd десктиптор для взаимодействия с родительским процессом
 * @param[in] _cfd дескриптор первого соединения с клиентом, переведённый
 *                 в неблокирующий режим
 */
static int
feeder_worker (int _pfd, int _cfd, void* _data _unused_, int _len _unused_)
{
	assert ((_pfd >= 0) && (fiber == sched));

	//
	// Меняем наименование в таблице процессов
	//
	title ("%i", getpid ());

	//
	// Настраиваем таймер простоя, но без запуска
	//
	ev_timer_init (&g_feeder_deadline, feeder_deadline, 0.0, 0.0);
	g_feeder_deadline.data = &_pfd;

	//
	// Настраиваем соединение с родительским процессом. spawner для
	// дочерних процессов не выставляет параметр FIONBIO (см. fork_pair)
	//
	{
		int opt = 1;
		if (ioctl (_pfd, FIONBIO, &opt) < 0)
		{
			close (_pfd);
			return EXIT_FAILURE;
		}
	}

	//
	// Запускаем монитор соединения с родительским процессом
	//
	if (!fiber_create ("parent/monitor", feeder_monitor_parent, _pfd))
		panic ("%s: can't start parent monitor", __func__);

	//
	// Запускаем обработку соединения с клиентом
	//
	feeder_connect_run (_pfd, _cfd);

	//
	// Уходим в основной цикл обработки событий, который никогда не
	// завершится. Завершение процесса будет вызываться в другом
	// месте
	//
	ev_run (0);
	return EXIT_SUCCESS;
}

/**
 * @brief Очередь сокетов для запуска фидеров
 *
 * Очередь глобальная, но управляет ею нить запуска дочерних процессов.
 */
static struct tbuf g_feeder_spawn_queue = TBUF (NULL, 0, NULL);

/**
 * @brief Нить для запуска дочерних процессов фидеров или передачи
 *        им соединений с клиентами
 */
static Fiber* g_feeder_spawn_fb = nil;

/**
 * @brief Сообщение для запуска обработки очереди
 */
static const char* spawn_msg = "feeder/spawn";

/**
 * @brief Слот для взаимодействия с одним фидером
 */
struct SFeeder
{
	/**
	 * @brief Нить получения данных от фидера
	 */
	Fiber* monitor;

	/**
	 * @brief Соединение с фидером
	 */
	struct child feeder;

	/**
	 * @brief Число клиентов, с которыми работает данный фидер
	 *
	 * Данное число сообщается самим фидером по мере изменения числа
	 * клиентов, с которыми он работает.
	 */
	u32 clients;
};

/**
 * @brief Найти процесс для нового клиента
 */
static struct SFeeder*
feeder_get ()
{
	static struct SFeeder g_feeders[1024];
	static bool g_inited = false;
	if (!g_inited)
	{
		g_inited = true;
		for (u32 i = 0; i < nelem (g_feeders); ++i)
		{
			struct SFeeder* sf = &g_feeders[i];

			sf->monitor    = nil;
			sf->feeder.pid = 0;
			sf->feeder.fd  = -1;
			sf->clients    = 0;
		}
	}

	//
	// Ищем первый свободный слот и одновременно уже запущенный фидер с
	// минимальным числом клиентов
	//
	struct SFeeder* smin  = NULL;
	struct SFeeder* sfree = NULL;
	for (u32 i = 0; i < nelem (g_feeders); ++i)
	{
		struct SFeeder* sf = &g_feeders[i];

		if (sf->feeder.pid > 0)
		{
			//
			// Выбираем среди фидеров с минимальным, но ненулевым числом
			// клиентов
			//
			if ((sf->clients > 0) && (!smin || (sf->clients < smin->clients)))
				smin = sf;

			//
			// В качестве свободного предпочитаем уже запущенный фидер
			// без клиентов
			//
			if ((sf->clients == 0) && (!sfree || (sfree->feeder.pid == 0)))
				sfree = sf;
		}
		else
		{
			//
			// Cлоты от незапущенных фидеров используем в последнюю очередь
			//
			if (!sfree)
				sfree = sf;
		}
	}

	//
	// Если найден уже запущенный фидер, у которого меньше чем заданное
	// число клиентов или свободных слотов больше нет, то возвращаем слот
	// фидера с наименьшим числом клиентов
	//
	if (smin && (!sfree || (smin->clients < cfg.wal_feeder_clients)))
		return smin;

	//
	// Если нет фидеров с минимальным числом клиентов или есть свободный слот
	// и нет фидеров, у которых было бы меньше чем заданное число клиентов, то
	// возвращаем свободный слот
	//
	assert (sfree);
	return sfree;
}

/**
 * @brief Монитор запущенного фидера
 */
static void
feeder_monitor_child (va_list _ap)
{
	struct SFeeder* sf = va_arg (_ap, struct SFeeder*);
	assert (sf);
	assert (!sf->monitor);
	assert (sf->feeder.pid > 0);
	assert (sf->feeder.fd >= 0);
	assert (sf->clients == 0);

	//
	// Устанавливаем начальные параметры работы
	//
	sf->monitor = fiber;

	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);
	for (;;)
	{
		//
		// Читаем, что прислал фидер
		//
		ssize_t r = fiber_recv (sf->feeder.fd, &rbuf, 0.0);
		if (r <= 0)
			break;

		//
		// В буфере должно находиться число клиентов, возможно в виде
		// множества 32-х разрядных чисел
		//
		while (tbuf_len (&rbuf) >= sizeof (u32))
			sf->clients = read_u32 (&rbuf);
		fiber_gc ();
	}
	palloc_unregister_gc_root (fiber->pool, &rbuf);

	//
	// Освобождаем ресурсы
	//
	say_info ("%s: feeder gone", __func__);
	close (sf->feeder.fd);
	sf->monitor    = nil;
	sf->feeder.pid = 0;
	sf->feeder.fd  = -1;
	sf->clients    = 0;
}

/**
 * @brief Диспетчер клиентов между фидерами
 */
static void
feeder_spawner (va_list _ap _unused_)
{
	//
	// Саязываем глобальную очередь с пулом памяти данной нити
	//
	g_feeder_spawn_queue = TBUF (NULL, 0, fiber->pool);

	//
	// Данный обработчик работает бесконечно
	//
	palloc_register_gc_root (fiber->pool, &g_feeder_spawn_queue, tbuf_gc);
	for (;;)
	{
		//
		// Если очередь запросов пуста
		//
		if (tbuf_len (&g_feeder_spawn_queue) == 0)
		{
			//
			// Перед тем как встать на ожидание чистим память
			//
			fiber_gc ();

			//
			// Встаём на ожидании новых данных
			//
			g_feeder_spawn_fb = fiber;
			void* w = yield ();
			assert (w == (void*)spawn_msg);
			(void)w;
			g_feeder_spawn_fb = nil;
		}

		//
		// Берём очередной дескриптор клиента из очереди
		//
		assert (tbuf_len (&g_feeder_spawn_queue) >= sizeof (int));
		int cfd = *(int*)read_bytes (&g_feeder_spawn_queue, sizeof (int));
		assert (cfd >= 0);

		//
		// Ищем слот для взаимодействия с фидером
		//
		struct SFeeder* sf = feeder_get ();
		assert (sf);

		//
		// Если фидер уже запущен, то отправляем ему сокет клиента
		//
		if (sf->feeder.pid > 0)
		{
			assert (sf->feeder.fd >= 0);

			//
			// Ждём, пока сокет взаимодействия с фидером будет готов для записи
			// данных. Здесь это нужно, чтобы отдать управление нити постановки
			// сокета в очередь, дать поработать другим нитям и как небольшая
			// задержка между отправкой сокетов, чтобы совсем уж не забивать
			// канал при массированном подключении клиентов
			//
			if (fiber_io_ready (sf->feeder.fd, EV_WRITE, 0.0) <= 0)
				break;

			//
			// Отправляем сокет клиента
			//
			// Помимо сокета здесь надо отправить хоть что-то иначе никакое
			// сообщение не оправится. Пока отправляем "подпись"
			//
			static const u8 data = 0x5A;
			struct iovec iov[] =
				{
					{.iov_base = (void*)&data, .iov_len = sizeof (data)}
				};

			//
			// Обработку отправки сообщений в цикле делает sendfd, поэтому
			// здесь этим не заморачиваемся и все отрицательные или нулевые
			// результаты трактуем как ошибку
			//
			ssize_t r;
			if ((r = sendfd (sf->feeder.fd, cfd, iov, nelem (iov))) <= 0)
			{
				if (r < 0)
					say_syserror ("%s: can't send client to feeder", __func__);
				else
					say_error ("%s: unexpected EOF from feeder:%d", __func__,
							   sf->feeder.pid);

				//
				// FIXME: надо ли здесь что-то делать со слотом фидера и искать
				//        новый слот для обслуживания клиента?
				//
			}
		}
		//
		// Если нужный процесс фидера ещё не запущен
		//
		else
		{
			//
			// Запускаем новый процесс фидера с передачей ему сокета
			//
			sf->feeder = spawn_child ("feeder/worker", feeder_worker, cfd, NULL, 0);

			//
			// Если фидер успешно запущен, то вешаем на сокет общения с ним
			// монитор, который будет обеспечивать получение данных от фидера
			// и обновлять свой слот таблицы
			//
			if (sf->feeder.pid > 0)
			{
				if (!fiber_create ("feeder/child_monitor", feeder_monitor_child, sf))
					panic ("%s: can't start feeder child monitor", __func__);
			}
		}

		//
		// Сами увеличиваем число клиентов, чтобы пока фидер не пришлёт
		// реальные данные работала логика распределения клиентов по
		// фидерам при их массовом подключении. Потом фидер пришлёт данные
		// и это число скорректируется в соответствии с реальностью
		//
		++sf->clients;

		//
		// В любом случае закрываем свою копию дескриптора соединения с
		// клиентом (в родительском процессе данный дескриптор больше не
		// нужен)
		//
		close (cfd);
	}
	palloc_unregister_gc_root (fiber->pool, &g_feeder_spawn_queue);

	g_feeder_spawn_queue = TBUF (NULL, 0, NULL);
}

/**
 * @brief Поместить заданного клиента в очередь для отправки фидеру в
 *        отдельном процессе
 */
static void
feeder_send2feeder (int _cfd)
{
	assert (g_feeder_spawn_queue.pool);
	assert (_cfd >= 0);

	//
	// Помещаем сокет в очередь
	//
	tbuf_append (&g_feeder_spawn_queue, &_cfd, sizeof (_cfd));
	//
	// Если нить диспетчера клиентов между фидерами простаивает,
	// то снимаем её с ожидания. Для гарантии того, что пока нить
	// не начала работу новые сокеты в очередь не добавляются
	// используем resume, а не fiber_wake
	//
	if (g_feeder_spawn_fb)
		resume (g_feeder_spawn_fb, (void*)spawn_msg);
}

/**
 * @brief Принять соединение с клиентом
 */
static void
feeder_accept (int _cfd, void* _data _unused_, struct tcp_server_state* _state _unused_)
{
	assert (_cfd >= 0);

	if (cfg.wal_feeder_spawn != 0)
		feeder_send2feeder (_cfd);
	else
		feeder_connect_run (-1, _cfd);
}

/**
 * @brief Инициализация модуля
 */
static void
feeder_init (void)
{
	const struct sockaddr_in* wal_feeder = feeder_bind_addr (&cfg, NULL);
	if (!wal_feeder)
	{
		say_info ("WLOG feeder is disabled");
		return;
	}

	if (!cfg.wal_dir || !cfg.snap_dir)
		panic ("%s: can't start feeder without snap_dir or wal_dir is set", __func__);

	//
	// Если фидеры будут запускаться в отдельных процессах, то стартуем
	// нить их запуска
	//
	if (cfg.wal_feeder_spawn != 0)
		fiber_create ("feeder/spawner", feeder_spawner);

	//
	// Приём соединений с фидером на заданном порту
	//
	if (!fiber_create ("feeder/acceptor", tcp_server, sintoa (wal_feeder), feeder_accept, NULL, NULL))
		panic ("%s: can't start feeder acceptor", __func__);
}

/**
 * @brief Проверка конфигурации
 */
static int
feeder_check (struct octopus_cfg* _cfg)
{
	int errors = 0;

#if CFG_wal_feeder_bind_addr && CFG_wal_feeder_bind_port
	if (_cfg->wal_feeder_bind_addr && (!strchr (_cfg->wal_feeder_bind_addr, ':') && !strchr (_cfg->wal_feeder_bind_addr, '/') && !_cfg->wal_feeder_bind_port))
	{
		say_error ("%s: option 'wal_feeder_bind_port' is not set", __func__);
		++errors;
	}

	if (net_fixup_addr (&_cfg->wal_feeder_bind_addr, _cfg->wal_feeder_bind_port) < 0)
		say_warn ("%s: option 'wal_feeder_bind_addr' is overridden by 'wal_feeder_bind_port'", __func__);
#endif

	if (_cfg->wal_feeder_timeout < 15.0)
	{
		say_error ("%s: wal_feeder_exit_timeout can't be less than 15 seconds (%0.3f)",
				   __func__, _cfg->wal_feeder_timeout);
		++errors;
	}

	if (_cfg->wal_feeder_clients < 1)
	{
		say_error ("%s: wal_feeder_exit_timeout can't be less than 15 seconds (%d)",
				   __func__, _cfg->wal_feeder_clients);
		++errors;
	}

	return errors;
}

static const char* g_feeder_depend_on[] = {"?onlineconf", "spawner", NULL};
static struct tnt_module g_feeder_module =
{
	.name         = "feeder",
	.version      = feeder_version_string,
	.depend_on    = g_feeder_depend_on,
	.init         = feeder_init,
	.check_config = feeder_check
};

register_module (g_feeder_module)
register_source ()
