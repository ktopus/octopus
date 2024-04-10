/**
 * @file
 * @brief Реализация модуля отдачи локальных данных по запросу
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * Данный модуль может работать как через отдельный процесс, так и в составе
 * основного процесса в зависимости от значения переменной конфигурации
 * wal_feeder_spawn. Каждыйм отдельным соединением можно управлять передавая
 * заново запрос на выборку данных. При этом каждый раз все данные загружаются
 * заново с параметрами, заданными клиентом, поэтому клиент должен следить за
 * оптимизацией загрузки данных самостоятельно.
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

#include "feeder_version.h"

/**
 * @brief Обработчик для отправки локальных данных клиенту
 */
@interface Sender : Unknown<RecoverRow>
	{
		/**
		 * @brief Дескриптор соединения с клиентом
		 *
		 * Данный объект им не владеет и не управляет а только использует для
		 * отправки данных.
		 */
		int m_fd;

		/**
		 * @brief Код сообщения для связи ответа с исходным запросом
		 */
		u16 m_mcode;

		/**
		 * @brief Серийный номер запроса для связи ответа с исходным запросом
		 */
		u32 m_sync;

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
		ev_tstamp m_sended;
	}

	-(Sender*) init_with_fd:(int)_fd req:(const struct iproto*)_req;
	-(int) fd;
	-(u16) mcode;
	-(u32) sync;
	-(ev_tstamp) sended;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<XLogReaderState>)_state;
	/** @}*/
@end

/**
 * @brief Монитор закрытия соединения родительским процессом
 */
static void
feeder_parent_eof_monitor (void)
{
	say_info ("%s: parent gone, exiting", __func__);
	_exit (EXIT_SUCCESS);
}

/**
 * @brief Монитор закрытия соединения дочерним процессом
 */
static void
feeder_child_eof_monitor (va_list _ap)
{
	int fd = va_arg (_ap, int);

	fiber_io_ready (fd, EV_READ, 0);
	say_info ("%s: feeder gone, closing it's socket", __func__);

	close (fd);
}

/**
 * @brief Отправить клиенту ответ
 */
static bool
send_reply (int _fd, u16 _mcode, u32 _sync, u32 _code, u16 _sid, u32 _len, const void* _data)
{
	size_t bsz = sizeof (struct iproto_retcode) + _len;
	void*  buf = palloc (fiber->pool, bsz);

	struct iproto_retcode* reply = buf;
	reply->msg_code      = _mcode;
	reply->shard_id_full = _sid;
	reply->data_len      = sizeof (*reply) - sizeof (struct iproto) + _len;
	reply->sync          = _sync;
	reply->ret_code      = _code;
	memcpy (reply->data, _data, _len);

	return (fiber_write (_fd, buf, bsz) == bsz);
}

/**
 * @brief Отправить заданную запись клиенту
 */
static inline bool
send_row (int _fd, u16 _mcode, u32 _sync, const struct row_v14* _row)
{
	return send_reply (_fd, _mcode, _sync, ERR_CODE_OK, _row->shard_id, sizeof (*_row) + _row->len, _row);
}

@implementation Sender
-(Sender*)
init_with_fd:(int)_fd req:(const struct iproto*)_req
{
	[super init];

	assert (_fd > 0);
	assert (_req->msg_code == MSG_REPLICA);

	m_fd     = _fd;
	m_mcode  = _req->msg_code;
	m_sync   = _req->sync;
	m_lsn    = 0;
	m_tag    = TAG_INVALID;
	m_sended = 0;

	return self;
}

-(int)
fd
{
	return m_fd;
}

-(u16)
mcode
{
	return m_mcode;
}

-(u32)
sync
{
	return m_sync;
}

-(ev_tstamp)
sended
{
	return m_sended;
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<XLogReaderState>)_source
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
	if ((_row->tag == (shard_commit|TAG_WLOG)) || (_row->tag == (shard_vote|TAG_WLOG)))
		return _row;

	//
	// Исключаем отправку дубликатов wlog_cut|TAG_SYS, поскольку при фильтрации
	// данных по шарду на ожидании данных может по многу раз возникать ситуация,
	// что мы снялись с ожидания, но при этом данные отфильтровались и ничего
	// отправлено не было. Мы же при этом получаем как результат увеличение
	// @a lsn и отправляем wlog_cut|TAG_SYS. Ничего сташного в этом нет, но не
	// хочется гонять бесполезные данные лишний раз туда/сюда
	//
	if ((m_lsn != _row->lsn) || (m_tag != _row->tag) || (_row->tag != (wlog_cut|TAG_SYS)))
	{
		//
		// Отправляем запись клиенту
		//
		if (send_row (m_fd, m_mcode, m_sync, _row))
		{
			//
			// nop|TAG_SYS не учитываем как отправленные данные, так как эти сообщения
			// мы отправляем для поддержания канала связи, никакого отношения к работе
			// с журналом они не имеют
			//
			if (_row->tag != (nop|TAG_SYS))
			{
				m_lsn = _row->lsn;
				m_tag = _row->tag;
			}

			//
			// При этом время отправки последнего сообщения мы меряем по каждому
			// отправленному сообщению, включая nop|TAG_SYS
			//
			m_sended = ev_now ();
		}
		else if (!fiber_is_cancelled (fiber))
		{
			say_syserror ("%s: can't send data to client", __func__);
			return NULL;
		}
	}

	//
	// Если нить оправки данных была прервана, то прерываем работу иначе
	// продолжаем отправку данных
	//
	return fiber_is_cancelled (fiber) ? NULL : _row;
}
@end

/**
 * @brief Обработка начального запроса
 */
static id<XLogReader>
handshake (int _fd, const struct iproto* _req)
{
	id<XLogReader> reader = nil;

	//
	// Буфер для разбора данных запроса
	//
	struct tbuf req_data = TBUF (_req->data, _req->data_len, NULL);
	@try
	{
		//
		// Проверяем код запроса
		//
		if (_req->msg_code != MSG_REPLICA)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong request code:%"PRIu16, _req->msg_code);

		//
		// Версия запроса
		//
		u32 req_ver = read_u32 (&req_data);
		switch (req_ver)
		{
			case 3:
			{
				const char* feeder_name = read_cstring_u8 (&req_data);
				if (!feeder_name)
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong feeder name");

				if (strcmp (feeder_name, "snap_lsn") == 0)
				{
					u64 lsn = read_u64 (&req_data);
					u64 ssn = read_u64 (&req_data);

					say_info ("%s: /%s?shard=%"PRIu16"&lsn=%"PRIu64"&ssn=%"PRIu64, __func__, feeder_name, _req->shard_id_full, lsn, ssn);
					reader = [[XLogReaderLocal alloc] init_snap_with_lsn:lsn shard:_req->shard_id_full ssn:ssn];
					break;
				}

				else if (strcmp (feeder_name, "wlog_lsn") == 0)
				{
					u64 lsn = read_u64 (&req_data);
					if (lsn == 0)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "lsn is undefined");

					say_info ("%s: /%s?shard=%"PRIu16"&lsn=%"PRIu64, __func__, feeder_name, _req->shard_id_full, lsn);
					reader = [[XLogReaderLocal alloc] init_wlog_with_lsn:lsn shard:_req->shard_id_full];
					break;
				}

				else if (strcmp (feeder_name, "wlog_scn") == 0)
				{
					u64 scn = read_u64 (&req_data);
					if (_req->shard_id_full >= MAX_SHARDS)
						iproto_raise_fmt (ERR_CODE_WRONG_NUMBER, "shard id:%"PRIu16" is out of range [0, %i]",
										  _req->shard_id_full, MAX_SHARDS - 1);

					say_info ("%s: /%s?shard=%"PRIu16"&scn=%"PRIu64, __func__, feeder_name, _req->shard_id_full, scn);
					reader = [[XLogReaderLocal alloc] init_wlog_with_scn:scn shard:_req->shard_id_full];
					break;
				}

				else if (strcmp (feeder_name, "wlog_scns") == 0)
				{
					if (_req->shard_id_full != SHARD_ID_UNDEFINED)
						iproto_raise_fmt (ERR_CODE_WRONG_NUMBER, "shard id must be undefined (got:%"PRIu16")", _req->shard_id_full);

					u16 scount = read_u16 (&req_data);
					if (scount == MAX_SHARDS)
					{
						reader = [[XLogReaderLocal alloc] init_wlog_with_scns:(u64*)read_bytes (&req_data, sizeof (u64)*scount)];
					}
					else
					{
						u64* scns = palloc (fiber->pool, sizeof (u64)*MAX_SHARDS);
						memset (scns, 0, sizeof (u64)*MAX_SHARDS);
						for (u16 i = 0; i < scount; ++i)
						{
							u16 sid = read_u16 (&req_data);
							u64 scn = read_u64 (&req_data);

							scns[sid] = scn;
						}

						reader = [[XLogReaderLocal alloc] init_wlog_with_scns:scns];
					}
					say_info ("%s: /%s?shard=%"PRIu16"&scount=%"PRIu16, __func__, feeder_name, _req->shard_id_full, scount);
					break;
				}

				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown feeder name:%s", feeder_name);
				break;
			}

			default:
				iproto_raise_fmt (ERR_CODE_WRONG_VERSION, "bad request version:%"PRIu32, req_ver);
				break;
		}

		//
		// Проверяем, что загрузчик корректно инициализировался
		//
		if ([reader state] != 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't initialize reader (state:%"PRIu16")", [reader state]);
	}
	@catch (IProtoError* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (!send_reply (_fd, _req->msg_code, _req->sync, e->code, _req->shard_id_full, reason_len, reason))
			say_syserror ("%s: can't send data to client", __func__);

		if (reader)
			[reader release];
		[e release];
		return nil;
	}
	@catch (Error* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, reason_len, reason))
			say_syserror ("%s: can't send data to client", __func__);
		[e release];

		if (reader)
			[reader release];
		[e release];
		return nil;
	}
	@catch (id)
	{
		static const char unknown[] = "unknown error";
		if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, sizeof (unknown), unknown))
			say_syserror ("%s: can't send data to client", __func__);

		if (reader)
			[reader release];
		return nil;
	}

	//
	// Формируем ответ на запрос
	//
	if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_OK, _req->shard_id_full, sizeof (g_version_14), &g_version_14))
	{
		say_syserror ("%s: can't send data to client", __func__);
		if (reader)
			[reader release];
		return nil;
	}

	//
	// Возвращаем настроенный загрузчик
	//
	assert (reader);
	return reader;
}

/**
 * @brief Основной цикл отправки записей для заданного соединения
 */
static void
feeder_hot_standby (va_list _ap)
{
	say_debug ("%s: started", __func__);

	//
	// Отмечаем себя, как основную нить обработки запроса для данного
	// соединения
	//
	Fiber** hot_standby = va_arg (_ap, struct Fiber**);
	*hot_standby = fiber;

	//
	// Сокет для обмена данными с клиентом
	//
	int fd = va_arg (_ap, int);

	//
	// Копируем запрос от клиента в локальный пул памяти нити. После
	// инициализации загрузчика он нам больше не понадобится
	//
	struct iproto* req = va_arg (_ap, struct iproto*);
	assert (req);
	{
		struct iproto* rdup = palloc (fiber->pool, sizeof (*req) + req->data_len);
		memcpy (rdup, req, sizeof (*req) + req->data_len);
		req = rdup;
	}

	//
	// Создаём загрузчик данных. Если загрузчик не создался, значит в процессе
	// установления соединения возникла ошибка и она отправлена клиенту. В этом
	// случае просто завершаем работу нити и ждём отключения клиента для
	// завершения процесса
	//
	id<XLogReader> reader = handshake (fd, req);
	if (reader && ([reader state] == 0))
	{
		//
		// Создаём отправителя локальных данных клиенту
		//
		Sender* sender = [[Sender alloc] init_with_fd:fd req:req];

		//
		// Первый раз таймаут ожидания данных равен минимальному времени,
		// чтобы как можно быстрее оповестить клиента об отсутствии данных
		// в журнале, если их нет
		//
		ev_tstamp timeout = -1.0;

		//
		// Уходим в бесконечный цикл, пока не будет закрыто соединение с клиентом
		// или не возникнет неустранимая ошибка чтения или передачи данных
		//
		for (;;)
		{
			//
			// Если в процессе загрузки данных с лидера, возникло прервание по
			// таймауту, ошибке или запросу
			//
			if (![reader load:sender timeout:((timeout < 0.0) ? 0.001 : timeout)])
			{
				//
				// Если это ошибка чтения локальных данных, то отправляем клиенту
				// сообщение об ошибке
				//
				if ([reader state]&XLOG_READER_STATE_FAIL)
				{
					static const char msg_err[] = "can't read local wlog, please call admin";
					if (!send_reply ([sender fd], [sender mcode], [sender sync], ERR_CODE_UNKNOWN_ERROR, SHARD_ID_UNDEFINED, sizeof (msg_err), msg_err))
						say_syserror ("%s: can't send data to client", __func__);
					say_error ("%s: %s", __func__, msg_err);
				}

				//
				// Если это ошибка или прерывание нити, то завершаем работу
				//
				if ([reader state]&(XLOG_READER_STATE_ABORT|XLOG_READER_STATE_FAIL))
					break;

				//
				// Если же ожидание завершилось таймаутом, то логика ровно такая
				// же, как если бы были отправлены данные
				//
			}

			//
			// Все последующие таймауты равны половине периода рассылки NOP HB
			//
			timeout = cfg.nop_hb_delay/2;

			//
			// Загрузчик тем или иным образом сообщил, что у него больше нет данных
			// для отправки. Отправляем wlog_cut|TAG_SYS клиенту. При этом из
			// непрерывной последовательности wlog_cut|TAG_SYS реально отправится
			// только первый. nop|TAG_SYS данную последовательность не прерывает (то
			// если был отправлен wlog_cut|TAG_SYS и после этого был отправлен
			// nop|TAG_SYS, то повторно wlog_cut|TAG_SYS не отправляется)
			//
			if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:reader])
				break;

			//
			// Загрузчик может здесь вернуть управление прочитав весь журнал, но
			// не отправив ничего клиенту из-за фильтра на данные. wlog_cut|TAG_SYS
			// мы тоже не отправляем, так как уже ранее его отправляли. Поэтому
			// проверяем задержку отправки данных сами, чтобы поддержать канал связи
			//
			if ((ev_now () - [sender sended]) > timeout)
			{
				if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_SYS, 0, NULL, fiber->pool) source:reader])
					break;
			}

			//
			// Каждый цикл загрузки данных полностью подчищаем память нити от
			// мусора
			//
			fiber_gc ();
		}

		[sender release];
		[reader release];
	}

	//
	// Если это всё ещё основная нить обработки запроса, то сбрасываем её
	//
	if (*hot_standby == fiber)
		*hot_standby = nil;

	say_debug ("%s: done", __func__);
}

/**
 * @brief Получить полный запрос от клиента через заданное соединение
 *        и запустить обработку запроса в отдельной нити
 *
 * После запуска нити в работу данная нить продолжит слушать запросы от
 * клиента (включая закрытие соединения). Если приходит новый запрос, то
 * процесс передачи локальных данных перезапускается с новыми параметрами.
 */
static void
feeder_recv_req (va_list _ap)
{
	say_debug ("%s: started", __func__);

	//
	// Сокет для обмена данными с родительским процессом (в данной функции
	// используется для решения о том, что делать, если соединение с клиентом
	// завершилось --- завершать весь процесс или только данную нить)
	//
	int pfd = va_arg (_ap, int);

	//
	// Сокет для обмена данными с клиентом
	//
	int cfd = va_arg (_ap, int);

	//
	// Нить обработки запроса клиента (всегда одна на соединение)
	//
	Fiber* hot_standby = nil;

	//
	// Буфер для накопления запроса от клиента
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);
	for (;;)
	{
		//
		// Гарантируем, что у нас всегда есть 4Кб свободной памяти в буфере для
		// приёма данных
		//
		tbuf_ensure (&rbuf, 4096);

		//
		// Ожидаем прихода данных от клиента. Если возникла ошибка или нить
		// прервали, то завершаем работу нити/процесса в зависимости от
		// наличия соединения с родительским процессом
		//
		if (fiber_io_ready (cfd, EV_READ, 0) <= 0)
		{
			say_info ("%s: closing connection", __func__);
			if (hot_standby)
				fiber_cancel (hot_standby);
			close (cfd);
			if (pfd < 0)
				break;
			close (pfd);
			_exit (EXIT_SUCCESS);
		}

		//
		// Загружаем данные в буфер
		//
		ssize_t r = tbuf_recv (&rbuf, cfd);
		//
		// Если просьба повторить приём данных
		//
		if ((r < 0) && ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR)))
			continue;

		//
		// Если ошибка или было закрыто соединение с клиентом, то завершаем
		// работу нити/процесса в зависимости от наличия соединения с
		// родительским процессом
		//
		if (r <= 0)
		{
			say_sysinfo ("%s: closing connection, tbuf_recv", __func__);
			if (hot_standby)
				fiber_cancel (hot_standby);
			close (cfd);
			if (pfd < 0)
				break;
			close (pfd);
			_exit (EXIT_SUCCESS);
		}

		//
		// Если получен корректный запрос, то запускаем отправку данных клиенту,
		// иначе продолжаем ожидание данных от клиента
		//
		struct iproto* req = iproto_parse (&rbuf);
		if (req)
		{
			if (hot_standby)
				fiber_cancel (hot_standby);
			fiber_create ("feeder/hot_standby", feeder_hot_standby, &hot_standby, cfd, req);
			fiber_gc ();
		}
	}
	palloc_unregister_gc_root (fiber->pool, &rbuf);

	say_debug ("%s: done", __func__);
}

/**
 * @brief Нить запуска обработки запросов
 *
 * Может запускаться как в отдельном процессе, так и в основном процессе.
 * Если запускается в отдельном процессе, то становится основным циклом
 * обработки событий. Если запускается в основном процессе, то просто
 * настраивает сокет, запускает нить обработки запросов от клиента и
 * завершается.
 *
 * @param[in] _pfd десктиптор для взаимодействия с родительским процессом
 * @param[in] _cfd дескриптор соединения с клиентом, переведённый в неблокирующий
 *                 режим
 */
static int
feeder_worker (int _pfd, int _cfd, void* _data _unused_, int _len _unused_)
{
	assert (((_pfd < 0) && (fiber != sched)) || ((_pfd >= 0) && (fiber == sched)));

	//
	// Сообщаем в лог о параметрах запуска (если данная функция запущена в
	// отдельном процессе, то об этом сообщит spawner)
	//
	if (_pfd < 0)
		say_info ("%s: run as part of main octopus process", __func__);

	//
	// Параметры клиента
	//
	char peer_name[] = "<unknown>\0\0\0\0\0\0\0\0\0\0\0\0\0";
	{
		struct sockaddr_in addr;
		socklen_t addrlen = sizeof (addr);
		if (getpeername (_cfd, (struct sockaddr *)&addr, &addrlen) != -1)
		{
			const char* name = sintoa (&addr);
			if (name)
				strcpy (peer_name, name);
		}
	}

	//
	// Сообщаем о клиенте в лог
	//
	say_info ("%s: connect peer:%s", __func__, peer_name);

	//
	// Запускаем нить обработки запросов клиента
	//
	fiber_create ("feeder/recv_req", feeder_recv_req, _pfd, _cfd);

	//
	// Если данная функция запущена в отдельном процессе, то она становится
	// основным обработчиком событий, иначе завершается запустив обработчик
	// входящих запросов от клиента
	//
	if (_pfd >= 0)
	{
		//
		// Если данная функция была запущена в другом процессе, то меняем
		// его наименование в таблице процессов
		//
		title ("%s", peer_name);

		//
		// Настраиваем мониторинг соединения с родительским процессом на
		// случай если он упадёт или завершится
		//
		ev_io pio = { .coro = 0 };
		ev_io_init (&pio, (void*)feeder_parent_eof_monitor, _pfd, EV_READ);
		ev_io_start (&pio);

		//
		// Уходим в основной цикл обработки событий, который никогда не
		// завершится
		//
		ev_run (0);
	}

	return EXIT_SUCCESS;
}

/**
 * @brief Очередь сокетов для запуска feeder'ов
 *
 * Очередь глобальная, но управляет ею нить запуска дочерних процессов.
 */
static struct tbuf* g_feeder_spawn_queue = NULL;

/**
 * @brief Нить для запуска дочерних процессов feeder'ов
 */
static Fiber* g_feeder_spawn_fb = nil;

/**
 * @brief Сообщение для запуска обработки очереди
 */
static const char* spawn_msg = "feeder/spawn";

/**
 * @brief Нить запуска feeder'ов в дочерних процессах
 *
 * Поскольку используемая процедура spawn_child сериализует обращение к
 * процессу-шаблону то запускать множество нитей здесь нет смысла.
 */
static void
feeder_spawn_fb (va_list _ap _unused_)
{
	//
	// Очередь распределяется на стеке
	//
	struct tbuf spawn_queue = TBUF (NULL, 0, fiber->pool);
	//
	// Но делается доступной глобально
	//
	g_feeder_spawn_queue = &spawn_queue;
	//
	// Регистрируем запуск нити
	//
	g_feeder_spawn_fb = fiber;

	//
	// Данный обработчик работает бесконечно
	//
	palloc_register_gc_root (fiber->pool, g_feeder_spawn_queue, tbuf_gc);
	for (;;)
	{
		if (tbuf_len (g_feeder_spawn_queue) == 0)
		{
			//
			// Перед тем как встать на ожидание освобождаем память нити
			//
			fiber_gc ();

			//
			// Встаём на ожидании новых данных
			//
			void* w = yield ();
			assert (w == (void*)spawn_msg);
		}

		//
		// Берём очередной дескриптор клиента из очереди, но не вычёркиваем
		// его из неё, так как на этом основана логика снятия данной нити
		// с ожидания
		//
		assert (tbuf_len (g_feeder_spawn_queue) >= sizeof (int));
		int* fd = g_feeder_spawn_queue->ptr;
		assert (*fd >= 0);

		//
		// Передаём сокет для обработки процессу, созданному на основе пустого
		// процесса-шаблона. То есть здесь данный процесс сам не форкается а
		// просто запрашивает об этом процесс-шаблон
		//
		// Здесь мы можем подвиснуть на блокировке в ожидании запуска процесса-
		// обработчика
		//
		struct child child = spawn_child ("feeder/worker", feeder_worker, *fd, NULL, 0);

		//
		// В любом случае закрываем свою копию дескриптора соединения с
		// клиентом (в родительском процессе данный дескриптор больше не
		// нужен) и вычёркиваем его из очереди
		//
		close (*fd);
		read_bytes (g_feeder_spawn_queue, sizeof (int));

		//
		// Если процесс-обработчик успешно запущен, то вешаем на сокет общения
		// с дочерним процессом монитор его наличия, который закроет сокет как
		// только закроется дочерний процесс
		//
		if (child.pid > 0)
		{
			say_info ("WLOG feeder started successfully");

			//
			// Запускаем монитор соединения с дочерним процессом
			//
			if (!fiber_create ("feeder/monitor", feeder_child_eof_monitor, child.fd))
				panic ("%s: can't start feeder eof monitor", __func__);
		}
	}
}

/**
 * @brief Запуск процесса-обработчика на основе пустого процесса-шаблона для
 *        обработки запросов от клиента
 *
 * Отдельная нить не нужна, т.к. spawn_child использует глобальные блокировки
 * wlock/wunlock чтобы выстроить запуск дочерних процессов в очередь.
 */
static void
feeder_spawn_worker (int _cfd)
{
	assert (g_feeder_spawn_queue);
	assert (g_feeder_spawn_fb);
	assert (_cfd >= 0);

	//
	// Помещаем сокет в очередь
	//
	tbuf_append (g_feeder_spawn_queue, &_cfd, sizeof (_cfd));
	//
	// Если это первый сокет в очереди, то сбрасываем нить запуска feeder'ов
	// с ожидания
	//
	if (tbuf_len (g_feeder_spawn_queue) == sizeof (_cfd))
		resume (g_feeder_spawn_fb, (void*)spawn_msg);
}

/**
 * @brief Принять соединение с клиентом
 */
static void
feeder_accept (int _cfd, void* _data _unused_, struct tcp_server_state* _state _unused_)
{
	if (cfg.wal_feeder_spawn != 0)
		feeder_spawn_worker (_cfd);
	else
		feeder_worker (-1, _cfd, NULL, 0);
}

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
		panic ("can't start feeder without snap_dir or wal_dir");

	//
	// Если feeder'ы будут запускаться в отдельных процессах, то стартуем
	// нить их запуска
	//
	if (cfg.wal_feeder_spawn != 0)
		fiber_create ("feeder/spawner", feeder_spawn_fb);

	//
	// Приём соединений с feeder'ом на заданном порту
	//
	fiber_create ("feeder/acceptor", tcp_server, sintoa (wal_feeder), feeder_accept, NULL, NULL);
}

static int
feeder_check_config (struct octopus_cfg* _cfg)
{
	extern void out_warning (int, const char*, ...);

#if CFG_wal_feeder_bind_addr && CFG_wal_feeder_bind_port
	if (_cfg->wal_feeder_bind_addr && (!strchr (_cfg->wal_feeder_bind_addr, ':') && !strchr (_cfg->wal_feeder_bind_addr, '/') && !_cfg->wal_feeder_bind_port))
	{
		out_warning (0, "Option 'wal_feeder_bind_port' is not set");
		return -1;
	}

	if (net_fixup_addr (&_cfg->wal_feeder_bind_addr, _cfg->wal_feeder_bind_port) < 0)
		out_warning (0, "Option 'wal_feeder_bind_addr' is overridden by 'wal_feeder_bind_port'");
#endif

	return 0;
}

static const char* g_feeder_depend_on[] = {"?onlineconf", "spawner", NULL};
static struct tnt_module g_feeder_module =
{
	.name         = "feeder",
	.version      = feeder_version_string,
	.depend_on    = g_feeder_depend_on,
	.init         = feeder_init,
	.check_config = feeder_check_config
};

register_module (g_feeder_module)
register_source ()
