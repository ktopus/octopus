/**
 * @file
 * @brief Реализация модуля отдачи локальных данных по запросу
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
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
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(int)_state;
	/** @}*/
@end

/**
 * @brief Монитор закрытия соединения родительским процессом
 */
static void
parent_eof_monitor (void)
{
	say_info ("%s: parent gone, exiting", __func__);
	_exit (0);
}

/**
 * @brief Монитор закрытия соединения клиентом
 */
static void
client_eof_monitor (void)
{
	say_info ("%s: client gone, exiting", __func__);
	_exit (0);
}

/**
 * @brief Отправить клиенту ответ
 */
static bool
send_reply (int _fd, u16 _mcode, u32 _sync, u32 _code, u16 _sid, u32 _len, const void* _data)
{
	char buf[sizeof (struct iproto_retcode) + _len];
	void* p = buf;

	struct iproto_retcode* reply = p;
	reply->msg_code = _mcode;
	reply->shard_id = _sid;
	reply->data_len = sizeof (*reply) - sizeof (struct iproto) + _len;
	reply->sync     = _sync;
	reply->ret_code = _code;
	p += sizeof (*reply);

	memcpy (p, _data, _len);
	p += _len;

	assert (p == (buf + sizeof (buf)));
	return fiber_write (_fd, buf, sizeof (buf));
}

/**
 * @brief Отправить заданную запись клиенту
 */
static inline bool
send_row (int _fd, u16 _mcode, u32 _sync, const struct row_v14* _row)
{
	return send_reply (_fd, _mcode, _sync, ERR_CODE_OK, _row->shard_id, sizeof (*_row) + _row->len, _row);
}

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

					reader = [[XLogReaderLocal alloc] init_snap_with_lsn:lsn shard:_req->shard_id ssn:ssn];
					break;
				}

				else if (strcmp (feeder_name, "wlog_lsn") == 0)
				{
					u64 lsn = read_u64 (&req_data);
					if (lsn == 0)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "lsn is undefined");

					reader = [[XLogReaderLocal alloc] init_wlog_with_lsn:lsn shard:_req->shard_id];
					break;
				}

				else if (strcmp (feeder_name, "wlog_scn") == 0)
				{
					u64 scn = read_u64 (&req_data);
					if (_req->shard_id >= MAX_SHARDS)
						iproto_raise_fmt (ERR_CODE_WRONG_NUMBER, "shard id:%"PRIu16" out of range [0, %"PRIu16"[", _req->shard_id, MAX_SHARDS);

					reader = [[XLogReaderLocal alloc] init_wlog_with_scn:scn shard:_req->shard_id];
					break;
				}

				else if (strcmp (feeder_name, "wlog_scns") == 0)
				{
					if (_req->shard_id != SHARD_ID_UNDEFINED)
						iproto_raise_fmt (ERR_CODE_WRONG_NUMBER, "shard id must be undefined (got:%"PRIu16")", _req->shard_id);

					u16 scount = read_u16 (&req_data);
					if (scount == MAX_SHARDS)
					{
						reader = [[XLogReaderLocal alloc] init_wlog_with_scns:(u64*)read_bytes (&req_data, sizeof (u64)*scount)];
					}
					else
					{
						u64 scns[MAX_SHARDS];
						memset (scns, 0, sizeof (scns));
						for (u16 i = 0; i < scount; ++i)
						{
							u16 sid = read_u16 (&req_data);
							u64 scn = read_u64 (&req_data);

							scns[sid] = scn;
						}

						reader = [[XLogReaderLocal alloc] init_wlog_with_scns:scns];
					}
					break;
				}

				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown feeder name:%s", feeder_name);
				break;
			}

			default:
				iproto_raise_fmt (ERR_CODE_WRONG_VERSION, "%s: bad request version:%"PRIu32, __func__, req_ver);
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
		if (!send_reply (_fd, _req->msg_code, _req->sync, e->code, _req->shard_id, reason_len, reason))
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
		if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_UNKNOWN_ERROR, _req->shard_id, reason_len, reason))
			say_syserror ("%s: can't send data to client", __func__);

		if (reader)
			[reader release];
		[e release];
		return nil;
	}
	@catch (id e)
	{
		static const char unknown[] = "unknown error";
		if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_UNKNOWN_ERROR, _req->shard_id, sizeof (unknown), unknown))
			say_syserror ("%s: can't send data to client", __func__);

		if (reader)
			[reader release];
		[e free];
		return nil;
	}

	//
	// Формируем ответ на запрос
	//
	if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_OK, _req->shard_id, sizeof (g_version_14), &g_version_14))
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
 * @brief Основной цикл отправки записей
 */
static void
feeder_hot_standby (va_list _ap)
{
	//
	// Сокет для обмена данными с клиентом
	//
	int fd = va_arg (_ap, int);

	//
	// Запрос от клиента
	//
	const struct iproto* req = va_arg (_ap, const struct iproto*);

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
		// в журнале
		//
		ev_tstamp timeout = -1.0;

		//
		// Уходим в бесконечный цикл, пока не будет закрыто соединение с клиентом
		// или не возникнет неустранимая ошибка чтения или передачи данных
		//
		while (([reader state]&XLOG_READER_STATE_FAIL) == 0)
		{
			//
			// Если в процессе загрузки данных с лидера, возникло прервание по
			// таймауту, ощибке или запросу
			//
			if (![reader load:sender timeout:((timeout < 0.0) ? 0.001 : timeout)])
			{
				//
				// Явного прерывания загрузки возникнуть не должно, так же как
				// и запроса на повторную загрузку через какое-то время (локальный
				// загрузчик такое состояние никогда не выставляет)
				//
				assert (([reader state]&(XLOG_READER_STATE_ABORT|XLOG_READER_STATE_RETRY_LATER)) == 0);

				//
				// Вышел таймаут ожидания новых данных
				//
				if ([reader state] == XLOG_READER_STATE_TIMEOUT)
				{
					//
					// Первый раз при истечении таймаута отправляем wlog_cut|TAG_SYS
					//
					if (timeout < 0.0)
					{
						if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
							break;
					}
					//
					// Иначе отправляем nop|TAG_SYS для поддержки канала связи
					//
					// FIXME: логика работы log_io_reader.m:reader_load такова,
					//        что отправка nop|TAG_SYS сбрасывает загрузчик данных
					//        с таймаута, но не прерывает ожидания данных. Таким
					//        образом установленный на загрузчике таймаут никогда
					//        не сработает, если работает фидер. То есть если в
					//        фидере не будут появляться данные по шарду, то
					//        ожидание на загрузчике никогда не завершаться.
					//        Именно поэтому первый раз всегда отправляем
					//        wlog_cut|TAG_SYS, чтобы загрузчик мог отреагировать
					//        на отсутствие данных для загрузки
					//
					else
					{
						if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
							break;
					}

					//
					// Все последующие таймауты равны половине периода рассылки
					// HB-сообщения
					//
					timeout = cfg.nop_hb_delay/2;

					//
					// Чистим память нити и переходим к ожиданию новых данных
					//
					fiber_gc ();
					continue;
				}

				//
				// Во всех остальных случаях завершаем работу загрузчика сообщением
				// об ошибке и выходим. После того как данная нить завершится, feeder
				// будет ждать закрытия соединения со стороны клиента
				//
				static const char msg_err[] = "can't read local wlog, please call admin";
				if (!send_reply ([sender fd], [sender mcode], [sender sync], ERR_CODE_UNKNOWN_ERROR, SHARD_ID_UNDEFINED, sizeof (msg_err), msg_err))
					say_syserror ("can't send data to client");
				say_error ("%s: %s", __func__, msg_err);
				break;
			}

			//
			// Загрузчик сообщил, что у него больше нет данных для отправки. Отправляем
			// wlog_cut|TAG_SYS клиенту. При этом из непрерывной последовательности
			// wlog_cut|TAG_SYS реально отправится только первый. nop|TAG_SYS данную
			// последовательность не прерывает (то если был отправлен wlog_cut|TAG_SYS
			// и после этого был отправлен nop|TAG_SYS, то повторно wlog_cut|TAG_SYS
			// не отправляется)
			//
			if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
				break;

			//
			// Загрузчик может здесь вернуть управление прочитав весь журнал, но
			// не отправив ничего клиенту из-за фильтра на данные. wlog_cut|TAG_SYS
			// мы тоже не отправляем, так как уже ранее его отправляли. Поэтому
			// проверяем задержку отправки данных сами, чтобы поддержать канал связи
			//
			if ((ev_now () - [sender sended]) > timeout)
			{
				if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
					break;
			}

			//
			// Все последующие таймауты равны половине периода рассылки
			// HB-сообщения
			//
			timeout = cfg.nop_hb_delay/2;

			//
			// Каждый цикл загрузки данных полностью подчищаем память нити от
			// мусора
			//
			fiber_gc ();
		}

		[sender release];
		[reader release];
	}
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
recover_row:(const struct row_v14*)_row source:(int)_source
{
	assert (_row);
	assert (_source == SHARD_ROW_LOCAL);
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
		if (!send_row (m_fd, m_mcode, m_sync, _row))
		{
			say_syserror ("can't send data to client");
			return NULL;
		}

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

	return _row;
}
@end

/**
 * @brief Обработка запроса
 */
static void
recover_feed_slave (int _pfd, int _fd, const struct iproto* _req)
{
	//
	// Сообщаем в лог о параметрах клиента
	//
	{
		struct sockaddr_in addr;
		socklen_t addrlen = sizeof (addr);
		const char* peer_name = "<unknown>";
		if (getpeername (_fd, (struct sockaddr *)&addr, &addrlen) != -1)
			peer_name = sintoa (&addr);
		say_info ("connect peer:%s", peer_name);
		title ("feeder_handler/%s", peer_name);
	}

	//
	// Настраиваем мониторинг соединения с родительским процессом
	//
	ev_io pio = { .coro = 0 };
	if (_pfd >= 0)
	{
		ev_io_init (&pio, (void*)parent_eof_monitor, _pfd, EV_READ);
		ev_io_start (&pio);
	}

	//
	// Настраиваем мониторинг соединения с клиентом
	//
	ev_io cio = { .coro = 0 };
	ev_io_init (&cio, (void*)client_eof_monitor, _fd, EV_READ);
	ev_io_start (&cio);

	//
	// Запускаем нить общения с клиентом
	//
	fiber_create ("feeder/hot_standby", feeder_hot_standby, _fd, _req);

	//
	// Запускаем отдельный цикл обработки событий и ждём до закрытия
	// соединения с клиентом
	//
	ev_run (0);
}

/**
 * @brief Получить полный запрос от клиента через заданное соединение
 */
static struct iproto*
recv_req (int fd)
{
	//
	// Буфер для накопления запроса от клиента
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	for (;;)
	{
		//
		// Гарантируем, что у нас всегда есть 4Кб свободной памяти в буфере для
		// приёма данных
		//
		tbuf_ensure (&rbuf, 4096);

		//
		// Ожидаем прихода данных от клиента
		//
		ssize_t r = tbuf_recv (&rbuf, fd);

		//
		// Если просьба повторить приём данных
		//
		if ((r < 0) && (errno == EINTR))
			continue;

		//
		// Если ошибка, то закрываем процесс взаимодействия с клиентом
		//
		if (r <= 0)
		{
			say_syserror ("closing connection, recv");
			_exit (EXIT_SUCCESS);
		}

		//
		// Если получен корректный запрос, то его и возвращаем. Иначе продолжаем
		// ожидание данных от клиента
		//
		struct iproto* req = iproto_parse (&rbuf);
		if (req)
			return req;
	}
}

/**
 * @brief Обработчик запросов
 *
 * Запускается в отдельном пустом процессе.
 */
static int
feeder_worker (int _pfd, int _fd, void* UNP(_data), int UNP(_len))
{
	//
	// Запускаем взаимодействие с клиентом передавая ему полный запрос,
	// полученный от клиента
	//
	recover_feed_slave (_pfd, _fd, recv_req (_fd));

	return 0;
}

/**
 * @brief Монитор закрытия соединения дочерним процессом
 */
static void
feeder_eof_monitor (va_list _ap)
{
	int ffd = va_arg (_ap, int);

	fiber_io_ready (ffd, EV_READ, 0);
	say_info ("%s: feeder gone, closing it's socket", __func__);

	close (ffd);
}

/**
 * @brief Запуск процесса-обработчика на основе пустого процесса-шаблона для
 *        обработки запросов от клиента
 *
 * Обрабатывать запросы к фидеру по одному соединению мы не можем, так как
 * запросы к feeder'у являются запросами с глобальным состоянием, которое
 * влияет на состав всех данных, передаваемых по одному соединению. Поэтому
 * на каждый запрос мы запускаем отдельный процесс. Поскольку никаких данных
 * кроме глобальных каталогов и дескриптора для взаимодействия с клиентом
 * этим процессам не нужно, то запускаем эти процессы на основе пустого
 * процесса-шаблона, запущенного в начале программы с минимумом данных.
 *
 * Для передачи нужна отдельная нить, т.к. spawn_child использует глобальные
 * блокировки wlock/wunlock и может заблокировать всю программу.
 */
static void
feeder_spawn_worker (va_list _ap)
{
	//
	// Сокет для работы с клиентом
	//
	int fd = va_arg (_ap, int);
	assert (fd > 0);

	//
	// Дополнительно настраиваем сокет
	//
	struct timeval tm = { .tv_sec = cfg.wal_feeder_write_timeout, .tv_usec = 0 };
	setsockopt (fd, SOL_SOCKET, SO_RCVTIMEO, &tm, sizeof (tm));
	setsockopt (fd, SOL_SOCKET, SO_SNDTIMEO, &tm, sizeof (tm));

	int opt = 0;
	if (ioctl (fd, FIONBIO, &opt) < 0)
		say_syserror ("ioctl");

	//
	// Передаём сокет для обработки процессу, созданному на основе пустого
	// процесса-шаблона. То есть здесь данный процесс сам не форкается а просто
	// запрашивает об этом процесс-шаблон
	//
	// Здесь мы можем подвиснуть на блокировке в ожидании запуска процесса-
	// обработчика
	//
	struct child child = spawn_child ("feeder/worker", feeder_worker, fd, NULL, 0);

	//
	// В любом случае закрываем свою копию дескриптора соединения с клиентом
	//
	close (fd);

	//
	// Если процесс-обработчик успешно запущен, то свою сторону переданной нам
	// для взаимодействия с ним пары сокетов можно закрывать
	//
	if (child.pid > 0)
	{
		say_info ("WLOG feeder started successfully");

		//
		// Запускаем монитор фидера
		//
		if (!fiber_create ("feeder/monitor", feeder_eof_monitor, child.fd))
			panic ("%s: can't start feeder eof monitor", __func__);
	}
}

static void
feeder_accept (int _fd, void* UNP(_data), struct tcp_server_state* UNP(_state))
{
	if (cfg.wal_feeder_debug_no_fork)
	{
		recover_feed_slave (-1, _fd, recv_req (_fd));
		close (_fd);
		return;
	}

	fiber_create ("feeder_spawn_worker", feeder_spawn_worker, _fd);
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

	if ((cfg.wal_dir == NULL) || (cfg.snap_dir == NULL))
		panic ("can't start feeder without snap_dir or wal_dir");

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

static const char* g_feeder_depend_on[] = {"spawner", "onlineconf", NULL};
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
