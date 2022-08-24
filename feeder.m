/**
 * @file
 * @brief Реализация модуля отдачи локальных данных по запросу
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/ioctl.h>
#include <sys/types.h>

#include <third_party/crc32.h>

#import <objc.h>
#import <iproto.h>
#import <tbuf.h>
#import <pickle.h>
#import <say.h>
#import <util.h>
#import <fiber.h>

#import <log_io.h>
#import <log_io_reader.h>

#import "feeder_version.h"

/**
 * @brief Обработчик для отправки локальных данных клиенту
 */
@interface Sender : Unknown<RecoverRow>
	{
		/**
		 * @brief Дескриптор соединения с клиентом
		 *
		 * Данный объект им не владеет и не управляет а только использует.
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
	}

	-(Sender*) init_with_fd:(int)_fd req:(const struct iproto*)_req;
	-(int) fd;
	-(u16) mcode;
	-(u32) sync;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(int)_state;
	/** @}*/
@end

/**
 * @brief Монитор закрытия соединения клиентом
 */
static void
eof_monitor (void)
{
	say_info ("client gone, exiting");
	_exit (0);
}

/**
 * @brief Передать данные клиенту
 */
static bool
writef (int _fd, const void* _b, size_t _len)
{
	while (_len > 0)
	{
		ssize_t r = write (_fd, _b, _len);

		if ((r < 0) && (errno == EINTR))
		{
			yield ();
			continue;
		}

		if (r <= 0)
			return false;

		_b   += r;
		_len -= r;
	}

	return true;
}

/**
 * @brief Отправить клиенту ответ
 */
static bool
send_reply (int _fd, u16 _mcode, u32 _sync, u32 _code, u16 _shard_id, u32 _len, const void* _data)
{
	char buf[sizeof (iproto_retcode) + _len];
	void* p = buf;

	struct iproto_retcode* reply = p;
	reply->msg_code = _mcode;
	reply->shard_id = _shard_id;
	reply->data_len = sizeof (*reply) - sizeof (struct iproto) + _len;
	reply->sync     = _sync;
	reply->ret_code = _code;
	p += sizeof (*reply);

	memcpy (p, _data, _len);
	p += _len;

	assert ((p - (void*)buf) == sizeof (buf));
	return writef (_fd, buf, sizeof (buf));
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
				u8          feeder_name_len = read_u8 (&req_data);
				const char* feeder_name     = read_bytes (&req_data, feeder_name_len);
				if (feeder_name[feeder_name_len - 1] != '\0')
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong feeder name:%.*s", (int)feeder_name_len, feeder_name);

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

				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown feeder name:%s", feeder_name);
				break;
			}

			default:
				iproto_raise_fmt (ERR_CODE_WRONG_VERSION, "%s: bad request version:%"PRIu32, __func__, req_ver);
				break;
		}

		if ([reader state] != 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't initialize reader with state:%"PRIu16, [reader state]);
	}
	@catch (IProtoError* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (!send_reply (_fd, _req->msg_code, _req->sync, e->code, _req->shard_id, reason_len, reason))
			say_syserror ("can't send data to client");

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
			say_syserror ("can't send data to client");

		if (reader)
			[reader release];
		[e release];
		return nil;
	}
	@catch (id e)
	{
		static const char unknown[] = "unknown error";
		if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_UNKNOWN_ERROR, _req->shard_id, sizeof (unknown), unknown))
			say_syserror ("can't send data to client");

		if (reader)
			[reader release];
		[e free];
		return nil;
	}

	//
	// Формируем ответ на запрос. В качестве версии пока вне зависимости от
	// формата запроса возвращаем всегда 14-ю
	//
	if (!send_reply (_fd, _req->msg_code, _req->sync, ERR_CODE_OK, _req->shard_id, sizeof (g_version_14), &g_version_14))
	{
		say_syserror ("can't send data to client");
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
	// Интерфейс загрузчика
	//
	id<XLogReader> reader = va_arg (_ap, id<XLogReader>);
	assert (reader);

	//
	// Отправитель данных клиенту
	//
	Sender* sender = va_arg (_ap, Sender*);
	assert (sender);

	//
	// Вычисляем таймаут ожидания новых данных
	//
	ev_tstamp timeout = (cfg.wal_feeder_write_timeout > 0.0) ? cfg.wal_feeder_write_timeout/3.0 : 0;

	//
	// Время между попытками повторить загрузку данных
	//
	ev_tstamp retry_delay = 0.1;

	//
	// Уходим в бесконечный цикл, пока не будет закрыто соединение с клиентом
	// или не возникнет неустранимая ошибка чтения или передачи данных
	//
	while (([reader state]&XLOG_READER_STATE_FAIL) == 0)
	{
		//
		// Если в процессе загрузки записей нас прервали или возник таймаут
		// или ошибка обработки записей
		//
		if ([reader load:sender timeout:timeout] == 0)
		{
			//
			// Явного прерывания возникнуть не должно
			//
			assert (([reader state]&XLOG_READER_STATE_ABORT) == 0);

			//
			// Если вышел таймаут, то отправляем сообщение для поддержки связи с
			// клиентом и снова идём на ожидание данных. Так и будем повторять,
			// пока клиент не закроет связь, не возникнет ошибка или не появятся
			// данные
			//
			if ([reader state] == XLOG_READER_STATE_TIMEOUT)
			{
				if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, nop|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
					break;

				fiber_gc ();
				continue;
			}

			//
			// Если ошибка, возможно, будет исправлена позже
			//
			// При чтении локальных данных такого быть не должно, но для общности кода
			// реализуем обработку и такого состояния
			//
			if ([reader state] == XLOG_READER_STATE_RETRY_LATER)
			{
				//
				// Встаём на задержку перед следующей попыткой загрузки данных.
				// После ожидания заданное время увеличиваем время ожидания, пока
				// оно не достигнет одной минуты если нас постоянно будут просить
				// повторить попытку позже
				//
				say_warn ("%s: wait on RETRY_LATER reader state", __func__);
				fiber_sleep (retry_delay);
				if (retry_delay < 60)
					retry_delay *= 1.15;

				fiber_gc ();
				continue;
			}

			//
			// Это не запрос о повторении загрузки, сбрасываем задержку между
			// повторениями
			//
			retry_delay = 0.1;

			//
			// Во всех остальных случаях завершаем работу загрузчика сообщением
			// об ошибке и выходим. После того как данная нить завершится, feeder
			// будет ждать закрытия соединения со стороны клиента
			//
			static const char msg_err[] = "can't read local wlog, please call admin";
			if (!send_reply ([sender fd], [sender mcode], [sender sync], ERR_CODE_UNKNOWN_ERROR, SHARD_ID_UNDEFINED, sizeof (msg_err), msg_err))
				say_syserror ("can't send data to client");
			break;
		}

		//
		// Иначе мы получили wlog_cut|TAG_SYS
		//
		// Это не прерывает нашу работу, но просто сообщаем клиенту, что очередной
		// пакет записей закончился и снова переходим к ожиданию и загрузке новых
		// данных
		//
		if (![sender recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]])
			break;

		//
		// Каждый цикл загрузки данных полностью подчищаем память нити
		// от мусора
		//
		fiber_gc ();
	}

	[sender release];
	[reader release];
}

@implementation Sender
-(Sender*)
init_with_fd:(int)_fd req:(const struct iproto*)_req
{
	[super init];

	assert (_fd > 0);
	assert (_req->msg_code == MSG_REPLICA);

	m_fd    = _fd;
	m_mcode = _req->msg_code;
	m_sync  = _req->sync;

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

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(int)_source
{
	assert (_row);
	assert (_source == SHARD_ROW_LOCAL);
	(void)_source;

	if (!send_row (m_fd, m_mcode, m_sync, _row))
	{
		say_syserror ("can't send data to client");
		return NULL;
	}

	return _row;
}
@end

/**
 * @brief Обработка запроса
 */
static void
recover_feed_slave (int _fd, const struct iproto* _req)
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
	// Настраиваем мониторинг соединения с клиентом
	//
	ev_io io = { .coro = 0 };
	ev_io_init (&io, (void*)eof_monitor, _fd, EV_READ);
	ev_io_start (&io);

	//
	// Создаём загрузчик данных. Если загрузчик не создался, значит
	// в процессе установления соединения возникла ошибка и она
	// отправлена клиенту. Ничего кроме слежения за состоянием
	// соедиения с клиентом не запускаем и ждём его закрытия
	//
	id<XLogReader> reader = handshake (_fd, _req);
	if (reader && ([reader state] == 0))
	{
		//
		// Создаём отправителя локальных данных клиенту
		//
		Sender* sender = [[Sender alloc] init_with_fd:_fd req:_req];

		//
		// Запускаем нить отправки данных клиенту. После запуска данная нить
		// будет владеть и загрузчиком и отправителем сообщений клиенту
		//
		fiber_create ("feeder/hot_standby", feeder_hot_standby, reader, sender);
	}

	//
	// Запускаем отдельный цикл обработки событий и ждём до закрытия
	// соединения с клиентом
	//
	ev_run (0);
}

/**
 * @brief Получить полный запрос от клиента через заданное
 *        соединение
 */
static struct iproto*
recv_req (int fd)
{
	//
	// Буфер для накопления запроса от клиента
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	//
	// Сразу резервируем блок памяти в 4Кб
	//
	tbuf_ensure (&rbuf, 4096);

	for (;;)
	{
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
		// Если получен корректный запрос, то его и возвращаем. Иначе
		// продолжаем ожидание данных от клиента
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
feeder_worker (int _parent_fd, int _fd, void*, int)
{
	//
	// Закрываем свою сторону пары сокетов для взаимодействия с вызвавшим
	// нас процессом
	//
	close (_parent_fd);

	//
	// Запускаем взаимодействие с клиентом либо передавая ему полный запрос
	// который за нас приняла подсистема iproto, либо полученный от клиента
	// напрямую через сокет
	//
	recover_feed_slave (_fd, recv_req (_fd));

	return 0;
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
	// процесса-шаблона. То есть здесь данный процесс сам не форкается а
	// просто запрашивает об этом процесс-шаблон
	//
	// Здесь мы можем подвиснуть на блокировке в ожидании запуска процесса-
	// обработчика
	//
	struct child child = spawn_child ("feeder/worker", feeder_worker, fd, NULL, 0);

	//
	// В любом случае закрываем свою копию дескриптора
	//
	close (fd);

	//
	// Если процесс-обработчик успешно запущен, то свою сторону переданной нам
	// для взаимодействия с ним пары сокетов можно закрывать
	//
	if (child.pid > 0)
	{
		say_info ("WLOG feeder started successfully");
		close (child.fd);
	}
}

static void
feeder_accept (int _fd, void*, struct tcp_server_state*)
{
	if (cfg.wal_feeder_debug_no_fork)
	{
		recover_feed_slave (_fd, recv_req (_fd));
		close (_fd);
		return;
	}

	fiber_create ("feeder_spawn_worker", feeder_spawn_worker, _fd);
}

static void
init (void)
{
	const struct sockaddr_in* wal_feeder = feeder_bind_addr ();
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

static struct tnt_module mod_feeder =
{
	.name = "Feeder",
	.version = feeder_version_string,
	.init = init
};

register_module (mod_feeder)
register_source ()
