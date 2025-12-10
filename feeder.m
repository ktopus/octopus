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
#include <net.h>
#include <net_buf.h>

#include <log_io.h>
#include <log_io_reader.h>
#include <log_io_rpool.h>
#include <log_io_recovery.h>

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
 * @brief Немедленно и с ожиданием завершения операции отправить клиенту ответ
 */
static int
send_reply (int _cfd, u32 _rcode, u16 _sid, u32 _len, const void* _data)
{
	assert (_cfd >= 0);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	struct iproto_retcode reply;
	memset (&reply, 0, sizeof (reply));
	reply.msg_code = MSG_REPLICA;
	reply.shard_id = _sid;
	reply.data_len = sizeof (reply) - sizeof (struct iproto) + _len;
	reply.sync     = 0;
	reply.ret_code = _rcode;

	struct iovec iov[] = {{&reply, sizeof (reply)}, {(void*)_data, _len}};
	return fiber_writev (_cfd, iov, nelem (iov), 0.0);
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
		 * @brief Буфер для накопления отправляемых данных
		 *
		 * Все попытки сделать так чтобы в режиме POR при максимальной
		 * загрузке лидера фолловер всё же успевал читать данные упёрлись
		 * в wal_rescan_interval. Если клиент или несколько клиентов
		 * пишут данные параллельно в несколько потоков, то скорость
		 * записи данных лидером у меня на машине получается на столько
		 * высокой что feeder просто не успевает все их прочитать и
		 * отправить даже с учётом буферизации.
		 */
		net_wbuf m_wbuf;

		/**
		 * @brief Событие для отправки данных клиенту
		 */
		ev_io m_wbuf_ev;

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
	}

	-(Transmitter*) init_with_fd:(int)_cfd;
	-(id) free;
	-(ev_tstamp) tm;
	-(bool) send_reply:(u32)_rcode sid:(u16)_sid len:(u32)_len data:(const void*)_data;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_state;
	/** @}*/
@end

@implementation Transmitter
/**
 * @brief Отправка данных из буфера клиенту
 *
 * Ошибки отправки данных клиенту будет обрабатывать код feeder_connect
 */
static inline void
transmitter_send_wbuf (Transmitter* _self)
{
	assert (_self);

	net_wbuf_writev (_self->m_cfd, &_self->m_wbuf);
	if (_self->m_wbuf.bytes == 0)
		ev_io_stop (&_self->m_wbuf_ev);
}

/**
 * @brief Отправка данных из буфера клиенту по готовности сокета
 */
static void
transmitter_send_wbuf_ev (ev_io* _ev, int _events _unused_)
{
	assert (_ev);

	transmitter_send_wbuf (container_of (_ev, Transmitter, m_wbuf_ev));
}

/**
 * @brief Отправить клиенту произвольный iproto ответ через буфер
 */
static bool
transmitter_send_reply (Transmitter* _self, u32 _rcode, u16 _sid, u32 _len, const void* _data)
{
	assert (_self);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	//
	// Тормозим отправку данных клиенту если они не успевают отправляться иначе
	// журнал будет бесконтрольно засасываться в память. Особенно это актуально
	// при начальной загрузки шардов, если качаются большие снапшоты и файлы
	// журналов и сразу для нескольких клиентов
	//
	// На готовность сокета к записи данных не проверяем, это дело функции
	// отправки данных из буфера
	//
	if (_self->m_wbuf.bytes > cfg.output_high_watermark)
	{
		say_info ("%s: output buffer overflow %d(%d), temporarely stop "
				  "reading data for %s", __func__, _self->m_wbuf.bytes,
				  cfg.output_high_watermark, net_fd_name (_self->m_cfd));

		//
		// Ждём снижения данных в буфере
		//
		while (_self->m_wbuf.bytes > cfg.output_low_watermark)
		{
			//
			// При прерывании нити чтения записей из журнала не подвисаем в
			// бесконечном цикле. Ждём по сигналу готовности сокета клиента
			// для записи, пока сокет не готов что-либо проверять нет смысла.
			// Это может быть эффективнее нежели постоянно крутиться в цикле
			// с ожиданием по времени
			//
			if (fiber_io_ready (_self->m_cfd, EV_WRITE, 0.0) != EV_WRITE)
				return false;
		}

		say_info ("%s: output buffer underflow %d(%d), continue reading "
				  "data for %s", __func__, _self->m_wbuf.bytes, cfg.output_low_watermark,
				  net_fd_name (_self->m_cfd));
	}

	//
	// Размещаем заданный ответ в буфере
	//
	struct iproto_retcode* reply = net_wbuf_add_alloc (&_self->m_wbuf, sizeof (struct iproto_retcode) + _len);
	reply->msg_code = MSG_REPLICA;
	reply->shard_id = _sid;
	reply->data_len = sizeof (reply->ret_code) + _len;
	reply->sync     = 0;
	reply->ret_code = _rcode;
	if (_data && (_len > 0))
		memcpy (reply->data, _data, _len);

	//
	// Запускаем отправку буфера клиенту
	//
	ev_io_start (&_self->m_wbuf_ev);
	return true;
}

/**
 * @brief Отправить запись клиенту как iproto ответ
 */
static inline bool
transmitter_send_row (Transmitter* _self, const struct row_v14* _row)
{
	assert (_self);
	assert (_row);

	return transmitter_send_reply (_self, ERR_CODE_OK, _row->shard_id, sizeof (*_row) + _row->len, _row);
}

-(Transmitter*)
init_with_fd:(int)_cfd
{
	[super init];

	assert (_cfd >= 0);

	m_cfd = _cfd;
	m_lsn = 0;
	m_tag = TAG_TYPE_INVALID;
	m_tm  = 0;

	net_wbuf_init (&m_wbuf);
	ev_io_init    (&m_wbuf_ev, transmitter_send_wbuf_ev, _cfd, EV_WRITE);

	return self;
}

-(id)
free
{
	transmitter_send_wbuf (self);
	ev_io_stop (&m_wbuf_ev);
	net_wbuf_destroy (&m_wbuf);

	return [super free];
}

-(ev_tstamp)
tm
{
	return m_tm;
}

-(bool)
send_reply:(u32)_rcode sid:(u16)_sid len:(u32)_len data:(const void*)_data
{
	return transmitter_send_reply (self, _rcode, _sid, _len, _data);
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
	// Не смотря на то, что через одно и то же соединение могут отправляться
	// данные по нескольким шардам здесь проверку шарда не делаем, так как
	// lsn записей для разных шардов не могут совпадать. При этом lsn для
	// wlog_cut совпадает всегда (0)
	//
	if ((m_lsn != _row->lsn) || (m_tag != _row->tag) || (_row->tag != (wlog_cut|TAG_TYPE_SYS)))
	{
		//
		// Отправляем запись клиенту. Здесь нить может встать на ожидание
		// освобождения буфера и быть прервана
		//
		if (!transmitter_send_row (self, _row))
			return NULL;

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
					struct wlog_state* wstate = decode_wstate (_req->shard_id_full, &req_data);
					[_reader restart_with_wstate:wstate];

					say_info ("%s: /%s?shard=%"PRIu16"&lsn=%"PRIu64"&scount=%"PRIu16", "
							  "found lsn=%"PRIu64, __func__, feeder, _req->shard_id_full,
							  wstate->lsn, [_reader scount], [_reader wstate]->lsn);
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
		if (send_reply (_fd, [e code], _req->shard_id_full, reason_len, reason) <= 0)
			say_syserror ("%s: can't send error:'%s' to client", __func__, reason);
		[e release];
		return false;
	}
	@catch (Error* e)
	{
		const char* reason     = [e reason];
		u32         reason_len = strlen (reason) + 1;
		if (send_reply (_fd, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, reason_len, reason) <= 0)
			say_syserror ("%s: can't send error:'%s' to client", __func__, reason);
		[e release];
		return false;
	}
	@catch (...)
	{
		static const char unknown[] = "unknown error";
		if (send_reply (_fd, ERR_CODE_UNKNOWN_ERROR, _req->shard_id_full, sizeof (unknown), unknown) <= 0)
			say_syserror ("%s: can't send error:'%s' to client", __func__, unknown);
		return false;
	}

	//
	// В качестве подтверждения принятия запроса отправляем клиенту
	// номер версии данных, которые будут ему отправляться. Если не
	// удалось то предупреждение, так как клиент мог сам закрыть
	// соединение
	//
	if (send_reply (_fd, ERR_CODE_OK, _req->shard_id_full, sizeof (g_version_14), &g_version_14) <= 0)
	{
		say_syswarn ("%s: can't send version:%"PRIu32" to client", __func__, g_version_14);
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
	// Первый раз таймаут ожидания данных равен минимальному времени, чтобы
	// как можно быстрее отправить wlog_cut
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

					say_error ("%s: %s", __func__, msg_err);
					[transmit send_reply:ERR_CODE_UNKNOWN_ERROR sid:SHARD_ID_UNDEFINED len:sizeof (msg_err) data:msg_err];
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
			// сообщение для поддержки канала связи но только если нить не
			// прервана. Если нить прервана, то что-то отправлять нет смысла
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
 * @brief Максимальный размер запроса
 */
#define MAX_REQ_SIZE ((int)sizeof (u8) + UINT8_MAX + (int)sizeof (struct wlog_state))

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
			const char* name = sintoa (&addr, NULL);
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
	while (reader.reader)
	{
		//
		// Принимаем данные от клиента
		//
		ssize_t r = fiber_recv (cfd, &rbuf, 0.0);
		if (r <= 0)
		{
			if ((r == -1) && !fiber_is_cancelled (fiber))
				say_info ("%s: client '%s' is gone, close connection", __func__,
						  peer);

			rpool_free (&reader);
			break;
		}

		//
		// Пропускаем все полные запросы до последнего, поскольку загрузка
		// все равно будет настроена по последнему запросу
		//
		// Это не позволит диагностировать ошибки во всех запросах, зато
		// гораздо эффективнее, например, при старте инстансов, когда могут
		// массово идти запросы на дополнительные шарды, причём вразнобой и
		// не нужно реагировать на все. Причём ошибки в запросе это проблема
		// разработчика, а вот старт, это штатная ситуация. А ошибки загрузчика
		// и на последнем запросе будут корректно диагностированы
		//
		// Поскольку безопасники периодически сканируют нас присылая всякий
		// мусор то всё же определённую проверку на валидность запросов здесь
		// делаем
		//
		struct iproto* req = NULL;
		while (iproto_peek (&rbuf))
		{
			//
			// Размер запроса
			//
			int sz = iproto_size (iproto_peek (&rbuf));

			//
			// Размер запроса определить невозможно
			//
			if (sz < 0)
			{
				say_error ("%s: incoming message exceed max size limit, close "
						   "connection from '%s'", __func__, peer);

				rpool_free (&reader);
				break;
			}

			//
			// Запрос превышает максимально возможный размер
			//
			if (sz > MAX_REQ_SIZE)
			{
				say_error ("%s: incoming message exceed size limit %i (%i), close "
						   "connection from '%s'", __func__, sz, MAX_REQ_SIZE, peer);

				rpool_free (&reader);
				break;
			}

			//
			// Извлекаем запрос из буфера
			//
			req = iproto_get (&rbuf);
		}

		//
		// Если есть входящий запрос и обработка запросов от клиента не
		// остановлена на шаге получения запроса из буфера
		//
		if (reader.reader && req)
		{
			//
			// Останавливаем нить чтения/отправки данных, так как нужно
			// отменить ожидание данных если нить вышла на него в процессе
			// загрузки. Сам загрузчик при этом не удаляем, просто его
			// перенастроим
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
				say_warn ("%s: wrong request from '%s' or can't send reply, stop recovery", __func__, peer);
				continue;
			}

			//
			// Если прислан запрос, который полностью зафильтровал все шарды,
			// то останавливаем отправку данных и переходим на ожидание новых
			// запросов от клиента
			//
			if ([reader.reader scount] == 0)
			{
				say_warn ("%s: no shards for '%s' requested, stop recovery", __func__, peer);
				continue;
			}

			//
			// Запускаем нить отправки данных клиенту. Если нить не запустилась,
			// то это невосстановимая ошибка, паникуем
			//
			assert (!reader.hot_standby);
			if (!fiber_create ("feeder/hot_standby", feeder_hot_standby, fiber, &reader, cfd))
				panic ("%s: '%s' can't start recovery fiber", __func__, peer);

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
	// Нить может сразу завершиться если какой-то левый клиент подключится и
	// сразу уйдёт. В этом случае будет зафиксировано закрытие соединения и
	// нить сразу завершится не возвращая управление по yield. На такое
	// поведение ругаемся, но в принципе ничего страшного (это могут быть
	// происки ИБ, сканирующей открытые порты)
	//
	if (!fiber_create ("feeder/connect", feeder_connect, _pfd, _cfd))
		say_warn ("%s: can't start client service or client is immediately gone",
				  __func__);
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
		if (r < 0)
		{
			if (errno == EINTR)
				continue;

			if ((errno == EAGAIN) || (errno == EWOULDBLOCK))
			{
				if (fiber_io_ready (_sock, EV_READ, 0) <= 0)
					return -1;
				continue;
			}
		}

		return -1;
	}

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
	assert ((_pfd >= 0) && fiber_is_sched ());

	//
	// Меняем наименование в таблице процессов
	//
	title ("%i", getpid ());

	//
	// Доинициализация необходимых для работы в отдельном процессе модулей,
	// так как при создании spawner-процесса была выполнена только минимальная
	// инициализация
	//
	module_init (module ("net/buf"));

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
	if (!fiber_create ("feeder/monitor/parent", feeder_monitor_parent, _pfd))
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
	if (smin && (!sfree || ((int)smin->clients < cfg.wal_feeder_clients)))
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
		while (tbuf_len (&rbuf) >= (int)sizeof (u32))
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
			void* w = fiber_yield ();
			assert (w == (void*)spawn_msg);
			(void)w;
			g_feeder_spawn_fb = nil;
		}

		//
		// Берём очередной дескриптор клиента из очереди
		//
		assert (tbuf_len (&g_feeder_spawn_queue) >= (int)sizeof (int));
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
			ssize_t r = sendfd (sf->feeder.fd, cfd, iov, nelem (iov));
			if (r <= 0)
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
				if (!fiber_create ("feeder/monitor/child", feeder_monitor_child, sf))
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
	// используем fiber_resume, а не fiber_wake
	//
	if (g_feeder_spawn_fb)
		fiber_resume (g_feeder_spawn_fb, (void*)spawn_msg);
}

/**
 * @brief Принять соединение с клиентом
 */
static void
feeder_accept (int _cfd, void* _data _unused_)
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
	if (!cfg.wal_dir || !cfg.snap_dir)
		panic ("%s: can't start feeder without snap_dir or wal_dir is set", __func__);

	if (!feeder_bind_addr (&cfg, NULL))
		say_info ("WLOG feeder is disabled");
}

/**
 * @brief Перезапуск модуля
 */
static void
feeder_restart (void)
{
	//
	// Запуск фидера выполняется только когда данный процесс находится
	// в нормальном или одном из standby/{local, remote} режимах или
	// если octopus запущен только как процесс, принимающий соединения
	// на отдачу журнала
	//
#if CFG_wal_feeder_standalone
	if (!cfg.wal_feeder_standalone)
	{
#endif
		switch (rcvr_mode ())
		{
			case RCVR_MODE_PRIMARY:
			case RCVR_MODE_STANDBY_LOCAL:
			case RCVR_MODE_STANDBY_REMOTE:
				break;

			default:
				return;
		}
#if CFG_wal_feeder_standalone
	}
#endif

	//
	// Если фидеры будут запускаться в отдельных процессах, то стартуем
	// нить их запуска
	//
	static Fiber* g_feeder_spawner = nil;
	if (!g_feeder_spawner && (cfg.wal_feeder_spawn != 0))
		g_feeder_spawner = fiber_create ("feeder/spawner", feeder_spawner);

	//
	// Запуск приёма соединений с фидером на заданном порту
	//
	static Fiber* g_feeder_acceptor = nil;
	if (!g_feeder_acceptor)
	{
		const struct sockaddr_in* wal_feeder = feeder_bind_addr (&cfg, NULL);
		if (wal_feeder)
		{
			char buf[22] = {0};
			g_feeder_acceptor = fiber_create ("feeder/acceptor", tcp_acceptor,
											  sintoa (wal_feeder, buf), feeder_accept,
											  NULL);
			if (!g_feeder_acceptor)
				panic ("%s: can't start feeder acceptor", __func__);
		}
	}
}

/**
 * @brief Проверка конфигурации
 */
static int
feeder_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

#if CFG_wal_feeder_bind_addr && CFG_wal_feeder_bind_port
	if (_new->wal_feeder_bind_addr && (!strchr (_new->wal_feeder_bind_addr, ':') && !strchr (_new->wal_feeder_bind_addr, '/') && !_new->wal_feeder_bind_port))
	{
		say_error ("%s: option 'wal_feeder_bind_port' is not set", __func__);
		++errors;
	}

	if (net_fixup_addr (&_new->wal_feeder_bind_addr, _new->wal_feeder_bind_port) < 0)
		say_warn ("%s: option 'wal_feeder_bind_addr' is overridden by 'wal_feeder_bind_port'", __func__);
#endif

	if (_new->wal_feeder_timeout < 15.0)
	{
		say_error ("%s: wal_feeder_exit_timeout can't be less than 15 seconds (%0.3f)",
				   __func__, _new->wal_feeder_timeout);
		++errors;
	}

	if (_new->wal_feeder_clients < 1)
	{
		say_error ("%s: wal_feeder_exit_timeout can't be less than 15 seconds (%d)",
				   __func__, _new->wal_feeder_clients);
		++errors;
	}

	return errors;
}

/**
 * @brief Инициализация модуля feeder
 *
 * Данная инициализация выполняется только в рамках основного процесса octopus.
 * Часть feeder, запускаемая через spawner, выполняет собственную инициализацию.
 */
static struct tnt_module g_feeder_module =
{
	.name         = "feeder",
	.version      = feeder_version_string,
	.init         = feeder_init,
	.restart      = feeder_restart,
	.check_config = feeder_config_check
};

register_module (g_feeder_module)
register_source ()
