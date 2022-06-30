/*
 * Copyright (C) 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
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
#include <config.h>

#include <stdio.h>
#include <sysexits.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <limits.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>

#if HAVE_LINUX_FALLOC_H
#include <linux/falloc.h>
#endif

#include <third_party/crc32.h>

#import <objc.h>
#import <util.h>
#import <fiber.h>
#import <net_io.h>
#import <palloc.h>
#import <pickle.h>
#import <tbuf.h>
#import <say.h>
#import <spawn_child.h>

#import <log_io.h>
#import <log_io_shard.h>
#import <log_io_writers.h>

/**
 * @brief Состояние шарда, которое используется при занесении
 *        записей в журнал
 */
struct shard_state
{
	/**
	 * @brief Наибольший lower bound @scn для всех успешно сохранённых
	 *        записей
	 */
	i64 scn;

	/**
	 * @brief @a scn шарда, который назначен записям ещё не скинутым
	 *        в журнал
	 */
	i64 wet_scn;

	/**
	 * @brief Накопленная контрольная сумма шарда
	 *
	 * Здесь нормально, если контрольная сумма будет считаться по всем успешно
	 * сохранённым записям - не важно их @a scn больше или меньше @a scn шарда.
	 */
	u32 run_crc;
};

/**
 * @brief Состояние журнала
 *
 * С помощью данной конфигурации во первых передаём в начале загрузки
 * состояние шардов для открытия журнала, а во вторых отслеживаем изменение
 * @a scn шардов для создания новых журналов.
 */
struct wal_disk_writer_conf
{
	/**
	 * @brief Текущий номер записи в журнале
	 */
	i64 lsn;

	/**
	 * @brief Состояние шардов
	 */
	struct shard_state st[MAX_SHARD];
};

/**
 * @brief Подсистема сохранения записей в журналах с сохранением
 *        трека @a scn шардов и переключения между файлами журнала
 */
@interface WLog : Object
	{
		/**
		 * @brief Номер последней успешно записанной в журнал записи
		 */
		i64 lsn;

		/**
		 * @brief Текущий журнал для чтения/записи
		 */
		XLog* xlog_to_write;

		/**
		 * @brief Журнал, который будет закрыт и переименован как только
		 *        в новом журнале появится хотя бы одна запись
		 */
		XLog* xlog_to_close;
	}
@end

@implementation WLog
static id
wlog_init (WLog* _wlog, struct wal_disk_writer_conf* _conf)
{
	assert (_wlog);

	_wlog->lsn           = _conf->lsn;
	_wlog->xlog_to_write = nil;
	_wlog->xlog_to_close = nil;

	return _wlog;
}

id
wlog_free (WLog* _wlog)
{
	assert (_wlog);

	xlog_free (_wlog->xlog_to_write);

	return [_wlog free];
}

static i64
wlog_lsn (WLog* _wlog)
{
	assert (_wlog);

	return _wlog->lsn;
}

static int
wlog_prepare (WLog* _wlog, const struct shard_state* _st)
{
	assert (_wlog);

	//
	// Если журнал для записи ещё не открыт
	//
	if (_wlog->xlog_to_write == nil)
	{
		//
		// Инициализируем SCN шардов по текущему состоянию
		//
		// FIXME: если _st[i].scn равен -1 (например vote в RAFT), то в журнале сохранится
		//        0, что означает, что ранее никаких записей в журналах нет (см. find в
		//        log_io_xlog.m). -1 для vote тоже нужна, так как нам её нужно как-то
		//        хранить в журнале, не сбивая непрерывную последовательность append
		//        записей, иначе алгоритм RAFT не будет работать. При этом каждый
		//        инстанс в RAFT должен иметь свою запись vote, при этом @a scn append
		//        записей должны совпадать на всех инстансах. Откаты append-записей тоже
		//        могут вносить свой хаос, так как откат может придтись на середину журнала
		//        и у нас может появится журнал, для которого сохранённый @a scn шарда
		//        окажется меньше чем @a snc того же шарда, сохранённого в предыдущем
		//        журнале, а найти нужно самый первый журнал, в котором @a scn меньше
		//        заданного
		//
		//        Выходом может быть сохранение в качестве состояний шардов @a scn не
		//        последней успешно записанной в журнал записи (это верно только для
		//        POR-шарда, для которого подтверждённая запись == успешно записанная
		//        в журнал), а @a scn последней закоммиченной записи, причём что такое
		//        "закоммиченная" - должно определяться реализацией шарда. Единственное
		//        условие - @a scn закоммиченных записей должен возрастать непрерывно и
		//        монотонно. Теперь вопрос - как передать текущий @a scn закоммиченной
		//        записи в другой процесс, если мы не знаем в какой момент он сменится
		//        что особенно актуально для загрузки данных с удалённого инстанса,
		//        общим для всех шардов кодом (может реализовать в протоколе RecoveryRow
		//        метод, который вернёт для записи @a scn закоммиченной записи на момент
		//        её создания)
		//
		static i64 scns[MAX_SHARD];
		for (int i = 0; i < MAX_SHARD; ++i)
			scns[i] = _st[i].scn ? _st[i].scn + 1 : 0;

		//
		// Открываем журнал
		//
		_wlog->xlog_to_write = xdir_open_for_write (g_wal_dir, _wlog->lsn + 1, scns);
	}

	//
	// Если журнал не удалось открыть
	//
	if (_wlog->xlog_to_write == nil)
	{
		say_syserror ("can't open wal");
		return -1;
	}

	//
	// Проверяем и, если необходимо, резервируем дополнительное пространство
	// для журнала на диске (512Кб)
	//
	xlog_prealloc (_wlog->xlog_to_write, 512*1024);

	return 0;
}

static const struct row_v12*
wlog_append_row (WLog* _wlog, struct row_v12* _row, const void* _data)
{
	assert (_wlog);

	return xlog_append_row (_wlog->xlog_to_write, _row, _data);
}

static i64
wlog_confirm (WLog* _wlog)
{
	assert (_wlog);

	//
	// Время последнего сброса данных на диск
	//
	static ev_tstamp last_flush;

	//
	// Если журнал для записи открыт
	//
	if (_wlog->xlog_to_write != nil)
	{
		//
		// LSN последней подтверждённой записи в журнале
		//
		i64 confirmed_lsn = xlog_confirm_write (_wlog->xlog_to_write);

		//
		// Если текущий журнал находится в режиме создания и в нём уже есть
		// хотя бы одна запись (то есть файл не пустой)
		//
		if (xlog_inprogress (_wlog->xlog_to_write) && (xlog_rows (_wlog->xlog_to_write) > 0))
		{
			//
			// invariant: .xlog must have at least one valid row rename
			// .xlog.inprogress to .xlog only after [confirm_write]
			// successfully writes some rows
			//
			// it's ok to discard rows on rename failure: they are not
			// confirmed yet
			//

			//
			// Если переименовывание файла лога из .xlog.inprogress в .xlog
			// не удалось, то удаляем текущий файл со всеми неподтверждёнными
			// записями, неприятно, но не смертельно
			//
			if (xlog_inprogress_rename (_wlog->xlog_to_write) != 0)
			{
				unlink (xlog_filename (_wlog->xlog_to_write));
				xlog_free (_wlog->xlog_to_write);
				_wlog->xlog_to_write = nil;

				return _wlog->lsn;
			}

			//
			// Здесь считаем журнал окончательно созданным
			//
			say_info ("created `%s'", xlog_filename (_wlog->xlog_to_write));

			//
			// Предыдущий журнал можно закрывать, произошло успешное
			// переключение на запись в новый журнал
			//
			xlog_free (_wlog->xlog_to_close);
			_wlog->xlog_to_close = nil;
		}

		//
		// Новое значение LSN подтверждённых записей
		//
		_wlog->lsn = confirmed_lsn;

		//
		// Если сконфигурирована задержка сброса буферов на диск и она истекла
		//
		if ((cfg.wal_fsync_delay >= 0) && ((ev_now () - last_flush) >= cfg.wal_fsync_delay))
		{
			//
			// note: [flush] silently drops unwritten rows. It's ok here because
			// of previous call to [confirm_write]
			//

			//
			// Сбрасываем данные журнала на диск и обновляем время последней
			// синхронизации если всё прошло нормально
			//
			if (xlog_flush (_wlog->xlog_to_write) < 0)
			{
				say_syserror ("can't flush wal");
			}
			else
			{
				ev_now_update ();
				last_flush = ev_now();
			}
		}

		//
		// Если превышен лимит на количество записей на журнал, то переводим
		// журнал в ожидание закрытия и подготавливаемся к открытию нового
		// журнала
		//
		if ((cfg.rows_per_wal <= xlog_rows (_wlog->xlog_to_write)) || ((_wlog->lsn + 1)%cfg.rows_per_wal == 0))
		{
			_wlog->xlog_to_close = _wlog->xlog_to_write;
			_wlog->xlog_to_write = nil;
		}
	}

	return _wlog->lsn;
}
@end

struct request
{
	u32 row_count;
	int shard_id;
	i64 epoch;
	struct wal_reply *reply;
	struct row_v12 **rows;
};

/**
 * @brief Максимальное количество запросов для передачи
 */
#define BATCH_SIZE 1024

/**
 * @brief Отправить ответы на запросы
 */
static int
flush (int _fd, const struct request* _requests, int _count)
{
	struct iovec iovbuf[BATCH_SIZE];
	struct iovec* iov = iovbuf;

	//
	// Заполняем вектор данных для записи запросов в файл
	//
	for (int i = 0; i < _count; ++i)
	{
		iov[i].iov_base = _requests[i].reply;
		iov[i].iov_len  = _requests[i].reply->packet_len;
	}

	//
	// Цикл записи собранного вектора в файл пока не будут
	// отправлены все записи
	//
	do
	{
		//
		// Начинаем запись с незаписанного остатка вектора
		//
		ssize_t r = writev (_fd, iov, _count);

		//
		// Ошибка записи
		//
		if (r < 0)
		{
			//
			// Требуется повтор последней попытки записи
			//
			if (errno == EINTR)
				continue;

			return -1;
		}

		//
		// Ищем не переданный блок данных
		//
		do
		{
			//
			// Если размер текущего запроса меньше чем размер
			// записанных данных
			//
			if (iov->iov_len <= r)
			{
				//
				// Уменьшаем размер записанных данных на размер запроса
				//
				r -= iov->iov_len;

				//
				// Уменьшаем число незаписанных запросов
				//
				--_count;

				//
				// Переходим к следующему запросу
				//
				++iov;
			}
			//
			// Иначе текущий запрос ещё не весь записан
			//
			else
			{
				//
				// Корректируем остаток запроса для записи
				//
				iov->iov_base += r;
				iov->iov_len  -= r;

				//
				// Переходим к следующей попытки записи
				//
				break;
			}
		}
		while (r > 0);
	}
	while (_count > 0);

	return 0;
}

static int
request_row_count(struct tbuf *rbuf)
{
	const u32 *ptr = (const u32 *)rbuf->ptr;
	int len = tbuf_len(rbuf);

	if (len > sizeof(u32)) {
		if (len >= ptr[0])
			return ptr[1];
		tbuf_ensure(rbuf, ptr[0]);
	}
	return -1;
}

static void
request_parse (struct request* _request, int _row_count, struct tbuf* _rbuf)
{
	//
	// Пропускаем размер пакета и количество записей
	//
	tbuf_ltrim (_rbuf, sizeof (u32[2]));

	_request->row_count = _row_count;
	_request->rows = p0alloc (fiber->pool, _row_count*sizeof (void*));
	_request->reply = p0alloc (fiber->pool, sizeof (struct wal_reply)/* + _row_count*sizeof (_request->reply->row_crc[0])*/);
	_request->epoch = read_u64 (_rbuf);
	_request->reply->seq = read_u64 (_rbuf);
	_request->reply->scn = -1;
	_request->reply->lsn = -1;
	_request->shard_id   = -1;

	for (int i = 0; i < _row_count; ++i)
	{
		struct row_v12* row = read_bytes (_rbuf, sizeof (struct row_v12));
		read_bytes (_rbuf, row->len);

		_request->rows[i] = row;

		assert ((_request->shard_id == -1) || (_request->shard_id == row->shard_id));
		_request->shard_id = row->shard_id;
	}
}

/**
 * @brief Устанавливаем текущий SCN шарда по записи
 */
static void
assign_scn (struct shard_state* _st, struct row_v12* _r)
{
	//
	// Состояние шарда, к которому относится запись
	//
	_st += _r->shard_id;

	//
	// Тэг записи
	//
	int tag = _r->tag & TAG_MASK;

	//
	// При создании и модификации шарда
	//
	if (unlikely ((tag == shard_create) || (tag == shard_alter)))
	{
		//
		// Для этих команд в записи хранится конфигурация шарда
		//
		const struct shard_op* sop = (void*)_r->data;
		assert (sop->ver == 0);

		//
		// Данный шард мы видим в первый раз и шард размещается на
		// данном инстансе
		//
		if ((_st->scn == 0) && our_shard (sop))
		{
			//
			// Запоминаем контрольную сумму, которая передана в команде
			//
			_st->run_crc = sop->run_crc_log;

			//
			// Если SCN записи не ноль, то SCN шарда меньше на единицу
			//
			if (_r->scn > 0)
				_st->scn = _r->scn - 1;
			//
			// Если SCN записи ноль или меньше, то устанавливаем её SCN в 1
			//
			else
				_r->scn = 1;

			say_info ("\tshard:%i SCN:%"PRIi64, _r->shard_id, _r->scn);
			return;
		}
	}

	//
	// Если запись содержит что-то кроме команд создания или модификации
	// конфигурации шарда или ранее для данного шарда уже поступали
	// команды
	//

	//
	// Если для записи уже установлен SCN, то корректируем текущий SCN
	// по SCN записи
	//
	if (_r->scn != 0)
		_st->wet_scn = _r->scn;
	//
	// Иначе наоборот устаналиваем SCN записи по SCN шарда
	//
	else
		_r->scn = ++_st->wet_scn;
}

/**
 * @brief Проверить и подтвердить сохранение записи в журнале
 */
static void
commit_scn (struct shard_state* _st, struct wal_reply* _reply, const struct row_v12* _row)
{
	//
	// next_scn is used for writing XLog header, which is turn used to
	// find correct file for replication replay.
	// so, next_scn should be updated only when data modification occurs
	//
	if (cfg.panic_on_scn_gap && ((_row->scn - _st->scn) != 1) && (_st->scn != 0))
	{
		struct tbuf* buf = tbuf_alloc (fiber->pool);
		print_row (buf, _row, NULL);

		panic ("row->scn:%"PRIi64" st->scn:%"PRIi64" SCN GAP(row->scn - st->scn):%"PRIi64" rows:%i row:%s",
			   _row->scn, _st->scn, _row->scn - _st->scn, _reply->row_count, (const char*)buf->ptr);
	}

	_reply->scn = _st->scn = _row->scn;
}

static int
wal_disk_writer (int fd, int cfd __attribute__((unused)), void* state, int len)
{
	struct wal_disk_writer_conf* conf = state;
	WLog* writer = wlog_init ([[WLog alloc] init], conf);
	struct shard_state* st = conf->st;
	struct request requests[BATCH_SIZE];
	struct tbuf rbuf = TBUF(NULL, 0, fiber->pool);
	int result = EXIT_FAILURE;
	i64 start_lsn;
	ssize_t r;
	int request_count;
	i64 epoch = 0;

	assert (sizeof(*conf) == len);

	ev_tstamp start_time = ev_now();
	palloc_register_gc_root(fiber->pool, &rbuf, tbuf_gc);

	say_debug("%s: configured lsn:%"PRIi64, __func__, conf->lsn);
	for (int i = 0; i < MAX_SHARD; i++)
	{
		if (st[i].scn > 0)
			say_debug ("shard:%i scn:%"PRIi64" run_crc:0x%x", i, st[i].scn, st[i].run_crc);
	}

	/* since wal_writer have bidirectional communiction to master
	   and checks for errors on send/recv,
	   there is no need in util.m:keepalive() */
	signal(SIGPIPE, SIG_IGN);

	/* ignore SIGUSR1, so accidental miss in 'kill -USR1' won't cause crash */
	signal(SIGUSR1, SIG_IGN);

	for (;;) {
		tbuf_ensure(&rbuf, 16 * 1024);
		r = tbuf_recv(&rbuf, fd);
		if (r < 0 && (errno == EINTR))
			continue;
		else if (r < 0) {
			say_syserror("recv");
			result = EX_OSERR;
			goto exit;
		} else if (r == 0) {
			result = EX_OK;
			goto exit;
		}

		if (cfg.coredump > 0 && ev_now() - start_time > cfg.coredump * 60) {
			maximize_core_rlimit();
			cfg.coredump = 0;
		}

		request_count = 0;
		start_lsn = wlog_lsn (writer);
		if (wlog_prepare (writer, st) == -1)
			epoch++;

		for (int i = 0; i < MAX_SHARD; i++)
			st[i].wet_scn = st[i].scn;

		/* we're not running inside ev_loop, so update ev_now manually just before write */
		ev_now_update();

		u32 rows_appended = 0;
		for (int i = 0; i < nelem(requests); i++) {
			struct request *request = &requests[i];
			int row_count = request_row_count(&rbuf);

			if (row_count < 0) // buffer too short
				break;

			request_parse(request, row_count, &rbuf);
			say_debug("request[%i] shard:%i rows:%i", i, request->shard_id, row_count);

			int j = 0;
			for (; j < row_count && request->epoch == epoch; j++) {
				struct row_v12 *row = request->rows[j];
				assign_scn(st, row);

				if (wlog_append_row (writer, row, row->data) == NULL)
				{
					say_error("append_row failed");
					++epoch;
					break;
				}

				++rows_appended;
				say_debug ("|\tshard:%i SCN:%"PRIi64" tag:%s data_len:%u",
							row->shard_id, row->scn, xlog_tag_to_a(row->tag), row->len);
			}
			for (; j < row_count && request->epoch != epoch; j++)
				request->rows[j] = NULL;

			request_count++;
		}
		if (request_count == 0)
			continue;

		assert(start_lsn > 0);
		u32 rows_confirmed = wlog_confirm (writer) - start_lsn;
		assert(rows_appended >= rows_confirmed);

		if (rows_appended != rows_confirmed) /* some rows failed to flush */
			epoch++;

		for (int i = 0; i < request_count; i++) {
			struct request *request = &requests[i];
			struct wal_reply *reply = request->reply;

			reply->row_count = MIN (rows_confirmed, request->row_count); /* real number rows written to disk */
			reply->packet_len = sizeof (struct wal_reply) /*+ reply->row_count * sizeof(reply->row_crc[0])*/;
			reply->epoch = epoch;
			if (reply->row_count > 0)
				reply->lsn = request->rows[reply->row_count - 1]->lsn;

			for (int k = 0; k < reply->row_count; k++) {
				const struct row_v12 *row = request->rows[k];
				commit_scn(st + row->shard_id, reply, row);

				//
				// Если это команда изменения конфигурации шарда и данный шард
				// с данного инстанса после применения данной команды будет удалён,
				// то сбрасываем накопленные данные по шарду (кроме функции извлечения
				// lower bound @a scn из строки)
				//
				// FIXME: для RAFT-шарда появление в журнале записи об изменении
				//        конфигурации шарда вовсе не означает реальное изменение
				//        конфигурации шарда. Она будет изменена только после прихода
				//        подтверждающей записи. Надо думать, как при реальном изменении
				//        конфигурации шарда сообщить процессу, который пишет журнал,
				//        что его надо сбросить в 0
				//
				if (unlikely((row->tag & TAG_MASK) == shard_alter))
				{
					if (!our_shard ((struct shard_op*)row->data))
						memset (st + row->shard_id, 0, sizeof (struct shard_state));
				}
			}

			rows_confirmed -= reply->row_count;

			say_debug("reply[%i] rows:%i LSN:%"PRIi64" SCN:%"PRIi64,
				  i, reply->row_count, reply->lsn, reply->scn);
		}

		if (flush(fd, requests, request_count) < 0) {
			/* parent is dead, exit quetly */
			result = EX_OK;
			goto exit;
		}

		fiber_gc();
	}

exit:
	wlog_free (writer);

	return result;
}

/**
 * @brief Реализация протокола XLogWriter, которая просто подсчитывает
 *        количество добавленных в журнал записей
 */
@interface DummyXLogWriter : Object<XLogWriter>
	{
		/**
		 * @brief Счётчик пакетов данных
		 */
		i64 seq;

		/**
		 * @brief @a lsn последней успешно "сохранённой" записи в журнале
		 */
		i64 lsn;

		/**
		 * @brief Формируемый "запрос"
		 */
		struct wal_request request;

		/**
		 * @brief "Ответ" на запрос
		 */
		struct wal_reply reply;
	}

	/**
	 * @name Реализация интерфейса XLogWriter
	 */
	/** @{*/
	-(i64) lsn;
	-(void) wal_pack_prepare:(struct wal_pack*)_pack;
	-(u32) wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row;
	-(void) wal_pack_append:(struct wal_pack*)_pack data:(const void*)_data len:(size_t)_len;
	-(const struct wal_reply*) wal_pack_submit:(struct wal_pack*)_pack;
	/** @}*/

	-(id) DummyXLogWriter_init:(i64)_lsn;
@end

@implementation DummyXLogWriter
-(i64)
lsn
{
	return lsn;
}

-(void)
wal_pack_prepare:(struct wal_pack*)_pack
{
	memset (&request, 0, sizeof (request));
	memset (&reply  , 0, sizeof (reply));

	//
	// Создаём заголовок запроса
	//
	_pack->request = &request;
	_pack->request->packet_len = 0;
	_pack->request->row_count  = 0;
	_pack->request->seq        = seq++;
	_pack->request->epoch      = 0;

	//
	// Инициализируем пакет
	//
	_pack->seq   = _pack->request->seq;
	_pack->epoch = _pack->request->epoch;
	_pack->fiber = fiber;
	_pack->row   = NULL;
}

-(u32)
wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row
{
	assert (_pack->fiber == fiber);
	assert (_pack->request == &request);

	_pack->request->packet_len += sizeof (*_row) + _row->len;
	_pack->request->row_count  += 1;

	//
	// Эмулируем работу XLog12::append_row но только без расчёта контрольных
	// сумм, поскольку при сохранении записей эти контрольные суммы всё равно
	// до процесса, который вызвал их сохранение, не доходят (они все остаются
	// на уровне процесса записи)
	//
	_row->lsn           = ++lsn;
	_row->scn           = (_row->scn != 0) ? _row->scn : _row->lsn;
	_row->data_crc32c   = 0;
	_row->header_crc32c = 0;

	//
	// Коррекцию результата делаем здесь, поскольку всё равно это муляж
	// реального процесса записи в журнал и сбоев быть не может, а хранить
	// какие-то промежуточные данные не хочется
	//
	reply.scn = _row->scn;

	return WAL_PACK_MAX - _pack->request->row_count;
}

-(void)
wal_pack_append:(struct wal_pack*)_pack data:(const void*)_data len:(size_t)_len
{
	assert (_pack->fiber == fiber);
	assert (_pack->request == &request);

	(void)_data;

	_pack->request->packet_len += _len;
}

-(const struct wal_reply*)
wal_pack_submit:(struct wal_pack*)_pack
{
	assert (_pack->fiber == fiber);
	assert (_pack->request == &request);

	reply.row_count = _pack->request->row_count;

	_pack->fiber = NULL;
	_pack->row   = 0;
	return &reply;
}

-(id)
DummyXLogWriter_init:(i64)_lsn
{
	[super init];

	seq = 1;
	lsn = _lsn;

	return self;
}
@end

id<XLogWriter>
xlog_writer_dummy (i64 _lsn)
{
	return [[DummyXLogWriter alloc] DummyXLogWriter_init:_lsn];
}

/**
 * @brief Реализация XLogWriter протокола для реального сохранения данных
 *        в журналах
 */
@interface XLogWriter : Object<XLogWriter>
	{

		/**
		 * @brief Очередь пакетов для записи в журнал
		 */
		TAILQ_HEAD(wal_pack_tailq, wal_pack) queue;

		/**
		 * @brief Номер @ lsn, присвоенные последней сохранённой в журнале
		 *        записи
		 */
		i64 lsn;

		/**
		 * @brief Таймер для запуска процедуры передачи сформированных
		 *        пакетов процессу сохранения записей в журнале
		 *
		 * Процедура, привязанная к данному таймеру будет запускаться
		 * каждый раз в начале цикла обработки событий ev_loop.
		 */
		ev_prepare prepare;

		/**
		 * @brief Контекст управления памятью для буфера
		 */
		struct netmsg_pool_ctx ctx;

		/**
		 * @brief Буфер для обмена данными с процессом сохранения записей
		 *        в журнале
		 */
		struct netmsg_io* io;

		/**
		 * @brief Сокет для обмена данными с процессом сохранения записей
		 *        в журнале
		 */
		struct child wal_writer;

		/**
		 * @brief Текущая эпоха, в которой формируются пакеты для записи
		 *        в журнал
		 */
		i64 epoch;

		/**
		 * @brief Следующий свободный номер пакета
		 */
		i64 seq;
	}

	/**
	 * @name Реализация интерфейса XLogWriter
	 */
	/** @{*/
	-(i64) lsn;
	-(void) wal_pack_prepare:(struct wal_pack*)_pack;
	-(u32) wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row;
	-(void) wal_pack_append:(struct wal_pack*)_pack data:(const void*)_data len:(size_t)_len;
	-(struct wal_reply*) wal_pack_submit:(struct wal_pack*)_pack;
	/** @}*/

	-(id) XLogWriter_init:(i64)_lsn state:(id<RecoveryState>)_state;
@end

@implementation XLogWriter
/**
 * @brief Передача сформированных пакетов данных процессу сохранения
 *        записей в журнале
 *
 * Данная функция вызывается в начала каждого цикла обработки событий
 * ev_loop.
 */
static void
optimistic_write (ev_prepare* _ev, int _events __attribute__((unused)))
{
	XLogWriter* self = container_of (_ev, XLogWriter, prepare);

	//
	// Если в буфере для формирования пакетов данных есть неотправленные
	// данные
	//
	if (self->io->wbuf.bytes > 0)
	{
		//
		// Отправляем все накопленные данные процессу сохранения записей в журнале
		//
		ssize_t r;
		do
			r = netmsg_writev (self->io->fd, &self->io->wbuf);
		while (r > 0);

		//
		// Если произошёл сбой отправки данных
		//
		if (r < 0)
		{
			say_syswarn ("writev() to %s failed, closing connection", net_fd_name (self->io->fd));
			[self->io close];
			return;
		}
	}

	//
	// В зависимости от наличия или отсутствия данных запускаем или останавливаем
	// обработку событий о передаче данных
	//
	if (self->io->wbuf.bytes > 0)
		ev_io_start (&self->io->out);
	else
		ev_io_stop (&self->io->out);
}

/**
 * @brief Обработчик ответов от процесса сохранения записей в журнале
 */
static void
wal_disk_writer_input_dispatch (ev_io* _ev, int _events __attribute__((unused)))
{
	//
	// Ответ, который мы будем передавать нитям в случае сбоя в процессе
	// сохранения записей
	//
	static struct wal_reply err_reply = {0, 0, 0, 0, 0, 0};

	//
	// Буфер с принятыми ответами
	//
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, in);

	//
	// Инициатор передачи пакетов данных процессу сохранения запросов
	//
	XLogWriter* xlog = _ev->data;

	//
	// Выгребаем все полученные данные в буфер с динамической коррекцией
	// размера буфера (выгребаемые данные будут добавлены в конец уже
	// имеющихся в буфере данных)
	//
	ssize_t r;
	do
		r = rbuf_recv (io, 64*1024);
	while (tbuf_free (&io->rbuf) == 0);

	//
	// Если нас дёрнула подсистема ввода/вывода по событию прихода данных, а
	// данных нет, то это значит, что что-то пошло не так
	//
	if (r == 0)
		panic ("WAL writer connection EOF");

	//
	// Анализируем ошибки получения данных
	//
	if (r < 0)
	{
		if ((errno != EAGAIN) && (errno != EWOULDBLOCK) && (errno != EINTR))
		{
			say_syserror ("%s: recv", __func__);

			panic ("WAL writer connection read error");
		}
	}

	//
	// Пока мы можем получить из буфера длину ответа плюс какие-то данные
	// в нём
	//
	while (rbuf_len (io) > sizeof (u32))
	{
		//
		// Размер принятого ответа
		//
		int len = *(u32*)io->rbuf.ptr;

		//
		// Если ответ получен не полностью, то переходим опять к ожиданию
		// получения данных
		//
		if (rbuf_len (io) < len)
			break;

		//
		// Ответ от процесса сохранения записей в журнале
		//
		struct wal_reply* reply = io->rbuf.ptr;
		//
		// Первый пакет, для которого ждём ответы
		//
		struct wal_pack*  pack = TAILQ_FIRST (&xlog->queue);
		//
		// Поскольку у нас запись в журнал должна вестись строго последовательно,
		// то порядковый номер полученного ответа должен соответствовать номеру
		// первого ещё необработанного пакета, а его эпоха не может быть меньше
		// эпохи пакета
		//
		assert (pack->seq == reply->seq);
		assert (pack->epoch <= reply->epoch);

		//
		// Если какое-то количество записей было успешно сохранено, то запускаем
		// соответствующую нить с передачей ей ответа в качестве результата. При
		// этом не важно возникла ошибка сохранения или нет, нам всё равно надо
		// зафиксировать результат. При этом пакет, соответствующий данному
		// ответу будет из очереди удалён
		//
		if (reply->row_count > 0)
			resume (pack->fiber, reply);

		//
		// Если в процессе сохранения записей в журнал возникла ошибка (в этом
		// случае процесс сохранения записей перейдёт в новую эпоху и её вернёт
		// в ответе), то мы вызываем нити для всех пакетов, которые были отправлены
		// на сохранение в предыдущую эпоху с нулевым количеством сохранённых записей
		//
		// Вызываем нити в порядке, обратном постановке пакетов в очередь на
		// сохранение. Это позволяет правильно откатить транзакции, так как
		// они должны откатываться начиная с самой последней
		//
		if (pack->epoch < reply->epoch)
		{
			struct wal_pack* tmp;
			TAILQ_FOREACH_REVERSE_SAFE (pack, &xlog->queue, wal_pack_tailq, link, tmp)
			{
				//
				// Эпоха пакетов должна быть равна текущей эпохе объекта сохранения
				// записей в журнале
				//
				assert (pack->epoch == xlog->epoch);

				//
				// Запускаем нить пакета для обработки ответа с row_count == 0. Нити
				// сами отвечают за удаление пакетов из очереди
				//
				resume (pack->fiber, &err_reply);
			}

			//
			// Переводим объект сохранения записей в журнале в ту же эпоху, что
			// и процесс сохранения записей
			//
			xlog->epoch = reply->epoch;
		}

		//
		// Усекаем голову буфера на размер обработанных данных
		//
		rbuf_ltrim (io, len);
	}

	//
	// Чистим более ненужную память
	//
	netmsg_pool_ctx_gc (&xlog->ctx);
}

-(i64)
lsn
{
	return lsn;
}

-(void)
wal_pack_prepare:(struct wal_pack*)_pack
{
	//
	// Вставляем заданный пакет в очередь, чтобы зафиксировать позицию
	// добавляемых в него записей в журнале
	//
	TAILQ_INSERT_TAIL (&queue, _pack, link);

	//
	// Добавляем в выходной буфер заголовок запроса и инициализируем его
	//
	_pack->request = net_add_alloc (&io->wbuf, sizeof (*_pack->request));
	_pack->request->packet_len = sizeof (*_pack->request);
	_pack->request->row_count  = 0;
	_pack->request->seq        = seq++;
	_pack->request->epoch      = epoch;

	//
	// Инициализируем пакет
	//
	_pack->seq   = _pack->request->seq;
	_pack->epoch = _pack->request->epoch;
	_pack->fiber = fiber;
	_pack->row   = NULL;
}

-(u32)
wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row
{
	assert (_pack->fiber == fiber);
	assert (_pack->request->row_count <= WAL_PACK_MAX);
	assert (_row->tag & ~TAG_MASK);

	int len = sizeof (*_row) + _row->len;

	_pack->request->packet_len += len;
	_pack->request->row_count  += 1;

	//
	// Если общий размер записи меньше 512 байт, то мы распределяем в буфере
	// память под запись и копируем туда её данные
	//
	if (len < 512)
		memcpy ((_pack->row = net_add_alloc (&io->wbuf, len)), _row, len);
	//
	// Иначе добавляем в выходной буфер только указатель на строку
	//
	else
		net_add_iov (&io->wbuf, (_pack->row = _row), len);

	return WAL_PACK_MAX - _pack->request->row_count;
}

-(void)
wal_pack_append:(struct wal_pack*)_pack data:(const void*) _data len:(size_t) _len
{
	assert (_pack->fiber == fiber);

	//
	// Присоединяем данные к ранее добавленной записи
	//
	_pack->request->packet_len += _len;
	_pack->row->len            += _len;

	//
	// Если размер данных меньше 512 байт, то непосредственно копируем
	// данные в выходной буфер
	//
	if (_len < 512)
		net_add_iov_dup (&io->wbuf, _data, _len);
	//
	// Иначе добавляем в буфер только указатель на данные
	//
	else
		net_add_iov (&io->wbuf, _data, _len);
}

-(struct wal_reply*)
wal_pack_submit:(struct wal_pack*)_pack
{
	assert (_pack->fiber == fiber);

	//
	// Мы всегда должны встать на ожидание сразу после формирования
	// пакета, никто не должен вклиниться
	//
	assert (_pack == TAILQ_LAST (&queue, wal_pack_tailq));

	//
	// Ждём результата сохранения записей из пакета на диск
	//
	struct wal_reply* reply = yield ();
	say_debug ("%s: epoch:%"PRIi64" rows:%"PRIu32" lsn:%"PRIi64" scn:%"PRIi64,
			   __func__, reply->epoch, reply->row_count, reply->lsn, reply->scn);

	//
	// Если была сохранена хотя бы одна запись, то запоминаем присвоенный
	// последней из сохранённых записей @a lsn - это @a lsn журнала, в
	// который происходит сохранение
	//
	if (reply->row_count > 0)
		lsn = reply->lsn;
	else
		say_warn ("WAL writer returned error status");

	//
	// Пакет полностью обработан, его можно удалить из очереди и очистить
	//
	TAILQ_REMOVE (&queue, _pack, link);
	_pack->fiber = NULL;
	_pack->row   = 0;

	return reply;
}

-(id)
XLogWriter_init:(i64)_lsn state:(id<RecoveryState>)_state
{
	assert (_lsn > 0);
	assert (!([_state shard:0] && [_state shard:0]->dummy) || [[_state shard:0] scn] > 0);

	TAILQ_INIT (&queue);
	lsn = _lsn;

	//
	// Журнал должен позволять хранить не меньше 4-х записей
	//
	if (cfg.rows_per_wal <= 4)
		panic ("inacceptable value of 'rows_per_wal'");

	//
	// Инициализируем параметры для процесса сохранения записей на диск
	//
	say_info ("Configuring WAL writer lsn:%"PRIi64, lsn);
	struct wal_disk_writer_conf* conf = xcalloc (1, sizeof (struct wal_disk_writer_conf));
	conf->lsn = lsn;
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		id<Shard> shard = [_state shard:i];
		if (shard)
		{
			conf->st[i].scn     = [shard scn];
			conf->st[i].run_crc = [shard run_crc_log];

			if (conf->st[i].scn > 0)
				say_info ("configure shard:%i with scn:%"PRIi64, i, conf->st[i].scn);
		}
	}

	//
	// Запускаем процесс сохранения записей на диск
	//
	wal_writer = spawn_child ("wal_writer", wal_disk_writer, nil, -1, conf, sizeof (*conf));
	if (wal_writer.pid < 0)
		panic ("unable to start WAL writer");

	//
	// Создаём буфер для
	//
	io = [[netmsg_io alloc] init];
	netmsg_pool_ctx_init (&ctx, "wal_writer", 4*1024*1024);
	netmsg_io_init (io, &ctx, wal_writer.fd);

	ev_init (&io->in, wal_disk_writer_input_dispatch);
	io->in.data = self;
	ev_set_priority (&io->in, 1);
	ev_set_priority (&io->out, 1);
	ev_io_start (&io->in);
	ev_prepare_init (&self->prepare, optimistic_write);
	ev_set_priority (&self->prepare, -1);
	ev_prepare_start (&self->prepare);

	return self;
}
@end

id<XLogWriter>
xlog_writer_xlog (i64 _lsn, id<RecoveryState> _state)
{
	return [[XLogWriter alloc] XLogWriter_init:_lsn state:_state];
}

@implementation SnapWriter
-(id)
init_state:(id<RecoveryState>)_state
{
	[self init];
	state = _state;

	return self;
}

-(int)
snapshot_write
{
	XLog* snap;
	i64* scn;
	u32 total_rows = 0;
	bool legacy_mode = 0;

	say_debug ("%s: LSN:%"PRIi64, __func__, [state lsn]);

	if ([state lsn] < 0)
		return -1;

	scn = xcalloc (MAX_SHARD, sizeof (*scn));
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		Shard<Shard>* shard = [state shard:i];
		if (!shard)
			continue;

		if ((i == 0) && shard->dummy)
			legacy_mode = 1;

		scn[i] = [shard scn];
		total_rows += [[shard executor] snapshot_estimate];
	}

	snap = xdir_open_for_write (g_snap_dir, [state lsn], scn);
	if (!snap)
	{
		say_syserror ("can't open snap for writing");
		return -1;
	}

	//
	// While saving a snapshot, snapshot name is set to <lsn>.snap.inprogress.
	// When done, the snapshot is renamed to <lsn>.snap.
	//
	char* filename = strdup (xlog_filename (snap));
	char* suffix = strrchr (filename, '.');
	*suffix = 0;
	say_info ("saving snapshot `%s'", filename);

	i64 snap_scn = -1;

	if (legacy_mode)
	{
		say_info ("legacy snapshot without microsharding");

		struct tbuf* snap_ini = tbuf_alloc (fiber->pool);

		tbuf_append (snap_ini, &total_rows, sizeof (total_rows));
		u32 run_crc_log = [[state shard:0] run_crc_log];
		tbuf_append (snap_ini, &run_crc_log, sizeof (run_crc_log));
		u32 run_crc_mod = 0;
		tbuf_append (snap_ini, &run_crc_mod, sizeof (run_crc_mod));

		if ([state lsn] == 1)
		{
			snap_scn = 1;
		}
		else
		{
			assert ([state shard:0]);

			snap_scn = [[state shard:0] scn];
		}

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, snap_scn, snap_initial|TAG_SYS, tbuf_len (snap_ini), snap_ini->ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		if ([[[state shard:0] executor] snapshot_write_rows:snap] < 0)
			return -1;
	}
	else
	{
		struct tbuf* snap_ini = tbuf_alloc (fiber->pool);

		u8 ver = 0;
		tbuf_append (snap_ini, &ver, sizeof (ver));
		tbuf_append (snap_ini, &total_rows, sizeof (total_rows));
		u32 flags = 0;
		tbuf_append (snap_ini, &flags, sizeof (flags));

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, snap_scn, snap_initial|TAG_SYS, tbuf_len (snap_ini), snap_ini->ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		for (int i = 0; i < MAX_SHARD; ++i)
		{
			Shard<Shard>* shard = [state shard:i];
			if (!shard)
				continue;

			if ([shard snapshot_write_header:snap] == NULL)
			{
				say_error ("unable write initial row");
				return -1;
			}

			if ([[shard executor] snapshot_write_rows:snap] < 0)
				return -1;

			char dummy[2] = {0};
			if (xlog_append_shard_data (snap, [shard id], [shard scn], shard_final|TAG_SYS, sizeof (dummy), dummy) == NULL)
				return -1;
		}
	}

	const char end[] = "END";
	if (xlog_append_data (snap, snap_scn, snap_final|TAG_SYS, strlen (end), end) == NULL)
	{
		say_error ("unable write final row");
		return -1;
	}

	//
	// initial snapshot in compat mode has no rows
	//
	// [XLog close] won't rename empty .inprogress, trick it
	//
	if (xlog_rows (snap) == 0)
		xlog_append_successful (snap, 1);

	if (xlog_flush (snap) == -1)
	{
		say_syserror ("snap flush failed");
		return -1;
	}

	if (xlog_write_eof_mark (snap) == -1)
	{
		say_syserror ("snap close failed");
		return -1;
	}

	if (xlog_inprogress_rename (snap) == -1)
	{
		say_syserror ("snap inprogress rename failed");
		return -1;
	}

	xlog_free (snap);

	say_info ("done");
	return 0;
}
@end

register_source();
