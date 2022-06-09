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

#import <util.h>
#import <fiber.h>
#import <objc.h>
#import <log_io.h>
#import <net_io.h>
#import <palloc.h>
#import <pickle.h>
#import <tbuf.h>
#import <say.h>
#import <spawn_child.h>
#import <shard.h>

#include <third_party/crc32.h>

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

/**
 * @brief Состояние шарда, которое используется при занесении
 *        записей в журнал
 */
struct shard_state {
	/**
	 * @brief SCN шарда, зафиксированный в журнале
	 */
	i64 scn;

	/**
	 * @brief SCN шарда, который назначен записям ещё не скинутым
	 *        в журнал
	 */
	i64 wet_scn;

	/**
	 * @brief Накопленная контрольная сумма шарда
	 */
	u32 run_crc;
};

/**
 * @brief Состояние журнала
 */
struct wal_disk_writer_conf {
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
 * @brief Подсистема переключения между журналами
 */
@interface WALDiskWriter: Object
	{
	@public
		/**
		 * @brief Номер последней успешно записанной в журнал записи
		 */
		i64 lsn;

		/**
		 * @brief Текущий журнал для чтения/записи
		 */
		XLog* current_wal;

		/**
		 * @brief Журнал, который будет закрыт и переименован как только
		 *        в новом журнале появится хотя бы одна запись
		 */
		XLog* wal_to_close;
	}

	-(id) init_conf:(const struct wal_disk_writer_conf*)_conf;
	-(const struct row_v12*) append_row:(struct row_v12*)_row data:(const void*)_data;
	-(int) prepare_write:(const struct shard_state*)_st;
	-(i64) confirm_write;
@end

@implementation WALDiskWriter
-(id)
init_conf:(const struct wal_disk_writer_conf*)_conf
{
	[self init];
	lsn = _conf->lsn;

	return self;
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row data:(const void*)_data
{
	_row->tm = ev_now ();

	return [current_wal append_row:_row data:_data];
}

-(int)
prepare_write:(const struct shard_state*)_st
{
	//
	// Если журнал для записи ещё не открыт
	//
	if (current_wal == nil)
	{
		//
		// Инициализируем SCN шардов по переданному массиву состояний
		//
		static i64 scn[MAX_SHARD];
		for (int i = 0; i < MAX_SHARD; ++i)
			scn[i] = _st[i].scn ? _st[i].scn + 1 : 0;

		//
		// Открываем журнал
		//
		current_wal = [wal_dir open_for_write:lsn + 1 scn:scn];
	}

	//
	// Если журнал не удалось открыть
	//
	if (current_wal == nil)
	{
			say_syserror ("can't open wal");
			return -1;
	}

#if HAVE_FALLOCATE && defined(FALLOC_FL_KEEP_SIZE)
	//
	// Увеличиваем размер файла журнала, если его не хватает
	//
	if (current_wal->alloced < (current_wal->offset + 512*1024))
	{
		off_t old_alloced = current_wal->alloced;
		while (current_wal->alloced < current_wal->offset + 512*1024)
			current_wal->alloced += 1024*1024;

		int r = fallocate ([current_wal fileno], FALLOC_FL_KEEP_SIZE, old_alloced, current_wal->alloced - old_alloced);
		if (r == -1)
			say_syserror ("fallocate");
	}
#endif

	return 0;
}

-(i64)
confirm_write
{
	//
	// Время последнего сброса данных на диск
	//
	static ev_tstamp last_flush;

	//
	// Если журнал для записи открыт
	//
	if (current_wal != nil)
	{
		//
		// LSN последней подтверждённой записи в журнале
		//
		i64 confirmed_lsn = [current_wal confirm_write];

		//
		// Если текущий журнал находится в режиме создания и в нём уже есть
		// хотя бы одна запись (то есть файл не пустой)
		//
		if (current_wal->inprogress && ([current_wal rows] > 0))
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
			if ([current_wal inprogress_rename] != 0)
			{
				unlink (current_wal->filename);
				[current_wal free];
				current_wal = nil;

				return lsn;
			}

			//
			// Здесь считаем журнал окончательно созданным
			//
			say_info ("created `%s'", current_wal->filename);

			//
			// Предыдущий журнал можно закрывать, произошло успешное
			// переключение на запись в новый журнал
			//
			[wal_to_close free];
			wal_to_close = nil;
		}

		//
		// Новое значение LSN подтверждённых записей
		//
		lsn = confirmed_lsn;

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
			if ([current_wal flush] < 0)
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
		if ((cfg.rows_per_wal <= [current_wal rows]) || ((lsn + 1)%cfg.rows_per_wal == 0))
		{
			wal_to_close = current_wal;
			current_wal = nil;
		}
	}

	return lsn;
}
@end

struct request {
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
 * @brief Записать запросы в заданный файл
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
request_parse(struct request *request, int row_count, struct tbuf *rbuf)
{
	tbuf_ltrim(rbuf, sizeof(u32[2])); /* drop packet_len & row_count */
	u32 magic = read_u32(rbuf);
	assert(magic == 0xba0babed);

	request->row_count = row_count;
	request->rows = p0alloc(fiber->pool, sizeof(void *) * row_count);
	request->reply = p0alloc(fiber->pool,
				 sizeof(struct wal_reply) +
				 row_count * sizeof(request->reply->row_crc[0]));
	request->reply->seq = read_u64(rbuf);
	request->epoch = read_u64(rbuf);
	request->reply->scn = -1;
	request->reply->lsn = -1;
	request->shard_id = -1;

	for (int i = 0; i < row_count; i++) {
		struct row_v12 *h = read_bytes(rbuf, sizeof(*h));
		tbuf_ltrim(rbuf, h->len); /* row data */
		request->rows[i] = h;
		assert(request->shard_id == -1 || request->shard_id == h->shard_id);
		request->shard_id = h->shard_id;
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
	if (_r->scn > 0)
		_st->wet_scn = _r->scn;
	//
	// Иначе наоборот устаналиваем SCN записи по SCN шарда
	//
	else
		_r->scn = ++_st->wet_scn;
}

static void
commit_scn (struct shard_state* _st, struct wal_reply* _reply, const struct row_v12* _row)
{
	//
	// Если запись не изменяет SCN, то ничего не делаем
	//
	if (!scn_changer (_row->tag))
		return;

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

	run_crc_calc (&_st->run_crc, _row->tag, _row->data, _row->len);
	struct run_crc_hist* row_crc = _reply->row_crc + _reply->crc_count++;
	row_crc->scn   = _row->scn;
	row_crc->value = _st->run_crc;

	_reply->scn = _st->scn = _row->scn;
}

int
wal_disk_writer (int fd, int cfd __attribute__((unused)), void* state, int len)
{
	struct wal_disk_writer_conf* conf = state;
	WALDiskWriter* writer = [[WALDiskWriter alloc] init_conf:conf];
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

	say_debug("%s: configured LSN:%"PRIi64, __func__, conf->lsn);
	for (int i = 0; i < MAX_SHARD; i++)
		if (st[i].scn)
			say_debug("\tShard:%i SCN:%"PRIi64" run_crc:0x%x",
				  i, st[i].scn, st[i].run_crc);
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
		start_lsn = writer->lsn;
		if ([writer prepare_write:st] == -1)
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

				if ([writer append_row:row data:row->data] == NULL) {
					say_error("append_row failed");
					epoch++;
					break;
				}

				rows_appended++;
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
		u32 rows_confirmed = [writer confirm_write] - start_lsn;
		assert(rows_appended >= rows_confirmed);

		if (rows_appended != rows_confirmed) /* some rows failed to flush */
			epoch++;

		for (int i = 0; i < request_count; i++) {
			struct request *request = &requests[i];
			struct wal_reply *reply = request->reply;

			reply->row_count = MIN(rows_confirmed, request->row_count); /* real number rows written to disk */
			reply->packet_len = sizeof(struct wal_reply) +
					    reply->row_count * sizeof(reply->row_crc[0]);
			reply->epoch = epoch;
			if (reply->row_count > 0)
				reply->lsn = request->rows[reply->row_count - 1]->lsn;

			for (int k = 0; k < reply->row_count; k++) {
				const struct row_v12 *row = request->rows[k];
				commit_scn(st + row->shard_id, reply, row);
				if (unlikely((row->tag & TAG_MASK) == shard_alter)) {
					const struct shard_op *sop = (void *)row->data;
					if (!our_shard(sop))
						memset(&st[row->shard_id], 0, sizeof(st[row->shard_id]));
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
	[writer->current_wal free];
	writer->current_wal = nil;
	return result;
}

@implementation DummyXLogWriter
-(i64)
lsn
{
	return lsn;
}

-(void)
incr_lsn:(int)_diff
{
	lsn += _diff;
}

-(id)
init_lsn:(i64)_lsn
{
	[super init];
	lsn = _lsn;

	return self;
}

-(struct wal_reply*)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id
{
	(void)_data;
	(void)_len;
	(void)_tag;
	(void)_id;

	static struct wal_reply reply = { .row_count = 1 };

	reply.scn = ++lsn;
	return &reply;
}

-(struct wal_reply*)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id rscn:(i64)_rscn
{
	(void)_rscn;

	return [self submit:_data len:_len tag:_tag shard_id:_id];
}
@end

@implementation XLogWriter
static void
wal_disk_writer_input_dispatch (ev_io* _ev, int _events __attribute__((unused)))
{
	static struct wal_reply err_reply;

	XLogWriter* self = _ev->data;
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, in);
	struct tbuf* rbuf = &io->rbuf;

	//
	// FIXME: Вообще не понимаю смысла условия выхода из цикла - типа пока
	//        в буфере нет свободного места, то продолжаем попытки чтения
	//        в этот буфер?
	//
	ssize_t r;
	do
		r = rbuf_recv (io, 64*1024);
	while (tbuf_free (rbuf) == 0);

	if (r == 0)
		panic ("WAL writer connection EOF");

	if (r < 0)
	{
		if ((errno != EAGAIN) && (errno != EWOULDBLOCK) && (errno != EINTR))
		{
			say_syserror ("%s: recv", __func__);
			panic ("WAL writer connection read error");
		}
	}

	//
	// Пока остаются необработанные ответы
	//
	while (rbuf_len (io) > sizeof (u32))
	{
		int len = *(u32*)rbuf->ptr;
		if (rbuf_len (io) < len)
			break;

		struct wal_pack*  pack = TAILQ_FIRST (&self->wal_queue);
		struct wal_reply* reply = rbuf->ptr;
		assert (pack->seq == reply->seq);

		//
		// Если от процесса, пишушего данные журнала на диск, получено сообщение
		// об успешной записи, то устанавливаем его в качестве результат работы
		// для нити, которая запрашивала запись в журнал, и запускаем её
		//
		if (reply->row_count > 0)
			resume (pack->fiber, reply);

		//
		// Отменяем результаты всех запросов на запись, которые пришли до
		// возникновения ошибки записи
		//
		// Это, например позволит отменить все транзакции в модуле BOX,
		// результаты которых были поставлены в очередь на запись после
		// транзакции, результат которой не записался, но до того, как
		// возникла ошибка записи транзакции. Эти транзакции так же должны
		// быть отменены вместе с неуспешной транзакцией, так как были
		// основаны на её результатах
		//
		if (reply->epoch > self->epoch)
		{
			struct wal_pack* tmp;
			TAILQ_FOREACH_REVERSE_SAFE (pack, &self->wal_queue, wal_pack_tailq, link, tmp)
			{
				assert (pack->epoch == self->epoch);
				resume (pack->fiber, &err_reply); /* row_count == 0 => error */
			}

			self->epoch = reply->epoch;
		}
		else if (reply->epoch < self->epoch)
		{
			assert (reply->row_count == 0);
		}

		rbuf_ltrim (io, len);
	}

	netmsg_pool_ctx_gc (&self->ctx);
}

-(i64)
lsn
{
	return lsn;
}

-(const struct child*)
wal_writer
{
	return &wal_writer;
}

void
optimistic_write (ev_prepare* _ev, int _events __attribute__((unused)))
{
	XLogWriter* self = container_of (_ev, XLogWriter, prepare);
	struct netmsg_io* io = self->io;

	if (io->wbuf.bytes > 0)
	{
		ssize_t r;
		do
			r = netmsg_writev (io->fd, &io->wbuf);
		while (r > 0);

		if (r < 0)
		{
			say_syswarn ("writev() to %s failed, closing connection", net_fd_name (io->fd));
			[io close];
			return;
		}
	}

	if (io->wbuf.bytes > 0)
		ev_io_start (&io->out);
	else
		ev_io_stop (&io->out);
}

-(id)
init_lsn:(i64)_lsn state:(id<RecoveryState>)_state
{
	assert (_lsn > 0);
	assert (!([_state shard:0] && [_state shard:0]->dummy) || [[_state shard:0] scn] > 0);

	TAILQ_INIT (&wal_queue);
	lsn = _lsn;
	state = _state;

	if (cfg.rows_per_wal <= 4)
		panic ("inacceptable value of 'rows_per_wal'");

	say_info ("Configuring WAL writer LSN:%"PRIi64, lsn);

	struct wal_disk_writer_conf* conf = xcalloc (1, sizeof (struct wal_disk_writer_conf));
	conf->lsn = lsn;
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		id<Shard> shard = [state shard:i];
		if (shard)
		{
			conf->st[i].scn = [shard scn];
			conf->st[i].run_crc = [shard run_crc_log];

			if (conf->st[i].scn)
				say_info ("\tShard:%i SCN:%"PRIi64, i, conf->st[i].scn);
		}
	}

	wal_writer = spawn_child ("wal_writer", wal_disk_writer, nil, -1, conf, sizeof (*conf));
	if (wal_writer.pid < 0)
		panic ("unable to start WAL writer");

	io = [netmsg_io alloc];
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

-(struct wal_reply*)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id
{
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn = 0;
	row.tag = _tag;
	row.shard_id = _id;

	struct wal_pack pack;
	wal_pack_prepare (self, &pack);
	wal_pack_append_row (&pack, &row);
	wal_pack_append_data (&pack, _data, _len);

	return [self wal_pack_submit];
}

-(struct wal_reply*)
submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id rscn:(i64)_rscn
{
	struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn = 0;
	row.tag = _tag;
	row.shard_id = _id;
	memcpy (row.remote_scn, &_rscn, 6);

	struct wal_pack pack;
	wal_pack_prepare (self, &pack);
	wal_pack_append_row (&pack, &row);
	wal_pack_append_data (&pack, _data, _len);

	return [self wal_pack_submit];
}

void
wal_pack_prepare (XLogWriter* _w, struct wal_pack* _pack)
{
	TAILQ_INSERT_TAIL (&_w->wal_queue, _pack, link);

	_pack->netmsg = &_w->io->wbuf;
	_pack->fiber  = fiber;
	_pack->seq    = _w->seq++;
	_pack->epoch  = _w->epoch;

	_pack->request = net_add_alloc (_pack->netmsg, sizeof (*_pack->request));
	_pack->request->packet_len = sizeof (*_pack->request);
	_pack->request->magic      = 0xba0babed;
	_pack->request->seq        = _pack->seq;
	_pack->request->epoch      = _pack->epoch;
	_pack->request->row_count  = 0;
}

u32
wal_pack_append_row (struct wal_pack* _pack, struct row_v12* _row)
{
	assert (_pack->request->row_count <= WAL_PACK_MAX);
	assert (_row->tag & ~TAG_MASK);

	int row_len = sizeof (*_row) + _row->len;

	_pack->request->packet_len += row_len;
	_pack->request->row_count++;

	if (row_len < 512)
	{
		_pack->row = net_add_alloc (_pack->netmsg, row_len);
		memcpy (_pack->row, _row, row_len);
	}
	else
	{
		_pack->row = _row;
		net_add_iov (_pack->netmsg, _row, row_len);
	}

	return WAL_PACK_MAX - _pack->request->row_count;
}

void
wal_pack_append_data (struct wal_pack* _pack, const void* _data, size_t _len)
{
	_pack->request->packet_len += _len;
	_pack->row->len += _len;

	if (_len < 512)
		net_add_iov_dup (_pack->netmsg, _data, _len);
	else
		net_add_iov (_pack->netmsg, _data, _len);
}

-(struct wal_reply*)
wal_pack_submit
{
	struct wal_pack*  pack = TAILQ_LAST (&wal_queue, wal_pack_tailq);
	struct wal_reply* reply = yield ();

	if (reply->row_count == 0)
		say_warn ("WAL writer returned error status");
	else
		lsn = reply->lsn;

	say_debug ("%s: => rows:%i LSN:%"PRIi64, __func__, reply->row_count, lsn);
	TAILQ_REMOVE (&wal_queue, pack, link);

	return reply;
}
@end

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

	snap = [snap_dir open_for_write:[state lsn] scn:scn];
	if (!snap)
	{
		say_syserror ("can't open snap for writing");
		return -1;
	}

	//
	// We don't handle write errors here because snapshot can't be
	// partially saved. so, disable wet row tracking
	//
	snap->no_wet = true;

	//
	// While saving a snapshot, snapshot name is set to <lsn>.snap.inprogress.
	// When done, the snapshot is renamed to <lsn>.snap.
	//
	char* filename = strdup (snap->filename);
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

		if ([snap append_row:snap_ini->ptr len:tbuf_len (snap_ini) scn:snap_scn tag:snap_initial|TAG_SYS] == NULL)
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

		if ([snap append_row:snap_ini->ptr len:tbuf_len (snap_ini) scn:snap_scn tag:snap_initial|TAG_SYS] == NULL)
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

			char dummy[2] = { 0 };
			if ([snap append_row:dummy len:sizeof(dummy) shard:shard tag:shard_final|TAG_SYS] == NULL)
				return -1;
		}
	}

	const char end[] = "END";
	if ([snap append_row:end len:strlen (end) scn:snap_scn tag:snap_final|TAG_SYS] == NULL)
	{
		say_error ("unable write final row");
		return -1;
	}

	//
	// initial snapshot in compat mode has no rows
	//
	// [XLog close] won't rename empty .inprogress, trick it
	//
	if ([snap rows] == 0)
		[snap append_successful:1];

	if ([snap flush] == -1)
	{
		say_syserror ("snap flush failed");
		return -1;
	}

	if ([snap write_eof_marker] == -1)
	{
		say_syserror ("snap close failed");
		return -1;
	}

	if ([snap inprogress_rename] == -1)
	{
		say_syserror ("snap inprogress rename failed");
		return -1;
	}

	[snap free];

	say_info ("done");
	return 0;
}
@end

register_source();
