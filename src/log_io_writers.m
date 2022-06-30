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
#import <log_io_writers.h>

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
	 * @brief @a scn, соответствующие последним успешно сохранённым записям
	 *        для шардов
	 *
	 * Это необходимо, так как при создании нового файла журнала нам нужно
	 * записать в заголовок текущие @a scn для всех известных на данном
	 * инстансе шардов. Мы не можем делать это с помощью обращения к
	 * Recovery, так как функция сохранения записей в журнал запускается
	 * в отдельном процессе, чтобы не блокировать остальной код, и не имеет
	 * доступа к последним изменениям глобальных переменных после запуска.
	 */
	i64 state[MAX_SHARD];
};

/**
 * @brief Подсистема сохранения записей в файлах журнала с сохранением трека
 *        @a scn шардов и переключения между файлами журнала
 */
@interface WLog : Object
	{
		/**
		 * @brief Номер последней успешно записанной в файл журнала записи
		 */
		i64 lsn;

		/**
		 * @brief Начальный @a lsn текущего файла журнала для записи
		 */
		i64 begin_lsn;

		/**
		 * @brief Текущий файл журнала для записи
		 */
		XLog* xlog;
	}
@end

@implementation WLog
/**
 * @brief Инициализация журнала с заданной конфигурацией
 */
static id
wlog_init (WLog* _wlog, struct wal_disk_writer_conf* _conf)
{
	assert (_wlog);

	_wlog->lsn       = _conf->lsn;
	_wlog->begin_lsn = 0;
	_wlog->xlog      = nil;

	return _wlog;
}

/**
 * @brief Закрыть журнал
 */
id
wlog_free (WLog* _wlog)
{
	assert (_wlog);

	xlog_free (_wlog->xlog);

	return [_wlog free];
}

/**
 * @brief @a lsn последней записи, успешно сохранённой в журнале
 */
static i64
wlog_lsn (WLog* _wlog)
{
	assert (_wlog);

	return _wlog->lsn;
}

/**
 * @brief Имя текущего файла журнала
 */
static const char*
wlog_filename (WLog* _wlog)
{
	assert (_wlog && _wlog->xlog);

	return xlog_filename (_wlog->xlog);
}

/**
 * @brief Подготовить журнал для записи
 *
 * Данная функция должна вызываться непосредственно перед началом
 * добавления записей в журнал, так как имя файла журнала должно
 * совпадать с @a lsn, который будет назначен первой добавленной
 * туда записи.
 */
static int
wlog_prepare (WLog* _wlog, const i64* _st)
{
	assert (_wlog);

	//
	// Если журнал для записи ещё не открыт, то открываем журнал с сохранением
	// в нём в виде заголовка состояния всех известных на текущий момент шардов
	// данного инстанса
	//
	if (_wlog->xlog == nil)
	{
		//
		// Поскольку данная функция вызывается как только появляется запись
		// для сохранения, то корректно будет назначить файлу журнала имя,
		// совпадающее с @a lsn первой записи в нём
		//
		_wlog->begin_lsn = _wlog->lsn + 1;
		_wlog->xlog = xdir_open_for_write (g_wal_dir, _wlog->begin_lsn, _st);
	}

	//
	// Если журнал не удалось открыть
	//
	if (_wlog->xlog == nil)
	{
		say_syserror ("can't open xlog with lsn:%"PRIi64, _wlog->begin_lsn);
		return -1;
	}

	//
	// Проверяем текущий размер файла журнала и, если необходимо, резервируем
	// дополнительное пространство в 512Кб
	//
	xlog_prealloc (_wlog->xlog, 512*1024);

	return 0;
}

/**
 * @brief Добавить запись в текущий файл журнала
 */
static const struct row_v12*
wlog_append_row (WLog* _wlog, struct row_v12* _row, const void* _data)
{
	assert (_wlog && _wlog->xlog);

	return xlog_append_row (_wlog->xlog, _row, _data);
}

/**
 * @brief Выполнить финальную фиксацию файла журнала на диске и, если необходимо,
 *        ротировать файлы журнала
 */
static i64
wlog_confirm (WLog* _wlog)
{
	assert (_wlog);

	//
	// Время последнего сброса данных на диск
	//
	static ev_tstamp last_flush = 0.0;

	//
	// Если журнал для записи открыт
	//
	if (_wlog->xlog != nil)
	{
		//
		// Сбрасываем данные журнала окончательно на диск. В ответ нам
		// будет возвращен @a lsn последней успешно зафиксированной на
		// диске записи
		//
		i64 confirmed_lsn = xlog_confirm (_wlog->xlog);

		//
		// Если текущий журнал находится в режиме создания и в нём уже
		// есть хотя бы одна запись (то есть файл не пустой)
		//
		if (xlog_inprogress (_wlog->xlog) && (xlog_rows (_wlog->xlog) > 0))
		{
			//
			// Проверяем, что в данном файле журнала до этого ещё не было
			// успешно сохранённых записей
			//
			assert (_wlog->lsn == _wlog->begin_lsn);

			//
			// Если переименовывание файла лога из .xlog.inprogress в .xlog
			// не удалось, то удаляем текущий файл со всеми неподтверждёнными
			// записями, неприятно, но не смертельно
			//
			if (xlog_inprogress_rename (_wlog->xlog) != 0)
			{
				unlink (xlog_filename (_wlog->xlog));
				xlog_free (_wlog->xlog);
				_wlog->xlog = nil;

				//
				// Возвращаем тот же @a lsn, что и был на момент вызова данной
				// процедуры
				//
				return _wlog->lsn;
			}

			//
			// Здесь считаем новый файл журнала окончательно созданным и
			// зафиксированным
			//
			say_info ("created `%s'", xlog_filename (_wlog->xlog));
		}

		//
		// Новое значение @a lsn подтверждённых записей в журнале
		//
		_wlog->lsn = confirmed_lsn;

		//
		// Если сконфигурирована задержка сброса буферов на диск и она истекла
		//
		if ((cfg.wal_fsync_delay >= 0) && ((ev_now () - last_flush) >= cfg.wal_fsync_delay))
		{
			//
			// Сбрасываем данные журнала на диск
			//
			if (xlog_flush (_wlog->xlog) < 0)
			{
				say_syserror ("can't flush %s", xlog_filename (_wlog->xlog));
			}
			else
			{
				//
				// Поскольку сброс буферов и синхронизация с диском могут занять
				// значительное время, то принудительно обновляем его
				//
				ev_now_update ();

				//
				// Запоминаем время завершения последней успешной синхронизации
				//
				last_flush = ev_now ();
			}
		}

		//
		// Если превышен лимит на количество записей на журнал, то закрываем файл
		// журнала. Новый файл журнала будет открыт как только для него появятся
		// записи для сохранения
		//
		if (cfg.rows_per_wal <= xlog_rows (_wlog->xlog))
		{
			xlog_free (_wlog->xlog);
			_wlog->xlog = nil;
		}
	}

	return _wlog->lsn;
}
@end

/**
 * @brief Структура для обработки входящего пакета данных
 */
struct pack
{
	/**
	 * @brief Количество записей в пакете
	 */
	u32 row_count;

	/**
	 * @brief Эпоха, в которой был сформирован пакет
	 */
	i64 epoch;

	/**
	 * @brief Результат обработки пакета для отправки
	 */
	struct wal_reply reply;

	/**
	 * @brief Список строк из входящего пакета для сохранения
	 */
	struct row_v12** rows;
};

/**
 * @brief Максимальное количество пакетов для обработки
 */
#define BATCH_SIZE 1024

/**
 * @brief Отправить результаты обработки пакетов
 */
static int
flush (int _fd, const struct pack* _packs, int _count)
{
	//
	// Буфер для формирования блоков данных
	//
	struct iovec iovbuf[BATCH_SIZE];
	struct iovec* iov = iovbuf;

	//
	// Заполняем вектор блоков данных для передачи
	//
	for (int i = 0; i < _count; ++i)
	{
		iov[i].iov_base = (void*)&_packs[i].reply;
		iov[i].iov_len  = _packs[i].reply.packet_len;
	}

	//
	// Цикл передачи собранного вектора пока не будут отправлены все
	// блоки данных
	//
	do
	{
		//
		// Начинаем отправку с последнего неотправленного вектора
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
		// Отрезаем переданные блоки данных
		//
		do
		{
			//
			// Если размер текущего блока данных меньше или равен размеру
			// переданных данных
			//
			if (iov->iov_len <= r)
			{
				//
				// Уменьшаем размер переданных данных на размер блока
				//
				r -= iov->iov_len;

				//
				// Уменьшаем число неотправленных блоков
				//
				--_count;

				//
				// Переходим к следующему блоку
				//
				++iov;
			}
			//
			// Иначе текущий блок данных отправлен не полностью
			//
			else
			{
				//
				// Корректируем указатель на начало блока и его размер так,
				// чтобы он указывал на непереданный остаток блока
				//
				iov->iov_base += r;
				iov->iov_len  -= r;

				//
				// Переходим к следующей попытки отправки оставшихся
				// блоков
				//
				break;
			}
		}
		while (r > 0);
	}
	while (_count > 0);

	return 0;
}

/**
 * @brief Извлечь из пакета количество записей в нём
 */
static int
pack_row_count (struct tbuf* _rbuf)
{
	//
	// Размер буфера
	//
	int len = tbuf_len (_rbuf);

	//
	// Если размер буфера достаточен для хранения размера
	// пакета
	//
	if (len > sizeof (u32))
	{
		//
		// Указатель на размер пакета
		//
		const u32* p = (const u32*)_rbuf->ptr;

		//
		// Если пакет находится в буфере целиком, то возвращаем
		// количество записей в нём (второе 32-х разрядное число
		// в начале пакета, см. wal_request)
		//
		if (len >= p[0])
			return p[1];

		//
		// Если пакет находится в буфере не полностью, то заранее
		// резервируем место под весь пакет, чтобы уменьшить
		// количество перераспределений памяти
		//
		tbuf_ensure (_rbuf, p[0]);
	}

	//
	// Пакет получен не полностью
	//
	return -1;
}

/**
 * @brief Разбор пакета на составные части
 */
static void
pack_parse (struct pack* _pack, int _row_count, struct tbuf* _rbuf)
{
	//
	// Сразу пропускаем размер пакета и количество записей в нём,
	// эти данные уже были обработаны ранее
	//
	tbuf_ltrim (_rbuf, sizeof (u32[2]));

	//
	// Данные пакета
	//
	_pack->row_count = _row_count;
	_pack->epoch     = read_u64 (_rbuf);
	//
	// Заполняем шаблон ответа
	//
	_pack->reply.packet_len = sizeof (struct wal_reply);
	_pack->reply.row_count  = 0;
	_pack->reply.seq        = read_u64 (_rbuf);
	_pack->reply.epoch      = -1;
	_pack->reply.lsn        = -1;
	_pack->reply.scn        = -1;

	//
	// Распределяем память под указатели на записи в буфере (с инициализацией
	// как NULL-указателей)
	//
	_pack->rows = p0alloc (fiber->pool, _pack->row_count*sizeof (struct row_v12*));

	//
	// Разбираем остаток буфера на записи
	//
	// Запоминаем только указатели. Пока не будет запущен процесс сбора
	// мусора память, в которой находятся сами записи, не будет освобождена
	//
	for (int i = 0; i < _pack->row_count; ++i)
	{
		//
		// Заголовок записи
		//
		_pack->rows[i] = read_bytes (_rbuf, sizeof (struct row_v12));

		//
		// Данные записи просто скипаем, они нам не нужны
		//
		tbuf_ltrim (_rbuf, _pack->rows[i]->len);
	}
}

/**
 * @brief Проверить и установить @a scn шарда и ответа по строке, для которой
 *        подтверждено успешное сохранение в журнале
 */
static void
commit_row (i64* _state, struct wal_reply* _reply, const struct row_v12* _row)
{
	//
	// Если задано в конфигурации, то проверяем, чтобы не было "дырок" в
	// последовательности @a scn. В общем случае @a scn должен представлять
	// собой неубывающую последовательность. Нулевой @a scn представляет
	// собой особый случай принудительного сброса состояния шарда в
	// случае удаления шарда с инстанса
	//
	if (cfg.panic_on_scn_gap && (*_state != 0) && (_row->scn != 0) && ((_row->scn - *_state) != 1) && ((_row->scn - *_state) != 0))
	{
		struct tbuf buf = TBUF (NULL, 0, fiber->pool);
		print_row (&buf, _row, NULL);

		panic ("row->scn:%"PRIi64" shard->scn:%"PRIi64" scn gap(row->scn - shard->scn):%"PRIi64" row:%s",
				_row->scn, *_state, _row->scn - *_state, (const char*)buf.ptr);
	}

	//
	// Устанавливаем параметры ответа - учитываем только записи
	// с @a scn != 0
	//
	if (_row->scn != 0)
	{
		_reply->lsn = _row->lsn;
		_reply->scn = _row->scn;
	}

	//
	// Обновляем состояние шарда для сохранения в заголовке нового
	// файла журнала. Собственно ради этой строчки и писался код для
	// проброса записей с @a scn == 0
	//
	*_state = _row->scn;
}

/**
 * @brief Процедура сохранения записей в журнале, запускаемая в отдельном
 *        процессе
 */
static int
wlog_writer (int _fd, int _cfd __attribute__((unused)), void* _state, int _len)
{
	//
	// Запоминаем и проверяем текущую конфигурацию
	//
	struct wal_disk_writer_conf* conf = _state;
	assert (sizeof (*conf) == _len);

	//
	// Создаём объект для управления файлами журналов
	//
	WLog* wlog = wlog_init ([[WLog alloc] init], conf);

	//
	// Результат завершения данного процесса
	//
	int result = EXIT_FAILURE;

	//
	// Текущая эпоха сохранения записей
	//
	i64 epoch = 0;

	//
	// Время запуска процедуры сохранения записей
	//
	ev_tstamp start_time = ev_now ();

	//
	// Буфер, в котором будем накапливать принятые от родительского
	// процесса пакеты с регистрацией его в модуле освобождения памяти
	// со специальной функцией, которая будет обрезать обработанные
	// блоки памяти
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);

	//
	// Небольшой отладочный вывод
	//
	say_debug("%s: configured lsn:%"PRIi64, __func__, conf->lsn);
	for (int i = 0; i < MAX_SHARD; i++)
	{
		if (conf->state[i] > 0)
			say_debug ("shard:%i scn:%"PRIi64"", i, conf->state[i]);
	}

	//
	// Сбои соединения с родительским процессом обрабатываем
	// самостоятельно, поэтому нет нужды в обработке данного
	// сигнала
	//
	signal (SIGPIPE, SIG_IGN);

	//
	// Отколючаем реакцию на сигнал SIGUSR1, этот сигнал должен
	// обрабатываться родительским процессом
	//
	signal (SIGUSR1, SIG_IGN);

	//
	// Пока не возникнут специальные условия для завершения процесса
	//
	for (;;)
	{
		//
		// Увеличиваем размер буфера для приёма данных минимум до 16Кбайт
		//
		tbuf_ensure (&rbuf, 16*1024);

		//
		// Ждём получения данных от родительского процесса
		//
		ssize_t r = tbuf_recv (&rbuf, _fd);
		if (r < 0 && (errno == EINTR))
			continue;

		//
		// Сбой взаимодействия с родительским процессом, выходим по ошибке
		//
		if (r < 0)
		{
			say_syserror ("recv");
			result = EX_OSERR;
			goto exit;
		}

		//
		// Всё нормально, родительский процесс завершился и мы тоже можем
		// выходить
		//
		if (r == 0)
		{
			result = EX_OK;
			goto exit;
		}

		//
		// FIXME: не совсем понятная мне настройка сброса корки
		//
		if (cfg.coredump > 0 && ((ev_now () - start_time) > cfg.coredump*60))
		{
			maximize_core_rlimit ();

			cfg.coredump = 0;
		}

		//
		// Буфер для хранения полученных пакетов и результатов их обработки
		//
		struct pack packs[BATCH_SIZE];
		//
		// Счётчик обработанных пакетов
		//
		int pack_count = 0;

		//
		// Текущий @a lsn последней успешно сохранённой в журнале записи
		//
		i64 start_lsn = wlog_lsn (wlog);
		assert (start_lsn > 0);

		//
		// Предварительная подготовка журнала
		//
		if (wlog_prepare (wlog, conf->state) == -1)
			++epoch;

		//
		// Поскольку данная процедура выполняется на в ev_loop, то вручную
		// обновляем текущее время
		//
		ev_now_update ();

		//
		// Всего обработано записей
		//
		u32 rows_appended = 0;
		//
		// Из них записей с @a scn == 0
		//
		u32 rows_0_appended = 0;

		//
		// Пока в буфере для пакетов есть место
		//
		for (int i = 0; i < nelem (packs); ++i)
		{
			//
			// Слот под очередной присланный пакет
			//
			struct pack* pack = &packs[i];

			//
			// Число записей в пакете и заодно признак того, что пакет
			// загружен полностью и его можно разбирать
			//
			int row_count = pack_row_count (&rbuf);

			//
			// Если пакет получен не целиком, то завершаем разбор полученных
			// пакетов
			//
			if (row_count < 0)
				break;

			//
			// Разбиваем полученный пакет на строки и заполняем шапку ответа
			//
			pack_parse (pack, row_count, &rbuf);
			say_debug ("pack[%"PRIi64"] in epoch:%"PRIi64" with rows:%i", pack->reply.seq, pack->epoch, row_count);

			//
			// Для всех записей пакета пока не обнаружена смена эпохи (нет ошибки)
			//
			for (int j = 0; (j < row_count) && (pack->epoch == epoch); ++j)
			{
				//
				// Запись пакета
				//
				struct row_v12* row = pack->rows[j];

				//
				// Если данная запись должна быть сохранена в журнале, то пытаемся
				// записать её в текущий файл журнала
				//
				if ((row->scn != 0) && (wlog_append_row (wlog, row, row->data) == NULL))
				{
					say_error ("append_row failed");
					++epoch;
					break;
				}

				say_debug ("%s: row saved to '%s' with shard:%i lsn:%"PRIi64" scn:%"PRIi64" tag:%s len:%u", __func__,
						   wlog_filename (wlog), row->shard_id, row->lsn, row->scn, xlog_tag_to_a (row->tag), row->len);

				//
				// Число сохранённых записей в журнале для пакета и записей из него
				// у которых @a scn == 0 (это ещё не успешно сохранённые записи на
				// диске, а только записанные в журнал, так как здесь они ещё могут
				// болтаться в буферах программы и операционки)
				//
				++pack->reply.row_count;
				//
				// ... из них с @a scn == 0
				//
				if (row->scn == 0)
					++rows_0_appended;
				//
				// ... и всего
				//
				++rows_appended;
			}

			//
			// Число обработанных входящий пакетов
			//
			++pack_count;
		}

		//
		// Если ни одного пакета не было получено и разобрано, то снова ждём
		// прихода данных от основного процесса
		//
		if (pack_count == 0)
			continue;

		//
		// Сбрасываем все записи, добавленные в журнал, на диск, если есть что
		// сбрасывать
		//
		// Общее число подтверждённых записей равно количеству сброшенных на
		// диск и количеству записей с @a scn == 0, которые всегда являются
		// подтверждёнными, так как при их обработке не может возникнуть
		// сбоев
		//
		u32 rows_confirmed = 0;
		if (rows_appended > 0)
			rows_confirmed = (wlog_confirm (wlog) - start_lsn) + rows_0_appended;
		assert (rows_appended >= rows_confirmed);

		//
		// Что-то пошло не так и часть записей не удалось зафиксировать на диске
		//
		if (rows_appended > rows_confirmed)
			++epoch;

		//
		// Для всех обработанных так или иначе пакетов
		//
		for (int i = 0; i < pack_count; ++i)
		{
			//
			// Донастраиваем заголовок ответа - учитываем, что успешно может быть
			// сохранено не более чем в итоге подтверждено
			//
			packs[i].reply.row_count  = MIN (rows_confirmed, packs[i].reply.row_count);
			packs[i].reply.epoch      = epoch;

			//
			// Для всех записей пакета обновляем отслеживаемый статус шардов и
			// некоторые параметры ответа
			//
			// Здесь же на общих основаниях будет сброшен @a scn шарда в ноль, если
			// внешний код запросил прекращение его сохранения в заголовках файлов
			// журналов
			//
			for (int j = 0; j < packs[i].reply.row_count; ++j)
				commit_row (conf->state + packs[i].rows[j]->shard_id, &packs[i].reply, packs[i].rows[j]);

			//
			// Уменьшаем число успешно сохранённых записей на число сохранённых
			// записей из данного пакета
			//
			rows_confirmed -= packs[i].reply.row_count;

			say_debug ("%s: reply[%"PRIi64"] in epoch:%"PRIi64" with rows:%"PRIu32" lsn:%"PRIi64" scn:%"PRIi64, __func__,
					   packs[i].reply.seq, packs[i].reply.epoch, packs[i].reply.row_count,
					   packs[i].reply.lsn, packs[i].reply.scn);
		}

		//
		// Отправляем ответы о сохранении записей родительскому процессу. Если
		// родительский процесс завершился, то тоже молча завершаемся
		//
		if (flush (_fd, packs, pack_count) < 0)
		{
			result = EX_OK;
			goto exit;
		}

		//
		// Чистим всю распределённую память. Здесь же будет очищена и более ненужная
		// память в буфере, в который загружались данные от родительского процесса
		//
		fiber_gc ();
	}

exit:
	//
	// Нам нужно в любом случае корректно закрыть wlog
	//
	wlog_free (wlog);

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
	memset (&reply, 0, sizeof (reply));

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

	//
	// Инициализируем ответ
	//
	reply.seq       = _pack->request->seq;
	reply.epoch     = _pack->request->epoch;
	reply.lsn       = -1;
	reply.scn       = -1;
}

-(u32)
wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row
{
	assert ((_row->scn != 0) || ((_row->tag == 0) && (_row->len == 0)));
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
	if (_row->scn != 0)
		_row->lsn = ++lsn;
	_row->data_crc32c   = 0;
	_row->header_crc32c = 0;

	//
	// Коррекцию результата делаем здесь, поскольку всё равно это муляж
	// реального процесса записи в журнал и сбоев быть не может, а хранить
	// какие-то промежуточные данные не хочется
	//
	if (_row->scn != 0)
	{
		reply.lsn = _row->lsn;
		reply.scn = _row->scn;
	}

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

	//
	// Инициализируем ответ
	//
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
 *        в файлах журналов
 */
@interface XLogWriter : Object<XLogWriter>
	{
		/**
		 * @brief Очередь пакетов для записи в журнал
		 */
		TAILQ_HEAD(wal_pack_tailq, wal_pack) queue;

		/**
		 * @brief Номер @ lsn, присвоенный последней сохранённой в журнале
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
	-(const struct wal_reply*) wal_pack_submit:(struct wal_pack*)_pack;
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
wlog_writer_send (ev_prepare* _ev, int _events __attribute__((unused)))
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
wlog_writer_recv (ev_io* _ev, int _events __attribute__((unused)))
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
	// Ждём получения от процесса сохранения записей на диске хотя бы
	// один полный ответ
	//
	// Проверка на sizeof (u32) нужна чтобы не крашится на сегфолте, если
	// в буфере нет даже полного размера ответа. Вообще говоря с учётом
	// того, что у нас сейчас размер ответа фиксирован, то можно сразу
	// проверять на размер ответа, но лучше так, так более универсально
	// если понадобится опять сделать ответ с переменной длиной
	//
	do
	{
		ssize_t r = rbuf_recv (io, 64*1024);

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
	}
	while ((rbuf_len (io) < sizeof (u32)) && (rbuf_len (io) < *(u32*)io->rbuf.ptr));

	//
	// Пока в буфере есть размер ответа плюс какие-то данные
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
		// Должен быть получен полный wal_reply
		//
		assert (len == sizeof (struct wal_reply));

		//
		// Ответ от процесса сохранения записей в журнале
		//
		struct wal_reply* reply = io->rbuf.ptr;
		//
		// Первый пакет, для которого ждём ответы
		//
		struct wal_pack* pack = TAILQ_FIRST (&xlog->queue);
		//
		// Теоретически здесь возможно получение ответа на пакет, которого уже
		// нет в очереди, поскольку при ошибке мы чистим всю очередь. Пока такие
		// ответы игнорируем с сообщением
		//
		// FIXME: i64 не бесконечный и теоретически возможно его переполнение
		//
		if (reply->seq < pack->seq)
		{
			say_warn ("got reply[%"PRIi64"] with current queue head[%"PRIi64"]", reply->seq, pack->seq);
		}
		//
		// На случай переполнения seq
		//
		else if (reply->seq > pack->seq)
		{
			say_error ("got reply[%"PRIi64"] with current queue head[%"PRIi64"]", reply->seq, pack->seq);
		}
		else
		{
			//
			// Поскольку у нас запись в журнал должна вестись строго последовательно,
			// то порядковый номер полученного ответа должен соответствовать номеру
			// первого ещё необработанного пакета, а его эпоха не может быть меньше
			// эпохи пакета
			//
			assert (pack->seq == reply->seq);
			assert (pack->epoch <= reply->epoch);

			//
			// Если какое-то количество записей пакета было успешно сохранено
			//
			if (reply->row_count > 0)
			{
				//
				// Корректируем собственный @a lsn по последней успешно сохранённой
				// записи (записи с @a scn == 0 в журнале не сохраняются, поэтому
				// для них @a lsn == -1 и их не учитываем)
				//
				if (reply->lsn != -1)
					xlog->lsn = reply->lsn;

				//
				// ... и запускаем соответствующую нить с передачей ей ответа в качестве
				// результата. При этом не важно возникла ошибка сохранения или нет, нам
				// всё равно надо зафиксировать результат. При этом пакет, соответствующий
				// данному ответу будет из очереди удалён в самой нити
				//
				resume (pack->fiber, reply);
			}

			//
			// Если в процессе сохранения записей в журнале возникла ошибка (в этом
			// случае процесс сохранения записей перейдёт в новую эпоху и вернёт её
			// в ответе), то мы вызываем нити для всех пакетов, которые были отправлены
			// на сохранение в предыдущую эпоху с нулевым количеством сохранённых записей
			//
			// Вызываем нити в порядке, обратном постановке пакетов в очередь на
			// сохранение. Это позволяет правильно откатить транзакции, так как
			// они должны откатываться начиная с самой последней
			//
			// FIXME: а если больше?
			//
			if (pack->epoch < reply->epoch)
			{
				//
				// Откатываем все пакеты не глядя на эпохи, так как мы не знаем зависят
				// они друг от друга или нет
				//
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
	assert ((_row->scn != 0) || ((_row->tag == 0) && (_row->len == 0)));
	assert (_row->tag & ~TAG_MASK);
	assert (_pack->fiber == fiber);
	assert (_pack->request->row_count <= WAL_PACK_MAX);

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

-(const struct wal_reply*)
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

	TAILQ_INIT (&queue);
	lsn   = _lsn;
	epoch = 0;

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
		conf->state[i] = [_state scn:i];
		if (conf->state[i] != 0)
			say_info ("configure shard:%i with scn:%"PRIi64, i, conf->state[i]);
	}

	//
	// Запускаем процесс сохранения записей на диск
	//
	wal_writer = spawn_child ("wal_writer", wlog_writer, nil, -1, conf, sizeof (*conf));
	if (wal_writer.pid < 0)
		panic ("unable to start WAL writer");

	//
	// Создаём буфер для общения с процессом сохранения записей в журнале
	//
	io = [[netmsg_io alloc] init];
	netmsg_pool_ctx_init (&ctx, "wal_writer", 4*1024*1024);
	netmsg_io_init (io, &ctx, wal_writer.fd);

	//
	// Настраиваем и запускаем обработчик ответов от процесса сохранения
	// записей в журнале
	//
	ev_init (&io->in, wlog_writer_recv);
	io->in.data = self;
	ev_set_priority (&io->in, 1);
	ev_set_priority (&io->out, 1);
	ev_io_start (&io->in);

	//
	// Настраиваем и запускаем обработчик, который будет передавать
	// процессу сохранения записей в журнале помещённые в очередь
	// на сохранение пакеты записей
	//
	ev_prepare_init (&self->prepare, wlog_writer_send);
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

int
snap_write ()
{
	//
	// Файл снапшота
	//
	XLog* snap;

	//
	// Общее число записей в снапшоте
	//
	u32 total_rows = 0;

	//
	// Снапшот запущен для сохранения в совместимом режиме
	//
	bool legacy_mode = 0;

	say_debug ("%s: LSN:%"PRIi64, __func__, [recovery lsn]);
	if ([recovery lsn] < 0)
		return -1;

	//
	// Формируем таблицу состояний шардов для сохранения в заголовке
	// снапшота. Изначально все значения инициализаруются в 0
	//
	i64* scn = xcalloc (MAX_SHARD, sizeof (*scn));
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		id<Shard> shard = [recovery shard:i];
		if (!shard)
			continue;

		//
		// Запоминаем @a scn состояния шарда
		//
		scn[i] = [shard scn];

		//
		// Число записей в шарде
		//
		total_rows += [[shard executor] snapshot_estimate];

		//
		// Вычисляем режим совместимости
		//
		if ((i == 0) && [shard is_dummy])
		{
			legacy_mode = 1;
			break;
		}
	}

	//
	// Открываем файл для сохранения снапшота с сохранением
	// заголовка
	//
	snap = xdir_open_for_write (g_snap_dir, [recovery lsn], scn);
	if (!snap)
	{
		say_syserror ("can't open snap for writing");
		return -1;
	}

	//
	// Пока снапшот сохраняется его имя файла представляет собой
	// <lsn>.snap.inprogress. После сохранения снапшота файл будет
	// переименован в <lsn>.snap. Учитываем это при выводе сообщения
	// в лог
	//
	{
		const char* snapname = xlog_filename (snap);
		char* snapsfx = strrchr (snapname, '.');
		say_info ("saving snapshot into %*.s'", (int)(snapsfx - snapname), snapname);
	}

	//i64 snap_scn = -1;

	//
	// В режиме совместимости только нулевой шард содержит данные
	//
	if (legacy_mode)
	{
		say_info ("legacy snapshot without multi-sharding");

		struct tbuf snap_ini = TBUF (NULL, 0, fiber->pool);

		//
		// Пишем общее количество записей dummy-шарда
		//
		tbuf_append (&snap_ini, &total_rows, sizeof (total_rows));

		//
		// Пишем контрольную сумму dummy-шарда
		//
		u32 run_crc_log = [[recovery shard:0] run_crc_log];
		tbuf_append (&snap_ini, &run_crc_log, sizeof (run_crc_log));

		//
		// Пишем заглушку для совместимости
		//
		u32 run_crc_mod = 0;
		tbuf_append (&snap_ini, &run_crc_mod, sizeof (run_crc_mod));

		//
		// Начальный @a scn снапшота
		//
		i64 snap_scn = ([recovery lsn] == 1) ? 1 : [[recovery shard:0] scn];
		assert (snap_scn > 0);

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, snap_scn, snap_initial|TAG_SYS, tbuf_len (&snap_ini), snap_ini.ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		//
		// Запускаем сохранение состояния dummy-шарда в снапшот
		//
		if ([[[recovery shard:0] executor] snapshot_write_rows:snap] < 0)
			return -1;

		//
		// Пишем финальную запись снапшота
		//
		const char end[] = "END";
		if (xlog_append_data (snap, snap_scn, snap_final|TAG_SYS, strlen (end), end) == NULL)
		{
			say_error ("unable write final row");
			return -1;
		}
	}
	//
	// В режиме мульти-шардинга сохраняем данные всех непустых шардов
	//
	else
	{
		struct tbuf snap_ini = TBUF (NULL, 0, fiber->pool);

		//
		// Пишем версию снапшота
		//
		u8 ver = 0;
		tbuf_append (&snap_ini, &ver, sizeof (ver));

		//
		// Пишем общее количество записей для всех шардов
		//
		tbuf_append (&snap_ini, &total_rows, sizeof (total_rows));

		//
		// Пишем флаги (FIXME: для совместимости с чем?)
		//
		u32 flags = 0;
		tbuf_append (&snap_ini, &flags, sizeof (flags));

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, -1, snap_initial|TAG_SYS, tbuf_len (&snap_ini), snap_ini.ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		//
		// Для всех шардов
		//
		for (int i = 0; i < MAX_SHARD; ++i)
		{
			//
			// Шард, данные которого будем сохранять
			//
			id<Shard> shard = [recovery shard:i];
			if (!shard)
				continue;

			//
			// Пишем заголовок шарда. Здесь будет сохранена его конфигурация
			// в виде команды shard_create с текущей конфигурацией шарда и
			// @a scn
			//
			if ([shard snapshot_write_header:snap] == NULL)
			{
				say_error ("unable write initial row");
				return -1;
			}

			//
			// Сохраняем состояние шарда в виде набора записей, соответствующих
			// текущему закоммиченному состоянию, соответствующего @a scn шарда
			//
			if ([[shard executor] snapshot_write_rows:snap] < 0)
				return -1;

			//
			// Пишем закрывающую запись шарда
			//
			char dummy[2] = {0};
			if (xlog_append_shard_data (snap, [shard id], [shard scn], shard_final|TAG_SYS, sizeof (dummy), dummy) == NULL)
				return -1;
		}

		//
		// Пишем финальную запись снапшота
		//
		const char end[] = "END";
		if (xlog_append_data (snap, -1, snap_final|TAG_SYS, strlen (end), end) == NULL)
		{
			say_error ("unable write final row");
			return -1;
		}
	}

	//
	// [XLog close] won't rename empty .inprogress, trick it
	//
	// FIXME: вроде сейчас это уже не так, надо проверить
	//
	//if (xlog_rows (snap) == 0)
	//	xlog_append_successful (snap, 1);

	//
	// Пишем метку конца снапшота
	//
	if (xlog_write_eof_mark (snap) == -1)
	{
		say_syserror ("snap close failed");
		return -1;
	}

	//
	// Фиксируем данные снапшота на диске
	//
	if (xlog_flush (snap) == -1)
	{
		say_syserror ("snap flush failed");
		return -1;
	}

	//
	// Переименовываем файл в <lsn>.snap
	//
	if (xlog_inprogress_rename (snap) == -1)
	{
		say_syserror ("snap inprogress rename failed");
		return -1;
	}

	//
	// Закрываем и удаляем снапшот
	//
	xlog_free (snap);

	say_info ("done");
	return 0;
}

register_source();
