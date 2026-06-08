/**
 * @file
 * @brief Модуль асинхронной работы с глобальным журналом
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sysexits.h>

#include <net_io.h>
#include <palloc.h>
#include <vbuf.h>
#include <say.h>
#include <spawn_child.h>

#include <log_io.h>
#include <log_io_notify.h>
#include <log_io_recovery.h>
#include "log_io_wlog.h"

/**
 * @brief Подсистема сохранения записей в файлах журнала с сохранением трека
 *        @a scn шардов и переключения между файлами журнала
 *
 * Объект данного класса используется в отдельном процессе и для остального
 * кода не виден и напрямую не используется, только через отправку сообщений.
 */
@interface _WLog : Object
	{
		/**
		 * @brief Указатель на место хранения текущего состояния журнала
		 */
		struct wlog_state* m_wstate;

		/**
		 * @brief Текущий файл журнала для записи
		 *
		 * Файл создаётся только когда приходит первая запись для сохранения
		 * в нём.
		 */
		XLog* m_xlog;
	}

	/**
	 * @brief Инициализация журнала с заданной конфигурацией
	 *
	 * Используем имя с подчерком в начале, чтобы не пересекалось с именами
	 * WLogDummy::init_with_wstate и WLog::init_with_wstate. Иначе не
	 * собирается, так как _WLog не поддерживаем протокол WLog.
	 */
	-(_WLog*) _init_with_wstate:(struct wlog_state*)_state;

	/**
	 * @brief Закрыть журнал
	 */
	-(id) free;
@end

@implementation _WLog
static inline struct wlog_state*
_wlog_wstate (_WLog* _wlog)
{
	assert (_wlog);

	return _wlog->m_wstate;
}

/**
 * @brief Текущий файл лога для записи
 */
static inline XLog*
_wlog_xlog (_WLog* _wlog)
{
	assert (_wlog);

	return _wlog->m_xlog;
}

/**
 * @brief Подготовить журнал для записи
 *
 * Данная функция должна вызываться непосредственно перед началом добавления
 * записей в журнал, так как имя файла журнала должно совпадать с @a lsn,
 * который будет назначен первой добавленной туда записи. Да и в принципе
 * в журнале должна быть хотя бы одна запись, иначе может возникнуть конфликт
 * по именам файлов журнала.
 *
 * В принципе этот метод можно вызывать хоть перед каждой записью, если журнал
 * открыт, то просто будет дополнительно аллоцировано место в нём при необходимости.
 */
static int
_wlog_prepare (_WLog* _wlog)
{
	assert (_wlog);

	//
	// Если журнал для записи ещё не открыт, то открываем журнал в синхронном
	// режиме с сохранением в нём в виде заголовка текущего состояния журнала
	//
	// Поскольку данная функция вызывается как только появляется запись для
	// сохранения, то корректно будет назначить файлу журнала имя, совпадающее
	// с @a lsn первой записи в нём (то есть следующей за @a lsn записи,
	// сохранённой в предыдущем файле журнала)
	//
	// Для журнала никогда не используем учёт ограничений скорости обмена данными
	// с диском чтобы они писались с максимально возможной скоростью
	//
	if (!_wlog->m_xlog)
	{
		_wlog->m_xlog = xdir_open_for_write (g_wlog_dir, XLOG_MODE_SYNC, 0.0,
											 _wlog_wstate (_wlog));

		//
		// Для нового файла журнала всегда резервируем место на диске
		//
		if (_wlog->m_xlog)
			xlog_prealloc (_wlog->m_xlog);
	}

	//
	// Если журнал не удалось открыть
	//
	if (!_wlog->m_xlog)
	{
		say_syserror ("%s: can't create xlog with lsn:%"PRIu64, __func__, _wlog->m_wstate->lsn + 1);
		return -1;
	}

	return 0;
}

/**
 * @brief Добавить запись в текущий файл журнала
 */
static const struct row_v14*
_wlog_append_row (_WLog* _wlog, struct row_v14* _row, const void* _data)
{
	assert (_wlog);

	//
	// Предварительная подготовка журнала
	//
	if (_wlog_prepare (_wlog) < 0)
		return NULL;

	//
	// Добавляем запись в текущий журнал
	//
	return xlog_append_row (_wlog->m_xlog, _row, _data);
}

/**
 * @brief Выполнить финальную фиксацию файла журнала на диске и, если
 *        необходимо, ротировать файлы журнала
 *
 * @return @a lsn последней успешно подтверждённой записи.
 */
static u64
_wlog_confirm (_WLog* _wlog)
{
	assert (_wlog);

	//
	// Время последнего сброса данных на диск
	//
	static ev_tstamp g_last_flush = 0.0;

	//
	// Если журнал для записи открыт
	//
	if (_wlog->m_xlog)
	{
		//
		// Сбрасываем данные журнала в ядро (пока не на диск). В ответ нам
		// будет возвращен @a lsn последней успешно сохранённой записи
		//
		u64 lsn = xlog_confirm (_wlog->m_xlog);
		//
		// При фатальной ошибке падаем больше ничего не трогая
		//
		if (xlog_fatal (_wlog->m_xlog))
			panic_syserror ("%s: fatal '%s'", __func__, xlog_filename (_wlog->m_xlog));

		//
		// Новое значение @a lsn подтверждённых записей в журнале
		//
		_wlog->m_wstate->lsn = lsn;

		//
		// Если текущий журнал находится в режиме создания и в нём уже есть
		// хотя бы одна успешно сохранённая запись
		//
		if (xlog_inprogress (_wlog->m_xlog) && ((xlog_rows (_wlog->m_xlog) - xlog_wet_rows (_wlog->m_xlog)) > 0))
		{
			//
			// Если переименовывание файла лога из .xlog.inprogress в .xlog не
			// удалось, то возвращаем последний успешно сохранённый @a lsn,
			// попробуем переименовать файл в следующий раз
			//
			if (xlog_inprogress_rename (_wlog->m_xlog) != 0)
				return _wlog->m_wstate->lsn;

			//
			// Здесь считаем новый файл журнала окончательно созданным и
			// зафиксированным
			//
			say_info ("%s: create xlog: '%s'", __func__, xlog_filename (_wlog->m_xlog));
		}

		//
		// Если задана задержка синхронизации данных с диском и она истекла
		//
		// * wal_fsync_delay <  0 - синхронизация отключена
		// * wal_fsync_delay == 0 - синхронизация выполняется для каждого вызова
		//                         _wlog_confirm
		// * wal_fsync_delay >  0 - синхронизация выполняется не чаще, чем раз в
		//                          заданный период
		//
		if ((cfg.wal_fsync_delay >= 0) && ((ev_now () - g_last_flush) >= cfg.wal_fsync_delay))
		{
			//
			// Синхронизируем данные файла с диском
			//
			if (xlog_sync (_wlog->m_xlog) < 0)
			{
				say_syserror ("%s: can't flush '%s' with error", __func__, xlog_filename (_wlog->m_xlog));
				//
				// При фатальной ошибке падаем больше ничего не трогая
				//
				if (xlog_fatal (_wlog->m_xlog))
					panic_syserror ("%s: fatal '%s' with error", __func__, xlog_filename (_wlog->m_xlog));
			}

			//
			// Обновляем время последней сохранённой записи. Запись идёт
			// синхронно, но в начале каждого цикла обработки записей время
			// обновляется. Однако поскольку операция синхронизации это
			// долгая операция, то здесь используем ev_time, а не ev_now,
			// чтобы учесть время синхронизации данных
			//
			g_last_flush = ev_time ();
		}

		//
		// Если превышен лимит на количество записей на журнал, то закрываем файл
		// журнала. Новый файл журнала будет открыт как только для него появятся
		// записи для сохранения
		//
		if (cfg.rows_per_wal <= xlog_rows (_wlog->m_xlog))
		{
			xlog_free (_wlog->m_xlog);
			_wlog->m_xlog = nil;

			//
			// Закрытие файла это тоже синхронизация с диском и тоже длительна
			// операция, поэтому обновляем время синхронизации
			//
			g_last_flush = ev_time ();
		}
	}

	return _wlog->m_wstate->lsn;
}

/**
 * @brief Разрезать журнал
 */
static void
_wlog_cut (_WLog* _wlog)
{
	assert (_wlog);

	//
	// Проверяем, что мы можем закрыть текущий файл журнала, так как в нём не
	// осталось ни одной несохранённой записи ну или текущего файла журнала нет
	//
	assert (!_wlog->m_xlog || (!xlog_inprogress (_wlog->m_xlog) &&
							   (xlog_rows (_wlog->m_xlog) > 0) &&
							   (xlog_wet_rows (_wlog->m_xlog) == 0)));

	//
	// Если открыт файл журнала для записи, то закрываем его. Новый будет открыт
	// при появлении новой записи
	//
	xlog_free (_wlog->m_xlog);
	_wlog->m_xlog = nil;
}

-(_WLog*)
_init_with_wstate:(struct wlog_state*)_wstate
{
	m_wstate = _wstate;
	m_xlog   = nil;

	return self;
}

-(id)
free
{
	xlog_free (m_xlog);

	return [super free];
}
@end

/**
 * @brief Структура для обработки входящего пакета данных
 *
 * Данная структура используется отдельным процессом сохранения записей на диск
 * и в остальных частях программы не доступна.
 */
struct _Pack
{
	/**
	 * @brief Количество записей в пакете
	 */
	u32 row_count;

	/**
	 * @brief Эпоха, в которой был сформирован пакет
	 */
	u64 epoch;

	/**
	 * @brief Результат обработки пакета для отправки
	 */
	struct wlog_reply reply;

	/**
	 * @brief Список строк из входящего пакета для сохранения
	 */
	struct row_v14** rows;
};

/**
 * @brief Максимальное количество пакетов для обработки за один раз
 */
#define BATCH_SIZE 1024

/**
 * @brief Отправить результаты обработки пакетов обратно процессу, который
 *        передал записи для сохранения
 */
static ssize_t
_wlog_send (int _fd, const struct _Pack* _packs, size_t _count)
{
	assert (_fd >= 0);
	assert (_packs);
	assert (_count > 0);

	//
	// Буфер для формирования блоков данных
	//
	struct iovec iovbuf[_count];
	struct iovec* iov = iovbuf;

	//
	// Заполняем вектор блоков данных для передачи
	//
	for (size_t i = 0; i < _count; ++i)
	{
		iov[i].iov_base = (void*)&_packs[i].reply;
		iov[i].iov_len  = _packs[i].reply.packet_len;
	}

	//
	// Цикл передачи собранного вектора пока не будут отправлены все
	// блоки данных
	//
	ssize_t done = 0;
	do
	{
		//
		// Начинаем отправку с последнего неотправленного вектора
		//
		ssize_t r = writev (_fd, iov, _count);

		//
		// Требуется повтор последней попытки записи. Никаких EAGAIN
		// и прочего не будет, поскольку запись синхронная
		//
		if (errno == EINTR)
			continue;

		//
		// Ошибка записи
		//
		if (r <= 0)
			return r;

		//
		// Подсчитываем объём переданных данных
		//
		done += r;

		//
		// Распределяем переданные данные по блокам для отправки
		//
		do
		{
			//
			// Если размер текущего блока данных меньше или равен размеру
			// переданных данных
			//
			if ((ssize_t)iov->iov_len <= r)
			{
				//
				// Уменьшаем размер переданных данных на размер блока
				//
				r -= iov->iov_len;

				//
				// Переходим к следующему блоку
				//
				++iov;

				//
				// Уменьшаем число неотправленных блоков
				//
				--_count;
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
				// Отправленные данные полностью распределены
				//
				r = 0;
			}
		}
		while (r > 0);
	}
	while (_count > 0);

	return done;
}

/**
 * @brief Размер пакета или -1, если в буфере нет полного пакета
 */
static int
_wlog_pack_size (struct vbuf* _rbuf)
{
	//
	// Размер буфера
	//
	int len = vbuf_len (_rbuf);

	//
	// Если размер буфера недостаточен для хранения заголовка пакета
	//
	if (len < (int)sizeof (struct wlog_request))
		return -1;

	//
	// Указатель на заголовок пакета
	//
	const struct wlog_request* req = _rbuf->ptr;

	//
	// Если пакет не находится в буфере целиком
	//
	if (len < (int)req->packet_len)
		return -1;

	//
	// Возвращаем размер пакета
	//
	return (int)req->packet_len;
}

/**
 * @brief Разбор пакета на составные части
 */
static int
_wlog_pack_parse (struct _Pack* _pack, struct vbuf* _rbuf)
{
	//
	// Проверяем наличие целого пакета в буфере
	//
	if (_wlog_pack_size (_rbuf) < 0)
		return -1;

	//
	// Читаем заголовок пакета
	//
	// assert на случай прихода мусора от родителя. При нормальной работе
	// быть не должно, так как зеркальная проверка выполняется при формировании
	// запроса
	//
	const struct wlog_request* req = vbuf_read_bytes (_rbuf, sizeof (*req));
	assert (req->row_count <= WLOG_PACK_MAX);

	//
	// Данные пакета
	//
	_pack->row_count = req->row_count;
	_pack->epoch     = req->epoch;

	//
	// Заполняем шаблон ответа. В шаблоне количество записей и эпоха изначально
	// не определены, так как они могут отличаться от параметров запроса
	//
	_pack->reply.packet_len = sizeof (struct wlog_reply);
	_pack->reply.row_count  = 0;
	_pack->reply.seq        = req->seq;
	_pack->reply.epoch      = 0;
	_pack->reply.lsn        = 0;
	_pack->reply.scn        = 0;
	_pack->reply.ssn        = 0;

	//
	// Распределяем память под указатели на записи в буфере (с инициализацией
	// как NULL-указателей)
	//
	_pack->rows = p0alloc (fiber->pool, _pack->row_count*sizeof (struct row_v14*));
	assert (_pack->rows);

	//
	// Разбираем остаток пакета на записи
	//
	// Запоминаем только указатели. Пока не будет запущен процесс сбора мусора
	// память, в которой находятся сами записи, не будет удалена
	//
	for (u32 i = 0; i < _pack->row_count; ++i)
	{
		//
		// Заголовок записи
		//
		_pack->rows[i] = vbuf_read_bytes (_rbuf, sizeof (struct row_v14));

		//
		// Данные записи просто скипаем, они нам здесь не нужны
		//
		(void)vbuf_read_bytes (_rbuf, _pack->rows[i]->len);
	}

	//
	// Возвращаем число записей в пакете
	//
	return (int)_pack->row_count;
}

/**
 * @brief Проверить, что запись является управляющей командой
 */
static inline bool
_wlog_is_sys (const struct row_v14* _row)
{
	assert (_row);

	return (_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SYS;
}

/**
 * @brief Проверить и установить @a scn шарда и ответа по строке, для которой
 *        подтверждено успешное сохранение в журнале
 *
 * FIXME: передавать сюда wlog_state
 */
static void
_wlog_commit_row (_WLog* _wlog, struct wlog_reply* _reply, const struct row_v14* _row)
{
	assert (_wlog);
	assert (_row);
	assert ((_row->shard_id < MAX_SHARDS) || (_row->shard_id == SHARD_ID_UNDEFINED));

	//
	// Указатель на состояние шарда в состоянии журнала
	//
	u64* scn = NULL;
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		scn = _wlog_wstate (_wlog)->scn + _row->shard_id;

	//
	// Обёртываем через will_say, чтобы не вычислять параметры для вывода
	// в лог, если в лог всё равно ничего не будет выведено
	//
	if (will_say (DEBUG3))
	{
		struct vbuf out;
		vbuf_rwpool (&out, fiber->pool);
		print_row (&out, _row, NULL, NULL);

		say_debug3 ("%s: host:%s shard:%"PRIu16" wstate::scn:%"PRIu64" row:%.*s",
					__func__, cfg.hostname, _row->shard_id, (scn ? *scn : 0),
					vbuf_len (&out), (const char*)out.ptr);
	}

	//
	// Если задано в конфигурации, то проверяем, чтобы не было "откатов" в
	// последовательности @a scn. В общем случае @a scn должен представлять
	// собой неубывающую последовательность, но не обязательно монотонную
	//
	// Название *_gap историческое, связанное с тем, что в предыдущих версиях
	// проверялось не только отсутствие "откатов", но и отсутствие "дырок". Но
	// сейчас это уже не так, так как @a scn могут иметь "разрывы"
	//
	if (cfg.panic_on_scn_gap && scn && (_row->scn > 0) && (_row->scn < *scn))
	{
		struct vbuf out;
		vbuf_rwpool (&out, fiber->pool);
		print_row (&out, _row, NULL, NULL);

		panic ("%s host:%s gap in scn found state->scns[%"PRIu16"]:%"PRIu64" row:%.*s",
			   __func__, cfg.hostname, _row->shard_id, (scn ? *scn : 0),
			   vbuf_len (&out), (const char*)out.ptr);
	}

	//
	// "Коммит" записей
	//
	switch (_row->tag)
	{
		//
		// Команда установки scn шарда в заданное значение
		//
		case wlog_scn|TAG_TYPE_SYS:
			assert (scn);
			_reply->scn = *scn = _row->scn;
			break;

		//
		// Команда принудительной обрезки журнала
		//
		case wlog_cut|TAG_TYPE_SYS:
			assert (!scn);
			_wlog_cut (_wlog);
			break;

		//
		// Остальные записи
		//
		default:
			assert (!_wlog_is_sys (_row));
			if (scn)
			{
				_reply->scn = *scn = _row->scn;
				_reply->ssn = _row->ssn;
			}
			_reply->lsn = _row->lsn;
			break;
	}
}

/**
 * @brief Процедура сохранения записей в журнале, запускаемая в отдельном
 *        процессе
 */
static int
_wlog_run (int _parent_fd, int _fd _unused_, void* _wstate, int _len _unused_)
{
	struct wlog_state* wstate = (struct wlog_state*)_wstate;
	assert (sizeof (*wstate) == _len);

	//
	// Создаём объект для управления файлами лога. Этот объект будет работать
	// с данными в переменной _wstate, так как сохраняет указатель на неё, а не
	// копирует её себе. Это безопасно, так как данная функция никогда не
	// возвращает управления
	//
	_WLog* wlog = [[_WLog alloc] _init_with_wstate:wstate];
	assert (wlog);

	//
	// Результат завершения данного процесса
	//
	int result = EXIT_FAILURE;

	//
	// Текущая эпоха сохранения записей
	//
	// Должна начанаться с той же цифры, что и при инициализации WLog, который
	// будет отправлять сюда данные. Поскольку значение эпохи нигде не сохраняется,
	// то всегда инициализируем её в 1
	//
	u64 epoch = 1;

	//
	// Время запуска процедуры сохранения записей
	//
	ev_tstamp start_time = ev_time ();

	//
	// Буфер, в котором будем накапливать принятые от родительского процесса
	// пакеты
	//
	struct vbuf rbuf;
	vbuf_rwchunk (&rbuf);

	//
	// Небольшой отладочный вывод
	//
	if (will_say (DEBUG))
	{
		say_debug ("%s: wstate::lsn:%"PRIu64, __func__, wstate->lsn);
		for (u16 i = 0; i < MAX_SHARDS; i++)
		{
			if (wstate->scn[i] > 0)
				say_debug ("%s: wstate::scn[%"PRIu16"]: %"PRIu64, __func__, i, wstate->scn[i]);
		}
	}

	//
	// Сбои соединения с родительским процессом обрабатываем самостоятельно,
	// поэтому нет нужды в обработке данного сигнала
	//
	signal (SIGPIPE, SIG_IGN);

	//
	// Отключаем реакцию на сигнал SIGUSR1, этот сигнал должен обрабатываться
	// только родительским процессом
	//
	signal (SIGUSR1, SIG_IGN);

	//
	// Отключаем реакцию на сигнал SIGUSR2, этот сигнал должен обрабатываться
	// только родительским процессом
	//
	signal (SIGUSR2, SIG_IGN);

	@try
	{
		//
		// Пока не возникнут специальные условия для завершения процесса
		//
		for (;;)
		{
			//
			// Если задано время увеличения лимита размера коры до максимального
			// значения и оно превышено, то задираем лимит в максимум
			//
			if ((cfg.coredump > 0.0) && ((ev_time () - start_time) >= cfg.coredump))
			{
				maximize_core_rlimit ();
				cfg.coredump = 0;
			}

			//
			// Если в буфере нет данных для обработки, то ждём получения дополнительных
			// данных от родительского процесса
			//
			// В буфере могли остаться необработанные пакеты от предыдущего прохода,
			// если была встречена последовательность управляющих команд и тогда нам
			// надо дообработать оставшиеся данные не дожидаясь дополнительных данных
			// от родительского процесса
			//
			// Или данные могли быть получены не полностью (хотя буфер и не пуст) и
			// тогда надо ждать дополнительных данных от родительского процесса
			//
			// _wlog_pack_row_count выполняется очень быстро, так как выполняет
			// только вычисления и она гарантирует, что в буфере полностью
			// находится как минимум один пакет. Пустой буфер в ней так же
			// корректно обрабатывается
			//
			// Ожидание делаем в цикле, так как нам нужно дождаться полного пакета,
			// который может присылаться по частям
			//
			while (_wlog_pack_size (&rbuf) < 0)
			{
				//
				// Каждый раз перед приёмом данных гарантируем, что у нас не менее
				// 16Кбайт свободной памяти в буфере
				//
				vbuf_ensure (&rbuf, 16*1024);

				//
				// Здесь повисаем в блокирующем режиме, пока не придут данные, так
				// как всё равно _wlog_run работает в отдельном процессе
				//
				errno = 0;
				ssize_t r = vbuf_recv (_parent_fd, &rbuf);
				if ((r < 0) && (errno == EINTR))
					continue;

				//
				// Сбой взаимодействия с родительским процессом, выходим по ошибке
				//
				if (r < 0)
				{
					say_sysinfo ("%s: parent process gone, exiting", __func__);
					result = EX_OK;
					goto exit;
				}
				//
				// Всё нормально, родительский процесс завершился и мы тоже можем
				// выходить
				//
				if (r == 0)
				{
					say_info ("%s: parent process gone, exiting", __func__);
					result = EX_OK;
					goto exit;
				}
			}

			//
			// Буфер для хранения полученных пакетов и результатов их обработки
			//
			struct _Pack packs[BATCH_SIZE];
			//
			// Счётчик обработанных пакетов
			//
			int pack_count = 0;

			//
			// Текущий lsn последней успешно сохранённой в журнале записи.
			// Сохраняем, чтобы вычислить реальное число сохранённых записей
			//
			u64 lsn = wstate->lsn;
			assert (lsn > 0);

			//
			// Обновляем текущее время
			//
			ev_now_update ();

			//
			// Засекаем время начала сброса пакета записей на диск
			//
	#if CFG_warn_wal_time
			ev_tstamp a = 0.0;
			if (cfg.warn_wal_time > BACKEND_MINTIME)
				a = ev_time ();
	#endif

			//
			// Всего обработано записей
			//
			u32 rows_appended = 0;
			//
			// Из них управляющих записей, которые не пишутся в файл журнала
			//
			u32 rows_appended_sys = 0;

			//
			// Пока в буфере для пакетов есть место и не превышен лимит на
			// обработку записей за один раз
			//
			for (int i = 0; i < nelem (packs); ++i)
			{
				//
				// Слот под очередной присланный пакет
				//
				struct _Pack* pack = &packs[i];

				//
				// Пытаемся разобрать очередной пакет из входного буфера. Если
				// пакет загружен не полностью, то будет возвращено -1 и буфер
				// останется в исходном виде. Иначе пакет будет удалён из буфера
				//
				int row_count = _wlog_pack_parse (pack, &rbuf);

				//
				// Если очередной пакет получен не целиком, то завершаем разбор
				// полученных пакетов и переходим к ожиданию получения дополнительных
				// данных
				//
				if (row_count < 0)
					break;

				//
				// При обработке первого пакета в запроса резервируем для файла
				// дополнительное пространство на диске
				//
				if ((i == 0) && _wlog_xlog (wlog))
					xlog_prealloc (_wlog_xlog (wlog));

				//
				// Сбрасываем все записи пакета, которые не являются управляющими,
				// в журнал. Если обнаружена ошибка, то останавливаем сброс записей
				//
				for (int j = 0; (j < row_count) && (pack->epoch == epoch); ++j)
				{
					//
					// Запись пакета
					//
					struct row_v14* row = pack->rows[j];
					//
					// Управляющие записи (TAG_SYS) могут находится только в конце
					// пакета и после них не должно быть обычных записей
					//
					assert ((j == 0) || ((pack->rows[j - 1]->tag&TAG_TYPE_MASK) != TAG_TYPE_SYS) || ((row->tag&TAG_TYPE_MASK) == TAG_TYPE_SYS));

					//
					// Записи, которые не относятся к управляющим, пытаемся сохранить
					// в текущем файле журнала
					//
					// Здесь можно не опасаться прерывания нити, так как запись в
					// журнал ведётся без ограничений на скорость записи и накаких
					// ожиданий не будет
					//
					if (!_wlog_is_sys (row) && !_wlog_append_row (wlog, row, row->data))
					{
						//
						// При фатальной ошибке падаем больше ничего не трогая
						//
						if (_wlog_xlog (wlog) && xlog_fatal (_wlog_xlog (wlog)))
							panic_syserror ("%s: fatal '%s'", __func__, xlog_filename (_wlog_xlog (wlog)));

						say_error ("%s: append_row failed", __func__);
						++epoch;
						break;
					}

					//
					// Число обработанных записей пакета (здесь учитываются и
					// управляющие записи, которые в файл не пишутся). Это число не
					// обязано совпадать с числом записей в пакете из-за предыдущего
					// break
					//
					++pack->reply.row_count;
					//
					// Всего записей обработано
					//
					++rows_appended;
					//
					// ... из них управляющих команд, которые в файл не пишутся
					//
					if (_wlog_is_sys (row))
						++rows_appended_sys;
				}

				//
				// Число обработанных входящих пакетов
				//
				++pack_count;

				//
				// Если последней записью пакета является управляющая запись, то
				// останавливаем обработку пакетов. Нужно сохранить то, что набрали
				// и выполнить команды, так как по команде wlog_cut|TAG_SYS нам нужно
				// закрыть текущий и открыть новый журнал. Ну а чтобы не путаться,
				// все системные команды выполняются одинаково
				//
				if ((pack->reply.row_count > 0) && _wlog_is_sys (pack->rows[pack->reply.row_count - 1]))
					break;
			}

			//
			// Если ни одного пакета не было получено и разобрано, то снова ждём
			// прихода данных от основного процесса
			//
			if (pack_count == 0)
				continue;

			//
			// Общее число подтверждённых записей равно количеству сброшенных на
			// диск и количеству записей с @a scn == 0, которые всегда являются
			// подтверждёнными, так как при их обработке не может возникнуть
			// сбоев
			//
			u32 rows_confirmed = rows_appended_sys;
			if ((rows_appended - rows_appended_sys) > 0)
				rows_confirmed += (_wlog_confirm (wlog) - lsn);
			assert (rows_appended >= rows_confirmed);

	#if CFG_warn_loop_time
			if (a > 0.0)
			{
				//
				// Время сброса пакета записей на диск
				//
				double dtime = ev_time () - a;
				if (dtime > cfg.warn_wal_time)
					say_warn ("%s: too long wal write (%.3f sec) of rows:%"PRIu32"",
							  __func__, dtime, (rows_confirmed - rows_appended_sys));
			}
	#endif

			//
			// Что-то пошло не так и часть записей не удалось зафиксировать на диске
			//
			if (rows_appended > rows_confirmed)
			{
				say_error ("%s: rows confirmed/appended:%"PRIu32"/%"PRIu32, __func__,
						   rows_confirmed, rows_appended);
				++epoch;
			}

			//
			// Для всех обработанных так или иначе пакетов
			//
			for (int i = 0; i < pack_count; ++i)
			{
				//
				// Донастраиваем заголовок ответа - учитываем, что успешно сохранено
				// не более чем подтверждено
				//
				packs[i].reply.row_count  = MIN (rows_confirmed, packs[i].reply.row_count);
				packs[i].reply.epoch      = epoch;

				//
				// Для всех записей пакета обновляем отслеживаемое состояние шардов
				// и некоторые параметры ответа
				//
				// Здесь же на общих основаниях будут выполнены команды. Причём,
				// поскольку команды всегда в конце последнего пакета списка, то она
				// будет выполнена только если успешно записаны на диск все
				// предшествующие ей записи в пакетах. Если возникла ошибка записи,
				// то команда выполнена не будет!
				//
				// FIXME: правильно ли это или нет? И как обрабатывать ошибки выполнения
				//        команд, ведь то, что она не выполнена, пусть даже и не по своей
				//        вине - это ошибка и её надо обработать в вышестоящем коде!
				//
				for (u32 j = 0; j < packs[i].reply.row_count; ++j)
					_wlog_commit_row (wlog, &packs[i].reply, packs[i].rows[j]);

				//
				// Уменьшаем число успешно сохранённых записей на число сохранённых
				// записей из данного пакета
				//
				rows_confirmed -= packs[i].reply.row_count;
			}

			//
			// Отправляем ответы о сохранении записей родительскому процессу. Если
			// родительский процесс завершился, то тоже молча завершаемся
			//
			{
				ssize_t r = _wlog_send (_parent_fd, packs, pack_count);
				if (r < 0)
				{
					say_sysinfo ("%s: parent process gone, exiting", __func__);
					result = EX_OK;
					goto exit;
				}
				if (r == 0)
				{
					say_info ("%s: parent process gone, exiting", __func__);
					result = EX_OK;
					goto exit;
				}
			}

			//
			// Чистим всю распределённую память
			//
			fiber_gc ();
		}
	}
	@catch (Error* ex)
	{
		panic_exc (ex);
	}
	@catch (...)
	{
		panic ("%s: unknown exception", __func__);
	}

exit:
	//
	// Нам нужно в любом случае корректно закрыть wlog
	//
	[wlog free];

	vbuf_destroy (&rbuf);
	return result;
}

/**
 * @brief Проверка корректности добавления записи в пакет
 */
#ifndef NDEBUG
#define assert_pack_append_row(_pack, _row) \
	{ \
		struct wlog_pack*     __pack = (_pack); \
		const struct row_v14* __row  = (_row); \
	\
		assert_row (__row); \
		assert (__pack && __pack->request); \
		assert (__pack->request->row_count < WLOG_PACK_MAX); \
		assert ((__pack->shard_id == SHARD_ID_UNDEFINED) || (__pack->shard_id == __row->shard_id) || (__row->shard_id == SHARD_ID_UNDEFINED)); \
		assert (((__row->tag&TAG_TYPE_MASK) != TAG_TYPE_SYS) || \
					((__row->tag == (wlog_cut|TAG_TYPE_SYS)) && (__row->shard_id == SHARD_ID_UNDEFINED)) || \
					((__row->tag == (wlog_scn|TAG_TYPE_SYS)) && (__row->shard_id != SHARD_ID_UNDEFINED))); \
		assert (__pack->fiber == fiber); \
	}
#else
#define assert_pack_append_row(_pack, _row) \
	{ \
		(void)_pack; \
		(void)_row; \
	}
#endif

/**
 * @brief Реализация протокола WLog, которая просто подсчитывает количество
 *        добавленных в журнал записей
 */
@interface WLogDummy : Unknown<WLog>
	{
		/**
		 * @brief Отслеживаем состояние журнала
		 */
		struct wlog_state m_wstate;

		/**
		 * @brief Счётчик пакетов
		 */
		u64 m_seq;

		/**
		 * @brief Формируемый "запрос"
		 */
		struct wlog_request m_request;

		/**
		 * @brief "Ответ" на запрос
		 */
		struct wlog_reply m_reply;
	}

	-(WLogDummy*) init_with_wstate:(const struct wlog_state*)_wstate;

	/**
	 * @name Реализация интерфейса WLog
	 */
	/** @{*/
	-(pid_t) pid;
	-(u32) mode;
	-(const struct wlog_state*) wstate;
	-(void) pack_prepare:(struct wlog_pack*)_pack;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row len:(size_t)_len data:(const void*)_data;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row cnt:(size_t)_cnt iov:(const struct iovec*)_iov;
	-(const struct wlog_reply*) pack_submit:(struct wlog_pack*)_pack;
	/** @}*/
@end

@implementation WLogDummy
-(WLogDummy*)
init_with_wstate:(const struct wlog_state*)_wstate
{
	assert (_wstate);
	assert (_wstate->lsn > 0);

	[super init];

	memcpy (&m_wstate, _wstate, sizeof (m_wstate));
	m_seq = 0;

	return self;
}

-(pid_t)
pid
{
	return -1;
}

-(u32)
mode
{
	//
	// Реализация WLogDummy всегда выполняет сохранение записей синхронно
	// и держит их только в памяти
	//
	return WLOG_MODE_IN_MEMORY_ONLY;
}

-(const struct wlog_state*)
wstate
{
	return &m_wstate;
}

-(void)
pack_prepare:(struct wlog_pack*)_pack
{
	memset (&m_request, 0, sizeof (m_request));
	memset (&m_reply, 0, sizeof (m_reply));

	//
	// Создаём заголовок запроса
	//
	_pack->request = &m_request;
	_pack->request->packet_len = sizeof (*_pack->request);
	_pack->request->row_count  = 0;
	_pack->request->seq        = ++m_seq;
	_pack->request->epoch      = 1;

	//
	// Инициализируем пакет
	//
	_pack->seq      = _pack->request->seq;
	_pack->epoch    = _pack->request->epoch;
	_pack->fiber    = fiber;
	_pack->shard_id = SHARD_ID_UNDEFINED;

	//
	// Инициализируем ответ
	//
	m_reply.seq       = _pack->request->seq;
	m_reply.epoch     = _pack->request->epoch;
	m_reply.lsn       = 0;
	m_reply.ssn       = 0;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row len:(size_t)_len data:(const void*)_data
{
	assert_pack_append_row (_pack, _row);
	assert (_pack->request == &m_request);
	assert ((_len == 0) || _data);
	(void)_data;

	//
	// Добавляем запись в пакет
	//
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		_pack->shard_id = _row->shard_id;
	_pack->request->packet_len += sizeof (*_row) + _row->len + _len;
	_pack->request->row_count  += 1;

	//
	// Эмулируем работу журнала
	//
	if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG)
		m_reply.lsn = ++m_wstate.lsn;
	else if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
		m_reply.lsn = m_wstate.lsn;
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		m_wstate.scn[_row->shard_id] = m_reply.scn = _row->scn;
	m_reply.ssn = _row->ssn;

	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row cnt:(size_t)_cnt iov:(const struct iovec*)_iov
{
	assert_pack_append_row (_pack, _row);
	assert (_pack->request == &m_request);
	assert ((_cnt == 0) || _iov);

	//
	// Добавляем запись в пакет
	//
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		_pack->shard_id = _row->shard_id;
	_pack->request->packet_len += sizeof (*_row) + _row->len;
	_pack->request->row_count  += 1;

	//
	// Добавляем дополнительные данные
	//
	for (size_t c = 0; c < _cnt; ++c)
		_pack->request->packet_len += _iov[c].iov_len;

	//
	// Эмулируем работу журнала
	//
	if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG)
		m_reply.lsn = ++m_wstate.lsn;
	else if ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
		m_reply.lsn = m_wstate.lsn;
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		m_wstate.scn[_row->shard_id] = m_reply.scn = _row->scn;
	m_reply.ssn = _row->ssn;

	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(const struct wlog_reply*)
pack_submit:(struct wlog_pack*)_pack
{
	assert (_pack);
	assert (_pack->request == &m_request);
	assert (_pack->request->row_count > 0);
	assert (_pack->fiber == fiber);

	//
	// Число записей в ответе
	//
	m_reply.row_count = _pack->request->row_count;

	_pack->fiber = nil;
	return &m_reply;
}
@end

/**
 * @brief Реализация XLogWriter протокола для реального сохранения данных
 *        в файлах журналов
 */
@interface WLog : net_io<WLog>
	{
		/**
		 * @brief Состояние журнала
		 */
		struct wlog_state m_wstate;

		/**
		 * @brief Текущая эпоха, в которой формируются пакеты для записи в
		 *        журнал
		 *
		 * Данный параметр синхронизируется с процессом записи данных на диск
		 * и позволяет отследить начиная с какого пакета возникла ошибка
		 * записи и соответственно понять, какие пакеты в очереди записались
		 * нормально а какие -- нет.
		 */
		u64 m_epoch;

		/**
		 * @brief Следующий свободный номер пакета
		 */
		u64 m_seq;

		/**
		 * @brief Очередь пакетов для записи в журнал
		 */
		TAILQ_HEAD(wlog_pack_tailq, wlog_pack) m_queue;

		/**
		 * @brief Сокет для обмена данными с процессом сохранения записей в
		 *        журнале и PID процесса
		 */
		struct child m_wlog_pipe;
	}

	-(WLog*) init_with_wstate:(const struct wlog_state*)_wstate;

	/**
	 * @name Реализация методов для net_io
	 */
	/** @{*/
	-(void) close;
	/** @}*/

	/**
	 * @name Реализация интерфейса WLog
	 */
	/** @{*/
	-(pid_t) pid;
	-(u32) mode;
	-(const struct wlog_state*) wstate;
	-(void) pack_prepare:(struct wlog_pack*)_pack;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row len:(size_t)_len data:(const void*)_data;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row cnt:(size_t)_cnt iov:(const struct iovec*)_iov;
	-(const struct wlog_reply*) pack_submit:(struct wlog_pack*)_pack;
	/** @}*/
@end

@implementation WLog
/**
 * @brief Обработка ответов от процесса записи журнала на диск
 */
static bool
wlog_received (net_io* _io, ssize_t _r)
{
	assert (_io);

	//
	// Если были получены какие-то данные
	//
	if (_r > 0)
	{
		WLog* self = (WLog*)_io;

		//
		// Буфер с полученными данными
		//
		struct vbuf* rbuf = net_io_rbuf (self);

		//
		// Пока в буфере есть полные необработанные ответы
		//
		while ((vbuf_len (rbuf) >= (int)sizeof (u32)) && (vbuf_len (rbuf) >= (int)*(u32*)rbuf->ptr))
		{
			//
			// Размер принятого ответа должен соответствовать размеру структуры
			// ответа
			//
			u32 len = *(u32*)rbuf->ptr;
			assert (len == sizeof (struct wlog_reply));

			//
			// Ответ от процесса сохранения записей в журнале
			//
			struct wlog_reply* reply = rbuf->ptr;
			//
			// Первый пакет, для которого ждём ответы
			//
			struct wlog_pack* pack = TAILQ_FIRST (&self->m_queue);

			//
			// Здесь возможно получение ответа на пакет, которого уже нет в очереди,
			// поскольку при ошибке мы чистим всю очередь. Такие ответы игнорируем
			// с предупреждением
			//
			if (!pack)
			{
				say_debug ("%s: skip reply[%"PRIu64"] with no current queue head",
						   __func__, reply->seq);
			}
			//
			// Идентификатор пакета не совпадает с идентификатором ответа,
			// что тоже возможно, если тот, кто писал в очередь не дождался
			// записи пакета
			//
			else if (reply->seq < pack->seq)
			{
				say_debug ("%s: skip reply[%"PRIu64"] with current queue head[%"PRIu64"]",
						   __func__, reply->seq, pack->seq);
			}
			//
			// Ответ соответствует запросу, можно работать
			//
			else
			{
				//
				// Мы не можем получить ответ, номер которого больше первого пакета
				// в очереди (не может быть пропуска пакетов в ответах от процесса
				// сохранения записей на диске)
				//
				assert (reply->seq == pack->seq);

				//
				// Эпоха ответа не может быть меньше эпохи пакета
				//
				assert (pack->epoch <= reply->epoch);

				//
				// Сохраняем эпоху первого пакета в очереди, так как он может быть
				// удалён при обработке ответа, а нам ещё ошибки проверять
				//
				u64 epoch = pack->epoch;

				//
				// Если какое-то количество записей пакета всё же было успешно
				// сохранено, то отправляем этот ответ ждущей нити
				//
				if (reply->row_count > 0)
				{
					//
					// Корректируем собственный @a lsn по последней реально
					// сохранённой записи
					//
					if (reply->lsn > 0)
						self->m_wstate.lsn = reply->lsn;
					//
					// ... и состояние шарда, если оно определялось записью.
					// Которое может быть в том числе и сброшено в 0 командой
					// wlog_scn. Поэтому здесь просто запоминаем то, что прислал
					// для шарда процесс записи на диск
					//
					if (pack->shard_id < MAX_SHARDS)
						self->m_wstate.scn[pack->shard_id] = reply->scn;

					{
						//
						// Нить, которая ожидает результат
						//
						// Даже если fiber при обработке результата завершится, то
						// он не будет удален, а перейдёт в разряд zombie и у
						// него будет имя, которое можно безопасно использовать.
						// Пусть это будет и не так информативно, но зато
						// программа гарантировано не упадёт
						//
						// pack после возврата из fiber может быть уже недоступен
						//
						Fiber* f = pack->fiber;

						//
						// Засекаем время начала обработки результата сохранения
						// данных в журнале
						//
#if CFG_warn_ev_time
						ev_tstamp a = 0.0;
						if (cfg.warn_ev_time > BACKEND_MINTIME)
							a = ev_time ();
#endif

						//
						// ... и запускаем соответствующий fiber с передачей ему ответа
						// в качестве результата. При этом не важно возникла ошибка
						// сохранения или нет, нам всё равно надо зафиксировать
						// результат. При этом пакет, соответствующий данному ответу
						// будет из очереди удалён в самой нити
						//
						fiber_resume (f, reply);

						//
						// Если засекли начало обработки
						//
#if CFG_warn_ev_time
						if (a > 0.0)
						{
							ev_tstamp dtime = ev_time () - a;
							if (dtime > cfg.warn_ev_time)
								say_warn ("%s: too long wal reply processing %s %.3f sec",
										  __func__, f->name, dtime);
						}
#endif
					}
				}

				//
				// Если в процессе сохранения записей в журнале возникла ошибка (в
				// этом случае процесс сохранения записей перейдёт в новую эпоху и
				// вернёт её в ответе), то мы вызываем нити для всех пакетов, которые
				// были отправлены на сохранение в предыдущую эпоху с нулевым
				// количеством сохранённых записей
				//
				// Вызываем нити в порядке, обратном постановке пакетов в очередь на
				// сохранение. Это позволяет правильно откатить транзакции, так как
				// они должны откатываться начиная с самой последней
				//
				if (epoch < reply->epoch)
				{
					say_error ("%s: write to WLOG error [request/reply epoch:%"PRIu64"/%"PRIu64"]",
							   __func__, epoch, reply->epoch);

					//
					// Откатываем все пакеты в очереди в обратном порядке не глядя на
					// эпохи, так как мы не знаем зависят они друг от друга или нет
					//
					struct wlog_pack* pack0;
					struct wlog_pack* tmp;
					TAILQ_FOREACH_REVERSE_SAFE (pack0, &self->m_queue, wlog_pack_tailq, link, tmp)
					{
						//
						// Если число сохранённых записей больше нуля, то ответ должен
						// был быть обработан раньше и удалён из очереди (не должно
						// быть двойной обработки ответов)
						//
						assert ((pack0 != pack) || (reply->row_count == 0));

						//
						// Эпоха пакетов должна быть равна текущей эпохе объекта
						// сохранения записей в журнале
						//
						assert (pack0->epoch == self->m_epoch);

						//
						// Сообщение об ошибке
						//
						struct wlog_reply err_reply =
							{
								sizeof (err_reply)/*packet_len*/,
								0                 /*row_count*/,
								pack0->seq        /*seq*/,
								pack0->epoch      /*epoch*/,
								0                 /*lsn*/,
								0                 /*scn*/,
								0                 /*ssn*/
							};

						//
						// Запускаем fiber пакета для обработки ответа с row_count == 0.
						// Он сам отвечает за удаление пакета из очереди
						//
						// В качестве результата подставляем фейковый ответ с нулевым
						// значением row_count. Подставить реальный пакет нельзя, так
						// как мы его пока не получали, а откатить надо все пакеты
						//
						fiber_resume (pack0->fiber, &err_reply);
					}

					//
					// Переводим объект сохранения записей в журнале в ту же эпоху,
					// что и процесс сохранения записей, который передал нам свою
					// новую эпоху в ответе на запрос
					//
					self->m_epoch = reply->epoch;
				}
			}

			//
			// Выбрасываем обработанный ответ из буфера
			//
			vbuf_ltrim (rbuf, len);
		}
	}

	return true;
}

-(WLog*)
init_with_wstate:(const struct wlog_state*)_wstate
{
	assert (_wstate);
	assert (_wstate->lsn > 0);

	[super init];
	net_io_set (self, wlog_received, NULL);

	memcpy (&m_wstate, _wstate, sizeof (m_wstate));
	m_epoch = 1;
	m_seq   = 0;
	TAILQ_INIT (&m_queue);

	//
	// Запускаем процесс сохранения записей на диск
	//
	m_wlog_pipe = spawn_child ("wlog_run", _wlog_run, -1, &m_wstate, sizeof (m_wstate));
	if (m_wlog_pipe.pid < 0)
		panic ("%s: unable to start WLOG writer", __func__);

	//
	// Настраиваем буфер ввода/вывода для обмена данными с
	// дочерним процессом
	//
	net_io_setfd (self, m_wlog_pipe.fd);

	return self;
}

-(void)
close
{
	[super close];

	//
	// Любое закрытие сокета обмена данными с процессом записи на диск
	// означает невозможность продолжать работу. Рассылаем всем фолловерам
	// сообщение что данный инстанс больше не может быть лидером
	//
	rcvr_notify_forceall (MSG_PING_NL);

	//
	// Падаем с сообщением
	//
	panic_syserror ("%s: write to WLOG failed", __func__);
}

-(pid_t)
pid
{
	return m_wlog_pipe.pid;
}

-(u32)
mode
{
	//
	// Реализация WLog всегда блокирует вызов submit для ожидания сохранения
	// записи в журнале на диске
	//
	return WLOG_MODE_SUBMIT_WOULDBLOCK;
}

-(const struct wlog_state*)
wstate
{
	return &m_wstate;
}

-(void)
pack_prepare:(struct wlog_pack*)_pack
{
	assert (_pack);

	//
	// Вставляем заданный пакет в очередь, чтобы зафиксировать позицию
	// добавляемых в него записей в журнале
	//
	TAILQ_INSERT_TAIL (&m_queue, _pack, link);

	//
	// Добавляем в буфер обмена данными с процессом сохранения записей на
	// диске заголовок запроса и инициализируем его
	//
	_pack->request = net_wbuf_add_alloc (net_io_wbuf (self), sizeof (*_pack->request));
	_pack->request->packet_len = sizeof (*_pack->request);
	_pack->request->row_count  = 0;
	_pack->request->seq        = ++m_seq;
	_pack->request->epoch      = m_epoch;

	//
	// Инициализируем пакет
	//
	_pack->seq      = _pack->request->seq;
	_pack->epoch    = _pack->request->epoch;
	_pack->fiber    = fiber;
	_pack->shard_id = SHARD_ID_UNDEFINED;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(struct row_v14*)_row len:(size_t)_len data:(const void*)_data
{
	assert_pack_append_row (_pack, _row);
	assert ((_len == 0) || _data);

	//
	// Полный размер добавляемой записи
	//
	size_t len = sizeof (*_row) + _row->len;

	//
	// Добавляем запись в пакет
	//
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		_pack->shard_id = _row->shard_id;
	_pack->request->packet_len += len;
	_pack->request->row_count  += 1;

	//
	// Добавляем запись в буфер. Здесь нужно аллоцировать память именно
	// в буфере, а не пользоваться net_add_iov, так как если при отправке
	// данных придётся ждать готовности сокета и отдать управление, то
	// исходная запись может быть удалена из памяти, которая перезапишется
	// и в итоге в следующий раз будет отправлен мусор. Нам здесь нужно
	// запомнить указатель на память в буфере, так как возможно добавление
	// данных к записи и нужно будет корректировать её длину непосредственно
	// в буфере
	//
	struct row_v14* row = net_wbuf_add_dup (net_io_wbuf (self), _row, len);
	//
	// Если есть то добавляем данные
	//
	if (_len > 0)
	{
		_pack->request->packet_len += _len;
		row->len                   += _len;
		net_wbuf_add_dup (net_io_wbuf (self), _data, _len);
	}

	//
	// Оставшееся число доступных для добавления в пакет записей
	//
	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(const struct row_v14*)_row cnt:(size_t)_cnt iov:(const struct iovec*)_iov
{
	assert_pack_append_row (_pack, _row);
	assert ((_cnt == 0) || _iov);

	//
	// Полный размер добавляемой записи
	//
	size_t len = sizeof (*_row) + _row->len;

	//
	// Добавляем запись в пакет
	//
	if (_row->shard_id != SHARD_ID_UNDEFINED)
		_pack->shard_id = _row->shard_id;
	_pack->request->packet_len += len;
	_pack->request->row_count  += 1;

	//
	// Добавляем запись в буфер. Здесь нужно аллоцировать память именно
	// в буфере, а не пользоваться net_add_iov, так как если при отправке
	// данных придётся ждать готовности сокета и отдать управление, то
	// исходная запись может быть удалена из памяти, которая перезапишется
	// и в итоге в следующий раз будет отправлен мусор
	//
	struct row_v14* row = net_wbuf_add_dup (net_io_wbuf (self), _row, len);
	//
	// ... и данные
	//
	for (size_t c = 0; c < _cnt; ++c)
	{
		if (_iov[c].iov_len > 0)
		{
			_pack->request->packet_len += _iov[c].iov_len;
			row->len                   += _iov[c].iov_len;
			net_wbuf_add_dup (net_io_wbuf (self), _iov[c].iov_base, _iov[c].iov_len);
		}
	}

	//
	// Оставшееся число доступных для добавления в пакет записей
	//
	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(const struct wlog_reply*)
pack_submit:(struct wlog_pack*)_pack
{
	assert (_pack);
	assert (_pack->request);
	assert (_pack->request->row_count > 0);
	assert (_pack->fiber == fiber);

	//
	// Мы всегда должны встать на ожидание сразу после формирования
	// пакета, никто не должен вклиниться
	//
	assert (_pack == TAILQ_LAST (&m_queue, wlog_pack_tailq));

	//
	// Запускаем отправку данных журналу
	//
	net_io_start (self, EV_WRITE);

	//
	// Ждём ответа от процесса записи журналов (здесь fiber, ожидающий
	// сохранение записей могут и прервать, это нормально)
	//
	struct wlog_reply* reply = fiber_yield ();

	//
	// Пакет полностью обработан, его можно удалить из очереди и очистить
	//
	TAILQ_REMOVE (&m_queue, _pack, link);
	_pack->fiber = nil;

	return reply;
}
@end

id<WLog>
wlog_create_dummy (const struct wlog_state* _wstate)
{
	return [[WLogDummy alloc] init_with_wstate:_wstate];
}

id<WLog>
wlog_create (const struct wlog_state* _wstate)
{
	return [[WLog alloc] init_with_wstate:_wstate];
}

/**
 * @brief Проверка конфигурации
 *
 * При неправильной конфигурации лучше вообще не запускаться, поэтому
 * проверяем её непосредственно при запуске, а не когда уже надо начинать
 * работать (например при запуске в local hot standby режиме отслеживание
 * новых данных идёт без запуска журнала и только при переходе в основной
 * режим работы запускается журнал. Очень неприятно было бы именно в этот
 * момент обнаружить, что конфигурация нерабочая).
 */
static int
wlog_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Общий счётчик ошибок
	//
	int errors = 0;

	//
	// Проверяем число записей в журнале но только когда запись в журнал
	// разблокирована
	//
	if ((_new->wal_writer_inbox_size > 0) && (_new->rows_per_wal < 4))
	{
		say_error ("%s: rows_per_wal can't be less than 4 (got %i)",
				   __func__, _new->rows_per_wal);
		++errors;
	}

	return (errors > 0) ? -1 : 0;
}

//
// Определение модуля ради гарантии запуска процесса spawner и загрузки
// модуля управления конфигурацией до запуска журнала
//
static struct tnt_module g_module_wlog =
{
	.name         = "wlog",
	.check_config = wlog_config_check
};

register_module (g_module_wlog)
register_source ()
