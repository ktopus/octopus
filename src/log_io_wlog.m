/**
 * @file
 * @brief Модуль асинхронной работы с глобальным журналом
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sysexits.h>

#include <net_io.h>
#include <palloc.h>
#include <tbuf.h>
#include <pickle.h>
#include <say.h>
#include <spawn_child.h>

#include <log_io.h>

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
		 * @brief Указатель на текущее состояние журнала
		 */
		struct wlog_state* m_state;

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
	 */
	-(_WLog*) _init_with_state:(struct wlog_state*)_state;

	/**
	 * @brief Закрыть журнал
	 */
	-(id) free;
@end

@implementation _WLog
//
// FIXME: Отладочный метод (для удаления)
//
///**
// * @brief Имя текущего файла журнала
// */
//static const char*
//_wlog_filename (_WLog* _wlog)
//{
//	assert (_wlog);

//	return (_wlog->m_xlog) ? xlog_filename (_wlog->m_xlog) : "not opened";
//}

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
	// Если журнал для записи ещё не открыт, то открываем журнал с сохранением
	// в нём в виде заголовка состояния всех известных на текущий момент шардов
	// данного инстанса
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
		_wlog->m_xlog = xdir_open_for_write (g_wlog_dir, 0, _wlog->m_state->lsn + 1, _wlog->m_state->scns);

	//
	// Если журнал не удалось открыть
	//
	if (!_wlog->m_xlog)
	{
		say_syserror ("can't open xlog with lsn:%"PRIu64, _wlog->m_state->lsn + 1);
		return -1;
	}

	//
	// Если необходимо, то резервируем дополнительное пространство в 512Кб
	//
	xlog_prealloc (_wlog->m_xlog, 512*1024);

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
	static ev_tstamp last_flush = 0.0;

	//
	// Если журнал для записи открыт
	//
	if (_wlog->m_xlog)
	{
		//
		// Сбрасываем данные журнала окончательно на диск. В ответ нам будет
		// возвращен @a lsn последней успешно зафиксированной на диске записи
		//
		u64 lsn = xlog_confirm (_wlog->m_xlog);

		//
		// Если текущий журнал находится в режиме создания и в нём уже есть
		// хотя бы одна успешно сохранённая запись
		//
		if (xlog_inprogress (_wlog->m_xlog) && ((xlog_rows (_wlog->m_xlog) - xlog_wet_rows (_wlog->m_xlog)) > 0))
		{
			//
			// Если переименовывание файла лога из .xlog.inprogress в .xlog не
			// удалось, то удаляем текущий файл со всеми неподтверждёнными
			// записями, неприятно, но не смертельно
			//
			if (xlog_inprogress_rename (_wlog->m_xlog) != 0)
			{
				if (xlog_close (_wlog->m_xlog) < 0)
					panic ("%s: can't close wlog file: %s", __func__, xlog_filename (_wlog->m_xlog));
				if (unlink (xlog_filename (_wlog->m_xlog)) < 0)
					panic ("%s: can't remove wlog file: %s with error: %s", __func__, xlog_filename (_wlog->m_xlog), strerror (errno));
				xlog_free (_wlog->m_xlog);
				_wlog->m_xlog = nil;

				//
				// Возвращаем тот же @a lsn, что и был на момент вызова данной
				// процедуры
				//
				return _wlog->m_state->lsn;
			}

			//
			// Здесь считаем новый файл журнала окончательно созданным и
			// зафиксированным
			//
			say_info ("created `%s'", xlog_filename (_wlog->m_xlog));
		}

		//
		// Новое значение @a lsn подтверждённых записей в журнале
		//
		_wlog->m_state->lsn = lsn;

		//
		// Если задана задержка синхронизации данных с диском и она истекла
		//
		// * wal_fsync_delay <  0 - синхронизация отключена
		// * wal_fsync_delay == 0 - синхронизация выполняется для каждого вызова
		//                         _wlog_confirm
		// * wal_fsync_delay >  0 - синхронизация выполняется не чаще, чем раз в
		//                          заданный период
		//
		if ((cfg.wal_fsync_delay >= 0) && ((ev_now () - last_flush) >= cfg.wal_fsync_delay))
		{
			//
			// Сбрасываем данные журнала на диск
			//
			if (xlog_flush (_wlog->m_xlog) < 0)
			{
				say_syserror ("can't flush '%s'", xlog_filename (_wlog->m_xlog));
			}
			else
			{
				//
				// Поскольку сброс буферов и синхронизация с диском могут занять
				// значительное время, то принудительно обновляем текущее время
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
		if (cfg.rows_per_wal <= xlog_rows (_wlog->m_xlog))
		{
			xlog_free (_wlog->m_xlog);
			_wlog->m_xlog = nil;
		}
	}

	return _wlog->m_state->lsn;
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
_init_with_state:(struct wlog_state*)_state
{
	m_state = _state;
	m_xlog  = nil;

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
 * @brief Максимальное количество пакетов для обработки
 */
#define BATCH_SIZE 1024

/**
 * @brief Отправить результаты обработки пакетов обратно процессу, который
 *        передал записи для сохранения
 */
static int
_wlog_send (int _fd, const struct _Pack* _packs, size_t _count)
{
	//
	// Буфер для формирования блоков данных
	//
	struct iovec iovbuf[BATCH_SIZE];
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
		// Распределяем переданные данные по блокам для отправки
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

	return 0;
}

/**
 * @brief Извлечь из пакета количество записей в нём
 */
static int
_wlog_pack_row_count (struct tbuf* _rbuf)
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
		// Если пакет находится в буфере целиком, то возвращаем количество
		// записей в нём (второе 32-х разрядное число в начале пакета, см.
		// wlog_request)
		//
		if (len >= p[0])
			return (int)p[1];

		//
		// Если пакет находится в буфере не полностью, то заранее резервируем
		// место под весь пакет, чтобы уменьшить количество перераспределений
		// памяти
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
_wlog_pack_parse (struct _Pack* _pack, int _row_count, struct tbuf* _rbuf)
{
	//
	// Сразу пропускаем размер пакета и количество записей в нём, эти данные
	// уже были обработаны ранее
	//
	tbuf_ltrim (_rbuf, sizeof (u32[2]));

	//
	// Заполняем шаблон ответа
	//
	_pack->reply.packet_len = sizeof (struct wlog_reply);
	_pack->reply.row_count  = 0;
	_pack->reply.seq        = read_u64 (_rbuf);
	_pack->reply.epoch      = 0;
	_pack->reply.lsn        = 0;
	_pack->reply.ssn        = 0;

	//
	// Данные пакета
	//
	// Эпоха определена после seq в @a wlog_request, поэтому и читать их надо
	// в таком порядке
	//
	_pack->row_count = _row_count;
	_pack->epoch     = read_u64 (_rbuf);

	//
	// Распределяем память под указатели на записи в буфере (с инициализацией
	// как NULL-указателей)
	//
	_pack->rows = p0alloc (fiber->pool, _pack->row_count*sizeof (struct row_v14*));

	//
	// Разбираем остаток буфера на записи
	//
	// Запоминаем только указатели. Пока не будет запущен процесс сбора мусора
	// память, в которой находятся сами записи, не будет удалена
	//
	for (u32 i = 0; i < _pack->row_count; ++i)
	{
		//
		// Заголовок записи
		//
		_pack->rows[i] = read_bytes (_rbuf, sizeof (struct row_v14));

		//
		// Данные записи просто скипаем, они нам здесь не нужны
		//
		tbuf_ltrim (_rbuf, _pack->rows[i]->len);
	}
}

/**
 * @brief Проверить, что запись является управляющей командой
 */
static bool
_wlog_is_sys (const struct row_v14* _row)
{
	assert (_row);

	return (_row->tag&TAG_TYPE_MASK) == TAG_SYS;
}

/**
 * @brief Проверить и установить @a scn шарда и ответа по строке, для которой
 *        подтверждено успешное сохранение в журнале
 */
static void
_wlog_commit_row (_WLog* _wlog, u64* _scn, struct wlog_reply* _reply, const struct row_v14* _row)
{
	assert (_wlog);

	//
	// Обёртываем через will_say, чтобы не вычислять параметры для вывода
	// в лог, если в лог всё равно ничего не будет выведено
	//
	if (will_say (DEBUG3) && _scn)
	{
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		print_row (&out, _row, NULL, NULL);

		say_debug3 ("%s: host:%s, state->scns[%"PRIu16"]:%"PRIu64", row:%.*s",
					__func__, cfg.hostname, _row->shard_id, *_scn,
					(int)tbuf_len (&out), (const char*)out.ptr);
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
	if (cfg.panic_on_scn_gap && _scn && (_row->scn > 0) && (_row->scn < *_scn))
	{
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		print_row (&out, _row, NULL, NULL);

		panic ("%s host:%s state->scns[%"PRIu16"]:%"PRIu64" row:%.*s", __func__, cfg.hostname,
			   _row->shard_id, *_scn, (int)tbuf_len (&out), (const char*)out.ptr);
	}

	//
	// Устанавливаем параметры ответа
	//
	_reply->lsn = _row->lsn;
	_reply->ssn = _row->ssn;

	//
	// "Коммит" записей
	//
	switch (_row->tag)
	{
		//
		// Команда сброса значения @a scn шарда
		//
		case wlog_scn|TAG_SYS:
			assert (_scn != NULL);
			*_scn = _row->scn;
			break;

		//
		// Команда принудительной обрезки журнала
		//
		case wlog_cut|TAG_SYS:
			assert (_scn == NULL);
			_wlog_cut (_wlog);
			break;

		//
		// Остальные записи
		//
		default:
			assert (!_wlog_is_sys (_row));
			if (_scn)
				*_scn = _row->scn;
			break;
	}
}

/**
 * @brief Процедура сохранения записей в журнале, запускаемая в отдельном
 *        процессе
 */
static int
_wlog_run (int _parent_fd, int _fd _unused_, void* _state, int _len _unused_)
{
	//
	// Запоминаем и проверяем начальное состояние журнала. Данное состояние будет
	// использоваться для отслеживания текущего состояния журнала
	//
	struct wlog_state* state = _state;
	assert (sizeof (*state) == _len);

	//
	// Создаём объект для управления файлами журнала. Этот объект будет работать
	// с данными в переменной @a state, так как сохраняет указатель на неё, а не
	// копирует её себе
	//
	_WLog* wlog = [[_WLog alloc] _init_with_state:state];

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
	ev_tstamp start_time = ev_now ();

	//
	// Буфер, в котором будем накапливать принятые от родительского процесса
	// пакеты с регистрацией его в модуле освобождения памяти со специальной
	// функцией, которая будет гарантировать, что необработанная память буфера
	// будет корректно сохранена при чистке памяти
	//
	struct tbuf rbuf = TBUF (NULL, 0, fiber->pool);
	palloc_register_gc_root (fiber->pool, &rbuf, tbuf_gc);

	//
	// Небольшой отладочный вывод
	//
	say_debug ("%s: lsn:%"PRIu64, __func__, state->lsn);
	for (u16 i = 0; i < MAX_SHARDS; i++)
	{
		if (state->scns[i] > 0)
			say_debug ("%s: scns[%"PRIu16"]:%"PRIu64, __func__, i, state->scns[i]);
	}

	//
	// Сбои соединения с родительским процессом обрабатываем самостоятельно,
	// поэтому нет нужды в обработке данного сигнала
	//
	signal (SIGPIPE, SIG_IGN);

	//
	// Отколючаем реакцию на сигнал SIGUSR1, этот сигнал должен обрабатываться
	// только родительским процессом
	//
	signal (SIGUSR1, SIG_IGN);

	//
	// Пока не возникнут специальные условия для завершения процесса
	//
	for (;;)
	{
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
		while (_wlog_pack_row_count (&rbuf) < 0)
		{
			//
			// Каждый раз перед приёмом данных гарантируем, что у нас не менее
			// 16Кбайт свободной памяти в буфере
			//
			tbuf_ensure (&rbuf, 16*1024);

			//
			// Здесь повисаем в блокирующем режиме, пока не придут данные, так
			// как всё равно _wlog_run работает в отдельном процессе
			//
			ssize_t r = tbuf_recv (&rbuf, _parent_fd);
			if ((r < 0) && (errno == EINTR))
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
		}

		//
		// Поскольку данная процедура выполняется не в ev_loop, то вручную
		// обновляем текущее время
		//
		ev_now_update ();

		//
		// FIXME: не совсем понятная мне настройка сброса корки, осталась от
		//        Юры
		//
		if (cfg.coredump > 0 && ((ev_now () - start_time) > cfg.coredump*60))
		{
			maximize_core_rlimit ();
			cfg.coredump = 0;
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
		// Текущий @a lsn последней успешно сохранённой в журнале записи.
		// Сохраняем, чтобы вычислить реальное число сохранённых записей
		//
		u64 lsn = state->lsn;
		assert (lsn > 0);

		//
		// Всего обработано записей
		//
		u32 rows_appended = 0;
		//
		// Из них управляющих записей, которые не пишутся в файл журнала
		//
		u32 rows_appended_sys = 0;

		//
		// Пока в буфере для пакетов есть место
		//
		for (int i = 0; i < nelem (packs); ++i)
		{
			//
			// Слот под очередной присланный пакет
			//
			struct _Pack* pack = &packs[i];

			//
			// Число записей в пакете и заодно признак того, что пакет загружен
			// полностью и его можно разбирать
			//
			int row_count = _wlog_pack_row_count (&rbuf);

			//
			// Если очередной пакет получен не целиком, то завершаем разбор
			// полученных пакетов и переходим к ожиданию получения дополнительных
			// данных
			//
			if (row_count < 0)
				break;

			//
			// Разбиваем полученный пакет на записи и заполняем шапку ответа
			//
			_wlog_pack_parse (pack, row_count, &rbuf);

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
				assert ((j == 0) || ((pack->rows[j - 1]->tag&TAG_TYPE_MASK) != TAG_SYS) || ((row->tag&TAG_TYPE_MASK) == TAG_SYS));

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
					say_error ("append_row failed");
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
		// Сбрасываем все записи, добавленные в журнал, на диск, если есть что
		// сбрасывать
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
			// Донастраиваем заголовок ответа - учитываем, что успешно может быть
			// сохранено не более чем в итоге подтверждено
			//
			packs[i].reply.row_count  = MIN (rows_confirmed, packs[i].reply.row_count);
			packs[i].reply.epoch      = epoch;

			//
			// Для всех записей пакета обновляем отслеживаемый статус шардов и
			// некоторые параметры ответа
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
			for (int j = 0; j < packs[i].reply.row_count; ++j)
			{
				_wlog_commit_row (wlog, (packs[i].rows[j]->shard_id != SHARD_ID_UNDEFINED) ?
											(state->scns + packs[i].rows[j]->shard_id) : NULL,
									&packs[i].reply, packs[i].rows[j]);
			}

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
		if (_wlog_send (_parent_fd, packs, pack_count) < 0)
		{
			result = EX_OK;
			goto exit;
		}

		//
		// Чистим всю распределённую память. Здесь же будет очищена и более
		// не нужная память в буфере, в который загружались данные от
		// родительского процесса
		//
		fiber_gc ();
	}

exit:
	//
	// Нам нужно в любом случае корректно закрыть wlog
	//
	[wlog free];

	return result;
}

/**
 * @brief Проверка корректности добавления записи в пакет
 */
#ifndef NDEBUG
#define assert_pack_append_row(_pack, _row) \
	{ \
		struct wlog_pack* __pack = (_pack); \
		struct row_v14*   __row  = (_row); \
	\
		assert_row (__row); \
		assert (__pack && __pack->request && (__pack->row != __row)); \
		assert (__pack->request->row_count < WLOG_PACK_MAX); \
		assert (!__pack->row || ((__pack->row->tag&TAG_TYPE_MASK) != TAG_SYS) || ((__row->tag&TAG_TYPE_MASK) == TAG_SYS)); \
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
@interface WLogDummy : Object<WLog>
	{
		/**
		 * @brief Счётчик пакетов данных
		 */
		u64 m_seq;

		/**
		 * @brief @a lsn последней успешно "сохранённой" записи в журнале
		 */
		u64 m_lsn;

		/**
		 * @brief Формируемый "запрос"
		 */
		struct wlog_request m_request;

		/**
		 * @brief "Ответ" на запрос
		 */
		struct wlog_reply m_reply;
	}

	-(WLogDummy*) init_with_state:(const struct wlog_state*)_state;

	/**
	 * @name Реализация интерфейса WLog
	 */
	/** @{*/
	-(u64) lsn;
	-(u32) state;
	-(void) pack_prepare:(struct wlog_pack*)_pack;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(struct row_v14*)_row;
	-(void) pack_append:(struct wlog_pack*)_pack len:(size_t)_len data:(const void*)_data;
	-(const struct wlog_reply*) pack_submit:(struct wlog_pack*)_pack;
	/** @}*/
@end

@implementation WLogDummy
-(WLogDummy*)
init_with_state:(const struct wlog_state*)_state
{
	[super init];

	m_seq = 1;
	m_lsn = _state->lsn;

	return self;
}

-(u64)
lsn
{
	return m_lsn;
}

-(u32)
state
{
	//
	// Реализация WLogDummy всегда выполняет сохранение записей синхронно
	// и держит их только в памяти
	//
	return WLOG_STATE_IN_MEMORY_ONLY;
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
	_pack->request->packet_len = 0;
	_pack->request->row_count  = 0;
	_pack->request->seq        = m_seq++;
	_pack->request->epoch      = 1;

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
	m_reply.seq       = _pack->request->seq;
	m_reply.epoch     = _pack->request->epoch;
	m_reply.lsn       = 0;
	m_reply.ssn       = 0;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(struct row_v14*)_row
{
	assert_pack_append_row (_pack, _row);
	assert (_pack->request == &m_request);

	_pack->request->packet_len += sizeof (*_row) + _row->len;
	_pack->request->row_count  += 1;

	//
	// Эмулируем работу XLog14::append_row но только без расчёта контрольных
	// сумм, поскольку при сохранении записей эти контрольные суммы всё равно
	// до процесса, который вызвал их сохранение, не доходят (они все остаются
	// на уровне процесса записи)
	//
	if ((_row->tag&TAG_TYPE_MASK) == TAG_WLOG)
		_row->lsn = ++m_lsn;
	else if ((_row->tag&TAG_TYPE_MASK) == TAG_SNAP)
		_row->lsn = m_lsn;
	else
		_row->lsn = 0;
	_row->data_crc = 0;
	_row->head_crc = 0;

	//
	// Коррекцию результата делаем здесь, поскольку всё равно это муляж
	// реального процесса записи в журнал и сбоев быть не может, а хранить
	// какие-то промежуточные данные не хочется
	//
	m_reply.lsn = _row->lsn;
	m_reply.ssn = _row->ssn;

	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(void)
pack_append:(struct wlog_pack*)_pack len:(size_t)_len data:(const void*)_data
{
	assert (_pack);
	assert (_pack->request == &m_request);
	assert (_pack->fiber == fiber);

	(void)_data;

	_pack->request->packet_len += _len;
}

-(const struct wlog_reply*)
pack_submit:(struct wlog_pack*)_pack
{
	assert (_pack);
	assert (_pack->request == &m_request);
	assert (_pack->request->row_count > 0);
	assert (_pack->fiber == fiber);

	//
	// Инициализируем ответ
	//
	m_reply.row_count = _pack->request->row_count;

	_pack->fiber = nil;
	_pack->row   = NULL;
	return &m_reply;
}
@end

/**
 * @brief Реализация XLogWriter протокола для реального сохранения данных
 *        в файлах журналов
 */
@interface WLog : Object<WLog>
	{
		/**
		 * @brief Очередь пакетов для записи в журнал
		 */
		TAILQ_HEAD(wlog_pack_tailq, wlog_pack) m_queue;

		/**
		 * @brief Номер @ lsn, присвоенный последней сохранённой в журнале
		 *        записи
		 */
		u64 m_lsn;

		/**
		 * @brief Таймер для запуска процедуры передачи сформированных пакетов
		 *        процессу сохранения записей в журнале
		 *
		 * Процедура, привязанная к данному таймеру будет запускаться каждый раз
		 * в начале цикла обработки событий ev_loop.
		 */
		ev_prepare m_prepare;

		/**
		 * @brief Контекст управления памятью для буфера
		 */
		struct netmsg_pool_ctx m_ctx;

		/**
		 * @brief Буфер для обмена данными с процессом сохранения записей в
		 *        журнале
		 */
		struct netmsg_io* m_io;

		/**
		 * @brief Сокет для обмена данными с процессом сохранения записей в
		 *        журнале
		 */
		struct child m_wlog_pipe;

		/**
		 * @brief Текущая эпоха, в которой формируются пакеты для записи в
		 *        журнал
		 */
		u64 m_epoch;

		/**
		 * @brief Следующий свободный номер пакета
		 */
		u64 m_seq;
	}

	-(WLog*) init_with_state:(const struct wlog_state*)_state;

	/**
	 * @name Реализация интерфейса WLog
	 */
	/** @{*/
	-(u64) lsn;
	-(u32) state;
	-(void) pack_prepare:(struct wlog_pack*)_pack;
	-(u32) pack_append:(struct wlog_pack*)_pack row:(struct row_v14*)_row;
	-(void) pack_append:(struct wlog_pack*)_pack len:(size_t)_len data:(const void*)_data;
	-(const struct wlog_reply*) pack_submit:(struct wlog_pack*)_pack;
	/** @}*/
@end

@implementation WLog
/**
 * @brief Передача сформированных пакетов данных процессу сохранения записей в
 *        журнале
 *
 * Данная функция вызывается в начала каждого цикла обработки событий ev_loop.
 */
static void
wlog_pipe_send (ev_prepare* _ev, int _revents _unused_)
{
	WLog* self = container_of (_ev, WLog, m_prepare);

	//
	// Если в буфере для формирования пакетов данных есть неотправленные
	// данные
	//
	if (self->m_io->wbuf.bytes > 0)
	{
		//
		// Отправляем все накопленные данные процессу сохранения записей в
		// журнале
		//
		ssize_t r;
		do
			r = netmsg_writev (self->m_io->fd, &self->m_io->wbuf);
		while (r > 0);

		//
		// Если произошёл сбой отправки данных
		//
		if (r < 0)
		{
			say_syswarn ("writev() to %s failed, closing connection", net_fd_name (self->m_io->fd));
			[self->m_io close];
			return;
		}
	}

	//
	// Если не все данные удалось отправить, то запускаем ожидание готовности
	// сокета для передачи данных. Вызвана будет стандартная функция netmsg_io,
	// которая продолжит передачу буфера
	//
	if (self->m_io->wbuf.bytes > 0)
		ev_io_start (&self->m_io->out);
	//
	// Иначе останавливаем наблюдение за готовностью сокета к передаче данных,
	// так как их нет
	//
	else
		ev_io_stop (&self->m_io->out);
}

/**
 * @brief Обработчик ответов от процесса сохранения записей в журнале
 */
static void
wlog_pipe_recv (ev_io* _ev, int _revents _unused_)
{
	//
	// Буфер с принятыми ответами
	//
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, in);

	//
	// Инициатор передачи пакетов данных процессу сохранения запросов
	//
	WLog* wlog = _ev->data;

	//
	// Ждём, пока процесс записи на диск пришлёт нам хотя бы один полный
	// ответ
	//
	ssize_t r;
	do
		r = rbuf_recv (io, 64*1024);
	while ((rbuf_len (io) < sizeof (u32)) || (rbuf_len (io) < *(u32*)io->rbuf.ptr));

	//
	// Если нас дёрнула подсистема ввода/вывода по событию прихода данных, а
	// данных нет, то это значит, что что-то пошло не так (например упал процесс
	// записи данных на диск)
	//
	if (r == 0)
		panic ("WLOG writer connection EOF");

	//
	// Анализируем ошибки получения данных
	//
	if (r < 0)
	{
		if ((errno != EAGAIN) && (errno != EWOULDBLOCK) && (errno != EINTR))
		{
			say_syserror ("%s: recv", __func__);
			panic ("WLOG writer connection read error");
		}
	}

	//
	// Пока в буфер есть необработанные ответы
	//
	while ((rbuf_len (io) >= sizeof (u32)) && (rbuf_len (io) >= *(u32*)io->rbuf.ptr))
	{
		//
		// Размер принятого ответа должен соответствовать размеру структуры
		// ответа
		//
		u32 len = *(u32*)io->rbuf.ptr;
		assert (len == sizeof (struct wlog_reply));

		//
		// Ответ от процесса сохранения записей в журнале
		//
		struct wlog_reply* reply = io->rbuf.ptr;
		//
		// Первый пакет, для которого ждём ответы
		//
		struct wlog_pack* pack = TAILQ_FIRST (&wlog->m_queue);

		//
		// Здесь возможно получение ответа на пакет, которого уже нет в очереди,
		// поскольку при ошибке мы чистим всю очередь. Такие ответы игнорируем
		// с предупреждением
		//
		if (!pack)
		{
			say_debug ("skip reply[%"PRIu64"] with no current queue head", reply->seq);
		}
		//
		// Идентификатор пакета не совпадает с идентификатором ответа
		//
		else if (reply->seq < pack->seq)
		{
			say_debug ("skip reply[%"PRIu64"] with current queue head[%"PRIu64"]",
						reply->seq, pack->seq);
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
				// Корректируем собственный @a lsn по последней реально сохранённой
				// записи
				//
				if (reply->lsn > 0)
					wlog->m_lsn = reply->lsn;

				//
				// ... и запускаем соответствующую нить с передачей ей ответа в
				// качестве результата. При этом не важно возникла ошибка сохранения
				// или нет, нам всё равно надо зафиксировать результат. При этом
				// пакет, соответствующий данному ответу будет из очереди удалён
				// в самой нити
				//
				resume (pack->fiber, reply);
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
				TAILQ_FOREACH_REVERSE_SAFE (pack0, &wlog->m_queue, wlog_pack_tailq, link, tmp)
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
					assert (pack0->epoch == wlog->m_epoch);

					//
					// Сообщение об ошибке
					//
					struct wlog_reply err_reply = {sizeof (struct wlog_reply), 0, pack0->seq, pack0->epoch, 0, 0};

					//
					// Запускаем нить пакета для обработки ответа с row_count == 0.
					// Нити сами отвечают за удаление пакетов из очереди
					//
					// В качестве результата подставляем фейковый ответ с нулевым
					// значением row_count. Подставить реальный пакет нельзя, так
					// как мы его пока не получали, а откатить надо все пакеты
					//
					resume (pack0->fiber, &err_reply);
				}

				//
				// Переводим объект сохранения записей в журнале в ту же эпоху,
				// что и процесс сохранения записей, который передал нам свою
				// новую эпоху в ответе на запрос
				//
				wlog->m_epoch = reply->epoch;
			}
		}

		//
		// Усекаем голову буфера на размер обработанных данных
		//
		rbuf_ltrim (io, len);
	}

	//
	// Чистим память
	//
	netmsg_pool_ctx_gc (&wlog->m_ctx);
}

-(WLog*)
init_with_state:(const struct wlog_state*)_state
{
	assert (_state->lsn > 0);

	TAILQ_INIT (&m_queue);
	m_lsn   = _state->lsn;
	m_epoch = 1;

	//
	// Журнал должен позволять хранить не меньше 4-х записей
	//
	if (cfg.rows_per_wal <= 4)
		panic ("%s: inacceptable value of 'rows_per_wal'", __func__);

	//
	// Запускаем процесс сохранения записей на диск
	//
	m_wlog_pipe = spawn_child ("wlog_run", _wlog_run, -1, _state, sizeof (*_state));
	if (m_wlog_pipe.pid < 0)
		panic ("%s: unable to start WLOG writer", __func__);

	//
	// Создаём буфер для общения с процессом сохранения записей в журнале
	//
	m_io = [[netmsg_io alloc] init];
	netmsg_pool_ctx_init (&m_ctx, "wlog_pool_ctx", 4*1024*1024);
	netmsg_io_init (m_io, &m_ctx, m_wlog_pipe.fd);
	m_io->in.data = self;

	//
	// Вместо стандартного обработчика готовности сокета для чтения данных
	// netmsg_io вешаем свой, повышаем его приоритет и запускаем прослушивание
	// событий от него
	//
	// io->in.data = self; вроде не нужно, там другой способ получения ссылки
	// на себя, через расчёт смещения от переданного указателя на поле
	//
	ev_init         (&m_io->in, wlog_pipe_recv);
	ev_set_priority (&m_io->in, EV_MAXPRI);
	ev_io_start     (&m_io->in);

	//
	// Для сокета записи только устанавливаем приоритет. Запись будет
	// запускаться в самом начале цикла обработки событий через ev_prepare
	//
	ev_set_priority (&m_io->out, EV_MAXPRI);

	//
	// Настраиваем и запускаем обработчик, который будет передавать процессу
	// сохранения записей в журнале помещённые в очередь на сохранение пакеты
	// записей
	//
	ev_prepare_init  (&self->m_prepare, wlog_pipe_send);
	ev_set_priority  (&self->m_prepare, EV_MAXPRI);
	ev_prepare_start (&self->m_prepare);

	return self;
}

-(u64)
lsn
{
	return m_lsn;
}

-(u32)
state
{
	//
	// Реализация WLog всегда блокирует вызов submit для ожидания сохранения
	// записи в журнале на диске
	//
	return WLOG_STATE_SUBMIT_WOULDBLOCK;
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
	_pack->request = net_add_alloc (&m_io->wbuf, sizeof (*_pack->request));
	_pack->request->packet_len = sizeof (*_pack->request);
	_pack->request->row_count  = 0;
	_pack->request->seq        = m_seq++;
	_pack->request->epoch      = m_epoch;

	//
	// Инициализируем пакет
	//
	_pack->seq   = _pack->request->seq;
	_pack->epoch = _pack->request->epoch;
	_pack->fiber = fiber;
	_pack->row   = NULL;
}

-(u32)
pack_append:(struct wlog_pack*)_pack row:(struct row_v14*)_row
{
	assert_pack_append_row (_pack, _row);

	int len = sizeof (*_row) + _row->len;

	_pack->request->packet_len += len;
	_pack->request->row_count  += 1;

	//
	// Если общий размер записи меньше 512 байт, то мы распределяем в буфере
	// память под запись и копируем туда её данные
	//
	if (len < 512)
		memcpy ((_pack->row = net_add_alloc (&m_io->wbuf, len)), _row, len);
	//
	// Иначе добавляем в выходной буфер только указатель на строку
	//
	else
		net_add_iov (&m_io->wbuf, (_pack->row = _row), len);

	return WLOG_PACK_MAX - _pack->request->row_count;
}

-(void)
pack_append:(struct wlog_pack*)_pack len:(size_t) _len data:(const void*) _data
{
	assert (_pack && _pack->request && _pack->row);
	assert (_pack->fiber == fiber);

	//
	// Присоединяем данные к ранее добавленной записи
	//
	_pack->request->packet_len += _len;
	_pack->row->len            += _len;

	//
	// Если размер данных меньше 512 байт, то непосредственно копируем данные в
	// выходной буфер
	//
	if (_len < 512)
		net_add_iov_dup (&m_io->wbuf, _data, _len);
	//
	// Иначе добавляем в буфер только указатель на данные
	//
	else
		net_add_iov (&m_io->wbuf, _data, _len);
}

-(const struct wlog_reply*)
pack_submit:(struct wlog_pack*)_pack
{
	assert (_pack);
	assert (_pack->request->row_count > 0);
	assert (_pack->fiber == fiber);

	//
	// Мы всегда должны встать на ожидание сразу после формирования пакета,
	// никто не должен вклиниться
	//
	assert (_pack == TAILQ_LAST (&m_queue, wlog_pack_tailq));

	//
	// Ждём результата сохранения записей из пакета на диск
	//
	struct wlog_reply* reply = yield ();

	//
	// Сообщаем об ошибке
	//
	if (!reply)
		say_debug ("%s: WLOG writer cancelled epoch:%"PRIu64" for req[%"PRIu16"]: scn:%"PRIu64", ssn:%"PRIu64,
					__func__, _pack->epoch, _pack->row->shard_id, _pack->row->scn, _pack->row->ssn);
	else if (_pack->epoch != reply->epoch)
		say_debug ("%s: WLOG writer returned error status epoch:%"PRIu64"/%"PRIu64" for req[%"PRIu16"]: "
				   "scn:%"PRIu64", ssn:%"PRIu64"/%"PRIu64" lsn:%"PRIu64, __func__, _pack->epoch,
				   reply->epoch, _pack->row->shard_id, _pack->row->scn, _pack->row->ssn, reply->ssn, reply->lsn);

	//
	// Пакет полностью обработан, его можно удалить из очереди и очистить
	//
	TAILQ_REMOVE (&m_queue, _pack, link);
	_pack->fiber = nil;
	_pack->row   = 0;

	return reply;
}
@end

id<WLog>
wlog_create_dummy (const struct wlog_state* _state)
{
	return [[WLogDummy alloc] init_with_state:_state];
}

id<WLog>
wlog_create (const struct wlog_state* _state)
{
	return [[WLog alloc] init_with_state:_state];
}

//
// Определение модуля ради гарантии запуска процесса spawner и загрузки
// модуля управления конфигурацией до запуска журнала
//
static const char  g_module_name[] = "wlog";
static const char* g_module_depend_on[] = {"spawner", "onlineconf", NULL};
static struct tnt_module g_module_wlog =
{
	.name          = g_module_name,
	.depend_on     = g_module_depend_on
};

register_module (g_module_wlog)
register_source ()
