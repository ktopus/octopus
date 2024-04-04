/**
 * @file
 * @brief Модуль управления работой шардов
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/stat.h>
#include <fcntl.h>

#include <sys/resource.h>
#include <sched.h>

#include <util.h>
#include <palloc.h>
#include <salloc.h>
#include <say.h>
#include <tbuf.h>
#include <pickle.h>

#include <cfg/defs.h>

#include <log_io.h>
#include <log_io_wlog.h>
#include <log_io_reader.h>
#include <log_io_slocker.h>
#include <log_io_raft.h>
#include <log_io_nofify.h>

#include "log_io_recovery.h"

/**
 * @brief Запись в таблице шардов
 */
struct Route
{
	/**
	 * @brief Шард, распределённый в памяти данного инстанса
	 */
	id<Shard> shard;

	/**
	 * @brief Для шардов, которым требуется подтверждение записи здесь
	 *        ставится временная отметка сохранения последней записи
	 */
	ev_tstamp tm;

	/**
	 * @brief Глобальная блокировка для синхронизации параллельно
	 *        выполняющихся нитей, обрабатывающих запросы к шарду
	 *
	 * Данная блокировка используется в iproto_worker для синхронизации
	 * обработчиков запросов в зависимости от флага IPROTO_WLOCK, задаваемый
	 * при регистрации обработчика запросов в struct iproto_service и других
	 * местах, где требуется синхронизация доступа к шарду.
	 */
	struct rwlock lock;

	/**
	 * @brief Соединение с лидером шарда
	 *
	 * Данное соединение отслеживается независимо от @a shard по приходящим
	 * UDP-сообщениям от лидера. Если данный инстанс сам стал лидером шарда,
	 * то сам себе он UDP-сообщения не рассылает и через какое-то время
	 * это соединение будет закрыто общим алгоритмом отслеживания соединений
	 * с лидером по таймауту.
	 *
	 * Время пока данный инстанс является лидером шарда и данное соединение
	 * существует на работу сервера не влияет, так как в iproto.m/classify
	 * перед перенаправлением сообщения явно проходит проверка на лидерство
	 * данного инстанса.
	 *
	 * Данное соединение устанавливается не только если данный инстанс является
	 * фолловером шарда, но и для инстансов, на которых данный шард отсутствует.
	 * Это позволяет клиентам прозрачно работать с шардом при обращении к любому
	 * инстансу кластера не анализируя его структуру.
	 */
	struct iproto_egress* proxy;

	/**
	 * @brief Время прихода последнего UDP-сообщения от лидера
	 *
	 * Используется для контроля актуальности @a proxy.
	 */
	ev_tstamp proxy_alive;

	/**
	 * @brief Признак блокировки создания данного шарда
	 */
	bool disabled;
};

/**
 * @brief Обработчик для загрузки локальных данных
 */
@interface Recovery : Unknown<RecoverRow>
	{
		/**
		 * @brief Синхронизатор работы с шардами
		 */
		ShardLocker* m_slocker;

		/**
		 * @brief @a ssn последней загруженной записи
		 */
		u64 m_ssn_last;
	}

	/**
	 * @brief Начальная инициализация объекта
	 */
	-(Recovery*) init;

	/**
	 * @brief Окончательное удаление объекта
	 */
	-(id) free;

	/**
	 * @brief Реализация интерфейса RecoverRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<XLogReaderState>)_state;
	/** @}*/
@end

/**
 * @brief Глобальная таблица шардов
 */
static struct Route g_shards[MAX_SHARDS] = {};

/**
 * @brief Глобальная таблица трансляции идентификаторов шардов
 */
static u16 g_shards_translate_to[MAX_SHARDS];

/**
 * @brief Глобальная обратная таблица трансляции идентификаторов шардов
 */
static u16 g_shards_translate_from[MAX_SHARDS];

/**
 * @brief Загрузчик данных в режиме слежения за журналом
 */
static id<XLogReader> g_hot_standby_reader = nil;

/**
 * @brief Обработчик для загрузки данных в режиме слежения за журналом
 */
static Recovery* g_hot_standby_recovr = nil;

/**
 * @brief Запущенная нить загрузчика
 */
static Fiber* g_hot_standby = nil;

/**
 * @brief Журнал для сохранения записей
 *
 * Поскольку это интерфейсная часть процесса сохранения записей в журналах, а
 * часть, которая работает непосредственно с файлами журналов располагается в
 * отдельном процессе, то заботиться о корректном освобождении данной интерфейсной
 * части не нужно. Текущий файл журнала будет корректно закрыт при завершении
 * дочернего процесса сохранения записей в журнале при закрытии основного.
 */
static id<WLog> g_wlog = nil;

/**
 * @brief Таймер для запуска сброса отложенного снапшота
 */
static ev_timer g_snapshot_timer;

/**
 * @brief Нить сброса снапшота
 */
static Fiber* g_snapshot_is_run = nil;

/**
 * @brief @a lsn последнего сброшенного снапшота
 */
static u64 g_snapshot_lsn = 0;

/**
 * @brief Число периодов cfg.nop_submit_delay, на которое будет задержана
 *        генерация NOP
 *
 * При @a g_nop_hb_write_delay равном нулю генерация NOP работает без
 * дополнительных задержек.
 */
static int g_nop_hb_write_delay = 0;

/**
 * @brief Ссылка на нить генерации NOP
 *
 * Устанавливается только при ожидании нити на fiber_sleep, чтобы гарантировать,
 * что нить не будет прервана в ненужное время (например на ожидании блокировки
 * или записи в журнал).
 */
static Fiber* g_nop_hb_writer = nil;

/**
 * @brief Глобальный список свободных нитей (LIFO) для записи HB NOP
 *
 * Список глобальный, так как общее число таких нитей должно быть
 * контролируемым и не должно превышать относительно небольшое заданное
 * число иначе могут возникнуть проблемы с ресурсами.
 *
 * Для добавления нити в данный список используем поле worker_link пользуясь
 * тем фактом, что нить параллельной записи на диск не может быть одновременно
 * обработчиком других запросов.
 *
 * То, что нити всегда добавляют себя в начало списка свободных гарантирует,
 * что их всегда будет минимально необходимое количество, так как неиспользуемые
 * нити будут вытесняться в конец списка и завершаться по таймеру простоя.
 */
static SLIST_HEAD(, Fiber) g_nop_hb_workers = SLIST_HEAD_INITIALIZER (g_nop_hb_workers);

/**
 * @brief Глобальное общее число запущенных нитей для записи NOP HB
 *
 * Здесь учитываются все нити --- и свободные и в работе. Это позволяет
 * контролировать число запущенных нитей. Глобальным данное число является
 * по тем же соображениям, что и список свободных нитей для записи NOP HB.
 */
static int g_nop_hb_workers_count = 0;

/**
 * @brief Управление задачей рассылки UDP-уведомлений от лидеров шардов другим
 *        инстансам
 */
static struct mbox_void_ptr g_notify_mbox;

/**
 * @name Сервисы для приёма @a iproto запросов
 */
/** @{*/
static struct iproto_service g_rcvr_primary = { .name = NULL };
static struct iproto_service g_rcvr_secondary = { .name = NULL };
/** @}*/

/**
 * @name Глобальные переменные
 */
/** @{*/
bool g_rcvr_force_storage_initialization = false;
/** @}*/

/**
 * @brief Ожидание ответа либо прерывания либо таймаута
 *
 * FIXME: дублирует аналогичную функцию в memcached.
 */
static struct iproto*
rcvr_mbox_timedwait (struct iproto_mbox* _mbox, ev_tstamp _timeout)
{
	struct iproto_future* msg = mbox_timedwait (_mbox, 1, _timeout);
	return msg ? msg->msg : NULL;
}

/**
 * @brief Отправить @a iproto сообщение с ожиданием ответа
 *
 * FIXME: дублирует аналогичную функцию в memcached с разницей в таймауте.
 */
static struct iproto*
rcvr_send (struct iproto_egress* _peer, const struct iproto* _msg, const struct iovec* _iov, int _iovcnt)
{
	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	if (iproto_mbox_send (&mbox, _peer, _msg, _iov, _iovcnt) == 0)
		return NULL;

	struct iproto* msg = rcvr_mbox_timedwait (&mbox, 0.5);
	iproto_mbox_release (&mbox);
	return msg;
}

/**
 * @brief Вывести информацию о шарде из таблицы в заданный буфер
 */
static void
rcvr_route_info (struct tbuf* _out, const struct Route* _route, u8 _ind)
{
	assert (_out && _route);

	const char* ind = indent (_ind, IFMT_YAML);

	if (_route->shard)
		tbuf_printf (_out, "%srefs: %d"CRLF, ind, [_route->shard refs]);
	tbuf_printf (_out, "%sstate: ", ind);
	if (_route->shard && ![_route->shard executor])
		tbuf_append_lit (_out, "'DUMMY'");
	else if (_route->shard)
		tbuf_printf (_out, "'%s'", shard_state_a ([[_route->shard executor] state]));
	else
		tbuf_append_lit (_out, "'NOT LOCAL SHARD'");
	tbuf_append_lit (_out, CRLF);

	if (_route->proxy && !_route->shard)
	{
		tbuf_printf (_out, "%sproxy: 'ALL'"CRLF, ind);
		tbuf_printf (_out, "%sproxy_to: '%s'"CRLF, ind, net_sin_name (&_route->proxy->ts.daddr));
	}
	else if (_route->proxy && _route->shard)
	{
		tbuf_printf (_out, "%sproxy: 'UPDATE'"CRLF, ind);
		tbuf_printf (_out, "%sproxy_to: '%s'"CRLF, ind, net_sin_name (&_route->proxy->ts.daddr));
	}
	else
	{
		tbuf_printf (_out, "%sproxy: 'NOTHING'"CRLF, ind);
	}
}

u64
rcvr_lsn ()
{
	//
	// Если запущен журнал сохранения записей, то берём @a lsn у него
	//
	// Это наиболее частый режим работы, поэтому проверяем его первым.
	// Здесь же закрывается и работа в режиме hot standby remote, так
	// как загруженные с другого инстанса записи сохраняются шардами
	// локально в этом же журнале
	//
	if (g_wlog)
		return [g_wlog lsn];

	//
	// Если журнал не запущен, но запущен загрузчик записей из локального
	// журнала, то берём @a lsn у него. Это нормальный режим работы, хотя
	// и менее частый, чем предыдущий, поэтому проверяем его следующим
	//
	if (g_hot_standby_reader)
		return [g_hot_standby_reader wstate:NULL];

	//
	// Если @a lsn определить невозможно, то возвращаем 0
	//
	// Данный вызов может происходить при запросе информации по инстансу,
	// при загрузке локальных данных. В этот момент ни журнал ни ридер ещё
	// не запущены, а шарды могут уже быть. Однако всё равно возвращаем 0,
	// так как данный @a lsn нам нужен для сброса снапшота, а на неполностью
	// загруженных шардах сбос снапшота не имеет смысла
	//
	return 0;
}

/**
 * @brief Сохранить снапшот
 *
 * Данная функция работает в синхронном режиме для того, чтобы гарантировать
 * неизменность состояния шардов во время сохранения снапшота.
 */
static int
rcvr_snapshot_write (u64 _lsn)
{
	assert (_lsn > 0);

	say_debug ("%s: lsn:%"PRIu64, __func__, _lsn);

	//
	// Формируем таблицу состояний шардов для сохранения в заголовке
	// снапшота. Изначально все значения равны 0
	//
	u64* scns = p0alloc (fiber->pool, sizeof (u64)*MAX_SHARDS);
	//
	// При сбросе начального снапшота, поскольку ни одного шарда ещё нет,
	// все @a scns останутся нулевыми, так и должно быть
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = rcvr_shard (i);
		if (shard)
		{
			//
			// Снапшот не может быть сохранён пока хотя бы один шард находится в
			// нерабочем состоянии (это должно гарантироваться вызывающим кодом)
			//
			assert ([shard executor] && ([[shard executor] state] == SHARD_STATE_VALID_D));

			//
			// Запоминаем текущий @a scn шарда
			//
			scns[i] = [shard scn];
		}
	}

	//
	// Открываем файл для сохранения снапшота
	//
	XLog* snap = xdir_open_for_write (g_snap_dir, _lsn, scns);
	if (!snap)
	{
		say_syserror ("can't open snap file for writing");
		return -1;
	}

	//
	// Сообщаем о начале сохранения снапшота в файл с именем <lsn>.snap.inprogress
	//
	say_info ("saving snapshot into '%s'", xlog_filename (snap));

	//
	// @a ssn записей в снапшоте
	//
	u64 snap_ssn = 0;

	//
	// Пишем начальную запись снапшота (версия 1 - без общего количества записей
	// и дополнительных флагов, как это было в версии 0). Так же поменялся тип
	// тэга
	//
	u8 ver = 1;
	if (!xlog_append (snap, SHARD_ID_UNDEFINED, 0, ++snap_ssn, snap_initial|TAG_SNAP, sizeof (ver), &ver))
	{
		say_error ("unable write snapshot initial row");
		return -1;
	}

	//
	// Для всех шардов
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		//
		// Сохраняем состояние шарда в снапшоте
		//
		id<Shard> shard = rcvr_shard (i);
		if (shard)
		{
			if ((snap_ssn = [shard snapshot:snap ssn:snap_ssn]) == 0)
				return -1;
		}
	}

	//
	// Пишем финальную запись снапшота
	//
	if (!xlog_append (snap, SHARD_ID_UNDEFINED, 0, ++snap_ssn, snap_final|TAG_SNAP, sizeof (NO_DATA), &NO_DATA))
	{
		say_error ("unable write snapshot final row");
		return -1;
	}

	//
	// Пишем метку конца файла
	//
	if (xlog_write_eof_mark (snap) < 0)
	{
		say_syserror ("snap close failed");
		return -1;
	}

	//
	// Фиксируем данные снапшота на диске
	//
	if (xlog_flush (snap) < 0)
	{
		say_syserror ("snap flush failed");
		return -1;
	}

	//
	// Переименовываем файл в <lsn>.snap
	//
	if (xlog_inprogress_rename (snap) < 0)
	{
		say_syserror ("snap inprogress rename failed");
		return -1;
	}

	//
	// Явно закрываем файл, чтобы xlog_free не пытался записать маркер
	// конца файла, мы его записали ранее сами. Это нужно, чтобы убирать
	// расширение .inprogress только для тех снапшотов, которые полностью
	// записаны и зафиксированы на диске. Это гарантирует, что при загрузке
	// сервиса будут учитываться только полностью сформированные файлы
	// снапшотов
	//
	if (xlog_close (snap) < 0)
	{
		say_syserror ("can't close snap");
		return -1;
	}

	//
	// Сообщаем о сохранении снапшота в файл с именем <lsn>.snap
	//
	say_info ("snapshot was saved into '%s'", xlog_filename (snap));

	//
	// Закрываем и удаляем дескриптор снапшота
	//
	xlog_free (snap);

	say_info ("done");
	return 0;
}

bool
rcvr_wlog_cut ()
{
	if (g_wlog)
	{
		struct wlog_pack pack;
		[g_wlog pack_prepare:&pack];
		[g_wlog pack_append:&pack row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool)];
		const struct wlog_reply* reply = [g_wlog pack_submit:&pack];
		if (!reply || (reply->row_count != 1))
		{
			say_error ("%s: unable to cut wlog", __func__);
			return false;
		}

		return true;
	}

	return false;
}

/**
 * @brief Проверить, возможен ли сброс снапшота
 */
static bool
rcvr_ready4snapshot ()
{
	u16 shards_in_non_valid_state = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = g_shards[i].shard;
		if (shard && (![shard executor] || ([[shard executor] state] != SHARD_STATE_VALID_D) || ([[shard executor] opstate] != 0)))
		{
			rcvr_shard_log (i, "in non valid state or run long operation ...");
			++shards_in_non_valid_state;
		}
	}

	return shards_in_non_valid_state == 0;
}

/**
 * @brief Сохранение снапшота уже запущено
 */
static inline bool
rcvr_snapshot_is_run ()
{
	return !!g_snapshot_is_run;
}

/**
 * @brief Немедленно запустить сброс снапшота
 *
 * Сброс снапшота выполняется в отдельном процессе с подвешиванием запустившей
 * его нити в неблокирующем ожидании для того, чтобы не останавливать работу
 * других нитей процесса.
 *
 * Перед запуском проверяется полная готовность всех шардов. Если шарды не
 * готовы, то вернётся -1. Выход всех шардов в рабочее состояние нужен для того,
 * чтобы не получить несогласованный снапшот, поскольку после его сброса в нём
 * уже невозможно разделить шарды в рабочем и нерабочем состоянии и можно просто
 * потерять часть данных не только при собственной перезагрузке, но и при
 * запуске пустых фолловеров для начальной инициализации, так как они будут
 * грузить данные с последнего доступного снапшота.
 *
 * Если запустить сброс снапшота в отдельном процессе не удалось, то вернётся
 * -1.
 *
 * При сбросе снапшота не выполняется принудительный разрыв журнала, так как
 * это не имеет смысла, поскольку после загрузки данного снапшота будет открыт
 * журнал, в заголовке которого записаны @a scn шардов, меньших, чем @a scn
 * шардов, сохранённых в данном снапшоте (то есть файл журнала до разрыва).
 * Поэтому разрыв журнала должен выполняться как минимум за 2*nop_hb_delay
 * секунд до сброса снапшота для того, чтобы после его загрузки гарантировано
 * произошло переключение на файл журнала после разрыва. При этом должен
 * обеспечиваться периодический сброс как минимум nop-записей в журнал для
 * каждого шарда, чтобы гарантировать увеличение его @a sсn. Иначе, поскольку
 * файл журнала открывается по условию @a scn всех шардов в заголовке данного
 * файла меньше @a scn соответствующих шардов в снапшоте, мы не получим
 * ожидаемого поведения и загрузка данных будет крайне неоптимальна. Из-за
 * этого обстоятельства решение о разрыве журнала принимается в каждом месте
 * запроса на сохранение снапшота индивидуально.
 */
static int
rcvr_snapshot_run ()
{
	pid_t p;
	int status;
	u64 lsn;

	//
	// Данная функция должна вызываться как отдельная тить
	//
	assert (fiber != sched);

	//
	// Пока идёт сброс снапшота новый процесс не запускаем
	//
	if (rcvr_snapshot_is_run ())
	{
		say_warn ("snapshot is in progress allready ... retry later");
		return -1;
	}

	//
	// Если журнал не запущен или текущий @a lsn не определён, то инстанс не
	// может сбрасывать снапшоты
	//
	if (!g_wlog || (rcvr_lsn () == 0))
	{
		say_warn ("local wlog is not run, snapshot is disabled");
		return -1;
	}

	//
	// Проверяем, что все шарды успешно работают и имеют полное состояние (если
	// хоть один шард ещё не загружен - бесполезно пытаться сохранить состояние
	// инстанса, оно будет неконсистентным)
	//
	if (!rcvr_ready4snapshot ())
		return -1;

	//
	// Текущий @a lsn журнала, которому будет соответствовать сбрасываемый
	// снапшот
	//
	lsn = rcvr_lsn ();
	//
	// Форкаемся для того, чтобы сохранять снапшот в отдельном процессе и не
	// блокировать основной
	//
	p = oct_fork ();

	switch (p)
	{
		//
		// Если форкнуться не удалось, то откладываем сохранение снапшота на
		// некоторое время
		//
		case -1:
			say_syserror ("fork");
			return -1;

		//
		// Мы находимся в дочернем процессе (дампере), который и будет сохранять
		// снапшот
		//
		case 0:
			g_current_module = NULL;
			fiber->name = "dumper";
			title ("(%"PRIu32")", getppid ());

			//
			// Максимально, хотя и очень грубо, освобождаем ресурсы. После
			// этого нельзя отдавать управление циклу обработки событий
			// обратно. Процедура должна завершаться только через _exit
			//
			fiber_destroy_all ();
			palloc_unmap_unused ();
			close_all_xcpt (3, stderrfd, sayfd, xdir_fd (g_snap_dir));

			int fd = open ("/proc/self/oom_score_adj", O_WRONLY);
			if (fd)
			{
				if (write (fd, "900\n", 4) != 4)
					say_error ("can't write into /proc/self/oom_score_adj");
				close (fd);
			}

			//
			// Разрешаем процессу дампера работать только на заданном в
			// конфигурации списке процессоров, чтобы он не вытеснял процессы
			// обработки запросов от клиентов
			//
			if (cfg.snapper_sched_affinity)
			{
				long nproc = sysconf (_SC_NPROCESSORS_ONLN);

				cpu_set_t mask;
				CPU_ZERO (&mask);
				for (int i = 0; (cfg.snapper_sched_affinity[i] != '\0') && (i < nproc); ++i)
				{
					if (cfg.snapper_sched_affinity[i] != '0')
						CPU_SET (i, &mask);
				}

				if (sched_setaffinity (0, sizeof (mask), &mask) == -1)
					say_error ("can't set snapper sched affinity with %s", cfg.snapper_sched_affinity);

				say_info ("current snapper sched cpu = %d", sched_getcpu ());
			}

			//
			// Настраиваем приоритет работы дампера, чтобы он не мешал процессам
			// обработки запросов от клиентов
			//
			if (cfg.snapper_proc_priority)
			{
				id_t pid  = getpid ();
				int  res;

				res = setpriority (PRIO_PROCESS, pid, cfg.snapper_proc_priority);
				if ((res == -1) && errno)
					say_error ("failed to set priority (%d), reason: '%s'", cfg.snapper_proc_priority, strerror (errno));
				else
					say_info ("set snapper process priority to %d", cfg.snapper_proc_priority);
			}

			//
			// Выполняем сброс снапшота на диск в синхронном (!!!) режиме
			//
			int r = rcvr_snapshot_write (lsn);

#ifdef COVERAGE
			__gcov_flush ();
#endif
			//
			// Завершаем дочений процесс
			//
			_exit (r != 0 ? errno : 0);

		//
		// Родительский процесс, который запустил форк
		//
		default:
			//
			// Подвешиваем текущую нить на ожидании завершения дочернего
			// процесса (именно поэтому данную функцию надо запускать в
			// отдельной нити, иначе заблокируется вся работа основного
			// процесса)
			//
			g_snapshot_is_run = fiber;
			@try
			{
				status = wait_for_child (p);
				if (status == 0)
					g_snapshot_lsn = lsn;
			}
			@catch (id w)
			{
				say_warn ("%s: wait_for_child aborted from %s", __func__,
						  ((ev_watcher*)w)->cb_src);
				status = -1;
			}
			@finally
			{
				g_snapshot_is_run = nil;
			}
			return status;
	}
}

/**
 * @brief Запуск сброса отложенного снапшота
 */
static void
rcvr_pending_snapshot_run ()
{
	//
	// Если снапшот уже сохраняется или с предыдущего снапшота не было сделано
	// ни одной записи в журнал или ещё не сброшен начальный снапшот, то
	// откладываем запуск сброса снапшота ещё на 2*nop_hb_delay секунд
	//
	// Фактически мы здесь ждём пока завершится сохранение предыдущего снапшота
	// и сменится @a lsn для записи нового, чтобы не получилось конфликта по
	// именам файлов снапшотов
	//
	if (rcvr_snapshot_is_run () || (rcvr_lsn () == g_snapshot_lsn) || (rcvr_lsn () == 0))
	{
		if (!rcvr_snapshot_request ())
			say_warn ("%s: can't requrest snapshot, check shards state and request it again ...", __func__);
		return;
	}

	//
	// Запускаем создание снапшота в отдельной нити, так как он "подвесит"
	// запустившую его нить, а нам здесь нужно, чтобы сновной цикл обработки
	// событий, который запустил данную функцию как можно быстрее продолжил
	// дальнейшую работу
	//
	// WARNING: на имени данного fiber'а завязано определение процесса записи
	//          снапшота в утилите octoctl. Без причины не менять!
	//
	fiber_create ("rcvr/snapshot", (void*)rcvr_snapshot_run);
}

bool
rcvr_snapshot_request ()
{
	ev_timer_stop (&g_snapshot_timer);
	ev_timer_set (&g_snapshot_timer, 2*cfg.nop_hb_delay, 0.0);
	ev_timer_start (&g_snapshot_timer);

	return true;
}

/**
 * @brief Режим работы в текстовом представлении
 */
static const char*
rcvr_mode_a (int _mode)
{
	switch (_mode)
	{
		case RCVR_MODE_HOT_STANDBY:
			return "hot/standby";

		case RCVR_MODE_NORMAL:
			return "normal";
	}

	return "unknown";
}

u16
rcvr_shard_to (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	return g_shards_translate_to[_sid];
}

u16
rcvr_shard_from (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	return g_shards_translate_from[_sid];
}

int
rcvr_mode ()
{
	return g_hot_standby_reader ? RCVR_MODE_HOT_STANDBY : RCVR_MODE_NORMAL;
}

id<Shard>
rcvr_shard (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	return g_shards[_sid].shard;
}

struct rwlock*
rcvr_lock (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	return &g_shards[_sid].lock;
}

struct iproto_egress*
rcvr_proxy (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	return g_shards[_sid].proxy;
}

void
rcvr_proxy_close (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	if (g_shards[_sid].proxy)
		iproto_remote_stop_reconnect (g_shards[_sid].proxy);
	g_shards[_sid].proxy = nil;
}

void
rcvr_shard_reset (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	assert (g_shards[_sid].shard);

	//
	// Убираем шард из таблицы маршрутизации
	//
	g_shards[_sid].shard = nil;
	//
	// Сбрасываем временную отметку
	//
	g_shards[_sid].tm = 0.0;
}

ev_tstamp
rcvr_shard_tm (u16 _sid, ev_tstamp _tm)
{
	assert (_sid < MAX_SHARDS);
	assert (g_shards[_sid].shard);

	ev_tstamp tm = g_shards[_sid].tm;
	if (_tm >= 0.0)
		g_shards[_sid].tm = _tm;
	return tm;
}

void
rcvr_shard_log (u16 _sid, const char* _msg)
{
	assert (_sid < MAX_SHARDS);

	say_info ("shard[%"PRIu16"] => %s", _sid, _msg);
}

void
rcvr_shard_info (struct tbuf* _out)
{
	tbuf_printf (_out, "shards:" CRLF);

	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (g_shards[i].shard || g_shards[i].proxy)
		{
			tbuf_printf (_out, "  - shard: %"PRIu16 CRLF, i);
			rcvr_route_info (_out, &g_shards[i], 2);
		}
	}
}

void
rcvr_info (struct tbuf* _out, const char* _what)
{
	assert (_out);

	const char* ind1 = indent (1, IFMT_YAML);
	const char* ind2 = indent (2, IFMT_YAML);

	if (!_what)
	{
		u64 slab_bytes_used;
		u64 slab_items;
		slab_total_stat (&slab_bytes_used, &slab_items);

		tbuf_printf (_out, "info:"CRLF);
		tbuf_printf (_out, "%sversion: '%s'"            CRLF, ind1, octopus_version ());
		tbuf_printf (_out, "%sconfig: '%s'"             CRLF, ind1, cfg_filename);
		tbuf_printf (_out, "%spid: %i"                  CRLF, ind1, getpid ());
		tbuf_printf (_out, "%stime: %"PRIu32            CRLF, ind1, (u32)ev_now ());
		tbuf_printf (_out, "%suptime: %i"               CRLF, ind1, tnt_uptime ());
		tbuf_printf (_out, "%spointer_size: %zu"        CRLF, ind1, sizeof (void*)*8/*bits*/);
		tbuf_printf (_out, "%shostname: '%s'"           CRLF, ind1, cfg.hostname);
		tbuf_printf (_out, "%sslab_bytes_used: %"PRIu64 CRLF, ind1, slab_bytes_used);
		tbuf_printf (_out, "%sslab_items: %"PRIu64      CRLF, ind1, slab_items);
		tbuf_printf (_out, "%smode: '%s'"               CRLF, ind1, rcvr_mode_a (rcvr_mode ()));
		tbuf_printf (_out, "%slsn: %"PRIu64             CRLF, ind1, rcvr_lsn ());

		tbuf_printf (_out, "%sshards:" CRLF, ind1);
		for (u16 i = 0, scount = 0; i < MAX_SHARDS; ++i, ++scount)
		{
			if (g_shards[i].shard || g_shards[i].proxy)
			{
				tbuf_printf (_out, "%s- shard: %"PRIu16 CRLF, ind2, i);
				rcvr_route_info (_out, &g_shards[i], 3);

				if (g_shards[i].shard)
					[g_shards[i].shard info:_out ind:3];

				//
				// Общим списокм за раз может быть показана информация не более
				// чем по 10 первым шардам
				//
				if (scount >= 10)
					break;
			}
		}
	}

	else if (is_numeric (_what, strlen (_what)))
	{
		u16 sid = MAX_SHARDS;
		if (!na2u16 (_what, _what + strlen (_what), &sid))
		{
			tbuf_printf (_out, "error: 'can't parse sid %s'"CRLF, _what);
			return;
		}
		if (sid >= MAX_SHARDS)
		{
			tbuf_printf (_out, "error: 'sid %"PRIu16" exceeded range [0, %i]'"CRLF, sid, MAX_SHARDS);
			return;
		}

		u64 slab_bytes_used;
		u64 slab_items;
		slab_total_stat (&slab_bytes_used, &slab_items);

		tbuf_printf (_out, "info:"CRLF);
		tbuf_printf (_out, "%sversion: '%s'"            CRLF, ind1, octopus_version ());
		tbuf_printf (_out, "%sconfig: '%s'"             CRLF, ind1, cfg_filename);
		tbuf_printf (_out, "%spid: %i"                  CRLF, ind1, getpid ());
		tbuf_printf (_out, "%stime: %"PRIu32            CRLF, ind1, (u32)ev_now ());
		tbuf_printf (_out, "%suptime: %i"               CRLF, ind1, tnt_uptime ());
		tbuf_printf (_out, "%spointer_size: %zu"        CRLF, ind1, sizeof (void*)*8/*bits*/);
		tbuf_printf (_out, "%shostname: '%s'"           CRLF, ind1, cfg.hostname);
		tbuf_printf (_out, "%sslab_bytes_used: %"PRIu64 CRLF, ind1, slab_bytes_used);
		tbuf_printf (_out, "%sslab_items: %"PRIu64      CRLF, ind1, slab_items);
		tbuf_printf (_out, "%smode: '%s'"               CRLF, ind1, rcvr_mode_a (rcvr_mode ()));
		tbuf_printf (_out, "%slsn: %"PRIu64             CRLF, ind1, rcvr_lsn ());

		tbuf_printf (_out, "%sshards:" CRLF, ind1);
		if (g_shards[sid].shard || g_shards[sid].proxy)
		{
			tbuf_printf (_out, "%s- shard: %"PRIu16 CRLF, ind2, sid);
			rcvr_route_info (_out, &g_shards[sid], 3);

			if (g_shards[sid].shard)
				[g_shards[sid].shard info:_out ind:3];
		}
	}

	else if (strcmp (_what, "net") == 0)
	{
		if (g_rcvr_primary.name != NULL)
			iproto_service_info (_out, &g_rcvr_primary);

		if (g_rcvr_secondary.name != NULL)
			iproto_service_info (_out, &g_rcvr_secondary);
	}
}

id<WLog>
rcvr_wlog ()
{
	return g_wlog;
}

/**
 * @brief Создать шард в памяти с регистрацией в глобальной таблице
 */
static id<Shard>
_rcvr_shard_create (u16 _sid, u8 _type)
{
	assert (_sid < MAX_SHARDS);
	assert (_type == 0);
	assert (!g_shards[_sid].shard);
	(void)_type;

	g_shards[_sid].shard = [[Raft alloc] init_with_id:_sid];

	rcvr_shard_log (_sid, "shard_create");
	return g_shards[_sid].shard;
}

/**
 * @brief Создать шард с заданным идентификатором и заданной конфигурацией
 *        в глобальной таблице с сохранением в журнале записи о создании
 *        шарда
 */
static Raft*
rcvr_shard_create_wlog (u16 _sid, struct ShardOp* _sop)
{
	//
	// Проверяем конфигурацию на начальную корректность
	//
	assert (_sid < MAX_SHARDS);
	assert (_sop);
	assert ((_sop->type == 0) && (_sop->mode == SHARD_MODE_POR));
	assert ((_sop->scn == 0) && (_sop->prev_term == 0) && (_sop->term == 1) && (_sop->run_crc == 0));
	//
	// Конфигурация шарда должна быть валидна с точки зрения структуры.
	// Валидность с точки зрения текущей конфигурации должна быть проверена
	// при вызове
	//
	assert (sop_validate (sop_size (_sop), _sop));

	//
	// Если конфигурация шарда задана в формате, зависящем от конфигурации
	// инстанса, то преобразуем её в независимый формат, так как сохраняемая
	// конфигурация не должна зависеть от текущей конфигурации инстанса
	//
	if (_sop->peers_crc != 0)
		_sop = sop_dup (_sop, 0, fiber->pool);

	//
	// Создаём "болванку" шарда заданного типа. Шард будет настроен после
	// передачи ему записи о создании с конфигурацией
	//
	id<Shard> shard = _rcvr_shard_create (_sid, _sop->type);

	//
	// Формируем запись о создании шарда в буфере
	//
	char buf[sizeof (struct row_v14) + sop_size (_sop)];
	{
		struct row_v14* row = (void*)buf;
		memset (row, 0, sizeof (*row));

		//
		// Запись о создании шарда всегда переводит его из неопределённого
		// состояния в определённое @a ssn только что созданного шарда
		// всегда 1
		//
		row->scn = 0;
		row->ssn = 1;

		row->shard_id = _sid;
		row->tag      = shard_create|TAG_WLOG;
		row->len      = sop_size (_sop);
		row->tm       = ev_now ();

		memcpy (row->data, _sop, sop_size (_sop));
	}

	//
	// Загружаем запись о создании шарда в сам шард с признаком получения
	// данной записи из другого места нежели локальный журнал. Это заставит
	// шард сохранить данную запись локально
	//
	// FIXME: это конечно не очень чистый хак, но он позволяет использовать
	//        уже написанный код не разрабатывая новый
	//
	if (![shard recover_row:(struct row_v14*)buf source:nil])
	{
		u16 sid = [shard id];
		[shard release];
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "can't create shard: unable submit sop to shard:%"PRIu16, sid);
	}

	//
	// Запускаем шард в работу без попыток откуда либо загрузить ещё данные, так
	// как шард свежесозданный и данным взяться просто не от куда
	//
	[shard run:0];
	return shard;
}

id<Shard>
rcvr_shard_create (u16 _sid, u8 _type, const char* _module, u8 _pcount, const char* _peers[])
{
	assert ((_pcount == 0) || _peers);

	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Проверяем идентификатор шарда
	//
	if (_sid >= MAX_SHARDS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
						  _sid, MAX_SHARDS - 1);

	//
	// Если задано, то блокируем создание шарда
	//
	if (g_shards[_sid].disabled)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "creation of shard:%"PRIu16" is disabled", _sid);

	//
	// Повторно создать уже существующий шард нельзя
	//
	// Если одновременно дать команду на создание одного и того же шарда двум
	// инстансам, то шард встанет раком так как пойдут сообщения сразу от двух
	// инстансов, что они лидеры. Однако данная проблема вроде бы решается
	// командами управления шардами даже если возникнет, так что бороться с
	// данной проблемой не будем, слишком сложно
	//
	if (g_shards[_sid].shard || g_shards[_sid].proxy)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard %"PRIu16" already exists "
												   "anywere in the cluster", _sid);

	//
	// Тип шарда (сейчас всегда должен быть 0)
	//
	if (_type != 0)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard type %"PRIu8" is not supported", _type);

	//
	// Модуль, который должен обеспечить управление состоянием шарда
	//
	if (!_module || !module (_module) || !module (_module)->create)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "module name '%s' is unknown "
												   "or doesn't define create function",
						  _module ? _module : "empty");

	//
	// Количество инстансов в конфигурации шарда вместе с лидером
	//
	u8 pcount = _pcount + 1;
	if (pcount > MAX_SHARD_PEERS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "max shard instance count "
												   "exceded: %"PRIu8"/%i",
						  pcount, MAX_SHARDS);

	//
	// Если запись в журнал заблокирована, то можно создать шарды только с
	// одним инстансом (если разрешить создавать больше, то они не смогут
	// работать, так как не смогут загрузить начальные данные с лидера, если
	// у него отсутствует журнал, ну и автовосстановление данных так же не
	// будет работать, так feeder'у нечего отдавать с диска)
	//
	// Тем не менее возможно периодическое сохранения данных в стапшоты и
	// загрузка их обратно в память при рестарте инстанса. Однако при этом
	// возможна потеря несохранённых данных
	//
	if ((MAX (0, cfg.wal_writer_inbox_size) == 0) && (pcount > 1))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "max shard instance count "
												   "exceded: %"PRIu8"/%i",
						  pcount, 1);

	//
	// Список фолловеров плюс лидер
	//
	u8 peers[pcount];

	//
	// Лидером шарда всегда является данный инстанс
	//
	peers[0] = cfg_hostname_id ();

	//
	// Загружаем список фолловеров в массив с проверкой существования данных
	// инстансов и отсутствием дубликатов
	//
	for (u8 i = 1; i < pcount; ++i)
	{
		peers[i] = cfg_peer_id (_peers[i - 1]);
		if ((peers[i] == 0) || !peer_addr (_peers[i - 1], PORT_PRIMARY))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer name '%s' is unknown", _peers[i - 1]);

		//
		// Проверяем дубликаты
		//
		for (int j = 0; j < i; ++j)
		{
			if (peers[j] == peers[i])
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "duplicated peers '%s' found", _peers[i - 1]);
		}
	}

	//
	// Создаём конфигурацию шарда
	//
	struct ShardOp* sop = sop_alloc (_type, SHARD_MODE_POR, 0, 0, 1, 1, 0, 0,
									 module (_module)->name, pcount, peers,
									 fiber->pool);

	//
	// Создаём шард с записью в журнал
	//
	return rcvr_shard_create_wlog (_sid, sop);
}

void
rcvr_notify_force ()
{
	//
	// Сообщение - "заглушка". Нужно только для того, чтобы использовать
	// мультибокс в качестве сигнального объекта
	//
	static struct msg_void_ptr dummy_msg;

	//
	// Если сигнал ещё не отправлялся, то отправляем его, чтобы инстанс
	// немедленно разослал информацию о конфигурации шардов. Поскольку мы
	// отправляем одно и то же статическое сообщение, то необходимо проверять,
	// что оно ещё не отправлено, чтобы не разрушить список
	//
	if (mbox_count (&g_notify_mbox) == 0)
		mbox_put (&g_notify_mbox, &dummy_msg, link);
}

/**
 * @brief Нить ожидания перед запуском рассылки UDP-сообщений
 *
 * Прерывание ожидания с помощью resume(..., NULL) в данном случае используется
 * для принудительного запуска рассылки сообщений.
 */
static void
rcvr_notify_force_delayed_fb (va_list _ap)
{
	ev_tstamp delay = va_arg (_ap, ev_tstamp);
	if (fiber_sleep (delay) == 0)
		rcvr_notify_force ();
}

void
rcvr_notify_force_delayed (ev_tstamp _delay)
{
	if (_delay >= BACKEND_MINTIME)
		fiber_create ("rcvr/rcvr_notify_force_delayed_fb", rcvr_notify_force_delayed_fb, _delay);
	else
		rcvr_notify_force ();
}

/**
 * @brief Процедура периодической рассылки сообщений о конфигурации шардов
 *        данного инстанса octopus по всем инстансам кластера
 *
 * FIXME: присутствует некоторая путаница между peer в конфигурации octopus
 *        и peer для шардов. На самом деле peer в конфигурации - это инстанс
 *        octopus, а peer шарда - это инстанс, на котором размещена копия
 *        его данных. peer'ы шарда - это всегда подмножество peer'ов из
 *        конфигурации. Так вот рассылка UDP сообщений всегда выполняется
 *        по всем peer'ам из конфигурации octopus.
 */
static void
rcvr_udp_notify ()
{
	//
	// Начинаем периодическую рассылку сообщений о конфигурации шардов данного
	// инстанса на другие инстансы
	//
	for (;;)
	{
		//
		// Задержка при рассылке UDP-сообщений равна одной трети от времени
		// рассылки подтверждающих сообщений, но не меньше одной трети секунды
		//
		double udp_hb_delay = cfg.nop_hb_delay/3;
		if (udp_hb_delay < 1.0/3)
			udp_hb_delay = 1.0/3;

		//
		// Ждём либо сигнала о необходимости разослать изменённую конфигурацию
		// шардов либо истечения заданного периода времени. Поскольку конкретное
		// содержание сообщения в очереди нас не интересует, то сразу зачищаем
		// очередь от всех сообщений
		//
		mbox_timedwait (&g_notify_mbox, 1, udp_hb_delay);
		mbox_clear (&g_notify_mbox);

		//
		// Если работаем в режимах local/remote hot standby, то ничего
		// не рассылаем
		//
		if (rcvr_mode () != RCVR_MODE_NORMAL)
			continue;

		//
		// Рассылаем по всем пирам текущую конфигурацию шардов
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			//
			// Шард, для которого рассылается конфигурация
			//
			id<Shard> shard = rcvr_shard (i);

			//
			// Пропускаем несуществующие локально шарды
			//
			if (!shard)
				continue;

			//
			// Синхронизируем доступ к шарду
			//
			// Здесь нить прервана быть не может, поэтому исключение не
			// перехватываем
			//
			rlock (rcvr_lock (i));

			//
			// Снова проверяем шард, который мог быть удалён, пока мы ждали
			// блокировку
			//
			shard = rcvr_shard (i);

			//
			// Рассылаем данные только для инициализированных и валидных
			// шардов, для которых данный инстанс является лидером
			//
			if (shard && [shard executor] && ([[shard executor] state] == SHARD_STATE_VALID_D) &&
				([shard role] == SHARD_ROLE_LEADER))
			{
				//
				// Конфигурация шарда в формате, соответствующем текущей конфигурации
				// инстанса
				//
				// Здесь мы можем себе позволить рассылать максимально компактные
				// сообщения, так как получающие их инстансы должны реагировать на
				// них только если их конфигурации совпадают с конфигураций лидера
				//
				// Кроме этого эти сообщения рассылаются довольно часто, поэтому чем
				// компактнее они будут, тем лучше
				//
				struct ShardOp* sop = [shard sop:cfg_peers_crc ()];

				//
				// Число инстансов в конфигурации
				//
				u8 speers_count = sop_peers_count (sop);
				//
				// Инстансы конфигурации
				//
				const u8* speers = sop_peers (sop);

				//
				// Заголовок @a iproto сообщения
				//
				// Чтобы не вводить новые коды сообщений используем код PING. В
				// основном коде он используется для реализации @a iproto запросов
				// к серверу для подтверждения связи с ним, поэтому его использование
				// для UDP-сообщений никак не будет этому мешать
				//
				struct iproto header = {.msg_code = MSG_PING,
										.shard_id = [shard id],
										.data_len = sizeof (sop->type) +
													sizeof (sop->mode) +
													sizeof (sop->term) +
													sizeof (sop->peers_crc) +
													sizeof (speers_count) +
													speers_count };

				//
				// Список блоков памяти, из которых будет собираться сообщение
				//
				struct iovec iov[] =
					{
						{&sop->type     , sizeof (sop->type)     },
						{&sop->mode     , sizeof (sop->mode)     },
						{&sop->term     , sizeof (sop->term)     },
						{&sop->peers_crc, sizeof (sop->peers_crc)},
						{&speers_count  , sizeof (speers_count)  },
						{(void*)speers  , speers_count           }
					};

				//
				// Отправляем сообщение инстансам
				//
				notify (&header, iov, nelem (iov));
			}

			//
			// Синхронизируем доступ к шарду
			//
			runlock (rcvr_lock (i));
		}

		fiber_gc ();
	}
}

/**
 * @brief Обработчик входящих UDP-сообщений о конфигурации шардов от лидера
 *
 * UDP-сообщения используются для настройки маршрутизации команд для тех
 * шардов, которые не размещаются на данном инстансе или для которых он
 * является фолловером и для управления теми шардами (их копиями), которые
 * должны размещаться на данном инстансе, для операций, которые очень сложно
 * или невозможно реализовать через журнал.
 */
static void
rcvr_udp_notify_cb (void* _buf, ssize_t _len, void* _revents _unused_)
{
	//
	// Игнорим сообщение в режиме local/remote hot standby
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
	{
		say_warn ("%s: got UDP message not in normal mode, ignore", __func__);
		return;
	}

	//
	// Разбираем и обрабатываем присланные данные
	//
	@try
	{
		//
		// Буфер для разбора и контроля запроса
		//
		struct tbuf buf = TBUF (_buf, _len, NULL);
		//
		// UDP-сообщение представляет собой набор сообщение в формате @a iproto
		//
		while (tbuf_len (&buf) > 0)
		{
			//
			// Очередной запрос
			//
			struct iproto* req = read_bytes (&buf, sizeof (struct iproto));
			//
			// И его данные
			//
			void* req_data = read_bytes (&buf, req->data_len);

			//
			// Проверяем код сообщения
			//
			if (req->msg_code != MSG_PING)
			{
				say_warn ("%s: shard:%"PRIu16" skip notify with wrong msg_code:%"PRIu16,
						  __func__, req->shard_id, req->msg_code);
				continue;
			}

			//
			// Запись в таблице шардов, к которой относится сообщение
			//
			struct Route* route = &g_shards[req->shard_id];

			//
			// Если локальный шард находится в невалидном состоянии, то пинги не
			// обрабатываем
			//
			if (route->shard && (![route->shard executor] || ([[route->shard executor] state] != SHARD_STATE_VALID_D)))
			{
				say_warn ("%s: shard:%"PRIu16" skip notify due non valid local shard state",
						  __func__, req->shard_id);
				continue;
			}

			//
			// Буфер для разбора данных запроса
			//
			struct tbuf b = TBUF (req_data, req->data_len, NULL);

			//
			// Тип шарда
			//
			u8 type = read_u8 (&b);
			if (type != 0)
			{
				say_warn ("%s: shard:%"PRIu16" skip notify with unsupported type:%"PRIu8,
						  __func__, req->shard_id, type);
				continue;
			}

			//
			// Текущий режим синхронизации
			//
			u8 mode = read_u8 (&b);
			if ((mode != SHARD_MODE_POR) && (mode != SHARD_MODE_RAFT))
			{
				say_warn ("%s: shard:%"PRIu16" skip notify with unsupported mode:%"PRIu8,
						  __func__, req->shard_id, mode);
				continue;
			}

			//
			// Выборный срок лидера, приславшего UDP-сообщение
			//
			u64 term = read_u64 (&b);
			if (term == 0)
			{
				say_warn ("%s: shard:%"PRIu16" skip notify with undefined term:%"PRIu64,
						  __func__, req->shard_id, term);
				continue;
			}

			//
			// Если он меньше текущего выборного срока шарда на данном инстансе,
			// значит пришло сообщение от устаревшего лидера. Игнорируем. Сообщение
			// не выводим, так как это в принципе нормальная ситуация, хотя и редкая
			//
			if (route->shard && (term < [route->shard term]))
				continue;

			//
			// Если мы считаем себя лидером или кандидатом и пришло сообщение от
			// лидера в том же выборном сроке, то это какая-то странная ошибка,
			// игнорируем
			//
			if (route->shard && (term == [route->shard term]) && ([route->shard role] != SHARD_ROLE_FOLLOWER))
			{
				say_warn ("%s: shard:%"PRIu16" I am leader or candidate and got "
						  "PING from leader with the same term:%"PRIu64, __func__,
						  req->shard_id, term);
				continue;
			}

			//
			// Контрольная сумма конфигурации
			//
			u32 crc = read_u32 (&b);
			if (crc != cfg_peers_crc ())
			{
				say_warn ("%s: shard:%"PRIu16" skip notify due mismatch instance "
						  "configuration:%"PRIu32, __func__, req->shard_id, crc);
				continue;
			}

			//
			// Число инстансов в конфигурации шарда
			//
			u8 peers_count = read_u8 (&b);
			if (peers_count == 0)
			{
				say_warn ("%s shard:%"PRIu16"skip notify with no peers",
						  __func__, req->shard_id);
				continue;
			}

			//
			// Список инстансов конфигурации шарда во внутреннем формате
			//
			const u8* peers = read_bytes (&b, peers_count);
			{
				//
				// Проверяем валидность идентификаторов инстансов в конфигурации шарда
				//
				u8 i = 0;
				for (; i < peers_count; ++i)
				{
					if (!cfg_peer_name (peers[i]))
					{
						say_warn ("%s: shard:%"PRIu16" skip notify with unknown peer:%"PRIu8,
								  __func__, req->shard_id, peers[i]);
						break;
					}
				}

				//
				// Проверяем что все идентификаторы валидны
				//
				if (i != peers_count)
					continue;
			}

			//
			// Самому себе отправить сообщение нельзя, это ошибка разработчика
			//
			assert (peers[0] != cfg_hostname_id ());

			//
			// Новое соединение с лидером (если лидер не менялся, то соединение
			// будет указывать на старое соединение, но с увеличенным числом
			// ссылок)
			//
			struct iproto_egress* new_proxy = remote_add_peer_primary (peer_addr (cfg_peer_name (peers[0]), PORT_PRIMARY));

			//
			// Освобождаем старое соединение. Если оно не равно новому и более
			// нигде не используется, то оно будет здесь закрыто
			//
			if (route->proxy)
				iproto_remote_stop_reconnect (route->proxy);

			//
			// Запоминаем новое соединение
			//
			route->proxy = new_proxy;

			//
			// Обновляем время прихода валидного сообщения от лидера
			//
			route->proxy_alive = ev_now ();

			//
			// Если локально шарда нет, но он должен находиться на данном инстансе,
			// то запускаем процедуру репликации шарда на данный инстанс
			//
			if (!route->shard && sop_is_local_by_peers (peers_count, peers))
			{
				//
				// Синхронизируем доступ к шарду в каждой ветке отдельно, чтобы
				// не мешать другим операциям, когда это не нужно
				//
				wlock (&route->lock);

				//
				// Создаём "болванку" шарда заданного типа. Он будет инициализирован
				// при загрузке команды создания шарда с лидера из снапшота или
				// журнала
				//
				id<Shard> shard = _rcvr_shard_create (req->shard_id, type);

				//
				// Запускаем шард для самостоятельной работы с загрузкой данных
				// начиная с заданного инстанса
				//
				[shard run:peers[0]];

				//
				// Освобождаем блокировку шарда
				//
				wunlock (&route->lock);
			}
			//
			// Иначе если шард на данном инстансе есть, но он не должен здесь
			// находиться, то удаляем шард с инстанса. В режиме POR тот же
			// эффект будет достигнут при загрузке соответствующей конфигурации
			// с лидера и последующей подтверждающей записи. Однако поскольку нам
			// всё равно как именно будет удалена копия шарда с данного инстанса,
			// то ничего не проверяем
			//
			else if (route->shard && !sop_is_local_by_peers (peers_count, peers))
			{
				wlock (&route->lock);
				[route->shard remove];
				wunlock (&route->lock);
			}
			//
			// Иначе если шард есть на инстансе и данный инстанс включён в список
			// инстансов шарда
			//
			else if (route->shard && sop_is_local_by_peers (peers_count, peers))
			{
				//
				// Если лидер находится в режиме POR, то необходимо проверить режим
				// работы шарда на данном инстансе. Если он находится в режиме RAFT,
				// то надо форсировать переход шарда в режим POR и на данном инстансе
				// иначе он никогда не дождётся подтверждающей записи с лидера, так
				// как тот уже пишет данные только в свой журнал
				//
				// В остальных случаях связь фолловера с лидером не прерывается,
				// поэтому предпринимать специальные усилия не надо
				//
				if ((mode == SHARD_MODE_POR) && ([route->shard mode] == SHARD_MODE_RAFT))
				{
					if ([route->shard executor] && ([[route->shard executor] state] == SHARD_STATE_VALID_D))
					{
						wlock (&route->lock);
						[route->shard run:peers[0]];
						wunlock (&route->lock);
					}
				}

				//
				// Переключаем загрузку на нового лидера шарда в режиме работы POR
				// Это необходимо при выполнении принудительного переключение лидера
				// шарда, поскольку никак иначе эта информация до фолловеров в режиме
				// POR дойти не может
				//
				// Если старый лидер не был удалён из конфигурации шарда и стал
				// фолловером, то данный инстанс может получить данные о смене лидера
				// и с него (через feeder) и переключится на нового лидера при применении
				// новой конфигурации, но поскольку нам всё равно каким именно образом
				// произойдёт данное переключение то никаких дополнительных условий
				// не проверяем
				//
				else if ((mode == SHARD_MODE_POR) && ([route->shard mode] == SHARD_MODE_POR) && (peers[0] != [route->shard peer:0]))
				{
					if ([route->shard executor] && ([[route->shard executor] state] == SHARD_STATE_VALID_D))
					{
						wlock (&route->lock);
						[route->shard run:peers[0]];
						wunlock (&route->lock);
					}
				}
			}
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s: UDP PING message invalid with reason[%"PRIu32": %s]: '%s'",
				   __func__, e->code, errcode_desc (e->code), [e reason]);
		[e release];
	}
	@catch (Error* e)
	{
		say_error ("%s: UDP PING message invalid with reason: '%s'", __func__, [e reason]);
		[e release];
	}
	@catch (id)
	{
		say_error ("%s: UDP PING message invalid with reason: '%s'", __func__, "unknown error");
	}
}

/**
 * @brief Проверка таблицы шардов на наличие устаревших proxy-соединений
 */
static void
rcvr_udp_check ()
{
	//
	// Время рассылки UDP-сообщений
	//
	double udp_hb_delay = cfg.nop_hb_delay/3;
	if (udp_hb_delay < 1.0/3)
		udp_hb_delay = 1.0/3;

	for (;;)
	{
		//
		// Ждём заданное время
		//
		if (fiber_sleep (udp_hb_delay*2) < 0)
			break;

		//
		// Если находимся в режимах local/remote hot standby, то ничего не
		// проверяем
		//
		if (rcvr_mode () != RCVR_MODE_NORMAL)
			continue;

		//
		// Проходим по всем шардам
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			struct Route* route = &g_shards[i];

			//
			// Пропускаем шарды, прокси для которых ещё не устарели
			//
			if (!route->proxy || (route->proxy_alive > (ev_now () - udp_hb_delay*3)))
				continue;

			//
			// Для остальных отключаем соединение с лидером. Здесь будут
			// оборваны все запроксированные соединения клиентов. Это корректно
			// так как если лидер не доступен, то клиенту надо сообщить о
			// необходимости сделать повторный запрос а не заставлять его ждать
			// бесконечно
			//
			if (route->proxy)
				iproto_remote_stop_reconnect (route->proxy);
			route->proxy = nil;
		}
	}
}

/**
 * @brief Нить записи NOP HB
 *
 * При увеличении количества шардов выяснилось, что запись NOP HB в синхронном
 * режиме отнимает настолько много времени, что они не успевают генерироваться
 * с достаточной частотой и инстансы начинают переходить к перевыборам.
 *
 * Увеличиваем скорость записи NOP HB за счёт распараллеливания этого процесса.
 * Данный код функционально аналогичен коду ShardLocker, но с упрощениями.
 */
static void
rcvr_nop_hb_worker (va_list _ap _unused_)
{
	//
	// Нить записи NOP HB присоединяется к глобальному пулу
	//
	assert (g_nop_hb_workers_count >= 0);
	++g_nop_hb_workers_count;

	//
	// Счётчик записанных NOP HB для периодического сброса использованной
	// памяти, чтобы она полностью не забивалась, так как инстанс может
	// работать очень долго
	//
	u64 nop_count = 0;

	//
	// Нить работает пока не будет завершена по таймеру простоя
	//
	for (;;)
	{
		//
		// Запускаем таймер простоя нити
		//
		// Инициализация таймера обязательна именно здесь, так как нам надо
		// каждый раз заново переставлять точку таймаута
		//
		ev_timer timeout = {.coro = 1};
		ev_timer_init  (&timeout, (void*)fiber, 2*cfg.nop_hb_delay, 0);
		ev_timer_start (&timeout);

		//
		// Добавляем себя в начало глобального списка свободных нитей
		//
		assert (!fiber->worker_link.sle_next);
		SLIST_INSERT_HEAD (&g_nop_hb_workers, fiber, worker_link);

		//
		// Ждём сигнала об истечении времени простоя или задания на обработку
		//
		void* w = yield ();
		assert (!fiber_is_zombie (fiber) && !fiber_is_cancelled (fiber));
		assert (w && ((fiber == SLIST_FIRST (&g_nop_hb_workers)) || (w == &timeout)));

		//
		// Удаляем себя из списка свободных нитей (из любого места в списке,
		// а не обязательно из начала, так как мы можем удаляться по таймеру
		// не являясь первым обработчиком в списке. Впрочем данная функция
		// реализована так, что в наиболее частом случае запуска, удаляться
		// будет нить из начала списка с максимальной эффективностью)
		//
		SLIST_REMOVE (&g_nop_hb_workers, fiber, Fiber, worker_link);
		fiber->worker_link.sle_next = NULL;

		//
		// В любом случае останавливаем таймер простоя. После записи NOP HB он
		// должен быть перезапущен, так как данная нить была использована
		//
		ev_timer_stop (&timeout);

		//
		// Если закончилось время простоя, то завершаем нить освобождая её для
		// других задач
		//
		if (w == &timeout)
			break;

		//
		// Шард, в который пишется NOP HB
		//
		u16 sid = *(u16*)w;
		assert (sid < MAX_SHARDS);

		//
		// Запускаем запись HB NOP (здесь не должно возникать исключений)
		//
		@try
		{
			//
			// Блокируем шард
			//
			rlock (rcvr_lock (sid));

			//
			// К моменту, когда мы захватили шард он может быть уже удалён или
			// генерация NOP для него могла быть отложена, поэтому проверяем,
			// что реально надо генерировать NOP
			//
			id<Shard> shard = rcvr_shard (sid);
			if (shard && ((ev_now () - rcvr_shard_tm (sid, -1)) > cfg.nop_submit_delay))
			{
				//
				// Пишем NOP HB. Если на момент записи NOP HB лидер уже свалился
				// в фолловера или кандидата, то здесь возникнет ошибка записи,
				// но нам это не важно, просто выведем предупреждение
				//
				say_debug ("%s: shard:%"PRIu16" NOP HB ...", __func__, sid);
				if (![shard submit:nop|TAG_WLOG len:sizeof (NO_DATA) data:&NO_DATA])
					say_warn ("%s: shard:%"PRIu16" can't submit NOP HB", __func__, sid);
				say_debug ("%s: shard:%"PRIu16" NOP HB done", __func__, sid);
			}
		}
		@catch (Error* e)
		{
			panic ("%s: unexpected exception: %s", __func__, [e reason]);
		}
		@catch (id)
		{
			panic ("%s: unexpected exception: %s", __func__, "unknown");
		}

		//
		// Разблокируем шард
		//
		runlock (rcvr_lock (sid));

		//
		// Каждые 1k NOP HB чистим использованную память нити
		//
		if ((++nop_count%1024) == 0)
			fiber_gc ();
	}

	//
	// Нить исключается из глобального пула нитей записи NOP HB
	//
	assert (g_nop_hb_workers_count > 0);
	--g_nop_hb_workers_count;
}

/**
 * @brief Получить свободную нить для записи NOP HB
 *
 * Данная функция гарантирует, что вернётся первая свободная нить в списке.
 */
static Fiber*
rcvr_nop_hb_get_worker ()
{
	//
	// Найденная нить
	//
	Fiber* f = NULL;

	//
	// Пока не найдена свободная нить из начала списка
	//
	while (!(f = SLIST_FIRST (&g_nop_hb_workers)))
	{
		//
		// Если ещё не все разрешённые нити запущены, то запускаем ещё одну.
		// То, что мы её запустили не означает, что её и будем использовать.
		// Использовать будем первую свободную из списка
		//
		// Для режима DUMMY журнала, который реально не делает сохранения
		// записей в журнал и всегда работает только синхронно, это не самое
		// оптимальное решение. Однако поскольку режим DUMMY журнала в бою
		// используется редко, то я решил не городить огород ради копеечного
		// выигрыша и сделать общую реализацию. Для DUMMY журнала будет
		// работать и так тоже
		//
		if (g_nop_hb_workers_count < MAX (1, cfg.wal_writer_inbox_size))
		{
			//
			// Запускаемая нить обязательно вернёт нам управление по yield,
			// поэтому паникуем, если этого не произошло
			//
			if (!fiber_create ("nop_hb/worker", rcvr_nop_hb_worker))
				panic ("%s: can't run nop_hb/worker", __func__);
		}

		//
		// Если свободных нитей нет и запущены все возможные, то придётся
		// подождать пока кто-то освободится. Проверку выполняем в конце
		// каждого цикла обработки событий
		//
		else
		{
			if (fiber_idle () < 0)
				break;
		}
	}

	return f;
}

/**
 * @brief Отложить генерацию NOP на заданное число периодов nop_submit_delay
 *
 * Lля того, чтобы гарантировать, что NOP не будет сгенерирован сразу же
 * после изменения конфигурации, пока ещё не все инстансы успели её получить
 * (особенно это касается перевода из режима POR в режим RAFT, когда не вовремя
 * сгенерированный NOP или пришедший запрос от пользователя могут сломать работу
 * шарда, поскольку не все фолловеры могут уже загрузить новую конфигурацию
 * и оказаться готовы к работе в режиме RAFT). Откладывается и генерация
 * подтверждающего NOP и NOP HB.
 *
 * В общем случае ничего не мешает вызывать данную функцию до истечения
 * ранее заданного периода задержки. Период будет переустановлен и отсчёт
 * начнётся заново.
 */
static void
rcvr_nop_hb_write_delay (int _n)
{
	assert (_n > 0);

	//
	// Устанавливаем задержку генерации NOP
	//
	g_nop_hb_write_delay = _n;

	//
	// Снимаем нить генерации NOP  с ожидания в fiber_sleep
	//
	if (g_nop_hb_writer)
		resume (g_nop_hb_writer, NULL);
}

/**
 * @brief Процедура периодической записи в журнал "пустых" команд
 */
static void
rcvr_nop_hb_writer (va_list _ap _unused_)
{
	assert (!g_nop_hb_writer);

	//
	// @a lsn журнала на момент запуска нити
	//
	u64 lsn = rcvr_lsn ();

	//
	// Время следующей генерации обязательных NOP-записей для шардов
	//
	ev_tstamp nop_hb_deadline = ev_now () + cfg.nop_hb_delay;

	//
	// Цикл срабатывает каждые nop_submit_delay секунд
	//
	for (;;)
	{
		assert (g_nop_hb_write_delay >= 0);

		//
		// Если необходимо, то уменьшаем число периодов cfg.nop_submit_delay,
		// на которое задержана генерация NOP
		//
		if (g_nop_hb_write_delay > 0)
			--g_nop_hb_write_delay;

		//
		// Ждём период nop_submit_delay, разрешая прерывание ожидания для
		// переустановки периода ожидания
		//
		g_nop_hb_writer = fiber;

		//
		// Если нить прервана, то это значит, что было задано новое число
		// периодов nop_submit_delay, на которое должна быть задержана
		// генерация NOP. В этом случае генерация NOP не выполняется и
		// начинается отсчёт числа периодов задержки (возможно заново)
		//
		// g_nop_hb_writer не сбрасываем, так как она будет сразу же заново
		// установлена
		//
		if (fiber_sleep (cfg.nop_submit_delay) < 0)
			continue;

		//
		// Если число периодов, на которое отложена генерация NOP, ещё не
		// закончилось, то сразу идём на новое ожидание
		//
		if (g_nop_hb_write_delay > 0)
			continue;

		//
		// Блокируем прерывание нити
		//
		g_nop_hb_writer = nil;

		//
		// Общее число запущенных для рассылки NOP сообщений
		//
		u16 nop_count = 0;

		//
		// Для всех локальных шардов
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			//
			// Пропускаем несуществующие шарды
			//
			id<Shard> shard = rcvr_shard (i);
			if (!shard)
				continue;
			//
			// Пропускаем шарды, которые пока не требуют генерации NOP для
			// подтверждения
			//
			{
				ev_tstamp tm = rcvr_shard_tm (i, -1);
				if ((tm == 0.0) || ((ev_now () - tm) < cfg.nop_submit_delay))
					continue;
			}

			//
			// Захватываем разделяемую блокировку шарда для согласования с
			// остальными операциями над шардом. Это надо делать именно ДО
			// проверок, иначе между проверкой и сабмитом NOP может влезть
			// изменение конфигурации шарда и submit может вылететь по assert,
			// если данный инстанс перестанет быть лидером, так как rlock
			// может передавать управление другим нитям по yield
			//
			// Здесь нить прервана быть не может, поэтому исключение не
			// перехватываем
			//
			rlock (rcvr_lock (i));
			//
			// После выхода из блокировки может оказаться, что генерация NOP
			// была отложена. В этом случае прерываем рассылку NOP сообщений
			// для всех оставшихся шардов, у нас есть запас по времени и
			// сдвижка момента генерации NOP на несколько cfg.nop_submit_delay
			// секунд ничего не испортит. Не забываем снять блокировку
			//
			if (g_nop_hb_write_delay > 0)
			{
				runlock (rcvr_lock (i));
				break;
			}

			//
			// После захвата блокировки снова загружаем указатель на шард в
			// локальную переменную (он мог быть удалён, пока мы ждали блокировку)
			//
			shard = rcvr_shard (i);

			//
			// На локе могли задержаться и условия могли поменяться
			//
			{
				ev_tstamp tm = rcvr_shard_tm (i, -1);
				if (shard && (tm > 0.0) && ((ev_now () - tm) > cfg.nop_submit_delay))
				{
					//
					// Здесь нужен свободный обработчик для записи NOP
					//
					Fiber* worker = rcvr_nop_hb_get_worker ();
					assert (worker);

					//
					// Передаём обработчику номер шарда, для которого должен
					// быть записан NOP
					//
					resume (worker, &i);

					//
					// Увеличиваем число разосланных NOP сообщений
					//
					++nop_count;
				}
			}

			//
			// Освобождаем блокировку шарда
			//
			runlock (rcvr_lock (i));
		}

		//
		// Если наступило время генерации обязательных NOP HB
		//
		if (nop_hb_deadline < ev_now ())
		{
			//
			// Снова идём по списку шардов
			//
			for (u16 i = 0; i < MAX_SHARDS; ++i)
			{
				//
				// Пропускаем несуществующие шарды
				//
				id<Shard> shard = rcvr_shard (i);
				if (!shard)
					continue;
				//
				// Пропускаем шарды, которые требуют подтверждения, но пока
				// ещё его не получили (для них не нужна генерация обязательного
				// NOP HB, так как будет сгенерирован подтверждающий NOP)
				//
				if (rcvr_shard_tm (i, -1) > 0.0)
					continue;

				//
				// Пропускаем шарды, для которых в течении периода генерации NOP
				// HB были сгенерированы и закоммичены любые команды и генерация
				// NOP HB для них не имеет смысла
				//
				// Необходимо, чтобы суммарное время между генерациями любых команд
				// не превышало nop_hb_threshold + 1.5*nop_hb_delay (смотри
				// raft_deadline_update). Поэтому пропускаем цикл генерации если
				// время от генерации предыдущей команды прошло меньше, чем
				// nop_hb_treshold + nop_hb_delay/4. В худшем случае следующий NOP
				// HB будет сгенерирован через nop_hb_treshold + 1.25*nop_hb_delay,
				// что нас полностью устраивает. Зато всё это шаманство минимизирует
				// количество генерируемых служебных сообщений, что очень важно при
				// большом числе шардов
				//
				{
					ev_tstamp tm = 0;
					if (![shard committed:&tm] || ((ev_now () - tm) < (cfg.nop_hb_treshold + cfg.nop_hb_delay/4)))
						continue;
				}

				//
				// Захватываем разделяемую блокировку шарда для согласования с
				// остальными операциями над шардом. Это надо делать именно ДО
				// проверок, иначе между проверкой и сабмитом NOP может влезть
				// изменение конфигурации шарда и submit может вылететь по assert,
				// если данный инстанс перестанет быть лидером, так как rlock
				// может передавать управление другим нитям по yield
				//
				// Здесь нить прервана быть не может, поэтому исключение не
				// перехватываем
				//
				rlock (rcvr_lock (i));
				//
				// После выхода из блокировки может оказаться, что генерация NOP
				// была отложена. В этом случае прерываем рассылку NOP сообщений
				// для всех оставшихся шардов, у нас есть запас по времени и
				// сдвижка момента генерации NOP на несколько cfg.nop_submit_delay
				// секунд ничего не испортит. Не забываем снять блокировку
				//
				if (g_nop_hb_write_delay > 0)
				{
					runlock (rcvr_lock (i));
					break;
				}

				//
				// Если на данном инстансе есть шард, он не оказался помещён
				// в очередь на подтверждение и у него стабильное состояние
				//
				if (shard && (rcvr_shard_tm (i, -1) == 0.0) && [shard executor] &&
					([[shard executor] state] == SHARD_STATE_VALID_D))
				{
					//
					// NOP HB для шарда генерируются только на лидере
					//
					if ([shard role] == SHARD_ROLE_LEADER)
					{
						//
						// Здесь нужен свободный обработчик для записи NOP
						//
						Fiber* worker = rcvr_nop_hb_get_worker ();
						assert (worker);

						//
						// Передаём обработчику номер шарда, для которого должен
						// быть записан NOP
						//
						resume (worker, &i);

						//
						// Увеличиваем число разосланных NOP сообщений
						//
						++nop_count;
					}
				}

				//
				// Освобождаем блокировку шарда
				//
				runlock (rcvr_lock (i));
			}
		}

		//
		// Если сброс NOP не отложен и с момента предыдущего сброса NOP в журнал
		// не было сохранено ни одной записи и не было запущено сброса ни одного
		// NOP HB, то сбрасываем в журнал NOP не привязанный ни к одному шарду.
		// Это гарантирует, что появится файл журнала с заголовком, отражающим
		// текущее состояние шардов на данном инстансе в случае закрытия
		// предыдущего файла журнала при разрыве журнала. Такие NOP записи
		// будут генерироваться до тех пор, пока на инстансе не появится шард
		// (причём не важно будет ли данный инстанс лидером данного шарда или
		// нет, так как будут меняться либо lsn либо nop_count либо оба)
		//
		if ((lsn == rcvr_lsn ()) && (g_nop_hb_write_delay == 0) &&
			(nop_count == 0) && (nop_hb_deadline < ev_now ()))
		{
			struct row_v14 row;
			memset (&row, 0, sizeof (row));
			row.shard_id = SHARD_ID_UNDEFINED;
			row.tag      = nop|TAG_WLOG;
			row.tm       = ev_now ();

			struct wlog_pack pack;
			[rcvr_wlog () pack_prepare:&pack];
			[rcvr_wlog () pack_append:&pack row:&row];
			[rcvr_wlog () pack_append:&pack len:sizeof (NO_DATA) data:&NO_DATA];
			const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

			//
			// Если запись неуспешна, то сообщаем об ошибке
			//
			if (!reply || (reply->row_count != 1))
				say_error ("%s: can't save nop to wlog", __func__);
		}

		//
		// Вычисляем время следующей генерации NOP HB
		//
		// Мы в любом случае двигаем это время так как либо на шарде была
		// активность, либо так или иначе был сгенерирован NOP, но делаем
		// это только если не был установлен признак задержки генерации NOP
		//
		// Откладывание генерации NOP не сдвигает период генерации обязательной
		// NOP-записи а только задерживает генерацию конкретной NOP записи
		//
		// Заодно здесь же чистим память нити, хотя это не сильно необходимо,
		// так как память в данной нити не распределяется. Однако на всякий
		// случай делаем
		//
		if ((g_nop_hb_write_delay == 0) && (nop_hb_deadline < ev_now ()))
		{
			nop_hb_deadline = ev_now () + cfg.nop_hb_delay;
			fiber_gc ();
		}

		//
		// В любом случае запоминаем новое значение @a lsn
		//
		lsn = rcvr_lsn ();
	}
}

/**
 * @name Команды управления шардом
 */
/** @{*/
/**
 * @brief Создать новый шард с заданным списком фолловеров и текущим инстансом в
 *        качестве лидера
 */
#define SHARD_CMD_CREATE_SHARD 0
/**
 * @brief Удалить шард
 *
 * Предварительно от шарда должны быть отключены все фолловеры.
 */
#define SHARD_CMD_DELETE_SHARD 1
/**
 * @brief Преобразовать DUMMY-шард в обычный шард
 *
 * В настоящее время данная команда не поддерживается, так как инстанс
 * всегда запускается в режиме v14 даже на данных от предыдущей (12-ой) версии.
 * Однако для совместимости код оставляем, возможно в будущем как-то его будем
 * использовать.
 */
#define SHARD_CMD_UPGRADE_DUMMY 2
/**
 * @brief Добавить к шарду нового фолловера
 */
#define SHARD_CMD_ADD_PEER 3
/**
 * @brief Отключить фолловер от шарда
 */
#define SHARD_CMD_REMOVE_PEER 4
/**
 * @brief Задать нового лидера шарда из списка инстансов, на которых он
 *        размещён
 *
 * Работает только на лидере и позволяет принудительно передать лидерство
 * другому инстансу. При передаче лидерства предварительно будет проверена
 * доступность нового лидера.
 */
#define SHARD_CMD_SET_LEADER 5
/**
 * @brief Изменить режим синхронизации шарда (POR->RAFT или RAFT->POR)
 */
#define SHARD_CMD_CHANGE_MODE 6
/**
 * @brief Принудительно назначить фолловер, на котором выполнена команда, в
 *        качестве лидера шарда
 *
 * Данная команда работает только на фолловерах и только если лидер недоступен.
 * При этом данная команда назначает в качестве лидера того фолловера, на котором
 * выполнена данная команда. Никаких других изменений конфигурации не выполняется,
 * поэтому удалять недоступый лидер нужно отдельно командой REMOVE_PEER.
 */
#define SHARD_CMD_SET_LEADER_FORCE 7
/**
 * @brief Удалить шард с фолловера и заново перезагрузить его с лидера по
 *        приходу UDP-сообщения
 *
 * Данная команда позволяет администратору принудительно перезагрузить шард на
 * фолловере в случае если он подвис в некорректном состоянии.
 */
#define SHARD_CMD_RESET 8
/** @}*/

/**
 * @brief Обработка @a iproto команды создания шарда
 */
static void
rcvr_shard_create_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	assert (_wbuf && _req);

	//
	// Буфер для чтения данных запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&req);
	if (version != 2)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version %"PRIu8, version);

	//
	// Субкоманда управления шардами может быть только одна - CREATE_SHARD
	//
	u8 cmd = read_u8 (&req);
	if (cmd != SHARD_CMD_CREATE_SHARD)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported request subcommand:%"PRIu8, cmd);

	//
	// Тип шарда
	//
	u8 stype = read_u8 (&req);

	//
	// Модуль, который должен обеспечить управление состоянием шарда
	//
	const char* module = read_cstring_u8 (&req);

	//
	// Читаем список фолловеров
	//
	u8 pcount = read_u8 (&req);
	const char* peers[pcount];
	for (u8 i = 0; i < pcount; ++i)
		peers[i] = read_cstring_u8 (&req);

	//
	// Создаём шард с записью в журнал
	//
	rcvr_shard_create (_req->shard_id, stype, module, pcount, peers);

	//
	// Если всё ок, то отвечаем, что шард создан
	//
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Обработка @a iproto команд управления шардом при получении
 *        команды лидером
 */
static void
rcvr_shard_alter_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Идентификатор шарда
	//
	u16 sid = _req->shard_id;
	if (sid >= MAX_SHARDS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
						  sid, MAX_SHARDS - 1);

	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&req);
	if (version != 2)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version %"PRIu8, version);

	//
	// Локальный шард, для которого пришла команда, должен существовать
	//
	id<Shard> shard = g_shards[sid].shard;
	if (!shard)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:"PRIu16" on this instance", sid);

	//
	// Инстанс должен быть обязательно лидером шарда
	//
	// Так то это должен гарантировать код маршрутизации @a iproto запросов, но
	// на всякий случай проверяем, поскольку перестоение таблицы маршрутизации
	// происходит с задержкой
	//
	if ([shard role] != SHARD_ROLE_LEADER)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard %"PRIu16" must be a leader", sid);

	//
	// Если шард не находится в валидном состоянии, то никакие команды для него
	// выполнить нельзя
	//
	if ([[shard executor] state] != SHARD_STATE_VALID_D)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard is not in valid state (state:%"PRIi8")", [[shard executor] state]);

	//
	// Читаем субкоманду управления шардами
	//
	u8 cmd = read_u8 (&req);

	//
	// Смена лидера шарда
	//
	// Данная команда выполняется не записью новой конфигурации в локальный
	// журнал, а передачей соответствующего запроса на заданный инстанс и
	// переходом в режим фолловера, поэтому реализуем её отдельную обработку
	//
	if (cmd == SHARD_CMD_SET_LEADER)
	{
		//
		// Читаем имя инстанса, который должен стать лидером
		//
		const char* peer_name = read_cstring_u8 (&req);

		//
		// Идентификатор инстанса, который должен стать лидером
		//
		u8 peer = cfg_peer_id (peer_name);
		if (peer == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);
		//
		// Адрес инстанса, который должен стать лидером
		//
		const struct sockaddr_in* apeer = peer_addr (peer_name, PORT_PRIMARY);
		if (!apeer)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);

		//
		// Проверку того, что заданный инстанс входит в конфигурацию шарда
		// не делаем. Это сделает сам фолловер, когда мы ему пошлём запрос
		//

		//
		// Подключаемся к фолловеру, который должен стать лидером
		//
		struct iproto_egress* follower = remote_add_peer_primary (apeer);

		//
		// Отправляем фолловеру запрос на смену его роли на роль лидера с
		// признаком не обращать внимание на наличие лидера
		//
		struct iproto msg = {MSG_SHARD_ALTER_FOLLOWER, {sid}, 0, 0};
		u8 version = 2;
		u8 subcmd  = SHARD_CMD_SET_LEADER_FORCE;
		u8 force   = 1;
		struct iovec data[] =
			{
				{&version, sizeof (version)},
				{&subcmd , sizeof (subcmd) },
				{&force  , sizeof (force)  }
			};

		struct iproto_retcode* reply = (struct iproto_retcode*)rcvr_send (follower, &msg, data, nelem (data));
		bool no_reply = !reply || (reply->data_len < sizeof (reply->ret_code));
		if (no_reply || (reply->ret_code != ERR_CODE_OK))
		{
			static const char no_reply_msg[] = "no reply";
			int msg_len = no_reply ? sizeof (no_reply_msg) : (reply->data_len - sizeof (reply->ret_code));

			iproto_remote_stop_reconnect (follower);
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't force leader to peer '%s' with error:%.*s",
							  peer_name, msg_len, (no_reply ? no_reply_msg : (const char*)reply->data));
		}

		//
		// Если фолловер ответил, что процедура смены лидера успешно запущена,
		// то переводим текущий инстанс в режим фолловера и ждём запросов от
		// нового лидера. При этом все запросы на добавление данных, которые
		// ожидают обработки будут откачены а все будущие запросы будут
		// отклоняться пока новый лидер не пришлёт необходимые данные для
		// их проксирования. Здесь следует заметить, что поскольку конфигурация
		// ещё старая, то подключения к новому лидеру в режиме POR не произойдёт
		// и данный инстанс будет дожидаться прихода UDP-сообщения от нового
		// лидера
		//
		// Здесь можно было бы сразу устанавливать proxy на предполагаемого
		// нового лидера, однако решил не усложнять, так как сейчас UDP-сообщение
		// об изменении конфигурации генерируется лидером практически сразу, как
		// только он принял полномочия, поэтому ничего здесь на самом деле не
		// ускорится, а код усложнится
		//
		iproto_remote_stop_reconnect (follower);
		[shard force_follower];

		//
		// Данный инстанс конфигурацию не пишет, за это отвечает новый лидер
		// шарда
		//
		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Все остальные команды выполняются записью новой конфигурации в шард.
	// Конфигурация шарда будет сформирована при необходимости в зависимости
	// от субкоманды
	//
	struct ShardOp* sop = NULL;
	switch (cmd)
	{
		//
		// Удаление шарда
		//
		case SHARD_CMD_DELETE_SHARD:
		{
			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			sop = [shard sop:cfg_peers_crc ()];
			assert (sop && (sop_peers_count (sop) > 0) && (*sop_peers (sop) == cfg_hostname_id ()));

			//
			// Удалить можно только шард, у которого нет фолловеров (пояснения
			// смотри в реализации submit_sop в log_io_raft.m)
			//
			if (sop_peers_count (sop) > 1)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "remove all followers first from shard:%"PRIu16, [shard id]);

			//
			// На её основе создаём новую конфигурацию с пустым списком
			// инстансов
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), 0, NULL, fiber->pool);
			break;
		}

		//
		// Изменение режима синхронизации шарда
		//
		// FIXME: может быть добавить условие для перевода шарда в режим RAFT
		//        только для шардов с 3-мя и более инстансами в конфигурации
		//
		case SHARD_CMD_CHANGE_MODE:
		{
			//
			// Новый режим синхронизации шарда
			//
			u8 mode = read_u8 (&req);
			if ((mode != SHARD_MODE_POR) && (mode != SHARD_MODE_RAFT))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported mode:%"PRIu8, mode);

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			sop = [shard sop:cfg_peers_crc ()];
			assert (sop);

			//
			// Если режим синхронизации не меняется
			//
			if (sop->mode == mode)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "mode:%"PRIu8" is not really changed", mode);

			//
			// Меняем режим синхронизации
			//
			sop->mode = mode;

			//
			// Задерживаем генерацию NOP чтобы он не был сгенерирован пока все
			// инстансы не получат новую конфигурацию
			//
			// Необходимо согласование с iproto_wait4alter
			//
			rcvr_nop_hb_write_delay (2);
			break;
		}

		//
		// Добавление фолловера в конфигурацию шарда
		//
		case SHARD_CMD_ADD_PEER:
		{
			//
			// Имя инстанса, который добавляется в конфигурацию шарда
			//
			const char* peer_name = read_cstring_u8 (&req);

			//
			// Идентификатор добавляемого инстанса
			//
			u8 peer = cfg_peer_id (peer_name);
			if ((peer == 0) || !peer_addr (peer_name, PORT_PRIMARY))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			sop = [shard sop:cfg_peers_crc ()];
			assert (sop);

			//
			// Ищем заданный инстанс в конфигурации
			//
			int idx = sop_peer_idx (sop, peer);
			//
			// Если такой инстанс в конфигурации уже есть
			//
			if (idx >= 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is in shard configuration already", peer_name);

			//
			// Новое количество инстансов в конфигурации
			//
			u8 peers_count = sop_peers_count (sop) + 1;
			if (peers_count > MAX_SHARD_PEERS)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "max peers count %i of configuration exceeded", (int)MAX_SHARD_PEERS);

			//
			// Новый список инстансов
			//
			u8 peers[peers_count];
			//
			// Инициализируем списком идентификаторов инстансов конфигурации
			//
			memcpy (peers, sop_peers (sop), sop_peers_count (sop));
			//
			// Дописываем в конец новый инстанс
			//
			peers[peers_count - 1] = peer;

			//
			// Создаём новую конфигурацию с новым списком инстансов
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), peers_count, peers, fiber->pool);

			//
			// Задерживаем генерацию NOP чтобы он не был сгенерирован пока все
			// инстансы не получат новую конфигурацию
			//
			// Необходимо согласование с iproto_wait4alter
			//
			rcvr_nop_hb_write_delay (2);
			break;
		}

		//
		// Удаление фолловера из конфигурации шарда
		//
		// FIXME: может быть блокировать удаление инстанса из конфигурации
		//        шарда, когда шард использует схему репликации RAFT и текущее
		//        число инстансов конфигурации равно 3
		//
		case SHARD_CMD_REMOVE_PEER:
		{
			//
			// Имя инстанса, который удаляется из конфигурации шарда
			//
			const char* peer_name = read_cstring_u8 (&req);

			//
			// Идентификатор удаляемого инстанса
			//
			u8 peer = cfg_peer_id (peer_name);
			if ((peer == 0) || !peer_addr (peer_name, PORT_PRIMARY))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			sop = [shard sop:cfg_peers_crc ()];
			assert (sop);

			//
			// Ищем заданный инстанс в конфигурации
			//
			int idx = sop_peer_idx (sop, peer);
			//
			// Если такого инстанса в конфигурации нет
			//
			if (idx < 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is not in shard configuration", peer_name);
			//
			// Лидера удалить нельзя
			//
			if (idx == 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is a leader", peer_name);

			//
			// Новое количество инстансов в конфигурации
			//
			u8 peers_count = sop_peers_count (sop) - 1;

			//
			// Свопим найденный инстанс с последним инстансом конфигурации (он
			// не войдёт в новый список инстансов)
			//
			sop_swap_peers (sop, idx, peers_count);

			//
			// Создаём новую конфигурацию с новым списком инстансов (отрезая
			// последний из имеющихся)
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), peers_count, sop_peers (sop),
							 fiber->pool);

			//
			// Задерживаем генерацию NOP чтобы он не был сгенерирован пока все
			// инстансы не получат новую конфигурацию
			//
			// Необходимо согласование с iproto_wait4alter
			//
			rcvr_nop_hb_write_delay (2);
			break;
		}

		default:
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported request subcommand:%"PRIu8, cmd);
			break;
	}

	//
	// Сабмитим новую конфигурацию в независимом формате
	//
	if (sop)
	{
		if ([shard submit_sop:sop_dup (sop, 0, fiber->pool)] == 0)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit new configuration");
	}

	//
	// Всё корректно выполнилось
	//
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Управление шардами через протокол @a iproto только для фолловера
 */
static void
rcvr_shard_alter_follower_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Идентификатор шарда
	//
	u16 sid = _req->shard_id;
	if (sid >= MAX_SHARDS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out of range [0, %i]",
						  sid, MAX_SHARDS - 1);

	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&req);
	if (version != 2)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version %"PRIu8, version);

	//
	// Запись в таблице маршрутизации для шарда, к которому будет применена
	// команда
	//
	struct Route* route = &g_shards[sid];

	//
	// Локальный шард, для которого пришла команда, должен существовать
	//
	id<Shard> shard = route->shard;
	if (!shard)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:"PRIu16" on this instance", sid);

	//
	// Инстанс должен быть обязательно фолловером шарда
	//
	if ([shard role] != SHARD_ROLE_FOLLOWER)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" must be a follower", sid);

	//
	// Субкоманда управления шардами
	//
	u8 cmd = read_u8 (&req);
	switch (cmd)
	{
		case SHARD_CMD_SET_LEADER_FORCE:
			//
			// Если шард не находится в валидном состоянии, то его нельзя сделать
			// лидером
			//
			if ([[shard executor] state] != SHARD_STATE_VALID_D)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" is not in valid state (state:%"PRIi8")", sid, [[shard executor] state]);

			//
			// Признак игнорирования наличия лидера
			//
			u8 force = 0;
			if (tbuf_len (&req) == sizeof (force))
				force = read_u8 (&req);

			//
			// Если лидер шарда доступен и не задан признак принудительной смены
			// лидера, то выполнить принудительную смену лидера нельзя
			//
			if (route->proxy && !force)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "leader of shard:%"PRIu16" is alive", sid);

			//
			// Явно запускаем смену лидера
			//
			[shard force_leader];
			break;

		case SHARD_CMD_RESET:
			//
			// Удаляем шард локально, это вызовет запрос на сброс текущего снапшота,
			// чтобы зафиксировать сброс @a scn. Это можно сделать и для невалидного
			// шарда, чтобы попробовать заново синхронизировать его с лидером
			//
			[shard remove];
			break;

		default:
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported request subcommand:%"PRIu8, cmd);
			break;
	}

	//
	// Всё корректно выполнилось
	//
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Отдать список лидеров шардов, известных на данном инстансе
 *
 * Первым элементом ответа даётся версия ответа (в настоящее время - 1). Затем
 * идёт общее количество элементов массива (u16). Если это число равно MAX_SHARDS,
 * значит далее следует массив структур sockaddr_in соответствующего размера.
 * Если это число меньше MAX_SHARDS, то далее идёт массив пар:
 *     {(u16) sid, (struct sockaddr_in) lead}.
 *
 * Сервер выбирает тот или иной вариант ответа для минимизации его размера.
 * Следует учитывать, что в качестве результата может быть возвращён 0 с пустым
 * списком, что означает, что на данном инстансе ни один лидер не известен.
 *
 * Для данного запроса не существенно, к какому шарду выполняется запрос.
 *
 * Данный запрос реализован для поддержки клиентов, которым очень важно, чтобы
 * получать только самые актуальные данные, так как стандартная маршрутизация
 * запросов реализована так, чтобы максимально распределить нагрузку и поэтому
 * запросы на чтение могут выполняться и к репликам. В случае RAFT репликации
 * это практически эквивалентно запросу к лидеру, однако в случае POR репликации
 * это может оказаться не так.
 */
static void
rcvr_route_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	static struct sockaddr_in none = { .sin_family = AF_UNSPEC };

	//
	// Адрес данного инстанса
	//
	struct sockaddr_in self = none;
	{
		if (!cfg.hostname)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "hostname is undefined");

		const struct sockaddr_in* pself = peer_addr (cfg.hostname, PORT_PRIMARY);
		if (!pself)
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "address of myself['%s'] is unknown",
							  cfg.hostname);

		self = *pself;
	}

	//
	// Формируем список шардов, для которых запрошен результат
	//
	u8 req_shard_ids[MAX_SHARDS] = {};
	struct tbuf req = TBUF (_req->data, _req->data_len, NULL);
	//
	// Если был передан список интересующих шардов
	//
	if (tbuf_len (&req) > 0)
	{
		//
		// Читаем шарды из запроса, пока он не будет исчерпан
		//
		while (tbuf_len (&req) >= sizeof (u16))
		{
			u16 sid = read_u16 (&req);
			if (sid >= MAX_SHARDS)
				iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "shard id:%"PRIu16" is out of range [0, %i]",
								  sid, MAX_SHARDS - 1);

			req_shard_ids[sid] = true;
		}
	}
	//
	// Если пришёл пустой запрос (данная ветка в том числе обеспечивает
	// обратную совместимость)
	//
	else
	{
		//
		// Считаем, что запросили данные по всем возможным шардам
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
			req_shard_ids[i] = true;
	}

	//
	// Подсчитываем общее число известных шардов из запрошенных
	//
	u16 scount = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (req_shard_ids[i])
		{
			struct Route* route = &g_shards[i];
			if ((route->shard && ([route->shard role] == SHARD_ROLE_LEADER)) || route->proxy)
				++scount;
		}
	}

	//
	// Выводим в буфер заголовок ответа
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, ERR_CODE_OK);

	//
	// Выводим версию структуры ответа
	//
	static u8 version = 1;
	net_add_iov (_wbuf, &version, sizeof (version));

	//
	// Выбираем формат ответа в зависимости от того, какой вариант займёт
	// меньший размер. Предпочтение отдаём более простому формату ответа
	//
	if ((MAX_SHARDS*sizeof (struct sockaddr_in)) <= (scount*(sizeof (u16) + sizeof (struct sockaddr_in))))
		scount = MAX_SHARDS;

	//
	// Добавляем количество элементов ответа
	//
	net_add_iov_dup (_wbuf, &scount, sizeof (scount));

	//
	// Чтобы лишний раз не бегать по массиву шардов проверяем известен ли
	// хоть один лидер из запрошенных шардов
	//
	if (scount > 0)
	{
		//
		// Собираем информацию по подключению к лидерам для всех шардов, известных
		// на данном инстансе
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			//
			// Если шард находится в списке запрошенных
			//
			if (req_shard_ids[i])
			{
				struct Route* route = &g_shards[i];

				//
				// Лидером шарда является данный инстанс
				//
				if (route->shard && ([route->shard role] == SHARD_ROLE_LEADER))
				{
					if (scount < MAX_SHARDS)
						net_add_iov_dup (_wbuf, &i, sizeof (i));
					net_add_iov_dup (_wbuf, &self, sizeof (self));
				}
				//
				// Данный инстанс не является лидером шарда или копии шарда вовсе
				// нет на данном инстансе, но тем не менее лидер шарда известен,
				// так как присылает UDP-сообщения
				//
				else if (route->proxy)
				{
					if (scount < MAX_SHARDS)
						net_add_iov_dup (_wbuf, &i, sizeof (i));
					net_add_iov_dup (_wbuf, &route->proxy->ts.daddr, sizeof (route->proxy->ts.daddr));
				}
				//
				// Лидер не известен, но выбран формат отправки в виде полного массива
				// структур sockaddr_in
				//
				else if (scount == MAX_SHARDS)
				{
					net_add_iov (_wbuf, &none, sizeof (none));
				}
			}
		}
	}

	//
	// Корректируем параметры ответа
	//
	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Блокируем обращение к feeder'у с использованием @a iproto запроса
 *
 * Такой вариант был реализован в предыдущей версии. В текущей такой вариант
 * не поддерживается из-за его принципиального отличия от других @a iproto
 * запросов.
 */
static void
rcvr_iproto_feeder_cb (struct netmsg_head* _wbuf _unused_, struct iproto* _s _unused_)
{
	iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "MSG_REPLICA request on PRIMARY_PORT is disabled."
										   " Use direct connection to FEEDER_PORT instead");
}

/**
 * @brief Регистрация сервисов для работы модуля recovery
 */
static void
rcvr_services (struct iproto_service* _s)
{
	//
	// Запускаем сервис обработки входящих UDP сообщений от других инстансов
	// octopus
	//
	fiber_create ("route_recv", udp_server, _s->addr, rcvr_udp_notify_cb, NULL, NULL);
	//
	// Запускаем процедуру периодической рассылки UDP сообщений другим инстансам
	// octopus
	//
	fiber_create ("rcvr_udp_notify", rcvr_udp_notify);
	//
	// Запускаем процедуру периодической проверки доступности лидеров шардов
	//
	fiber_create ("rcvr_udp_check", rcvr_udp_check);

	//
	// Регистрируем процедуру обработки команды создания шардов
	//
	// Она отделена от команд модификации конфигурации шарда, так как она
	// выполняется на любой локальной машине, на которой нет заданного шарда
	// ни в каком виде. Исключительная блокировка возможна, так как она
	// выполняется по номеру шарда, а не по его наличию и нужно, чтобы пока
	// нить висит на ожидании записи на диск никто больше не пытался создать
	// шард с данным номером
	//
	service_register_iproto (_s, MSG_SHARD_CREATE, rcvr_shard_create_cb, IPROTO_LOCAL|IPROTO_WLOCK);
	//
	// Регистрируем процедуру обработки команд управления существующими
	// шардами, которые выполняются всегда на лидере шарда с автоматическим
	// проксированием: DELETE, SET_LEADER, SET_MODE, ADD_PEER, REMOVE_PEER
	//
	service_register_iproto (_s, MSG_SHARD_ALTER, rcvr_shard_alter_cb, IPROTO_ON_LEADER|IPROTO_WLOCK);
	//
	// В этот запрос вынесены команды, которые выполняются только локально и
	// только на фолловерах: SET_LEADER_FORCE и RESET
	//
	service_register_iproto (_s, MSG_SHARD_ALTER_FOLLOWER, rcvr_shard_alter_follower_cb, IPROTO_LOCAL|IPROTO_WLOCK);
	//
	// Регистрируем процедуру ответа на запрос о списке лидеров шардов, известных
	// на данном инстансе
	//
	service_register_iproto (_s, MSG_SHARD_RT, rcvr_route_cb, IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE|IPROTO_NONBLOCK);

	//
	// Соединение с feeder'ом через @a iproto запрос на основном порту всегда
	// отклоняем
	//
	// В предыдущих версиях данная возможность была реализована за счёт передачи
	// соединения клиента в отдельный поток. Однако это, на мой взгляд, приводило
	// к неоправданным сложностям, так как с точки зрения клиента такой перевод
	// по сути противоречит ожиданиям выполнения разных @a iproto запросов через
	// одно соединение (передача соединения в процесс порождённый на основе
	// процесса-шаблона приводит к невозможности выполнения каких-либо других
	// запросов, кроме MSG_REPLICA). Тем более, что клиентский код для получения
	// данных с лидера через feeder, реализованный в версии 12, всё равно выполнял
	// соединение на отдельный порт
	//
	service_register_iproto (_s, MSG_REPLICA, rcvr_iproto_feeder_cb, IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);

	//
	// Регистрируем дополнительные сервисы для работы RAFT-шардов
	//
	raft_services (_s);
}

/**
 * @brief Проверка эквивалентности директорий
 */
static bool
rcvr_xdir_equal (XDir* _a, XDir* _b)
{
	struct stat sta;
	struct stat stb;

	if ((xdir_stat (_a, &sta) == 0) && (xdir_stat (_b, &stb) == 0))
		return sta.st_ino == stb.st_ino;

	return strcmp (xdir_dirname (_a), xdir_dirname (_b)) == 0;
}

/**
 * @brief Блокировать каталог снапшотов
 */
#define RCVR_LOCK_SNAPS (1 << 0)

/**
 * @brief Блокировать каталог журналов
 */
#define RCVR_LOCK_WLOGS (1 << 1)

/**
 * @brief Блокировать оба каталога
 */
#define RCVR_LOCK_ALL (RCVR_LOCK_SNAPS|RCVR_LOCK_WLOGS)

/**
 * @brief Захватить в исключительное владение каталоги журналов и снапшотов
 */
static bool
rcvr_dirs_lock (int _flags)
{
	//
	// Если задана блокировка каталога файлов журнала
	//
	if (_flags&RCVR_LOCK_WLOGS)
	{
		//
		// Проверяем, что каталог журналов не захвачен каким-либо другим процессом
		//
		while (xdir_lock (g_wlog_dir) < 0)
		{
			//
			// Если не задан режим local hot standby, то возвращаем ошибку блокировки
			// каталога
			//
			if (!cfg.local_hot_standby)
			{
				say_error ("%s: can't acquire exclusive lock on WLOG dir '%s'",
						   __func__, xdir_dirname (g_wlog_dir));
				return false;
			}

			//
			// В режиме local hot standby будем повторно пытаться захватить каталог
			// через 1 секунду
			//
			if (fiber_sleep (1) < 0)
			{
				say_warn ("%s: can't acquire exclusive lock on WLOG dir '%s' due sleep canceling",
						  __func__, xdir_dirname (g_wlog_dir));
				return false;
			}
		}

		say_info ("WLOG dir '%s' exclusive lock acquired", xdir_dirname (g_wlog_dir));
	}

	//
	// Если задан захват обоих каталогов и каталоги снапшотов и журналов
	// совпадают, то завершаем захват
	//
	if ((_flags&RCVR_LOCK_SNAPS) && (_flags&RCVR_LOCK_WLOGS) && rcvr_xdir_equal (g_wlog_dir, g_snap_dir))
	{
		say_info ("SNAP dir '%s' equal to WLOG dir '%s'. No SNAP lock required",
				  xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));

		return true;
	}

	//
	// Если задан захват каталога снапшотов
	//
	if (_flags&RCVR_LOCK_SNAPS)
	{
		//
		// Проверяем, что снапшотов журналов не захвачен каким-либо другим процессом
		//
		while (xdir_lock (g_snap_dir) < 0)
		{
			//
			// Если не задан режим local hot standby, то возвращаем ошибку
			// блокировки каталога
			//
			if (!cfg.local_hot_standby)
			{
				say_error ("%s: can't acquire exclusive lock on SNAP dir '%s'",
						   __func__, xdir_dirname (g_snap_dir));
				if (_flags&RCVR_LOCK_WLOGS)
					xdir_unlock (g_wlog_dir);
				return false;
			}

			//
			// В режиме local hot standby будем повторно пытаться захватить каталог
			// через 1 секунду
			//
			if (fiber_sleep (1) < 0)
			{
				say_warn ("%s: can't acquire exclusive lock on SNAP dir '%s' due sleep canceling",
						  __func__, xdir_dirname (g_snap_dir));
				if (_flags&RCVR_LOCK_WLOGS)
					xdir_unlock (g_wlog_dir);
				return false;
			}
		}

		say_info ("SNAP dir '%s' exclusive lock acquired", xdir_dirname (g_snap_dir));
	}

	return true;
}

/**
 * @brief Освободить каталоги журналов и снапшотов
 */
static void
rcvr_dirs_unlock (int _flags)
{
	//
	// Если необходима разблокировка каталога снапшотов
	//
	if (_flags&RCVR_LOCK_SNAPS)
	{
		//
		// Если каталог журналов не блокировался или блокировался, но при этом
		// каталоги журналов и снапшотов не совпадают
		//
		if (!(_flags&RCVR_LOCK_WLOGS) || !rcvr_xdir_equal (g_wlog_dir, g_snap_dir))
		{
			//
			// Разблокируем каталог снапшотов
			//
			while (xdir_unlock (g_snap_dir) < 0)
			{
				say_error ("%s: can't release exclusive lock on SNAP dir '%s', retry later ...",
						   __func__, xdir_dirname (g_snap_dir));

				if (fiber_sleep (1) < 0)
					panic ("%s: can't release exclusive lock on SNAP dir '%s' due sleep cancelling, exit",
							__func__, xdir_dirname (g_snap_dir));
			}

			say_info ("SNAP dir '%s' exclusive lock released", xdir_dirname (g_snap_dir));
		}
		else
		{
			say_info ("SNAP dir '%s' equal to WLOG dir '%s'. No SNAP lock released",
					  xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));
		}
	}

	//
	// Если необходима разблокировка каталога журналов
	//
	if (_flags&RCVR_LOCK_WLOGS)
	{
		//
		// Разблокируем каталог журналов
		//
		while (xdir_unlock (g_wlog_dir) < 0)
		{
			say_error ("can't release exclusive lock on WLOG dir '%s', retry later ...",
					   xdir_dirname (g_wlog_dir));

			if (fiber_sleep (1) < 0)
				panic ("%s: can't release exclusive lock on WLOG dir '%s' due sleep cancelling, exit",
						__func__, xdir_dirname (g_wlog_dir));
		}

		say_info ("WLOG dir '%s' exclusive lock released", xdir_dirname (g_wlog_dir));
	}
}

/**
 * @brief Источник записей в текстовом виде
 */
static inline const char*
rcvr_reader_source (id<XLogReader> _reader)
{
	return ([_reader source] == SHARD_ROW_LOCAL) ? "local" : "remote";
}

/**
 * @brief Инициализация начального состояния журнала
 */
static void
rcvr_wlog_state_init (id<XLogReader> _reader, struct wlog_state* _state)
{
	assert (_reader);
	assert (_state);

	[_reader wstate:_state];

	say_info ("%s/%s state lsn:%"PRIu64, __func__, rcvr_reader_source (_reader), _state->lsn);
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (_state->scns[i] > 0)
			say_info ("%s/%s state.scns[%"PRIu16"]:%"PRIu64, __func__,
					  rcvr_reader_source (_reader), i, _state->scns[i]);
	}
}

/**
 * @brief Число шардов с ненулевым состоянием
 */
static int
rcvr_wlog_state_scount (struct wlog_state* _state)
{
	assert (_state);

	int scount = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (_state->scns[i] > 0)
			++scount;
	}

	return scount;
}

/**
 * @brief Загрузить локальные данные начиная с самого "свежего" снапшота
 *
 * @param[in] _test_only задаёт только проверку наличия локальных данных без
 *                       их реальной загрузки, поэтому после вызова процедуры
 *                       с этим параметром, установленным в true дальше продолжать
 *                       работу нельзя, надо завершить работу приложения
 */
static u64
rcvr_load_local (struct wlog_state* _state, bool _test_only)
{
	assert (_state);
	assert (rcvr_lsn () == 0);

	id<XLogReader> reader = [[XLogReaderLocal alloc] init_snap_with_lsn:0 shard:SHARD_ID_UNDEFINED ssn:0];
	if (!_test_only)
	{
		//
		// Загружаем локальные данные
		//
		Recovery* recovr = [[Recovery alloc] init];
		if (![reader load:recovr timeout:0])
			panic ("%s: can't load local wlog with state:%"PRIu16, __func__, [reader state]);
		[recovr release];
	}

	rcvr_wlog_state_init (reader, _state);
	[reader release];
	return _state->lsn;
}

/**
 * @brief Запустить локальный журнал на запись
 */
static void
rcvr_run_wlog (struct wlog_state* _state)
{
	assert (!g_wlog);
	assert (_state);

	say_info ("Run WLOG writer with state.lsn:%"PRIu64, _state->lsn);
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (_state->scns[i] > 0)
			say_info ("Run WLOG writer with state.scns[%"PRIu16"]:%"PRIu64, i, _state->scns[i]);
	}

	//
	// Если запись в локальные журналы заблокирована то создаём специальную
	// заглушку, которая просто подсчитывает число "сохранённых" записей и
	// эмулирует работу полноценного журнала
	//
	if (cfg.wal_writer_inbox_size == 0)
		g_wlog = wlog_create_dummy (_state);
	//
	// Иначе запускаем полноценный журнал
	//
	else
		g_wlog = wlog_create (_state);
}

/**
 * @brief Реализация нити local/remote hot standby для непрерывной загрузки
 *        локальных данных или данных с другого инстанса
 */
static void
rcvr_hot_standby (va_list _ap)
{
	assert (!g_hot_standby);

	//
	// Интерфейс загрузчика
	//
	XLogReader* reader = va_arg (_ap, XLogReader*);
	assert (reader);

	//
	// Интерфейс обработчика записей
	//
	id<RecoverRow> recovr = va_arg (_ap, id<RecoverRow>);
	assert (recovr);

	//
	// Таймаут ожидания данных
	//
	ev_tstamp timeout = va_arg (_ap, ev_tstamp);
	assert (timeout >= 0.0);

	//
	// Захватываем свою ссылку на загрузчик
	//
	[reader retain];

	//
	// Фиксируем запуск нити
	//
	g_hot_standby = fiber;

	//
	// Время между попытками повторить загрузку данных при переходе загрузчика
	// в состояние RETRY_LATER
	//
	ev_tstamp retry_later_delay = 0.1;

	//
	// Грузим данные с текущего лидера, пока  нас не прервут или не возникнет
	// неустранимая ошибка
	//
	while (([reader state]&(XLOG_READER_STATE_FAIL|XLOG_READER_STATE_ABORT)) == 0)
	{
		//
		// Если в процессе загрузки данных, возникло прервание по таймауту, ощибке
		// или запросу
		//
		if (![reader load:recovr timeout:timeout])
		{
			//
			// Если ошибка, возможно, будет исправлена позже, то встаём на задержку
			// перед следующей попыткой загрузки данных. Это не таймаут, а время на
			// устранение проблемы. После ожидания заданное время увеличиваем время
			// ожидания, чтобы в следующий раз при переходе в состояние READ_LATER
			// подождать уже подольше пока время ожидания между попытками не достигнет
			// одной минуты. В этом режиме мы и будем находится бесконечно, пока нас
			// не остановят или проблема не разрешится
			//
			if ([reader state] == XLOG_READER_STATE_RETRY_LATER)
			{
				say_warn ("%s: wait on RETRY_LATER reader state", __func__);

				//
				// Ждём заданное время. При явном прерывании ожидания завершаем
				// загрузку данных
				//
				if (fiber_sleep (retry_later_delay) < 0)
					break;

				//
				// Увеличиваем таймаут ожидания при повторном получении RETRY_LATER
				//
				if (retry_later_delay < 60)
					retry_later_delay *= 1.15;

				//
				// Переходим к новой попытке загрузить данные (с переустановкой
				// соединения для remote hot standby)
				//
				continue;
			}

			//
			// При таймауте выдаём предупреждение и начинаем загрузку с лидера
			// заново. Таймаут может вылететь при временной недоступности лидера
			// (например при сбое сети). Здесь нельзя просто остановить загрузку,
			// так как она потом автоматически не восстановится
			//
			if ([reader state]&XLOG_READER_STATE_TIMEOUT)
			{
				say_warn ("%s: data timeout (%f seconds) expired", __func__, timeout);

				//
				// Переходим к новой попытке загрузить данные (с переустановкой
				// соединения для remote hot standby)
				//
				continue;
			}

			//
			// При ошибке или прерывании завершаем работу нити
			//
			say_info ("%s: reader hot standby stopped due:%"PRIu16" state",
					  __func__, [reader state]);
			break;
		}

		//
		// Восстанавливаем время между попытками на RETRY_LATER
		//
		retry_later_delay = 0.1;

		//
		// Если никакого состояния загрузчика не выставлено, то это значит, что
		// все данные на текущий момент загружены
		//
		// В режиме hot standby это не прерывает нашу работу, но просто сообщаем
		// дальше, что очередной пакет записей закончился и снова переходим к
		// ожиданию и загрузке новых данных
		//
		// То есть с точки зрения @a _recovr весь поток записей будет представлять
		// собой непрерывный поток данных снапшота/журнала, изредко перемежаемый
		// управляющими записями wlog_cut|TAG_SYS
		//
		if (![recovr recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:reader])
			break;

		//
		// Каждый цикл загрузки данных полностью подчищаем память нити
		// от мусора
		//
		fiber_gc ();
	}

	//
	// Фиксируем завершение нити
	//
	g_hot_standby = nil;

	//
	// Освобождаем свою ссылку на загрузчик
	//
	[reader release];
}

/**
 * @brief Нить перехода из local hot standby режима в нормальный при захвате
 *        каталогов снапшотов/журналов для записи
 */
static void
rcvr_dirs_lock_wait (va_list _ap _unused_)
{
	//
	// Данная нить может запускаться только в режиме local hot standby
	//
	assert (g_hot_standby_reader && ([g_hot_standby_reader source] == SHARD_ROW_LOCAL));
	assert (g_hot_standby_recovr);
	assert (g_hot_standby);

	//
	// Ждём возможности захватить каталоги для записи снапшотов/журналов
	//
	if (!rcvr_dirs_lock (RCVR_LOCK_ALL))
		exit (-1);

	//
	// Здесь каталоги успешно захвачены, останавливаем нить загрузки данных
	//
	resume (g_hot_standby, NULL);
	assert (!g_hot_standby);

	//
	// Здесь необходимо догрузить данные, так как между загрузкой данных в
	// g_hot_standby и захватом каталогов инстанс, который писал в журнал до
	// этого, мог записать ещё несколько записей (а мог и не записать, поэтому
	// выставляем ограниченный таймаут, так как если данных нет, то ждать их
	// бессмысленно, так как каталоги мы уже захватили и никто в них писать
	// больше не может)
	//
	// FIXME: может добавить в реализацию XLogReaderLocal реакцию на
	//        задание timeout < 0, чтобы в этом случае код ничего не
	//        ждал, а просто выходил, если данных нет, без установки
	//        каких-либо флагов?
	//
	if (![g_hot_standby_reader load:g_hot_standby_recovr timeout:0.001])
	{
		//
		// Если чтение данных завершилось таймаутом, значит дополнительных
		// данных нет. В остальных случаях ненулевого состояния выводим
		// предупреждение
		//
		// FIXME: что здесь делать с ошибками работы загрузчика не понятно
		//
		if (([g_hot_standby_reader state]&XLOG_READER_STATE_TIMEOUT) == 0)
			say_warn ("%s: can't load local wlog with state:%"PRIu16,
					  __func__, [g_hot_standby_reader state]);
	}

	//
	// Сообщаем всем шардам, что локальные данные полностью загружены
	//
	// Здесь нельзя передавать g_hot_standby_reader, так как он остановлен по
	// таймауту и запись не будет обработана в ShardLocker. Поэтому передаём nil
	// как признак того, что данные полностью загружены и можно приступать к
	// нормальной работе
	//
	// FIXME: что здесь делать с ошибками?
	//
	[g_hot_standby_recovr recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:nil];

	//
	// Запускаем локальный журнал для записи, "пришивая" его к ранее прочитанным
	// данным
	//
	struct wlog_state state;
	rcvr_wlog_state_init (g_hot_standby_reader, &state);
	rcvr_run_wlog (&state);

	//
	// Удаляем загрузчик, он больше не нужен
	//
	[g_hot_standby_reader release];
	g_hot_standby_reader = nil;

	//
	// Удаляем обработчик загружаемых записей, он тоже больше не нужен.
	// Дальше шарды будут обрабатывать запросы модификации данных
	// самостоятельно
	//
	[g_hot_standby_recovr release];
	g_hot_standby_recovr = nil;

	//
	// Запускаем нить автоматической поддержки активности шардов
	//
	fiber_create ("rcvr/nop_hb", rcvr_nop_hb_writer);

	//
	// Запускаем шарды для самостоятельной работы
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (g_shards[i].shard)
			[g_shards[i].shard run];
	}
}

/**
 * @brief Нить, в которой выполняется реальный запуск работы модуля recovery
 */
static void
rcvr_run_final (va_list _ap)
{
	void (*finalize) (struct iproto_service*, struct iproto_service*, void*) = va_arg (_ap, void (*) (struct iproto_service*, struct iproto_service*, void*));
	void* data = va_arg (_ap, void*);

	//
	// Захватываем исключительную блокировку для гарантии отсутствия повторной
	// глобальной инициализации и того, что обратные функции для всех модулей,
	// вызвавших данную функцию будут вызваны только после завершения глобальной
	// инициализации
	//
	// Не смотря на то, что сейчас при инициализации вроде как нет передачи
	// управления и она по факту выполняется без необходимости блокировок, тем
	// не менее блокировку введём для гарантии на будущее
	//
	// Здесь нить прерываться не может, поэтому исключения не обрабатываем
	//
	static struct rwlock g_run_lock = RWLOCK_INITIALISER(g_run_lock);
	wlock (&g_run_lock);

	//
	// Начинаем секцию глобальной инициализации, где она будет выполнена
	// только для первого вызова данной функции
	//
	static int g_initialization_count = 0;
	if (g_initialization_count++ == 0)
	{
		title ("loading");

		//
		// Загружаем локальные данные. При выставлении в true флага форсирования
		// начальной инициализации будет только проверено наличие локальных
		// данных без их загрузки. Таким образом явно разделены две процедуры:
		// начальная инициализация локального хранилища и загрузка данных из
		// него. Это нужно чтобы исключить ошибку администратора, когда он
		// запускает сервис на пустом каталоге думая, что запускает его на
		// имеющихся данных
		//
		// Без локального снапшота в любом случае мы запуститься не можем, так
		// как нужно какое-то начальное состояние, от которого мы будем
		// отталкиваться в дальнейшей работе
		//
		// Если флаг форсирования начальной инициализации не установлен, то здесь
		// так же будут загружены необходимые журналы, которые доведут внутреннее
		// состояние до последнего локально известного при предыдущей остановке
		// программы
		//
		// По завершении загрузки локального журнала нам будут автоматически
		// прислана запись о завершении локального журнала, которая будет
		// ретранслирована загруженным шардам в Recovery::recover_row:source:
		//
		struct wlog_state* state = palloc (fiber->pool, sizeof (struct wlog_state));
		while (rcvr_load_local (state, g_rcvr_force_storage_initialization) == 0)
		{
			//
			// Если локальных данных нет и не задан режим принудительной инициализации,
			// то сообщаем об этом и выходим
			//
			if (!g_rcvr_force_storage_initialization)
			{
				say_error ("%s: no local data found, run with --init-storage for initial snapshot", __func__);
				exit (-1);
			}

			//
			// Ждём пока наш процесс не сможет захватить каталог снапшотов для
			// записи начального снапшота
			//
			if (!rcvr_dirs_lock (RCVR_LOCK_SNAPS))
				exit (-1);

			//
			// Пишем начальный снапшот. Если не удалось (например кто-то захватил
			// каталог раньше и записал начальный снапшот), то сообщаем об этом,
			// ждём секунду и идём на повторение чтения локальных данных
			//
			// Начальный снапшот пишем в синхронном режиме, так как мы должны
			// дождаться его сохранения прежде чем попробовать повторить чтение.
			// Форки нам здесь тоже не нужны, так как ещё никаких данных у нас
			// нет
			//
			// Начальный снапшот всегда пишется с @a lsn 1. Записи в журнале
			// будут иметь @a lsn > 1
			//
			if (rcvr_snapshot_write (1) == 0)
			{
				say_info ("%s: initial snapshot is done, retry local data loading ...", __func__);
			}
			else
			{
				say_warn ("%s: unable to do initial snapshot, retry local data loading ...", __func__);
				if (fiber_sleep (1) < 0)
					panic ("%s: rcvr initialization cancelled, exit", __func__);
			}

			//
			// Особождаем захват каталога снапшотов
			//
			rcvr_dirs_unlock (RCVR_LOCK_SNAPS);
		}

		//
		// Если была запрошена инициализация журнала и мы оказались здесь,
		// значит журнал либо был, либо создан, так что завершаем работу,
		// нормально запускаться надо без этого флага, так как с ним только
		// тестировалось наличие локальных данных, но сами они не грузились
		// и продолжать работу нельзя
		//
		if (g_rcvr_force_storage_initialization)
		{
			say_info ("%s: storage inited, exit", __func__);
			exit (0);
		}

		//
		// Если мы запущены в режиме полного дубля для инстанса через его
		// локальные данные:
		//     * горячее резервирования сервера с тем, чтобы при его падении
		//       можно было перключиться на копию без ожидания загрузки данных;
		//     * увеличение пропускной способности системы за счёт утилизации
		//       дополнительных процессорных ядер (у нас однопоточный сервер)
		//       для обслуживания запросов на выборку;
		//     * тестирование новой версии программы на предмет нормальной
		//       работы с имеющимися данными.
		//
		// Недостатком такого режима является полный дубль данных в памяти
		//
		// FIXME: по хорошему надо бы реализовать перенаправление команд, которые
		//        могут быть выполнены только на мастере на того, с кого мы сливаем
		//        данные. Однако пока никакого способа вычислить адрес ведущего
		//        инстанса нет
		//
		if (cfg.local_hot_standby)
		{
			//
			// Создаём глобальные объекты для загрузки записей из локального
			// журнала по мере их появления
			//
			g_hot_standby_reader = [[XLogReaderLocal alloc] init_wlog_with_lsn:state->lsn shard:SHARD_ID_UNDEFINED];
			g_hot_standby_recovr = [[Recovery alloc] init];

			//
			// Запускаем наблюдение за локальными данными
			//
			// Здесь же будут загружены дополнительные данные, если они появились
			// пока мы запускались
			//
			fiber_create ("rcvr/hot_standby", rcvr_hot_standby, g_hot_standby_reader,
						  g_hot_standby_recovr, (ev_tstamp)0);

			//
			// Запускаем процедуру захвата локальных каталогов снапшотов/журналов
			// на запись и перехода в нормальный режим работы
			//
			fiber_create ("rcvr/dirs_lock_wait", rcvr_dirs_lock_wait);
		}
		//
		// Если мы запущены в режиме полного дубля для инстанса через его feeder:
		//     * горячее резервирование;
		//     * тестирование новой версии программы на предмет нормальной
		//       работы с имеющимися данными (в том числе и с предыдущими
		//       версиями журналов/снапшотов);
		//     * начальное развёртывание новой версии сервера.
		//
		// Здесь не надо вводить дополнительный параметр конфигурации, достаточно
		// задания настроек для соединения с feeder'ом другого инстанса. Это уже
		// однозначно показывает, что мы являемся полной копией и не можем сами
		// становится лидером ни одного шарда
		//
		// FIXME: по хорошему надо бы реализовать перенаправление команд, которые
		//        могут быть выполнены только на мастере на того, с кого мы сливаем
		//        данные. Только у нас в cfg.wal_feeder_addr задан порт feeder'а
		//        а не первичный адрес, на который можно отправлять iproto-запросы
		//        и как вычислить первичный порт не понятно. Может добавить в
		//        конфигурацию что-то вроде cfg.proxy_addr, на который будут
		//        отправляться все запросы, которые должны выполняться на
		//        мастере если не определён соответствующий прокси в таблице
		//        маршрутизации шардов?
		//
		else if (peer_addr ("[[cfg.wal_feeder_addr]]", PORT_FEEDER))
		{
			const struct sockaddr_in* wal_feeder = peer_addr ("[[cfg.wal_feeder_addr]]", PORT_FEEDER);

			//
			// Захватываем каталоги снапшотов и журналов для записи
			//
			if (!rcvr_dirs_lock (RCVR_LOCK_ALL))
				exit (-1);

			//
			// Запускаем локальный журнал для записи
			//
			rcvr_run_wlog (state);

			//
			// В зависимости от протокола
			//
			switch (cfg.wal_feeder_ver)
			{
				//
				// Третья версия протокола (только для 14-ой версии octopus)
				//
				case 3:
					//
					// Если на данном инстансе ещё нет ни одного шарда, то
					// запрашиваем загрузку с заданного инстанса начиная с
					// самого свежего снапшота
					//
					if (rcvr_wlog_state_scount (state) == 0)
						g_hot_standby_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:SHARD_ID_UNDEFINED ssn:0 peer:wal_feeder ver:cfg.wal_feeder_ver];
					//
					// Если локально загрузился хотя бы один шард, то
					// запрашиваем загрузку журнала начиная с заданных состояний
					// всех загруженных шардов
					//
					else
						g_hot_standby_reader = [[XLogReaderRemote alloc] init_wlog_with_scns:state->scns peer:wal_feeder ver:cfg.wal_feeder_ver];
					break;

				//
				// Вторая версии протокола (только для 12-ой версии octopus)
				//
				case 2:
					//
					// Если на данном инстансе ещё нет ни одного шарда, то
					// запрашиваем загрузку с заданного инстанса начиная с
					// самого свежего снапшота
					//
					// Поскольку в дальнейшем мы сможем выполнять дозагрузку
					// данных только для нулевого шарда, то не смущаем админов
					// и сразу грузим данные только для него
					//
					if (rcvr_wlog_state_scount (state) == 0)
						g_hot_standby_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:0 ssn:0 peer:wal_feeder ver:2];
					//
					// Иначе мы грузим данные только для нулевого шарда. Мы не
					// можем поступить по другому, так как данные снапшота мы
					// пишем в журнал для последующей локальной загрузки без
					// сброса снапшота, кроме того мы не можем произвольно
					// назначать @a lsn нашего журнала при загрузке снапшота
					// с другого инстанса, который мог уже далеко уйти вперёд
					// по значению @a lsn. А поскольку у нас нет возможности
					// для 12-ой версии запросить загрузку журнала для всех
					// шардов по их @a scn, то приходится грузить только нулевой
					// шард
					//
					// На самом деле это не является жёстким ограничением,
					// поскольку сейчас в продакшене только нулевой шард и
					// используется из-за проблем с реализацией мультишардинга
					// в 12-ой версии
					//
					else
						g_hot_standby_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:state->scns[0] shard:0 peer:wal_feeder ver:2];
					break;

				//
				// Другие версии протокола не поддерживаются
				//
				default:
					panic ("%s: unsupported version of feeder handshake:%"PRIi32, __func__, cfg.wal_feeder_ver);
					break;
			}

			//
			// Создаём объект, который будет распределять получаемые данные по
			// шардам. Он работает универсально вне зависимости от того с какой
			// версии и для каких шардов качаем данные
			//
			g_hot_standby_recovr = [[Recovery alloc] init];

			//
			// Запускаем наблюдение за данными с другого инстанса. Одновременно
			// будут подгружены те данные с другого инстанса, которые в нём
			// появились после заданного состояния шардов
			//
			// В режиме hot_standby нам будут присылаться управляющие записи
			// wlog_cut|TAG_SYS, так что можно на них ориентироваться, чтобы
			// сообщить шардам, что они могут начинать нормальную работу и не
			// генерировать их самим. Это реализуется в Recovery::recover_row:source:
			//
			// FIXME: а что будет, если данные другого инстанса не совместимы с
			//        нашими локальными? Могут же найтись админы-извращенцы. По
			//        идее в этом случае все наши шарды постепенно перейдут в
			//        невалидное состояние, а новые шарды (которых у нас не было)
			//        будут копией шардов с заданного инстанса. Но вообще это жопа,
			//        восстановиться после такого будет очень трудно, только полным
			//        сносом всех данных, хотя с другой стороны, мы лишь полная
			//        копия, поэтому в повторной перезагрузке данных нет ничего
			//        криминального, кроме времени мы ничего не потеряем
			//
			fiber_create ("rcvr/hot_standby", rcvr_hot_standby, g_hot_standby_reader,
						  g_hot_standby_recovr, (ev_tstamp)0);
		}
		//
		// Иначе запускаемся для работы в нормальном режиме
		//
		else
		{
			//
			// Захватываем каталоги для записи
			//
			if (!rcvr_dirs_lock (RCVR_LOCK_ALL))
				exit (-1);

			//
			// Запускаем локальный журнал для записи
			//
			rcvr_run_wlog (state);

			//
			// Запускаем нить автоматической поддержки активности шардов
			//
			fiber_create ("rcvr/nop_hb", rcvr_nop_hb_writer);
		}

		//
		// Запускаем шарды, дальнейшую инициализацию в данном режиме каждый из
		// них должен выполнить самостоятельно
		//
		// Шарды должны запуститься и настроить себя на работу в зависимости от
		// режима
		//
		// FIXME: здесь фолловеры начнут стучаться к лидерам, а лидеры начнут
		//        финализацию внутреннего состояния. Наш же код пойдёт дальше
		//        и поднимет сервисы фидеров, которые позволят начать грузить
		//        данные фолловерам. То есть реализации объектов состояния
		//        шардов обязаны во время финализации периодически отдавать
		//        управление иначе сервисы фидеров долго не смогут подняться
		//        и начать принимать запросы от фолловеров. С другой стороны,
		//        если лидеры будут финализировать своё состояние в синхронном
		//        режиме, то и фолловеры стучаться не начнут пока все лидеры
		//        не отработают и не перейдут в режим обслуживания запросов.
		//        Однако поскольку у нас на инстансах могут быть шарды разных
		//        размеров, требующих разное время для финализации, то лучше
		//        если финализация будет выполнена в конкурентном ключе, с
		//        периодической отдачей управления, чтобы маленькие шарды
		//        как можно быстрее выходили на нормальный режим работы и не
		//        зависили от финализации больших шардов
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (g_shards[i].shard)
				[g_shards[i].shard run];
		}

		//
		// Инициализируем первичный сервис для работы протокола @a iproto, он
		// должен работать обязательно
		//
		say_info ("initialize primary service");
		iproto_service (&g_rcvr_primary, cfg.primary_addr);
		g_rcvr_primary.options = SERVICE_SHARDED;
		//
		// Запускаем заданное количество нитей для обработки входящих запросов
		// на первичном адресе. Никаких различий для разных режимов запуска
		// сервера не делаем, так как он может переходить из одного режима в
		// другой в процессе работы
		//
		{
			int wcount = MAX (1, cfg.wal_writer_inbox_size);

			say_info ("%s: (%i primary workers configured)", __func__, wcount);
			for (int i = 0; i < wcount; ++i)
				fiber_create ("iproto[primary]/worker", iproto_worker, &g_rcvr_primary);
		}

		//
		// Если задан, то запускаем дополнительный сервис
		//
		// Здесь запускаем только одну нить, так как вторичный адрес предназначен
		// для обслуживания только запросов на отдачу данных и нить нужна только
		// для обработки особо сложных запросов или запросов с вызовом LUA-процедур
		//
		if ((cfg.secondary_addr != NULL) && (strcmp (cfg.secondary_addr, cfg.primary_addr) != 0))
		{
			say_info ("initialize secondary service");
			iproto_service (&g_rcvr_secondary, cfg.secondary_addr);
			g_rcvr_secondary.options = SERVICE_SHARDED;

			fiber_create ("iproto[secondary]/worker", iproto_worker, &g_rcvr_secondary);
		}

		//
		// Регистрируем собственные обработчики и запускаем служебные нити и
		// акцепторы
		//
		rcvr_services (&g_rcvr_primary);

		title (NULL);
	}

	//
	// Инициализация закончена, разблокируем
	//
	wunlock (&g_run_lock);

	//
	// Запускаем пользовательскую функцию, которая должна отработать после
	// полного запуска данной подсистемы. Она должна выполнить настройку
	// сервисов обслуживания входящих соединений
	//
	// Мы не можем сделать это сами, так как не знаем что за сервисы будут
	// регистрироваться и где
	//
	// Здесь модули могут проверить, поднялись или нет нужные для их работы
	// шарды и если нет, то поднять их и настроить, если очень надо
	//
	finalize (&g_rcvr_primary, g_rcvr_secondary.name ? &g_rcvr_secondary : NULL, data);

	//
	// В режиме мультишардинга, если до этого на инстансе не было локальных
	// данных, мы здесь запустимся без шардов вообще. В этом случае данный
	// инстанс будет ждать прихода UDP-сообщений от лидеров шардов на других
	// инстансах, чтобы загрузить те шарды, для которых он является фолловером
	// либо команд от администратора по созданию новых шардов
	//
}

void
rcvr_run (void (*_finalize)(struct iproto_service*, struct iproto_service*, void*), void* _data)
{
	//
	// Инициализация и проверка конфигурации cfg.peers и cfg.hostname
	//
	if (cfg_hostname_id () == 0)
		panic ("%s: can't initialize peer configuration, exit", __func__);

	//
	// Остальную инициализацию делаем в отдельной нити, а эту отпускаем,
	// чтобы она перешла в режим цикла обрабоки событий
	//
	fiber_create ("rcvr_run_final", rcvr_run_final, _finalize, _data);
}

@implementation Recovery
-(Recovery*)
init
{
	[super init];

	m_slocker = [[ShardLocker alloc] init_with_sid:SHARD_ID_UNDEFINED];
	m_ssn_last = 0;

	return self;
}

-(id)
free
{
	[m_slocker release];

	return [super free];
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<XLogReaderState>)_source;
{
	assert_row (_row);

	//
	// Контроль целостности снапшота. Поскольку Recovery всегда грузит данные
	// полностью без фильтрации, то такой контроль возможен
	//
	if ((_row->tag&TAG_TYPE_MASK) == TAG_SNAP)
	{
		if ((m_ssn_last + 1) != _row->ssn)
		{
			say_error ("%s: snapshot unrecoverable error found: row ssn == %"PRIu64" but "
					   "must be %"PRIu64, __func__, _row->ssn, m_ssn_last + 1);

			return NULL;
		}

		m_ssn_last = _row->ssn;
	}

	//
	// Обработка не привязанных к шардам записей
	//
	 if (_row->shard_id == SHARD_ID_UNDEFINED)
	{
		switch (_row->tag)
		{
			//
			// Начальная запись снапшота
			//
			case snap_initial|TAG_SNAP:
				//
				// Вся конвертация файлов предыдущих версий должна выполняться в
				// log_io_xlog и здесь мы должны получать только корректные данные
				//
				assert ((_row->scn == 0) && (_row->ssn == 1));
				assert ((_row->len == sizeof (u8)) && (*(u8*)_row->data == 1));

				m_ssn_last = _row->ssn;
				break;

			//
			// Финальная запись снапшота
			//
			case snap_final|TAG_SNAP:
				//
				// Вся конвертация файлов предыдущих версий должна выполняться в
				// log_io_xlog и здесь мы должны получать только корректные данные
				//
				assert (_row->scn == 0);
				assert ((_row->len == sizeof (NO_DATA)) && (*(const u16*)_row->data) == NO_DATA);

				//
				// Рассылаем данный тэг по всем шардам, которые на данный момент
				// существуют. Они обязаны его обработать
				//
				for (u16 i = 0; i < MAX_SHARDS; ++i)
				{
					if (rcvr_shard (i) && ![m_slocker recover_row:_row source:_source shard:i])
						panic ("%s: shard:%"PRIu16"can't handle snap_final row", __func__, i);
				}

				break;

			//
			// Если завершена загрузка журнала с другого инстанса или локального
			// журнала
			//
			case wlog_cut|TAG_SYS:
				//
				// Если мы находимся в режиме local/remote hot standby, то рассылаем
				// сообщение о завершении загрузки журнала всем созданным шардам
				//
				// В нормальном режиме команду о завершении загрузки журналов будут
				// генерировать для себя сами шарды тогда, когда сами сочтут нужным
				//
				if (rcvr_mode () != RCVR_MODE_NORMAL)
				{
					for (u16 i = 0; i < MAX_SHARDS; ++i)
					{
						if (rcvr_shard (i) && ![m_slocker recover_row:_row source:_source shard:i])
							panic ("%s: can't send wlog_cut|TAG_SYS to shard:%"PRIu16, __func__, i);
					}
				}
				break;

			default:
				say_error ("%s: unknown tag:%s", __func__, xlog_tag_to_a (_row->tag, NULL));
				return NULL;
		}

		//
		// Не привязанные к шардам записи обработаны
		//
		return _row;
	}

	//
	// Если необходимо, то транслируем идентификатор шарда из исходного в заданный
	//
	struct row_v14* row = (void*)_row;
	if (rcvr_shard_to (_row->shard_id) != _row->shard_id)
	{
		row = row_dup (row, fiber->pool);
		row->shard_id = rcvr_shard_to (_row->shard_id);
	}

	//
	// Шард, к которому будет применяться запись
	//
	id<Shard> shard = rcvr_shard (row->shard_id);

	//
	// Команда создания шарда в снапшоте или журнале
	//
	if ((row->tag == (shard_create|TAG_SNAP)) || (row->tag == (shard_create|TAG_WLOG)))
	{
		//
		// Шарда здесь быть не может
		//
		if (shard)
		{
			say_error ("%s: got row:%"PRIu64" with tag:%s but shard:%"PRIu16" allready exists",
					   __func__, row->lsn, xlog_tag_to_a (row->tag, NULL), row->shard_id);

			return NULL;
		}

		//
		// Проверяем конфигурацию шарда из записи
		//
		struct ShardOp* sop = sop_validate (row->len, row->data);
		if (!sop || (sop->peers_crc != 0))
		{
			say_error ("%s: row:%"PRIu64" with tag %s has invalid sop, row->data = [%s]",
					   __func__, row->lsn, xlog_tag_to_a (row->tag, NULL),
					   buf_to_hex (row->len, row->data, NULL));

			return NULL;
		}

		//
		// Создаём "болванку" шарда с заданным идентификатором. Она будет
		// настроена при обработке записи shard_create, переданной шарду
		//
		shard = _rcvr_shard_create (row->shard_id, sop->type);
	}

	//
	// Обнаружен "хвост" от несуществующих на инстансе шардов. Несмотря на все
	// предосторожности такое всё же возможно, если в снапшоте сохранился шард,
	// по которому давно не было активности и поэтому загрузка журнала после
	// загрузки снапшота началась с файла, в котором есть записи от позднее
	// удалённых шардов. Ничего страшного, такие записи просто пропускаем
	//
	if (!shard)
	{
		say_warn ("%s: found tail row for shard:%"PRIu16" with lsn:%"PRIu64", "
				  "scn:%"PRIu64", ssn:%"PRIu64", tag = %s", __func__, row->shard_id,
				  row->lsn, row->scn, row->ssn, xlog_tag_to_a (row->tag, NULL));
		return row;
	}

	//
	// Передаём шарду запись для обработки через синхронизатор. Нам это нужно,
	// чтобы синхронизировать передачу шарду служебных записей в случае, если
	// он реализует параллельную обработку записей
	//
	return [m_slocker recover_row:row source:_source];
}
@end

/**
 * @brief Настройка таблицы маршрутизации шардов по конфигурационному
 *        файлу
 *
 * Влияет только на признак возможности создания шарда с помощью iproto-команды
 * MSG_SHARD_CREATE. На ранее созданные шарды, загрузку шардов из снапшота или
 * журнала и на управление созданными шардами не влияет.
 */
static void
rcvr_shards_route_init (struct octopus_cfg* _cfg)
{
	for (struct octopus_cfg_shards_create** p = _cfg->shards_create; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		g_shards[(*p)->sid].disabled = ((*p)->enabled <= 0);
	}
}

/**
 * @brief Инициализация таблицы трансляции идентификаторов шардов
 */
static void
rcvr_shards_translate_init (struct octopus_cfg* _cfg)
{
	//
	// Сбрасываем таблицы трансляции в начальное состояние
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		g_shards_translate_to[i]   = i;
		g_shards_translate_from[i] = i;
	}

	//
	// Инициализируем таблицы трансляции по конфигурации
	//
	for (struct octopus_cfg_shards_translate** p = _cfg->shards_translate; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		g_shards_translate_to  [(*p)->from] = (*p)->to;
		g_shards_translate_from[(*p)->to  ] = (*p)->from;
	}
}

/**
 * @brief Инициализация модуля Recovery
 */
static void
rcvr_init (void)
{
	//
	// Инициализируем глобальные переменные
	//
	mbox_init (&g_notify_mbox);
	ev_init (&g_snapshot_timer, (void*)rcvr_pending_snapshot_run);

	//
	// Инициализация таблицы шардов
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		//
		// Инициализируем таблицу шардов
		//
		struct Route* route = &g_shards[i];
		route->shard = nil;
		RWLOCK_INIT (&route->lock);
		route->proxy = NULL;
		route->proxy_alive = 0;
	}

	//
	// Инициализация и загрузка таблицы шардов
	//
	rcvr_shards_route_init (&cfg);

	//
	// Инициализация и загрузка таблицы трансляции идентификаторов шардов
	//
	rcvr_shards_translate_init (&cfg);
}

/**
 * @brief Проверка новой конфигурации
 */
static int
rcvr_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	//
	// Проверяем наличие первичного адреса @a iproto, без него работать невозможно
	//
	{
		struct sockaddr_in paddr = {0};
		if (atosin (_new->primary_addr, &paddr) < 0)
		{
			say_error ("%s: you must define primary_addr or primary_port", __func__);
			++errors;
		}
	}

	//
	// Параметры конфигурации local_hot_standby и wal_feeder_addr не совместимы
	// друг с другом
	//
	if (_new->local_hot_standby && _new->wal_feeder_addr && (*_new->wal_feeder_addr != '\0'))
	{
		say_error ("%s: local_hot_standby and wal_feeder_addr can't be set at"
				   " the same time", __func__);
		++errors;
	}

	//
	// Если задан wal_feeder_addr, то проверяем его корректность
	//
	if (_new->wal_feeder_addr)
	{
		struct sockaddr_in faddr = {0};
		if (atosin (_new->wal_feeder_addr, &faddr) < 0)
		{
			say_error ("%s: incorrect wal_feeder_addr '%s'", __func__, _new->wal_feeder_addr);
			++errors;
		}
	}

	//
	// Проверяем версию протокола, который будет использоваться для загрузки
	// данных с другого инстанса
	//
	switch (_new->wal_feeder_ver)
	{
		case 3:
		case 2:
			break;

		default:
			say_error ("%s: unsupported version of feeder handshake:%"PRIi32,
					   __func__, _new->wal_feeder_ver);
			++errors;
			break;
	}

	//
	// Период пересканирования локального журнала не должен быть меньше 0.1
	// секунды
	//
	if (_new->wal_dir_rescan_delay < 0.1)
	{
		say_error ("%s: wal_dir_rescan_delay must be greater than 0.1 second", __func__);
		++errors;
	}

	//
	// Базовое время ожидания данных от лидера в RAFT режиме должно быть
	// больше либо равно нулю
	//
	if (_new->nop_hb_treshold < 0.0)
	{
		say_error ("%s: nop_hb_treshold must be greater or equal to zero seconds", __func__);
		++errors;
	}

	//
	// Период сброса NOP-команд в журнал для шардов должен быть определён
	// обязательно
	//
	if (_new->nop_hb_delay < 0.5)
	{
		say_error ("%s: nop_hb_delay must be greater than 0.5 second", __func__);
		++errors;
	}

	//
	// Задержка отправки подтверждающего NOP должна быть определена обязательно
	//
	if (_new->nop_submit_delay < 0.1)
	{
		say_error ("%s: nop_submit_delay must be greater than 0.1 second", __func__);
		++errors;
	}
	//
	// Задержка отправки подтверждающего NOP должна быть меньше четверти
	// cfg.nop_hb_delay
	//
	if (_new->nop_hb_delay/4 < _new->nop_submit_delay)
	{
		say_error ("%s: nop_submit_delay must be less than nop_hb_delay/4", __func__);
		++errors;
	}

	//
	// Добавляем проверку соответствия некоторых доп.данных для корректной
	// работы Raft
	//
	// Нужно, чтобы размер лога был либо не ограничен, либо больше количества
	// запросов, которые одновременно могут обрабатываться и записи которых
	// могут находиться в логе
	//
	if ((_new->log_size_limit > 0) && (MAX (10, _new->wal_writer_inbox_size + 10) > _new->log_size_limit))
	{
		say_error ("%s: MAX(10, wal_writer_inbox_size + 10) must be less than "
				   "log_size_limit", __func__);
		++errors;
	}

	//
	// Предупреждаем об отключении сброса накопленных контрольных сумм в журнал
	//
	if ((_new->run_crc_delay <= 0) || (_new->run_crc_count <= 0))
		say_warn ("%s: run_crc is disabled! Check what do you mean. Use ignore_run_crc "
				  "if you don't want to check run_crc on this instance", __func__);

	//
	// Проверяем hostname
	//
	if (!_new->hostname || (*_new->hostname == '\0') || (strlen (_new->hostname) >= UINT8_MAX))
	{
		say_error ("%s: hostname must be defined and be less than %d chars long",
				   __func__, UINT8_MAX);
		++errors;
	}

	//
	// Проверяем, что hostname присутствует в peer
	//
	if (!cfg_peer_by_name_of_cfg (_new, cfg.hostname))
	{
		say_error ("%s: hostname must also be defined in peer", __func__);
		++errors;
	}

	//
	// Проверяем корректность задания параметра peer с точки зрения количества,
	// длин и уникальности имён
	//
	{
		int peers_count = 0;
		for (struct octopus_cfg_peer** p = _new->peer; p && *p; ++p)
		{
			if (!CNF_STRUCT_DEFINED (*p))
				continue;

			//
			// Если имя не задано или его длина больше 254, то это ошибка
			//
			if (!(*p)->name || (*(*p)->name == '\0') || (strlen ((*p)->name) >= UINT8_MAX))
			{
				say_error ("%s: '%s' must be defined and be less than %d chars long",
						   __func__, ((*p)->name ? (*p)->name : "NULL"), UINT8_MAX);
				++errors;
			}
			else
			{
				//
				// Проверяем имя на дубликаты. Проверка более жёсткая чем реально
				// необходимая для того, чтобы исключить ошибки с путаницей заглавных
				// и прописных букв
				//
				for (struct octopus_cfg_peer** pp = (p + 1); pp && *pp; ++pp)
				{
					if (!CNF_STRUCT_DEFINED (*pp))
						continue;

					if ((*pp)->name && (strcasecmp ((*p)->name, (*pp)->name) == 0))
					{
						say_error ("%s: '%s' has a duplicate in peer", __func__, (*p)->name);
						++errors;
					}
				}

				//
				// Проверяем, что мы можем нормально преобразовать имя в адрес
				// для обоих типов портов
				//
				if (!peer_addr_of_cfg (_new, (*p)->name, PORT_PRIMARY))
				{
					say_error ("%s: can't translate '%s' into PRIMARY address", __func__, (*p)->name);
					++errors;
				}
				if (!peer_addr_of_cfg (_new, (*p)->name, PORT_FEEDER))
				{
					say_error ("%s: can't translate '%s' into FEEDER address", __func__, (*p)->name);
					++errors;
				}
			}

			//
			// Общее число инстансов в кластере
			//
			++peers_count;
		}

		//
		// Параметр peer должен быть определён
		//
		if (peers_count == 0)
		{
			say_error ("%s: peer must be defined and can't be empty", __func__);
			++errors;
		}

		//
		// Общее число инстансов в кластере не может быть больше 255
		//
		if (peers_count > UINT8_MAX)
		{
			say_error ("%s: peer must be less or equal than %d peers long",
					   __func__, UINT8_MAX);
			++errors;
		}
	}

	//
	// Проверяем, что для всех работающих шардов указанные в их конфигурации
	// инстансы присутствуют и в новой конфигурации
	//
	// При запуске octopus с ключем --check-config данная проверка будет
	// пропущена, так как в этом случае шарды не грузятся
	//
	// FIXME: чтобы была возможность предварительно проверить новую конфигурацию
	//        при загруженных шардах нужно это делать через сигнал и как-то
	//        проверять результат. Загрузить невалидную конфигурацию в рабочий
	//        инстанс не получится из-за предварительной её проверки. Однако
	//        можно нарушить работу кластера загрузив разные конфигурации в
	//        разные инстансы (с отличающимися списками peer)
	//
	for (u16 sid = 0; sid < MAX_SHARDS; ++sid)
	{
		id<Shard> shard = rcvr_shard (sid);
		if (shard)
		{
			//
			// Для всех инстансов из конфигурации шарда
			//
			for (int i = 0; i < [shard peers_count]; ++i)
			{
				//
				// peer_name теоретически может быть NULL, если конфигурация
				// шарда изначально не соответствовала конфигурации инстанса
				// после запуска программы. Такую ситуацию игнорируем, чтобы
				// такие шарды не блокировали перезагрузку конфигурации
				//
				const char* peer_name = cfg_peer_name ([shard peer:i]);
				if (peer_name)
				{
					//
					// Проверяем что в новой конфигурации присутствует необходимое
					// имя из предыдущей конфигурации
					//
					if (!cfg_peer_by_name_of_cfg (_new, peer_name))
					{
						say_error ("%s: peer '%s' was not found in the new configuration"
								   " but exists in the shard %"PRIu16" configuration",
								   __func__, peer_name, sid);
						++errors;
					}
				}
			}
		}
	}

	//
	// Проверяем корректность таблицы блокировки команды создания шарда
	//
	for (struct octopus_cfg_shards_create** p = _new->shards_create; p && *p; ++p)
	{
		if (CNF_STRUCT_DEFINED (*p) && (((*p)->sid < 0) || ((*p)->sid >= MAX_SHARDS)))
		{
			say_error ("%s: shards_creation sid:%i, it is out of range [0, %"PRIu16"]",
					   __func__, (*p)->sid, MAX_SHARDS - 1);
			++errors;
		}
	}

	//
	// Проверяем корректность таблицы трансляции шардов
	//
	for (struct octopus_cfg_shards_translate** p = _new->shards_translate; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		i32 sid_from = (*p)->from;
		i32 sid_to   = (*p)->to;

		if ((sid_from < 0) || (sid_from >= MAX_SHARDS))
		{
			say_error ("%s: shards_translate from:%i, it is out of range [0, %i]",
					   __func__, sid_from, MAX_SHARDS - 1);
			++errors;
			continue;
		}

		if ((sid_to < 0) || (sid_to >= MAX_SHARDS))
		{
			say_error ("%s: shards_translate to:%i, it is out of range [0, %i]",
					   __func__, sid_from, MAX_SHARDS - 1);
			++errors;
			continue;
		}

		//
		// Проверяем, что нет повторных вхождений идентификаторов шардов
		//
		for (struct octopus_cfg_shards_translate** pp = p + 1; pp && *pp; ++pp)
		{
			if (!CNF_STRUCT_DEFINED (*pp))
				continue;

			if (sid_from == (*pp)->from)
			{
				say_error ("%s: shards_translate from shard:%i is duplicated", __func__, sid_from);
				++errors;
				break;
			}

			if (sid_to == (*pp)->to)
			{
				say_error ("%s: shards_translate to shard:%i is duplicated", __func__, sid_to);
				++errors;
				break;
			}
		}
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Перезагрузка конфигурации
 *
 * При вызове данной функции в качестве глобальной конфигурации уже установлена
 * новая конфигурация, однако идентификаторы пиров пока ещё соответствуют старой
 * конфигурации и она ещё не удалена, так что указатели на имена в старой
 * конфигурации ещё актуальны и их можно использовать.
 *
 * @see octopus.m:reload_cfg
 */
static void
rcvr_config_reload (struct octopus_cfg* _old, struct octopus_cfg* _new)
{
	//
	// Создаём таблицу трансляции старых идентификаторов в имена и заполняем
	// её. Поскольку таблица трансляции имён в идентификаторы ещё не сброшена,
	// то она соответствует старой (!) конфигурации. При этом, поскольку старая
	// конфигурация ещё не удалена из памяти, то указатели на сами имена валидны
	//
	// Используем простой массив, так как в качестве идентификаторов используются
	// u8. Проходим по всем возможным идентификаторам и заполняем массив указателями
	// на соответствующие им имена из старой конфигурации. Резервируем место даже
	// под 0-й идентификатор, хоть он и невалидный, чтобы не возиться с вычитанием
	// единицы из значения идентификатора при обращении к массиву
	//
	const char* peers[UINT8_MAX + 1] = {NULL};
	for (int id = 0; id <= UINT8_MAX; ++id)
		peers[id] = cfg_peer_name ((u8)id);

	//
	// Сбрасываем внутреннюю таблицу трансляции имён в идентификаторы. После
	// этого любой вызов соответствующих функций создаст новую таблицу в
	// соответствии с новой (!) конфигурацией
	//
	// Это нужно делать в любом случае, даже если список peer'ов не менялся,
	// так как внутренний список идентификаторов использует указатели на имена
	// в текущей конфигурации и если этого не сделать, то указатели будут вести
	// в никуда
	//
	cfg_peers_reset ();

	//
	// Обновляем идентификаторы инстансов в шардах. Здесь первый вызов функции
	// cfg_peer_id приведёт к созданию новой таблицы трансляции имён в
	// соответствии с новой конфигурацией, однако массив peers всё ещё будет
	// содержать трансляцию идентификаторов в имена для старой конфигурации.
	// Учитываем, что метод peer шарда в данном случае возвращает старый
	// идентификатор инстанса, который транслируем в новый идентификатор
	// через получение значения старого имени по массиву peers
	//
	// Обновление необходимо, так как могли быть добавлены новые имена или
	// удалены старые (не используемые) и идентификаторы изменились
	//
	// FIXME: к сожалению у нас сейчас нет доступа к именам инстансов из
	//        конфигурации шардов, так что восстановить его работоспособность
	//        просто добавив отсутствующее при загрузке в конфигурации имя
	//        не получится, так как 0 всегда транслируется в 0 и конфигурация
	//        шарда останется невалидной
	//
	for (u16 sid = 0; sid < MAX_SHARDS; ++sid)
	{
		id<Shard> shard = rcvr_shard (sid);
		if (shard)
		{
			for (int i = 0; i < [shard peers_count]; ++i)
				[shard peer_swap:i peer:cfg_peer_id (peers[[shard peer:i]])];
		}
	}

	//
	// Загрузка таблицы блокировки команды создания шарда
	//
	rcvr_shards_route_init (_new);

	//
	// Инициализация и загрузка таблицы трансляции идентификаторов шардов
	//
	rcvr_shards_translate_init (_new);

	//
	// Реакция на смену параметра для режима remote hot standby
	//
	{
		//
		// Буфера для хранения адресов
		//
		struct sockaddr_in buf1;
		struct sockaddr_in buf2;

		//
		// Получаем старый адрес
		//
		const struct sockaddr_in* old_wfa = wal_feeder_addr (_old, &buf1);
		//
		// ... и новый адрес
		//
		const struct sockaddr_in* new_wfa = wal_feeder_addr (_new, &buf2);

		//
		// Если произошла смена значения параметра wal_feeder_addr, то
		// пересоединяемся. Если оба адреса NULL, то адрес не изменился
		// и сравнение не выполняем
		//
		if ((!old_wfa && new_wfa) || (old_wfa && !new_wfa) || (old_wfa && new_wfa && (memcmp (old_wfa, new_wfa, sizeof (struct sockaddr_in)) != 0)))
		{
			//
			// Текущее состояние журнала чтения данных для того, чтобы
			// корректно запросить данные с нового ведущего инстанса
			//
			// Журнал здесь уже запущен, так как при загрузке данных с
			// другого инстанса мы их пишем локально
			//
			struct wlog_state state;

			//
			// Если ранее мы качали данные с другого инстанса, то останавливаем
			// загрузку
			//
			if (old_wfa)
			{
				//
				// Проверяем наличие режима remote hot standby
				//
				assert (g_hot_standby_reader && ([g_hot_standby_reader source] == SHARD_ROW_REMOTE));
				assert (g_hot_standby_recovr);
				assert (g_hot_standby);

				//
				// Останавливаем нить, которая выполняет загрузку данных
				//
				resume (g_hot_standby, NULL);
				assert (!g_hot_standby);

				//
				// Сохраняем текущее состояние журнала чтения данных
				//
				rcvr_wlog_state_init (g_hot_standby_reader, &state);

				//
				// Удаляем загрузчик
				//
				[g_hot_standby_reader release];
				g_hot_standby_reader = nil;

				//
				// Удаляем обработчик загружаемых записей, если его не надо будет
				// потом создавать заново
				//
				if (!new_wfa)
				{
					[g_hot_standby_recovr release];
					g_hot_standby_recovr = nil;
				}
			}

			//
			// Если надо будет качать данные с нового инстанса
			//
			if (new_wfa)
			{
				assert (!g_hot_standby_reader);

				//
				// В зависимости от протокола
				//
				switch (_new->wal_feeder_ver)
				{
					//
					// Третья версия протокола (только для 14-ой версии octopus)
					//
					case 3:
						//
						// Если на данном инстансе ещё нет ни одного шарда, то
						// запрашиваем загрузку с заданного инстанса начиная с
						// самого свежего снапшота
						//
						if (rcvr_wlog_state_scount (&state) == 0)
							g_hot_standby_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:SHARD_ID_UNDEFINED ssn:0 peer:new_wfa ver:_new->wal_feeder_ver];
						//
						// Если локально загрузился хотя бы один шард, то
						// запрашиваем загрузку журнала начиная с заданных
						// состояний всех загруженных шардов
						//
						else
							g_hot_standby_reader = [[XLogReaderRemote alloc] init_wlog_with_scns:state.scns peer:new_wfa ver:_new->wal_feeder_ver];
						break;

					//
					// Вторая версии протокола (только для 12-ой версии octopus)
					//
					case 2:
						//
						// Если на данном инстансе ещё нет ни одного шарда, то
						// запрашиваем загрузку с заданного инстанса начиная с
						// самого свежего снапшота
						//
						// Поскольку в дальнейшем мы сможем выполнять дозагрузку
						// данных только для нулевого шарда, то не смущаем админов
						// и сразу грузим данные только для него
						//
						if (rcvr_wlog_state_scount (&state) == 0)
							g_hot_standby_reader = [[XLogReaderRemote alloc] init_snap_with_lsn:0 shard:0 ssn:0 peer:new_wfa ver:2];
						//
						// Иначе мы грузим данные только для нулевого шарда. Мы не
						// можем поступить по другому, так как данные снапшота мы
						// пишем в журнал для последующей локальной загрузки без
						// сброса снапшота, кроме того мы не можем произвольно
						// назначать @a lsn нашего журнала при загрузке снапшота
						// с другого инстанса, который мог уже далеко уйти вперёд
						// по значению @a lsn. А поскольку у нас нет возможности
						// для 12-ой версии запросить загрузку журнала для всех
						// шардов по их @a scn, то приходится грузить только нулевой
						// шард
						//
						// На самом деле это не является жёстким ограничением,
						// поскольку сейчас в продакшене только нулевой шард и
						// используется из-за проблем с реализацией мультишардинга
						// в 12-ой версии
						//
						else
							g_hot_standby_reader = [[XLogReaderRemote alloc] init_wlog_with_scn:state.scns[0] shard:0 peer:new_wfa ver:2];
						break;

					//
					// Другие версии протокола не поддерживаются
					//
					default:
						panic ("%s: unsupported version of feeder handshake:%"PRIi32,
								__func__, _new->wal_feeder_ver);
						break;
				}

				//
				// Если необходимо, то создаём объект, который будет распределять
				// получаемые данные по шардам. Он работает универсально вне зависимости
				// от того с какой версии и для каких шардов качаем данные, поэтому
				// лишний раз его не удаляем
				//
				if (!g_hot_standby_recovr)
					g_hot_standby_recovr = [[Recovery alloc] init];

				//
				// Запускаем наблюдение за данными с другого инстанса. Одновременно
				// будут подгружены те данные с другого инстанса, которые в нём
				// появились после заданного состояния шардов
				//
				fiber_create ("rcvr/hot_standby", rcvr_hot_standby, g_hot_standby_reader,
							  g_hot_standby_recovr, (ev_tstamp)0);
			}
		}
	}

	//
	// В любом случае перезапускаем шарды, так как необходимо, чтобы они
	// перешли в режим лидера или фолловера на данном инстансе с учётом
	// нового режима работы и/или новых идентификаторов инстансов и их
	// новых адресов и портов
	//
	for (u16 sid = 0; sid < MAX_SHARDS; ++sid)
	{
		if (rcvr_shard (sid))
			[rcvr_shard (sid) run];
	}
}

//
// Определение модуля ради реализации реакции на изменение конфигурации
//
// Инициализация модуля spawner нужна для того, чтобы корректно был
// запущен журнал
//
static const char  g_module_name[] = "Recovery";
static const char* g_module_depend_on[] = {"onlineconf", "wlog", NULL};
static struct tnt_module g_module_rcvr =
{
	.name          = g_module_name,
	.depend_on     = g_module_depend_on,
	.init          = rcvr_init,
	.check_config  = rcvr_config_check,
	.reload_config = rcvr_config_reload,
};

register_module (g_module_rcvr)
register_source ()
