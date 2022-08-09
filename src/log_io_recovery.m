/**
 * @file
 * @brief Модуль управления работой шардов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/resource.h>

#include <stdint.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>
#include <sysexits.h>
#include <sched.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <tbuf.h>
#import <pickle.h>
#import <net_io.h>
#import <assoc.h>
#import <octopus.h>

#import <cfg/defs.h>

#import <log_io.h>
#import <log_io_wlog.h>
#import <log_io_reader.h>
#import <log_io_raft.h>

#import "log_io_recovery.h"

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
	 * @brief Глобальная блокировка для синхронизации параллельно
	 *        выполняющихся нитей обрабатывающих запросы к шарду
	 *
	 * Данная блокировка используется в iproto_worker для синхронизации
	 * обработчиков запросов в зависимости от флага IPROTO_WLOCK, задаваемый
	 * при регистрации обработчика запросов в struct iproto_service.
	 */
	rwlock lock;

	/**
	 * @brief Соединение с лидером шарда, если на данном инстансе данный
	 *        шард не распределён
	 *
	 * Данное поле определено только если не определено поле @a shard. Если
	 * поле @a shard определено, то он сам управляет соединением с лидером
	 * и выдаёт на него ссылку.
	 */
	struct iproto_egress* proxy;

	/**
	 * @brief Время прихода последнего UDP-сообщения от мастера
	 *
	 * Используется для контроля актуальности @a proxy.
	 */
	ev_tstamp proxy_alive;
};

/**
 * @brief Обработчик для загрузки локальных данных
 */
@interface Recovery : Unknown<RecoverRow>
	{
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
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row state:(int)_state;
	/** @}*/
@end

/**
 * @brief Глобальная таблица шардов
 *
 * Инициализируем нулями.
 */
static struct Route g_shards[MAX_SHARDS] = {};

/**
 * @brief Загрузчик данных в режиме слежения за журналом
 */
static id<XLogReader> g_hot_standby_reader = nil;

/**
 * @brief Обработчик для загрузчика данных в режиме слежения за
 *        журналом
 */
static RecoveryLocal* g_hot_standby_recovr = nil;

/**
 * @brief Журнал для сохранения записей
 *
 * Поскольку это интерфейсная часть процесса сохранения записей в журналах, а часть,
 * которая работает непосредственно с файлами журналов располагается в отдельном
 * процессе, то заботиться о корректном освобождении данной интерфейсной части не нужно.
 * Текущий файл журнала же будет корректно закрыт при завершении дочернего процесса
 * сохранения записей в журнале при закрытии основного.
 */
static id<WLog> g_wlog = nil;

/**
 * @brief Таймер для запуска сброса отложенного снапшота
 */
static ev_timer g_snapshot_timer;

/**
 * @brief Сброс снапшота уже запущен
 */
static bool g_snapshot_is_run = false;

/**
 * @brief @a lsn последнего сброшенного снапшота
 */
static i64 g_snapshot_lsn = 0;

/**
 * @brief Управление задачей рассылки UDP-уведомлений от лидеров шардов
 *        другим инстансам
 */
static struct mbox_void_ptr g_notify_mbox;

/**
 * @brief Управление задачей сброса контрольных сумм по снапшотам в
 *        журналы
 */
static struct mbox_void_ptr g_run_crc_mbox;

/**
 * @brief FIXME: Разобраться что это и зачем нужно
 */
i64 fold_scn = 0;

/**
 * @brief Вывести информацию о шарде в буфер
 */
static void
rcvr_route_info (u16 _sid, struct tbuf* _buf)
{
	const struct Route* _route = g_shards + _sid;

	tbuf_printf (_buf, "SHARD:%"PRIu16", STATE:", _sid);

	if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_VALID))
		tbuf_printf (_buf, "NORMAL WORKING");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_LOCAL_SNAP))
		tbuf_printf (_buf, "LOADING LOCAL SNAP");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_LOCAL_WLOG))
		tbuf_printf (_buf, "LOADING LOCAL WLOG");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_REMOTE_SNAP))
		tbuf_printf (_buf, "LOADING REMOTE SNAP");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_REMOTE_WLOG))
		tbuf_printf (_buf, "LOADING REMOTE WLOG");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_INVALID_RUN_CRC))
		tbuf_printf (_buf, "INVALID (RUN CRC)");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_INVALID_WLOG_MISMATCH))
		tbuf_printf (_buf, "INVALID (WLOG MISMATCH)");
	else if (_route->shard && ([[_route->shard executor] state] == SHARD_STATE_INVALID))
		tbuf_printf (_buf, "INVALID");
	else if (_route->shard)
		tbuf_printf (_buf, "UNKNOWN %"PRIi8, [[_route->shard executor] state]);
	else if (_route->proxy)
		tbuf_printf (_buf, "PROXY ALL REQUESTS TO '%s'", net_sin_name (&_route->proxy->ts.daddr));
	else
		tbuf_printf (_buf, "NO SHARD AVAILABLE");

	if (_route->shard)
	{
		tbuf_printf (_buf, ", ");

		[_route->shard info:_buf];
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
	// Если журнал не запущен, но запущен загрузчик записей из журнала,
	// то берём @a lsn у него, это нормальный режим работы, хотя и менее
	// частый, чем предыдущий, поэтому проверяем его следующим
	//
	if (g_hot_standby_reader)
		return [g_hot_standby_reader lsn:0];

	//
	// Если @a lsn определить невозможно, то ни одного шарда быть
	// не может, так как им просто неоткуда взяться
	//
#ifndef NDEBUG
	for (u16 i = 0; i < MAX_SHARDS; ++i)
		assert (g_shards[i].shard == nil);
#endif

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

	say_debug ("%s: lsn:%"PRIi64, __func__, _lsn);

	//
	// Формируем таблицу состояний шардов для сохранения в заголовке
	// снапшота. Изначально все значения равны 0
	//
	u64 scns[MAX_SHARDS] = {0};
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
			// нерабочем состоянии (должно гарантироваться вызывающим кодом)
			//
			assert ([[shard executor] state] == SHARD_STATE_VALID);

			//
			// Запоминаем текущий @a scn шарда
			//
			scns[i] = [shard scn];
		}
	}

	//
	// Открываем файл для сохранения снапшота с сохранением заголовка
	//
	XLog* snap = xdir_open_for_write (g_snap_dir, _lsn, scns);
	if (!snap)
	{
		say_syserror ("can't open snap file for writing");
		return -1;
	}

	//
	// Пока снапшот сохраняется его имя файла представляет собой <lsn>.snap.inprogress.
	// После сохранения снапшота файл будет переименован в <lsn>.snap. Учитываем это при
	// выводе сообщения в лог
	//
	{
		const char* snapname = xlog_filename (snap);
		char* snapsfx = strrchr (snapname, '.');
		say_info ("saving snapshot into %*.s'", (int)(snapsfx - snapname), snapname);
	}

	//
	// @a ssn записей в снапшоте
	//
	u64 snap_ssn = 0;

	//
	// Пишем начальную запись снапшота (версия 1 - без общего количества записей и
	// дополнительных флагов, как это было в версии 0). Так же поменялся тип тэга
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
	static const char end[] = "END";
	if (!xlog_append (snap, SHARD_ID_UNDEFINED, 0, ++snap_ssn, snap_final|TAG_SNAP, sizeof (end), end))
	{
		say_error ("unable write snapshot final row");
		return -1;
	}

	//
	// Пишем метку конца снапшота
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
	// Закрываем и удаляем дескриптор снапшота
	//
	xlog_free (snap);

	fiber_gc ();
	say_info ("done");
	return 0;
}

/**
 * @brief Начать новый файл журнала
 *
 * Не смотря на то, что wlog_cut|TAG_SYS является командой, теоретически возможна
 * ситуация, когда журнал даст на неё отказ - когда перед данной командой будут
 * записи, сохраняемые на диске и по ним придёт отказ в сохранении. В этом случае
 * команда так же попадёт под откат.
 *
 * @see _wlog_run в log_io_wlog.m
 */
static bool
rcvr_wlog_cut ()
{
	if (g_wlog)
	{
		struct wlog_pack pack;
		[g_wlog pack_prepare:&pack];
		[g_wlog pack_append:&pack row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool)];
		if ([g_wlog pack_submit:&pack] != 1)
		{
			say_error ("unable to cut wlog");
			return false;
		}

		return true;
	}

	return false;
}

/**
 * @brief Запуск сброса отложенного снапшота
 */
static void
rcvr_pending_snapshot_run (ev_timer* _w, int)
{
	//
	// Если снапшот уже сохраняется или с предыдущего снапшота не было сделано
	// ни одной записи в журнал или ещё не сброшен начальный снапшот, то откладываем
	// запуск сброса снапшота ещё на одну секунду
	//
	// Фактически мы здесь ждём пока завершится сохранение предыдущего снапшота
	// и сменится @a lsn для записи нового, чтобы не получилось конфликта по именам
	// файлов снапшотов
	//
	if (g_snapshot_is_run || (rcvr_lsn () == g_snapshot_lsn) || (rcvr_lsn () == 0))
	{
		ev_timer_set (_w, 1.0, 0.0);
		ev_timer_start (_w);
		return;
	}

	//
	// Запускаем создание снапшота в отдельной нити, так как он "подвесит"
	// запустившую его нить, а нам здесь нужно, чтобы сновной цикл обработки
	// событий, который запустил данную функцию как можно быстрее продолжил
	// дальнейшую работу
	//
	fiber_create ("pending snapshot run", rcvr_snapshot_run);
}

void
rcvr_snapshot_request ()
{
	//
	// Задержка срабатывания снапшота в секундах
	//
	static ev_tstamp delay = 0.0;
	if (delay == 0.0)
		delay = getenv ("OCTOPUS_TEST") ? 0.1 : 15.0;

	ev_timer_stop (&g_snapshot_timer);
	ev_timer_set (&g_snapshot_timer, delay, 0.0);
	ev_timer_start (&g_snapshot_timer);
}

void
rcvr_snapshot_run ()
{
	pid_t p;
	int status;
	u64 lsn;

	assert (fiber != sched);
	assert (rcvr_lsn () > 0);

	//
	// Если журнал не запущен, то инстанс не может сбрасывать снапшоты
	//
	// Например журнал не запускается в режиме local hot standby
	//
	if (!g_wlog)
	{
		say_warn ("local wlog not run, snapshot is disabled");
		return;
	}

	//
	// Проверяем, что все шарды успешно работают и имеют полное состояние (если хоть
	// один шард ещё не загружен - бесполезно пытаться сохранить их состояние, оно
	// будет неконсистентным)
	//
	{
		int shard_in_non_valid_state = 0;
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			id<Shard> shard = [recovery shard:i];
			if (shard && ([[shard executor] state] != SHARD_STATE_VALID))
			{
				rcvr_shard_log (i, "snapshot delayed ...");
				++shard_in_non_valid_state;
			}
		}
		if (shard_in_non_valid_state > 0)
		{
			rcvr_snapshot_request ();
			return;
		}
	}

	//
	// Запрашиваем принудительный разрыв журнала с тем, чтобы снапшоту соответствовал
	// и новый файл журнала (если понадобится откат к состоянию на момент сброса снапшота,
	// то достаточно будет удалить текущий снапшот и следующие за ним файлы журнала)
	//
	// Если разрыв выполнить не удалось, то откладываем сброс снапшота, что-то не так
	// с журналом
	//
	// Если снапшот сохранить не удастся разрыв журнала останется. Это нормально, просто
	// будет чуть больше количество файлов журнала, на работу это не повлияет, так что
	// извращаться, чтобы откатить разрыв журнала не будем
	//
	if (!rcvr_wlog_cut ())
	{
		rcvr_snapshot_request ();
		return;
	}

	//
	// Текущий @a lsn журнала для его запоминания как последнего сохранённого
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
			rcvr_shapshot_request ();
			return -1;

		//
		// Мы находимся в дочернем процессе (дампере), который и будет сохранять
		// снапшот
		//
		case 0:
			current_module = NULL;
			fiber->name = "dumper";
			title ("(%"PRIu32")", getppid ());
			fiber_destroy_all ();
			palloc_unmap_unused ();
			//
			// Закрываем все дескрипторы текущего процесса кроме логов и
			// каталога снапшотов
			//
			close_all_xcpt (3, stderrfd, sayfd, xdir_fd (g_snap_dir));

			int fd = open ("/proc/self/oom_score_adj", O_WRONLY);
			if (fd)
			{
				if (write (fd, "900\n", 4) != 4)
					say_error ("can't write into /proc/self/oom_score_adj");
				close (fd);
			}

			//
			// Разрешаем процессу дампера работать только на заданном в конфигурации
			// списке процессоров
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
			// Настраиваем приоритет работы дампера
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
			// Выполняем сброс снапшота на диск
			//
			int r = rcvr_snapshot_write (lsn);

#ifdef COVERAGE
			__gcov_flush ();
#endif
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
			g_snapshot_is_run = true;
			status = wait_for_child (p);
			g_snapshot_is_run = false;
			if (status == 0)
				g_snapshot_lsn = lsn;
			return status;
	}
}

int
rcvr_mode ()
{
	return g_hot_standby_reader ? RCVR_MODE_HOT_STANDBY : RCVR_MODE_NORMAL;
}

id<Shard>
rcvr_shard (u16 _sid)
{
	return g_shards[_sid].shard;
}

rwlock*
rcvr_lock (u16 _sid)
{
	return &g_shards[_sid].lock;
}

struct iproto_egress*
rcvr_proxy (u16 _sid)
{
	return (g_shards[_sid].shard) ? [g_shards[_sid].shard proxy] : g_shards[_sid].proxy;
}

void
rcvr_shard_reset (u16 _sid)
{
	assert (g_shards[_sid].shard && !g_shards[_sid].proxy);

	//
	// Если это не лидер и он имеет соединение со своим лидером, то
	// запоминаем ссылку на это соединение в таблице маршрутизации
	//
	// Это позволяет при удалении шарда не прерывать запроксированные
	// через него запросы
	//
	struct iproto_egress* proxy = [g_shards[_sid].shard proxy];
	if (proxy)
		g_shards[_sid].proxy = remote_add_peer_primary (&proxy->ts.daddr);

	//
	// Убираем шард из таблицы маршрутизации
	//
	g_shards[_sid].shard = nil;
}

void
rcvr_shard_log (u16 _sid, const char* _msg)
{
	struct tbuf out = TBUF (NULL, 0, fiber->pool);

	rcvr_route_info (_sid, &out);
	tbuf_printf (&out, " => %s", _msg);

	say_info ("%*.s", tbuf_len (&out), (const char*)out.ptr);
}

id<XLogWriter>
rcvr_wlog ()
{
	return g_wlog;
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
	// Сокет для рассылки UDP-сообщений
	//
	int sock = socket (AF_INET, SOCK_DGRAM, 0);
	if (sock == -1)
	{
		say_syserror ("socket");
		return;
	}

	//
	// Подсчитываем общее число инстансов в кластере (себя не считаем) для
	// распределения блока памяти нужного размера
	//
	// Список инстансов в конфигурации обозначен как "только-чтение" и не может
	// меняться в процессе работы программы. Поэтому загружаем его один раз при
	// старте процедуры
	//
	int peer_count = 0;
	for (struct octopus_cfg_peer** p = cfg.peer; *p; ++p)
	{
		if (strcmp ((*p)->name, cfg.hostname) != 0)
			++peer_count;
	}

	//
	// Распределяем на стеке память под адреса пиров
	//
	struct sockaddr_in peers[peer_count];

	//
	// Инициализируем адреса с подсчётом их количества (количество адресов
	// может быть меньше количества пиров из конфигурации за счёт ошибок в
	// написании адреса)
	//
	peer_count = 0;
	for (struct octopus_cfg_peer** p = cfg.peer; *p; ++p)
	{
		//
		// Себе сообщения не рассылаем
		//
		if (strcmp ((*p)->name, cfg.hostname) == 0)
			continue;

		//
		// Адрес инстанса (возвращается адрес статической переменной, так что
		// освобождение памяти не требуется). Некорректные адреса пропускаем
		//
		const struct sockaddr_in* addr = peer_addr ((*p)->name, PORT_PRIMARY);
		if (!addr || (addr->sin_family == AF_UNSPEC))
		{
			say_error ("bad peer addr %s", (*p)->name);
			continue;
		}

		//
		// Добавляем корректный адрес в массив адресов
		//
		peers[peer_count++] = *addr;
	}

	//
	// Начинаем периодическую рассылку сообщений о конфигурации шардов данного
	// инстанса на другие инстансы
	//
	for (;;)
	{
		//
		// Ждём либо сигнала о необходимости разослать изменённую конфигурацию
		// шардов либо истечения заданного периода времени. Поскольку конкретное
		// содержание сообщения в очереди нас не интересует, то сразу зачищаем
		// очередь от всех сообщений
		//
		mbox_timedwait (&g_notify_mbox, 1, cfg.nop_hb_delay);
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
			// Пропускаем несуществующие локально шарды и шарды в нерабочем состоянии
			//
			if (!shard || ([[shard executor] state] != SHARD_STATE_VALID))
				continue;

			//
			// Только лидер рассылает сообщения о конфигурации шарда
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				continue;

			//
			// Конфигурация шарда в формате, соответствующем текущей конфигурации
			// инстанса
			//
			// Здесь мы можем себе позволить рассылать максимально компактные сообщения,
			// так как получающие их инстансы должны реагировать на них только если
			// их конфигурации совпадают с конфигураций лидера
			//
			// Кроме этого эти сообщения рассылаются довольно часто, поэтому чем
			// компактнее они будут, тем лучше
			//
			struct shard_op* sop = [shard sop:cfg_peers_crc ()];

			//
			// Заголовок IProto-сообщения
			//
			struct iproto header = {.msg_code = MSG_SHARD_CREATE, .shard_id = [shard id], .data_len = sop_size (sop)};

			//
			// Список блоков памяти, из которых будет собираться сообщение
			//
			struct iovec iov[] = {{&header, sizeof (header)}, {&sop, sop_size (sop)}};

			//
			// Итоговое сообщение для отправки инстансам
			//
			struct msghdr msg = {.msg_namelen = sizeof (struct sockaddr_in), .msg_iov = iov, .msg_iovlen = nelem (iov)};

			//
			// Рассылаем сообщение о конфигурации шарда по всем инстансам кроме себя
			//
			for (int j = 0; j < peer_count; ++j)
			{
				msg.msg_name = &peers[j];
				if (sendmsg (sock, &msg, 0) < 0)
					say_syserror ("sendmsg");
			}
		}

		fiber_gc ();
	}
}

/**
 * @brief Обработчик входящих UDP-сообщений о конфигурации шардов
 *
 * UDP-сообщения используются для настройки маршрутизации команд для тех
 * шардов, которые не размещаются на данном инстансе и для создания и
 * начальной загрузки данных тех шардов, которые должны размещаться на
 * данном инстансе.
 *
 * Команды изменения конфигурации шардов для тех шардов, которые уже
 * размешены на данном инстансе, приезжают в процессе репликации журналов.
 */
static void
rcvr_udp_notify_cb (void* _buf, ssize_t _len, void*)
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
	// UDP-сообщение представляет собой сообщение в формате IProto
	//
	struct iproto* req = _buf;

	//
	// Проверяем корректность размера сообщения
	//
	if ((_len < sizeof (*req)) || ((sizeof (*req) + req->data_len) != _len))
	{
		say_error ("skip udp message with wrong size");
		return;
	}

	//
	// Проверяем код сообщения
	//
	if (req->msg_code != MSG_SHARD_CREATE)
	{
		say_error ("skip udp message with wrong msg_code");
		return;
	}

	//
	// Проверяем корректность присланной конфигурации шарда
	//
	struct shard_op* sop = sop_validate (req->data_len, req->data);
	if (!sop)
		return;

	//
	// Конфигурация должна быть во внутреннем формате
	//
	if (!sop->peers_crc)
	{
		say_warn ("skip udp sop message with wrong format");
		return;
	}

	//
	// Идентификатор шарда, для которого пришло сообщение
	//
	u16 sid = req->shard_id;

	//
	// Шард, к которому относится сообщение
	//
	struct Route* route = &g_shards[sid];

	//
	// Обновляем время прихода сообщения от мастера
	//
	route->proxy_alive = ev_now ();

	//
	// Если такой шард уже есть локально, то больше ничего делать не надо,
	// он работает полностью самостоятельно
	//
	if (route->shard)
	{
		say_debug2 ("don't need do anything with udp sop message");
		return;
	}

	//
	// Если шарда нет, но он должен находиться на данном инстансе, то
	// запускаем процедуру репликации шарда на данный инстанс
	//
	if (sop_our_shard (sop))
	{
		//
		// Здесь нам нужно создать шард в неопределённом состоянии, чтобы он
		// начал загрузку данных с лидера, поэтому очищаем привязку конфигурации
		// к конкретному состоянию шарда на лидере
		//
		sop->scn       = 0;
		sop->prev_term = 0;
		sop->term      = 0;
		sop->run_crc   = 0;

		//
		// Создаём шард с заданной конфигурацией
		//
		// Запись в журнал не делаем, так как мы не знаем в каком состоянии
		// мы загрузим его данные. Поэтому шард при загрузке из неопределённого
		// состояния должен сам по окончании загрузки запустить сохранение
		// снапшота
		//
		Raft* shard = rcvr_shard_create (sid, sop);

		//
		// Запускаем шард для самостоятельной работы, так как локальных данных
		// для него нет
		//
		[shard run];

		//
		// Отключить проксирование команд на мастер (шард должен при запуске в
		// работу сразу открыть соединение с мастером через разделяемое соединение,
		// тогда здесь уже запроксированные соединения не прервутся, если лидер не
		// поменялся)
		//
		if (route->proxy)
			iproto_remote_stop_reconnect (route->proxy);
		route->proxy = nil;
	}
	//
	// Иначе если шард не размещается на данном инстансе, то просто обновляем
	// соединение с мастером для перенаправления запросов
	//
	else
	{
		//
		// Новое соединение с лидером (если лидер не менялся, то соединение будет
		// указывать на старое соединение, но с увеличенным числом ссылок)
		//
		struct iproto_egress* new_proxy = remote_add_peer_primary (peer_addr (cfg_peer_name (sop_leader (sop)), PORT_PRIMARY));

		//
		// Освобождаем старое соединение, если оно не равно новому и более нигде не
		// используется, то оно будет закрыто
		//
		iproto_remote_stop_reconnect (route->proxy);

		//
		// Запоминаем новое соединение
		//
		route->proxy = new_proxy;
	}
}

/**
 * @brief Проверка таблицы шардов
 */
static void
rcvr_udp_check ()
{
	//
	// Инициализируем таймер, по которому нам будет передаваться управление
	// с заданной периодичностью
	//
	ev_periodic timer = { .coro = 1 };
	ev_periodic_init (&timer, (void*)fiber, 0, cfg.nop_hb_delay*2, 0);

	for (;;)
	{
		//
		// Ждём заданное время
		//
		ev_periodic_start (&timer);
		ev_periodic* s = yield ();
		assert (s == &timer);
		ev_periodic_stop (&timer);

		//
		// Если находимся в режимах local/remote hot standby, то ничего не
		// рассылаем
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
			// Шард и соединение с мастером не могут быть указаны одновременно
			//
			assert ((!route->shard &&  route->proxy) ||
					( route->shard && !route->proxy) ||
					(!route->shard && !route->proxy));

			//
			// Пропускаем шарды, которые распределены локально (они самостоятельно
			// следят за актуальностью соединения с лидером)
			//
			if (route->shard)
				continue;

			//
			// Пропускаем шарды, от которых недавно получали UDP-сообщения
			//
			if (route->proxy_alive > (ev_now () - cfg.nop_hb_delay*2))
				continue;

			//
			// Для остальных отключаем соединение с мастером
			//
			if (route->proxy)
				iproto_remote_stop_reconnect (route->proxy);
			route->proxy = nil;
		}
	}
}

/**
 * @brief Создать шард в памяти с регистрацией в глобальной таблице
 */
static Raft*
rcvr_shard_create (u16 _sid, const struct shard_op* _sop)
{
	assert (_sop->ver == 1);
	assert (!g_shards[_sid].shard);

	//
	// Создаём шард
	//
	// Разбираться с типом конфигурации шарда и с тем, насколько она соответствует
	// текущей конфигурации инстанса необходимо в самом шарде, так как только он
	// может решить, когда именно это надо делать (например шард может быть создан
	// на базе устаревшей конфигурации, которая при загрузке последуюших данных
	// будет перезаписана валидной версией - в этом случае решить можно создать
	// такой шард или нет можно только в конце загрузки данных непосредственно
	// перед переводом шарда в рабочий режим)
	//
	g_shards[_sid].shard = [[Raft alloc] init_with_id:_sid sop:_sop];

	rcvr_shard_log ("shard_create", [g_shards[_sid].shard id]);
	return g_shards[_sid].shard;
}

/**
 * @brief Создать шард с заданным идентификатором в глобальной таблице
 *        с сохранением в журнале записи о создании шарда
 *
 * Конфигурация шарда должна быть в неопределённом состоянии, а запись
 * в журнале о его создании - первой записью
 */
static Raft*
rcvr_shard_create_wlog (u16 _sid, struct shard_op* _sop)
{
	static struct msg_void_ptr dummy_msg;

	//
	// Проверяем конфигурацию на неопределённость
	//
	assert ((_sop->scn == 0) && (_sop->prev_term == 0) && (_sop->term == 0) && (_sop->run_crc == 0));
	//
	// Поскольку создание шарда с записью в журнал может происходить только
	// в настоящем времени, то конфигурация шарда должна быть валидной как
	// с точки зрения своей структуры, так и с точки зрения соответствия
	// текущей конфигурации инстанса
	//
	assert (sop_validate (sop_size (_sop), _sop));
	//
	// Для нового шарда режим синхронизации должен быть всегда SHARD_MODE_POR,
	// так как иначе мы попадём в цикл - для создания шарда нужно подтверждение
	// от входящих в его конфигурацию инстансов, но они не могут это подтвердить,
	// так как у них ещё нет этого шарда и никто не может им подтвердить факт
	// его создания, соответственно шард не может быть создан
	//
	// Поэтому создаём шард всегда в режиме синхронизации SHARD_MODE_POR, после
	// распространения шарда на инстансы администратор может переключить режим
	// синхронизации шарда в SHARD_MODE_RAFT
	//
	assert (_sop->mode == SHARD_MODE_POR);

	//
	// Создаём шард заданного типа и с заданной конфигурацией
	//
	id<Shard> shard = rcvr_shard_create (_sid, _sop);

	//
	// Если конфигурация шарда задана в формате, зависящем от конфигурации
	// инстанса, то преобразуем её в независимый формат, так как сохраняемая
	// конфигурация не должна зависеть от текущей конфигурации инстанса
	//
	if (_sop->peers_crc != 0)
		_sop = sop_dup (_sop, 0, fiber->pool);

	//
	// Записываем в журнал команду создания шарда, соответственно шард
	// перейдёт из неопределённого в определённое состояние
	//
	// Поскольку шард создаётся в режиме синхронизации SHARD_MODE_POR, то
	// создание шарда будет подтверждено фактом сохранения записи о его
	// создании в журнале и никаких зацикливаний не произойдёт
	//
	if ([shard submit:shard_create|TAG_WLOG len:sop_size (_sop) data:_sop] != 1)
	{
		[shard release];
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't create shard: unable write create shard command to wlog");
	}

	//
	// Запускаем шард в работу (поскольку при создании шарда с записью в журнал
	// данный инстанс становится лидером шарда, то никакой загрузки с других
	// инстансов не будет и в recover_row:state: шарда будет передана единственная
	// запись wlog_cut|TAG_SYS)
	//
	[shard run];

	//
	// Максимально быстро пытаемся разослать UDP-сообщение о создании
	// шарда
	//
	rcvr_notify_force ();

	return shard;
}

id<Shard>
rcvr_shard_create (u16 _sid, const char* _module)
{
	assert (!g_shards[sid].shard);

	u8 peers[1] = {cfg_peer_id (cfg.hostname)};
	struct shard_op* sop = sop_allocate (SHARD_MODE_POR, 0, 0, 0, 0, 0, _module, 1, peers, fiber->pool);

	return rcvr_shard_create_wlog (_sid, sop);
}

//**
// * @brief Изменить конфигурацию заданного шарда с соответствующей записью
// *        в журнале
// *
// * FIXME: эту команду должен выполнять полностью шард, так как только он знает,
// *        когда можно изменить его внутреннюю конфигурацию. Например для RAFT-шарда
// *        нужно получить кворум не только на саму запись о новой конфигурации, но и
// *        на последующую nop, которая подтвердит, что конфигурация применена на
// *        большинстве реплик и не будет отброшена.
// */
//static void
//rcvr_wlog_shard_alter (int _id, struct shard_op* _sop)
//{
//	assert (g_shards[_id].shard);

//	//
//	// Нам нужен указатель, а не просто интерфейс из-за alter дальше
//	//
//	Shard* shard = g_shards[_id].shard;

//	//
//	// Пишем новую конфигурацию шарда в журнал, если не удалось, то сообщаем
//	// и больше ничего не делаем
//	//
//	if ([shard submit:_sop len:sizeof (*_sop) tag:shard_alter|TAG_SYS] != 1)
//		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

//	//
//	// Применяем конфигурацию шарда к шарду
//	//
//	[shard alter:_sop];
//}

/**
 * @name Команды управления шардом
 */
/** @{*/
/**
 * @brief Создать новый шард с заданным списком реплик и текущим
 *        инстансом в качестве мастера
 */
//#define SHARD_CMD_CREATE_SHARD 0
/**
 * @brief Удалить шард
 *
 * Предварительно от шарда должны быть отключены все реплики
 */
#define SHARD_CMD_DELETE_SHARD 1
/**
 * @brief Преобразовать DUMMY-шард в обычный шард
 */
//#define SHARD_CMD_UPGRADE_V11_TO_V12 2
/**
 * @brief Подключить реплику к шарду
 */
#define SHARD_CMD_ADD_PEER 3
/**
 * @brief Отключить реплику от шарда
 */
#define SHARD_CMD_REMOVE_PEER 4
/**
 * @brief Задать новый мастер шарда из списка его пиров
 *
 * Работает и для мастера и для реплик, однако для мастера приводит
 * к записи соответствующей команды в журнал и перенастройке конфигурации,
 * а для реплики - только к перенастройке конфигурации. Ожидается, что
 * реплика после перенастройки загрузит команду смены конфигурации с
 * мастера и тогда уже запишет её в свой журнал.
 */
#define SHARD_CMD_SET_MASTER 5
/**
 * @brief Изменить режим синхронизации шарда
 */
#define SHARD_CMD_CHANGE_SHARD_MODE 6
/**
 * @brief Принудительно назначить реплику в качестве мастера
 *
 * Данная команда работает только если мастер недоступен и только для POR-шардов.
 * При этом данная команда назначает в качестве мастера текущий инстанс. Никаких
 * других изменений конфигурации не выполняется, поэтому удалять недоступый мастер
 * нужно командой REMOVE_PEER. После выполнения данной команды на репликах шарда
 * необходимо выполнить команды RESET или SET_MASTER.
 *
 * RAFT-шарды в случае потери мастера должны сами перевыбрать мастера и выполнить
 * синхронизацию данных.
 */
#define SHARD_CMD_FORCE_LEADER 7
/**
 * @brief Удалить шард с данного инстанса и заново перезагрузить его с лидера
 *        по приходу UDP-сообщения
 *
 * Данная команда позволяет администратору принудительно перезагрузить шард на
 * фолловере в случае если он подвис в некорректном состоянии.
 */
#define SHARD_CMD_RESET 8
/** @}*/

/**
 * @brief Создание шарда через протокол IProto
 */
static void
rcvr_shard_create_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Идентификатор шарда
	//
	u16 shard_id = _req->shard_id;
	if (shard_id >= MAX_SHARDS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "id %"PRIu16" too big", shard_id);

	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf data = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&data);
	if (version != 2)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad version");

	//
	// Запись в таблице маршрутизации для шарда, к которому будет применена
	// команда
	//
	struct shard_route* route = &g_shards[shard_id];

	//
	// Повторно создать уже существующий шард нельзя
	//
	// Если одновременно дать команду на создание одного и того же шарда двум
	// инстансам, то шард встанет раком так как пойдут сообщения сразу от двух
	// инстансов, что они лидеры. Однако данная проблема вроде бы решается
	// командами управления шардами даже если возникнет, так что бороться с
	// данной проблемой не будем, слишком сложно
	//
	if (route->shard)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard already exists");

	//
	// Тип шарда, сейчас всегда должен быть 0
	//
	u8 stype = read_u8 (&data);
	if (stype != 0)
		iproto_raise ("shard type %"PRIu8" is not supported", stype);

	//
	// Количество фолловеров в конфигурации шарда (может быть нулевым)
	//
	u8 peers_count = read_u8 (&data);

	//
	// Список фолловеров плюс лидер
	//
	u8 peers[peers_count + 1] = {0};

	//
	// Лидером шарда всегда являемся мы
	//
	peers[0] = cfg_peer_id (cfg.hostname);
	if (peers[0] == 0)
		panic ("%s: can't resolve cfg.hostname '%s' into id by cfg.peer, check configuration ...", __func__, cfg.hostname);

	//
	// Читаем список фолловеров в конфигурацию с проверкой
	//
	for (u8 i = 1; i < (peers_count + 1); ++i)
	{
		const char* peer_name = read_bytes (&data, read_u8 (&data));
		peers[i] = cfg_peer_id (peer_name);
		if (peers[i] == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "'%s' is not known", peer_name);
	}

	//
	// Создаём конфигурацию шарда
	//
	struct shard_op* sop = sop_allocate (SHARD_MODE_POR, 0, 0, 0, 0, 0, module (NULL)->name, peers_count + 1, peers, fiber->pool);

	//
	// Запускаем собственно создание шарда
	//
	rcvr_shard_create_wlog (shard_id, sop);

	//
	// Если всё ок, то отвечаем, что шард создан
	//
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Управление шардами через протокол IProto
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
	u16 shard_id = _req->shard_id;
	if (shard_id >= MAX_SHARDS)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard_id too big");

	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf data = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&data);
	if (version != 2)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad version");

	//
	// Запись в таблице маршрутизации для шарда, к которому будет применена
	// команда
	//
	struct shard_route* route = &g_shards[shard_id];

	//
	// Субкоманда управления шардами
	//
	u8 cmd = read_u8 (&data);

	//
	// Шард, для которого пришла команда. Для всех последующих команд шард
	// должен существовать
	//
	Shard* shard = route->shard;
	if (!shard)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no such shard on this instance");

	//
	// Если шард находится в состоянии загрузки, то никакие команды для него
	// выполнить нельзя, надо дождаться загрузки
	//
	if ([shard state] != SHARD_STATE_VALID)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard is not in valid state, please wait ...");

	//
	// Обработка команды смены мастера
	//
	if (cmd == SHARD_CMD_SET_MASTER)
	{
		//
		// Имя пира, который становится мастером
		//
		char* peer = read_bytes (&data, 16);

		//
		// Проверяем, что имя пира задан корректно
		//
		if (*peer && !peer_addr (peer, PORT_PRIMARY))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

		//
		// FIXME: Нужно всю последующую логику распихать по реализациям шардов, пусть
		//        они сами разбираются, что могут, а что не могут и как что буду делать
		//
		[shard master_set:peer];

//		//
//		// Ищем индекс пира в конфигурации
//		//
//		int i = peer_idx (sop, peer);

//		//
//		// Если пир уже является мастером
//		//
//		if (i == 0)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is master allready");

//		//
//		// Для мастера запускаем установку новой конфигурации
//		//
//		if ([shard is_master])
//		{
//			//
//			// Мастером может быть шард только типов POR и RAFT
//			//
//			assert ((sop->type == SHARD_TYPE_POR) || (sop->type == SHARD_TYPE_PART));

//			//
//			// Если пир не найден (поменять мастер можно только на инстанс,
//			// на котором содержится полная реплика данных, то есть только
//			// на один из тех пиров, которые уже находятся в конфигурации
//			// шарда)
//			//
//			if (i == -1)
//				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard has no such peer");

//			//
//			// Устанавливаем пир в качестве нового мастера. Для шарда типа RAFT - это
//			// только пожелание на смену мастера - данный пир просто постарается применить
//			// эту конфигурацию на всех инстансах, входящих в шард, но для того, чтобы
//			// это прошло большинство шардов должно подтвердить, что это возможно
//			//
//			swap (sop, 0, i);
//			rcvr_wlog_shard_alter ([shard id], sop);
//		}
//		//
//		// Для реплик
//		//
//		else
//		{
//			//
//			// Для реплики шардов типа POR только устанавливаем новую конфигурацию без
//			// записи в журнал. Ожидаем, что новая конфигурация будет повторно прочитана
//			// с нового мастер и тогда она и будет записана в журнал
//			//
//			// В случае, если данная реплика имеет больше данных, чем новый мастер или
//			// данные реплики вообще не сходятся с данными мастера или загружаемые данные
//			// не могут быть применены к внутреннему состоянию, то реплика автоматически
//			// сбросит все имеющиеся данные и запустит полную перезагрузку данных с
//			// мастера. Поэтому надо быть внимательным при принудительном назначении
//			// мастера для реплик
//			//
//			if (sop->type == SHARD_TYPE_POR)
//			{
//				//
//				// Если пир не найден (поменять мастер можно только на инстанс,
//				// на котором содержится полная реплика данных, то есть только
//				// на один из тех пиров, которые уже находятся в конфигурации
//				// шарда)
//				//
//				if (i == -1)
//					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard has no such peer");

//				//
//				// Устанавливаем пир в качестве нового мастера
//				//
//				swap (sop, 0, i);
//				[shard alter:sop];
//			}
//			//
//			// Для реплики типа PART меняем конфигурацию с записью в журнал
//			//
//			else if (sop->type == SHARD_TYPE_POR)
//			{
//				//
//				// Мастер должен переключиться на новый инстанс (то есть для типа POR нельзя
//				// сделать саму реплику мастером, она так и должна остаться репликой)
//				//
//				if (i != -1)
//					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "replica can't be set as master in PART replica");

//				//
//				// Задаём новый мастер
//				//
//				strncpy (sop->peer[0], peer, sizeof (sop->peer[0]));
//				rcvr_wlog_shard_alter ([shard id], sop);
//			}
//			//
//			// Для реплики типа RAFT принудительная смена мастера не имеет смысла, так как
//			// в случае потери мастера реплики сами с собой договорятся о том, кто станет
//			// мастером
//			//
//			else
//			{
//				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't set master on RAFT replica");
//			}
//		}

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Обработка команды удаления шарда
	//
	if (cmd == SHARD_CMD_DELETE_SHARD)
	{
		//
		// FIXME: проблемы с командой DELETE при удалении шардов типа POR и RAFT
		//
		// В процессе реализации команды выяснилось, что новый шард всегда создаётся
		// с SCN, равным 1 (в том числе и на репликах при приходе UDP-сообщения). Это
		// приводит к тому, что реплика после создания шарда при переходе в режим
		// прослушивания начинает вычитывать журналы начиная с SCN, равным 2. При
		// последовательности команд - create(SCN = 1), delete (alter с пустым списком
		// пиров, SCN = 2), create (SCN = 1) после второй команды create из журнала
		// вычитывается команда delete от предыдущей версии шарда и новый шард удаляется.
		// После этого с мастера опять приходит UDP-сообщение и всё повторяется по новой.
		// Это происходит потому, что шард идентифицируется его индексом в массиве шардов,
		// и, следовательно, новый шард получается продолжением шарда с тем же индексом.
		// В качестве решения можно было бы перейти к дополнительной идентификации шардов
		// с помощью UUID, генерируемого каждый раз заново для каждой команды создания
		// шарда (дополнительной, чтобы не переделывать клиентскую часть, там оставить
		// идентификацию только по id, а UUID использовать внутри octopus для разделения
		// данных разных шардов с одним и тем же id при загрузке из журналов), однако это
		// требует изменения формата записей в журнале. В общем пока в качестве наилучшего
		// варианта приняли невозможность удаления шарда типа POR/PAXOS после первого
		// создания
		//
		// Вариант решения:
		//     # удалять шарды можно только для версии 12;
		//     # удалять шард можно только если у него нет ни одной реплики (при удалении
		//       шарда все реплики должны перечитать заново последний снапшот и команды из
		//       последующих журналов);
		//     # соответственно удаление может делать только мастер шарда;
		//     # с учётом вышеизложенных условий удаление шарда выполняется в следующем
		//       порядке:
		//           # удаляем шард локально из памяти без какой-либо записи в журнал;
		//           # запрашиваем немедленное сохранение снапшота (здесь же будет
		//             выполнен разрыв журнала).
		// После сохранения снапшота при нормальном режиме загрузок он уже никак не сможет
		// появиться и можно его заново создавать и подключать к нему реплики.
		//
		// Это решение будет работать для всех типов шардов, в том числе и для частичных реплик,
		// только для них нужно проверять, что это реплика, а не мастер, так как частичные
		// реплики работают только на них
		//
		// FIXME: подумать, что будет, если снапшот не сможет сохраниться, а в журнале уже
		//        будет прописано, что шард удалён?
		//
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "DELETE command is not implemented yet");

		//
		// Текущая конфигурация шарда во внутреннем формате
		//
		struct shard_op* sop = [shard sop:cfg_peers_crc ()];

		//
		// Забмитим пустую конфигурацию. Это удалит и сбросит шард на
		// всех инстансах при применении данной конфигурации к шарду,
		// плюс сбросит @a scn для данного шарда на всех инстансах
		//
		// Так же будет запрошен сброс снапшота на всех инстансах, чтобы
		// данный шард не грузился в процессе перезагрузки, плюс в процессе
		// сброса снапшота будет выполнен принудительный разрыв журнала,
		// чтобы предыдущие команды, относящиеся к шарду не мешались при
		// его повторном создании (разрыв журнала в совокупности со сбросом
		// @a scn запишет 0 для данного шарда в начало файла журнала и при
		// поиске соответствующего журнала при загрузке шарда поиск не будет
		// выполняться ранее данного разрыва)
		//
		[shard submit_and_apply_sop:sop_allocate (sop->mode, sop->prev_term, sop->scn, sop->term, sop->run_crc,
												  0, sop->data + 1, 0, NULL, fiber->pool)];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

//	//
//	// Все остальные команды могут быть выполнены только на мастере
//	//
//	if (![shard master])
//		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "not master");

	//
	// FIXME: Изменить тип шарда
	//
	// Смену типа шарда можно выполнять по тому же алгоритму, что и удаление! При
	// этом можно реализовать смену типа шардов POR <-> RAFT. PART преобразовать
	// нельзя, так как для него где-то в кластере есть оригинальный шард. Впрочем,
	// если как-то гарантировать, что оригинальный шард удалён, то - можно и его
	// преобразовывать. Так как состояния у них у всех контролируется одним и
	// тем же способом, меняется только тип синхронизации.
	//
	// FIXME: Как поведут себя шарды, если кластер развалился, в одной части тип
	//        шарда поменяли, а после этого связь восстановилась?
	//
	if (cmd == SHARD_CMD_CHANGE_SHARD_TYPE)
	{
		//
		// Новый тип шарда
		//
		char type = read_u8 (&data);
		(void)type;

		//
		// Пока я заблокировал вообще все преобразования типов
		//
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "type change is not implemented yet");
		return;
	}

	//
	// Добавление реплики в конфигурацию шарда
	//
	if (cmd == SHARD_CMD_ADD_PEER)
	{
		//
		// Имя пира, который добавляется в конфигурацию шарда
		//
		char* peer = read_bytes (&data, 16);

		//
		// Проверяем, что имя пира задан корректно
		//
		if (*peer && !peer_addr (peer, PORT_PRIMARY))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

		//
		// Всё остальное проверяет и реализует сам шард
		//
		[shard peer_add:peer];

//		//
//		// Добавить пир в частичную реплику нельзя
//		//
//		if (sop->type == SHARD_TYPE_PART)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "you can't add peer into partial replica");

//		//
//		// Проверяем корректность задания пира
//		//
//		if (!peer_addr (peer, PORT_PRIMARY))
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

//		//
//		// Ищем заданный пир в конфигурации шарда
//		//
//		int i = peer_idx (sop, peer);

//		//
//		// Если такой пир уже есть в конфигурации
//		//
//		if (i >= 0)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is in shard cfg allready");

//		//
//		// Ищем первый свободный слот в конфигурации
//		//
//		int j = peer_idx (sop, "\0");

//		//
//		// Если свободных слотов нет
//		//
//		if (j == -1)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many peers for shard");

//		//
//		// Заносим заданный пир в конфигурацию и запускаем её применение
//		//
//		strncpy (sop->peer[j], peer, sizeof (sop->peer[j]));
//		[shard alter:sop];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Удаление реплики из конфигурации шарда
	//
	if (cmd == SHARD_CMD_REMOVE_PEER)
	{
		//
		// Имя пира, который удаляется из конфигурации шарда
		//
		char* peer = read_bytes (&data, 16);

		//
		// Проверяем, что имя пира задан корректно
		//
		if (*peer && !peer_addr (peer, PORT_PRIMARY))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

		//
		// Всё остальное проверяет и реализует сам шард
		//
		[shard peer_remove:peer];
//		//
//		// Удалить пир из частичной реплики нельзя
//		//
//		if (sop->type == SHARD_TYPE_PART)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "you can't remove peer from partial replica");

//		//
//		// Ищем заданный пир в конфигурации шарда
//		//
//		int i = peer_idx (sop, peer);

//		//
//		// Если такого пира нет в конфигурации
//		//
//		if (i < 0)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is not in shard cfg");

//		//
//		// Если удаляемый пир является мастером, то такую команду блокируем
//		//
//		if (i == 0)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't remove master of shard");

//		//
//		// Удаляем пир из списка конфигурации
//		//
//		for (; i < nelem (sop->peer) - 1; ++i)
//			memcpy (sop->peer[i], sop->peer[i + 1], sizeof (sop->peer[i]));
//		memset (sop->peer[nelem (sop->peer) - 1], 0, sizeof (sop->peer[nelem (sop->peer) - 1]));

//		//
//		// Перенастраиваем маршруты и записываем конфигурацию в журнал
//		//
//		[shard alter:sop];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown cmd");
	return;
}

/**
 * @brief Управление шардами через протокол IProto
 */
static void
rcvr_shard_alter_force_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_NORMAL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Идентификатор шарда
	//
	u16 shard_id = _req->shard_id;
	if (shard_id >= MAX_SHARDS)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard_id too big");

	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf data = TBUF (_req->data, _req->data_len, NULL);

	//
	// Версия протокола
	//
	u8 version = read_u8 (&data);
	if (version != 2)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad version");

	//
	// Субкоманда управления шардами
	//
	u8 cmd = read_u8 (&data);

	//
	// Шард, для которого пришла команда. Для всех последующих команд
	// шард должен существовать
	//
	id<Shard> shard = rcvr_shard (shard_id);
	if (!shard)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no such shard on this instance");

	//
	// Обработка команды принудительной установки в качестве лидера
	// шарда текущий инстанс
	//
	if (cmd == SHARD_CMD_FORCE_LEADER)
	{
		struct shard_op* sop = [shard sop:cfg_peers_crc ()];
		if (sop->mode == SHARD_MODE_RAFT)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "force leader command is not alloved in RAFT mode");

		//
		// Если лидер доступен, то принудительно переназначить лидером
		// фолловера нельзя, надо использовать команду SET_LEADER
		//
		if (rcvr_proxy ([shard id]))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't force shard master due master avaliability, use set_master cmd on master");

		//
		// Ищем себя в конфигурации
		//
		int i = sop_peer_idx (sop, cfg_peer_id (cfg.hostname));

		//
		// Если не нашли
		//
		if (i == -1)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in shard cfg");

		//
		// Если нашли, но он и так является лидером
		//
		if (i == 0)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "this instance is leader allready");

		//
		// Устанавливаем себя в качестве лидера
		//
		sop_swap_peers (sop, 0, i);

		//
		// Пишем новую конфигурацию в собственный журнал
		//
		if ([self submit_and_apply_sop:(sop_dup (sop, 0, fiber->pool))] > 0)
		{
			//
			// FIXME: необходимо все фолловеры пнуть на предмет принудительного
			//        переключения на себя (RAFT_REQUEST_PULL)
			//
		}

		//
		// FIXME: Аналогично предыдущему варианту, только даже без предварительной
		//        проверки имени пира и передачи его шарду, так как мастером должен
		//        стать данный инстанс
		//
		[shard master_force];

//		//
//		// Команда принудительной смены мастера доступна только для шардов
//		// типа POR
//		//
//		if (sop->type != SHARD_TYPE_POR)
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "force set master supported only for POR shards");

//		//
//		// Если мастер доступен, то принудительно переназначить мастер на
//		// реплику нельзя, надо использовать команду SET_MASTER
//		//
//		if (route->proxy && (route->proxy != (void*)0x1))
//			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't force shard master due master avaliability, use set_master cmd on master");

//		//
//		// Ищем свой индекс в конфигурации
//		//
//		int i = peer_idx (sop, cfg.hostname);

//		//
//		// Устанавливаем себя в качестве мастера
//		//
//		swap (sop, 0, i);

//		//
//		// Здесь нельзя использовать [recovery shard_op_alter_peer:shard sop:sop],
//		// так как там сначала делается попытка записать операцию в журнал, а уже
//		// затем - смена конфигурации шарда. При записи в журнал операция останавливается,
//		// так как писать в журнал может только мастер. Так что здесь приходится сначала
//		// устанавливать новую конфигурацию, чтобы данный инстанс стал мастером, а уже
//		// затем писать данные в журнал
//		//
//		{
//			//
//			// Запоминаем текущую конфигурацию шарда
//			//
//			struct shard_op* sop_o = [shard sop:0];

//			//
//			// Меняем конфигурацию шарда на новую
//			//
//			[shard alter:sop];

//			//
//			// Пишем новую конфигурацию шарда в журнал
//			//
//			if ([shard submit:sop len:sopsz (sop) tag:shard_alter|TAG_SYS] != 1)
//			{
//				//
//				// Если запись не удалась, то восстанавливаем предыдущую конфигурацию
//				//
//				[shard alter:sop_o];

//				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
//			}
//		}

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	if (cmd == SHARD_CMD_RESET)
	{
		[shard remove];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}
}

/**
 * @brief Отдать в ответ текущую таблицу маршрутизации шардов
 */
static void
rcvr_route_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	static struct sockaddr_in none = { .sin_family = AF_UNSPEC };

	//
	// Выводим в буфер заголовок ответа
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, 0);

	//
	// Выводим версию структуры ответа
	//
	static char version = 1;
	net_add_iov_dup (_wbuf, &version, sizeof (version));

	//
	// Информация по подключению к мастерам для всех шардов, известных
	// на данном инстансе
	//
	for (int i = 0; i < MAX_SHARDS; ++i)
	{
		struct Route* route = &g_shards[i];

		if (route->shard)
		{
			if ([route->shard role] == SHARD_ROLE_LEADER)
				net_add_iov_dup (_wbuf, peer (cfg.hostname, PORT_PRIMARY), sizeof (struct sockaddr_in));
			else if ([route->shard proxy])
				net_add_iov_dup (_wbuf, &[route->shard proxy]->ts.daddr, sizeof (struct sockaddr_in));
			else
				net_add_iov_dup (_wbuf, &none, sizeof (struct sockaddr_in));
		}
		else if (route->proxy)
		{
			net_add_iov_dup (_wbuf, &route->proxy->ts.daddr, sizeof (struct sockaddr_in));
		}
		else
		{
			net_add_iov_dup (_wbuf, &none, sizeof (struct sockaddr_in));
		}
	}

	iproto_reply_fixup (_wbuf, reply);
}

static void
rcvr_iproto_feeder_cb (struct netmsg_head*, struct iproto*)
{
	iproto_raise ("MSG_REPLICA request on PRIMARY_PORT is disabled. Use direct connection instead");
}

void
rcvr_services (struct iproto_service* _s)
{
	//
	// Запускаем сервис обработки входящих UDP сообщений от
	// других инстансов octopus
	//
	fiber_create ("route_recv", udp_server, _s->addr, rcvr_udp_notify_cb, NULL, NULL);
	//
	// Запускаем процедуру периодической рассылки UDP сообщений
	// другим инстансам octopus
	//
	fiber_create ("rcvr_udp_notify", rcvr_udp_notify);
	//
	// Запускаем процедуру периодической проверки доступности
	// мастеров шардов
	//
	fiber_create ("rcvr_udp_check", rcvr_udp_check);

	//
	// Регистрируем процедуру обработки команды создания шардов
	//
	// Она отделена от команд модификации конфигурации шарда, так как
	// она выполняется на локальной машине, а не на мастере и без
	// блокировки шарда, которого ещё нет
	//
	service_register_iproto (_s, MSG_SHARD_CREATE, rcvr_shard_create_cb, IPROTO_LOCAL);
	//
	// Регистрируем процедуру обработки команд управления существующими
	// шардами для захвата исключительной блокировки шарда в режиме
	// @a IPROTO_WLOCK (помимо @a IPROTO_ON_MASTER) для того, чтобы
	// уменьшить количество отказов клиентам из-за изменения конфигурации.
	// То есть на мастере, прежде чем начать модификацию конфигурации,
	// шард будет заблокирован и пока изменения не завершаться другие
	// клиенты, модифицирующие шард, будут ждать, пока модификация
	// конфигурации не завершиться. Это позволяет обеспечить выполнение
	// запросов клиентов на стабильной конфигурации. Сюда относятся
	// команды: DELETE, SET_LEADER, SET_MODE, ADD_PEER, REMOVE_PEER
	//
	service_register_iproto (_s, MSG_SHARD_ALTER, rcvr_shard_alter_cb, IPROTO_ON_MASTER|IPROTO_WLOCK);
	//
	// В этот запрос вынесены команды, которые выполняются только локально
	// и которые требуют исключительной блокировки шарда: FORCE_LEADER
	// и RESET
	//
	service_register_iproto (_s, MSG_SHARD_ALTER_FORCE, rcvr_shard_alter_force_cb, IPROTO_LOCAL|IPROTO_WLOCK);
	//
	// Регистрируем процедуру ответа на запрос о текущей конфигурации
	// кластера
	//
	service_register_iproto (_s, MSG_SHARD_RT, rcvr_route_cb, IPROTO_LOCAL);

	//
	// Соединение с feeder'ом через IProto-запрос на основном порту всегда
	// отклоняем
	//
	// В предыдущих версиях данная возможность была реализована за счёт передачи
	// соединения клиента в отдельный поток. Однако это, на мой взгляд, приводило
	// к неоправданным сложностям, так как с точки зрения клиента такой перевод
	// по сути противоречит ожиданиям выполнения разных IProto-запросов через
	// одно соединение (передача соединения в процесс порождённый на основе
	// процесса-шаблона приводит к невозможности выполнения каких-либо других
	// запросов, кроме MSG_REPLICA). Тем более, что код, реализованный в версии
	// 12, всё равно выполнял соединение на отдельный порт. Поэтому возможность
	// выполнения запросов через IProto на основном порту блокируем
	//
	service_register_iproto (_s, MSG_REPLICA, rcvr_iproto_feeder_cb, IPROTO_LOCAL);

	//
	// Регистрируем дополнительные сервисы для работы RAFT-шардов
	//
	raft_services (_s);
}

/**
 * @brief Процедура периодической записи в журнал "пустых" команд
 *        для поддержки связи с репликами в случае отсутствия потока
 *        данных
 *
 * Данный механизм в принципе дублирует механизм рассылки NOP в Feeder
 * (один из этих механизмов можно отключить, одновременно оба они не
 * нужны). Однако если механизм Feeder решает только задачу поддержки
 * в рабочем состоянии соединения с репликами (чтобы избежать закрытия
 * соединения по таймауту), то данный механизм помимо решения такой же
 * задачи решает ещё и задачу гарантии сброса снапшотов в инстансах за
 * счёт принудительного увеличения LSN всех связанных с шардом инстансов
 * (иначе при отсутствии активности шарда ожидание сброса снапшота может
 * продлиться неопределённо долго).
 *
 * В обоих случаях нет смысла писать в журнал команды NOP если поток данных
 * и так достаточен, поэтому пишем их только для шардов, которые неактивны
 * в течении заданного времени. Активность шарда проверяем по изменению его
 * SCN.
 */
static void
rcvr_nop_hb_writer (va_list _ap)
{
	//
	// Период проверки потока данных и рассылки команд NOP
	//
	ev_tstamp delay = va_arg (_ap, ev_tstamp);

	//
	// Данные команды NOP. Сейчас никак не используются, однако на будущее
	// резервируем два байта
	//
	char body[2] = {0};

	//
	// Инициализируем значения SCN шардов в начале работы
	//
	i64 scns[MAX_SHARDS];
	for (int i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = rcvr_shard (i);
		scns[i] = (shard && [[shard executor] is_ready]) ? [shard scn] : 0;
	}

	for (;;)
	{
		//
		// Ждём заданное время
		//
		fiber_sleep (delay);

		//
		// Для всех шардов
		//
		for (int i = 0; i < MAX_SHARDS; ++i)
		{
			id<Shard> shard = rcvr_shard (i);

			//
			// Если на данном инстансе есть шард и у него стабильное состояние
			//
			if (shard && [[shard executor] is_ready])
			{
				//
				// Если SCN шарда на мастере не изменился за заданное время,
				// то пишем в журнал пустую команду
				//
				// В случае невозможности сохранить команду в шарде здесь
				// просто не будут выполнены никакие изменения, попробуем
				// позже
				//
				if ((scns[i] == [shard scn]) && [shard master])
					[shard submit:body len:sizeof (body) tag:nop|TAG_WLOG];

				//
				// Обновляем SCN (поскольку NOP тоже может поменять SCN шарда, то
				// нельзя до предыдущей проверки сохранить scn и затем использовать
				// его здесь)
				//
				scns[i] = [shard scn];
			}
		}
	}
}

/**
 * @brief Поток, выполняющий сброс по сигналу накопленных в run_crc_log
 *        контрольных сумм шардов в журнал
 */
static void
rcvr_run_crc_writer (va_list _ap)
{
	ev_tstamp submit_tstamp = ev_now ();
	ev_tstamp delay = va_arg (_ap, ev_tstamp);

	for (;;)
	{
		//
		// Ждём, когда для какого-нибудь из шардов, для которых мастером является
		// данный инстанс, не будет запрошен сброс в журнал накопленной контрольной
		// суммы
		//
		mbox_wait (&g_run_crc_mbox);
		mbox_clear (&g_run_crc_mbox);

		//
		// Контрольная сумма сбрасывается не чаще заданного в конфигурации
		// периода времени
		//
		if ((ev_now () - submit_tstamp) < delay)
			continue;

		//
		// Сбрасываем контрольные суммы для всех шардов, для которых
		// данный инстанс является мастером
		//
		for (int i = 0; i < MAX_SHARDS; ++i)
		{
			id<Shard> shard = rcvr_shard (i);

			//
			// Если шард существует, находится в полностью рабочем состоянии и является
			// лидером шарда, то сохраняем текущую накопленную контрольную сумму записей
			// журнала в самом журнале
			//
			if (shard && ([shard state] == SHARD_STATE_VALID) && ([shard role] == SHARD_ROLE_LEADER))
				[shard run_crc_submit];
		}

		//
		// Запоминаем новое время сброса контрольных сумм
		//
		submit_tstamp = ev_now ();
		fiber_gc ();
	}
}

/**
 * @brief Загрузить локальные данные
 */
static u64
rcvr_load_local ()
{
	assert (rcvr_lsn () == 0);

	u64 lsn = 0;

	id<XLogReader> reader = [[XLogReaderLocal alloc] init_snap_with_lsn:0 shard:SHARD_ID_UNDEFINED ssn:0];
	Recover*       recovr = [[Recovery alloc] init];

	lsn = [reader load:recovr timeout:0];

	[recovr release];
	[reader release];

//	title (NULL);

	return lsn;
}

/**
 * @brief Проверка эквивалентности директорий
 */
static int
rcvr_xdir_cmp (XDir* _a, XDir* _b)
{
	struct stat sta;
	struct stat stb;

	if ((xdir_stat (_a, &sta) == 0) && (xdir_stat (_b, &stb) == 0))
		return sta.st_ino == stb.st_ino;
	else
		return strcmp (xdir_dirname (_a), xdir_dirname (_b)) == 0;
}

/**
 * @brief Захватить каталоги журналов и снапшотов
 */
static void
rcvr_lock ()
{
	//
	// Проверяем, что журналов не захвачен каким-либо другим процессом
	//
	while (xdir_lock (g_wlog_dir) < 0)
	{
		say_warn ("can't acquire exclusive lock on WLOG dir '%s', retry later ...", xdir_dirname (g_wlog_dir));
		fiber_sleep (1);
	}

	say_info ("WLOG dir '%s' exclusive lock acquired", xdir_dirname (g_wlog_dir));

	//
	// Если каталоги снапшотов и журналов не совпадают, то захватываем
	// оба каталога
	//
	if (rcvr_xdir_cmp (g_wlog_dir, g_snap_dir) != 0)
	{
		while (xdir_lock (g_snap_dir) < 0)
		{
			say_warn ("can't acquire exclusive lock on SNAP dir '%s', retry later ...", xdir_dirname (g_wlog_dir));
			fiber_sleep (1);
		}

		say_info ("SNAP dir '%s' exclusive lock acquired", xdir_dirname (g_snap_dir));
	}
	else
	{
		say_info ("SNAP dir '%s' equal to WLOG dir '%s'. No SNAP lock required", xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));
	}
}

/**
 * @brief Освободить каталоги журналов и снапшотов
 */
static void
rcvr_unlock ()
{
	//
	// Если каталоги снапшотов и журналов не совпадают, то разблокируем
	// оба каталога
	//
	if (!rcvr_xdir_cmp (g_wlog_dir, g_snap_dir))
	{
		while (xdir_unlock (g_snap_dir) < 0)
		{
			say_error ("can't release exclusive lock on SNAP dir '%s', retry later ...", xdir_dirname (g_wlog_dir));
			fiber_sleep (1);
		}

		say_info ("SNAP dir '%s' exclusive lock released", xdir_dirname (g_snap_dir));
	}
	else
	{
		say_info ("SNAP dir '%s' equal to WLOG dir '%s'. No SNAP lock released", xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));
	}

	//
	// Разблокируем каталог
	//
	while (xdir_unlock (g_wlog_dir) < 0)
	{
		say_error ("can't release exclusive lock on WLOG dir '%s', retry later ...", xdir_dirname (g_wlog_dir));
		fiber_sleep (1);
	}

	say_info ("WLOG dir '%s' exclusive lock released", xdir_dirname (g_wlog_dir));
}

/**
 * @brief Запустить локальный журнал на запись
 */
static void
rcvr_run_wlog (u64 _lsn)
{
	assert (!g_wlog);
	assert (_lsn > 0);

	//
	// Ждём пока наш процесс не сможет захватить каталоги журналов
	// и снапшотов для записи
	//
	rcvr_lock ();

	//
	// Инициализируем параметры для запуска журнала
	//
	say_info ("Configuring WLOG writer lsn:%"PRIu64, _lsn);
	struct wlog_state state;
	memset (&state, 0, sizeof (state));
	state.lsn = _lsn;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (g_shards[i].shard)
		{
			state.scns[i] = [g_shards[i].shard scn];
			say_info ("configure shard:%"PRIu16" with scn:%"PRIu64, i, state.scns[i]);
		}
	}

	//
	// Если запись в локальные журналы заблокирована то создаём специальную
	// заглушку, которая просто подсчитывает число "сохранённых" записей и
	// эмулирует работу полноценного журнала
	//
	if (cfg.wal_writer_inbox_size == 0)
		g_wlog = wlog_create_dummy (&state);
	//
	// Иначе запускаем полноценный журнал
	//
	else
		g_wlog = wlog_create (&state);
}

/**
 * @brief Нить, в которой выполняется реальный запуск работы модуля
 *        recovery
 */
static void
rcvr_run_final (va_list _ap)
{
	void (*finalize) (void*) = va_arg (_ap, void (*) (void*));
	void* data               = va_arg (_ap, void*);

	//
	// Загружаем локальные данные. Если локальных данных нет, то
	// записываем начальный снапшот, после этого они должны появиться
	//
	// Без локального снапшота мы запуститься не можем, так как нужно
	// какое-то начальное состояние, от которого мы будем отталкиваться
	//
	// Здесь так же будут загружены необходимые журналы, которые доведут
	// внутреннее состояние до последнего локально известного при предыдущей
	// остановке программы
	//
	// По завершении загрузки локального журнала нам будут автоматически
	// прислана запись о завершении локального журнала, которая будет
	// ретранслирована загруженным шардам в Recovery::recover_row:source:
	//
	u64 lsn = 0;
	while ((lsn = rcvr_load_local ()) == 0)
	{
		//
		// В режиме непрерывной загрузки локальных журналов мы ничего
		// писать не можем, так что начальный снапшот должен быть
		//
		if (cfg.local_hot_standby)
			panic ("no initial snapshot found in cfg.local_hot_standby mode");

		//
		// Ждём пока наш процесс не сможет захватить каталоги журналов
		// и снапшотов для записи начального снапшота
		//
		rcvr_lock ();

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
			say_into ("initial snapshot is done, retry local data loading ...");
		}
		else
		{
			say_warn ("unable to do initial snapshot, retry local data loading ...");
			fiber_sleep (1);
		}

		//
		// Особождаем захват каталогов
		//
		rcvr_unlock ();
	}

	//
	// Если мы запущены в режиме полного дубля для инстанса через его
	// локальные данные:
	//     * тестирование новой версии программы на предмет нормальной
	//       работы с имеющимися данными;
	//     * увеличение пропускной способности системы за счёт утилизации
	//       дополнительных процессорных ядер (у нас однопоточный сервер)
	//       для обслуживания запросов на выборку
	//
	// Недостатком такого режима является полный дубль данных в памяти
	//
	if (cfg.local_hot_standby)
	{
		//
		// Создаём глобальные объекты для загрузки записей из локального
		// журнала по мере их появления
		//
		g_hot_standby_reader = [[XLogReaderLocal alloc] init_wlog_with_lsn:lsn shard:SHARD_ID_UNDEFINED ssn:0];
		g_hot_standby_recovr = [[Recovery alloc] init];

		//
		// Запускаем наблюдение за локальными данными
		//
		// Здесь же будут загружены дополнительные данные, если они появились
		// пока мы запускались
		//
		[g_hot_standby_reader hot_standby:g_hot_standby_recovr timeout:0];
	}
	//
	// Если мы запущены в режиме полного дубля для инстанса через его feeder:
	//     * тестирование новой версии программы на предмет нормальной
	//       работы с имеющимися данными (в том числе и с предыдущими
	//       версиями журналов/снапшотов);
	//     * начальное развёртывание новой версии сервера;
	//     * горячее резервирование.
	//
	// Здесь не надо вводить дополнительный параметр конфигурации, достаточно
	// задания настроек для соединения с feeder'ом другого инстанса. Это уже
	// однозначно показывает, что мы являемся полной копией и не можем сами
	// становится лидером ни одного шарда
	//
	else if (const sockaddr_in* peer = peer_addr ("[[cfg.wal_feeder_addr]]", PORT_WAL_FEEDER))
	{
		//
		// Запускаем для записи локальный журнал, в него должны дублироваться
		// все(!!!) записи с другого инстанса, так как нам нужно сохранить
		// @a lsn в синхроне с ним
		//
		rcvr_run_wlog (lsn);

		//
		// Создаём глобальные объекты для загрузки записей с инстанса по
		// мере появления у него новых данных. Поскольку наш журнал полностью
		// синхронизирован с журналом инстанса, с которого выполняется закачка,
		// то используем наш локальный @a lsn для запроса новых данных
		//
		// FIXME: при реализации feeder'а учесть, что для версии 3 нужно
		//        отдавать все записи журнала, а для версий 1 и 2 - только
		//        те, которые привели к изменению состояния шардов, так
		//        как для RAFT режима репликации может оказаться, что
		//        записи нельзя выстроить в монотонную последовательность
		//        по @a ssn из-за откатов, а @a scn у нескольких записей
		//        может быть одинаковым. Совместимость фидера с пердыдущими
		//        версиями может потребоваться для downgrade системы
		//
		g_hot_standby_reader = [[XLogReaderRemote alloc] init_wlog_with_lsn:lsn shard:SHARD_ID_UNDEFINED ssn:0
																			peer:peer ver:cfg.wal_feeder_ver];
		g_hot_standby_recovr = [[Recovery alloc] init];

		//
		// Запускаем наблюдение за данными с другого инстанса. Одновременно
		// будут подгружены те данные с другого инстанса, которые в нём появились
		// после заданного @a lsn_local_last
		//
		// В режиме hot_standby нам будут присылаться управляющие записи
		// wlog_cut|TAG_SYS, так что можно на них ориентироваться, чтобы
		// сообщить шардам, что они могут начинать нормальную работу
		//
		// FIXME: а что будет, если данные другого инстанса не совместимы с
		//        нашими локальными? Могут же найтись админы-извращенцы. По
		//        идее в этом случае все наши шарды постепенно перейдут в
		//        невалидное состояние, а новые шарды (которых у нас не было)
		//        будут копией шардов с заданного инстанса. Но вообще это жопа,
		//        восстановиться после такого будет очень трудно, только полным
		//        сносом всех данных
		//
		[g_hot_standby_reader hot_standby:g_hot_standby_recovr timeout:0];
	}
	//
	// Иначе запускаемся для работы в нормальном режиме
	//
	else
	{
		//
		// Запускаем локальный журнал для сохранения данных
		//
		rcvr_run_wlog (lsn);

		//
		// Режим автоматической поддержки связи с фолловерами должен быть
		// обязательно задан, иначе фолловеры будут постоянно терять
		// связь с данным инстансом для тех шардов, лидером которых он
		// является
		//
		fiber_create ("rcvr/nop_hb", rcvr_nop_hb_writer, cfg.nop_hb_delay);

		//
		// Если задан режим сверки контрольных сумм, то запускаем нить
		// сброса накопленных контрольных сумм для лидеров шардов в журнал
		//
		// FIXME: надо как-то указать, что отключать данный параметр
		//        конфигурации надо очень осторожно, так как на нём
		//        завязан контроль целостности. Лучше вообще его не
		//        отключать, а использовать cfg.ignore_run_crc, чтобы
		//        не проверять накопительную контрольную сумму
		//
		if (cfg.run_crc_delay > 0)
			fiber_create ("rcvr/run_crc", rcvr_run_crc_writer, cfg.run_crc_delay);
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
		Raft* shard = g_shards[i].shard;
		if (shard)
			[shard run];
	}

	//
	// Запускаем пользовательскую функцию, которая должна отработать после
	// полного запуска данной подсистемы. Она должна выполнить настройку
	// сервисов обслуживания входящих соединений
	//
	// Мы не можем сделать это сами, так как не знаем что за сервисы будут
	// регистрироваться и где
	//
	// FIXME: здесь модули могут проверить, поднялись или нет нужные для их
	//        работы шарды и если нет, то поднять их и настроить, если очень
	//        надо. Для этого, правда нужно дать возможность создавать шарды
	//        из внешнего кода (например таким образом могут создавать нулевые
	//        шарды Box и Memcached. Box так же может загрузить в него начальную
	//        структуру из cfg.object_space)
	//
	finalize (data);

	//
	// В режиме мультишардинга, если до этого на инстансе не было локальных
	// данных, мы здесь запустимся без шардов вообще. В этом случае данный
	// инстанс будет ждать прихода UDP-сообщений от мастеров шардов на других
	// инстансах, чтобы загрузить те шарды, для которых он является репликой
	// либо команд от администратора по созданию новых шардов, если он является
	// мастером
	//
}

//
// FIXME: перепроверить всё, что связано с версиями и параметрами конфигурации
//
void
rcvr_run (void (*_finalize) (void*), void* _data)
{
	//
	// Первый модуль должен быть и должен определять функцию create,
	// которая возвращает id<Executor> для заданного id<Shard>
	//
	assert (module (NULL) && module (NULL)->create);

	//
	// Период сброса NOP-команд в журнал для шардов должен быть определён
	// обязательно если только нас не запустили в режиме local/remote hot
	// standby
	//
	if (!(cfg.local_hot_standby || cfg.wal_feeder_addr) && (cfg.nop_hb_delay <= 0))
		panic ("cfg.nop_hb_delay must be > 0");

	//
	// Предупреждаем об отключении сброса накопленных контрольных сумм
	// в журнал
	//
	if (cfg.run_crc_delay <= 0)
		say_warn ("run_crc is disabled! Check what do you mean. Use cfg.ignore_run_crc "
				  "if you don't want to check run_crc");

	//
	// Если мы запускаемся в мультишардинговом режиме, то проверяем
	// задание обязательных параметров конфигурации
	//
	// FIXME: подумать, можно ли данные параметры не указывать для режимов
	//        local/remote hot standby
	//
	if (!cfg.hostname)
		panic ("cfg.hostname is missing");
	if (!cfg.peer || !cfg.peer[0])
		panic ("cfg.peer must be defined");

	//
	// Инициализируем глобальные переменные
	//
	mbox_init (&g_run_crc_mbox);
	mbox_init (&g_rt_notify_mbox);
	ev_init (&g_snapshot_timer, rcvr_pending_snapshot_run);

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

	m_ssn_last = 0;
}

-(id)
free
{
	return [super free];
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(int)_source;
{
	assert ((_row->shard_id < MAX_SHARDS) || ((_row->tag == wlog_cut|TAG_SYS) && (_row->shard_id == SHARD_ID_UNDEFINED)));

	//
	// Это локальные данные из снапшотов и журналов, здесь не может
	// быть команд
	//
	assert (_row->tag&TAG_TYPE_MASK != TAG_SYS);

	//
	// Начальная запись снапшота
	//
	if (_row->tag == snap_initial|TAG_SNAP)
	{
		//
		// Вся конвертация файлов предыдущих версий должна выполняться в
		// log_io_xlog и здесь мы должны получать только корректные данные
		//
		assert ((_row->shard_id == SHARD_ID_UNDEFINED) && (_row->scn == 0) && (_row->ssn == 1));
		assert ((_row->len == sizeof (u8)) && (*(u8*)_row->data == 1));

		m_ssn_last = _row->ssn;

		//
		// Данную запись никто больше не обрабатывает
		//
		return _row;
	}

	//
	// Контроль целостности снапшота
	//
	if (_row->tag&TAG_TYPE_MASK == TAG_SNAP)
	{
		if (_row->ssn != (m_ssn_last + 1))
			panic ("snapshot unrecoverable error found: row ssn == %"PRIu64" but must be %"PRIu64, _row->ssn, m_ssn_last + 1);
	}

	m_ssn_last = _row->ssn;

	//
	// Финальная запись снапшота
	//
	if (_row->tag == snap_final|TAG_SNAP)
	{
		static const char END[] = "END";

		//
		// Вся конвертация файлов предыдущих версий должна выполняться в
		// log_io_xlog и здесь мы должны получать только корректные данные
		//
		assert ((_row->shard_id == SHARD_ID_UNDEFINED) && (_row->scn == 0));
		assert ((_row->len == sizeof (END)) && (_row->data[sizeof (END) - 1] == '\0') && (strcmp (END, _row->data) == 0));

		//
		// Данную запись никто больше не обрабатывает
		//
		return _row;
	}

	//
	// Если завершена загрузка журнала с другого инстанса или локального журнала
	//
	if (_row->tag == wlog_cut|TAG_WLOG)
	{
		//
		// Если мы находимся в режиме local/remote hot standby, то рассылаем
		// сообщение о завершении загрузки журнала всем созданным шардам
		//
		// В нормальном режиме команду о завершении загрузки журналов будут
		// генерировать для себя сами шарды
		//
		if (g_hot_standby_reader)
		{
			assert ([g_hot_standby_reader source] == _source);
			for (u16 i = 0; i < MAX_SHARDS; ++i)
			{
				if (g_shards[i].shard && ![g_shards[i].shard recover_row:_row source:_source])
					panic ("%s: can't handle wlog_cut|TAG_SYS", __func__);
			}
		}

		//
		// Все сообщения wlog_cut|TAG_SYS "проглатываем", чтобы не дёргать шарды
		// лишний раз
		//
		return row;
	}

	//
	// Шард, к которому будет применяться запись
	//
	id<Shard> shard = g_shards[_row->shard_id].shard;

	//
	// Команда создания шарда в снапшоте или журнале
	//
	if (_row->tag&TAG_MASK == shard_create)
	{
		//
		// Шарда здесь быть не может
		//
		assert (!shard);

		//
		// Проверяем, что запись имеет блок данных достаточного размера
		//
		assert ((_row->len >= sizeof (struct shard_op)) && (_row->len >= sop_size (_row->data)));

		//
		// Конфигурация шарда из записи
		//
		struct shard_op* sop = (struct shard_op*)_row->data;

		//
		// Полную валидацию конфигурации шарда из записи не делаем, так как
		// она может не соответствовать текущей конфигурации инстанса
		//
		assert (sop->peers_crc == 0);

		//
		// Создаём шард с заданной конфигурацией в таблице шардов
		//
		// Шард создаём всегда, так как даже если его конфигурация не соответствует
		// текущей конфигурации инстанса дальнейшие shard_alter записи могут её
		// скорректировать и нам нужно продолжить загрузку. Окончательно решить
		// корректна конфигурация или нет можно только после полной загрузки всех
		// имеющихся по шарду данных во всём кластере!
		//
		shard = rcvr_shard_create (_row->shard_id, sop);

		//
		// Сама команда создания будет передана шарду для возможной
		// дополнительной донастройки и смены состояния
		//
	}

	//
	// Передаём шарду запись для обработки
	//
	assert (shard);
	return [shard recover_row:_row source:_source];
}
@end

register_source ()
