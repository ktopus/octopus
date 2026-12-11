/**
 * @file
 * @brief Модуль управления работой шардов
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <cfg/defs.h>

#include <ctype.h>
#include <sys/stat.h>
#include <sys/prctl.h>
#include <fcntl.h>

#include <sys/resource.h>
#include <sched.h>

#include <util.h>
#include <palloc.h>
#include <salloc.h>
#include <say.h>
#include <vbuf.h>
#include <graphite.h>

#ifdef CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#include <net.h>
#include <net_egress_iproto.h>

#include <log_io.h>
#include <log_io_wlog.h>
#include <log_io_reader.h>
#include <log_io_slocker.h>
#include <log_io_raft.h>
#include <log_io_notify.h>
#include <log_io_rpool.h>

#include "log_io_recovery.h"

/**
 * @brief Соединение с лидером для заданной очереди
 */
struct Queue
{
	/**
	 * @brief Соединение с лидером шарда для очереди
	 *
	 * Данное соединение открывается при необходимости и закрывается при
	 * простое.
	 */
	struct net_egress_iproto* leader;

	/**
	 * @brief Время последнего использования соединения
	 */
	ev_tstamp used;
};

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
	 * @brief ВременнАя отметка (force after), после которой, но не ранее, будет
	 *        выполнена запись подтверждающего NOP
	 *
	 * Установка данной отметки так же блокирует генерацию NOP HB до истечения
	 * заданного времени. После того, как будет сгенерирован подтверждающий
	 * NOP и сброшена данная отметка генерация NOP HB продолжится в обычном
	 * режиме.
	 */
	ev_tstamp faf;

	/**
	 * @brief Время, когда была сохранена последняя запись
	 *
	 * Если таких записей долго не было, то генерируется NOP.
	 */
	ev_tstamp tm;

	/**
	 * @brief Для шарда запущен fiber сохранения NOP
	 *
	 * Нужно, чтобы не запускать лишние fibers, пока не завершили работу
	 * предыдущие.
	 */
	Fiber* npw;

	/**
	 * @brief Для шарда запланирована рассылка UDP-сообщений, время которой
	 *        еще не подошло
	 */
	Fiber* notify;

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
	 * @brief Идентификатор лидера для данного шарда
	 */
	u8 peer;

	/**
	 * @brief Время прихода последнего UDP-сообщения от лидера
	 *
	 * Используется для принятия решения о возможности проксирования запросов.
	 */
	ev_tstamp leader_alive;

	/**
	 * @brief Актуальное число голосов, собранных лидером
	 *
	 * Присылается число голосов, собранных для последней закоммиченной записи
	 * на лидере на момент отправки UDP-сообщения.
	 */
	u8 votes;

	/**
	 * @brief Набор соединений для очередей PRIMARY/SECONDARY/TERTIARY
	 *
	 * ВНИМАНИЕ!!! код очереди является индексом в данном массиве.
	 */
	struct Queue queues[3];

	/**
	 * @brief Статистика по проксированию запросов для данного шарда
	 */
	int proxy_statbase;

	/**
	 * @brief Признак блокировки создания данного шарда
	 */
	bool disabled;
};

/**
 * @brief Глобальная таблица шардов
 */
static struct Route g_shards[MAX_SHARDS] = {};

/**
 * @brief Загрузчик данных
 */
static struct RPoolReader g_rcvr_hot_standby = {NULL, nil};

/**
 * @brief Признак начальной загрузки
 */
static bool g_rcvr_startup = true;

/**
 * @brief Признак захвата блокировок каталогов
 */
static bool g_rcvr_dirs_lock_acquired = false;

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
 * @brief @a lsn последнего сброшенного снапшота
 */
static u64 g_snapshot_lsn = 0;

/**
 * @brief Нить сброса снапшота
 */
static Fiber* g_snapshot_is_run = nil;

/**
 * @brief Статус результата сброса последнего снапшота
 *
 * Когда снапшот запущен это поле отражает результат сброса предыдущего
 * снапшота.
 */
static int g_snapshot_status = 0;

/**
 * @brief Общее число запущенных снапшотов
 */
static u64 g_snapshot_count = 0;

/**
 * @brief Глобальный список свободных нитей (LIFO) для записи HB NOP
 *
 * Список глобальный, так как общее число таких нитей должно быть
 * контролируемым и не должно превышать относительно небольшое заданное
 * число иначе могут возникнуть проблемы с ресурсами.
 *
 * То, что нити всегда добавляют себя в начало списка свободных гарантирует,
 * что их всегда будет минимально необходимое количество, так как неиспользуемые
 * нити будут вытесняться в конец списка и завершаться по таймеру простоя.
 */
static WorkerList g_nop_hb_workers = SLIST_HEAD_INITIALIZER (g_nop_hb_workers);

/**
 * @brief Глобальное общее число запущенных нитей для записи NOP HB
 *
 * Здесь учитываются все нити --- и свободные и в работе. Это позволяет
 * контролировать число запущенных нитей. Глобальным данное число является
 * по тем же соображениям, что и список свободных нитей для записи NOP HB.
 */
static int g_nop_hb_workers_count = 0;

/**
 * @brief Синхронизатор нити генерации NOP сообщений и нитей их записи в журнал
 */
static cond g_nop_hb_workers_sync = COND_INITIALIZER (g_nop_hb_workers_sync);

/**
 * @name Сервисы для приёма @a iproto запросов
 */
/** @{*/
static net_service_iproto_sharded* g_rcvr_primary   = nil;
static net_service_iproto_sharded* g_rcvr_secondary = nil;
static net_service_iproto_sharded* g_rcvr_tertiary = nil;
/** @}*/

/**
 * @brief Принудительное сохранение начального снапшота
 */
bool g_rcvr_force_storage_initialization = false;

/**
 * @brief Текущая версия протокола управления шардами
 */
static const u8 g_rcvr_version = 2;

/**
 * @brief Вывести информацию о шарде из таблицы в заданный буфер
 */
static void
rcvr_route_info (struct vbuf* _out, u16 _sid, u8 _ind)
{
	assert (_out && (_sid < MAX_SHARDS));

	id<Shard>   shard = rcvr_shard (_sid);
	const char* ind   = indent (_ind, IFMT_YAML);

	if (shard)
		vbuf_printf (_out, "%srefs: %d"CRLF, ind, [shard refs]);
	vbuf_printf (_out, "%sstate: ", ind);
	if (shard && ![shard executor])
		vbuf_append_lit (_out, "'DUMMY'");
	else if (shard)
		vbuf_printf (_out, "'%s'", shard_state_a ([[shard executor] state]));
	else
		vbuf_append_lit (_out, "'NOT LOCAL SHARD'");
	vbuf_append_lit (_out, CRLF);

	//
	// Частота рассылки UDP-сообщений (нужно поддерживать в синхронизации
	// с rcvr_udp_notify)
	//
	double udp_delay = cfg.nop_hb_delay/2;
	if (udp_delay < 0.5)
		udp_delay = 0.5;

	//
	// Дедлайн отсутствия сообщений от лидера
	//
	ev_tstamp deadline = ev_now () - leader_timeout ();

	//
	// Если актуален идентификатор лидера
	//
	if (rcvr_leader_id (_sid))
	{
		//
		// Информация о лидере
		//
		const char* peer_name = cfg_peer_name (rcvr_leader_id (_sid));
		const struct octopus_cfg_peer* peer_cfg = NULL;
		if (peer_name)
			peer_cfg = cfg_peer_by_name (peer_name);

		//
		// Если информация о лидере ещё актуальна
		//
		if (rcvr_leader_alive (_sid) > deadline)
		{
			//
			// Если у нас нет локального шарда или у локального шарда нет объекта
			// состояния или объект состояния не находится в валидном состоянии,
			// то перенаправляем на лидер все запросы
			//
			if (!shard || ![shard executor] || ([[shard executor] state] != SHARD_STATE_VALID_D))
				vbuf_printf (_out, "%sproxy: 'ALL'"CRLF, ind);
			//
			// Если и с лидером все хорошо и с нашей репликой все хорошо, то перенаправляем
			// на лидер только запросы модификации данных, а выборки делаем локально
			//
			else
				vbuf_printf (_out, "%sproxy: 'UPDATE'"CRLF, ind);

			vbuf_printf (_out, "%sproxy_to: '%s/%s'"CRLF, ind, peer_name ?: "unk",
						 peer_cfg ? peer_cfg->addr : "unk");
		}
		//
		// Между моментом, когда мы перестали проксировать запросы и временем
		// "официального" пропадания лидера может быть временной зазор, который
		// мы обозначаем состоянием STALE
		//
		else
		{
			vbuf_printf (_out, "%sproxy: 'STALE'"CRLF, ind);
			vbuf_printf (_out, "%sproxy_to: '%s/%s'"CRLF, ind, peer_name ?: "unk",
						 peer_cfg ? peer_cfg->addr : "unk");
		}
	}
	//
	// В случае проблем с лидером все запросы обрабатываем локально, даже
	// если не можем. Лучше внятно сообщить об ошибке
	//
	else
	{
		vbuf_printf (_out, "%sproxy: 'NOTHING'"CRLF, ind);
	}
}

net_service_iproto_sharded*
rcvr_primary ()
{
	return g_rcvr_primary;
}

net_service_iproto_sharded*
rcvr_secondary ()
{
	return g_rcvr_secondary;
}

net_service_iproto_sharded*
rcvr_tertiary ()
{
	return g_rcvr_tertiary;
}

const struct wlog_state*
rcvr_wstate ()
{
	//
	// Если запущен журнал сохранения записей, то берём состояние у него
	//
	// Это наиболее частый режим работы, поэтому проверяем его первым.
	// Здесь же закрывается и работа в режиме remote hot standby, так
	// как загруженные с другого инстанса записи сохраняются локально
	// в этом же журнале
	//
	if (g_wlog)
		return [g_wlog wstate];

	//
	// Если журнал не запущен, но запущен загрузчик записей из локального
	// журнала, то берём состояние у него. Это нормальный режим работы, хотя
	// и менее частый, чем предыдущий, поэтому проверяем его следующим
	//
	if (g_rcvr_hot_standby.reader)
		return [g_rcvr_hot_standby.reader wstate];

	//
	// Если состояние локального журнала определить невозможно, то
	// возвращаем NULL. Для такого состояния можно сбросить только
	// начальный снапшот с фиксированным начальным состоянием
	//
	return NULL;
}

/**
 * @brief Сохранить снапшот
 *
 * Данная функция работает в синхронном режиме для того, чтобы гарантировать
 * неизменность состояния шардов во время сохранения снапшота.
 */
static int
rcvr_snapshot_write (const struct wlog_state* _wstate)
{
	assert (_wstate && (_wstate->lsn > 0));
	say_info ("%s: lsn:%"PRIu64, __func__, _wstate->lsn);

	//
	// Распределяем состояние журнала для сохранения снапшота в памяти
	// и инициализируем его неопределёнными значениями состояний шардов
	//
	struct wlog_state* wstate = p0alloc (fiber->pool, sizeof (*_wstate));
	//
	// ... устанавливаем для него LSN, соответствующий состоянию журнала
	//
	wstate->lsn = _wstate->lsn;

	//
	// Устанавливаем значения SCN состояния журнала в значения SCN шардов
	// в памяти. Это необходимо поскольку состояние журнала может опережать
	// состояние шардов в памяти, так как записи в журнале могут сохраняться
	// быстрее чем будет выполнен сбор кворума и если в этом момент запустится
	// сохранение снапшота, то состояние журнала опередит состояние шарда в
	// памяти
	//
	// На самом деле ничего страшного при расхождении заголовка и внутреннего
	// содержания снапшота в принципе не должно происходить, так как связывание
	// снапшота и журнала выполняется по состоянию шардов, загруженных из снапшота,
	// в не его заголовку, однако в некотором количестве случаев админы всё же
	// могут некорректно удалить лишние файлы журнала, так как они будут, как
	// правило, ориентироваться на заголовки, а не внутреннее содержание файлов.
	// Да и с точки зрения чистоты данных лучше, чтобы заголовок соответствовал
	// содержанию
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = rcvr_shard (i);
		if (shard)
			wstate->scn[i] = [shard scn];
	}

	//
	// Открываем файл для сохранения снапшота в синхронном режиме с учётом
	// ограничения на скорость записи данных на диск
	//
	XLog* snap = xdir_open_for_write (g_snap_dir, XLOG_MODE_SYNC,
									  cfg.snap_io_rate_limit, wstate);
	if (!snap)
	{
		say_error ("%s: can't open snap file for writing", __func__);
		return -1;
	}

	//
	// Сообщаем о начале сохранения снапшота в файл с именем
	// <_wstate->lsn>.snap.inprogress
	//
	say_info ("%s: saving snapshot into '%s'", __func__, xlog_filename (snap));

	//
	// Счётчик для сквозной нумерации записей в снапшоте
	//
	u64 snap_ssn = 0;

	//
	// Пишем начальную запись снапшота (версия 1 - без общего количества
	// записей и дополнительных флагов, как это было в версии 0). Так же
	// поменялся тип тэга
	//
	u8 ver = 1;
	if (!xlog_append (snap, SHARD_ID_UNDEFINED, 0, ++snap_ssn,
					  snap_initial|TAG_TYPE_SNAP, sizeof (ver), &ver))
	{
		say_error ("%s: unable write snapshot initial row", __func__);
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
	if (!xlog_append (snap, SHARD_ID_UNDEFINED, 0, ++snap_ssn,
					  snap_final|TAG_TYPE_SNAP, sizeof (NO_DATA), &NO_DATA))
	{
		say_error ("%s: unable write snapshot final row", __func__);
		return -1;
	}

	//
	// Сами пишем метку конца файла
	//
	if (xlog_write_eof_mark (snap) < 0)
	{
		say_syserror ("%s: snap close failed",  __func__);
		return -1;
	}

	//
	// Гарантируем, что данные сохранятся на диске
	//
	if (xlog_sync (snap) < 0)
	{
		say_syserror ("%s: snap flush failed", __func__);
		return -1;
	}

	//
	// После гарантированной фиксации снапшота на диске переименовываем
	// файл в <_wstate->lsn>.snap. Теперь он доступен для чтения
	//
	if (xlog_inprogress_rename (snap) < 0)
	{
		say_syserror ("%s: snap inprogress rename failed", __func__);
		return -1;
	}

	//
	// Явно закрываем файл, чтобы xlog_free не пытался записать маркер
	// конца файла, мы его уже записали
	//
	if (xlog_close (snap) < 0)
	{
		say_syserror ("%s: can't close snap", __func__);
		return -1;
	}

	//
	// Сообщаем о сохранении снапшота в файл с именем <_wsatate->lsn>.snap
	// и удаляем дескриптор
	//
	say_info ("%s: snapshot was saved into '%s'", __func__, xlog_filename (snap));
	xlog_free (snap);

	say_info ("%s: done", __func__);
	return 0;
}

bool
rcvr_wlog_cut ()
{
	if (g_wlog)
	{
		struct wlog_pack pack;
		[g_wlog pack_prepare:&pack];
		[g_wlog pack_append:&pack row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS, 0, NULL, fiber->pool) len:0 data:NULL];
		const struct wlog_reply* reply = [g_wlog pack_submit:&pack];
		if (!reply || (reply->row_count != 1))
		{
			say_error ("%s: unable to cut wlog", __func__);
			return false;
		}
	}

	return true;
}

/**
 * @brief Проверить, возможен ли сброс снапшота
 *
 * Снапшот определяет текущее полное валидное состояние данного инстанса,
 * с которого возможен полноценный последующий перезапуск или передача
 * этого состояния на другие инстансы. Поэтому пока все шарды инстанса
 * не перейдут в полностью определённое состояние сброс снапшота запрещён
 * иначе можно породить очень трудно исправляемые проблемы не только на
 * данном инстансе, но и в целом в кластере.
 *
 * Если по каким-то причинам на инстансе образовался шард в состоянии
 * ошибки, то его придётся сначала с данного инстанса удалить средствами
 * администрирования и уже только потом сбросить снапшот.
 *
 * Если шард находится в состоянии загрузки данных, то необходимо сначала
 * дождаться того или иного окончания загрузки и только после этого писать
 * снапшот.
 *
 * @warning в режиме RAFT, когда идёт массированное добавление данных,
 *          scn шарда в памяти может быть больше scn шарда в журнале,
 *          так как команда shard_commit может сохраняться не на каждую
 *          запись в журнале, а сразу на пачку
 */
static bool
rcvr_ready4snapshot (const struct wlog_state* _wstate _unused_)
{
	u16 invalid = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = rcvr_shard (i);
		if (shard)
		{
			if (![shard executor] || ([[shard executor] state] != SHARD_STATE_VALID_D))
			{
				rcvr_shard_log (i, "shard in non valid state, retry snapshot later ...");
				++invalid;
			}
		}
	}

	return invalid == 0;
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
	//
	// Данная функция должна вызываться как отдельная тить
	//
	assert (fiber != sched);

	//
	// Пока идёт сброс снапшота новый процесс не запускаем
	//
	if (rcvr_snapshot_is_run ())
	{
		say_warn ("%s: snapshot in progress already ... retry later", __func__);
		return -1;
	}

	//
	// Текущее состояние журнала, которому соответствует снапшот. Здесь нужно
	// иметь в виду, что состояние шардов (scn), которое будет в нём сохранено,
	// может быть больше, чем соответствующие scn шарда в журнале. Однако в
	// заголовке снапшота мы пишем состояния шардов именно из журнала для того,
	// чтобы гарантировать правильное связывание снапшота с файлами журнала по
	// lsn и scn
	//
	const struct wlog_state* wstate = rcvr_wstate ();

	//
	// Если невозможно определить текущее состояние локального журнала,
	// то сохранить снапшот невозмножно
	//
	if (!wstate)
	{
		say_warn ("%s: local wlog state is not defined, snapshot is disabled", __func__);
		return -1;
	}

	//
	// Проверяем, что все шарды успешно работают и имеют полное состояние (если
	// хоть один шард ещё не загружен - бесполезно пытаться сохранить состояние
	// инстанса, оно будет неконсистентным)
	//
	if (!rcvr_ready4snapshot (wstate))
		return -1;

	//
	// Запоминаем текущий pid данного процесса
	//
	pid_t bfork = getpid ();

	//
	// Форкаемся для того, чтобы сохранять снапшот в отдельном процессе и не
	// блокировать основной
	//
	pid_t p = oct_fork ();
	switch (p)
	{
		//
		// Если форкнуться не удалось, то откладываем сохранение снапшота на
		// некоторое время
		//
		case -1:
			say_syserror ("%s: fork failed", __func__);
			return -1;

		//
		// Мы находимся в дочернем процессе (дампере), который и будет сохранять
		// снапшот
		//
		case 0:
			//
			// Настраиваем текущий fiber для вывода в лог
			//
			fiber->name = "dumper";
			title ("(%"PRIu32")", getppid ());

			//
			// Настраиваем завершение процесса сохранения снапшота вместе с
			// родительским процессом
			//
			int r = prctl (PR_SET_PDEATHSIG, SIGTERM);
			if (r < 0)
			{
				say_syserror ("%s: can't set PR_SET_PDEATHSIG to SIGTERM", __func__);
				_exit (errno);
			}
			//
			// Проверка на случай, если родительский процесс завершился раньше,
			// чем дочерний успел вызвать prctl и его присоединили к init
			//
			if (bfork != getppid ())
			{
				say_info ("%s: parent process gone, exiting", __func__);
				_exit (EXIT_FAILURE);
			}

			//
			// Максимально, хотя и очень грубо, освобождаем ресурсы. После
			// этого нельзя отдавать управление циклу обработки событий
			// обратно. Процедура должна завершаться только через _exit
			//
			fiber_cleanup_all (true);
			palloc_gc (true);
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

				if (sched_setaffinity (0, sizeof (mask), &mask) < 0)
					say_error ("can't set snapper sched affinity with %s",
							   cfg.snapper_sched_affinity);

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
				if (res < 0)
					say_syserror ("failed to set priority (%d), reason:",
								  cfg.snapper_proc_priority);
				else
					say_info ("set snapper process priority to %d",
							  cfg.snapper_proc_priority);
			}

			//
			// Выполняем сброс снапшота на диск в синхронном (!!!) режиме
			//
			r = rcvr_snapshot_write (wstate);

#ifdef COVERAGE
			__gcov_flush ();
#endif
			//
			// Завершаем дочений процесс
			//
			_exit ((r != 0) ? errno : 0);

		//
		// Родительский процесс, который запустил форк
		//
		default:
			//
			// Подвешиваем текущий fiber на ожидании завершения дочернего
			// процесса (именно поэтому данную функцию надо запускать в
			// отдельном fiber, иначе заблокируется вся работа основного
			// процесса)
			//
			g_snapshot_is_run = fiber;
			@try
			{
				g_snapshot_status = fiber_wait4child (p);
				if (g_snapshot_status == EXIT_SUCCESS)
					g_snapshot_lsn = wstate->lsn;
			}
			@catch (id w)
			{
				say_warn ("%s: fiber_wait4child aborted by %s", __func__,
						  ((ev_watcher*)w)->cb_src);
				g_snapshot_status = -1;
			}
			@finally
			{
				g_snapshot_is_run = nil;
				++g_snapshot_count;
			}
			return g_snapshot_status;
	}
}

/**
 * @brief Запуск сброса отложенного снапшота
 */
static void
rcvr_pending_snapshot_run ()
{
	//
	// Если ещё не сброшен начальный снапшот или снапшот уже сохраняется или
	// с предыдущего снапшота не было сделано ни одной записи в журнал, то
	// откладываем запуск сброса снапшота ещё на какое-то время
	//
	// Фактически мы здесь ждём пока завершится сохранение предыдущего снапшота
	// и сменится lsn для записи нового, чтобы не получилось конфликта по именам
	// файлов снапшотов
	//
	if (!rcvr_wstate () || rcvr_snapshot_is_run () || (rcvr_wstate ()->lsn == g_snapshot_lsn))
	{
		if (!rcvr_snapshot_request ())
			say_warn ("%s: can't request snapshot, check mode, shards state and request it again ...",
					  __func__);
		return;
	}

	//
	// Запускаем создание снапшота в отдельной нити, так как он "подвесит"
	// запустивший его fiber, а нам здесь нужно, чтобы сновной цикл обработки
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
	//
	// Если не запущена запись в локальный журнал то сбросить снапшот нельзя,
	// так как это часть локального журнала. Такое происходит либо в режиме
	// начальной загрузки либо в режиме local hot standby. Если журнал был
	// запущен, то он уже никогда не оставливается, поэтому по поводу задержки
	// запуска сохранения снапшота относительно проверки можно не беспокоиться
	//
	if (!g_wlog)
	{
		say_warn ("%s: can't request shapshot, wlog is not running", __func__);
		return false;
	}

	//
	// Задержку для сброса снапшота выставляем в 1.5*nop_hb_delay чтобы
	// гарантировать, что все шарды (включая находящиеся в режиме фолловера)
	// получат по новой записи и в заголовок снапшота запишутся новые @a scn,
	// соответствующие ближайшему созданному файлу журнала. Таким образом мы
	// обеспечиваем минимальное количество сканируемых файлов при загрузке
	// журнала начиная со снапшота
	//
	ev_tstamp delay = 1.5*cfg.nop_hb_delay;

	//
	// Если снапшот уже был запрошен, то переставляем его сброс на новое время
	//
	ev_timer_stop (&g_snapshot_timer);
	ev_timer_set (&g_snapshot_timer, delay, 0.0);
	ev_timer_start (&g_snapshot_timer);

	say_info ("%s: snapshot requested, it will be saved after %.3f seconds",
			  __func__, delay);
	return true;
}

int
rcvr_mode ()
{
	//
	// Если не сброшен флаг начальной загрузки, то это всегда STARTUP
	//
	if (g_rcvr_startup)
		return RCVR_MODE_STARTUP;

	//
	// Если флаг начальной загрузки сброшен и при этом захвачены каталоги
	// журнала но сам журнал ещё не запущен, то это тоже STARTUP (грузим
	// локальные данные, но после загрузки гарантировано перейдём в нормальный
	// режим работы)
	//
	if (g_rcvr_dirs_lock_acquired && !g_wlog)
		return RCVR_MODE_STARTUP;

	//
	// Здесь либо не захвачены каталоги либо есть журнал и при этом запущен
	// процесс загрузки данных из локального журнала или с другого инстанса.
	// Это всегда означает режим STANDBY или STANDBY/BEHOLDER
	//
	if (g_rcvr_hot_standby.reader)
	{
		if (primary_pid_locked ())
			return ([g_rcvr_hot_standby.reader source] == SHARD_ROW_LOCAL) ?
						RCVR_MODE_STANDBY_LOCAL : RCVR_MODE_STANDBY_REMOTE;

		return RCVR_MODE_STANDBY_BEHOLDER;
	}

	//
	// Во всех остальных случаях это нормальный режим работы (есть журнал
	// и захвачены каталоги)
	//
	assert (g_wlog);
	return RCVR_MODE_PRIMARY;
}

/**
 * @brief Режим работы в текстовом представлении
 */
const char*
rcvr_mode_a (int _mode)
{
	switch (_mode)
	{
		case RCVR_MODE_STARTUP:
			return "startup";

		case RCVR_MODE_PRIMARY:
			return "primary";

		case RCVR_MODE_STANDBY_LOCAL:
			return "standby/local";

		case RCVR_MODE_STANDBY_REMOTE:
			return "standby/remote";

		case RCVR_MODE_STANDBY_BEHOLDER:
			return "standby/beholder";
	}

	return "unknown";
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

u8
rcvr_leader_id (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	return g_shards[_sid].peer;
}

ev_tstamp
rcvr_leader_alive (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	return g_shards[_sid].leader_alive;
}

u8
rcvr_leader_votes (u16 _sid, u8 _votes)
{
	assert (_sid < MAX_SHARDS);
	assert (MAX_SHARD_PEERS < ((u8)-1));

	u8 votes = g_shards[_sid].votes;
	if (_votes <= MAX_SHARD_PEERS)
		g_shards[_sid].votes = _votes;
	return votes;
}

net_egress_iproto*
rcvr_leader_egress (u16 _sid, enum PortType _ptype)
{
	assert (_sid < MAX_SHARDS);
	assert ((_ptype == PORT_PRIMARY) || (_ptype == PORT_SECONDARY) || (_ptype == PORT_TERTIARY));

	//
	// Дедлайн отсутствия сообщений от лидера
	//
	ev_tstamp deadline = ev_now () - leader_timeout ();

	//
	// Если лидер живой, но соединение с ним ещё не установлено, то устанавливаем
	// его
	//
	if (g_shards[_sid].peer && (g_shards[_sid].leader_alive > deadline) && !g_shards[_sid].queues[_ptype].leader)
		g_shards[_sid].queues[_ptype].leader = net_egress_iproto_connect (peer_addr (cfg_peer_name (g_shards[_sid].peer), _ptype));

	//
	// Отмечаем время запроса соединения и возвращаем то, что есть
	//
	g_shards[_sid].queues[_ptype].used = ev_now ();
	return g_shards[_sid].queues[_ptype].leader;
}

void
rcvr_proxy_stat (u16 _sid, const struct stat_name* _name, double _value)
{
	assert (_sid < MAX_SHARDS);
	assert (_name);

	if (g_shards[_sid].proxy_statbase > -1)
		stat_sum_fastnamed (g_shards[_sid].proxy_statbase, _name, _value);
}

void
rcvr_leader_close (u16 _sid)
{
	assert (_sid < MAX_SHARDS);

	struct Route* route = &g_shards[_sid];

	route->peer         = 0;
	route->leader_alive = ev_now ();
	route->votes        = 0;

	if (route->proxy_statbase > -1)
		stat_unregister (route->proxy_statbase);
	route->proxy_statbase = -1;

	for (int q = 0; q < nelem (route->queues); ++q)
	{
		if (route->queues[q].leader)
			[route->queues[q].leader release];
		route->queues[q].leader = nil;
	}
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
	g_shards[_sid].faf   = 0.0;
	g_shards[_sid].tm    = 0.0;
}

ev_tstamp
rcvr_shard_faf (u16 _sid, ev_tstamp _tm)
{
	assert (_sid < MAX_SHARDS);

	ev_tstamp tm = g_shards[_sid].faf;
	if (_tm >= 0.0)
		g_shards[_sid].faf = _tm;
	return tm;
}

ev_tstamp
rcvr_shard_tm (u16 _sid, ev_tstamp _tm)
{
	assert (_sid < MAX_SHARDS);

	ev_tstamp tm = g_shards[_sid].tm;
	if (_tm >= 0.0)
		g_shards[_sid].tm = _tm;
	return tm;
}

bool
rcvr_wait4alter (u16 _sid, bool _rw)
{
	assert (_sid < MAX_SHARDS);

	//
	// Ждём максимум 3*nop_submit_delay. Данная задержка должна быть больше,
	// чем максимальная задержка рассылки подтверждения конфигурации заданная
	// в raft_as_leader иначе можно не успеть разослать подтверждения
	//
	ev_tstamp deadline = ev_now () + 3*cfg.nop_submit_delay;

	//
	// Если шард не существует, то и ждать нечего, разрешаем обработку запроса
	// (важно для команд создания шарда). Проверять надо каждый раз перед
	// другими проверками, так как шард мог быть удалён в период ожидания
	//
	for (id<Shard> shard = rcvr_shard (_sid); shard; shard = rcvr_shard (_sid))
	{
		//
		// Если последней закоммиченной командой не является команда изменения
		// конфигурации, то ничего ждать не нужно, чтобы не нарушился механизм
		// распараллеливание выполнения запросов. Иначе получится, что на каждую
		// команду мы будем ждать генерацию подтверждающего NOP
		//
		// Сначала проверяем данное условие, так как оно будет выполняться
		// намного чаще, чем остальные и соответственно всё будет работать
		// немного быстрее
		//
		// FIXME: для скорости проверки прибито к Raft реализации шарда чтобы
		//        избежать вызова виртуальных методов. Благо у нас пока других
		//        реализаций нет
		//
		if (raft_committed (shard, NULL) != (shard_alter|TAG_TYPE_XLOG))
			break;

		//
		// Если данный инстанс не является лидером шарда, то дожидаться нечего
		//
		// FIXME: для скорости проверки прибито к Raft реализации шарда чтобы
		//        избежать вызова виртуальных методов. Благо у нас пока других
		//        реализаций нет
		//
		if (!raft_is_writeable (shard))
			break;

		//
		// Если шард доступен (YES) или находится в неопределённом состоянии
		// (UNDEFINED), то ничего не ждём
		//
		// Проверять дополнительно на режим POR/RAFT нет смысла, так как такая
		// проверка полностью перекрывается проверкой на availability
		//
		// Поскольку данная проверка будет выполняться только когда текущей
		// командой является shard_alter, а это достаточно редкая ситуация,
		// то здесь оставляем вызов виртуального метода
		//
		if ([shard availability] != SHARD_AVAILABILITY_NO)
			break;

		//
		// Проверяем, что время ожидания вышло. Эту проверку ставим последней,
		// чтобы у нас был ещё один шанс всё же дождаться подтверждения перед
		// возвратом ошибки
		//
		if (deadline < ev_now ())
			return false;

		//
		// Между повторными проверками ждём либо до истечения таймаута, либо
		// в течении четверти периода генерации подтверждающего NOP. В принципе
		// можно проверять и ещё чаще, но особого смысла в этом нет, только жечь
		// процессорное время. Можно проверять и реже (но не реже чем раз в
		// nop_submit_delay), однако это увеличивает среднюю задержку выполнения
		// запроса клиента
		//
		// Перед fiber_sleep необходимо разблокировать шард, чтобы дать работать
		// нитям, которые параллельно захватывают шард. Если этого не делать, то
		// в случае если до записи подтверждающего nop вклинится запрос с блокировкой
		// на запись, то все нити подвиснут до истечения таймаута на подтверждение
		// конфигурации. После fiber_sleep снова блокируем шард в том же режиме
		//
		if (_rw)
			wunlock (rcvr_lock (_sid));
		else
			runlock (rcvr_lock (_sid));
		int r = fiber_sleep (cfg.nop_submit_delay/4);
		if (_rw)
			wlock (rcvr_lock (_sid));
		else
			rlock (rcvr_lock (_sid));

		//
		// Ожидание прервали тем или иным образом и установить состояние
		// конфигурации невозможно
		//
		if (r < 0)
			return false;
	}

	//
	// Конфигурация валидна, подтверждена и данные шарда могут быть
	// локально модифицированы
	//
	return true;
}

void
rcvr_shard_log (u16 _sid, const char* _msg)
{
	assert (_sid < MAX_SHARDS);

	id<Shard> s = rcvr_shard (_sid);
	if (!s)
	{
		say_info ("shard[%"PRIu16"]/none => %s", _sid, _msg);
	}
	else if (![s executor])
	{
		say_info ("shard[%"PRIu16"]/stub => %s", _sid, _msg);
	}
	else
	{
		struct vbuf peers;
		vbuf_rwpool (&peers, fiber->pool);
		for (int i = 0; i < [s peers_count]; ++i)
		{
			if (i > 0)
				vbuf_append_lit (&peers, ",");

			const char* peer = cfg_peer_name ([s peer:i]);
			vbuf_append_lit (&peers, peer ?: "UNKNOWN");
		}

		say_info ("shard[%"PRIu16"]/(state:%s, peers=[%.*s]) => %s", _sid,
				  shard_state_a ([[s executor] state]), vbuf_len (&peers),
				  (const char*)peers.ptr, _msg);
	}
}

void
rcvr_shard_info (struct vbuf* _out)
{
	vbuf_printf (_out, "shards:" CRLF);

	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (g_shards[i].shard || g_shards[i].peer)
		{
			vbuf_printf (_out, "  - shard: %"PRIu16 CRLF, i);
			rcvr_route_info (_out, i, 2);
		}
	}
}

/**
 * @brief Расчёт ранга инстанса на основе рангов шардов
 */
static double
rcvr_rank ()
{
	//
	// Начальные ранги без остановки инстанса (rank0) и
	// с остановкой инстанса (rank1). Считаем их раздельно
	// по всем шардам
	//
	double rank0 = 100.0;
	double rank1 = 100.0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (g_shards[i].shard)
		{
			double r = [g_shards[i].shard rank];

			//
			// Собираем ранги для двух вариантов ранга инстанса - без
			// разрешения остановки и с разрешением как минимальный
			// ранг в своём классе. То есть UNAVAILABLE имеет приоритет
			// перед PREFAIL, а FAILING перед RESERVED
			//
			if ((r == 0.0) || (r == 1.0))
				rank0 = MIN (rank0, r);
			else
				rank1 = MIN (rank1, r);
		}
	}

	//
	// Возвращаем ранг с остановкой инстанса только если ни один
	// из шардов не имеет ранга без остановки инстанса
	//
	return (rank0 < 100.0) ? rank0 : rank1;
}

/**
 * @brief Базовая информация по инстансу
 */
static void
rcvr_info_brief (struct vbuf* _out)
{
	const char* ind = indent (1, IFMT_YAML);

	size_t salloc_fxsize    = 0;
	double salloc_fxsysused = 0.0;
	double salloc_fxaused   = 0.0;
	double salloc_fxused    = 0.0;
	{
		size_t allocated;
		size_t aused;
		size_t used;
		salloc_fxsize = salloc_fixed (&allocated, &aused, &used);
		if (salloc_fxsize > 0)
		{
			salloc_fxsysused = 100.0*(double)allocated/salloc_fxsize;
			salloc_fxaused   = 100.0*(double)aused/salloc_fxsize;
			salloc_fxused    = 100.0*(double)used/salloc_fxsize;
		}
	}

	size_t palloc_size  = 0;
	double palloc_aused = 0.0;
	double palloc_used  = 0.0;
	{
		size_t palloc_allocated = 0;
		size_t palloc_aused     = 0;
		palloc_size = palloc_total (&palloc_allocated, &palloc_aused);
		if (palloc_size > 0)
		{
			palloc_aused = 100.0*(double)palloc_allocated/palloc_size;
			palloc_used  = 100.0*(double)palloc_aused/palloc_size;
		}
	}

	double malloc_aused = 0.0;
	double malloc_used  = 0.0;
	size_t malloc_size = malloc_usage (&malloc_used, &malloc_aused);

	vbuf_printf (_out, "info:"CRLF);
	vbuf_printf (_out, "%sversion: '%s'"           CRLF, ind, octopus_version ());
	vbuf_printf (_out, "%scmdversion: %"PRIu8      CRLF, ind, g_rcvr_version);
	vbuf_printf (_out, "%sconfig: '%s'"            CRLF, ind, cfg_filename);
	vbuf_printf (_out, "%spid: %i"                 CRLF, ind, getpid ());
	vbuf_printf (_out, "%stime: %"PRIu32           CRLF, ind, (u32)ev_now ());
	vbuf_printf (_out, "%suptime: %i"              CRLF, ind, tnt_uptime ());
	vbuf_printf (_out, "%spointer_size: %zu"       CRLF, ind, sizeof (void*)*8/*bits*/);
	vbuf_printf (_out, "%shostname: '%s'"          CRLF, ind, cfg.hostname);
	vbuf_printf (_out, "%ssalloc_fxsize: %zu"      CRLF, ind, salloc_fxsize);
	vbuf_printf (_out, "%ssalloc_fxsysused: %.2f"  CRLF, ind, salloc_fxsysused);
	vbuf_printf (_out, "%ssalloc_fxaused: %.2f"    CRLF, ind, salloc_fxaused);
	vbuf_printf (_out, "%ssalloc_fxused: %.2f"     CRLF, ind, salloc_fxused);
	vbuf_printf (_out, "%spalloc_size: %zu"        CRLF, ind, palloc_size);
	vbuf_printf (_out, "%spalloc_aused: %.2f"      CRLF, ind, palloc_aused);
	vbuf_printf (_out, "%spalloc_used: %.2f"       CRLF, ind, palloc_used);
	vbuf_printf (_out, "%smalloc_size: %zu"        CRLF, ind, malloc_size);
	vbuf_printf (_out, "%smalloc_aused: %.2f"      CRLF, ind, malloc_aused);
	vbuf_printf (_out, "%smalloc_used: %.2f"       CRLF, ind, malloc_used);
	vbuf_printf (_out, "%swlog_writer: %"PRIi32    CRLF, ind, rcvr_wlog () ? [rcvr_wlog () pid] : -1);
	vbuf_printf (_out, "%smode: '%s'"              CRLF, ind, rcvr_mode_a (rcvr_mode ()));
	vbuf_printf (_out, "%sbeholder: %"PRIi32       CRLF, ind, beholder_is_run ());
	vbuf_printf (_out, "%slsn: %"PRIu64            CRLF, ind, (rcvr_wstate () ? rcvr_wstate ()->lsn : 0));
	vbuf_printf (_out, "%ssnapshot: %"PRIu64       CRLF, ind, g_snapshot_lsn);
	vbuf_printf (_out, "%ssnapshot_fb: %"PRIu32    CRLF, ind, g_snapshot_is_run ? g_snapshot_is_run->fid : 0);
	vbuf_printf (_out, "%ssnapshot_status: %i"     CRLF, ind, g_snapshot_status);
	vbuf_printf (_out, "%ssnapshot_count: %"PRIu64 CRLF, ind, g_snapshot_count);
	vbuf_printf (_out, "%snop_hb_delay: %.3f"      CRLF, ind, cfg.nop_hb_delay);
	vbuf_printf (_out, "%snop_hb_treshold: %.3f"   CRLF, ind, cfg.nop_hb_treshold);
	vbuf_printf (_out, "%srank: %.3f"              CRLF, ind, rcvr_rank ());
}

/**
 * @brief Проверяем, что строка представляет собой список идентификаторов
 *        шардов, которые разделёны пробельными символами
 */
static bool
rcvr_is_sids (const char* _what, u32 _wlen)
{
	assert (_what && (_wlen > 0));

	for (int i = 0; i < (int)_wlen; ++i)
	{
		if (!isblank (_what[i]) && !isdigit (_what[i]))
			return false;
	}

	return true;
}

/**
 * @brief Получить список шардов как битовый массив
 *
 * Буфер @a _out используется только для вывода ошибки. Если список шардов
 * разобран без ошибок, то в @a _out ничего не выводится.
 *
 * Битовый массив @a _sids должен определяться как u8[bits_size (MAX_SHARDS)].
 * Поскольку для 4096 шардов размер битового массива равен всего 256 байт, то
 * его можно распределить на стеке. Так будет работать чуть быстрее.
 */
static u16
rcvr_parse_sids (const char* _what, u32 _wlen, u8* _sids, struct vbuf* _out)
{
	assert (_what && (_wlen > 0));
	assert (_sids);

	struct vbuf b;
	vbuf_ro (&b, _what, _wlen);

	u16 scount = 0;
	bits_setall (_sids, MAX_SHARDS, false);
	while (vbuf_len (&b) > 0)
	{
		//
		// Пропускаем пробелы
		//
		for (int i = 0; i <= vbuf_len (&b); ++i)
		{
			if ((i == vbuf_len (&b)) || !isblank (((char*)b.ptr)[i]))
			{
				if (i > 0)
					vbuf_ltrim (&b, i);
				break;
			}
		}

		//
		// Выделяем идентификатор шарда и устанавливаем соответствующий ему
		// бит в битовом массиве
		//
		for (int i = 0; i <= vbuf_len (&b); ++i)
		{
			if ((i == vbuf_len (&b)) || !isdigit (((char*)b.ptr)[i]))
			{
				if (i > 0)
				{
					u16 sid;
					if (!na2u16 (b.ptr, b.ptr + i, &sid))
					{
						if (_out)
							vbuf_printf (_out, "error: 'shard id %.*s exceeded range [0, %i]'"CRLF,
										 i, (char*)b.ptr, MAX_SHARDS - 1);
						return 0;
					}

					if (sid >= MAX_SHARDS)
					{
						if (_out)
							vbuf_printf (_out, "error: 'shard id %"PRIu16" exceeded range [0, %i]'"CRLF,
										 sid, MAX_SHARDS - 1);
						return 0;
					}

					//
					// Устанавливаем соответствующий шарду бит с подсчётом
					// общего количества шардов. Даже если идентификатор
					// шарда будет задан несколько раз, то подсчитается только
					// его первое появление
					//
					if (!bits_set (_sids, sid, true))
						++scount;
					//
					// Вычёркиваем обработанный идентификатор из буфера
					//
					vbuf_ltrim (&b, i);
				}
				break;
			}
		}
	}

	return scount;
}

int
rcvr_info (struct vbuf* _out, int _batch, const char* _what)
{
	assert (_out);
	assert (_batch >= 0);

	const char* ind1 = indent (1, IFMT_YAML);
	const char* ind2 = indent (2, IFMT_YAML);

	int wlen = (_what) ? strlen (_what) : 0;

	//
	// Если параметры не заданы, то выводим полный список шардов
	//
	if (wlen == 0)
	{
		rcvr_info_brief (_out);
		vbuf_printf (_out, "%sshards:" CRLF, ind1);
		for (int batch = 0; _batch < MAX_SHARDS; ++_batch)
		{
			if (g_shards[_batch].shard || g_shards[_batch].peer)
			{
				if (++batch > cfg.batch_size)
					return _batch;

				vbuf_printf (_out, "%s- shard: %d"CRLF, ind2, _batch);
				rcvr_route_info (_out, _batch, 3);

				if (g_shards[_batch].shard)
					[g_shards[_batch].shard info:_out ind:3];
			}
		}
	}

	//
	// Если задан список идентификаторов шардов, то выводим информацию
	// только по заданным шардам
	//
	else if (rcvr_is_sids (_what, wlen))
	{
		u8 sids[bits_size (MAX_SHARDS)];
		if (!rcvr_parse_sids (_what, wlen, sids, _out))
			return -1;

		rcvr_info_brief (_out);
		vbuf_printf (_out, "%sshards:" CRLF, ind1);
		for (int batch = 0; _batch < MAX_SHARDS; ++_batch)
		{
			if (bits_is (sids, _batch) && (g_shards[_batch].shard || g_shards[_batch].peer))
			{
				if (++batch > cfg.batch_size)
					return _batch;

				vbuf_printf (_out, "%s- shard: %d"CRLF, ind2, _batch);
				rcvr_route_info (_out, _batch, 3);

				if (g_shards[_batch].shard)
					[g_shards[_batch].shard info:_out ind:3];
			}
		}
	}

	//
	// Вывод краткой информации об инстансе
	//
	else if (strcmp (_what, "brief") == 0)
	{
		rcvr_info_brief (_out);
	}

	//
	// Вывод информации по подключённым клиентам
	//
	else if (strcmp (_what, "net") == 0)
	{
		net_service_info_all (_out);
	}

	//
	// Непонятная строка параметров команды
	//
	else
	{
		vbuf_printf (_out, "error: 'unknown \"%s\"'"CRLF, _what);
	}

	return -1;
}

id<WLog>
rcvr_wlog ()
{
	return g_wlog;
}

id<Shard>
rcvr_shard_create_stub (u16 _sid, u8 _type)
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
 *        шарда и запуском его в самостоятельную работу
 *
 * Блокировка шарда должна быть выполнена вызывающим кодом (даже если его
 * не существует).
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
	assert ((_sop->scn == 1) && (_sop->prev_term == 0) && (_sop->term == 1) && (_sop->run_crc == 0));
	//
	// Конфигурация шарда должна быть валидна с точки зрения структуры.
	// Валидность с точки зрения текущей конфигурации должна быть проверена
	// при вызове
	//
	assert (sop_validate (sop_size (_sop), _sop, 0));

	//
	// Если конфигурация шарда задана в формате, зависящем от конфигурации
	// инстанса, то преобразуем её в независимый формат, так как сохраняемая
	// конфигурация не должна зависеть от текущей конфигурации инстанса
	//
	if (_sop->peers_crc != 0)
		_sop = sop_dup (_sop, 0, fiber->pool);

	//
	// Создаём "болванку" шарда заданного типа
	//
	id<Shard> shard = rcvr_shard_create_stub (_sid, _sop->type);
	//
	// ... и задаём шарду конфигурацию
	//
	{
		//
		// Формируем запись о создании шарда
		//
		struct row_v14* row = p0alloc (fiber->pool, sizeof (struct row_v14) + sop_size (_sop));

		//
		// Запись о создании шарда всегда самоподтверждаемая
		//
		row->scn = row->ssn = _sop->scn;
		row->shard_id = _sid;
		row->tag      = shard_create|TAG_TYPE_XLOG;
		row->len      = sop_size (_sop);
		row->tm       = ev_now ();
		memcpy (row->data, _sop, sop_size (_sop));

		//
		// Загружаем запись о создании шарда в сам шард с признаком получения
		// данной записи из другого места нежели локальный журнал. Это заставит
		// шард сохранить данную запись локально
		//
		if (![shard recover_row:row source:nil])
		{
			u16 sid = [shard id];

			//
			// Сообщаем об удалении шарда. Это нужно, так как rcvr_shard_create_stub
			// сообщил о создании и при анализе лога будет не понятно в каком
			// состоянии он находится
			//
			// Обязательно это сделать здесь пока шард ещё доступен из глобальной
			// таблицы, так как будет выводится информация по шарду
			//
			rcvr_shard_log (sid, "removed");

			//
			// Запись в журнал не прошла, только вычёркиваем созданный шард
			// из глобальной таблицы, куда его занёс rcvr_shard_create_stub
			//
			rcvr_shard_reset (sid);

			//
			// Удаляем шард из памяти
			//
			// Объекта состояния здесь ещё нет: он создаётся в raft_init_with_sop
			// при применении записи shard_create (log_io_raft.m), а на этом пути
			// запись в журнал не легла и применения не было. Поэтому проверка
			// в Executor::free не достигается, и это корректно: изменение
			// применяется только после записи в журнал.
			//
			[shard release];

			//
			// Уведомляем об ошибке
			//
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "can't create shard: unable "
													  "submit sop to shard:%"PRIu16, sid);
		}
	}

	//
	// Финализируем состояние шарда. Здесь это нужно сделать так как сразу
	// после создания шард окажется в состоянии загрузки снапшота. Вот для
	// того, чтобы показать, что никаких данных у шарда нигде нет и нужно
	// отправить ему данную управляющую запись
	//
	if (![shard recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
										 0, NULL, fiber->pool) source:nil])
	{
		u16 sid = [shard id];

		//
		// Вызываем полноценное удаление шарда с записью в журнал, чтобы при
		// обратном поднятии он так же корректно удалялся а не оставался висеть
		//
		[shard remove];

		//
		// Уведомляем об ошибке
		//
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "can't create shard: unable "
												  "submit sop to shard:%"PRIu16, sid);
	}

	//
	// Запускаем шард в самостоятельную работу
	//
	[shard run];

	//
	// Рассылаем уведомление о создании шарда. Делаем это строго после
	// запуска шарда, так как он должен перейти в роль лидера. Уведомление
	// пойдёт строго после того, как запись о создании шарда будет записана
	// в журнал, поэтому здесь задержку делать не нужно
	//
	rcvr_notify_force (_sid, MSG_PING);
	return shard;
}

id<Shard>
rcvr_shard_create (u16 _sid, u8 _type, const char* _module, u8 _pcount, const char* _peers[])
{
	assert ((_pcount == 0) || _peers);

	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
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
	if (g_shards[_sid].shard || g_shards[_sid].peer)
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
	if (([rcvr_wlog () mode]&WLOG_MODE_IN_MEMORY_ONLY) && (pcount > 1))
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
		if ((peers[i] == 0) || !peer_addr (_peers[i - 1], cfg.iproto_ptype))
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
	struct ShardOp* sop = sop_alloc (_type, SHARD_MODE_POR, 0, 1, 1, 1, 0, 0,
									 module (_module)->name, pcount, peers,
									 fiber->pool);

	//
	// Создаём шард с записью в журнал
	//
	return rcvr_shard_create_wlog (_sid, sop);
}

void
rcvr_notify_force (u16 _sid, u16 _msg)
{
	//
	// Шард, для которого нужно разослать UDP-уведомление
	//
	id<Shard> shard = rcvr_shard (_sid);

	//
	// Рассылаем данные только для шардов, для которых данный инстанс
	// является лидером. Поскольку неинициализированный и невалидный
	// шард не может работать в качестве лидера, то отдельно эти
	// условия не проверяем
	//
	// Здесь нигде не может быть переключений контекста, поэтому никакие
	// блокировки не захватываем
	//
	if (shard && ([shard role] == SHARD_ROLE_LEADER))
	{
		//
		// Конфигурация шарда во внутреннем формате
		//
		// Здесь мы можем себе позволить рассылать максимально компактные
		// сообщения, так как получающие их инстансы должны реагировать на
		// них только если их конфигурации совпадают с конфигураций лидера
		//
		// Кроме того эти сообщения рассылаются довольно часто, поэтому чем
		// компактнее они будут, тем лучше
		//
		struct ShardOp* sop = [shard sop:cfg_peers_crc ()];
		//
		// Присоединяем число голосов. Если udp_extended равно 0, то в
		// notify данное поле будет проигнорировано
		//
		u8 votes = rcvr_leader_votes (_sid, -1);

		//
		// Формируем и отправляем @a iproto сообщение
		//
		// Чтобы не вводить новые коды сообщений используем код PING. В
		// основном коде он используется для реализации @a iproto запросов
		// к серверу для подтверждения связи с ним, поэтому его использование
		// для UDP-уведомлений никак не будет этому мешать
		//
		// Версионирование для данного вида сообщений не делается, достаточно
		// версии отправляемой конфигурации
		//
		struct iproto header = {.msg_code = _msg,
								.shard_id = [shard id],
								.data_len = sop_size (sop) + cfg.udp_extended};
		struct iovec iov[] =
		{
			{ sop   , sop_size (sop)   },
			{ &votes, cfg.udp_extended }
		};
		notify (&header, iov, nelem (iov));
	}
}

void
rcvr_notify_forceall (u16 _msg)
{
	//
	// Генерируем для всех шардов заданное сообщение
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
		rcvr_notify_force (i, _msg);

	//
	// Принудительная отправка всех буферизированных сообщений
	//
	notify (NULL, NULL, 0);
}

/**
 * @brief Нить ожидания перед запуском рассылки UDP-уведомлений
 *
 * Для одного шарда может быть не более одной нити.
 */
static void
rcvr_notify_force_delayed_fb (va_list _ap)
{
	u16 sid = (u16)va_arg (_ap, int);
	u16 msg = (u16)va_arg (_ap, int);
	ev_tstamp delay = va_arg (_ap, ev_tstamp);

	//
	// Если уже была запланирована отправка, то отменяем её
	//
	if (g_shards[sid].notify)
		fiber_cancel (g_shards[sid].notify);

	//
	// Ждём заданное время или прерывания
	//
	assert (!g_shards[sid].notify);
	g_shards[sid].notify = fiber;
	int r = fiber_sleep (delay);
	g_shards[sid].notify = nil;

	//
	// Если получили управление по завершению ожидания, а не после прерывания,
	// то запускаем рассылку UDP-уведомлений (для всех шардов, кроме тех,
	// для которых рассылка уведомлений запланирована ещё позже). Здесь
	// может возникнуть поток UDP-уведомлений при массовом изменении
	// конфигураций шардов, однако UDP-уведомления мелкие, отправляются
	// большими пакетами и обрабатываются быстро, так что не страшно. Тем
	// более, что изменение конфигураций это не самая частая операция
	//
	if (r == 0)
		rcvr_notify_force (sid, msg);
}

void
rcvr_notify_force_delayed (u16 _sid, u16 _msg, ev_tstamp _delay)
{
	assert (_delay >= BACKEND_MINTIME);

	if (!fiber_create ("rcvr/rcvr_notify_force_delayed",
						rcvr_notify_force_delayed_fb,
						(int)_sid, (int)_msg, _delay))
		panic ("%s: can't force UDP notify", __func__);
}

/**
 * @brief Процедура периодической рассылки UDP-уведомлений о конфигурации
 *        шардов данного инстанса octopus по всем инстансам кластера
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
		// Плановые уведомления генерируются с частотой половина cfg.nop_hb_delay,
		// но не чаще, чем раз в посекунды
		//
		// Помимо плановой рассылки может выполняться рассылка по требованию
		// для шарда, в этом случае плановая рассылка для данного шарда не
		// выполняется
		//
		ev_tstamp udp_delay = cfg.nop_hb_delay/2;
		if (udp_delay < 0.5)
			udp_delay = 0.5;
		if (fiber_sleep (udp_delay) < 0)
			break;

		//
		// Если работаем в режимах local/remote hot standby, то ничего
		// не рассылаем
		//
		if (rcvr_mode () != RCVR_MODE_PRIMARY)
			continue;

		//
		// Рассылаем по всем инстансам кроме себя текущую конфигурацию шардов
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			//
			// Если для данного шарда запланирована отправка UDP-уведомлений
			// позже, то сейчас ничего не отправляем, так как это не только
			// лишнее, но и вредное. В случае переключения режима шарда RAFT
			// -> POR UDP-уведомление для него должно быть разослано строго
			// после записи в журнал подтверждающего NOP. Если оно будет
			// отправлено раньше, то переключения не произойдёт и фолловеры
			// для данного шарда так и останутся в режиме RAFT не смотря на
			// скачанную новую конфигурацию. К перевыборам и ошибкам это не
			// приведёт, так как рассылка UDP-уведомлений выполняется чаще,
			// чем запускаются перевыборы однако может привести к ненужному
			// отставанию состояния фолловеров от лидера на случайную величину
			// в пределах периода рассылки UDP-уведомлений
			//
			if (g_shards[i].notify)
				continue;

			//
			// Выполняем рассылку уведомлений для данного шарда
			//
			rcvr_notify_force (i, MSG_PING);
		}

		fiber_gc ();
	}
}

/**
 * @brief Обработчик входящих UDP-сообщений о конфигурации шардов от лидера
 *
 * UDP-уведомления используются для настройки маршрутизации запросов для
 * тех шардов, которые не размещаются на данном инстансе или для которых он
 * является фолловером и для управления теми шардами (их копиями), которые
 * должны размещаться на данном инстансе. Так же через эти уведомления
 * реализуется ряд задач, которые не решаются через журнал.
 */
static void
rcvr_udp_notify_cb (struct iproto* _msg)
{
	assert (_msg);
	assert (rcvr_mode () == RCVR_MODE_PRIMARY);

	//
	// Запись в таблице шардов, к которой относится сообщение
	//
	struct Route* route = &g_shards[_msg->shard_id];

	//
	// Присланная конфигурация шарда и дополнительные данные
	//
	// Инстансы с разными значениями cfg.udp_extended здесь не сойдутся и
	// это ожидаемо. Обновление версии рассылаемых UDP-сообщений предполагается
	// в два этапа: обновлени и перезагрузка на старой конфигурации и потом
	// перезагрузка новой конфигурации во все инстансы. Это гораздо быстрее
	// и расхождение будет не на долго и только при рассылке и приёме UDP
	// сообщений, что для работы не критично
	//
	struct ShardOp* sop = sop_validate (_msg->data_len, _msg->data, cfg.udp_extended);
	if (sop)
	{
		//
		// Конфигурация должна быть во внутреннем формате и совпадать с
		// нашей
		//
		if ((sop->peers_crc == 0) || (sop->peers_crc != cfg_peers_crc ()))
		{
			say_error ("%s: shard:%"PRIu16" skip notify with wrong crc:0x%"PRIx32
					   ", must be equal:0x%"PRIx32, __func__, _msg->shard_id,
					   sop->peers_crc, cfg_peers_crc ());
			return;
		}

		//
		// Если выборный срок конфигурации меньше текущего выборного срока
		// шарда на данном инстансе, значит пришло сообщение от устаревшего
		// лидера. Игнорируем без ругани, так как это в принципе нормальная
		// ситуация
		//
		if (route->shard && (sop->term < [route->shard term]))
		{
			say_debug ("%s: shard:%"PRIu16" skip notify with term:%"PRIu64
					   " due local term:%"PRIu64, __func__, _msg->shard_id,
					   sop->term, [route->shard term]);
			return;
		}

		//
		// Если мы считаем себя лидером или кандидатом и пришло сообщение от
		// лидера в том же выборном сроке, то такое сообщение игнорируем но
		// с предупреждением, такое теоретически может быть
		//
		if (route->shard && (sop->term == [route->shard term]) &&
			([route->shard role] != SHARD_ROLE_FOLLOWER))
		{
			say_warn ("%s: shard:%"PRIu16" I am leader or candidate and got "
					  "PING from leader with the same term:%"PRIu64, __func__,
					  _msg->shard_id, sop->term);
			return;
		}

		//
		// Присланный список инстансов
		//
		// Дальнейшие проверки только после проверки, что конфигурация в
		// принципе нам соответствует
		//
		u8        peers_count = sop_peers_count (sop);
		const u8* peers       = sop_peers (sop);

		//
		// Самому себе отправить сообщение нельзя, это ошибка разработчика
		//
		if ((peers_count > 0) && (peers[0] == cfg_hostname_id ()))
		{
			say_error ("%s shard:%"PRIu16" skip notify to self", __func__,
					   _msg->shard_id);
			return;
		}

		//
		// В случае если у нас образуется два лидера с одним и тем же
		// термом в режиме POR (при принудительном переключении инстанса
		// в лидер шарда в режиме POR это возможно из-за недосмотра админов),
		// то необходимо дополнительно фильтровать сообщения от чужого лидера
		// с тем же термом, чтобы не возникло "биений" и фолловеры не ушли
		// постепенно в INVALID из-за расхождения данных на двух лидерах.
		// То есть при этой проверке все фолловеры должны остаться со своими
		// лидерами и как минимум ситуация не будет ухудшаться
		//
		if (route->shard && (sop->term == [route->shard term]) &&
			(peers_count > 0) && (peers[0] != [route->shard peer:0]))
		{
			say_warn ("%s: shard:%"PRIu16" got PING from unknown leader %s with "
					  "the same term:%"PRIu64, __func__, _msg->shard_id,
					  cfg_peer_name (peers[0]), sop->term);
			return;
		}

		//
		// Если это сообщение от лидера и конфигурация имеет инстансы
		//
		if ((_msg->msg_code == MSG_PING) && (peers_count > 0))
		{
			//
			// Проверяем голоса, которые прислал лидер. Если он выходит за
			// ограничение, то это багованый пакет, признак обнуляем, но
			// обработку продолжаем, так как сама конфигурация проверена
			// и валидна
			//
			u8 votes = (cfg.udp_extended > 0) ? (_msg->data + sop_size (_msg->data))[0] : 0;
			if (votes > peers_count)
			{
				say_warn ("%s shard:%"PRIu16" notify with wrong votes:%"PRIu8
						  ", ignore them", __func__, _msg->shard_id, votes);
				votes = 0;
			}

			//
			// Ставим отметку прихода сообщения от лидера и число голосов
			//
			// rcvr_leader_votes не используем, так как на route уже есть
			// указатель и так проще. Проверку udp_extended проверяем только
			// на >0, так как реальный размер уже проверен при загрузке
			// конфигурации
			//
			route->peer         = peers[0];
			route->leader_alive = ev_now ();
			route->votes        = votes;

			//
			// Если ещё не включена, то запускаем статистику проксирования
			//
			if (route->proxy_statbase < 0)
			{
				char buf[128];
				snprintf (buf, sizeof (buf) - 1, "shard_%"PRIu16"_proxy", _msg->shard_id);
				route->proxy_statbase = stat_register_named (buf);
			}

			//
			// Для всех очередей проверяем и, если надо, переустанавливаем
			// соединения
			//
			for (int q = 0; q < nelem (route->queues); ++q)
			{
				//
				// Для переустановки соединения достаточно факта, что оно
				// на данный момент установлено. Больше ничего не проверяем
				//
				if (route->queues[q].leader)
				{
					net_egress_iproto* old = route->queues[q].leader;
					route->queues[q].leader = net_egress_iproto_connect (peer_addr (cfg_peer_name (peers[0]), q));
					[old release];
				}
			}
		}
		//
		// В остальных случаях считаем, что лидер пропал
		//
		else
		{
			rcvr_leader_close (_msg->shard_id);
		}

		//
		// Если локальный шард находится в невалидном состоянии, то пинги не
		// обрабатываем
		//
		if (route->shard && (![route->shard executor] || ([[route->shard executor] state] != SHARD_STATE_VALID_D)))
		{
			say_info ("%s: shard:%"PRIu16" skip notify due non valid local shard state",
					  __func__, _msg->shard_id);
			return;
		}

		//
		// Если локально шарда нет, но он должен находиться на данном инстансе,
		// то запускаем процедуру репликации шарда на данный инстанс
		//
		if (!route->shard && sop_is_local_by_peers (peers_count, peers))
		{
			//
			// Если это сообщение о доступности лидера
			//
			if (_msg->msg_code == MSG_PING)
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
				id<Shard> shard = rcvr_shard_create_stub (_msg->shard_id, sop->type);

				//
				// Запускаем загрузку данных в шард с другого инстанса с
				// последующим переходом к самостоятельной работе
				//
				[shard run:peers[0]];

				//
				// Освобождаем блокировку шарда
				//
				wunlock (&route->lock);
			}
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
			//
			// Удаляем шард с инстанса только если это сообщение о доступности
			// лидера, иначе нет смысла суетиться, ждём сообшений от реального
			// лидера
			//
			if (_msg->msg_code == MSG_PING)
			{
				wlock (&route->lock);
				[route->shard remove];
				wunlock (&route->lock);

				struct vbuf msg;
				vbuf_rwpool (&msg, fiber->pool);
				vbuf_append_lit (&msg, "removed by message:[");
				for (u8 i = 0; i < peers_count; ++i)
				{
					if (i > 0)
						vbuf_append_lit (&msg, ",");
					vbuf_append_lit (&msg, cfg_peer_name (peers[i]));
				}
				vbuf_append_lit (&msg, "]");
				rcvr_shard_log (_msg->shard_id, (const char*)msg.ptr);
			}
		}
		//
		// Иначе если шард есть на инстансе и данный инстанс включён в список
		// инстансов шарда
		//
		else if (route->shard && sop_is_local_by_peers (peers_count, peers))
		{
			//
			// Если это сообщение о доступности лидера
			//
			if (_msg->msg_code == MSG_PING)
			{
				//
				// Если лидер находится в режиме POR, то необходимо проверить
				// режим работы шарда на данном инстансе. Если он находится в
				// режиме RAFT, то надо форсировать переход шарда в режим POR
				// и на данном инстансе иначе он никогда не дождётся подтверждающей
				// записи от лидера, так как тот уже пишет данные только в свой
				// журнал
				//
				// В остальных случаях связь фолловера с лидером не прерывается,
				// поэтому предпринимать специальные усилия не надо
				//
				if ((sop->mode == SHARD_MODE_POR) && ([route->shard mode] == SHARD_MODE_RAFT))
				{
					wlock (&route->lock);
					[route->shard run:peers[0]];
					wunlock (&route->lock);
				}

				//
				// Переключаем загрузку на нового лидера шарда в режиме работы
				// POR. Это необходимо при выполнении принудительного переключения
				// лидера шарда, поскольку никак иначе эта информация до фолловеров
				// в режиме POR дойти не может
				//
				// Если старый лидер не был удалён из конфигурации шарда и стал
				// фолловером, то данный инстанс может получить данные о смене
				// лидера и с него (через feeder) и переключится на нового лидера
				// при применении новой конфигурации, но поскольку нам всё равно
				// каким именно образом произойдёт данное переключение то никаких
				// дополнительных условий не проверяем
				//
				else if ((sop->mode == SHARD_MODE_POR) && ([route->shard mode] == SHARD_MODE_POR) &&
						 (peers[0] != [route->shard peer:0]))
				{
					wlock (&route->lock);
					[route->shard run:peers[0]];
					wunlock (&route->lock);
				}
				//
				// Если по каким-то причинам загрузка с лидера в режиме POR
				// останавливается, то заново её запускаем. Кроме как через
				// UDP этого сделать не получится. Отделяем этот вариант от
				// предыдущей ветки, чтобы выдать предупреждение в лог, так
				// как это странная ситуация и с ней надо разбираться
				//
				else if ((sop->mode == SHARD_MODE_POR) && ([route->shard mode] == SHARD_MODE_POR) &&
						 (peers[0] == [route->shard peer:0]) && !rpool_load_from ([route->shard id]))
				{
					say_warn ("%s: shard:%"PRIu16" no data loading from %s, start it again!",
							  __func__, [route->shard id], cfg_peer_name (peers[0]));

					wlock (&route->lock);
					[route->shard run:peers[0]];
					wunlock (&route->lock);
				}
			}
			//
			// Если это сообщение о недоступности лидера
			//
			else if (_msg->msg_code == MSG_PING_NL)
			{
				//
				// Для режима RAFT ускоряем перевыборы. Для режима POR ничего
				// не ускоряем, так как там рулят только админы руками, никакой
				// автоматики!
				//
				// Проверку на роль делаем, чтобы застраховаться от уже
				// запущенных перевыборов. Хотя и вряд ли, но мало ли
				//
				// force_leader здесь может выбросить исключение. Ситуация
				// маловероятная, исключение будет перехвачено выше по стеку
				// и выведено в лог как ошибка. Принимаем этот вариант, чтобы
				// видеть такие ситуации
				//
				if (([route->shard mode] == SHARD_MODE_RAFT) && ([route->shard role] == SHARD_ROLE_FOLLOWER))
					[route->shard force_leader:0];
			}
		}
	}
}

/**
 * @brief Проверка таблицы шардов на наличие устаревших leader-соединений
 */
static void
rcvr_leader_check ()
{
	for (;;)
	{
		//
		// Период рассылки UDP-сообщений == частоте проверки, чаще нет
		// смысла
		//
		double udp_delay = cfg.nop_hb_delay/2;
		if (udp_delay < 0.5)
			udp_delay = 0.5;

		//
		// Проверяем состояние шардов раз в секунду
		//
		if (fiber_sleep (udp_delay) < 0)
			break;

		//
		// Если находимся в режимах local/remote hot standby, то ничего не
		// проверяем
		//
		if (rcvr_mode () != RCVR_MODE_PRIMARY)
			continue;

		//
		// Дедлайн отсутствия сообщений от лидера для закрытия соединений
		// с ним
		//
		ev_tstamp deadline = ev_now () - leader_timeout ();

		//
		// Проходим по всем шардам
		//
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			struct Route* route = &g_shards[i];

			//
			// Обновляем информацию о шардах, для которых данный инстанс
			// является лидером. Это позволяет в случае потери им лидерства
			// подождать появления нового и перенаправить запросы к нему.
			// Например при принудительной передаче лидерства
			//
			// Сброс всех остальных параметров выполняется при переходе к роли
			// лидера или кандадита в raft_as_leader/raft_as_candidate или при
			// приходе специального уведомления от лидера в rcvr_udp_notify_cb
			// или здесь же в следующей ветке
			//
			if (route->shard && ([route->shard role] == SHARD_ROLE_LEADER))
				route->leader_alive = ev_now ();

			//
			// Если связь с лидером ещё не закрыта
			//
			else if (route->peer)
			{
				//
				// Если нет связи с лидером, то полностью закрываем соединения
				// с ним
				//
				if (route->leader_alive < deadline)
				{
					say_info ("%s: shard:%"PRIu16" no leader UDP/HB since %f",
							  __func__, i, route->leader_alive);
					rcvr_leader_close (i);
				}
				//
				// Если считаем, что связь с лидером есть, то проверяем текущие
				// соединения на использование
				//
				else
				{
					for (int q = 0; q < nelem (route->queues); ++q)
					{
						//
						// Если открыто соединение с лидером
						//
						if (route->queues[q].leader)
						{
							//
							// Если давно не было маршрутизации запросов для
							// данной очереди, то соединение можно закрывать
							//
							if (route->queues[q].used < deadline)
							{
								say_info ("%s: shard:%"PRIu16" %s is not used since %f",
										  __func__, i, net_io_peer (route->queues[q].leader),
										  route->queues[q].used);
								[route->queues[q].leader release];
								route->queues[q].leader = nil;
							}
						}
					}
				}
			}
		}
	}
}

/**
 * @brief Сгенерировать NOP для заданного шарда
 */
static void
rcvr_nop_hb_write (u16 _sid)
{
	assert (_sid < MAX_SHARDS);
	assert (!g_shards[_sid].npw);

	g_shards[_sid].npw = fiber;

	//
	// Запускаем запись HB NOP (здесь не должно возникать исключений)
	//
	@try
	{
		//
		// Блокируем шард
		//
		rlock (rcvr_lock (_sid));

		//
		// Между тем моментом, как нас запустили и моментом блокировки
		// шарда он может быть уже удалён или потерять роль лидера или
		// генерация NOP для него могла быть отложена, поэтому проверяем,
		// что реально надо генерировать NOP
		//
		// Генерация NOP может быть отложена при уже запущенной нити сохранения
		// NOP например, когда пришёл запрос на изменение конфигурации и он
		// подвис на ожидании её сохранения в режиме исключительной блокировки
		// шарда. При этом fiber генерации NOP HB не обнаружил, что надо отложить
		// генерацию (так как она ещё не отложена) и запустил fiber сохранения
		// NOP и этот fiber подвис здесь на ожидании разделяемой блокировки шарда.
		// После сохранения новой конфигурации будет установлен признак необходимости
		// отложить генерацию NOP с принудительным запуском подтверждения по истечении
		// данного периода. Вот здесь мы как раз и получим, что не смотря на то,
		// что данная процедура были запущена саму генерацию необходимо отложить,
		// иначе шард может перейти в состояние ошибки из-за невозможности
		// дождаться подтверждения от фолловеров (например при смене режима из
		// POR в RAFT)
		//
		id<Shard> shard = rcvr_shard (_sid);
		ev_tstamp faf   = rcvr_shard_faf (_sid, -1);
		if (shard && ([shard role] == SHARD_ROLE_LEADER) && (ev_now () >= faf))
		{
			say_debug ("%s: shard:%"PRIu16" write NOP HB ...", __func__, _sid);
			if (![shard submit:(nop|TAG_TYPE_XLOG) len:sizeof (NO_DATA) data:&NO_DATA])
				say_warn ("%s: shard:%"PRIu16" can't submit NOP HB", __func__, _sid);
			say_debug ("%s: shard:%"PRIu16" write NOP HB done", __func__, _sid);
		}
	}
	@catch (Error* e)
	{
		panic ("%s: unexpected exception: %s", __func__, [e reason]);
	}
	@catch (...)
	{
		panic ("%s: unexpected exception: %s", __func__, "unknown");
	}

	//
	// Разблокируем шард
	//
	runlock (rcvr_lock (_sid));

	g_shards[_sid].npw = nil;
}

/**
 * @brief Worker записи NOP HB в журнал
 *
 * Увеличиваем скорость записи NOP от разных шардов за счёт распараллеливания
 * этого процесса при массовом сбросе NOP HB.
 */
static void
rcvr_nop_hb_worker (va_list _ap _unused_)
{
	//
	// Worker записи NOP HB в журнал присоединяется к глобальному списку
	//
	assert (g_nop_hb_workers_count >= 0);
	++g_nop_hb_workers_count;

	//
	// Таймер простоя
	//
	ev_timer timeout = {.coro = 1};
	ev_timer_init (&timeout, (void*)fiber, 0.0, 0);

	//
	// Worker работает пока не завершится сам по таймеру простоя
	//
	for (;;)
	{
		//
		// Запускаем таймер простоя
		//
		ev_timer_set (&timeout, 2*cfg.nop_hb_delay, 0.0);
		ev_timer_start (&timeout);

		//
		// Добавляем себя в список свободных workers
		//
		fiber_winsert (&g_nop_hb_workers, fiber);
		//
		// Сообщаем первому из ожидающих что есть свободный worker
		//
		cond_signal (&g_nop_hb_workers_sync, fiber);

		//
		// Ждём сигнала об истечении времени простоя или задания
		//
		void* w = fiber_yield ();
		assert (w && ((fiber == SLIST_FIRST (&g_nop_hb_workers)) || (w == &timeout)));

		//
		// В любом случае останавливаем таймер простоя. После записи NOP HB
		// он должен быть перезапущен, так как данный worker был использован
		//
		ev_timer_stop (&timeout);
		fiber_wake_cancel (fiber);

		//
		// Удаляем себя из списка свободных workers
		//
		fiber_wremove (&g_nop_hb_workers, fiber);

		//
		// Если worker явно остановлен, то завершаем работу
		//
		if (fiber_is_cancelled (fiber))
			break;

		//
		// Если закончилось время простоя, то завершаем worker освобождая
		// fiber для других задач
		//
		if (w == &timeout)
			break;

		//
		// Шард, в который пишется NOP HB
		//
		u16 sid = *(u16*)w;

		//
		// Запускаем запись HB NOP (здесь не должно возникать исключений)
		//
		rcvr_nop_hb_write (sid);

		//
		// Чистим использованную память
		//
		fiber_gc ();
	}

	//
	// Исполнитель исключается из глобального списка
	//
	assert (g_nop_hb_workers_count > 0);
	--g_nop_hb_workers_count;
}

/**
 * @brief Получить свободный worker для записи NOP
 *
 * Данная функция гарантирует, что вернётся первый свободный worker в списке.
 *
 * Все workers после запуска или записи NOP добавляют себя в начало этого
 * списка, поэтому неиспользуемые workers постепенно вытесняются в конец
 * списка и после истечения времени простоя завершаются. Поэтому мы
 * получаем автоматическую балансировку количества workers в зависимости
 * от текущей нагрузки на журнал, но не более заданного числа.
 */
static Fiber*
rcvr_nop_hb_get_worker ()
{
	//
	// Свободный worker
	//
	Fiber* f = NULL;

	//
	// Пока не найден свободный worker (всегда берём worker из начала списка)
	//
	while (!(f = SLIST_FIRST (&g_nop_hb_workers)))
	{
		//
		// Если ещё не все разрешённые workers запущены, то запускаем ещё
		// одного
		//
		if (g_nop_hb_workers_count < MAX (1, cfg.wal_writer_inbox_size))
		{
			//
			// Запускаемый worker должен вернуть нам управление по fiber_yield,
			// поэтому паникуем, если этого не произошло
			//
			if (!fiber_create ("rcvr/nop_hb/worker", rcvr_nop_hb_worker))
				panic ("%s: can't run nop_hb/worker", __func__);
		}

		//
		// Если свободных workers нет и запущены все возможные, то придётся
		// подождать пока кто-то не освободится
		//
		else
		{
			cond_wait (&g_nop_hb_workers_sync, 0);
			if (fiber_is_cancelled (fiber))
				break;
		}
	}

	//
	// Возвращаем свободный worker
	//
	return f;
}

/**
 * @brief Процедура периодической записи в журнал "пустых" команд
 */
static void
rcvr_nop_hb_writer (va_list _ap _unused_)
{
	//
	// lsn журнала на момент запуска нити
	//
	u64 lsn = rcvr_wstate ()->lsn;

	//
	// Время следующей генерации общей NOP-записи
	//
	ev_tstamp nop_hb_deadline = ev_now () + cfg.nop_hb_delay;

	//
	// Общее число сгенерированных NOP сообщений за период nop_hb_delay
	//
	u64 nop_count = 0;

	//
	// Цикл срабатывает каждые nop_submit_delay/2 секунд
	//
	for (;;)
	{
		//
		// Ожидаем очередной микро-период (половину от nop_submit_delay, чтобы
		// снизить задержки при генерации подтверждений)
		//
		if (fiber_sleep (cfg.nop_submit_delay/2.0) < 0)
			break;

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
			// Пропускаем шарды, для которых уже запущен fiber сохранения
			// NOP
			//
			if (g_shards[i].npw)
				continue;

			//
			// Генерировать NOP может только лидер шарда
			//
			if ([shard role] == SHARD_ROLE_LEADER)
			{
				//
				// Время, после которого должен быть сгенерирован подтверждающий
				// NOP и до которого не должен генерироваться NOP HB
				//
				ev_tstamp faf = rcvr_shard_faf (i, -1);

				//
				// Время генерации последней записи шарда
				//
				ev_tstamp tm = rcvr_shard_tm (i, -1);

				//
				// Если для данного шарда нужна генерация NOP
				//
				// Установка force after блокирует запись NOP HB до тех пор,
				// пока force after не будет сброшена в результате генерации
				// любой записи. Такая генерация соответственно отложит для
				// данного шарда генерацию NOP HB. Таким образом в случае
				// активности шарда для него NOP HB не будут генерироваться
				// вообще
				//
				if ((ev_now () >= faf) && ((faf > 0.0) || ((tm + cfg.nop_hb_delay) < ev_now ())))
				{
					//
					// Если шард будет подвисать на ожидании при сохранении
					// данных на диске и подтверждения от других инстансов,
					// то выполняем сохрание NOP в отдельной нити для
					// параллелизации
					//
					if ([rcvr_wlog () mode]&WLOG_MODE_SUBMIT_WOULDBLOCK)
					{
						Fiber* worker = rcvr_nop_hb_get_worker ();
						assert (worker);

						//
						// Здесь нельзя использовать взаимодействие через setv/getv,
						// так как нужно дождаться установки g_shards[i].npw
						//
						// Передавать параметр прямо через указатель тоже нельзя,
						// так как будут проблемы при передаче 0-го шарда (или
						// надо править worker) и из-за этого тоже нельзя использовать
						// getv/setv, так как i распределён на стеке
						//
						fiber_resume (worker, &i);
					}
					//
					// Иначе (синхронное схранением данных в журнале) сохраняем
					// NOP непосредственно в данной нити, параллелизация не
					// требуется
					//
					else
					{
						rcvr_nop_hb_write (i);
					}

					//
					// Увеличиваем число разосланных NOP сообщений за период
					// nop_nb_delay
					//
					++nop_count;
				}
			}
		}

		//
		// Если в течении nop_hb_delay на шардах не было активности, то
		// сбрасываем общий NOP HB
		//
		if ((lsn == rcvr_wstate ()->lsn) && (nop_count == 0) && (ev_now () > nop_hb_deadline))
		{
			struct row_v14 row;
			bzero (&row, sizeof (row));
			row.shard_id = SHARD_ID_UNDEFINED;
			row.tag      = nop|TAG_TYPE_XLOG;
			row.tm       = ev_now ();

			struct wlog_pack pack;
			[rcvr_wlog () pack_prepare:&pack];
			[rcvr_wlog () pack_append:&pack row:&row len:sizeof (NO_DATA) data:&NO_DATA];
			const struct wlog_reply* reply = [rcvr_wlog () pack_submit:&pack];

			//
			// Если запись неуспешна, то сообщаем об ошибке
			//
			if (!reply || (reply->row_count != 1))
				say_error ("%s: can't save nop to wlog", __func__);
		}

		//
		// Вычисляем время следующей генерации общего NOP HB. Заодно здесь
		// же чистим память нити
		//
		if (ev_now () > nop_hb_deadline)
		{
			nop_hb_deadline = ev_now () + cfg.nop_hb_delay;
			nop_count = 0;
			fiber_gc ();
		}

		//
		// В любом случае запоминаем новое значение lsn журнала
		//
		lsn = rcvr_wstate ()->lsn;
	}
}

/**
 * @name Команды управления шардом
 */
/** @{*/
/**
 * @brief Создать новый шард с заданным списком фолловеров и текущим
 *        инстансом в качестве лидера
 */
#define SHARD_CMD_CREATE_SHARD 0
/**
 * @brief Удалить шард
 *
 * Предварительно от шарда должны быть отключены все фолловеры.
 */
#define SHARD_CMD_DELETE_SHARD 1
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
 * @brief Обработка @a iproto команд создания и управления шардом
 */
static void
rcvr_shard_alter_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	assert (_wbuf && _req);

	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in normal mode");

	//
	// Идентификатор шарда
	//
	u16 sid = _req->shard_id;
	if (sid >= MAX_SHARDS)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard id:%"PRIu16" is out "
												   "of range [0, %i]",
						  sid, MAX_SHARDS - 1);

	//
	// Буфер для чтения данных запроса
	//
	struct vbuf req;
	vbuf_ro (&req, _req->data, _req->data_len);

	//
	// Версия протокола
	//
	u8 version = vbuf_read_u8 (&req);
	if (version != g_rcvr_version)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad version %"PRIu8, version);

	//
	// Субкоманда управления шардами
	//
	u8 cmd = vbuf_read_u8 (&req);
	switch (cmd)
	{
		case SHARD_CMD_CREATE_SHARD:
		{
			//
			// Тип шарда
			//
			u8 stype = vbuf_read_u8 (&req);

			//
			// Модуль, который должен обеспечить управление состоянием шарда
			//
			const char* module = vbuf_read_u8cstring (&req);

			//
			// Читаем список фолловеров
			//
			u8 pcount = vbuf_read_u8 (&req);
			const char* peers[pcount];
			for (u8 i = 0; i < pcount; ++i)
				peers[i] = vbuf_read_u8cstring (&req);

			//
			// Создаём шард с записью в журнал. Все проверки на возможность
			// создания шарда выполняются в данной функции
			//
			rcvr_shard_create (_req->shard_id, stype, module, pcount, peers);
			break;
		}

		case SHARD_CMD_DELETE_SHARD:
		{
			//
			// Локальный шард, для которого пришла команда, должен существовать
			//
			id<Shard> shard = rcvr_shard (sid);
			if (!shard)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16
														   " on '%s' instance",
								  sid, cfg.hostname);

			//
			// Данный инстанс должен быть обязательно лидером шарда
			//
			// Проверку на невалидность не делаем, так как только для валидного
			// шарда инстанс может выполнять роль лидера
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "instance '%s' must be a "
														   "leader of shard:%"PRIu16,
								  cfg.hostname, sid);

			//
			// Удалить можно только шард, у которого нет фолловеров
			//
			// Это нужно, чтобы гарантировать, что удаление шарда не потребует
			// распространения на дополнительные инстансы, что удаление будет
			// подтверждаться только записью в локальный журнал а сама запись
			// будет самоподтверждаемой даже в режиме RAFT
			//
			if ([shard peers_count] > 1)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "remove all followers "
														   "first from shard:%"PRIu16,
								  sid);

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			struct ShardOp* sop = [shard sop:cfg_peers_crc ()];
			assert (sop && (sop_peer (sop, 0) == cfg_hostname_id ()));

			//
			// На её основе создаём новую конфигурацию с пустым списком
			// инстансов
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), 0, NULL, fiber->pool);

			//
			// Сабмитим новую конфигурацию в независимом формате. Шард сам
			// себя удалит по завершении сохранения конфигурации в локальном
			// журнале
			//
			if ([shard submit_sop:sop_dup (sop, 0, fiber->pool)] == 0)
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit new configuration");
			break;
		}

		//
		// Смена лидера шарда
		//
		// Данная команда выполняется не записью новой конфигурации в локальный
		// журнал, а передачей соответствующего запроса на заданный инстанс и
		// переходом в режим фолловера. То есть до определения нового лидера
		// шард будет какое-то время неспособен обрабатывать запросы. При этом
		// новые запросы будут задежаны на какое-то время (см. код iproto.m/
		// classify/iproto_wait4proxy/iproto_need_route), однако запросы, которые
		// уже были проксированы сюда будут оборваны как только данный инстанс
		// перейдёт в режим фолловера и разошлёт по кластеру соответствующее
		// уведомление
		//
		case SHARD_CMD_SET_LEADER:
		{
			//
			// Локальный шард, для которого пришла команда, должен существовать
			//
			id<Shard> shard = g_shards[sid].shard;
			if (!shard)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16
														   " on '%s' instance",
								  sid, cfg.hostname);

			//
			// Инстанс должен быть обязательно лидером шарда
			//
			// Проверку на невалидность не делаем, так как только для валидного
			// шарда инстанс может выполнять роль лидера
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "instance '%s' must be a "
														   "leader of shard:%"PRIu16,
								  cfg.hostname, sid);

			//
			// Читаем имя инстанса, который должен стать лидером
			//
			const char* peer_name = vbuf_read_u8cstring (&req);

			//
			// Идентификатор инстанса, который должен стать лидером
			//
			u8 peer = cfg_peer_id (peer_name);
			if (peer == 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown",
								  peer_name);
			//
			// Если данный инстанс и так является лидером
			//
			if ([shard peer:0] == peer)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is a leader "
														   "already",
								  peer_name);
			//
			// Проверяем, что инстанс, которому нужно передать лидерство, входит
			// в конфигурацию шарда
			//
			if ([shard peer_idx:peer] < 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is not in "
														   "shard peers",
								  peer_name);

			//
			// Адрес инстанса, который должен стать лидером
			//
			const struct sockaddr_in* apeer = peer_addr (peer_name, cfg.iproto_ptype);
			if (!apeer)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown",
								  peer_name);

			//
			// Подключаемся к инстансу, который должен стать лидером
			//
			net_egress_iproto* follower = net_egress_iproto_connect (apeer);
			if (!follower)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't connect "
														   "to peer '%s'",
								  peer_name);

			//
			// После всех проверок, но перед отправкой запроса на смену лидера
			// переводим текущий инстанс в режим фолловера. Это необходимо сделать
			// до отправки запроса, чтобы данный инстанс перестал писать NOP'ы и
			// принимать запросы от других инстансов, иначе может произойти
			// расхождение журналов
			//
			// Здесь следует заметить, что поскольку у данного инстанса конфигурация
			// ещё старая, то подключения к новому лидеру на уровне шарда не произойдёт
			// и данный инстанс будет дожидаться прихода сообщений от нового лидера.
			// Данный инстанс новую конфигурацию не пишет, за это отвечает новый
			// лидер шарда
			//
			// При ошибке обращения к инстансу, который должен стать лидером,
			// шард теряет лидера либо до перевыборов, либо до вмешательства
			// админов. Но это проблема администраторов. Если переводить текущий
			// инстанс в режим фолловера только после успешной отправки запроса,
			// то можно получить расхождение журналов
			//
			[shard force_follower];

			//
			// Отправляем фолловеру запрос на смену его роли на роль лидера
			// с признаком не обращать внимание на наличие лидера
			//
			struct iproto msg = {MSG_SHARD_ALTER_FOLLOWER, {sid}, 0, 0};
			u8 subcmd  = SHARD_CMD_SET_LEADER_FORCE;
			u8 force   = 1;
			struct iovec data[] =
				{
					{(void*)&g_rcvr_version, sizeof (g_rcvr_version)},
					{&subcmd               , sizeof (subcmd)        },
					{&force                , sizeof (force)         }
				};

			struct iproto_retcode* reply = (struct iproto_retcode*)net_egress_iproto_send (follower, &msg, data, nelem (data));
			bool no_reply = !reply || (reply->data_len < sizeof (reply->ret_code));
			if (no_reply || (reply->ret_code != ERR_CODE_OK))
			{
				static const char no_reply_msg[] = "no reply";
				int msg_len = no_reply ? sizeof (no_reply_msg) : (reply->data_len - sizeof (reply->ret_code));

				[follower release];
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't force leader "
														   "to peer '%s' with "
														   "error:%.*s",
								  peer_name, msg_len, (no_reply ? no_reply_msg : (const char*)reply->data));
			}

			//
			// Отключаемся от инстанса
			//
			[follower release];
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
			// Локальный шард, для которого пришла команда, должен существовать
			//
			id<Shard> shard = g_shards[sid].shard;
			if (!shard)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16
														   " on '%s' instance",
								  sid, cfg.hostname);

			//
			// Инстанс должен быть обязательно лидером шарда
			//
			// Проверку на невалидность не делаем, так как только для валидного
			// шарда инстанс может выполнять роль лидера
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "instance '%s' must be a "
														   "leader of shard:%"PRIu16,
								  cfg.hostname, sid);

			//
			// Новый режим синхронизации шарда
			//
			u8 mode = vbuf_read_u8 (&req);
			if ((mode != SHARD_MODE_POR) && (mode != SHARD_MODE_RAFT))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported mode:%"PRIu8, mode);

			//
			// Если режим синхронизации не меняется
			//
			if ([shard mode] == mode)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "mode:%"PRIu8" is not really changed", mode);

			//
			// Если у шарда только один инстанс, то изменить режим на RAFT
			// нельзя
			//
			if (([shard peers_count] == 1) && (mode == SHARD_MODE_RAFT))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "add peers first");

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			struct ShardOp* sop = [shard sop:cfg_peers_crc ()];
			assert (sop && (sop_peer (sop, 0) == cfg_hostname_id ()));

			//
			// Меняем режим синхронизации и сабмитим новую конфигурацию
			//
			sop->mode = mode;
			if ([shard submit_sop:sop_dup (sop, 0, fiber->pool)] == 0)
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit new configuration");
			break;
		}

		//
		// Добавление фолловера в конфигурацию шарда
		//
		case SHARD_CMD_ADD_PEER:
		{
			//
			// Локальный шард, для которого пришла команда, должен существовать
			//
			id<Shard> shard = g_shards[sid].shard;
			if (!shard)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16
														   " on '%s' instance",
								  sid, cfg.hostname);

			//
			// Инстанс должен быть обязательно лидером шарда
			//
			// Проверку на невалидность не делаем, так как только для валидного
			// шарда инстанс может выполнять роль лидера
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "instance '%s' must be a "
														   "leader of shard:%"PRIu16,
								  cfg.hostname, sid);

			//
			// Имя инстанса, который добавляется в конфигурацию шарда
			//
			const char* peer_name = vbuf_read_u8cstring (&req);

			//
			// Идентификатор добавляемого инстанса
			//
			u8 peer = cfg_peer_id (peer_name);
			if ((peer == 0) || !peer_addr (peer_name, cfg.iproto_ptype))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);

			//
			// Если журнал не делает сохранение данных на диске, то добавить
			// инстанс в шард нельзя (если это разрешить, то добавленный шард
			// не сможет работать, так как не сможет загрузить начальные данные
			// с лидера, если у него отсутствует журнал, ну и автовосстановление
			// данных так же не будет работать, так feeder'у нечего отдавать с
			// диска)
			//
			if ([rcvr_wlog () mode]&WLOG_MODE_IN_MEMORY_ONLY)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "max shard instance count "
														   "exceded: %"PRIu8"/%i", 2, 1);

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			struct ShardOp* sop = [shard sop:cfg_peers_crc ()];
			assert (sop && (sop_peer (sop, 0) == cfg_hostname_id ()));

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
			// Создаём новую конфигурацию с новым списком инстансов и сабмитим
			// её
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), peers_count, peers, fiber->pool);
			if ([shard submit_sop:sop_dup (sop, 0, fiber->pool)] == 0)
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit new configuration");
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
			// Локальный шард, для которого пришла команда, должен существовать
			//
			id<Shard> shard = g_shards[sid].shard;
			if (!shard)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such shard:%"PRIu16
														   " on '%s' instance",
								  sid, cfg.hostname);

			//
			// Инстанс должен быть обязательно лидером шарда
			//
			// Проверку на невалидность не делаем, так как только для валидного
			// шарда инстанс может выполнять роль лидера
			//
			if ([shard role] != SHARD_ROLE_LEADER)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "instance '%s' must be a "
														   "leader of shard:%"PRIu16,
								  cfg.hostname, sid);

			//
			// Имя инстанса, который удаляется из конфигурации шарда
			//
			const char* peer_name = vbuf_read_u8cstring (&req);

			//
			// Идентификатор удаляемого инстанса
			//
			u8 peer = cfg_peer_id (peer_name);
			if ((peer == 0) || !peer_addr (peer_name, cfg.iproto_ptype))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is unknown", peer_name);

			//
			// Попытка удалить лидер шарда
			//
			if ([shard peer:0] == peer)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is a leader of shard", peer_name);

			//
			// Попытка удалить предпоследний инстанс в режиме RAFT
			//
			if (([shard peers_count] == 2) && ([shard mode] == SHARD_MODE_RAFT))
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peers count in RAFT mode must be more than one");

			//
			// FIXME: удаление инстанса при 3-х инстансах в режиме RAFT при
			//        недоступности одного из фолловеров в текущей реализации
			//
			//  Исходное состояние: 3 инстанса (A, B, C), A = лидер
			//  Кворум = 3/2 + 1 = 2
			//
			//  Сценарий:
			//      1. Инстанс C недоступен
			//      2. Админ пытается удалить инстанс B
			//      3. Для коммита нужно кворум = 2 (A и B голосуют)
			//      4. Конфигурация коммитится
			//      5. Новая конфигурация на лидере: 2 инстанса (A, C)
			//      6. Новый кворум = 2/2 + 1 = 2
			//      7. Но C недоступен! → Шард переходит в невалидный режим
			//
			// Альтернативный подход: Joint Consensus
			//
			// В "правильном" RAFT используется двухфазное изменение конфигурации
			// (joint consensus):
			//     1. Фаза 1: Переход в режим C_old ∪ C_new
			//        - Кворум требует одобрения большинства C_old И большинства
			//          C_new
			//     2. Фаза 2: Переход в C_new
			//
			// Это гарантирует безопасность, но значительно усложняет код.
			//
			// Резюме:
			// ┌────────────────────────────────────────────┬───────────┬────────────────────────────┐
			// │                   Подход                   │ Сложность │        Безопасность        │
			// ├────────────────────────────────────────────┼───────────┼────────────────────────────┤
			// │ Блокировать удаление из 3-инстансного RAFT │ Низкая    │ Полная                     │
			// ├────────────────────────────────────────────┼───────────┼────────────────────────────┤
			// │ Проверять доступность удаляемого пира      │ Средняя   │ Частичная (race condition) │
			// ├────────────────────────────────────────────┼───────────┼────────────────────────────┤
			// │ Joint Consensus                            │ Высокая   │ Полная (стандарт RAFT)     │
			// └────────────────────────────────────────────┴───────────┴────────────────────────────┘
			//

			//
			// Текущая конфигурация шарда во внутреннем формате
			//
			struct ShardOp* sop = [shard sop:cfg_peers_crc ()];
			assert (sop && (sop_peer (sop, 0) == cfg_hostname_id ()));

			//
			// Ищем заданный инстанс в конфигурации
			//
			int idx = sop_peer_idx (sop, peer);
			assert (idx != 0);
			//
			// Если такого инстанса в конфигурации нет
			//
			if (idx < 0)
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "peer '%s' is not in "
														   "shard configuration",
								  peer_name);

			//
			// Уменьшаем количество инстансов в конфигурации
			//
			u8 peers_count = sop_peers_count (sop) - 1;

			//
			// Свопим найденный инстанс с последним инстансом конфигурации (он
			// не войдёт в новый список инстансов)
			//
			sop_swap_peers (sop, idx, peers_count);

			//
			// Создаём новую конфигурацию с новым списком инстансов (отрезая
			// последний из имеющихся) и сабмитим её
			//
			sop = sop_alloc (sop->type, sop->mode, sop->prev_term, sop->scn,
							 sop->term, sop->sterm, sop->run_crc, 0,
							 sop_module (sop), peers_count, sop_peers (sop),
							 fiber->pool);
			if ([shard submit_sop:sop_dup (sop, 0, fiber->pool)] == 0)
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "can't submit new configuration");
			break;
		}

		default:
		{
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported request "
													   "subcommand:%"PRIu8,
							  cmd);
			break;
		}
	}

	//
	// Все проверки прошли, все команды выполнили
	//
	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Управление шардами через протокол @a iproto только для фолловера
 */
static void
rcvr_shard_alter_follower_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	//
	// Проверяем режим работы
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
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
	struct vbuf req;
	vbuf_ro (&req, _req->data, _req->data_len);

	//
	// Версия протокола
	//
	u8 version = vbuf_read_u8 (&req);
	if (version != g_rcvr_version)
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
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "can't force alter, no such shard:%"PRIu16
												   " on this instance", sid);

	//
	// Инстанс должен быть обязательно фолловером шарда
	//
	if ([shard role] != SHARD_ROLE_FOLLOWER)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" must be a follower", sid);

	//
	// Субкоманда управления шардами
	//
	u8 cmd = vbuf_read_u8 (&req);
	switch (cmd)
	{
		case SHARD_CMD_SET_LEADER_FORCE:
			//
			// Если шард не находится в валидном состоянии, то его нельзя сделать
			// лидером
			//
			if ([[shard executor] state] != SHARD_STATE_VALID_D)
				iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "shard:%"PRIu16" is not "
														  "in valid state (state:%"PRIi8")",
								  sid, [[shard executor] state]);

			//
			// Признак игнорирования наличия лидера
			//
			u8 force = 0;
			if (vbuf_len (&req) == sizeof (force))
				force = vbuf_read_u8 (&req);

			//
			// Если лидер шарда доступен и не задан признак принудительной
			// смены лидера, то выполнить принудительную смену лидера нельзя
			//
			if (route->peer && !force)
				iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "leader of shard:%"PRIu16
														  " is alive", sid);

			//
			// Явно запускаем смену лидера с ожиданием в течении 2*nop_submit_delay,
			// чтобы инстанс успел полностью вычитать записи, сохранённые на
			// исходном лидере, если он ещё жив. Данная задержка не должна быть
			// больше чем установленная для ожидания клиентами в wait4route
			// иначе у нас клиенты гарантировано не дождутся смены лидера
			//
			[shard force_leader:2*cfg.nop_submit_delay];
			break;

		case SHARD_CMD_RESET:
			//
			// Удаляем шард локально, это вызовет запрос на сброс текущего
			// снапшота, чтобы зафиксировать сброс @a scn. Это можно сделать
			// и для невалидного шарда, чтобы попробовать заново синхронизировать
			// его с лидером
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
rcvr_route_cb (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	static struct sockaddr_in none = { .sin_family = AF_UNSPEC };

	//
	// Адрес данного инстанса
	//
	struct sockaddr_in self = none;
	{
		if (!cfg.hostname)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "hostname is undefined");

		const struct sockaddr_in* pself = peer_addr (cfg.hostname, cfg.iproto_ptype);
		if (!pself)
			iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "address of myself['%s'] is unknown",
							  cfg.hostname);

		self = *pself;
	}

	//
	// Формируем список шардов, для которых запрошен результат
	//
	u8 req_shard_ids[bits_size (MAX_SHARDS)];
	//
	// Если был передан список интересующих шардов
	//
	struct vbuf req;
	vbuf_ro (&req, _req->data, _req->data_len);
	if (vbuf_len (&req) > 0)
	{
		//
		// Читаем шарды из запроса, пока он не будет исчерпан
		//
		bits_setall (req_shard_ids, MAX_SHARDS, false);
		while (vbuf_len (&req) >= (int)sizeof (u16))
		{
			u16 sid = vbuf_read_u16 (&req);
			if (sid >= MAX_SHARDS)
				iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "shard id:%"PRIu16" is out of range [0, %i]",
								  sid, MAX_SHARDS - 1);

			bits_set (req_shard_ids, sid, true);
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
		bits_setall (req_shard_ids, MAX_SHARDS, true);
	}

	//
	// Подсчитываем общее число известных шардов из запрошенных
	//
	u16 scount = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (bits_is (req_shard_ids, i))
		{
			struct Route* route = &g_shards[i];
			if ((route->shard && ([route->shard role] == SHARD_ROLE_LEADER)) || route->peer)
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
	net_wbuf_add (_wbuf, &version, sizeof (version));

	//
	// Выбираем формат ответа в зависимости от того, какой вариант займёт
	// меньший размер. Предпочтение отдаём более простому формату ответа
	//
	if ((MAX_SHARDS*sizeof (struct sockaddr_in)) <= (scount*(sizeof (u16) + sizeof (struct sockaddr_in))))
		scount = MAX_SHARDS;

	//
	// Добавляем количество элементов ответа
	//
	net_wbuf_add_dup (_wbuf, &scount, sizeof (scount));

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
			if (bits_is (req_shard_ids, i))
			{
				struct Route* route = &g_shards[i];

				//
				// Лидером шарда является данный инстанс
				//
				if (route->shard && ([route->shard role] == SHARD_ROLE_LEADER))
				{
					if (scount < MAX_SHARDS)
						net_wbuf_add_dup (_wbuf, &i, sizeof (i));
					net_wbuf_add_dup (_wbuf, &self, sizeof (self));
				}
				//
				// Данный инстанс не является лидером шарда или копии шарда вовсе
				// нет на данном инстансе, но тем не менее лидер шарда известен,
				// так как присылает UDP-сообщения
				//
				else if (route->peer)
				{
					if (scount < MAX_SHARDS)
						net_wbuf_add_dup (_wbuf, &i, sizeof (i));

					const struct sockaddr_in* addr = peer_addr (cfg_peer_name (route->peer), cfg.iproto_ptype);
					net_wbuf_add_dup (_wbuf, addr, sizeof (*addr));
				}
				//
				// Лидер не известен, но выбран формат отправки в виде полного массива
				// структур sockaddr_in
				//
				else if (scount == MAX_SHARDS)
				{
					net_wbuf_add (_wbuf, &none, sizeof (none));
				}
			}
		}
	}

	//
	// Корректируем параметры ответа
	//
	iproto_fixup (_wbuf, (struct iproto*)reply);
}

/**
 * @brief Запуск вспомогательных задач для нормального режима работы
 *
 * Их можно только запустить, но нельзя остановить. Это связано с тем, что
 * переход возможен только в одном направлении --- из standby, где они
 * изначально не запущены в normal, где они запускаются. Вернуться обратно
 * можно только полным перезапуском инстанса.
 */
static void
rcvr_normal_support ()
{
	//
	// Запускаем процедуру периодической рассылки нотификаций другим инстансам
	// о конфигурации шардов, для которых данный инстанс является лидером
	//
	fiber_create ("rcvr/udp_notify", rcvr_udp_notify);

	//
	// Запускаем процедуру периодической проверки доступности лидеров шардов
	//
	fiber_create ("rcvr/udp_check", rcvr_leader_check);

	//
	// Запускаем fiber автоматической генерации NOP
	//
	fiber_create ("rcvr/nop_hb", rcvr_nop_hb_writer);

	//
	// Регистрируем обработчик нотификаций о шардах, лидерами которых
	// являются другие инстансы
	//
	// ВНИМАНИЕ!!! Используется другой код, чем octopus3 для того чтобы
	//             они друг другу не мешали!
	//
	notify_handler_register (MSG_PING, rcvr_udp_notify_cb);
	notify_handler_register (MSG_PING_NL, rcvr_udp_notify_cb);
}

/**
 * @brief Регистрация обработчиков для работы модуля recovery
 */
static void
rcvr_init_service (net_service_iproto_sharded* _s)
{
	if (!_s)
		return;

	//
	// Регистрируем процедуру обработки команд создания и управления шардами,
	// которые выполняются всегда локально на лидере шарда
	//
	net_service_iproto_register (_s, MSG_SHARD_ALTER, rcvr_shard_alter_cb,
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_WLOCK);
	//
	// В этот запрос вынесены команды, которые выполняются только локально и
	// только на фолловерах: SET_LEADER_FORCE и RESET
	//
	net_service_iproto_register (_s, MSG_SHARD_ALTER_FOLLOWER, rcvr_shard_alter_follower_cb,
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_WLOCK);
	//
	// Регистрируем процедуру ответа на запрос о списке лидеров шардов, известных
	// на данном инстансе
	//
	net_service_iproto_register (_s, MSG_SHARD_RT, rcvr_route_cb,
										NET_SERVICE_IPROTO_SHARDED_LOCAL|
										NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE|
										NET_SERVICE_IPROTO_NONBLOCK);

	//
	// Регистрируем дополнительные обработчики для работы RAFT-шардов
	//
	raft_init_service (_s);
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
#define RCVR_LOCK_XLOGS (1 << 1)

/**
 * @brief Блокировать оба каталога
 */
#define RCVR_LOCK_ALL (RCVR_LOCK_SNAPS|RCVR_LOCK_XLOGS)

/**
 * @brief Захватить в исключительное владение каталоги журналов и снапшотов
 */
static bool
rcvr_dirs_lock (int _flags)
{
	//
	// Если задана блокировка каталога файлов журнала
	//
	if (_flags&RCVR_LOCK_XLOGS)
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
				say_error ("%s: can't acquire exclusive lock on xlog dir '%s'",
						   __func__, xdir_dirname (g_wlog_dir));
				return false;
			}

			//
			// В режиме local hot standby будем повторно пытаться захватить каталог
			// через 1 секунду
			//
			if (fiber_sleep (1.0) < 0)
			{
				say_warn ("%s: can't acquire exclusive lock on xlog dir '%s' due "
						  "sleep canceling", __func__, xdir_dirname (g_wlog_dir));
				return false;
			}
		}

		say_info ("%s: xlog dir '%s' exclusive lock acquired", __func__,
				  xdir_dirname (g_wlog_dir));
	}

	//
	// Если задан захват обоих каталогов и каталоги снапшотов и журналов
	// совпадают, то завершаем захват
	//
	if ((_flags&RCVR_LOCK_SNAPS) && (_flags&RCVR_LOCK_XLOGS) && rcvr_xdir_equal (g_wlog_dir, g_snap_dir))
	{
		say_info ("%s: snap dir '%s' equal to xlog dir '%s'. No snap lock required",
				  __func__, xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));

		g_rcvr_dirs_lock_acquired = true;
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
				say_error ("%s: can't acquire exclusive lock on snap dir '%s'",
						   __func__, xdir_dirname (g_snap_dir));
				if (_flags&RCVR_LOCK_XLOGS)
					xdir_unlock (g_wlog_dir);
				return false;
			}

			//
			// В режиме local hot standby будем повторно пытаться захватить каталог
			// через 1 секунду
			//
			if (fiber_sleep (1.0) < 0)
			{
				say_warn ("%s: can't acquire exclusive lock on snap dir '%s' due "
						  "sleep canceling", __func__, xdir_dirname (g_snap_dir));
				if (_flags&RCVR_LOCK_XLOGS)
					xdir_unlock (g_wlog_dir);
				return false;
			}
		}

		say_info ("%s: snap dir '%s' exclusive lock acquired", __func__,
				  xdir_dirname (g_snap_dir));
	}

	g_rcvr_dirs_lock_acquired = true;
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
		if (!(_flags&RCVR_LOCK_XLOGS) || !rcvr_xdir_equal (g_wlog_dir, g_snap_dir))
		{
			//
			// Разблокируем каталог снапшотов
			//
			while (xdir_unlock (g_snap_dir) < 0)
			{
				say_error ("%s: can't release exclusive lock on snaps dir '%s', retry later ...",
						   __func__, xdir_dirname (g_snap_dir));

				if (fiber_sleep (1) < 0)
					panic ("%s: can't release exclusive lock on snaps dir '%s' due sleep cancelling, exit",
							__func__, xdir_dirname (g_snap_dir));
			}

			say_info ("%s: snaps dir '%s' exclusive lock released", __func__,
					  xdir_dirname (g_snap_dir));
		}
		else
		{
			say_info ("%s: snaps dir '%s' equal to xlogs dir '%s'. No snaps lock released",
					  __func__, xdir_dirname (g_snap_dir), xdir_dirname (g_wlog_dir));
		}
	}

	//
	// Если необходима разблокировка каталога журналов
	//
	if (_flags&RCVR_LOCK_XLOGS)
	{
		//
		// Разблокируем каталог журналов
		//
		while (xdir_unlock (g_wlog_dir) < 0)
		{
			say_error ("%s: can't release exclusive lock on xlogs dir '%s', retry later ...",
					   __func__, xdir_dirname (g_wlog_dir));

			if (fiber_sleep (1) < 0)
				panic ("%s: can't release exclusive lock on xlogs dir '%s' due sleep cancelling, exit",
						__func__, xdir_dirname (g_wlog_dir));
		}

		say_info ("%s: xlogs dir '%s' exclusive lock released", __func__, xdir_dirname (g_wlog_dir));
	}

	g_rcvr_dirs_lock_acquired = false;
}

/**
 * @brief Проверить состояние шардов после загрузки данных
 */
static u16
rcvr_local_check ()
{
	u16 invalid = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		id<Shard> shard = rcvr_shard (i);
		if (shard && [shard executor])
		{
			i8 state = [[shard executor] state];
			if (shard_state_invalid (state))
			{
				say_error ("%s: shard:%"PRIu16" is invalid (state:%"PRIi8")",
						   __func__, i, state);
				++invalid;
			}
		}
	}

	return invalid;
}

/**
 * @brief Запустить локальный журнал на запись
 */
static void
rcvr_run_wlog (struct wlog_state* _state)
{
	assert (!g_wlog);
	assert (_state);

	say_info ("%s: run WLOG writer with lsn:%"PRIu64, __func__, _state->lsn);
	if (will_say (DEBUG))
	{
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (_state->scn[i] > 0)
				say_debug ("%s: state.scns[%"PRIu16"]:%"PRIu64, __func__, i,
						   _state->scn[i]);
		}
	}

	//
	// Запускаем полноценный журнал
	//
	if (cfg.wal_writer_inbox_size > 0)
		g_wlog = wlog_create (_state);
	//
	// Если запись в локальные журналы заблокирована, то создаём специальную
	// заглушку, которая просто подсчитывает число "сохранённых" записей и
	// эмулирует работу полноценного журнала
	//
	else
		g_wlog = wlog_create_dummy (_state);
}

/**
 * @brief Fiber, в котором выполняется реальный запуск инстанса
 *
 * Данный fiber не работает постоянно, а выполняет начальную загрузку данных,
 * инициирует работу шардов, рестартит модули и завершается.
 */
static void
rcvr_run (va_list _ap _unused_)
{
	//
	// В первую очередь отдаём управление назад чтобы была завершена
	// инициализация модулей. После запуска цикла обработки событий
	// мы получим здесь управление обратно и сможем продолжить запуск
	// уже в нормальном цикле обработки событий
	//
	if (fiber_idle () < 0)
		panic ("%s: initialization cancelled", __func__);

	//
	// Начинаем отсчёт времени работы сервера
	//
	tnt_uptime ();

	//
	// Начали инициализацию
	//
	say_info ("%s: global initialization ...", __func__);
	title (NULL);

	//
	// Запускаем сервисы приёма шардированных iproto-запросов
	//
	// Инстанс может обслуживать такие запросы даже в режиме local hot standby
	// для того, чтобы можно было использовать копии инстансов для более полного
	// использования ресурсов процессора
	//
	// Данный способ использования остался в наследие от предыдущих версий
	// octopus но удалять его я посчитал не правильным, хотя эту же задачу
	// сейчас проще решать запуском дополнительных инстансов octopus в
	// рамках кластера и копированием на эти инстансы необходимых данных
	//
	// Чтобы избежать ситуации когда порты оказались захвачены local hot standby
	// процессом, который стартовал чуть позже, но умудрился на загрузке данных
	// обогнать основной процесс запускаем сервисы обслуживания шардированных
	// iproto запросов в первую очередь, чтобы порты успел захватить именно
	// основной процесс. Заодно инстанс может начать принимать соединения и
	// отвечать на PING-запросы
	//
	// В режиме beholder или local hot standby в качестве резерва порты могут
	// быть заняты другим процессом и данный процесс будет ждать пока они
	// освободятся. Это нормально, предыдущие версии octopus работали так же.
	// Недостатком является постоянная генерация сообщений в лог, но с этим
	// приходится мириться
	//
	{
		//
		// Количество workers для PRIMARY порта
		//
		int wlimit = MAX (1, cfg.wal_writer_inbox_size);
		//
		// Максимальное количество клиентов
		//
		int climit = MAX (0, cfg.iproto_client_limit);

		//
		// Запускаем первичный сервис для приёма шардированных запросов по
		// протоколу iproto, он должен работать обязательно
		//
		g_rcvr_primary = [[net_service_iproto_sharded alloc] init_with_addr:cfg.primary_addr clients:climit workers:wlimit ptype:PORT_PRIMARY];

		//
		// Если задан вторичный адрес, то запускаем и вторичный сервис
		//
		if (cfg.secondary_addr && (strcmp (cfg.secondary_addr, cfg.primary_addr) != 0))
			g_rcvr_secondary = [[net_service_iproto_sharded alloc] init_with_addr:cfg.secondary_addr clients:climit workers:wlimit ptype:PORT_SECONDARY];

		//
		// Если задан третичный адрес, то запускаем и третичный сервис
		//
		if (cfg.tertiary_addr && (strcmp (cfg.tertiary_addr, cfg.primary_addr) != 0) && (!cfg.secondary_addr || (strcmp (cfg.tertiary_addr, cfg.secondary_addr) != 0)))
			g_rcvr_tertiary = [[net_service_iproto_sharded alloc] init_with_addr:cfg.tertiary_addr clients:climit workers:wlimit ptype:PORT_TERTIARY];
	}

	//
	// Создаём загрузчик локальных данных начиная с самого свежего снапшота
	//
	assert (!g_rcvr_hot_standby.reader);
	g_rcvr_hot_standby.reader = [[WLogReaderLocal alloc] init];
	[g_rcvr_hot_standby.reader restart_with_wstate:NULL];

	//
	// Если локальный журнал не имеет ни одного снапшота
	//
	if ([g_rcvr_hot_standby.reader wstate]->lsn == 0)
	{
		assert ([g_rcvr_hot_standby.reader state]&WLOG_READER_STATE_FAIL);

		//
		// Если не задан ключ начальной инициализации, то паникуем. Автоматом
		// ничего не создаём, так как были случаи когда админы по ошибке
		// запускались на пустом журнале, а потом долго разбирались куда
		// пропали данные
		//
		if (!g_rcvr_force_storage_initialization)
		{
			say_error ("%s: no local data found, run with --init-storage "
					   "for initial snapshot", __func__);
			exit (EXIT_FAILURE);
		}

		//
		// Ждём пока наш процесс не сможет захватить каталог снапшотов для
		// записи начального снапшота
		//
		if (!rcvr_lock (RCVR_LOCK_SNAPS))
			exit (EXIT_FAILURE);

		//
		// Пытаемся записать начальный снапшот. Если кто-то успел это сделать
		// за время пока мы ждали захват каталогов, то мы здесь просто обломаемся,
		// но ничего не порушим
		//
		static const struct wlog_state initial = {1, {0}};
		if (rcvr_snapshot_write (&initial) < 0)
		{
			say_error ("%s: can't write initial snapshot in %s", __func__,
						xdir_dirname (g_snap_dir));
			exit (EXIT_FAILURE);
		}

		//
		// Особождаем каталог снапшотов
		//
		rcvr_dirs_unlock (RCVR_LOCK_SNAPS);

		say_info ("%s: initial snapshot is done", __func__);
		exit (EXIT_SUCCESS);
	}

	//
	// При установке флага принудительной инициализации если уже есть
	// данные, то считаем это ошибкой
	//
	if (g_rcvr_force_storage_initialization)
	{
		say_error ("%s: local data found, run without --init-storage", __func__);
		exit (EXIT_FAILURE);
	}

	//
	// Загружаем локальные данные без ограничения по времени. Если не
	// загрузились, то паникуем, без них работать невозможно
	//
	if (![g_rcvr_hot_standby.reader load:rpool_recovery () timeout:0])
		panic ("%s: can't load local wlogs with state:%"PRIu16, __func__,
			   [g_rcvr_hot_standby.reader state]);
	say_info ("%s: reader lsn:%"PRIu64, __func__, [g_rcvr_hot_standby.reader wstate]->lsn);

	//
	// Проверяем, что после загрузки локальных данных шарды находятся
	// в рабочем состоянии
	//
	if (rcvr_local_check () != 0)
		panic ("%s: can't load local data", __func__);

	//
	// Начальная загрузка данных завершена и их корректность проверена
	//
	g_rcvr_startup = false;

	//
	// Регистрируем обработчики служебных запросов
	//
	rcvr_init_service (g_rcvr_primary);
	rcvr_init_service (g_rcvr_secondary);
	rcvr_init_service (g_rcvr_tertiary);

	//
	// Перезапускаем модули для реакции на успешную загрузку локальных
	// данных
	//
	module_restart_next ();
	foreach_module (m)
		module_restart (m);

	//
	// Этап начальной загрузки завершён
	//
	say_info ("%s: global initialization done", __func__);
	title (NULL);

	//
	// Запускаем наблюдение за локальными данными реализуя режим local hot
	// standby. Здесь нам сразу вернут управление без какой-либо загрузки
	// и мы дальше решим нужно по факту что-то грузить или нет
	//
	fiber_create ("rcvr/hot_standby", rpool_hot_standby, &g_rcvr_hot_standby);

	//
	// Ждём запуска в качестве основного процесса. Если здесь возникнет
	// ожидание то fiber наблюдения за локальными данными начнёт реальную
	// их догрузку
	//
	if (!wait4primary_pid ())
		exit (EXIT_FAILURE);

	//
	// Ждём захвата локального журнала для записи. Если здесь возникнет
	// ожидание, то fiber наблюдения за локальными данными будет продолжать
	// догрузку
	//
	if (!rcvr_dirs_lock (RCVR_LOCK_ALL))
		exit (EXIT_FAILURE);

	//
	// Останавливаем fiber подгрузки локальных данных, чтобы он не мешался
	//
	// Если ожидания перехода в режим основного процесса и захвата журнала
	// на запись не было, то fiber наблюдения за локальными данными будет
	// сразу остановлен без выполнения реальной работы
	//
	rpool_stop (&g_rcvr_hot_standby);

	//
	// Теперь необходимо догрузить локальные данные, так как между последней
	// загрузкой данных в rpool_hot_standby и захватом журнала инстанс, который
	// писал в журнал до нас, мог успеть записать ещё несколько записей (а мог
	// и не записать, поэтому выставляем ограниченный таймаут, так как если
	// данных нет, то ждать их бессмысленно, поскольку журнал мы уже захватили
	// и никто в него писать больше не сможет)
	//
	// FIXME: может добавить в реализацию WLogReaderLocal реакцию на
	//        задание timeout < 0, чтобы в этом случае код ничего не
	//        ждал, а просто выходил, если данных нет, без установки
	//        каких-либо флагов?
	//
	if (![g_rcvr_hot_standby.reader load:rpool_recovery () timeout:BACKEND_MINTIME])
	{
		//
		// Если чтение данных завершилось таймаутом, значит дополнительных
		// данных нет. В остальных случаях ненулевого состояния паникуем,
		// так как работать дальше невозможно
		//
		if (([g_rcvr_hot_standby.reader state]&WLOG_READER_STATE_TIMEOUT) == 0)
			panic ("%s: can't load local xlogs with state:%"PRIu16, __func__,
				   [g_rcvr_hot_standby.reader state]);
	}

	//
	// Запоминаем текущее состояние локального загрузчика и удаляем его, он
	// больше не нужен
	//
	struct wlog_state* wstate = palloc (fiber->pool, sizeof (struct wlog_state));
	memcpy (wstate, [g_rcvr_hot_standby.reader wstate], sizeof (*wstate));
	rpool_free (&g_rcvr_hot_standby);

	//
	// Учитываем, что в случае трансляции шардов у нас в загрузчике могут быть
	// установлены состояния для тех шардов, которых на самом деле нет на данном
	// инстансе (из-за того, что они были оттранслированы в другие шарды) и их
	// состояния в заголовок следующего файла журнала записаться не должны
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		u16 to = iproto_shard_to (i, NULL);
		if (to != i)
		{
			//
			// Самого шарда, данные которого были оттранслированы в другой,
			// быть не должно
			//
			assert (!rcvr_shard (i));

			//
			// Если состояние шарда куда мы транслируем записи ещё не
			// установлено, то переносим состояние шарда (состояние может
			// быть установлено, если записи для шардов смешивались при
			// загрузке, в этом случае его трогать не надо, оно должно
			// быть более новым)
			//
			if (wstate->scn[to] == 0)
				wstate->scn[to] = wstate->scn[i];

			//
			// Состояние шарда из которого выполнялась трансляция в любом
			// случае сбрасываем в 0 так как его нет на данном инстансе
			//
			wstate->scn[i] = 0;
		}
	}

	//
	// Запускаем процесс записи в локальный журнал начиная от того
	// состояния, с которым закончили чтение локальных данных
	//
	rcvr_run_wlog (wstate);

	//
	// Если в конфигурации задано что нужно продолжить централизовано
	// грузить данные но уже с другого инстанса (remote hot standby)
	//
	const struct sockaddr_in* wal_feeder = peer_addr ("[[cfg.wal_feeder_addr]]", PORT_FEEDER);
	if (wal_feeder)
	{
		//
		// Сначала нужно создать загрузчик данных с заданного инстанса начиная
		// с того состояния, с которым закончили чтение локальных данных, но при
		// этом сбросив значение lsn, так как это наш локальный номер и он не
		// должен влиять на позицию начала загрузки на другом инстансе, которая
		// должна определяться только по состояниям локальных шардов
		//
		wstate->lsn = 0;
		g_rcvr_hot_standby.reader = [[WLogReaderRemote alloc] init_with_peer:wal_feeder ver:cfg.wal_feeder_ver];
		[g_rcvr_hot_standby.reader restart_with_wstate:wstate];

		//
		// Запускаем fiber наблюдения за данными с другого инстанса, который
		// сначала подгрузит с другого инстанса дополнительные данные, а затем
		// будет проверять и скачивать появляющиеся на нём новые данные
		//
		fiber_create ("rcvr/hot_standby", rpool_hot_standby, &g_rcvr_hot_standby);
	}
	//
	// Иначе переходим в нормальный режим работы
	//
	else
	{
		rcvr_normal_support ();
	}

	//
	// Новый режим работы
	//
	say_info ("%s: now I am a primary process", __func__);
	title (NULL);

	//
	// Сообщаем шардам, что они должны начать работать самостоятельно
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (rcvr_shard (i))
		{
			wlock (rcvr_lock (i));
			[rcvr_shard (i) run];
			wunlock (rcvr_lock (i));
		}
	}

	//
	// Перезапускаем модули для адаптации к новому режиму
	//
	module_restart_next ();
	foreach_module (m)
		module_restart (m);
}

/**
 * @brief Настройка блокировки шардов
 *
 * Влияет только на признак возможности создания шарда с помощью iproto-команды
 * MSG_SHARD_CREATE. На ранее созданные шарды, загрузку шардов из снапшота или
 * журнала и на управление созданными шардами не влияет.
 */
static void
rcvr_shards_disable (struct octopus_cfg* _cfg)
{
	for (struct octopus_cfg_shards_create** p = _cfg->shards_create; p && *p; ++p)
	{
		if (!CNF_STRUCT_DEFINED (*p))
			continue;

		g_shards[(*p)->sid].disabled = ((*p)->enabled <= 0);
	}
}

/**
 * @brief Инициализация модуля Recovery
 */
static void
rcvr_init (void)
{
	//
	// Настраиваем таймер сброса снапшота
	//
	ev_init (&g_snapshot_timer, (void*)rcvr_pending_snapshot_run);

	//
	// Инициализируем глобальную таблицу шардов
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		struct Route* route = &g_shards[i];
		bzero (route, sizeof (*route));

		rwlock_init (&route->lock);
		route->proxy_statbase = -1;
	}

	//
	// Настраиваем блокировку шардов
	//
	rcvr_shards_disable (&cfg);

	//
	// Запускаем fiber инициализации и загрузки данных. Этот fiber в первую
	// очередь вернёт управление обратно и инициализация модулей будет
	// продолжена до выхода на цикл обработки событий
	//
	if (!fiber_create ("rcvr/run", rcvr_run))
		panic ("%s: can't start initialization", __func__);
}

/**
 * @brief Проверка новой конфигурации
 */
static int
rcvr_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	int errors = 0;

	//
	// Запрещаем указывать разные порты в *_addr и *_port. Это какая-то
	// ошибка администраторов
	//
	if (net_fixup_addr (&_new->primary_addr, _new->primary_port) < 0)
	{
		say_error ("%s: option 'primary_addr' is overridden by 'primary_port'",
				   __func__);
		++errors;
	}
	if (net_fixup_addr (&_new->secondary_addr, _new->secondary_port) < 0)
	{
		say_error ("%s: option 'secondary_addr' is overridden by 'secondary_port'",
				   __func__);
		++errors;
	}
	if (net_fixup_addr (&_new->tertiary_addr, _new->tertiary_port) < 0)
	{
		say_error ("%s: option 'tertiary_addr' is overridden by 'tertiary_port'",
				   __func__);
		++errors;
	}

	//
	// Проверяем наличие первичного адреса TCP/iproto, без него работать
	// невозможно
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
	// Если задан вторичный адрес, то проверяем его корректность
	//
	if (_new->secondary_addr)
	{
		struct sockaddr_in saddr = {0};
		if (atosin (_new->secondary_addr, &saddr) < 0)
		{
			say_error ("%s: wrong secondary_addr or secondary_port option", __func__);
			++errors;
		}
	}
	//
	// Если задан третичный адрес, то проверяем его корректность
	//
	if (_new->tertiary_addr)
	{
		struct sockaddr_in saddr = {0};
		if (atosin (_new->tertiary_addr, &saddr) < 0)
		{
			say_error ("%s: wrong tertiary_addr or tertiary_port option", __func__);
			++errors;
		}
	}

	//
	// Если задан wal_feeder_addr
	//
	if (_new->wal_feeder_addr && (*_new->wal_feeder_addr != '\0'))
	{
		//
		// При запуске в нормальном режиме уже нельзя вернуться обратно в
		// remote hot standby
		//
		if (rcvr_mode () == RCVR_MODE_PRIMARY)
		{
			say_error ("%s: can't switch into remote hot standby from normal mode",
					   __func__);
			++errors;
		}

		//
		// Проверяем валидность адреса
		//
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
	// Период пересканирования локального журнала не может быть меньше 0.001
	// секунды
	//
	if (_new->wal_rescan_interval < BACKEND_MINTIME)
	{
		say_error ("%s: wal_rescan_delay must be equal or greater than %f second",
				   __func__, BACKEND_MINTIME);
		++errors;
	}

	//
	// Период ресканирования локального журнала должен быть меньше, чем
	// nop_submit_delay
	//
	if (_new->wal_rescan_interval >= _new->nop_submit_delay)
	{
		say_error ("%s: wal_rescan_interval (%f) must be less than nop_submit_delay (%f)",
				   __func__, _new->wal_rescan_interval, cfg.nop_submit_delay);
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
	// обязательно и не может быть меньше чем 0.5 секунды
	//
	if (_new->nop_hb_delay < 0.5)
	{
		say_error ("%s: nop_hb_delay can't be less than 0.5 second", __func__);
		++errors;
	}

	//
	// Задержка отправки подтверждающего NOP должна быть определена обязательно
	// и не может быть меньше 0.1 секунды
	//
	if (_new->nop_submit_delay < 0.1)
	{
		say_error ("%s: nop_submit_delay can't be less than 0.1 second", __func__);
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
	// Проверяем udp_extended
	//
	if ((_new->udp_extended != 0) && (_new->udp_extended != 1))
	{
		say_error ("%s: udp_extended must be 0 or 1", __func__);
		++errors;
	}

	//
	// Размер лога RAFT должен быть либо не ограничен, либо больше количества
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
	// Проверяем корректность задания iproto_ptype
	//
	if ((_new->iproto_ptype != PORT_PRIMARY) && (_new->iproto_ptype != PORT_SECONDARY) && (_new->iproto_ptype != PORT_TERTIARY))
	{
		say_error ("%s: iproto_ptype must be one of 0, 1 or 2", __func__);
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
				// необходимо для того, чтобы исключить ошибки с путаницей заглавных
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
				// для всех типов портов. Если для peer задан PRIMARY адрес, то
				// ошибок для SECONDARY и TERTIARY диагностировано не будет,
				// но будут выдаваться предупреждения при преобразовании
				//
				if (!peer_addr_of_cfg (_new, (*p)->name, PORT_PRIMARY))
				{
					say_error ("%s: can't translate '%s' into PRIMARY address", __func__, (*p)->name);
					++errors;
				}
				if (_new->secondary_addr && !peer_addr_of_cfg (_new, (*p)->name, PORT_SECONDARY))
				{
					say_error ("%s: can't translate '%s' into SECONDARY address", __func__, (*p)->name);
					++errors;
				}
				if (_new->tertiary_addr && !peer_addr_of_cfg (_new, (*p)->name, PORT_TERTIARY))
				{
					say_error ("%s: can't translate '%s' into TERTIARY address", __func__, (*p)->name);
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
			say_error ("%s: shards_create sid:%i is out of range [0, %"PRIu16"]",
					   __func__, (*p)->sid, MAX_SHARDS - 1);
			++errors;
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
	assert (fiber != sched);
	assert (_old);
	assert (_new);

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
	// Настраиваем блокировку шардов
	//
	rcvr_shards_disable (_new);

	//
	// Реакция на смену мастера для режима remote hot standby. Реакция нужна
	// только если в настоящий момент инстанс уже находится в режиме remote
	// hot standby. В остальных случаях ничего не делаем, ну поменялся параметр
	// и поменялся
	//
	if (g_rcvr_hot_standby.reader && ([g_rcvr_hot_standby.reader source] == SHARD_ROW_REMOTE))
	{
		//
		// Буферы для хранения адресов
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
		// и сравнение не выполняем. Если new_wfa == NULL, то  останавливаем
		// загрузку и переходим в нормальный режим работы
		//
		// Вариант переключения при !old_wfa и new_wfa невозможен, так как
		// это переход из нормального режима работы в remote hot standby и
		// он будет отсечён на этапе проверки конфигурации
		//
		if ((old_wfa && !new_wfa) || (old_wfa && new_wfa && (memcmp (old_wfa, new_wfa, sizeof (struct sockaddr_in)) != 0)))
		{
			//
			// При переключении получаем текущее состояние загрузки
			// и сбрасываем lsn, так как инстансы разные
			//
			struct wlog_state* wstate = NULL;
			if (new_wfa)
			{
				wstate = palloc (fiber->pool, sizeof (*wstate));
				memcpy (wstate, [g_rcvr_hot_standby.reader wstate], sizeof (*wstate));
				wstate->lsn = 0;
			}

			//
			// Останавливаем загрузку
			//
			rpool_free (&g_rcvr_hot_standby);
			assert (!g_rcvr_hot_standby.reader);
			assert (!g_rcvr_hot_standby.hot_standby);

			//
			// Если надо будет качать данные с нового инстанса
			//
			if (new_wfa)
			{
				//
				// Подключаемся к новому инстансу
				//
				g_rcvr_hot_standby.reader = [[WLogReaderRemote alloc] init_with_peer:new_wfa ver:cfg.wal_feeder_ver];
				//
				// Запускаем загрузку с нового инстанса начиная с состояния
				// от предыдущей загрузки
				//
				[g_rcvr_hot_standby.reader restart_with_wstate:wstate];

				//
				// Запускаем fiber загрузки данных
				//
				fiber_create ("rcvr/hot_standby", rpool_hot_standby, &g_rcvr_hot_standby);
			}
			//
			// Если это переход в нормальный режим работы, то запускаем
			// задачи поддержки нормального режима
			//
			else
			{
				rcvr_normal_support ();
			}

			//
			// Перезапускаем модули в новом режиме. Для переподключения к
			// другому инстансу при сохранении режима тоже перезапускаем
			// чтобы можно было среагировать на смену инстанса
			//
			module_restart_next ();
			foreach_module (m)
				module_restart (m);
		}
	}

	//
	// Перезагрузку конфигурации для пула загрузчиков вызываем строго здесь,
	// так как он полностью остановит все загрузки, а последующий рестарт
	// шардов их заново запустит, если необходимо
	//
	rpool_reload (_old, _new);

	//
	// В любом случае перезапускаем шарды, так как необходимо, чтобы они
	// перешли в режим лидера или фолловера на данном инстансе с учётом
	// нового режима работы и/или новых идентификаторов инстансов и их
	// новых адресов и портов
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (rcvr_shard (i))
		{
			wlock (rcvr_lock (i));
			[rcvr_shard (i) run];
			wunlock (rcvr_lock (i));
		}
	}
}

//
// Подсистема оформлена как внутренний модуль
//
static const char* g_module_depend[] = {"net", "wlog", "notify", NULL};
static struct tnt_module g_module_rcvr =
{
	.name          = "recovery",
	.depend        = g_module_depend,
	.init          = rcvr_init,
	.check_config  = rcvr_config_check,
	.reload_config = rcvr_config_reload,
};

register_module (g_module_rcvr)
register_source ()
