/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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
#import <admin.h>
#import <fiber.h>
#import <iproto.h>
#import <log_io.h>
#import <palloc.h>
#import <salloc.h>
#import <say.h>
#import <net_io.h>
#import <octopus.h>
#import <index.h>
#import <octopus_version.h>
#import <cfg/defs.h>
#import <stat.h>
#import <graphite.h>

#include <third_party/gopt/gopt.h>

#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <sys/resource.h>
#include <sys/ioctl.h>
#include <sys/file.h>
#include <fcntl.h>
#include <pwd.h>
#include <unistd.h>
#include <getopt.h>
#include <libgen.h>
#include <sysexits.h>
#if HAVE_CLOCK_GETTIME
#include <time.h>
#endif
#include <sys/time.h>
#if HAVE_SYS_PRCTL_H
# include <sys/prctl.h>
#endif
#include <sys/utsname.h>

#include <sched.h>

#if OCT_SPAWNER
#include <spawn_child.h>
#endif

#include <log_io.h>
#include <log_io_recovery.h>

struct tnt_module* g_modules_head;

#define DEFAULT_CFG_FILENAME "octopus.cfg"
const char *cfg_filename = DEFAULT_CFG_FILENAME;
char *cfg_filename_fullpath = NULL;
char *binary_filename;
bool init_storage, booting = true;
static void *opt = NULL;

char cfg_err_buf[1024], *cfg_err;
int cfg_err_len, cfg_err_offt;
struct octopus_cfg cfg;

#if OCT_CHILDREN
int keepalive_pipe[2] = {-1, -1};
#endif
extern int daemonize(int nochdir, int noclose);
void out_warning(int v, char *format, ...);

u64 seed[2] = {0, 0};

static void
fill_seed() {
#define ROTL(h,k) (((h) << (k)) | ((h) >> (64-(k))))
	if (cfg.seed == NULL) {
		int fd = open("/dev/urandom", O_RDONLY);
		if (fd < 0)
			panic ("%s: can't open /dev/urandom", __func__);
		int r = read(fd, seed, sizeof(seed)); (void)r;
		close(fd);
#if HAVE_CLOCK_GETTIME
		struct timespec ts = {0,0};
		clock_gettime(CLOCK_REALTIME, &ts);
		seed[0] ^= ts.tv_sec;
		seed[1] ^= ts.tv_nsec;
#else
		struct timeval tv = {0, 0};
		gettimeofday (&tv, NULL);
		seed[0] ^= tv.tv_sec;
		seed[1] ^= tv.tv_usec;
#endif
		for (r=0;r<5;r++) {
			seed[1] ^= seed[0]; seed[1] -= ROTL(seed[0], 41);
			seed[0] ^= seed[1]; seed[0] -= ROTL(seed[1], 18);
			seed[1] ^= seed[0]; seed[1] -= ROTL(seed[0], 53);
			seed[0] ^= seed[1]; seed[0] -= ROTL(seed[1], 39);
		}
	} else {
		int len = strlen(cfg.seed);
		int i;
		if (len == 0 || (len & 1) != 0) {
			raise_fast("seed should be non-empty hex string");
		}
		if (len > 32) len = 32;
		for (i=0; i<len; i+=2) {
			bool good = (cfg.seed[i] >= '0' && cfg.seed[i] <= '9') ||
				((cfg.seed[i]&0xdf) >= 'A' && (cfg.seed[i]&0xdf) <= 'F');
			good = good && ((cfg.seed[i+1] >= '0' && cfg.seed[i+1] <= '9') ||
				((cfg.seed[i+1]&0xdf) >= 'A' && (cfg.seed[i+1]&0xdf) <= 'F'));
			if (!good)
				raise_fast("seed should be hex string");
			uint64_t c = (cfg.seed[i] & 0xf) + (cfg.seed[i]  <='9'?0:9);
			c = (c*16) + (cfg.seed[i+1]&0xf) + (cfg.seed[i+1]<='9'?0:9);
			if (i < 16)
				seed[0] |= c << (i*4);
			else
				seed[1] |= c << ((i-16)*4);
		}
		if (seed[0] == 0 && seed[1] == 0) {
			raise_fast("seed should be hex string for non-zero binary");
		}
	}
}

static void
reset_cfg_err()
{
	cfg_err = cfg_err_buf;
	*cfg_err = 0;
	cfg_err_offt = 0;
	cfg_err_len = sizeof(cfg_err_buf);
}

static i32
load_cfg (struct octopus_cfg* _conf, i32 _check_rdonly)
{
	reset_cfg_err ();

	FILE *f;
	if (cfg_filename_fullpath)
		f = fopen (cfg_filename_fullpath, "r");
	else
		f = fopen (cfg_filename, "r");

	if (f == NULL) {
		out_warning(0, "can't open config `%s'", cfg_filename);

		return -1;
	}

	i32 n_accepted = 0;
	i32 n_skipped = 0;
	i32 n_optional = 0;
	parse_cfg_file_octopus_cfg (_conf, f, _check_rdonly, &n_accepted, &n_skipped, &n_optional);
	fclose (f);

	//
	// Проверяем загруженные из конфигурационного файла параметры
	//
	if (_check_rdonly && ((n_accepted == 0) || (n_skipped != 0)))
	{
		say_error ("%s: accepted options is 0 (really %"PRIi32") or skipped options is not 0 (really %"PRIi32")",
				   __func__, n_accepted, n_skipped);
		return -1;
	}
	if (check_cfg_octopus_cfg (_conf) != 0)
	{
		say_error ("%s: check config options failed", __func__);
		return -1;
	}

	//
	// Запускаем процедуру проверки конфигурации для модулей. Это необходимо
	// делать всегда при загрузке конфигурации, так как эти процедуры могут
	// модифицировать параметры конфигурации
	//
	foreach_module (m)
	{
		if (m->check_config && (m->check_config (_conf) < 0))
		{
			say_error ("%s: module %s check is failed", __func__,
					   m->name ? m->name : "noname");
			return -1;
		}
	}

	return 0;
}

/**
 * @brief Перезагрузка конфигурации базовой части octopus
 *
 * Некоторые вещи нельзя проверить чисто по данным конфигурации не попробовав
 * применить их. Поэтому в отличии от остальных функций применения конфигурации
 * данная функция может вернуть ошибку чтобы вызывающая функция могла прервать
 * применение конфигурации.
 */
static int
core_reload_config (struct octopus_cfg* _old, struct octopus_cfg* _new)
{
	if ((_old->mlock == 0) && (_new->mlock == 1))
	{
		if (apply_mlockall () < 0)
			return -1;
	}
	else if ((_old->mlock == 1) && (_new->mlock == 0))
	{
		if (apply_munlockall () < 0)
			return -1;
	}

	return 0;
}

int
reload_cfg ()
{
	//
	// Перезагрузку конфигурации можно вызывать только из дополнительных
	// нитей, так как потенциально функции перезагрузки конфигурации модулей
	// могут отдавать управление ожидания выполнения каких-то условий
	//
	assert (fiber != sched);

	//
	// Блокируем параллельный запуск нескольких перезагрузок
	// конфигурации
	//
	static bool g_reload_cfg_run = false;
	if (g_reload_cfg_run)
	{
		say_warn ("%s: concurrent reload config is disallowed", __func__);
		return -1;
	}
	g_reload_cfg_run = true;

	//
	// Загружаем конфигурацию
	//
	@try
	{
		say_info ("reloading config");

		//
		// Загружаем новую конфигурацию поверх конфигурации "по умолчанию"
		// вместе с параметрами "только для чтения" и с проверкой корректности
		// параметров для модулей
		//
		struct octopus_cfg newc;
		memset (&newc, 0, sizeof (newc));
		if (fill_default_octopus_cfg (&newc) != 0)
		{
			say_error ("%s: can't set defaults for config placeholder", __func__);

			destroy_octopus_cfg (&newc);
			return -1;
		}
		if (load_cfg (&newc, 0) < 0)
		{
			say_error ("%s: can't load new config %s with module checking: %s", __func__,
					   cfg_filename_fullpath ? cfg_filename_fullpath : cfg_filename, cfg_err);

			destroy_octopus_cfg (&newc);
			return -1;
		}

		//
		// Сравниваем параметры "только для чтения" для текущего конфига и
		// нового (они не должны поменять свои значения)
		//
		char* diff = cmp_octopus_cfg (&cfg, &newc, 1);
		if (diff)
		{
			say_error ("%s: could not accept read only '%s' option", __func__, diff);

			destroy_octopus_cfg (&newc);
			return -1;
		}

		//
		// Перемещаем предыдущую конфигурацию во временную переменную
		//
		struct octopus_cfg oldc = cfg;
		//
		// Перемещаем новую конфигурацию в текущую
		//
		cfg = newc;

		//
		// Применяем базовые конфигурационные параметры с откатом при ошибке
		//
		if (core_reload_config (&oldc, &newc) < 0)
		{
			say_error ("%s: could not apply core option", __func__);

			destroy_octopus_cfg (&newc);
			cfg = oldc;
			return -1;
		}
		//
		// Применяем новую конфигурацию к модулям (здесь ошибок не ожидаем)
		//
		foreach_module (m)
		{
			if (m->reload_config)
				m->reload_config (&oldc, &newc);
		}

		//
		// Удаляем старую конфигурациб
		//
		destroy_octopus_cfg (&oldc);

		//
		// Если были, то выводим предупреждения загрузки конфигурации
		//
		if (cfg_err_offt)
			say_warn ("%s: config warnings: %s", __func__, cfg_err);

		say_info ("config reload: OK");
	}
	@finally
	{
		g_reload_cfg_run = false;
	}

	return 0;
}

/**
 * @brief Запустить перезагрузку конфигурации по сигналу @a SIGUSR2
 */
static void
reload_config (void* _ev _unused_, int _events _unused_)
{
	fiber_create ("octopus/reload_cfg", (void*)reload_cfg);
}

struct tnt_module*
module (const char* _name)
{
	assert (_name);

	foreach_module (m)
	{
		if (!m->name)
			continue;

		if (strcasecmp (_name, m->name) == 0)
			return m;
	}

	return NULL;
}

void
module_init (struct tnt_module* _mod)
{
	assert (_mod);

	//
	// Пропускаем уже инициализированные модули
	//
	if (_mod->__state == TNT_MODULE_INITED)
		return;

	//
	// Ошибка. Повторная попытка инициализировать модуль, который уже
	// находится в процессе инициализации
	//
	if (_mod->__state == TNT_MODULE_INPROGRESS)
		panic ("%s: circular module dependency detected on module %s",
				__func__, _mod->name);

	//
	// Начата инициализация модуля
	//
	say_debug ("%s: initialize module '%s' ...", __func__, _mod->name ?: "");
	_mod->__state = TNT_MODULE_INPROGRESS;

	//
	// Инициализация всех модулей, в списке before которых указан
	// данный модуль
	//
	if (_mod->name)
	{
		foreach_module (m)
		{
			if (!m->before)
				continue;

			for (int i = 0; m->before[i]; ++i)
			{
				if (strcasecmp (m->before[i], _mod->name) == 0)
					module_init (m);
			}
		}
	}

	//
	// Инициализация всех модулей, которые должны быть инициализированы
	// перед данным модулем
	//
	if (_mod->depend)
	{
		for (int i = 0; _mod->depend[i]; ++i)
		{
			//
			// Имя модуля в списке зависимостей может начинаться с '?'
			//
			struct tnt_module* dep = NULL;
			if (_mod->depend[i][0] == '?')
				dep = module (_mod->depend[i] + 1);
			else
				dep = module (_mod->depend[i]);

			//
			// Если модуля нет
			//
			if (!dep)
			{
				//
				// Если имя модуля в списке зависимостей начинается с '?', то
				// зависимость не критическая и данный модуль может отсутствовать
				// в скомилированном бинарнике
				//
				if (_mod->depend[i][0] == '?')
					say_warn ("%s: dependency module '%s' not registered",
							  __func__, _mod->depend[i] + 1);
				else
					panic ("%s: dependency module '%s' not registered",
						   __func__, _mod->depend[i]);
				continue;
			}

			//
			// Инициализируем модуль, от которого зависит данный
			//
			module_init (dep);
		}
	}

	//
	// Если задано, то запускаем инициализацию заданного модуля
	//
	if (_mod->init)
		_mod->init ();

	//
	// Инициализация модуля завершена
	//
	_mod->__state = TNT_MODULE_INITED;
	say_debug ("%s: initialize module '%s' done", __func__, _mod->name ?: "");
}

/**
 * @brief Счётчик перезапусков
 *
 * Поскольку данный счётчик проверяется только на равно, то его сброс в 0
 * при переполнении нас не волнует.
 */
static u32 g_module_restart = 0;

void
module_restart_next ()
{
	++g_module_restart;
}

void
module_restart (struct tnt_module* _m)
{
	assert (_m);

	//
	// Пропускаем уже перезапущенные для данного рестарта модули
	//
	if (_m->__restarted == g_module_restart)
		return;

	//
	// Начат перезапуск модуля
	//
	say_debug ("%s: restart module '%s' ...", __func__, _m->name ?: "");

	//
	// Перезапуск всех модулей, в списке before которых указан
	// данный модуль
	//
	if (_m->name)
	{
		foreach_module (m)
		{
			if (!m->before)
				continue;

			for (int i = 0; m->before[i]; ++i)
			{
				if (strcasecmp (m->before[i], _m->name) == 0)
					module_restart (m);
			}
		}
	}

	//
	// Перезапуск всех модулей, которые должны быть перезапущены
	// перед данным модулем
	//
	if (_m->depend)
	{
		for (int i = 0; _m->depend[i]; ++i)
		{
			//
			// Имя модуля в списке зависимостей может начинаться с '?'
			//
			struct tnt_module* dep = NULL;
			if (_m->depend[i][0] == '?')
				dep = module (_m->depend[i] + 1);
			else
				dep = module (_m->depend[i]);

			//
			// Если модуля нет, то просто его пропускаем, так как проверка
			// корректности такой ситуации была выполнена на этапе начальной
			// инициализации
			//
			if (!dep)
				continue;

			//
			// Перезапускаем модуль, от которого зависит данный
			//
			module_restart (dep);
		}
	}

	//
	// Если задано, то перезапускаем заданный модуль
	//
	if (_m->restart)
		_m->restart ();

	//
	// Перезапуск модуля завершён
	//
	_m->__restarted = g_module_restart;
	say_debug ("%s: restart module '%s' done", __func__, _m->name ?: "");
}

void
__register_module (struct tnt_module* _m)
{
	assert (_m);

	_m->__next = g_modules_head;
	g_modules_head = _m;
}

const char*
octopus_version ()
{
	//
	// В версии перечисляются только модули с именами и версиями. Это
	// позволяет однозначно идентифицировать сборку octopus и при этом
	// обеспечивает минимальный размер строки версии
	//
	static char* g_version = NULL;
	if (!g_version)
	{
		//
		// Вычисляем размер строки версии
		//
		size_t len = 1; /* '\0' */
		len += strlen ("bundle:") + strlen (octopus_bundle_string) + 1/* ' ' */;
		len += strlen ("core:") + strlen (octopus_version_string);
		foreach_module (m)
		{
			if (m->name && m->version)
				len += 1/* ' ' */ + strlen (m->name) + 1/* ':' */ + strlen (m->version);
		}

		//
		// Конструируем строку версии
		//
		g_version    = xmalloc (len);
		g_version[0] = 0;
		strcat (g_version, "bundle:");
		strcat (g_version, octopus_bundle_string);
		strcat (g_version, " ");
		strcat (g_version, "core:");
		strcat (g_version, octopus_version_string);
		foreach_module (m)
		{
			if (m->name && m->version)
			{
				strcat (g_version, " ");
				strcat (g_version, m->name);
				strcat (g_version, ":");
				strcat (g_version, m->version);
			}
		}
	}

	return g_version;
}

unsigned
tnt_uptime ()
{
	static ev_tstamp boot = 0.0;
	if (unlikely (boot == 0))
		boot = ev_now ();

	return (unsigned)(ev_now () - boot);
}

#if OCT_RECOVERY
/**
 * @brief Сброс снапшота по сигналу делаем в отдельной нити, так как
 *        она может повиснуть на yield
 */
static void
save_snapshot_fb ()
{
	//
	// Принудительно разрываем журнал
	//
	if (!rcvr_wlog_cut ())
		return;
	//
	// Запускаем сброс снапшота
	//
	if (!rcvr_snapshot_request ())
		say_warn ("%s: can't request snapshot, check mode, shards state and request it again ...", __func__);
}

/**
 * @brief Запланировать сброс снапшота по сигналу @a SIGUSR1
 */
static void
save_snapshot (void* _ev _unused_, int _events _unused_)
{
	fiber_create ("octopus/snapshot", (void*)save_snapshot_fb);
}

/**
 * @brief Разослать всем инстансам сообщение о том, что данный инстанс
 *        больше не может быть лидером
 *
 * Функция синхронная и может вызываться из обработчиков сигналов. В процессе
 * выполнения выполняет передачу управления другим нитям. Однако не выполняет
 * никакого ожидания в процессе работы.
 */
static void
notify_nl2all (void)
{
	if (getpid () == master_pid)
		rcvr_notify_forceall (MSG_PING_NL);
	else
		say_warn ("%s: it is not a main process or it is beholder, no PING NL sent",
				  __func__);
}

/**
 * @brief Перехватываем сигналы прерывания выполнения программы
 *
 * Основная задача данной функции --- разослать всем инстансам сообщение,
 * что данный инстанс больще не может выполнять роль лидера для шардов,
 * чтобы RAFT-шарды как можно быстрее выбрали себе нового лидера.
 */
static void
sig_abrt (int _sig)
{
	notify_nl2all ();

	switch (_sig)
	{
		case SIGILL:
			panic ("%s: SIGILL received, terminating", __func__);
			break;

		case SIGABRT:
			panic ("%s: SIGABRT received, terminating", __func__);
			break;

		case SIGSEGV:
			panic ("%s: SIGSEGV received, terminating", __func__);
			break;
	}

	_exit (EXIT_FAILURE);
}
#endif

static void
sig_int (int _sig _unused_)
{
	say_info ("SIGINT or SIGTERM received, terminating");

	//
	// Если установлен флаг конфигурации и для данного процесса не запущен
	// процесс бихолдера, то рассылаем уведомление MSG_PING_NL
	//
	if ((cfg.sigint_send_noleader != 0) && (beholder_is_run () == 0))
		notify_nl2all ();

#ifdef COVERAGE
	__gcov_flush ();
#endif

	if (master_pid == getpid ())
		exit (EXIT_SUCCESS);
	else
		_exit (EXIT_SUCCESS);
}

static void
signal_init(void)
{
	struct sigaction sa;
	memset(&sa, 0, sizeof(sa));
	sigemptyset(&sa.sa_mask);

	sa.sa_handler = SIG_IGN;
	if (sigaction(SIGPIPE, &sa, 0) < 0)
		goto error;

	sa.sa_handler = sig_int;
	if ((sigaction (SIGINT , &sa, 0) < 0) ||
		(sigaction (SIGTERM, &sa, 0) < 0) ||
		(sigaction (SIGHUP , &sa, 0) < 0))
	{
		goto error;
	}

#if OCT_RECOVERY
	sa.sa_handler = sig_abrt;
	if ((sigaction (SIGILL , &sa, 0) < 0)/* ||
	    (sigaction (SIGABRT, &sa, 0) < 0) ||
	    (sigaction (SIGSEGV, &sa, 0) < 0)*/)
	{
		goto error;
	}
#endif

	return;

error:
	say_syserror ("sigaction");
	exit (EX_OSERR);
}

/**
 * @brief Идентификатор основного PID-файла
 */
static int g_pid_file = -1;

/**
 * @brief Идентификатор PID-файла дополнительного процесса (бихолдер)
 */
static int g_pid_file2 = -1;

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

/**
 * @brief Записать
 */
static void
write_pid (int _pid_file, const char* _file)
{
	//
	// Проверяем размер PID-файла, если он не пуст, то мы обнаружили PID-файл,
	// который остался от предыдущего запуска и мы его обнуляем для собственного
	// использования
	//
	struct stat st;
	if (fstat (_pid_file, &st))
		panic_syserror ("could not get fstat of pid_file '%s'", _file);
	if (st.st_size > 0)
	{
		say_info ("updating a stale pid file '%s'", _file);
		if (ftruncate (_pid_file, 0) < 0)
			panic_syserror ("could not truncate pid file '%s'", _file);
	}

	//
	// Пишем номер процесса в PID-файл
	//
	char buf[16] = {0};
	int n = snprintf (buf, sizeof (buf) - 1, "%"PRIi32"\n", master_pid);
	if (write (_pid_file, buf, n) != n)
		panic_syserror ("could not write to pid file '%s'", _file);
}

/**
 * @brief Создание PID-файла при запуске процесса
 */
static void
create_pid (void)
{
	//
	// Имя PID-файла дополнительного процесса генерируем автоматически
	//
	char cfg_pid_file2[strlen (cfg.pid_file) + 4];
	memset (cfg_pid_file2, 0, sizeof (cfg_pid_file2));
	snprintf (cfg_pid_file2, sizeof (cfg_pid_file2) - 1, "%s-2", cfg.pid_file);

	//
	// Сначала проверяем наличие PID-файла дополнительного процесса,
	// если он есть и дополнительный процесс запущен, то новый процесс
	// не стартует в любом случае
	//
	g_pid_file2 = open (cfg_pid_file2, O_CREAT|O_CLOEXEC|O_RDWR|O_SYNC, 0644);
	if (g_pid_file2 < 0)
		panic_syserror ("could not open/create pid file '%s'", cfg_pid_file2);
	if (flock (g_pid_file2, LOCK_EX|LOCK_NB) < 0)
		panic ("the [standby/beholder] daemon is already running");

	//
	// Теперь проверяем наличие PID-файла основного процесса
	//
	g_pid_file = open (cfg.pid_file, O_CREAT|O_CLOEXEC|O_RDWR|O_SYNC, 0644);
	if (g_pid_file < 0)
		panic_syserror ("could not open/create pid file '%s'", cfg.pid_file);
	if (flock (g_pid_file, LOCK_EX|LOCK_NB) < 0)
	{
		if (!cfg.local_hot_standby)
			panic ("the [primary] daemon is already running and [standby/beholder] mode is disabled");

		//
		// Для standby/beholder запуска закрываем pid-файл основного процесса,
		// но не пытаемся его удалить
		//
		close (g_pid_file);
		g_pid_file = -1;
	}

	//
	// Если здесь у нас открыт PID-файл основного процесса и захвачена на него
	// блокировка, то закрываем и удаляем PID-файл дополнительного процесса. Он
	// больше не нужен, мы стартуем как основной
	//
	if (g_pid_file >= 0)
	{
		assert (g_pid_file2 >= 0);

		close (g_pid_file2);
		g_pid_file2 = -1;
		unlink (cfg_pid_file2);
	}

	//
	// Здесь должен остаться открытым только один PID-файл
	//
	assert (((g_pid_file < 0) && (g_pid_file2 >= 0)) || ((g_pid_file >= 0) && (g_pid_file2 < 0)));

	//
	// Здесь нам нужно записать в открытый PID-файл номер нашего процесса
	//
	if (g_pid_file >= 0)
		write_pid (g_pid_file, cfg.pid_file);
	else
		write_pid (g_pid_file2, cfg_pid_file2);
}

/**
 * @brief Удалить открытый ранее файл с идентификатором процесса
 */
static void
remove_pid (void)
{
	if (getpid () == master_pid)
	{
		assert (((g_pid_file < 0) && (g_pid_file2 >= 0)) || ((g_pid_file >= 0) && (g_pid_file2 < 0)));

		if (g_pid_file >= 0)
		{
			close (g_pid_file);
			g_pid_file = -1;
			unlink (cfg.pid_file);
		}
		else
		{
			assert (cfg.local_hot_standby);

			close (g_pid_file2);
			g_pid_file2 = -1;

			char cfg_pid_file2[strlen (cfg.pid_file) + 4];
			memset (cfg_pid_file2, 0, sizeof (cfg_pid_file2));
			snprintf (cfg_pid_file2, sizeof (cfg_pid_file2) - 1, "%s-2", cfg.pid_file);
			unlink (cfg_pid_file2);
		}
	}
	else
	{
		say_warn ("%s: not a main process", __func__);
	}
}

bool
primary_pid_locked (void)
{
	return g_pid_file >= 0;
}

pid_t
beholder_is_run (void)
{
	//
	// Если это процесс биходера, то всегда возвращаем 0
	//
	if ((g_pid_file < 0) || (g_pid_file2 >= 0))
		return 0;

	//
	// Имя PID-файла дополнительного процесса генерируем автоматически
	//
	char cfg_pid_file2[strlen (cfg.pid_file) + 4];
	memset (cfg_pid_file2, 0, sizeof (cfg_pid_file2));
	snprintf (cfg_pid_file2, sizeof (cfg_pid_file2) - 1, "%s-2", cfg.pid_file);

	//
	// Проверяем PID-файл процесса бихолдера без его перезаписывания. Если
	// его нет, то считаем, что процесс бихолдер не запущен
	//
	int pid_file2 = open (cfg_pid_file2, O_CLOEXEC|O_RDONLY|O_SYNC, 0644);
	if (pid_file2 < 0)
		return 0;

	pid_t pid = 0;
	@try
	{
		//
		// Проверяем, можем ли мы захватить его блокировку. Если не можем,
		// то считаем, что процесс бихолдера запущен
		//
		if (flock (pid_file2, LOCK_EX|LOCK_NB) < 0)
		{
			//
			// Читаем из файла PID процесса бихолдера
			//
			char buf[64];
			memset (buf, 0, sizeof (buf));
			if (read (pid_file2, buf, sizeof (buf) - 1) <= 0)
			{
				say_error ("%s: can't read pid file '%s'", __func__, cfg_pid_file2);
				return 0;
			}

			//
			// Преобразуем прочитанную строку в целое число и возвращаем его
			//
			pid = strtol (buf, NULL, 10);
		}
	}
	@finally
	{
		close (pid_file2);
	}

	return pid;
}

bool
wait4primary_pid (void)
{
	//
	// Если мы находимся в режиме дополнительного процесса
	//
	if (g_pid_file2 >= 0)
	{
		assert (cfg.local_hot_standby);

		//
		// Пока не захвачена блокировка PID-файла основного процесса
		//
		while (g_pid_file < 0)
		{
			//
			// Открываем PID-файл основного процесса
			//
			g_pid_file = open (cfg.pid_file, O_CREAT|O_CLOEXEC|O_RDWR|O_SYNC, 0644);
			if (g_pid_file < 0)
				panic_syserror ("could not open/create pid file '%s'", cfg.pid_file);

			//
			// Если его невозможно заблокировать, значит основной процесс все
			// ещё работает и нужно ждать
			//
			if (flock (g_pid_file, LOCK_EX|LOCK_NB) < 0)
			{
				//
				// Закрываем PID-файл основного процесса
				//
				close (g_pid_file);
				g_pid_file = -1;

				//
				// Будем пытаться повторно захватить его через 1 секунду
				//
				if (fiber_sleep (1.0) < 0)
				{
					say_warn ("%s: can't acquire exclusive lock on pid file '%s' due "
							  "sleep canceling", __func__, cfg.pid_file);
					return false;
				}

				continue;
			}

			//
			// Здесь PID-файл основного процесса успешно захвачен, больше никто
			// запуститься как основной процесс не сможет. Удаляем дополнительный
			// PID-файл и запускаемся как основной процесс
			//
			close (g_pid_file2);
			g_pid_file2 = -1;

			char cfg_pid_file2[strlen (cfg.pid_file) + 4];
			memset (cfg_pid_file2, 0, sizeof (cfg_pid_file2));
			snprintf (cfg_pid_file2, sizeof (cfg_pid_file2) - 1, "%s-2", cfg.pid_file);
			unlink (cfg_pid_file2);

			//
			// Пишем свой идентификатор в PID-файл основного процесса
			//
			write_pid (g_pid_file, cfg.pid_file);
		}
	}

	say_info ("%s: pid file '%s' exclusive lock acquired", __func__, cfg.pid_file);
	return true;
}

/**
 * @brief Закрыть все файловые дескрипторы процесса, чтобы позволить
 *        процессу бихолдера как можно быстрее начать работу
 *
 * Выянилось, что основной процесс при большом количестве данных может
 * завершаться ощутимое время (например около 7 секунд). При этом он уже
 * не обслуживает входящие запроса и не даёт начать их обслуживать
 * процессу-бихолдеру. Поэтому при нормальном завершении процесса сразу
 * закрываем все дескрипторы, чтобы бихолдер мог максимально быстро
 * встать на замену и начать нормальную работу. Оставляем только
 * дескрипторы для работы лога чтобы выводить сообщения.
 */
static void
closeallfds ()
{
	say_info ("%s: ...", __func__);
	close_all_xcpt (2, stderrfd, sayfd);
	say_info ("%s: done", __func__);
}

#if OCT_CHILDREN
void
_keepalive_read(ev_io* e _unused_, int events _unused_)
{
	assert(e != NULL && e->fd == keepalive_pipe[0]);
	keepalive_read();
}

static void
keepalive_pipe_init()
{
	int one = 1;
	if (pipe(keepalive_pipe) == -1 || ioctl(keepalive_pipe[0], FIONBIO, &one) == -1) {
		say_syserror("can't create keepalive pipe");
		exit(1);
	}
}
#endif

static void
octopus_ev_backgroud_tasks ()
{
	//
	// Если задано увеличение лимита размера коры до максимального значения,
	// то настраиваем таймер. Делаем задержку от начала запуска до момента
	// увеличения в одну минуту плюс заданное время в секундах
	//
	// FIXME: смысл введения такой задержки пока мне не понятен. Осталось
	//        от Юры. Я только сделал возможность устанавливать задержку
	//        в секундах, чтобы можно было ловить сегфолты максимально
	//        быстро. А то иногда сегфолтится раньше чем увеличивается
	//        лимит, кора не сбрасывается и ничего не понятно
	//
	if (cfg.coredump > 0)
	{
		static ev_timer g_coredump_timer = { .coro = 0 };
		ev_timer_init  (&g_coredump_timer, maximize_core_rlimit, 60.0 + cfg.coredump, 0);
		ev_timer_start (&g_coredump_timer);
	}

#if OCT_CHILDREN
	static ev_io g_keepalive_ev = { .coro = 0 };
	ev_io_init  (&g_keepalive_ev, _keepalive_read, keepalive_pipe[0], EV_READ);
	ev_io_start (&g_keepalive_ev);
#endif
}

static void
malloc_report (int _base, void* _data _unused_)
{
	assert (_base >= 0);

	double used       = 0.0;
	double arena_used = 0.0;
	size_t size       = malloc_usage (&used, &arena_used);

	stat_gauge_named (_base, "malloc.size"      , 12, size);
	stat_gauge_named (_base, "malloc.arena_used", 17, arena_used);
	stat_gauge_named (_base, "malloc.used"      , 11, used);
}

char **octopus_argv;
static int
octopus(int argc, char **argv)
{
	octopus_argv = argv;
#if CFG_snap_dir
	const char *cat_filename = NULL;
#endif
	const char *cfg_paramname = NULL;

	master_pid = getpid();
	srand(master_pid);
#ifdef HAVE_LIBELF
	if (access(argv[0], R_OK) == 0 && strchr(argv[0], '/') != NULL)
		load_symbols(argv[0]);
	else if (access("/proc/self/exe", R_OK) == 0)
		load_symbols("/proc/self/exe");
	else
		say_warn("unable to load symbols");
#endif
	argv = init_set_proc_title(argc, argv);

	const void *opt_def =
		gopt_start(gopt_option('g', GOPT_ARG, gopt_shorts(0),
				       gopt_longs("cfg-get", "cfg_get"),
				       "=KEY", "return a value from configuration file described by KEY"),
			   gopt_option('k', 0, gopt_shorts(0),
				       gopt_longs("check-config"),
				       NULL, "Check configuration file for errors"),
			   gopt_option('c', GOPT_ARG, gopt_shorts('c'),
				       gopt_longs("config"),
				       "=FILE", "path to configuration file (default: " DEFAULT_CFG_FILENAME ")"),
#if CFG_snap_dir
			   gopt_option('C', GOPT_ARG, gopt_shorts(0), gopt_longs("cat"),
					   "=FILE|LSN", "cat snap/wlog to stdout from givent FILE or "
									"to givent LSN in readable format and exit"),
			   gopt_option('S', GOPT_ARG, gopt_shorts(0), gopt_longs("shard"),
					   "=SHARD", "when cat snap/wlog to stdout filter out all records "
								 "except givent shard"),
			   gopt_option('M', GOPT_ARG, gopt_shorts(0), gopt_longs("module"),
					   "=MODULE", "when cat wlog FILE to stdout use given module as "
								  "default module to decode records"),
			   gopt_option('i', 0, gopt_shorts('i'),
					   gopt_longs("init-storage"),
					   NULL, "initialize storage (an empty snapshot file) and exit"),
#endif
			   gopt_option('v', GOPT_ARG|GOPT_REPEAT, gopt_shorts('v'), gopt_longs("verbose"),
				       "=LEVEL", "increase verbosity level of particular source or ALL; where LEVEL is n|ALL[=n]|filename[=n] , n = 1..6"),
			   gopt_option('H', 0, gopt_shorts(0), gopt_longs("list-sources"),
				       NULL, "list known sources"),
			   gopt_option('e', GOPT_REPEAT, gopt_shorts('e'), gopt_longs("stderr"),
				       NULL, "Duplicate log output to stderr"),
			   gopt_option('D', 0, gopt_shorts('D'), gopt_longs("daemonize"),
				       NULL, "redirect input/output streams to a log file and run as daemon"),
			   gopt_option('h', 0, gopt_shorts('h', '?'), gopt_longs("help"),
				       NULL, "display this help and exit"),
			   gopt_option('V', 0, gopt_shorts('V'), gopt_longs("version"),
				       NULL, "print program version and exit"));

	opt = gopt_sort(&argc, (const char **)argv, opt_def);
	binary_filename = argv[0];

	if (gopt(opt, 'V')) {
		puts(octopus_version());
		return 0;
	}

	if (gopt(opt, 'h')) {
		puts("Octopus -- an efficient in-memory data store.");
		printf("Usage: %s [OPTIONS]\n", basename(argv[0]));
		puts("");
		gopt_help(opt_def);
		puts("");
		return 0;
	}

	if (gopt(opt, 'H')) {
		say_list_sources();
		return 0;
	}

#if CFG_snap_dir && CFG_wal_dir
	if (gopt_arg (opt, 'C', &cat_filename))
	{
		//
		// Сначала устанавливаем конфигурацию по умолчанию
		//
		fill_default_octopus_cfg (&cfg);

		//
		// Потом грузим конфигурацию, заданную в параметре командной строки
		// если есть
		//
		if (gopt_arg (opt, 'c', &cfg_filename))
		{
			if (load_cfg (&cfg, 0) != 0)
				panic ("can't load config: %s", cfg_err);
		}

		//
		// И только после этого запускаем конфигурирование необходимых
		// подсистем. Они будут использовать загруженную конфигурацию
		//
		salloc_init (0, cfg.slab_alloc_minimal, cfg.slab_alloc_factor, false);
		fiber_init (NULL);

		//
		// Параметры работы
		//
		set_proc_title ("cat %s", cat_filename);

		//
		// Декодируем шард
		//
		u16 sid = SHARD_ID_UNDEFINED;
		{
			const char* ashard = NULL;
			if (gopt_arg (opt, 'S', &ashard))
			{
				sid = strtoul (ashard, NULL, 10);
				if (sid >= MAX_SHARDS)
				{
					say_error ("given shard number [%"PRIu16"] must be less than %i", sid, MAX_SHARDS);
					exit (EXIT_FAILURE);
				}
			}
		}

		//
		// Если имя представляет собой имя файла
		//
		if ((strchr (cat_filename, '.') != 0) || (strchr (cat_filename, '/') != 0))
		{
			if (access(cat_filename, R_OK) == -1)
			{
				say_syserror ("access(\"%s\")", cat_filename);
				exit (EX_OSFILE);
			}

			//
			// Декодируем имя модуля
			//
			const struct tnt_module* default_module = NULL;
			{
				const char* module_name = NULL;
				if (gopt_arg (opt, 'M', &module_name))
					default_module = module (module_name);
			}

			//
			// Здесь можно не грузить конфигурацию, так как подсистема
			// модулей работает и без неё
			//
			return read_log (cat_filename, sid, default_module);
		}
		//
		// Иначе считаем, что задан scn
		//
		else
		{
			//
			// Пытаемся преобразовать параметр в номер состояния
			//
			u64 lsn = strtoull (cat_filename, NULL, 10);
			if (lsn == 0)
			{
				say_error ("invalid scn:'%s'", cat_filename);
				exit (EX_USAGE);
			}

			//
			// Переход в рабочий каталог делаем до инициализации каталогов
			// журналов, чтобы их можно было задавать относительно рабочего
			//
			if (cfg.work_dir && (chdir (cfg.work_dir) == -1))
				say_syserror ("can't chdir to '%s'", cfg.work_dir);

			//
			// Инициализируем каталоги журнала
			//
			g_snap_dir = xdir_snap_new (cfg.snap_dir);
			g_wlog_dir = xdir_wlog_new (cfg.wal_dir);

			//
			// Запускаем вывод записей журнала
			//
			int r = read_log_to_lsn (lsn, sid);

			xdir_free (g_wlog_dir);
			xdir_free (g_snap_dir);
			return r;
		}

		panic("no --cat action defined");
	}
#endif

#if OCT_RECOVERY
	if (gopt (opt, 'i'))
		g_rcvr_force_storage_initialization = true;
#endif

	/* If config filename given in command line it will override the default */
	gopt_arg(opt, 'c', &cfg_filename);

	if (argc != 1) {
		fprintf(stderr, "Can't parse command line: try --help or -h for help.\n");
		exit(EX_USAGE);
	}

	if (cfg_filename[0] != '/') {
		cfg_filename_fullpath = xmalloc(PATH_MAX);
		assert (cfg_filename_fullpath);
		if (getcwd (cfg_filename_fullpath, PATH_MAX - strlen (cfg_filename) - 1) == NULL) {
			say_syserror ("getcwd");
			exit (EX_OSERR);
		}

		if ((strlen (cfg_filename_fullpath) + 1 + strlen (cfg_filename)) > (PATH_MAX - 1))
			panic ("%s: full path too long %s/%s", __func__, cfg_filename_fullpath, cfg_filename);
		strcat (cfg_filename_fullpath, "/");
		strcat (cfg_filename_fullpath, cfg_filename);
	}

	if ((fill_default_octopus_cfg (&cfg) != 0) || (load_cfg (&cfg, 0) != 0))
	{
		say_error("check_config FAILED%s", cfg_err);
		return 1;
	}
	else
	{
		if (gopt (opt, 'k'))
			return 0;
	}

	fill_seed();

	if (gopt(opt, 'e'))
		dup_to_stderr = gopt(opt, 'e') + INFO - 1;

	const char *filename;
	int i = 0;
	say_level_source("ALL", cfg.log_level - default_level);
	while ((filename = gopt_arg_i(opt, 'v', i++))) {
		if (strlen(filename) == 1) {
			say_level_source("ALL", atoi(filename));
			continue;
		}
		if (strchr(filename, '=') != NULL) {
			char *dup = strdup(filename);
			char *eq = strchr(dup, '=');
			*eq++ = 0;
			say_level_source(dup, atoi(eq));
			free(dup);
			continue;
		}
		say_level_source(filename, 1);
	}

	if (gopt_arg (opt, 'g', &cfg_paramname))
	{
		char* key   = NULL;
		char* value = NULL;

		octopus_cfg_iterator_t *i = octopus_cfg_iterator_init ();
		while ((key = octopus_cfg_iterator_next (i, &cfg, &value)) != NULL)
		{
			if (strcmp (key, cfg_paramname) == 0)
			{
				printf ("%s\n", value ? value : "");
				free (value);
				return 0;
			}

			free (value);
		}

		return EXIT_FAILURE;
	}

	if (cfg.work_dir && (chdir (cfg.work_dir) < 0))
		say_syserror ("%s: can't chdir to '%s'", __func__, cfg.work_dir);

	if (cfg.username)
	{
		if ((getuid () == 0) || (geteuid () == 0))
		{
			struct passwd *pw;
			errno = 0;
			if ((pw = getpwnam (cfg.username)) == 0)
			{
				if (errno == 0)
					errno = ENOENT;
				say_syserror ("%s: getpwnam(\"%s\")", __func__, cfg.username);
				exit (EX_NOUSER);
			}

			if ((setgid (pw->pw_gid) < 0) || (setuid (pw->pw_uid) < 0) || seteuid (pw->pw_uid))
			{
				say_syserror ("%s: setgit/setuid", __func__);
				exit (EX_OSERR);
			}
		}
		else
		{
			say_error ("%s: can't switch to %s: I'm not root", __func__, cfg.username);
		}
	}

	if (cfg.coredump > 0)
	{
#if HAVE_PRCTL
		if (prctl (PR_SET_DUMPABLE, 1, 0, 0, 0) < 0)
		{
			say_syserror ("%s: prctl", __func__);
			exit (EX_OSERR);
		}
#endif
	}

	if (gopt (opt, 'D'))
	{
		if (daemonize (1, 0) < 0)
			panic ("%s: unable to daemonize", __func__);
		master_pid = getpid ();
	}

	//
	// Регистрируем функцию быстрого закрытия дескрипторов самой первой,
	// но после всех веток обработки аргументов с завершением программы,
	// чтобы лишний раз не сообщать о принудительнои закрытии дескрипторов
	// в лог но при этом чтобы она отработала самой последней после всех
	// остальных atexit функций
	//
	atexit (closeallfds);

	//
	// Создание PID-файла в зависимости от режима запуска
	//
	if (getenv ("OCTOPUS_NO_PID"))
	{
		say_warn ("WARNING: PID file disabled by OCTOPUS_NO_PID var");
		cfg.pid_file = NULL;
	}
	if (cfg.pid_file)
	{
		create_pid ();
		atexit (remove_pid);
	}

	say_logger_init (cfg.logger_nonblock);
	booting = false;

	if (cfg_err_offt)
		say_warn ("%s: config warnings: %s", __func__, cfg_err);

#if CFG_snap_dir && CFG_wal_dir
	g_snap_dir = xdir_snap_new (cfg.snap_dir);
	g_wlog_dir = xdir_wlog_new (cfg.wal_dir);
#endif

	say_info ("octopus version: %s", octopus_version());
	say_info ("%s", OCT_BUILD_INFO);
	struct utsname utsn;
	if (uname (&utsn) == 0)
		say_info ("running on %s %s %s %s",
			 utsn.nodename, utsn.sysname,
			 utsn.release, utsn.machine);
	else
		say_syserror ("uname");

	signal_init ();
#if OCT_CHILDREN
	keepalive_pipe_init ();
#endif

	//
	// Устанавливаем шаг обработки событий. Делаем это до всех форков чтобы
	// данный параметр наследовали все порождённые процессы
	//
	if (cfg.io_collect_interval >= BACKEND_MINTIME)
		ev_set_io_collect_interval (cfg.io_collect_interval);

	//
	// Процесс spawner должен быть максимально облегчённой версией процесса
	// octopus, поэтому запускаем его как можно раньше сразу после базовой
	// инициализации
	//
#if OCT_SPAWNER
	spawner_init ();
#endif

	//
	// Запуск подсистемы управления событиями строго после запуска
	// spawner, так как в нём выполняется собственная инициализация
	// управления событиями
	//
	octopus_ev_init ();
	octopus_ev_backgroud_tasks ();

	//
	// Запуск подсистемы управления нитями строго после модуля spawner,
	// так как он инициализирует её самостоятельно
	//
	fiber_init (NULL);

	//
	// Если задано то защищаем память от свопа
	//
	if (cfg.mlock && apply_mlockall ())
		return EXIT_FAILURE;

	//
	// feeder как отдельный процесс, работающий только на отдачу журнала
	// запускаем до инициализации подсистемы управления памятью, так как
	// он её инициализирует самостоятельно так как ему нужно, чтобы не
	// хватать лишнее
	//
#if CFG_wal_feeder_standalone
	if (cfg.wal_feeder_standalone)
	{
		if (!module ("feeder"))
			panic ("%s: can't run standalone feeder without 'feeder' module",
				   __func__);
		module_init (module ("feeder"));
		module_restart (module ("feeder"));
		goto run_loop;
	}
#endif

	//
	// Для сброса снапшотов нужна собранная поддержка RECOVERY
	//
#if OCT_RECOVERY
	//
	// Устанавливаем запуск сброса снапшота по сигналу после запуска spawner
	// и feeder в режиме standalone, так как они снапшоты не сбрасывают
	//
	ev_signal ev_sigusr1 = { .coro = 0 };
	ev_signal_init (&ev_sigusr1, (void*)save_snapshot, SIGUSR1);
	ev_signal_start (&ev_sigusr1);
#endif

	//
	// Устанавливаем перезагрузку конфигурации по сигналу после запуска
	// spawner и feeder в режиме standalone, так как они конфигурацию
	// не перезагружают
	//
	ev_signal ev_sigusr2 = { .coro = 0 };
	ev_signal_init (&ev_sigusr2, (void*)reload_config, SIGUSR2);
	ev_signal_start (&ev_sigusr2);

	//
	// Проверяем корректность задания slab_alloc_slab_power
	//
	if ((1ULL << cfg.slab_alloc_slab_power) < 256ULL*1024ULL)
		panic ("%s: slab_alloc_slab_power too small", __func__);
	else if ((1ULL << cfg.slab_alloc_slab_power) > 32ULL*1024ULL*1024ULL)
		panic ("%s: slab_alloc_slab_power too big", __func__);

	//
	// Инициализацию подсистемы управления памятью делаем в последнюю
	// очередь, чтобы остальные варианты запуска не захватывали не
	// нужную им память. Они сами должны позаботиться о правильной
	// инициализации salloc
	//
	u64 fixed_arena = cfg.slab_alloc_arena * (1 << 30);
	if ((size_t)fixed_arena != fixed_arena)
		panic ("%s: slab_alloc_arena overflow", __func__);
	salloc_init (fixed_arena, cfg.slab_alloc_minimal, cfg.slab_alloc_factor, cfg.slab_arena_hugepage != 0);
	stat_register_callback ("mem", salloc_report, NULL);
	stat_register_callback ("mem", palloc_report, NULL);
	stat_register_callback ("mem", malloc_report, NULL);

	//
	// Инициализация всей подсистемы модулей
	//
	@try
	{
		foreach_module (m)
			module_init (m);
	}
	@catch (IProtoError* e)
	{
		if ([e code] == ERR_CODE_MEMORY_ISSUE)
		{
			say_error ("%s: can't allocate memory. Is slab_arena too small?", __func__);
			exit (EX_OSFILE);
		}

		@throw;
	}

#if CFG_snap_dir && CFG_wal_dir && CFG_wal_feeder_standalone && OCT_RECOVERY
run_loop:
#endif
	//
	// Устанавливаем разрешённые для работы процессоры
	//
	if (cfg.sched_affinity && (*cfg.sched_affinity != '\0'))
	{
		long nproc = sysconf (_SC_NPROCESSORS_ONLN);

		cpu_set_t mask;
		CPU_ZERO (&mask);
		for (int i = 0; (cfg.sched_affinity[i] != '\0') && (i < nproc); ++i)
		{
			if (cfg.sched_affinity[i] != '0')
				CPU_SET (i, &mask);
		}

		if (sched_setaffinity (0, sizeof (mask), &mask) == -1)
			say_error ("%s: can't set sched affinity with %s", __func__, cfg.sched_affinity);
		say_info ("%s: current sched cpu = %d", __func__, sched_getcpu ());
	}

	//
	// Устанавливаем приоритет процесса
	//
	if (cfg.proc_priority)
	{
		id_t pid = getpid ();
		int  res = setpriority (PRIO_PROCESS, pid, cfg.proc_priority);
		if ((res == -1) && (errno != 0))
		{
			say_error ("%s: failed to set priority (%d), reason: '%s'", __func__,
						cfg.proc_priority, strerror (errno));
		}
		else
		{
			say_info ("set main process priority to %d", cfg.proc_priority);
		}
	}

	say_info ("%s: entering event loop", __func__);
	ev_run (0);
	ev_loop_destroy ();
	say_info ("%s: exiting loop", __func__);

	return EXIT_SUCCESS;
}

int
main(int argc, char **argv)
{
	@try {
		return octopus(argc, argv);
	}
	@catch (Error *e) {
		panic_exc(e);
	}
	@catch (id e) {
		panic("unknown exception %s", [[e class] name]);
	}
}

register_source ()
