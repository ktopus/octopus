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

#if CFG_lua_path
#import <src-lua/octopus_lua.h>
#endif

#include <third_party/gopt/gopt.h>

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

#include <log_io.h>
#include <log_io_recovery.h>

u64 seed[2];
struct tnt_module* g_modules_head;
struct tnt_module* g_current_module;

#define DEFAULT_CFG_FILENAME "octopus.cfg"
const char *cfg_filename = DEFAULT_CFG_FILENAME;
char *cfg_filename_fullpath = NULL;
char *binary_filename;
bool init_storage, booting = true;
static void *opt = NULL;

char cfg_err_buf[1024], *cfg_err;
int cfg_err_len, cfg_err_offt;
struct octopus_cfg cfg;

static ev_timer coredump_timer = { .coro = 0 };
#if OCT_CHILDREN
int keepalive_pipe[2] = {-1, -1};
static ev_io keepalive_ev = { .coro = 0 };
#endif
extern int daemonize(int nochdir, int noclose);
void out_warning(int v, char *format, ...);

static __thread int io_collect_zeroers = 1;
void
zero_io_collect_interval()
{
	if (++io_collect_zeroers == 1)
		ev_set_io_collect_interval(0.0);
}

void
unzero_io_collect_interval()
{
	assert (fiber == sched);

	if (--io_collect_zeroers == 0)
		ev_set_io_collect_interval(cfg.io_collect_interval);
}

u64 seed[2] = {0, 0};

static void
fill_seed() {
#define ROTL(h,k) (((h) << (k)) | ((h) >> (64-(k))))
	if (cfg.seed == NULL) {
		int fd = open("/dev/urandom", O_RDONLY);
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

	if (check_cfg_octopus_cfg (_conf) != 0)
		return -1;

	if ((n_accepted == 0) || (n_skipped != 0))
		return -1;

	foreach_module (m)
	{
		if (m->check_config && (m->check_config (_conf) < 0))
			return -1;
	}

	return 0;
}

// We need to revert all changes in case of any failure inside core_reload_config
static int
core_reload_config(struct octopus_cfg *old_cfg, struct octopus_cfg *new_cfg)
{

        if (old_cfg->mlock == 0 && new_cfg->mlock == 1) {
                if (apply_mlockall()) {
                        return -1;
                }
        }
        else if (old_cfg->mlock == 1 && new_cfg->mlock == 0) {

                if (apply_munlockall()) {
                        return -1;
                }
        }

        return 0;
}

int
reload_cfg(void)
{
	struct octopus_cfg new_cfg1, new_cfg2, old_cfg;
	int ret;

	memset(&new_cfg1, 0, sizeof(new_cfg1));
	memset(&new_cfg2, 0, sizeof(new_cfg2));

        say_info("reload config");

	// Load with checking readonly params
	if (dup_octopus_cfg(&new_cfg1, &cfg) != 0) {
		destroy_octopus_cfg(&new_cfg1);
		return -1;
	}
	ret = load_cfg(&new_cfg1, 1);
	if (ret == -1) {
		destroy_octopus_cfg(&new_cfg1);
		return -1;
	}
	// Load without checking readonly params
	if (fill_default_octopus_cfg(&new_cfg2) != 0) {
		destroy_octopus_cfg(&new_cfg2);
		return -1;
	}
	ret = load_cfg(&new_cfg2, 0);
	if (ret == -1) {
		destroy_octopus_cfg(&new_cfg1);
		return -1;
	}
	// Compare only readonly params
	char *diff = cmp_octopus_cfg(&new_cfg1, &new_cfg2, 1);
	if (diff != NULL) {
		destroy_octopus_cfg(&new_cfg1);
		destroy_octopus_cfg(&new_cfg2);
		out_warning(0, "Could not accept read only '%s' option", diff);
		return -1;
	}
	destroy_octopus_cfg(&new_cfg1);
	old_cfg = cfg;
	cfg = new_cfg2;

	if (core_reload_config(&old_cfg, &new_cfg2) ) {
		cfg = old_cfg;
		destroy_octopus_cfg(&new_cfg2);
		return -1;
	}

	foreach_module (m)
	{
		if (m->reload_config != NULL)
			m->reload_config(&old_cfg, &new_cfg2);
	}
	destroy_octopus_cfg(&old_cfg);

	if (cfg_err_offt)
		say_warn("config warnings: %s", cfg_err);

	say_info("reload config: OK");
	return 0;
}

struct tnt_module*
module (const char* _name)
{
	if (_name == NULL)
		_name = PRIMARY_MOD;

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

	int i;
	if (_mod->_state == TNT_MODULE_INITED)
		return;

	if (_mod->_state == TNT_MODULE_INPROGRESS) {
		say_error("Circular module dependency detected on module %s", _mod->name);
	}

	_mod->_state = TNT_MODULE_INPROGRESS;

	if (_mod->name) {
		foreach_module (m) {
			if (!m->init_before)
				continue;
			for (i = 0; m->init_before[i]; i++) {
				if (strcmp(m->init_before[i], _mod->name) == 0) {
					module_init(m);
				}
			}
		}
	}

	if (_mod->depend_on) {
		for (i = 0; _mod->depend_on[i]; i++) {
			struct tnt_module *dep = NULL;
			/* if dependency is "?module_name"
			 * then "module_name" is not critical dependency */
			if (_mod->depend_on[i][0] == '?') {
				dep = module(_mod->depend_on[i] + 1);
				if (!dep) {
					say_warn("dependency module '%s' not registered",
						 _mod->depend_on[i]+1);
					continue;
				}
			} else {
				dep = module(_mod->depend_on[i]);
				if (!dep) {
					panic("dependency module '%s' not registered",
						  _mod->depend_on[i]);
				}
			}
			module_init(dep);
		}
	}

	if (_mod->init)
		_mod->init();

	_mod->_state = TNT_MODULE_INITED;
}

void
register_module_(struct tnt_module *m)
{
		m->next = g_modules_head;
		g_modules_head = m;
}

const char *
octopus_version(void)
{
	static char *version;
	if (version)
		return version;

	size_t len = 1; /* terminating \0 */
	len += strlen("bundle:") + strlen(octopus_bundle_string) + strlen(" ");
	len += strlen("core:") + strlen(octopus_version_string);

	foreach_module (m) {
		if (!m->name)
			continue;
		len += strlen(" ") + strlen(m->name) + strlen(":");
		len += strlen(m->version ? m->version : "UNK");
	}

	version = xmalloc(len);
	version[0] = 0;

	strcat(version, "bundle:");
	strcat(version, octopus_bundle_string);
	strcat(version, " ");
	strcat(version, "core:");
	strcat(version, octopus_version_string);
	foreach_module (m) {
		if (!m->name)
			continue;
		strcat(version, " ");
		strcat(version, m->name);
		strcat(version, ":");
		strcat(version, m->version ? m->version : "UNK");
	}

	return version;
}


unsigned
tnt_uptime(void)
{
	static double boot;
	if (unlikely(boot == 0))
		boot = ev_now();

	return (unsigned)(ev_now() - boot);
}

#if OCT_RECOVERY
static void
save_snapshot (void* _ev __attribute__((unused)), int _events __attribute__((unused)))
{
	//
	// Принудительно разрываем журнал. Делаем это путём запуска процедуры
	// в отдельной нити, так как данная нить отправляет запрос в другой
	// процесс и ждёт от него ответа
	//
	fiber_create ("save_snapshot/rcvr_wlog_cut", (void*)rcvr_wlog_cut);

	//
	// Запрашиваем сброс снапшота
	//
	if (!rcvr_snapshot_request ())
		say_warn ("%s: can't requrest snapshot, check shards state and request it again ...", __func__);
}
#endif

static void
sig_int(int sig __attribute__((unused)))
{
	say_info("SIGINT or SIGTERM recieved, terminating");

#ifdef COVERAGE
	__gcov_flush();
#endif
	if (master_pid == getpid()) {
		exit(EXIT_SUCCESS);
	} else
		_exit(EXIT_SUCCESS);
}

static void
signal_init(void)
{
	struct sigaction sa;
	memset(&sa, 0, sizeof(sa));
	sigemptyset(&sa.sa_mask);

	sa.sa_handler = SIG_IGN;
	if (sigaction(SIGPIPE, &sa, 0) == -1)
		goto error;

	sa.sa_handler = sig_int;
	if (sigaction(SIGINT, &sa, 0) == -1 ||
	    sigaction(SIGTERM, &sa, 0) == -1 ||
	    sigaction(SIGHUP, &sa, 0) == -1)
		goto error;

	sa.sa_handler = maximize_core_rlimit;
	if (sigaction(SIGUSR2, &sa, 0) == -1)
		goto error;

	return;
      error:
	say_syserror("sigaction");
	exit(EX_OSERR);
}

static int pid_file = -1;
static void
create_pid(void)
{
#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif
	pid_file = open(cfg.pid_file, O_CREAT | O_CLOEXEC | O_RDWR | O_SYNC, 0644);
	if (pid_file == -1)
		panic_syserror("could not create pid file");
	if (flock(pid_file, LOCK_EX|LOCK_NB))
		panic("the daemon is already running");
	struct stat st;
	if (fstat(pid_file, &st))
		panic_syserror("could not get fstat of pid_file");
	if (st.st_size > 0) {
		say_info("updating a stale pid file");
		if (ftruncate(pid_file, 0))
			panic_syserror("could not truncate pid file");
	}
	/*
	 We require at least 9 chars for that (c-string is null-terminated). Lets set
	 it to 16 bytes, it will be padded/aligned to this size anyway.
	 As of linux-5.15.94/include/linux/threads.h, line 31-32:
	 * A maximum of 4 million PIDs should be enough for a while.
	 * [NOTE: PID/TIDs are limited to 2^30 ~= 1 billion, see FUTEX_TID_MASK.]
	*/
	char buf[16] = { 0 };
	int n = snprintf(buf, sizeof(buf)-1, "%d\n", master_pid);
	errno = 0;
	if (write(pid_file, buf, n) != n) {
		panic_syserror("could not write to pid file");
	}
}

static void
remove_pid(void)
{
	if (getpid() == master_pid) {
		unlink(cfg.pid_file);
		close(pid_file);
	} else
		say_warn("%s: not a master", __func__);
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
ev_panic(const char *msg)
{
	/* panic is a macro */
	panic("%s", msg);
}

void
octopus_ev_init ()
{
	unsigned int backends = ev_embeddable_backends ()&ev_recommended_backends ();
	if (!backends)
		panic ("can't select any ev_loop backend");

	ev_set_syserr_cb (ev_panic);
	ev_default_loop (backends|EVFLAG_SIGNALFD);

	const char* evb = NULL;
	switch (ev_backend ())
	{
		case EVBACKEND_SELECT  : evb = "select"   ; break;
		case EVBACKEND_POLL    : evb = "poll"     ; break;
		case EVBACKEND_EPOLL   : evb = "epoll"    ; break;
		case EVBACKEND_KQUEUE  : evb = "kqueue"   ; break;
		case EVBACKEND_DEVPOLL : evb = "dev/poll" ; break;
		case EVBACKEND_PORT    : evb = "port"     ; break;
		case EVBACKEND_LINUXAIO: evb = "linux/aio"; break;
		case EVBACKEND_IOURING : evb = "io/uring" ; break;
		default:                 evb = "unknown"  ; break;
	}

	say_info ("ev_loop initialized using '%s' backend, libev version is %d.%d",
				evb, ev_version_major (), ev_version_minor ());
}

static void
octopus_ev_backgroud_tasks()
{
	if (cfg.coredump > 0) {
		ev_timer_init(&coredump_timer, maximize_core_rlimit,
			      cfg.coredump * 60, 0);
		ev_timer_start(&coredump_timer);
	}
#if OCT_CHILDREN
	ev_io_init(&keepalive_ev, _keepalive_read, keepalive_pipe[0], EV_READ);
	ev_io_start(&keepalive_ev);
#endif
}

static void
octopus_ev_invoke_pending()
{
	struct timeval a, b;
	gettimeofday(&a, NULL);
	ev_invoke_pending();
	gettimeofday(&b, NULL);
	double d = b.tv_sec + b.tv_usec * 1e-6 -
		   a.tv_sec - a.tv_usec * 1e-6;
	if (d > cfg.warn_loop_time)
		say_warn("too long loop %.3f sec", d);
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

#if CFG_snap_dir
	if (gopt_arg(opt, 'C', &cat_filename)) {
		salloc_init(0, 0, 0);
		fiber_init(NULL);
		set_proc_title("cat %s", cat_filename);
		gopt_arg(opt, 'c', &cfg_filename);
		fill_default_octopus_cfg(&cfg);

		bool config_loaded = false;
#ifdef CAT_NEED_CONFIG
		if (load_cfg(&cfg, 0) != 0)
			panic("can't load config: %s", cfg_err);
		config_loaded = true;
#endif
		//
		// Декодируем шард
		//
		u16 shard = SHARD_ID_UNDEFINED;
		{
			const char* ashard = NULL;
			if (gopt_arg (opt, 'S', &ashard))
			{
				shard = strtoul (ashard, NULL, 10);
				if (shard >= MAX_SHARDS)
				{
					say_error ("given shard number [%"PRIu16"] must be less than %i", shard, MAX_SHARDS);
					exit (-1);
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
			return read_log (cat_filename, shard, default_module);
		}
		//
		// Иначе считаем, что задан @a scn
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
			// Загружаем конфигурацию, нам нужны каталоги журнала
			//
			if (!config_loaded)
			{
				if (load_cfg (&cfg, 0) != 0)
					panic ("can't load config: %s", cfg_err);
			}

			//
			// Инициализируем каталоги журнала
			//
			g_snap_dir = xdir_snap_new (cfg.snap_dir);
			g_wlog_dir = xdir_wlog_new (cfg.wal_dir);

			if (cfg.work_dir && (chdir (cfg.work_dir) == -1))
				say_syserror ("can't chdir to `%s'", cfg.work_dir);

			//
			// Запускаем вывод записей журнала
			//
			return read_log_to_lsn (lsn, shard);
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
		if (getcwd(cfg_filename_fullpath, PATH_MAX - strlen(cfg_filename) - 1) == NULL) {
			say_syserror("getcwd");
			exit(EX_OSERR);
		}

		strcat(cfg_filename_fullpath, "/");
		strcat(cfg_filename_fullpath, cfg_filename);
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

		return 1;
	}

	if (cfg.work_dir != NULL && chdir(cfg.work_dir) == -1)
		say_syserror("can't chdir to `%s'", cfg.work_dir);

	if (cfg.username != NULL) {
		if (getuid() == 0 || geteuid() == 0) {
			struct passwd *pw;
			errno = 0;
			if ((pw = getpwnam(cfg.username)) == 0) {
				if (errno == 0)
					errno = ENOENT;
				say_syserror("getpwnam(\"%s\")", cfg.username);
				exit(EX_NOUSER);
			}
			if (setgid(pw->pw_gid) < 0 || setuid(pw->pw_uid) < 0 || seteuid(pw->pw_uid)) {
				say_syserror("setgit/setuid");
				exit(EX_OSERR);
			}
		} else {
			say_error("can't swith to %s: i'm not root", cfg.username);
		}
	}

	if (cfg.coredump > 0) {
#if HAVE_PRCTL
		if (prctl(PR_SET_DUMPABLE, 1, 0, 0, 0) < 0) {
			say_syserror("prctl");
			exit(EX_OSERR);
		}
#endif
	}

	if (gopt(opt, 'D')) {
		if (daemonize(1, 0) < 0)
			panic("unable to daemonize");
		master_pid = getpid();
	}

	if (getenv("OCTOPUS_NO_PID")) {
		say_warn("WARNING: PID file disabled by OCTOPUS_NO_PID var");
		cfg.pid_file = NULL;
	}

	if (cfg.pid_file != NULL) {
		create_pid();
		atexit(remove_pid);
	}

	say_logger_init(cfg.logger_nonblock);
	booting = false;

	if (cfg_err_offt)
		say_warn("config warnings: %s", cfg_err);

#if CFG_snap_dir
	g_snap_dir = xdir_snap_new (cfg.snap_dir);
	g_wlog_dir = xdir_wlog_new (cfg.wal_dir);
#endif

	io_collect_zeroers = 0;

	say_info("octopus version: %s", octopus_version());
	say_info("%s", OCT_BUILD_INFO);
	struct utsname utsn;
	if (uname(&utsn) == 0)
		say_info("running on %s %s %s %s",
			 utsn.nodename, utsn.sysname,
			 utsn.release, utsn.machine);
	else
		say_syserror("uname");

	signal_init();
#if OCT_CHILDREN
	keepalive_pipe_init();
#endif

#if OCT_SPAWNER
	module_init(module("spawner"));
#endif
	octopus_ev_init();
	octopus_ev_backgroud_tasks();
	fiber_init(NULL);

        if (cfg.mlock && apply_mlockall()) {
                return 1;
        }

#if CFG_lua_path
	/* run Lua pre_init before module init */
	luaO_require_or_panic("pre_init", false, NULL);
#endif

#if OCT_RECOVERY
	if (module ("feeder"))
	{
		/* this either gets overriden it feeder don't fork
		   or stays forever in the child */
		g_current_module = module ("feeder");
		module_init (g_current_module);
	}
#if CFG_wal_feeder_standalone
	if (cfg.wal_feeder_standalone)
	{
		goto run_loop;
	}
#endif
	ev_signal ev_sig = { .coro = 0 };
	ev_signal_init(&ev_sig, (void *)save_snapshot, SIGUSR1);
	ev_signal_start(&ev_sig);
#endif

	u64 fixed_arena = cfg.slab_alloc_arena * (1 << 30);
	if ((size_t)fixed_arena != fixed_arena)
		panic("slab_alloc_arena overflow");

	CFG_SLAB_SIZE = 1 << cfg.slab_alloc_slab_power;
	if (CFG_SLAB_SIZE < 256*1024) {
		panic("slab_alloc_slab_power too small");
	} else if (CFG_SLAB_SIZE > 32*1024*1024) {
		panic("slab_alloc_slab_power too big");
	}
	salloc_init(fixed_arena, cfg.slab_alloc_minimal, cfg.slab_alloc_factor);

	stat_init();
#ifdef CFG_graphite_addr
	graphite_init();
#endif
	stat_register_callback("slab", slab_stat_report_cb, NULL);

	@try
	{
		g_current_module = module (NULL); /* primary */
		module_init (g_current_module);
		foreach_module (m)
			module_init (m);
	}
	@catch (id e)
	{
		if ([e respondsTo:@selector(code)] && [e code] == ERR_CODE_MEMORY_ISSUE)
		{
			say_error ("Can't allocate memory. Is slab_arena too small?");
			exit (EX_OSFILE);
		}

		@throw;
	}

#if CFG_lua_path
	/* run Lua init _after_ module init */
	luaO_require_or_panic("init", false, NULL);
#endif
#if CFG_snap_dir && CFG_wal_feeder_standalone && OCT_RECOVERY
run_loop:
#endif
	prelease(fiber->pool);
	say_debug("entering event loop");
	if (cfg.io_collect_interval > 0)
		ev_set_io_collect_interval(cfg.io_collect_interval);

	if (cfg.sched_affinity != NULL)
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
			say_error ("can't set sched affinity with %s", cfg.sched_affinity);

		say_info ("current sched cpu = %d", sched_getcpu ());
	}

        if (cfg.proc_priority) {

                id_t pid  = getpid();
                int  res;

                res = setpriority(PRIO_PROCESS, pid, cfg.proc_priority);
                if (res == -1 && errno) {
                        say_error("failed to set priority (%d), reason: '%s'",
                                        cfg.proc_priority,
                                        strerror(errno));
                }
                else {
                        say_info("set main process priority to %d", cfg.proc_priority);
                }
        }

	ev_set_invoke_pending_cb(octopus_ev_invoke_pending);
	ev_run(0);
	ev_loop_destroy();
	say_debug("exiting loop");

	return 0;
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

register_source();
