/**
 * @file
 * @brief Всевозможные вспомогательные типы и функции, которые нужны очень
 *        широко
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <config.h>

#include <ctype.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <malloc.h>

#include <objc.h>
#include <fiber.h>
#include <say.h>

#include <cfg/defs.h>
#include <cfg/octopus.h>
#include <log_io_recovery.h>

#include <util.h>

#ifdef HAVE_LIBELF
# include <libelf.h>
# include <gelf.h>
#endif

#ifndef _GNU_SOURCE
#define _GNU_SOURCE 1
#endif
#include <dlfcn.h>

extern ev_io keepalive_ev;
extern int keepalive_pipe[2];

const char*
indent (u8 _ind, u8 _fmt _unused_)
{
	assert (_ind < 8);

	//
	// Поскольку глубина отступа у нас величина вполне себе небольшая
	// и ограниченная, то не мудрим и просто выдаём соответствующую
	// константную строку
	//
	// Считаем, что по правилам формирования отступов у нас сейчас всё
	// одинаково для всех форматов (два пробела на один отступ)
	//
	switch (_ind)
	{
		case 7:
			return "              ";

		case 6:
			return "            ";

		case 5:
			return "          ";

		case 4:
			return "        ";

		case 3:
			return "      ";

		case 2:
			return "    ";

		case 1:
			return "  ";
	}

	return "";
}

void
close_all_xcpt(int fdc, ...)
{
	int keep[fdc];
	va_list ap;
	struct rlimit nofile;

	va_start(ap, fdc);
	for (int j = 0; j < fdc; j++) {
		keep[j] = va_arg(ap, int);
	}
	va_end(ap);

	if (getrlimit(RLIMIT_NOFILE, &nofile) != 0)
		nofile.rlim_cur = 10000;

	for (rlim_t i = 3; i < nofile.rlim_cur; i++) {
		bool found = false;
		for (int j = 0; j < fdc; j++) {
			if ((rlim_t)keep[j] == i) {
				found = true;
				break;
			}
		}
		if (!found)
			close(i);
	}
}

void
maximize_core_rlimit()
{
	say_info("Maximizing RLIMIT_CORE");

	struct rlimit c = { 0, 0 };
	if (getrlimit(RLIMIT_CORE, &c) < 0) {
		say_syserror("getrlimit");
		return;
	}
	c.rlim_cur = c.rlim_max;
	if (setrlimit(RLIMIT_CORE, &c) < 0)
		say_syserror("setrlimit");
}

int
coredump(int dump_interval)
{
	static time_t last_coredump = 0;
	time_t now = time(NULL);

	if (now - last_coredump < dump_interval) {
		say_error("can't coredump: ratelimit exceeded (wait %i sec)",
			  (int)(dump_interval - (now - last_coredump)));
		errno = EAGAIN;
		return -1;
	}

	last_coredump = now;

	pid_t pid = oct_fork();
	if (pid < 0) {
		say_syserror("can't create coredump child");
		return -1;
	}

	if (pid == 0) {
		say_info("making core");
		close_all_xcpt(0);
#ifdef COVERAGE
		__gcov_flush();
#endif
		maximize_core_rlimit();
		abort();
	} else {
		return 0;
	}
}

pid_t master_pid;
pid_t
oct_fork()
{
	pid_t pid = fork();
	if (pid == 0) {
		sigset_t set;
		sigfillset(&set);
		sigprocmask(SIG_UNBLOCK, &set, NULL);
		signal(SIGPIPE, SIG_DFL);
		signal(SIGCHLD, SIG_DFL);
		/* Ignore SIGINT coming from a TTY
		   our parent will send SIGTERM to us when he catches SIGINT */
		signal(SIGINT, SIG_IGN);
		ev_loop_fork();
#ifdef OCT_CHILDREN
		if (keepalive_pipe[0] > 0) {
			close(keepalive_pipe[0]);
			keepalive_pipe[0] = -1;
		}
#endif
	}
	return pid;
}

#ifdef OCT_CHILDREN
void
keepalive(void)
{
	char c = '!';
	assert(keepalive_pipe[0] == -1);
	if (write(keepalive_pipe[1], &c, 1) != 1)
		panic("parent is dead");
}

void
keepalive_read()
{
	char buf[16];
	ssize_t r;
next:
	r = read(keepalive_pipe[0], buf, sizeof(buf));
	if (r > 0) {
		for (int i = 0; i < r; i++)
			assert(buf[i] == '!');
		if (r == sizeof(buf))
			goto next;
		return;
	}
	if (r <= 0 && ((errno == EINTR) || (errno == EAGAIN) || (errno == EWOULDBLOCK)))
		return;

	panic("read from keepalive_pipe failed");
}
#endif

volatile int gdb_wait_lock = 1;
void
wait_gdb(void)
{
	while(gdb_wait_lock);
}

#if defined(__ia64__) && defined(__hpux__)
typedef unsigned _Unwind_Ptr __attribute__((__mode__(__word__)));
#else
typedef unsigned _Unwind_Ptr __attribute__((__mode__(__pointer__)));
#endif
typedef enum
{
  _URC_NO_REASON = 0,
  _URC_FOREIGN_EXCEPTION_CAUGHT = 1,
  _URC_FATAL_PHASE2_ERROR = 2,
  _URC_FATAL_PHASE1_ERROR = 3,
  _URC_NORMAL_STOP = 4,
  _URC_END_OF_STACK = 5,
  _URC_HANDLER_FOUND = 6,
  _URC_INSTALL_CONTEXT = 7,
  _URC_CONTINUE_UNWIND = 8
} _Unwind_Reason_Code;
struct _Unwind_Context;
typedef _Unwind_Reason_Code (*_Unwind_Trace_Fn) (struct _Unwind_Context *, void *);
extern _Unwind_Reason_Code _Unwind_Backtrace (_Unwind_Trace_Fn, void *);
extern _Unwind_Ptr _Unwind_GetIP (struct _Unwind_Context *);
extern void * _Unwind_FindEnclosingFunction (void *pc);

static char g_backtrace_buf[4096 * 4];
struct print_state
{
	char *p;
	size_t len;
};

static _Unwind_Reason_Code
print_frame (struct _Unwind_Context* _ctx, void* _arg)
{
	struct print_state* s = _arg;

	void* pc = (void*)_Unwind_GetIP (_ctx);
	void* fn = _Unwind_FindEnclosingFunction (pc);

	if (!pc || !fn)
		return _URC_NO_REASON;

	size_t r = snprintf (s->p, s->len, "        - { fn: %p, pc: %p", fn, pc);
	if (r >= s->len)
		r = s->len;
	s->p += r;
	s->len -= r;

#ifdef HAVE_LIBELF
	struct symbol* sym = addr2symbol (fn);
	if (sym)
	{
		r = snprintf (s->p, s->len, ", sym: '%s+%zu'", sym->name, pc - fn);
		if (r >= s->len)
			r = s->len;
		s->p += r;
		s->len -= r;

	}
#endif
	r = snprintf (s->p, s->len, " }\r\n");
	if (r >= s->len)
		r = s->len;

	s->p += r;
	s->len -= r;
	return _URC_NO_REASON;
}

const char*
tnt_backtrace (void)
{
	struct print_state s = { g_backtrace_buf, sizeof (g_backtrace_buf) };
	_Unwind_Backtrace (print_frame, &s);
	*(s.p) = 0;

	return g_backtrace_buf;
}

void __attribute__ ((noreturn))
assert_fail(const char *assertion, const char *file, unsigned line, const char *function)
{
	_say(FATAL, file, line, "%s: assertion %s failed.\n%s", function, assertion, tnt_backtrace());
	if (getpid() == master_pid) /* try to close all accept()ing sockets */
		close_all_xcpt(0);
	abort();
}

#ifdef HAVE_LIBELF
static struct symbol *symbols;
static size_t symbol_count;

static int
compare_symbol(const void *_a, const void *_b)
{
	const struct symbol *a = _a;
	const struct symbol *b = _b;

	if (a->addr < b->addr)
		return -1;
	if (a->addr > b->addr)
		return 1;
	return 0;
}

void
load_symbols (const char* _name)
{
	elf_version (EV_CURRENT);

	int fd = -1;
	if ((fd = open (_name, O_RDONLY)) < 0)
	{
		say_syserror ("load_symbols, open: %s", _name);
		return;
	}

	Elf* elf = NULL;
	if ((elf = elf_begin (fd, ELF_C_READ, NULL)) == NULL)
	{
		say_error ("elf_begin: %s", elf_errmsg (-1));
		goto cleanup;
	}

	GElf_Ehdr ehdr;
	if (gelf_getehdr (elf, &ehdr) == NULL)
	{
		say_error ("gelf_getehdr: %s", elf_errmsg (-1));
		goto cleanup;
	}

	Elf_Scn* scn = NULL;
	while ((scn = elf_nextscn (elf, scn)) != NULL)
	{
		GElf_Shdr shdr;
		gelf_getshdr (scn, &shdr);
		if (shdr.sh_type != SHT_SYMTAB)
			continue;

		Elf_Data* data = NULL;
		while ((data = elf_getdata (scn, data)) != NULL)
		{
			int count = shdr.sh_size/shdr.sh_entsize;
			for (int i = 0; i < count; ++i)
			{
				GElf_Sym sym;
				gelf_getsym (data, i, &sym);
				if ((GELF_ST_TYPE (sym.st_info) != STT_FUNC) || (sym.st_value == 0))
					continue;

				++symbol_count;
			}
		}
	}

	symbols = xmalloc (symbol_count*sizeof (struct symbol));

	//
	// Для PIE-сборки (ET_DYN) st_value в .symtab — смещение от базы
	// загрузки образа, а для non-PIE (ET_EXEC) — абсолютный адрес.
	// Адреса в backtrace (_Unwind_GetIP) абсолютные, поэтому базу
	// прибавляем только для ET_DYN. У non-PIE dladdr тоже возвращает
	// ненулевую dli_fbase (например 0x400000) — прибавлять её нельзя,
	// иначе адреса сместятся и символ не найдётся.
	//
	uintptr_t base = 0;
	if (ehdr.e_type == ET_DYN)
	{
		Dl_info info;
		if (dladdr ((void*)load_symbols, &info))
			base = (uintptr_t)info.dli_fbase;
	}

	scn = NULL;
	while ((scn = elf_nextscn (elf, scn)) != NULL)
	{
		GElf_Shdr shdr;
		gelf_getshdr (scn, &shdr);
		if (shdr.sh_type != SHT_SYMTAB)
			continue;

		int j = 0;
		Elf_Data* data = NULL;
		while ((data = elf_getdata (scn, data)) != NULL)
		{
			int count = shdr.sh_size/shdr.sh_entsize;
			for (int i = 0; i < count; ++i)
			{
				GElf_Sym sym;
				gelf_getsym (data, i, &sym);
				if ((GELF_ST_TYPE (sym.st_info) != STT_FUNC) || sym.st_value == 0)
					continue;

				char* name = elf_strptr (elf, shdr.sh_link, sym.st_name);
				symbols[j].name = strdup (name);
				symbols[j].addr = (void*)(base + (uintptr_t)sym.st_value);
				symbols[j].end = (void*)(base + (uintptr_t)sym.st_value + sym.st_size);
				++j;
			}
		}
	}

	qsort (symbols, symbol_count, sizeof (struct symbol), compare_symbol);
	if (symbol_count == 0)
		say_warn ("%s: no symbols were loaded", __func__);

cleanup:
	if (elf)
		elf_end (elf);
	if (fd < 0)
		close (fd);
}

static int
compare_symbol2(const void* _key, const void* _memb)
{
	const struct symbol* key = _key;
	const struct symbol* memb = _memb;

	if (key->addr < memb->addr)
		return -1;
	if (key->addr >= memb->end) /* [addr, end[ */
		return 1;
	return 0;
}

struct symbol*
addr2symbol (void* _addr)
{
	struct symbol key = {.addr = _addr};
	return bsearch (&key, symbols, symbol_count, sizeof(key), compare_symbol2);
}

#endif

void *
xmalloc(size_t size)
{
	void *ptr = malloc(size);
	if (ptr == NULL)
		panic("Out of memory");
	return ptr;
}

void *
xcalloc(size_t nmemb, size_t size)
{
	void *ptr = calloc(nmemb, size);
	if (ptr == NULL)
		panic("Out of memory");
	return ptr;
}

void *
xrealloc(void *ptr, size_t size)
{
	if (size == 0 && ptr == NULL)
		return NULL;
	ptr = realloc(ptr, size);
	if (size > 0 && ptr == NULL)
		panic("Out of memory");
	return ptr;
}

char*
xstrdup (const char* _s)
{
	if (!_s)
		return NULL;

	char* c = strdup (_s);
	if (!c)
		panic ("Out of memory");

	return c;
}

static void
cat (char* _dst, size_t _n, const char* _prefix, const char* _src, const char* _suffix)
{
	if (!_src || (strlen (_src) == 0) || ((_n - strlen (_dst)) < (strlen (_src) + strlen (_prefix) + strlen (_suffix))))
		return;

	strcat (_dst, _prefix);
	strcat (_dst, _src);
	strcat (_dst, _suffix);
}

void
title (const char* _fmt, ...)
{
	char buf[1024] = {0};

	//
	// Добавляем заголовок, заданный в конфигурации
	//
#if CFG_custom_proc_title
	if (cfg.custom_proc_title)
		cat (buf, sizeof (buf), "[", cfg.custom_proc_title, "] ");
#endif

	//
	// Добавляем имя хоста, причём для всех процессов, запускаемых в
	// рамках данной конфигурации octopus чтобы можно было группировать
	// их по имени хоста
	//
#if CFG_hostname
	if (cfg.hostname)
		cat (buf, sizeof (buf), "name:", cfg.hostname, " ");
#endif

	//
	// Добавляем тип процесса (не для дочерних процессов)
	//
	if (master_pid == getpid ())
		cat (buf, sizeof (buf), "as:", rcvr_mode_a (rcvr_mode ()), " ");

	//
	// Для главного процесса выводим имя хоста и список дополнительно
	// собранных модулей
	//
	int modules_count = 0;
	if (master_pid == getpid ())
	{
		cat (buf, sizeof (buf), "", "mods:", "");
		foreach_module (m)
		{
			if (m->name && m->version)
			{
				if (modules_count > 0)
					cat (buf, sizeof(buf), "", ",", "");
				cat (buf, sizeof (buf), "", m->name, "");

				++modules_count;
			}
		}
	}

	//
	// Если таких модулей нет, то выводим название текущей нити
	// или unknown
	//
	if (modules_count == 0)
	{
		if (fiber->name)
			cat (buf, sizeof (buf), "", fiber->name, "");
		else
			cat (buf, sizeof (buf), "", "unknown", "");
	}

	//
	// Если задана строка формата, то добавляем заданную строку
	//
	if (_fmt)
	{
		char tmp[64] = {0};

		va_list ap;
		va_start (ap, _fmt);
		vsnprintf (tmp, sizeof (tmp), _fmt, ap);
		va_end(ap);

		if (tmp[0] != '\0')
			cat (buf, sizeof(buf), ":", tmp, "");
	}

	//
	// Для главного процесса добавляем параметры соединения с ним
	//
	if (master_pid == getpid ())
	{
#if CFG_primary_addr
		cat (buf, sizeof (buf), " pri:", cfg.primary_addr, "");
#endif
#if CFG_secondary_addr
		cat (buf, sizeof (buf), " sec:", cfg.secondary_addr, "");
#endif
#if CFG_tertiary_addr
		cat (buf, sizeof (buf), " ter:", cfg.tertiary_addr, "");
#endif
#if CFG_wal_feeder_bind_addr
		cat (buf, sizeof (buf), " feed:", cfg.wal_feeder_bind_addr, "");
#endif
#if CFG_admin_addr
		if (primary_pid_locked ())
			cat (buf, sizeof (buf), " adm:", cfg.admin_addr, "");
		else
			cat (buf, sizeof (buf), " adm:", cfg.admin_addr2, "");
#endif
	}

	set_proc_title ("%s", buf);
}

#ifdef THREADS
#if !_GNU_SOURCE && (_POSIX_C_SOURCE >= 200112L || _XOPEN_SOURCE >= 600)
const char* strerror_o(int eno)
{
	static __thread char buf[256];
	int e = strerror_r(eno, buf, sizeof(buf)-1);
	if (e != 0) {
		if (e == -1) {/* giveup on thread safety */
			e = errno;
		}
		if (e == EINVAL) {
			snprintf(buf, sizeof(buf)-1, "Wrong errno %d", eno);
		} else if (e == ERANGE) {
			snprintf(buf, sizeof(buf)-1, "errno = %d has huge message", eno);
		}
	}
	return buf;
}
#else
const char* strerror_o(int eno)
{
	static __thread char buf[256];
	return strerror_r(eno, buf, sizeof(buf)-1);
}
#endif
#endif

int
apply_mlockall ()
{
	int sres = mlockall (MCL_CURRENT | MCL_FUTURE);
	if ((sres == -1) && errno)
	{
		say_error ("failed to call mlockall, reason: '%s'", strerror (errno));
		if (errno == ENOMEM)
		{
			struct rlimit lim;
			if (getrlimit (RLIMIT_MEMLOCK, &lim) != 0)
			{
					say_error ("failed to get RLIMIT_MEMLOCK");
					return -1;
			}

			say_info ("user max locked memory: cur: %zu, max: %zu\n", lim.rlim_cur, lim.rlim_max);
		}

		return -1;
	}

	return 0;
}

int
apply_munlockall ()
{
	int sres = munlockall ();
	if ((sres == -1) && errno)
	{
		say_error ("failed to call munlockall, reason: '%s'", strerror (errno));
		return -1;
	}

	return 0;
}

bool
is_numeric (const char* _value, u32 _vlen)
{
	assert (_value);

	if (_vlen == 0)
		return false;

	for (u32 i = 0; i < _vlen; ++i)
	{
		if (!isdigit (_value[i]))
			return false;
	}

	return true;
}

//
// Для gcc >= 7.0.0 используем встроенные функции с контролем переполнения. Для
// более старых версий используем более простой способ проверки переполнения,
// который работает только для приращения и только для беззнаковых целых
//
#if defined(__GNUC__) && defined(__GNUC_PREREQ) && __GNUC_PREREQ(7,0)
/**
 * @brief Функция приращения числа @a _vinc на величину @a _v с контролем
 *        переполнения с использованием __builtin_add_overflow
 */
#define INC_TEMPLATE(_name, _type)                      \
    bool                                                \
    _name (_type* _vinc, _type _v)                      \
    {                                                   \
        assert (_vinc);                                 \
        _type value = *_vinc;                           \
        if (__builtin_add_overflow (value, _v, &value)) \
            return false;                               \
        *_vinc = value;                                 \
        return true;                                    \
    }
#else
/**
 * @brief Функция приращения числа @a _vinc на величину @a _v с контролем
 *        переполнения без использования __builtin_add_overflow
 */
#define INC_TEMPLATE(_name, _type)            \
    bool                                      \
    _name (_type* _vinc, _type _v)            \
    {                                         \
        assert (_vinc);                       \
        _type value = *_vinc + _v;            \
        if ((value < *_vinc) || (value < _v)) \
            return false;                     \
        *_vinc = value;                       \
        return true;                          \
    }
#endif

INC_TEMPLATE(inc_u16, u16)
INC_TEMPLATE(inc_u32, u32)
INC_TEMPLATE(inc_u64, u64)

/**
 * @brief Шаблон функции преобразования строки в беззнаковое число заданного
 *        типа с контролем переполнения
 */
#define NA2U_TEMPLATE(_name, _type)                              \
    bool                                                         \
    _name (const char* _start, const char* _end, _type* _out)    \
    {                                                            \
        assert (_start && _end && _out);                         \
        _type result = 0;                                        \
        while (_start < _end)                                    \
        {                                                        \
            _type value = result;                                \
            for (int i = 0; i < 9; ++i)                          \
            {                                                    \
                if (!inc_##_type (&value, result))               \
                    return false;                                \
            }                                                    \
            if (!inc_##_type (&value, (_type)(*_start++ - '0'))) \
                return false;                                    \
            result = value;                                      \
        }                                                        \
        *_out = result;                                          \
        return true;                                             \
    }

NA2U_TEMPLATE (na2u16, u16)
NA2U_TEMPLATE (na2u32, u32)
NA2U_TEMPLATE (na2u64, u64)

u32
bits_size (u32 _bsz)
{
	assert (_bsz > 0);

	return (_bsz/8) + (u32)(_bsz%8 > 0);
}

u8*
bits_setall (u8* _bits, u32 _bsz, bool _v)
{
	assert (_bits);
	assert (_bsz > 0);

	if (_v)
		memset (_bits, 0xFF, bits_size (_bsz));
	else
		memset (_bits, 0x00, bits_size (_bsz));

	return _bits;
}

u8*
bits_alloc (u32 _bsz, struct palloc_pool* _pool)
{
	assert (_bsz > 0);

	if (_pool)
		return p0alloc (_pool, bits_size (_bsz));
	else
		return xcalloc (bits_size (_bsz), sizeof (u8));
}

bool
bits_set (u8* _bits, u32 _bit, bool _v)
{
	assert (_bits);

	u32 i = (_bit/8);
	u8  m = (1 << (_bit%8));

	bool b = !!(_bits[i] & m);
	if (_v)
		_bits[i] |= m;
	else
		_bits[i] &= ~m;

	return b;
}

bool
bits_is (const u8* _bits, u32 _bit)
{
	assert (_bits);

	u32 i = (_bit/8);
	u8  m = (1 << (_bit%8));

	return !!(_bits[i] & m);
}

#define MULT1 0x6956abd6ed268a3bULL
#define MULT2 0xacd5ad43274593b1ULL

u64
hash_name (const char* _str, int _len)
{
	assert (_str && (_len > 0));

	u64 a = 0;
	u64 b = 0;

	if (_len > 0)
	{
		if (_len < 4)
		{
			const u8* bs = (const u8*)_str;
			u64 v = bs[0]|(bs[_len/2] << 8)|(bs[_len - 1] << 24);
			a = v;
			b = v;
		}
		else if (_len <= 8)
		{
			u64 v1 = *(u32*)_str;
			u64 v2 = *(u32*)(_str + _len - 4);
			a = (v1 << 32)|v2;
			b = (v2 << 32)|v1;
		}
		else
		{
			u64 v;
			while (_len > 8)
			{
				v = *(u64*)_str;

				a ^= v;
				a = (a << 32)|(a >> 32);
				a *= MULT1;

				b = (b << 32)|(b >> 32);
				b ^= v;
				b *= MULT2;

				_str += 8;
				_len -= 8;
			}

			v = *(u64*)(_str + _len - 8);

			a ^= v;
			a = (a << 32)|(a >> 32);

			b = (b << 32)|(b >> 32);
			b ^= v;
		}
	}

	a ^= (a >> 33)|((u64)_len << 32);
	a *= MULT1;
	a ^= a >> 32;
	a *= MULT1;

	b ^= b >> 33;
	b *= MULT2;
	b ^= b >> 32;
	b *= MULT2;

	return a^b^(a >> 32)^(b >> 33);
}

double
drand (double _top)
{
	assert (_top > BACKEND_MINTIME);

	//
	// Инициализации генератора случайных чисел, выполняемаяе при старте
	// программы для всех шардов при первом вызове данной функции
	//
	static unsigned long seed = 0;
	if (seed == 0)
		srand48 ((seed = getpid ()^time (NULL)));

	//
	// Генерируем случайное число
	//
	return _top*drand48 ();
}

/**
 * @brief Шаблон алгоритма преобразования хэш-значения заданного типа
 *        в индекс шарда
 */
#define SUMBUR_TEMPLATE(_name, _type, _maxv)             \
	u16                                                  \
	_name (_type _hsh, u16 _N)                           \
	{                                                    \
		_type part = _maxv/((_type)_N);                  \
		if ((_maxv - _hsh) < part)                       \
			return 0;                                    \
		u16 n = 1;                                       \
		u16 i = 2;                                       \
		while (i <= _N)                                  \
		{                                                \
			_type c = _maxv/(((_type)i)*((_type)i - 1)); \
			if (c <= _hsh)                               \
			{                                            \
				_hsh -= c;                               \
			}                                            \
			else                                         \
			{                                            \
				_hsh += c*(i - n - 1);                   \
				n = i;                                   \
				if ((_maxv/((_type)n) - _hsh) < part)    \
					break;                               \
			}                                            \
			++i;                                         \
		}                                                \
		return n - 1;                                    \
	}

SUMBUR_TEMPLATE (sumbur32, u32, UINT32_MAX)
SUMBUR_TEMPLATE (sumbur64, u64, UINT64_MAX)

//
// Набор шестнадцатеричных символов
//
static const char* g_hex = "0123456789ABCDEF";

const char*
buf2hex (int _len, const u8* _data, char* _out)
{
	//
	// Выходной буфер по умолчанию
	//
	static char buf[128] = {0};

	//
	// Буфер для записи данных в шестнадцатеричном виде
	//
	char* out = _out ? _out : buf;

	//
	// Текущая позиция записи
	//
	char* p = out;

	//
	// Пока не конец данных и не конец буфера
	//
	for (const u8* e = _data; e < (_data + _len) && (p < (out + sizeof (buf) - 5)); ++e)
	{
		u8 c = *e;

		*p++ = '\\';
		*p++ = 'x';
		*p++ = g_hex[c >> 4];
		*p++ = g_hex[c&0x0F];
	}

	//
	// Если достигнут конец буфера, то по возможности пишем "..."
	//
	if (p >= (out + sizeof (buf) - 4))
	{
		if (p < (out + sizeof (buf) - 3))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 2))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 1))
			*p++ = '.';
	}

	*p = '\0';

	return out;
}

const char*
buf2prn (int _len, const u8* _data, char* _out)
{
	//
	// Выходной буфер по умолчанию
	//
	static char buf[128] = {0};

	//
	// Буфер для записи строкового представления данных
	//
	char* out = _out ? _out : buf;

	//
	// Текущая позиция записи
	//
	char* p = out;

	//
	// Пока не конец данных и не конец буфера
	//
	for (const u8* e = _data; e < (_data + _len) && (p < (out + sizeof (buf) - 5)); ++e)
	{
		u8 c = *e;

		if (c == '\\')
		{
			*p++ = '\\';
			*p++ = '\\';
		}
		else if (isprint (c) && isascii (c))
		{
			*p++ = c;
		}
		else
		{
			*p++ = '\\';
			*p++ = 'x';
			*p++ = g_hex[c >> 4];
			*p++ = g_hex[c&0x0F];
		}
	}

	//
	// Если достигнут конец буфера, то по возможности пишем "..."
	//
	if (p >= (out + sizeof (buf) - 4))
	{
		if (p < (out + sizeof (buf) - 3))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 2))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 1))
			*p++ = '.';
	}

	*p = '\0';

	return out;
}

ev_tstamp
leader_timeout ()
{
	return cfg.nop_hb_treshold + 1.5*cfg.nop_hb_delay;
}

size_t
malloc_usage (double* _used, double* _arena_used)
{
#if HAVE_MALLINFO2
	struct mallinfo2 m = mallinfo2 ();
#else
	struct mallinfo m = mallinfo ();
#endif

	//
	// Ключевые метрики
	// ┌──────────┬───────────────────────┬───────────────────────────────────────┐
	// │ Метрика  │    Что показывает     │         Как интерпретировать          │
	// ├──────────┼───────────────────────┼───────────────────────────────────────┤
	// │ arena    │ Вся память от ОС      │ Базовый показатель общего потребления │
	// ├──────────┼───────────────────────┼───────────────────────────────────────┤
	// │ uordblks │ Реально используется  │ Главный показатель использования      │
	// ├──────────┼───────────────────────┼───────────────────────────────────────┤
	// │ fordblks │ Свободно внутри arena │ Фрагментация = fordblks/arena         │
	// ├──────────┼───────────────────────┼───────────────────────────────────────┤
	// │ hblkhd   │ mmap-память           │ Большие выделения (>128KB)            │
	// └──────────┴───────────────────────┴───────────────────────────────────────┘
	//
	size_t size = (size_t)m.arena + (size_t)m.hblkhd;
	if (_used && (size > 0))
		*_used = 100.0*(double)((size_t)m.uordblks + (size_t)m.hblkhd)/size;
	if (_arena_used && (m.arena > 0))
		*_arena_used = 100.0*(double)(m.arena - m.fordblks)/m.arena;
	return size;
}

register_source ()
