/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Yuriy Vostrikov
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
#ifndef UTIL_H
#define UTIL_H

#include <config.h>

#include <stdbool.h>
#include <assert.h>

#ifndef HAVE_ALLOCA
#error Working alloca() required
#endif

#ifdef HAVE_ALLOCA_H
# include <alloca.h>
#elif defined __GNUC__
# undef alloca
# define alloca __builtin_alloca
#elif defined _AIX
# define alloca __alloca
#elif defined _MSC_VER
# include <malloc.h>
# define alloca _alloca
#else
# include <stddef.h>
void *alloca (size_t);
#endif

#include <unistd.h>
#include <stddef.h>

#include <palloc.h>

void *xcalloc(size_t nmemb, size_t size);
void *xmalloc(size_t size);
void *xrealloc(void *ptr, size_t size);
char* xstrdup(const char* _s);

#ifndef MAX
# define MAX(_a, _b) ({ __typeof__(_a) a_ = (_a), b_ = (_b); a_ >= b_ ? a_ : b_; })
# define MIN(_a, _b) ({ __typeof__(_a) a_ = (_a), b_ = (_b); a_ <= b_ ? a_ : b_; })
# define CMP(_a, _b) ({ __typeof__(_a) a_ = (_a), b_ = (_b); a_ < b_ ? -1 : (a_ == b_ ? 0 : 1); })
#endif

/* Macros to define enum and corresponding strings. */
#ifndef ENUM_INITIALIZER
#  define ENUM_DEF(s, v, d...) s = v,
#  define ENUM_INITIALIZER(define) { define(ENUM_DEF) }
#endif
#ifndef ENUM_STR_INITIALIZER
#  define ENUM_STR_DEF(s, v, d...) [s] = #s,
#  define ENUM_STR_INITIALIZER(define) { define(ENUM_STR_DEF) }
#endif
#ifndef ENUM_DESCR_INITIALIZER
#  define ENUM_DESCR_DEF(s, v, d...) [s] = d,
#  define ENUM_DESCR_INITIALIZER(define) { define(ENUM_DESCR_DEF) }
#endif

/* Macros for printf functions */
#include <inttypes.h>
#if SIZEOF_OFF_T == 8
#  define PRIofft PRIi64
#else
#  define PRIofft PRIi32
#endif

/* Lua wants to allocate in lower 2GB, so our allocation
   should prefer addreses above */
#if SIZEOF_VOID_P == 8
#define MMAP_HINT_ADDR	((void*)((uintptr_t)0x100000000ULL))
#else
#define	MMAP_HINT_ADDR	NULL
#endif

#if HAVE__ATTRIBUTE_COLD
#  define oct_cold __attribute__((cold))
#else
#  define oct_cold
#endif

#define _unused_ __attribute__((__unused__))

#if HAVE__BUILTIN_EXPECT
#  define likely(x)    __builtin_expect((x),1)
#  define unlikely(x)  __builtin_expect((x),0)
#else
#  define likely(x)    (x)
#  define unlikely(x)  (x)
#endif

#define field_sizeof(compound_type, field) sizeof(((compound_type *)NULL)->field)

#ifndef offsetof
/**
 * @brief Смещение заданного поля в структуре
 */
#define offsetof(_type, _member) ((size_t)&((_type*)0)->_member)
#endif

#ifndef __offsetof
#define __offsetof offsetof
#endif

#define nelem(x) ((int)(sizeof((x))/sizeof((x)[0])))

#ifndef container_of
/**
 * @brief Получить указатель на структуру по указателю на её поле
 *
 * @param[in] _p указатель на член структуры
 * @param[in] _type тип структуры, на член которой указывает @a _p
 * @param[in] _member имя члена структуры, на который указывает @a _p
 *
 * @return указатель на структуру, членом которой является @a _p
 */
#define container_of(_p, _type, _member) ({               \
	const __typeof__(((_type*)0)->_member)* __mptr = (_p); \
	(_type*)((char*)__mptr - offsetof (_type, _member));})
#endif

#ifndef TYPEALIGN
#define TYPEALIGN(ALIGNVAL,LEN)  \
        (((uintptr_t) (LEN) + ((ALIGNVAL) - 1)) & ~((uintptr_t) ((ALIGNVAL) - 1)))

#define SHORTALIGN(LEN)                 TYPEALIGN(sizeof(int16_t), (LEN))
#define INTALIGN(LEN)                   TYPEALIGN(sizeof(int32_t), (LEN))
#define MAXALIGN(LEN)                   TYPEALIGN(sizeof(int64_t), (LEN))
#define PTRALIGN(LEN)                   TYPEALIGN(sizeof(void*), (LEN))
#define CACHEALIGN(LEN)			TYPEALIGN(32, (LEN))
#endif

typedef uint8_t u8;
typedef uint16_t u16;
typedef uint32_t u32;
typedef uint64_t u64;
typedef int8_t i8;
typedef int16_t i16;
typedef int32_t i32;
typedef int64_t i64;

#ifndef HAVE_STRDUPA
# define strdupa(s)							\
({									\
	    const char *__orig = (s);					\
	    size_t __len = strlen(__orig) + 1;				\
	    char *__new = (char *)alloca(__len);			\
	    (char *)memcpy(__new, __orig, __len);			\
})
#endif

/**
 * @name Форматы вывода информации в текстовом виде
 */
/** @{*/
/**
 * @brief Вывод в формате YAML
 */
#define IFMT_YAML (0)

/**
 * @brief Вывод в формате STAT
 *
 * В начале каждой строки идёт ключевое слово STAT, за которым следует вывод
 * данных, а в конце --- END.
 */
#define IFMT_STAT (1)

/**
 * @brief Разделение строк при передаче клиенту по протоколу telnet
 */
#define CRLF "\r\n"

/**
 * @brief Строка, соответствующая заданному отступу в соответствии с форматом
 */
const char* indent (u8 _ind, u8 _fmt);

#ifdef GCC
# define FORMAT_PRINTF gnu_printf
#else
# define FORMAT_PRINTF printf
#endif

void close_all_xcpt(int fdc, ...);
void maximize_core_rlimit();
int coredump(int dump_interval);

void __gcov_flush();

#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif


extern pid_t master_pid;
pid_t oct_fork();
#ifdef OCT_CHILDREN
void keepalive(void);
void keepalive_read(void);
#endif

extern volatile int gdb_wait_lock;
void wait_gdb(void);

const char *tnt_backtrace(void);

#ifdef HAVE_LIBELF
struct symbol {
	void *addr;
	const char *name;
	void *end;
};
struct symbol *addr2symbol(void *addr);
void load_symbols(const char *name);
#endif

#define atoh(str, len) ({				\
	char *dst = alloca(len * 3 + 1);		\
	for (int i = 0; i < len; i++)			\
		sprintf(dst + i * 3, "%02x ",		\
			*((char *)str + i));		\
	dst[len * 3] = 0;				\
	dst;						\
})

/**
 * @brief Назначить название процесса, видимое через ps
 */
void title (const char* _fmt, ...);

#ifdef THREADS
const char* strerror_o(int eno);
#else
#define strerror_o(eno) strerror(eno)
#endif

int apply_mlockall();
int apply_munlockall();

/**
 * @brief Проверка, является ли заданная строка беззнаковым целым числом
 */
bool is_numeric (const char* _value, u32 _vlen);

/**
 * @name Добавление к аккумулятору заданного типа нового значения с проверкой
 *       на переполнение
 */
/** @{*/
bool inc_u16 (u16* _vinc, u16 _v);
bool inc_u32 (u32* _vinc, u32 _v);
bool inc_u64 (u64* _vinc, u64 _v);
/** @}*/

/**
 * @name Преобразование строки в десятичном формате в беззнаковое целое
 *       заданного типа с проверкой на переполнение
 */
/** @{*/
bool na2u16 (const char* _start, const char* _end, u16* _out);
bool na2u32 (const char* _start, const char* _end, u32* _out);
bool na2u64 (const char* _start, const char* _end, u64* _out);
/** @}*/

/**
 * @name Операции с битовыми массивами
 */
/** @{*/
/**
 * @brief Размер массива битов заданного размера в байтах
 */
u32 bits_size (u32 _bsz);

/**
 * @brief Установить все биты массива в заданное значение
 */
u8* bits_setall (u8* _bits, u32 _bsz, bool _v);

/**
 * @brief Распределить массив с заданным числом битов
 *
 * Распределяется массив, достаточный для хранения заданного числа бит с
 * начальной установкой всех бит в 0. Если пул памяти равен NULL, то
 * массив распределяется с помощью xcalloc.
 */
u8* bits_alloc (u32 _bsz, struct palloc_pool* _pool);

/**
 * @brief Установить заданный бит в массиве
 *
 * Возвращает предыдущее значение бита.
 */
bool bits_set (u8* _bits, u32 _bit, bool _v);

/**
 * @brief Проверить установку заданного бита в массиве
 */
bool bits_is (const u8* _bits, u32 _bit);
/** @}*/

/**
 * @brief Расчёт 64-х битного хэш-значения для заданной строки
 */
u64 hash_name (const char* _str, int _len);

/**
 * @brief Сгенерировать случайное число, равномерно распределённое в заданном
 *        диапазоне [0, _top]
 */
double drand (double _top);

/**
 * @name Вычисление индекса шарда в дапазоне [0, _N[ для заданного
 *       хэш-значения
 *
 * Задача алгоритма в таком распределении значений по шардам, чтобы
 * при любом увеличении числа шардов данные из распределения по
 * предыдущему числу шардов всегда переносились только в новые шарды,
 * но никогда не переносились между исходными шардами. При этом
 * распределение всегда должно оставаться достаточно равномерным.
 * При уменьшении количества шардов происходит обратный процесс ---
 * данные из удаляемых шардов переносятся в остающиеся, но никогда
 * между остающимися. Единственным условием является добавление/удаление
 * в конец/из конца списка шардов.
 */
/** @{*/
u16 sumbur32 (u32 _hsh, u16 _N);
u16 sumbur64 (u64 _hsh, u16 _N);
/** @}*/

/**
 * @brief Печать области памяти в виде шестнадцатеричного дампа с ограничением
 *        на размер
 *
 * Если @a _out == NULL, то возвращается указатель на внутренний статический
 * буфер, иначе используется внешний буфер, который должен быть не менее
 * чем 128 (127+1) байт.
 */
const char* buf2hex (int _len, const u8* _data, char* _out);

/**
 * @brief Представить заданный буфер в виде читабельной строки с ограничением
 *        на размер (в отличии от buf2hex читабельные ASCII символы выводятся
 *        как есть)
 *
 * Если @a _out == NULL, то возвращается указатель на внутренний статический
 * буфер, иначе используется внешний буфер, который должен быть не менее
 * чем 128 (127+1) байт.
 */
const char* buf2prn (int _len, const u8* _data, char* _out);

#endif
