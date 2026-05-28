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
#ifndef __OCTOPUS_H
#define __OCTOPUS_H

#include <util.h>
#include <vbuf.h>
#include <stdbool.h>

#include <cfg/octopus.h>

#ifdef OCT_OBJECT
enum tnt_object_flags {
	LOCKED = 0x1,
	GHOST = 0x2,
	YIELD = 0x4
};

struct tnt_object {
	uint8_t type: 4;
	uint8_t flags: 4;
	uint8_t data[0];
} __attribute__((packed));

struct gc_oct_object {
	int32_t refs;
	struct tnt_object obj;
};

struct tnt_object* object_alloc (u8 type, int gc, size_t size);
void object_free (struct tnt_object* _o);

void object_ref (struct tnt_object *_o, int count);
void object_incr_ref (struct tnt_object *_o);
void object_incr_ref_autorelease (struct tnt_object *_o);
void object_decr_ref (struct tnt_object *_o);

void object_ref_lua (struct tnt_object *_o, int _count);
void object_incr_ref_lua (struct tnt_object *_o);
void object_decr_ref_lua (struct tnt_object *_o);

/**
 * @brief Установить флаг блокировки для объекта
 *
 * В случае, если объект уже захвачен, то будет выброшено исключение.
 */
void object_lock (struct tnt_object* _o);

/**
 * @brief Подождать разблокировки заданного объекта
 *
 * Если для объекта не была установлена блокировка, то программа остановится
 * по assert. Ответственность за корректность управления памятью объекта
 * несёт вызывающая функция. Например если объект типа gc_oct_object, то
 * перед вызовом object_yield вызывающая сторона должна удерживать ссылку
 * на объект (object_ref/object_incr_ref), иначе другой fiber может освободить
 * объект во время ожидания.
 */
void* object_yield (struct tnt_object* _o);

/**
 * @brief Разблокировать заданный объект
 *
 * Если для объекта не была установлена блокировка, то программа остановится
 * по assert. Если разблокировки объекта ожидают другие fiber, то они будут
 * асинхронно уведомлены о разблокировке и будут снова конкурировать за
 * захват объекта.
 */
void object_unlock (struct tnt_object* _o);

#ifndef OBJECT_FUN_INLINE
# if __GNUC__ && !__GNUC_STDC_INLINE__
#  define OBJECT_FUN_INLINE extern inline
# else
#  define OBJECT_FUN_INLINE inline
# endif
#endif
OBJECT_FUN_INLINE bool object_ghost (const struct tnt_object* _o)
{
	assert (_o);

	return _o->flags & GHOST;
}
OBJECT_FUN_INLINE int object_type (const struct tnt_object* _o)
{
	assert (_o);

	return _o->type;
}

#endif

/**
 * @brief Состояния инициализации модуля
 */
enum
{
	TNT_MODULE_WAITING = 0,
	TNT_MODULE_INPROGRESS = 1,
	TNT_MODULE_INITED = 2,
};

@protocol Executor;
@protocol Shard;

/**
 * @brief Описание модуля расширения
 */
struct tnt_module
{
	/**
	 * @brief Внутреннее поле - следующее описание модуля в списке
	 */
	struct tnt_module* __next;

	/**
	 * @brief Внутреннее поле - текущее состояние инициализации модуля
	 */
	int __state;

	/**
	 * @brief Внутреннее поле - счётчик перезапусков
	 */
	u32 __restarted;

	/**
	 * @brief Наименование модуля
	 */
	const char* name;

	/**
	 * @brief Версия модуля
	 */
	const char* version;

	/**
	 * @brief Список имён модулей, перед которыми должен быть инициализирован
	 *        данный модуль
	 *
	 * Это зависимости наоборот. То есть настройка по действию аналогичная
	 * @a depend, только зависимость указывается в списках того модуля,
	 * после инициализации которого должны быть инициализированы указанные.
	 * Данная зависимость не жёсткая, и если модуль, до которого должен быть
	 * инициализирован данный, отсутствует, то программа продолжает работать.
	 */
	const char** before;

	/**
	 * @brief Список имён модулей, которые должны быть инициализированы
	 *        перед данным модулем
	 *
	 * Это настраиваемый вид зависимости. Если модуль, указанный здесь с '?'
	 * в начале имени, был скомпилирован, тогда он будет инициализирован до
	 * данного, а если нет, тогда просто будет выведено предупреждение, но
	 * работа программы продолжится.
	 *
	 * Если в начале имени модуля здесь отсутствует '?', то зависимость
	 * жёсткая и данный модуль должен быть обязательно скомпилирован и
	 * инициализирован до данного.
	 */
	const char** depend;

	/**
	 * @brief Функция начальной инициализации модуля
	 *
	 * Не рекомендуется выполнять долгие задачи в рамках данной функции. Если
	 * нужно выполнить какую-то долгую операцию то для этого следует запустить
	 * отдельную нить (fiber), которая в первую очередь вернёт управление с
	 * помощью fiber_idle для того, чтобы инициализация была продолжена, а
	 * уже после входа программы в цикл обработки событий выполнит необходимую
	 * работу.
	 */
	void (*init) (void);

	/**
	 * @brief Функция перезапуска модуля при переходе в другой режим работы
	 *        инстанса
	 *
	 * Этапы смены режима работы инстанса:
	 *     1. startup
	 *     2. standby/beholder
	 *     3. standby/local
	 *     4. standby/remote
	 *     5. primary (normal)
	 *
	 * В режиме standby/remote для инстанса может несколько раз меняться мастер,
	 * с которого грузятся данные.
	 */
	void (*restart) (void);

	/**
	 * @brief Функция проверки конфигурации модуля
	 */
	i32 (*check_config) (struct octopus_cfg *conf);

	/**
	 * @brief Функция перезагрузки конфигурации модуля
	 */
	void (*reload_config) (struct octopus_cfg* _old, struct octopus_cfg* _new);

	/**
	 * @brief Функция вывода строки журнала в заданный буфер
	 *
	 * Используется в команде --cat для расшифровки данных журнала, сгенерированных
	 * модулем.
	 */
	void* (*print_row) (struct vbuf* _out, u16 _tag, struct vbuf* _data);

	/**
	 * @brief Функция создания объекта управления состоянием для заданного шарда
	 */
	id<Executor> (*create) (id<Shard> _shard);
};

extern struct tnt_module* g_modules_head;

/**
 * @brief Найти модуль с заданным именем
 */
struct tnt_module* module (const char* _name);

/**
 * @brief Начальная инициализация модуля
 */
void module_init (struct tnt_module* _m);

/**
 * @brief Начать очередной цикл перезапуска модулей
 *
 * В отличии от инициализации модулей их перезапуск может делаться много раз.
 * Порядок выполнения перезапуска:
 * @code
 * module_restart_next ();
 * foreach_module (m)
 *     module_restart (m);
 * @endcode
 */
void module_restart_next ();

/**
 * @brief Перезапуск модуля
 *
 * Перезапуск модулей делается по тому же принципу, что и инициализация с
 * учётом тех же зависимостей.
 */
void module_restart (struct tnt_module* _m);

/**
 * @brief Регистрация модуля
 */
void __register_module (struct tnt_module*);

#define register_module(name)      \
	__attribute__((constructor))   \
	static void                    \
	register_module##name (void)   \
	{                              \
		__register_module (&name); \
	}

#define foreach_module(m) for (struct tnt_module* m = g_modules_head; m != NULL; m = m->__next)

extern struct octopus_cfg cfg;
extern struct tbuf *cfg_out;
extern const char *cfg_filename;
extern char *cfg_filename_fullpath;
extern bool init_storage, booting;
extern char *binary_filename;

extern char *cfg_err;
extern int cfg_err_len;
int reload_cfg ();

void octopus_ev_init(void);
const char* octopus_version ();
unsigned tnt_uptime ();

char **init_set_proc_title(int argc, char **argv);
void set_proc_title(const char *format, ...);

/**
 * @brief Проверить, захвачена ли блокировка на PID-файл основного процесса
 *
 * Используется в процессе бихолдере.
 */
bool primary_pid_locked (void);

/**
 * @brief Проверить наличие процесса бихолдера
 *
 * Используется в основном процессе. Возвращает PID процесса бихолдера или 0,
 * если процесс не запущен.
 */
pid_t beholder_is_run (void);

/**
 * @brief Ждать возможности перейти в режим [primary] процесса
 */
bool wait4primary_pid (void);

/* global seed for randoms and hashes */
extern u64 seed[2];

#endif
