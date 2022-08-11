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

#ifndef OCTOPUS_H
#define OCTOPUS_H

#include <util.h>
#include <tbuf.h>
#include <stdbool.h>

#include <cfg/octopus.h>

struct tnt_object {
	uint8_t type: 4;
	uint8_t flags: 4;
	uint8_t data[0];
} __attribute__((packed));

struct gc_oct_object {
	int32_t refs;
	struct tnt_object obj;
};

/**
 * @brief Состояния инициализации модуля
 */
enum
{
	TNT_MODULE_WAITING = 0,
	TNT_MODULE_INPROGRESS = 1,
	TNT_MODULE_INITED = 2,
};

/**
 * @brief Флаги модуля
 */
enum
{
	/**
	 * @brief Модуль может работать только в режиме совместимости с версией 11
	 */
	TNT_MODULE_FLAG_V11ONLY = (1 << 0)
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
	struct tnt_module* next;

	/**
	 * @brief Внутреннее поле - текущее состояние инициализации модуля
	 */
	int _state;

	/**
	 * @brief Наименование модуля
	 */
	const char* name;

	/**
	 * @brief Версия модуля
	 */
	const char *version;

	/**
	 * @brief Должен быть инициализирован до модуля с заданным именем
	 */
	const char** init_before;

	/**
	 * @brief Зависит от инициализации модуля с заданным именем
	 */
	const char** depend_on;

	/**
	 * @brief Дополнительные флаги модуля
	 */
	u8 flags;

	/**
	 * @brief Функция инициализации модуля
	 */
	void (*init)(void);

	/**
	 * @brief Функция проверки конфигурации модуля
	 */
	i32  (*check_config) (struct octopus_cfg *conf);

	/**
	 * @brief Функция перезагрузки конфигурации модуля
	 */
	void (*reload_config) (struct octopus_cfg* _old, struct octopus_cfg* _new);

	/**
	 * @brief Функция вывода в текстовом виде заданного файла снапшота или журнала
	 */
	int (*cat) (const char* _filename);

	/**
	 * @brief FIXME:???
	 */
	int (*cat_scn) (i64 _scn);

	/**
	 * @brif Функция вывода запрошенной информации по модулю
	 */
	void (*info) (struct tbuf* _out, const char* _what);

	/**
	 * @brief FIXME:???
	 */
	void (*exec) (char* _s, int _len, struct tbuf* _out);

	/**
	 * @brief Функция создания объекта управления состоянием для заданного шарда
	 */
	id<Executor> (*create) (id<Shard> _shard);
};
extern struct tnt_module *modules_head, *current_module;
struct tnt_module *module(const char *);
void module_init(struct tnt_module *);
void register_module_(struct tnt_module *);
#define register_module(name)				\
	__attribute__((constructor)) static void	\
	register_module##name(void) {			\
		register_module_(&name);		\
	}
#define foreach_module(m) for (struct tnt_module *m = modules_head; m != NULL; m = m->next)

extern struct octopus_cfg cfg;
extern struct tbuf *cfg_out;
extern const char *cfg_filename;
extern char *cfg_filename_fullpath;
extern bool init_storage, booting;
extern char *binary_filename;

extern char *cfg_err;
extern int cfg_err_len;
int reload_cfg(void);

void octopus_ev_init(void);
const char *octopus_version(void);
void octopus_info(struct tbuf *out);
unsigned tnt_uptime(void);

char **init_set_proc_title(int argc, char **argv);
void set_proc_title(const char *format, ...);

struct tnt_object *object_alloc(u8 type, int gc, size_t size);
void object_ref(struct tnt_object *obj, int count);
void object_incr_ref(struct tnt_object *obj);
void object_incr_ref_autorelease(struct tnt_object *obj);
void object_decr_ref(struct tnt_object *obj);
void object_lock(struct tnt_object *obj);
void object_yield(struct tnt_object *obj);
void object_unlock(struct tnt_object *obj);

enum tnt_object_flags {
	LOCKED = 0x1,
	GHOST = 0x2,
	YIELD = 0x4
};

#ifndef OBJECT_FUN_INLINE
# if __GNUC__ && !__GNUC_STDC_INLINE__
#  define OBJECT_FUN_INLINE extern inline
# else
#  define OBJECT_FUN_INLINE inline
# endif
#endif
OBJECT_FUN_INLINE bool object_ghost(const struct tnt_object *obj)
{
	return obj->flags & GHOST;
}
OBJECT_FUN_INLINE int object_type(const struct tnt_object *obj)
{
	return obj->type;
}

void zero_io_collect_interval();
void unzero_io_collect_interval();

/* global seed for randoms and hashes */
extern u64 seed[2];

#endif
