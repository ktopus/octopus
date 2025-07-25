/**
 * @brief Реализация модуля динамической конфигурации
 *
 * @author Yuriy Sokolov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <errno.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <stdbool.h>
#include <string.h>

#include <util.h>
#include <say.h>

#include <onlineconf.h>
#include <cfg/defs.h>
#include <cfg/octopus.h>
#include <assoc.h>

#include <octopus_ev.h>
#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

static ev_timer g_onlineconf_timer;

static onlineconf_cb_f* g_onlineconf_callbacks = NULL;
static int g_onlineconf_callbacks_n = 0;

static const char* const nullname = "";

struct onlineconf
{
	char const* name;
	char const* path;
	uint32_t name_hash;
	enum ckv_kind kind;
	bool force_reload;
	struct ckv* ckv;
} *g_onlineconfs = NULL;

static int g_onlineconfs_n = 0;
static int g_onlineconf_default = 0;

static uint32_t
onlineconf_name_hash (const char *_name)
{
	assert (_name);

	uint32_t h = 5381;
	for (; *_name; ++_name)
		h = h*33 ^ *_name;
	return h;
}

static struct onlineconf*
onlineconf_by_name (const char* _name)
{
	assert (_name);

	uint32_t hash = onlineconf_name_hash (_name);
	for (int i = 0; i < g_onlineconfs_n; ++i)
	{
		if ((g_onlineconfs[i].name == _name) || ((g_onlineconfs[i].name_hash == hash) && (strcmp (g_onlineconfs[i].name, _name) == 0)))
			return &g_onlineconfs[i];
	}

	return NULL;
}

static int
onlineconf_get_generic (const char* _name, const char* _key, struct ckv_str* _result, struct ckv_str* _format)
{
	struct onlineconf* kv = onlineconf_by_name (_name ?: nullname);
	if (kv)
		return ckv_key_get (kv->ckv, _key, strlen (_key), _result, _format);

	bzero (_result, sizeof (*_result));
	return 0;
}

int
onlineconf_get (const char* _name, const char* _key, struct ckv_str* _result)
{
	return onlineconf_get_generic (_name, _key, _result, NULL);
}

int
onlineconf_get_json (const char* _name, const char* _key, struct ckv_str* _result)
{
	struct ckv_str fmt = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, _result, &fmt))
	{
		if (((fmt.len == 1) && (fmt.str[0] == 'j')) || ((fmt.len == 4) && (memcmp (fmt.str, "json", 4) == 0)))
			return 1;

		bzero (_result, sizeof (*_result));
	}

	return 0;
}

int
onlineconf_geti (const char* _name, const char* _key, int _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		int sum = 0;
		int neg = 1;

		const char* e = r.str + r.len;
		if (r.str == e)
			return _default;

		switch (*r.str)
		{
			case '-':
				neg = -1;
			case '+':
				r.str++;
			default:
				break;
		}

		if (r.str == e)
			return _default;

		for (; (r.str != e) && (*r.str >= '0') && (*r.str <= '9'); ++r.str)
			sum = sum*10 + (*r.str - '0');

		if (r.str == e)
			return sum*neg;
	}

	return _default;
}

int64_t
onlineconf_geti64 (const char* _name, const char* _key, int64_t _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		int64_t sum = 0;
		int64_t neg = 1;

		const char* e = r.str + r.len;
		if (r.str == e)
			return _default;

		switch (*r.str)
		{
			case '-':
				neg = -1;
			case '+':
				++r.str;
			default:
				break;
		}

		if (r.str == e)
			return _default;

		for (; (r.str != e) && (*r.str >= '0') && (*r.str <= '9'); ++r.str)
			sum = sum*10 + (*r.str - '0');

		if (r.str == e)
			return sum*neg;
	}

	return _default;
}

bool
onlineconf_get_bool (const char* _name, const char* _key)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		if (r.len == 0)
			return false;

		if ((r.len == 1) && (*r.str == '0'))
			return false;

		return true;
	}

	return false;
}

bool
onlineconf_is_loaded (const char* _name)
{
	return onlineconf_by_name (_name ?: nullname) != NULL;
}

void
onlineconf_register (onlineconf_cb_f _cb)
{
	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
	{
		if (g_onlineconf_callbacks[i] == _cb)
		{
			say_warn ("callback %p is allready registered", _cb);
			return;
		}
	}

	g_onlineconf_callbacks = xrealloc (g_onlineconf_callbacks, (g_onlineconf_callbacks_n + 1)*sizeof (_cb));
	g_onlineconf_callbacks[g_onlineconf_callbacks_n++] = _cb;
}

void
onlineconf_unregister (onlineconf_cb_f _cb)
{
	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
	{
		if (g_onlineconf_callbacks[i] == _cb)
		{
			if (i < (g_onlineconf_callbacks_n - 1))
				g_onlineconf_callbacks[i] = g_onlineconf_callbacks[g_onlineconf_callbacks_n - 1];
			--g_onlineconf_callbacks_n;
		}
	}
}

static void
ckv_errcb (void* _arg _unused_, const char* _path, const char* _call, int _num)
{
	if (strcmp (_call, "format") == 0)
		say_error ("onlineconf format %s:%d", _path, _num);
	else
		say_error ("onlineconf %s(%s): %s", _call, _path, strerror_o (_num));
}

static bool
stat_same (const struct stat* _oldstat, const struct stat* _newstat)
{
	return
		(_oldstat->st_dev   == _newstat->st_dev ) &&
		(_oldstat->st_ino   == _newstat->st_ino ) &&
		(_oldstat->st_mode  == _newstat->st_mode) &&
		(_oldstat->st_size  == _newstat->st_size) &&
		(_oldstat->st_ctime == _newstat->st_ctime);
}

/**
 * @brief Выполнить вызов зарегистрированных функций
 */
static void
onlineconf_callback_do (const char* _name)
{
	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
		g_onlineconf_callbacks[i] (_name);
}

/**
 * @brief Проверка и перезагрузка конфигураций при их изменении на диске c
 *        запуском зарегистрированных функций в отдельных нитях
 */
static void
onlineconf_watch (ev_timer* _w _unused_, int _event _unused_)
{
	struct onlineconf* kv = g_onlineconfs;
	assert (kv != NULL);

	for (int i = 0; i < g_onlineconfs_n; ++i, ++kv)
	{
		struct stat newstat, *oldstat;
		if (stat (kv->path, &newstat) == -1)
		{
			say_syserror ("stat(%s)", kv->path);
			continue;
		}

		if (!kv->force_reload && kv->ckv)
		{
			oldstat = ckv_fstat (kv->ckv);
			if (stat_same (oldstat, &newstat))
				continue;
		}

		say_debug ("reloading %s", kv->name);
		struct ckv* new = NULL;
		for (;;)
		{
			new = ckv_open (kv->path, kv->kind, 0, ckv_errcb, NULL);
			if (!new)
				break;

			if (stat (kv->path, &newstat) < 0)
			{
				say_syserror ("stat(%s)", kv->path);
				ckv_close (new);
				new = NULL;
				break;
			}

			oldstat = ckv_fstat (new);
			if (stat_same (oldstat, &newstat))
				break;

			ckv_close (new);
		}

		if (new)
		{
			if (kv->ckv)
				ckv_close (kv->ckv);
			kv->ckv          = new;
			kv->force_reload = false;

			onlineconf_callback_do (kv->name);
		}
	}
}

/**
 * @brief Тип конфигурационного файла
 */
static enum ckv_kind
ckv_kind_by_path (const char* _path)
{
	const char* dotp = rindex (_path, '.');
	if (dotp && (strcmp (dotp, ".cdb") == 0))
		return CKV_CDB_BYTEFORMAT;
	return CKV_TEXT_WITH_FORMAT;
}

/**
 * @brief Регистрация новой конфигурации
 */
static void
onlineconf_namespace_register (const char* _name, const char* _path)
{
	assert (_name);
	assert (_path);

	//
	// Проверяем наличие конфигурации с таким именем
	//
	if (onlineconf_by_name (_name))
	{
		say_error ("already registered onlineconf namespace '%s'", _name);
		return;
	}

	//
	// Создаём запись о регистрации и загружаем конфигурацию
	//
	struct onlineconf kv;
	kv.kind = ckv_kind_by_path (_path);
	kv.ckv  = ckv_open (_path, kv.kind, 0, ckv_errcb, NULL);
	if (!kv.ckv)
	{
		say_error ("can't load onlineconf namespace '%s' from path '%s'", _name, _path);
		return;
	}

	//
	// Копируем параметры в запись о регистрации
	//
	kv.name      = xstrdup (_name);
	kv.path      = xstrdup (_path);
	kv.name_hash = onlineconf_name_hash (kv.name);

	//
	// Регистрируем конфигурацию в общем списке
	//
	g_onlineconfs = xrealloc (g_onlineconfs, (g_onlineconfs_n + 1)*sizeof (*g_onlineconfs));
	g_onlineconfs[g_onlineconfs_n++] = kv;
	say_info ("successfully registered onlineconf namespace '%s' at path '%s'", _name, _path);

	//
	// Запускаем функции реагирования на изменение конфигурации
	//
	onlineconf_callback_do (kv.name);

	//
	// Запускаем таймер перезагрузки при изменениях файлов конфигураций
	//
	ev_timer_start (&g_onlineconf_timer);
}

/**
 * @brief Выгрузка заданной конфигурации из памяти
 */
static void
onlineconf_namespace_unregister (int _i)
{
	assert ((_i >= 0) && (_i < g_onlineconfs_n));

	//
	// Копируем имя на стек, так как после удаления конфигурации нам ещё
	// запускать функции с этим именем
	//
	int namelen = strlen (g_onlineconfs[_i].name);
	char* name = alloca (namelen + 1);
	memcpy (name, g_onlineconfs[_i].name, namelen);
	name[namelen] = '\0';

	//
	// Удаляем конфигурацию
	//
	free ((void*)g_onlineconfs[_i].name);
	free ((void*)g_onlineconfs[_i].path);
	ckv_close (g_onlineconfs[_i].ckv);
	if (_i < (g_onlineconfs_n - 1))
		g_onlineconfs[_i] = g_onlineconfs[g_onlineconfs_n - 1];
	--g_onlineconfs_n;
	say_info ("successfully unregistered onlineconf namespace '%s'", name);

	//
	// Запускаем реакции на удаление конфигурации
	//
	onlineconf_callback_do (name);

	//
	// Останавливаем таймер перезагрузки при изменениях файлов конфигураций
	//
	if (g_onlineconfs_n == 0)
		ev_timer_stop (&g_onlineconf_timer);
}

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

static int
check_name_path (const char* _name, const char* _path, struct mh_cstr_t* _names, int _res)
{
	if (!mh_cstr_put (_names, _name, NULL, NULL))
	{
		say_warn ("onlineconf name '%s' duplicates", _name);
		_res = -1;
	}

	struct stat pstat;
	if (stat (_path, &pstat) == -1)
	{
		say_warn ("onlineconf stat(%s): %s", _path, strerror_o (errno));
		_res = -1;
	}

	int fd = open (_path, O_RDONLY|O_CLOEXEC);
	if (fd < 0)
	{
		say_warn ("onlineconf read(%s): %s", _path, strerror_o (errno));
		_res = -1;
	}
	else
	{
		close (fd);
	}

	return _res;
}

/**
 * @brief Проверка имени пространства имён на пересечение с заданным
 *        списком зарезервированных имён
 */
static bool
check_namespace (const char* _name)
{
	//
	// Список имён конфигураций, которые нельзя использовать из-за того, что
	// под этими именами должны быть доступны методы модуля или специальные
	// конфигурации (конфигурация по умолчанию)
	//
	static const char* reserved[] =
	{
		"",
		"get",
		"json", // на будущее
		"json_raw",
		"geti",
		"geti64",
		"bool",
		"register",
		"register_callback",
		"unregister",
		"additional"
	};

	assert (_name);
	for (int i = 0; i < nelem (reserved); ++i)
	{
		if (strcmp (reserved[i], _name) == 0)
			return false;
	}

	return true;
}

static int
check_config (struct octopus_cfg* _new)
{
	if (_new->onlineconf_noremove != 0)
	{
		if (!_new->onlineconf && (g_onlineconf_default > 0))
		{
			say_warn ("new onlineconf is empty, but old is not");
			return -1;
		}

		if (!_new->onlineconf_additional && ((g_onlineconfs_n - g_onlineconf_default) > 0))
		{
			say_warn ("new onlineconf_additional section is empty, but old is not");
			return -1;
		}
	}

	int res = 0;
	struct mh_cstr_t* names = mh_cstr_init (xrealloc);

	if (_new->onlineconf)
		res = check_name_path ("", _new->onlineconf, names, res);

	if (_new->onlineconf_additional)
	{
		for (int i = 0; _new->onlineconf_additional[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (_new->onlineconf_additional[i]))
				continue;

			const char* name = _new->onlineconf_additional[i]->namespace;
			const char* path = _new->onlineconf_additional[i]->file;
			if (!check_namespace (name))
				say_warn ("onlineconf additional namespace could not be named '%s'",
						  name);
			else
				res = check_name_path (name, path, names, res);
		}
	}

	if (_new->onlineconf_noremove != 0)
	{
		for (int i = 0; i < g_onlineconfs_n; ++i)
		{
			if (mh_cstr_get (names, g_onlineconfs[i].name) == mh_end (names))
			{
				say_warn ("onlineconf old name '%s' is not defined in new config",
						  g_onlineconfs[i].name);
				res = -1;
			}
		}
	}

	mh_cstr_destroy (names);
	return res;
}

static void
load_name_path (const char* _name, const char* _path)
{
	struct onlineconf* kv = onlineconf_by_name (_name);
	if (!kv)
	{
		onlineconf_namespace_register (_name, _path);
	}
	else
	{
		enum ckv_kind kind = ckv_kind_by_path (_path);
		if ((strcmp (kv->path, _path) != 0) || (kv->kind != kind))
		{
			free ((void*)kv->path);

			kv->path = xstrdup (_path);
			kv->kind = kind;

			//
			// Планируем принудительную перезагрузку при следующем тике
			// таймера
			//
			kv->force_reload = true;
		}
	}
}

static void
load_config (struct octopus_cfg* _new)
{
	if (_new->onlineconf)
	{
		load_name_path (nullname, _new->onlineconf);
		g_onlineconf_default = 1;
	}
	else
	{
		struct onlineconf* kv = onlineconf_by_name (nullname);
		if (kv)
		{
			onlineconf_namespace_unregister (kv - g_onlineconfs);
			g_onlineconf_default = 0;
		}
	}

	struct mh_cstr_t* names = mh_cstr_init (xrealloc);
	if (_new->onlineconf_additional)
	{
		for (int i = 0; _new->onlineconf_additional[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (_new->onlineconf_additional[i]))
				continue;

			load_name_path (_new->onlineconf_additional[i]->namespace, _new->onlineconf_additional[i]->file);
			mh_cstr_put (names, _new->onlineconf_additional[i]->namespace, NULL, NULL);
		}
	}
	for (int i = 0; i < g_onlineconfs_n;)
	{
		if (mh_cstr_get (names, g_onlineconfs[i].name) == mh_end (names))
			onlineconf_namespace_unregister (i);
		else
			++i;
	}
	mh_cstr_destroy (names);
}

static void
reload_config (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	load_config (_new);
}

#if CFG_lua_path
/**
 * @brief Проброс вызова при изменении конфигурационного файла в LUA
 */
static void
lua_onlineconf_callback (const char* _name)
{
	//
	// Контекст для вызова LUA-функций (по факту всегда корневой)
	//
	lua_State* L = luaO_getL ();

	//
	// Функция-враппер
	//
	static int g_onlineconf_callbacks_i = 0;
	if (!g_onlineconf_callbacks_i)
	{
		luaO_getglobal (L, "__M_onlineconf", "__call_callbacks__");
		g_onlineconf_callbacks_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Помещаем на стек функцию-враппер и параметры
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, g_onlineconf_callbacks_i);
	lua_pushstring (L, _name);

	//
	// Поскольку __call_callbacks__ сама перехватывает и обрабатывает
	// ошибки при вызове других LUA-функций, то обходимся обычным
	// lua_call без обработки ошибок
	//
	lua_call (L, 1, 0);
}
#endif

static void
init ()
{
	ev_timer_init (&g_onlineconf_timer, onlineconf_watch, 2, 2);
	load_config (&cfg);

#if CFG_lua_path
	onlineconf_register (lua_onlineconf_callback);
#endif
}

//
// Перед загрузкой модуля должны быть инициализированы все встроенные LUA-модули,
// но сам модуль должен запускаться до запуска init.lua, чтобы в нём был уже
// доступен его функционал
//
static const char* g_module_depend[] = {"?lua", NULL};
static const char* g_module_before[] = {"lua/init", NULL};
static struct tnt_module g_module_onlineconf =
{
	.name          = "onlineconf",
	.depend        = g_module_depend,
	.before        = g_module_before,
	.init          = init,
	.check_config  = check_config,
	.reload_config = reload_config,
};

register_module (g_module_onlineconf)
register_source ()
