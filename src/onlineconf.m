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
#include <strings.h>
#include <stdlib.h>

#include <cfg/defs.h>
#include <cfg/octopus.h>
#include <assoc.h>
#include <say.h>
#include <fiber.h>

#include <octopus_ev.h>
#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#include <onlineconf.h>

/**
 * @brief Описание конфигурации
 */
struct onlineconf
{
	/**
	 * @brief Имя конфигурации
	 */
	char const* name;

	/**
	 * @brief Имя конфигурационного файла
	 */
	char const* path;

	/**
	 * @brief Хэш имени конфигурации для ускорения поиска
	 */
	uint32_t name_hash;

	/**
	 * @brief Тип конфигурационного файла
	 */
	enum ckv_kind kind;

	/**
	 * @brief Загруженные из конфигурационного файла параметры
	 */
	struct ckv* ckv;

	/**
	 * @brief Признак принудительной перезагрузки конфигурационного файла
	 */
	bool force_reload;
};

/**
 * @name Список конфигураций
 */
/** @{*/
static struct onlineconf* g_onlineconfs = NULL;
static int g_onlineconfs_n = 0;
static int g_onlineconf_default = 0;
/** @}*/

/**
 * @name Список реакций на изменение конфигураций
 */
/** @{*/
static onlineconf_cb_f* g_onlineconf_callbacks = NULL;
static int g_onlineconf_callbacks_n = 0;
/** @}*/

/**
 * @brief Пустое имя
 */
static const char* const g_nullname = "";

/**
 * @brief Таймер проверки изменения конфигурационных файлов
 */
static ev_timer g_onlineconf_timer;

/**
 * @brief Получить из структуры ckv_str указатель на строку, гарантированно
 *        завершающуюся на '\0' с автоосвобождением занятых ресурсов
 *
 * Данный макрос нельзя оформлять как функцию, так как используется alloca,
 * которая распределяет память на стеке вызвавшей функции. Эта память поэтому
 * доступна только в пределах этой функции.
 */
#define GETCKVS(_r) ({                                                           \
		const struct ckv_str* __0_r = &(_r);                                     \
		const char* __0_nptr = __0_r->str;                                       \
		if ((__0_r->len < 1) || (__0_nptr[__0_r->len - 1] != '\0'))              \
		{                                                                        \
			__0_nptr = memcpy (alloca (__0_r->len + 1), __0_r->str, __0_r->len); \
			*((char*)__0_nptr + __0_r->len) = '\0';                              \
		}                                                                        \
		__0_nptr;                                                                \
	})

/**
 * @brief Вычисление хэша для имени конфигурации
 */
static uint32_t
onlineconf_name_hash (const char *_name)
{
	assert (_name);

	uint32_t h = 5381;
	for (; *_name; ++_name)
		h = h*33 ^ *_name;
	return h;
}

/**
 * @brief Поиск описания конфигурации по её имени в списке конфигураций
 */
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

/**
 * @brief Получить конфигурационный параметр с заданным именем из заданной
 *        конфигурации вместе с его форматом
 *
 * В случае отсутствия конфигурации с заданным именем функция работает так,
 * как будто заданный конфигурационный параметр в заданной конфигурации не
 * определён.
 */
static int
onlineconf_get_generic (const char* _name, const char* _key, struct ckv_str* _result, struct ckv_str* _format)
{
	assert (_key);

	struct onlineconf* kv = onlineconf_by_name (_name ?: g_nullname);
	if (kv && kv->ckv)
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
onlineconf_geti (const char* _name, const char* _key, int _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		char* eptr = NULL;
		int v = strtol (nptr, &eptr, 0);
		if (eptr && (*eptr == '\0'))
			return v;

		say_warn ("%s: can't convert %s%s%s = '%s' to int, return default(%i)",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default);
	}

	return _default;
}

unsigned int
onlineconf_getu (const char* _name, const char* _key, unsigned int _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		char*       eptr = NULL;
		unsigned int v = strtoul (nptr, &eptr, 0);
		if (eptr && (*eptr == '\0'))
			return v;

		say_warn ("%s: can't convert %s%s%s = '%s' to unsigned int, return default(%u)",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default);
	}

	return _default;
}

int64_t
onlineconf_geti64 (const char* _name, const char* _key, int64_t _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		char*       eptr = NULL;
		int64_t v = strtoll (nptr, &eptr, 0);
		if (eptr && (*eptr == '\0'))
			return v;

		say_warn ("%s: can't convert %s%s%s = '%s' to i64, return default(%"PRIi64")",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default);
	}

	return _default;
}

uint64_t
onlineconf_getu64 (const char* _name, const char* _key, uint64_t _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		char*       eptr = NULL;
		uint64_t v = strtoull (nptr, &eptr, 0);
		if (eptr && (*eptr == '\0'))
			return v;

		say_warn ("%s: can't convert %s%s%s = '%s' to u64, return default(%"PRIu64")",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default);
	}

	return _default;
}

double
onlineconf_getf (const char* _name, const char* _key, double _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		char*       eptr = NULL;
		double v = strtod (nptr, &eptr);
		if (eptr && (*eptr == '\0'))
			return v;

		say_warn ("%s: can't convert %s%s%s = '%s' to double, return default(%f)",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default);
	}

	return _default;
}

bool
onlineconf_getb (const char* _name, const char* _key, bool _default)
{
	struct ckv_str r = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, &r, NULL))
	{
		const char* nptr = GETCKVS (r);
		switch (strlen (nptr))
		{
			case 0:
				return false;

			case 1:
				if ((*nptr == '0') || (*nptr == 'f') || (*nptr == 'F'))
					return false;
				if ((*nptr == '1') || (*nptr == 't') || (*nptr == 'T'))
					return true;
				break;

			case 4:
				if (strcasecmp (nptr, "true") == 0)
					return true;
				break;

			case 5:
				if (strcasecmp (nptr, "false") == 0)
					return false;
				break;

			default:
				break;
		}

		say_warn ("%s: can't convert %s%s%s = '%s' to bool, return default(%s)",
				  __func__, _name ?: g_nullname, _name ? "." : "", _key, nptr,
				  _default ? "true" : "false");
	}

	return _default;
}

int
onlineconf_get_json (const char* _name, const char* _key, struct ckv_str* _result)
{
	struct ckv_str fmt = {NULL, 0};
	if (onlineconf_get_generic (_name, _key, _result, &fmt))
	{
		if (((fmt.len == 1) && (fmt.str[0] == 'j')) || ((fmt.len == 4) && (memcmp (fmt.str, "json", 4) == 0)))
			return 1;

		say_warn ("%s: %s%s%s has no JSON format '%.*s'", __func__,
				  _name ?: g_nullname, _name ? "." : "", _key, fmt.len, fmt.str);
		bzero (_result, sizeof (*_result));
	}

	return 0;
}

bool
onlineconf_is_loaded (const char* _name)
{
	struct onlineconf* kv = onlineconf_by_name (_name ?: g_nullname);
	return kv && kv->ckv;
}

void
onlineconf_register (onlineconf_cb_f _cb)
{
	assert (_cb);

	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
	{
		if (g_onlineconf_callbacks[i] == _cb)
		{
			say_warn ("%s: callback %p is allready registered", __func__, _cb);
			return;
		}
	}

	g_onlineconf_callbacks = xrealloc (g_onlineconf_callbacks, (g_onlineconf_callbacks_n + 1)*sizeof (_cb));
	g_onlineconf_callbacks[g_onlineconf_callbacks_n++] = _cb;
}

void
onlineconf_unregister (onlineconf_cb_f _cb)
{
	assert (_cb);

	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
	{
		if (g_onlineconf_callbacks[i] == _cb)
		{
			//
			// Если найденный callback не в конце списка, то переставляем
			// callback из конца списка вместо найденного (порядок следования
			// callback не важен)
			//
			if (i < (g_onlineconf_callbacks_n - 1))
			{
				g_onlineconf_callbacks[i] = g_onlineconf_callbacks[g_onlineconf_callbacks_n - 1];

				//
				// Делаем хитрый финт, чтобы повторно проверить переставленный
				// callback. Поскольку i -- это int, то корректно работает даже
				// если i == 0
				//
				--i;
			}
			//
			// Уменьшаем количество callback. Поскольку найденный callback
			// в результате предыдущего условия замещён последним в списке,
			// то, это автоматически удалит найденный callback где бы в
			// списке до этого он не находился, в начале или в конце
			//
			--g_onlineconf_callbacks_n;
		}
	}
}

/**
 * @brief Функция реагирования на ошибки при загрузке конфигурационного файла
 */
static void
ckv_errcb (void* _arg _unused_, const char* _path, const char* _call, int _num)
{
	if (strcmp (_call, "format") == 0)
		say_error ("%s: onlineconf format %s:%d", __func__, _path, _num);
	else
		say_error ("%s: onlineconf %s(%s): %s", __func__, _call, _path, strerror_o (_num));
}

/**
 * @brief Проверка эквивалентности состояний файлов
 */
static bool
stat_eq (const struct stat* _oldstat, const struct stat* _newstat)
{
	assert (_oldstat);
	assert (_newstat);

	return
		(_oldstat->st_dev   == _newstat->st_dev  ) &&
		(_oldstat->st_ino   == _newstat->st_ino  ) &&
		(_oldstat->st_mode  == _newstat->st_mode ) &&
		(_oldstat->st_size  == _newstat->st_size ) &&
		(_oldstat->st_mtime == _newstat->st_mtime) &&
		(_oldstat->st_ctime == _newstat->st_ctime);
}

/**
 * @brief Открыть заданный конфигурационный файл
 *
 * Открытие конфигурационного файла чуть сложнее чем просто ckv_open
 * из-за того, что открытие может происходить как раз в момент изменения
 * файла. В этом случае закрываем файл и попытаемся его открыть снова
 * через некоторое время. Чтобы это работало все приложения должны
 * уметь реагировать на изменение конфигурации, но они и так должны
 * это уметь.
 */
static struct ckv*
onlineconf_ckv_open (const char* _path, enum ckv_kind _kind)
{
	assert (_path);

	//
	// Проверяем возможность получить текущее состояние загруженного
	// файла. Если это невозможно, то считаем файл незагруженным.
	// Делаем эту проверку до загрузки файла так как всё равно её
	// придётся делать но если здесь возникнет ошибка то не придётся
	// грузить и выгружать файл
	//
	struct stat newstat;
	if (stat (_path, &newstat) < 0)
	{
		say_syserror ("%s: stat(%s)", __func__, _path);
		return NULL;
	}

	//
	// Открываем и загружаем файл
	//
	struct ckv* new = ckv_open (_path, _kind, CKV_MMAP_MALLOC_ON_FAIL, ckv_errcb, NULL);
	if (!new)
		return NULL;

	//
	// Если состояние на момент начала загрузки файла отличается от
	// текущего состояния файла то считаем файл незагруженным
	//
	if (!stat_eq (ckv_fstat (new), &newstat))
	{
		ckv_close (new);
		return NULL;
	}

	//
	// Кофигурация загружена, можно использовать
	//
	return new;
}

/**
 * @brief Выполнить вызов зарегистрированных реакций на изменение заданной
 *        конфигурации
 */
static void
onlineconf_callback_do (const char* _name)
{
	assert (_name);

	//
	// Засекаем время начала обработки загруженной конфигурации
	//
#if CFG_warn_ev_time
	ev_tstamp a = 0.0;
	if (cfg.warn_ev_time > BACKEND_MINTIME)
		a = ev_time ();
#endif

	//
	// Как правило на конфигурации висит только один обработчик, поэтому
	// с контролем времени выполнения каждого не заморачиваемся
	//
	for (int i = 0; i < g_onlineconf_callbacks_n; ++i)
		g_onlineconf_callbacks[i] (_name);

	//
	// Если засекли начало обработки
	//
#if CFG_warn_ev_time
	if (a > 0.0)
	{
		ev_tstamp dtime = ev_time () - a;
		if (dtime > cfg.warn_ev_time)
			say_warn ("%s: too long processing of %s %.3f sec",
					  __func__, _name, dtime);
	}
#endif
}

/**
 * @brief Проверка и перезагрузка конфигураций при их изменении на диске c
 *        запуском зарегистрированных реакций
 *
 * Проблемы с получением статы по файлу выдаём как предупреждение, так как
 * на нормальную работу это не влияет.
 */
static void
onlineconf_watch (ev_timer* _w _unused_, int _event _unused_)
{
	struct onlineconf* kv = g_onlineconfs;
	for (int i = 0; kv && (i < g_onlineconfs_n); ++i, ++kv)
	{
		//
		// Текущее состояние файла конфигурации
		//
		struct stat newstat;
		if (stat (kv->path, &newstat) < 0)
		{
			say_syswarn ("%s: stat(%s)", __func__, kv->path);
			continue;
		}

		//
		// Если не задана принудительная перезагрузка конфигурации и есть
		// ранее уже загруженный вариант и состояние файла конфигурации не
		// изменилось, то идём дальше
		//
		if (!kv->force_reload && kv->ckv && stat_eq (ckv_fstat (kv->ckv), &newstat))
			continue;

		//
		// Пытаемся загрузить конфигурационный файл. Если не удалось, то
		// попробуем в следующий раз. Сообщения о проблемах будут выдаваться
		// в функции onlineconf_ckv_open и ниже, поэтому здесь ничего не
		// сообщаем
		//
		struct ckv* new = onlineconf_ckv_open (kv->path, kv->kind);
		if (new)
		{
			say_info ("%s: onlineconf namespace '%s' at path '%s' is reloaded",
					  __func__, kv->name, kv->path);

			if (kv->ckv)
				ckv_close (kv->ckv);
			kv->ckv          = new;
			kv->force_reload = false;

			//
			// Запускаем реакции на перезагрузку конфигурации
			//
			onlineconf_callback_do (kv->name);
		}
	}
}

/**
 * @brief Определение типа конфигурационного файла по расширению
 */
static enum ckv_kind
ckv_kind_by_path (const char* _path)
{
	assert (_path);

	const char* dotp = rindex (_path, '.');
	if (dotp && (strcmp (dotp, ".cdb") == 0))
		return CKV_CDB_BYTEFORMAT;
	return CKV_TEXT_WITH_FORMAT;
}

/**
 * @brief Регистрация и загрузка новой конфигурации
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
		say_error ("%s: already registered onlineconf namespace '%s'",
				   __func__, _name);
		return;
	}

	//
	// Создаём описание конфигурации
	//
	// Сразу пытаемся загрузить конфигурационный файл. Если это не удастся,
	// то конфигурацию всё равно регистрируем, будем пытаться загрузить её
	// по таймеру, пока не получится или она не будет удалена
	//
	struct onlineconf kv;
	bzero (&kv, sizeof (kv));
	kv.name      = xstrdup (_name);
	kv.path      = xstrdup (_path);
	kv.name_hash = onlineconf_name_hash (kv.name);
	kv.kind      = ckv_kind_by_path (kv.path);
	kv.ckv       = onlineconf_ckv_open (kv.path, kv.kind);

	//
	// Помещаем описание новой конфигурации в список
	//
	g_onlineconfs = xrealloc (g_onlineconfs, (g_onlineconfs_n + 1)*sizeof (*g_onlineconfs));
	g_onlineconfs[g_onlineconfs_n++] = kv;
	say_info ("%s: successfully registered onlineconf namespace '%s' at path '%s' (%s)",
			  __func__, _name, _path, kv.ckv ? "loaded" : "not loaded");

	//
	// Запускаем реакции на загрузку конфигурации если она удалась
	//
	if (kv.ckv)
		onlineconf_callback_do (kv.name);

	//
	// Запускаем таймер проверки изменений файлов конфигураций и догрузки
	// незагруженных конфигураций
	//
	ev_timer_start (&g_onlineconf_timer);
}

/**
 * @brief Выгрузка заданной конфигурации из памяти
 *
 * Конфигурация задаётся позицией в списке конфигураций.
 */
static void
onlineconf_namespace_unregister (int _i)
{
	assert ((_i >= 0) && (_i < g_onlineconfs_n));

	//
	// Копируем имя на стек, так как после удаления конфигурации нам ещё
	// запускать реакции с этим именем
	//
	int namelen = strlen (g_onlineconfs[_i].name) + 1;
	char* name = memcpy (alloca (namelen), g_onlineconfs[_i].name, namelen);

	//
	// Был ли загружен файл конфигурации на момент выгрузки
	//
	bool ckv_is_loaded = !!g_onlineconfs[_i].ckv;

	//
	// Удаляем конфигурацию
	//
	free ((void*)g_onlineconfs[_i].name);
	free ((void*)g_onlineconfs[_i].path);
	if (g_onlineconfs[_i].ckv)
		ckv_close (g_onlineconfs[_i].ckv);
	if (_i < (g_onlineconfs_n - 1))
		g_onlineconfs[_i] = g_onlineconfs[g_onlineconfs_n - 1];
	--g_onlineconfs_n;
	say_info ("%s: successfully unregistered onlineconf namespace '%s'",
			  __func__, name);

	//
	// Запускаем реакции на удаление конфигурации если ранее конфигурационный
	// файл был загружен
	//
	if (ckv_is_loaded)
		onlineconf_callback_do (name);

	//
	// Если конфигураций больше нет то останавливаем таймер проверки
	// изменений файлов конфигураций
	//
	if (g_onlineconfs_n == 0)
		ev_timer_stop (&g_onlineconf_timer);
}

/**
 * @brief Проверить имя конфигурации на пересечение с заданным списком
 *        зарезервированных имён
 */
static bool
check_namespace (const char* _name)
{
	//
	// Список имён конфигураций, которые нельзя использовать из-за того, что
	// под этими именами должны быть доступны методы модуля или специальные
	// конфигурации (например конфигурация по умолчанию)
	//
	static const char* reserved[] =
	{
		"",
		"get",
		"geti",
		"getu",
		"geti64",
		"getu64",
		"getf",
		"getb",
		"get_json",
		"register",
		"unregister",
		"additional",

		"bool",
		"json_raw",
		"register_callback"
	};

	assert (_name);
	for (int i = 0; i < nelem (reserved); ++i)
	{
		if (strcmp (reserved[i], _name) == 0)
			return false;
	}

	return true;
}

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif

/**
 * @brief Проверить заданный файл конфигурации
 *
 * Факт доступности и читабельности файла конфигурации не проверяем,
 * так как на момент загрузки или перезагрузки конфигурации он может
 * либо отсутствовать либо по каким-то причинам быть недоступен.
 * Функция наблюдения за файлами будет периодически проверять возможность
 * его загрузки и предупреждать о недоступности файла в лог. То есть
 * на текущий момент проверяем только уникальность имён конфигураций
 * и их непересекаемость с зарезервированными для LUA именами.
 */
static int
check_namepath (const char* _name, const char* _path _unused_, struct mh_cstr_t* _names, int _res)
{
	assert (_name);
	assert (_path);
	assert (_names);

	if ((_name != g_nullname) && !check_namespace (_name))
	{
		say_error ("%s: onlineconf additional namespace could not be named '%s'",
				   __func__, _name);
		return -1;
	}

	if (!mh_cstr_put (_names, _name, NULL, NULL))
	{
		say_error ("%s: onlineconf name '%s' duplicates", __func__, _name);
		return -1;
	}

	return _res;
}

/**
 * @brief Зарегистрировать новую или назначить перезагрузку имеющейся
 *        конфигурации
 */
static void
load_namepath (const char* _name, const char* _path)
{
	assert (_name);
	assert (_path);

	struct onlineconf* kv = onlineconf_by_name (_name);
	if (!kv)
	{
		onlineconf_namespace_register (_name, _path);
	}
	else
	{
		//
		// Имеющаяся конфигурация перезагружается только если изменено
		// имя файла или тип конфигурации
		//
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

/**
 * @brief Проверить новую конфигурацию модуля
 */
static int
check_config (struct octopus_cfg* _new)
{
	assert (_new);

	//
	// Проверяем полное удаление из конфигурации octopus параметров onlineconf
	// и onlineconf_additional
	//
	if (_new->onlineconf_noremove != 0)
	{
		if (!_new->onlineconf && (g_onlineconf_default > 0))
		{
			say_error ("%s: new onlineconf is empty, but old is not", __func__);
			return -1;
		}

		if (!_new->onlineconf_additional && ((g_onlineconfs_n - g_onlineconf_default) > 0))
		{
			say_error ("%s: new onlineconf_additional section is empty, but old is not",
					   __func__);
			return -1;
		}
	}

	int res = 0;
	struct mh_cstr_t* names = mh_cstr_init (xrealloc);

	//
	// Проверяем конфигурацию по умолчанию
	//
	if (_new->onlineconf)
		res = check_namepath (g_nullname, _new->onlineconf, names, res);

	//
	// Проверяем именованные конфигурации
	//
	if (_new->onlineconf_additional)
	{
		for (int i = 0; _new->onlineconf_additional[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (_new->onlineconf_additional[i]))
				continue;

			const char* name = _new->onlineconf_additional[i]->namespace;
			const char* path = _new->onlineconf_additional[i]->file;
			res = check_namepath (name, path, names, res);
		}
	}

	//
	// Проверяем удаление именованных конфигураций
	//
	if (_new->onlineconf_noremove != 0)
	{
		for (int i = 0; i < g_onlineconfs_n; ++i)
		{
			if (mh_cstr_get (names, g_onlineconfs[i].name) == mh_end (names))
			{
				say_error ("%s: onlineconf old name '%s' is not defined in new config",
							__func__, g_onlineconfs[i].name);
				res = -1;
			}
		}
	}

	mh_cstr_destroy (names);
	return res;
}

/**
 * @brief Загрузить предварительно проверенную конфигурацию модуля
 */
static void
load_config (struct octopus_cfg* _new)
{
	assert (_new);

	struct mh_cstr_t* names = mh_cstr_init (xrealloc);
	if (_new->onlineconf)
	{
		load_namepath (g_nullname, _new->onlineconf);
		mh_cstr_put (names, g_nullname, NULL, NULL);
		g_onlineconf_default = 1;
	}
	else
	{
		struct onlineconf* kv = onlineconf_by_name (g_nullname);
		if (kv)
		{
			onlineconf_namespace_unregister (kv - g_onlineconfs);
			g_onlineconf_default = 0;
		}
	}

	if (_new->onlineconf_additional)
	{
		for (int i = 0; _new->onlineconf_additional[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (_new->onlineconf_additional[i]))
				continue;

			load_namepath (_new->onlineconf_additional[i]->namespace, _new->onlineconf_additional[i]->file);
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

/**
 * @brief Перезагрузить предварительно проверенную конфигурацию модуля
 */
static void
reload_config (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	load_config (_new);
}

#if CFG_lua_path
/**
 * @brief Проброс реакции при изменении конфигурации в LUA
 */
static void
lua_onlineconf_callback (const char* _name)
{
	assert (_name);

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

/**
 * @brief Инициализация модуля
 */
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
// но сам модуль должен запускаться до запуска init.lua, чтобы гарантировать для
// запускаемого в нём кода загруженность всех перечисленных в конфигурации octopus
// динамических конфигураций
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
