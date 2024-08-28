/**
 * @file
 * @brief Модуль сбора статистики об использовании системных ресурсов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * Наружу из данного модуля ничего не торчит и никто данным модулем из других
 * блоков кода не пользуется, так что в принципе ничего не мешает его сделать
 * отдельным модулем, как тот же feeder. Однако выигрыша от этого тоже нет,
 * поэтому не заморачиваемся, пусть собирается вместе с core-частью, меньше
 * вариантов накосячить со сборкой.
 *
 * @copyright Mail.RU
 */
#include <sys/resource.h>
#include <stdio.h>

#include <say.h>
#include <octopus_ev.h>
#include <stat.h>

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики об использовании системных ресурсов
 */
#define SYSSTAT(_)        \
	_(CPU_USER      , 0 ) \
	_(CPU_SYS       , 1 ) \
	_(CPU           , 2 ) \
	_(MINOR_FAULT   , 3 ) \
	_(MAJOR_FAULT   , 4 ) \
	_(CTXSW_VOLUNT  , 5 ) \
	_(CTXSW_INVOLUNT, 6 ) \
	_(VM_SIZE       , 7 ) \
	_(VM_RSS        , 8 ) \
	_(VM_SWAP       , 9 ) \
	_(VERSION       , 10)

/**
 * @brief Определяем константы для статических переменных
 */
enum sys_stat ENUM_INITIALIZER (SYSSTAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_sys_statnames[] = ENUM_STR_INITIALIZER (SYSSTAT);

/**
 * @brief Версия octopus в виде строки
 */
extern const char octopus_bundle_string[];

/**
 * @brief Версия octopus в виде числа
 */
static double g_ver = -1;

/**
 * @brief Преобразование времени из timeval в секунды
 */
static inline ev_tstamp
tv2ts (struct timeval* _tv)
{
	return (ev_tstamp)_tv->tv_sec + (ev_tstamp)_tv->tv_usec*1e-6;
}

/**
 * @brief Прочитать и разобрать данные из файла состояния процесса
 */
static bool
sysstat_status (size_t* _vmsize, size_t* _vmrss, size_t* _vmswap)
{
	FILE* f = fopen ("/proc/self/status", "r");
	if (f)
	{
		char buf[4096];
		while ((_vmsize || _vmrss || _vmswap) && fgets (buf, sizeof (buf), f))
		{
			if (_vmsize && (sscanf (buf, "VmSize: %"SCNu64, _vmsize) > 0))
				_vmsize = NULL;

			else if (_vmrss && (sscanf (buf, "VmRSS: %"SCNu64, _vmrss) > 0))
				_vmrss = NULL;

			else if (_vmswap && (sscanf (buf, "VmSwap: %"SCNu64, _vmswap) > 0))
				_vmswap = NULL;
		}

		fclose (f);
		return true;
	}

	return false;
}

/**
 * @brief Функция сбора статистики об использовании системных ресурсов
 */
static void
sysstat_cb (int _base, void* _data)
{
	//
	// Пишем версию octopus в виде числа
	//
	if (g_ver > 0.0)
		stat_gauge_static (_base, VERSION, g_ver);

	//
	// Данные в системе показаны в килобайтах
	//
	size_t vmsize = 0;
	size_t vmrss  = 0;
	size_t vmswap = 0;
	if (sysstat_status (&vmsize, &vmrss, &vmswap))
	{
		stat_gauge_static (_base, VM_SIZE, 1024*vmsize);
		stat_gauge_static (_base, VM_RSS , 1024*vmrss);
		stat_gauge_static (_base, VM_SWAP, 1024*vmswap);
	}

	struct rusage usage;
	if (getrusage (RUSAGE_SELF, &usage) == 0)
	{
		struct rusage* g_usage = _data;

		ev_tstamp dutime = tv2ts (&usage.ru_utime) - tv2ts (&g_usage->ru_utime);
		ev_tstamp dstime = tv2ts (&usage.ru_stime) - tv2ts (&g_usage->ru_stime);
		ev_tstamp atime  = dutime + dstime;

		//
		// Не смотря на то, что здесь будет расчёт среднего всего за несколько
		// измерений я оставил так, как было раньше
		//
		stat_aggregate_static (_base, CPU_USER      , dutime);
		stat_aggregate_static (_base, CPU_SYS       , dstime);
		stat_aggregate_static (_base, CPU           , atime );
		stat_aggregate_static (_base, MINOR_FAULT   , usage.ru_minflt - g_usage->ru_minflt);
		stat_aggregate_static (_base, MAJOR_FAULT   , usage.ru_majflt - g_usage->ru_majflt);
		stat_aggregate_static (_base, CTXSW_VOLUNT  , usage.ru_nvcsw  - g_usage->ru_nvcsw );
		stat_aggregate_static (_base, CTXSW_INVOLUNT, usage.ru_nivcsw - g_usage->ru_nivcsw);

		*g_usage = usage;
	}
}

/**
 * @brief Инициализация подсистемы сбора статистки об использовании
 *        системных ресурсов
 *
 * В принципе всё равно когда она запустится, она зависит только от подсистемы
 * статистики, которая инициализирована по определению. Поэтому реализуем как
 * модуль, когда её запустят, тогда и запустят.
 */
static void
sysstat_init ()
{
	//
	// Один раз в самом начале пытаемся инициализировать версию. Если не
	// получилось, то пытаться бессмыслено
	//
	g_ver = atoll (octopus_bundle_string);

	//
	// Предыдущий срез использования системых ресурсов
	//
	// Система считает параметры использования CPU и ошибки доступа к страницам
	// памяти нарастающим итогом с момента запуска программы, поэтому для определения
	// приращения за период нужно запоминать предыдущее состояние
	//
	// Объявляем здесь и передаём как параметр для вызова sysstat_cb для того,
	// чтобы объявление и инициализация были рядом. В новых версиях gcc можно
	// было бы объявить и сразу инициализировать статически в секции глобальных
	// переменных, однако на старых версиях такой вариант удобнее
	//
	static struct rusage g_usage;
	memset (&g_usage, 0, sizeof (g_usage));

	stat_register_any ("sys", sysstat_cb, &g_usage, g_sys_statnames, nelem (g_sys_statnames));
}

static struct tnt_module g_sysstat_module =
{
	.init = sysstat_init,
};

register_module (g_sysstat_module)
register_source ()
