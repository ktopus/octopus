/**
 * @file
 * @brief Реализация подсистемы сбора статистики
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <sys/time.h>
#include <sys/resource.h>
#include <time.h>
#include <math.h>

#include <cfg/defs.h>
#import <util.h>
#import <fiber.h>
#import <octopus_ev.h>
#import <tbuf.h>
#import <say.h>
#import <assoc.h>

#if CFG_lua_path
#import <src-lua/octopus_lua.h>
#endif

#import <stat.h>

/**
 * @brief Имя переменной с рассчитанным для неё хэш-значением
 */
struct stat_name
{
	u64 hsh;
	int len;
	char str[0];
};

#define MULT1 0x6956abd6ed268a3bULL
#define MULT2 0xacd5ad43274593b1ULL

/**
 * @brief Расчёт хэш-значения для заданной строки
 */
static u64
hash_name (const char* _str, int _len)
{
	u64 a = 0;
	u64 b = 0;

	if (_len > 0)
	{
		if (_len < 4)
		{
			const u8* bs = (const u8*)_str;
			u64 v = bs[0]|(bs[_len/2] << 8)|(bs[_len-1] << 24);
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

/**
 * @brief Типы переменных
 */
enum stat_accum_type
{
	/**
	 * @brief Тип переменной не задан
	 */
	SACC_UNDEFINED = 0,

	/**
	 * @brief Переменная является суммой значений параметра
	 */
	SACC_ACCUM = 1,

	/**
	 * @brief Переменная является накопителем для множества значений параметра
	 *        с нормальным распределением
	 */
	SACC_AGGREGATE = 2,

	/**
	 * @brief Переменная представляет собой однократное значение параметра
	 */
	SACC_GAUGE = 3
};

/**
 * @brief Переменная
 */
struct accum
{
	/**
	 * @brief Хэш-значение имени переменной
	 *
	 * Дублирует хэш-значение из name->hsh, однако может использоваться так же
	 * при быстром поиске в хэш таблице только по хэш-значению.
	 */
	u64 hsh;

	/**
	 * @brief Имя переменной
	 */
	const struct stat_name* name;

	/**
	 * @brief Тип переменной
	 */
	enum stat_accum_type type;

	/**
	 * @brief Число значений параметра
	 */
	u32 cnt;

	/**
	 * @brief Сумма значений параметра
	 */
	double sum;

	/**
	 * @brief Сумма квадратов значений параметра
	 */
	double sum2;

	/**
	 * @brief Минимальное значение параметра
	 */
	double min;

	/**
	 * @brief Максимальное значение параметра
	 */
	double max;
};

/**
 * @name Неопределённые значения для минимума и максимума
 */
/** @{*/
#define ACC_MIN_UNDEFINED (1e300)
#define ACC_MAX_UNDEFINED (-1e300)
/** @}*/

/**
 * @brief Сбросить переменную в начальное состояние
 */
static void
accum_reset (struct accum* _ac)
{
	assert (_ac);

	_ac->type = SACC_UNDEFINED;
	_ac->cnt  = 0;
	_ac->sum  = 0.0;
	_ac->sum2 = 0.0;
	_ac->min  = ACC_MIN_UNDEFINED;
	_ac->max  = ACC_MAX_UNDEFINED;
}

/**
 * @brief Добавить значение в переменную типа SACC_ACCUM
 */
static void
accum_sum (struct accum* _ac, double _v)
{
	assert (_ac && ((_ac->type == SACC_UNDEFINED) || (_ac->type == SACC_ACCUM)));

	_ac->type = SACC_ACCUM;
	_ac->cnt++;
	_ac->sum += _v;
	_ac->sum2 = 0.0;
	_ac->min  = ACC_MIN_UNDEFINED;
	_ac->max  = ACC_MAX_UNDEFINED;
}

/**
 * @brief Добавить значение в переменную типа SACC_AGGREGATE
 */
static void
accum_aggregate (struct accum* _ac, double _v)
{
	assert (_ac && ((_ac->type == SACC_UNDEFINED) || (_ac->type == SACC_AGGREGATE)));

	_ac->type = SACC_AGGREGATE;
	_ac->cnt++;
	_ac->sum  += _v;
	_ac->sum2 += _v*_v;
	if (_ac->max < _v)
		_ac->max = _v;
	if (_ac->min > _v)
		_ac->min = _v;
}

/**
 * @brief Добавить значение в переменную типа SACC_GAUGE
 */
static void
accum_gauge (struct accum* _ac, double _v)
{
	assert (_ac && ((_ac->type == SACC_UNDEFINED) || (_ac->type == SACC_GAUGE)));

	_ac->type = SACC_GAUGE;
	_ac->cnt  = 1;
	_ac->sum  = _v;
	_ac->sum2 = 0.0;
	_ac->min  = ACC_MIN_UNDEFINED;
	_ac->max  = ACC_MAX_UNDEFINED;
}

/**
 * @brief Сложить переменные @a _ac и @a _av и поместить результат в @a _ac
 *
 * Переменные должны иметь одно и тоже имя и либо @a _ac не должна быть ещё
 * определена либо типы переменных должны совпадать. При этом @a _av обязана
 * быть определённой.
 */
static void
accum_add (struct accum* _to, const struct accum* _from)
{
	assert (_from && (_from->type != SACC_UNDEFINED) && (_from->cnt > 0));
	assert (_to && ((_to->type == SACC_UNDEFINED) || (_to->type == _from->type)));

	switch (_to->type)
	{
		case SACC_ACCUM:
		case SACC_AGGREGATE:
			_to->cnt  += _from->cnt;
			_to->sum  += _from->sum;
			_to->sum2 += _from->sum2;
			if (_to->min > _from->min)
				_to->min = _from->min;
			if (_to->max < _from->max)
				_to->max = _from->max;
			break;

		default:
			_to->type = _from->type;
			_to->cnt  = _from->cnt;
			_to->sum  = _from->sum;
			_to->sum2 = _from->sum2;
			_to->min  = _from->min;
			_to->max  = _from->max;
			break;
	}
}

/**
 * @brief Расчёт показателей нормального распределения для заданной переменной
 *        типа SACC_AGGREGATE
 */
static inline void
accum_aggregate_gauss (struct accum* _ac, double* _avg, double* _stddev,
					   double* _p68, double* _p95, double* _p99)
{
	assert (_ac && (_ac->type == SACC_AGGREGATE));
	assert (_avg && _stddev && _p68 && _p95 && _p99);

	//
	// Среднее значение случайной величины
	//
	*_avg = _ac->sum/_ac->cnt;
	//
	// Стандартное отклонение случайной величины
	//
	*_stddev = sqrt (fabs (_ac->sum2/_ac->cnt - (*_avg)*(*_avg)));
	//
	// 68%-й процентиль (ограничение сверху по абсолютной величине)
	//
	*_p68 = *_avg + copysign (*_stddev, *_avg);
	//
	// 95%-й процентиль (ограничение сверху по абсолютной величине)
	//
	*_p95 = *_avg + copysign (2*(*_stddev), *_avg);
	//
	// 99.7%-й процентиль (ограничение сверху по абсолютной величине)
	//
	*_p99 = *_avg + copysign (3*(*_stddev), *_avg);
}

#define MH_STATIC 1
#undef load_factor
#define load_factor 0.55

#define mh_name _accum
#define mh_neighbors 1
#define mh_byte_map 0
#define MH_QUADRATIC_PROBING 1
#define MH_INCREMENTAL_RESIZE 0
#define mh_slot_t struct accum
#define mh_slot_key(h, s) ((s)->hsh)
#define mh_hash(h, hsh) ((hsh))
#define mh_eq(h, a, b) ( (a) == (b) )
#include <mhash.h>

/**
 * @brief Динамический список переменных
 */
struct stat_accum
{
	/**
	 * @brief Переменные хранятся в хэш-массиве
	 */
	struct mh_accum_t values;

	/**
	 * @brief Пул памяти, в котором распределены имена переменных
	 *
	 * В данном пуле распределены только имена, память под хэш-массив
	 * распределяется отдельно, кроме нескольких специальных случаев,
	 * требующих особой настройки.
	 */
	struct palloc_pool* name_pool;
};

/**
 * @brief Конфигурация пула памяти для динамических списков переменных
 */
static struct palloc_config g_stat_pool_cfg = {.name = "stat_names_pool"};

/**
 * @brief Инициализация динамического списка переменных
 */
static void
stat_accum_init (struct stat_accum* _sa)
{
	assert (_sa);

	_sa->name_pool = palloc_create_pool (g_stat_pool_cfg);

	mh_accum_initialize (&_sa->values);
}

/**
 * @brief Очистка динамического списка переменных
 */
static void
stat_accum_reset (struct stat_accum* _sa)
{
	assert (_sa);

	mh_accum_clear (&_sa->values);

	prelease (_sa->name_pool);
}

/**
 * @brief Полное разрушение динамического списка переменных
 *
 * После вызова данной функции список можно удалять. Повторное использование
 * возможно только после вызова stat_accum_init.
 */
static void
stat_accum_destruct (struct stat_accum* _sa)
{
	assert (_sa);

	mh_accum_destruct (&_sa->values);
	memset (&_sa->values, 0, sizeof (_sa->values));

	palloc_destroy_pool (_sa->name_pool);
	_sa->name_pool = NULL;
}

/**
 * @brief Создать имя для переменной в данном списке
 */
static struct stat_name*
stat_accum_alloc_name (struct stat_accum* _sa, u64 _hsh, char const* _name, int _len)
{
	assert (_sa && (_hsh > 0) && _name && (_len > 0));

	struct stat_name* nm = palloc (_sa->name_pool, sizeof (struct stat_name) + _len + 1);

	nm->hsh = _hsh;
	nm->len = _len;
	memcpy (nm->str, _name, _len);
	nm->str[_len] = 0;

	return nm;
}

/**
 * @brief Получить переменную с заданным именем из списка
 *
 * Если такой переменной в данном списке нет, то она будет создана и
 * инициализирована в неопределённое значение.
 */
static struct accum*
stat_accum_get_accum (struct stat_accum* _sa, u64 _hsh, char const* _name, int _len)
{
	assert (_sa && (_hsh > 0) && _name && (_len > 0));

	u32 k = mh_accum_get (&_sa->values, _hsh);
	if (k == mh_end (&_sa->values))
	{
		struct accum tmp = {.hsh = _hsh};
		tmp.name = stat_accum_alloc_name (_sa, tmp.hsh, _name, _len);
		accum_reset (&tmp);
		mh_accum_sput (&_sa->values, &tmp, NULL);

		k = mh_accum_get (&_sa->values, _hsh);
		assert (k != mh_end (&_sa->values));
	}

	/* rely on MH_INCREMENTAL_RESIZE == 0 */
	return mh_accum_slot (&_sa->values, k);
}

/**
 * @brief Занести копию переменной в список
 *
 * Переменной в данном списке не должно существовать.
 */
static void
stat_accum_dup_accum (struct stat_accum* _sa, const struct accum* _v)
{
	assert (_sa);
	assert (_v && (_v->hsh > 0) && _v->name && (_v->hsh == _v->name->hsh));
	assert ((_v->type != SACC_UNDEFINED) && (_v->cnt > 0));
	assert (mh_accum_get (&_sa->values, _v->hsh) == mh_end (&_sa->values));

	struct accum cpy = *_v;
	cpy.name = stat_accum_alloc_name (_sa, cpy.name->hsh, cpy.name->str, cpy.name->len);

	mh_accum_sput (&_sa->values, &cpy, NULL);
}

/**
 * @brief Добавить заданную переменную в список
 */
static void
stat_accum_add_accum (struct stat_accum* _sa, const struct accum* _v)
{
	assert (_sa);
	assert (_v && _v->name && (_v->hsh > 0) && (_v->hsh == _v->name->hsh));
	assert ((_v->type != SACC_UNDEFINED) && (_v->cnt > 0));

	//
	// Ищем соответствующую переменную в @a _sa
	//
	uint32_t k = mh_accum_get (&_sa->values, _v->hsh);
	//
	// Если такой переменной нет, то просто дублируем переменную @a _v
	// в @a _sa
	//
	if (k == mh_end (&_sa->values))
	{
		stat_accum_dup_accum (_sa, _v);
	}
	else
	{
		/* we rely on MH_INCREMENTAL_RESIZE == 0 here */
		//
		// Переменная из @a _sa
		//
		struct accum* ac = mh_accum_slot (&_sa->values, k);

		//
		// Если типы переменных не совпадают, то выводим предупреждение
		// и предыдущие данные не затираем
		//
		if (ac->type != _v->type)
		{
			say_warn ("%s: accum types doesn't match for %.*s : %d != %d", __func__,
					  _v->name->len, _v->name->str, ac->type, _v->type);
			return;
		}

		//
		// Добавляем данные из _v в ac
		//
		accum_add (ac, _v);
	}
}

/**
 * @brief Добавить срез данных @a _from в единый срез данных @a _to
 */
static void
stat_accum_merge (struct stat_accum* _to, struct stat_accum* _from)
{
	mh_foreach (_accum, &_from->values, k)
		stat_accum_add_accum (_to, mh_accum_slot (&_from->values, k));
}

#define NUM_RECORDS 5

/**
 * @brief Блок переменных
 */
struct stat_base
{
	/**
	 * @brief Имя блока
	 */
	const char* name;

	/**
	 * @brief Пользовательская функция
	 */
	stat_get_current_callback cb;

	/**
	 * @brief Пользовательские данные для вызова пользовательской функции
	 */
	void* cb_data;

	/**
	 * @brief Статический список переменных
	 */
	struct
	{
		/**
		 * @brief Указатель на предварительно созданный массив переменных
		 */
		struct accum *v;

		/**
		 * @brief Число переменных в массиве
		 */
		int n;
	} static_names;

	/**
	 * @brief Динамический список переменных
	 */
	struct stat_accum dynamic_names;

	/**
	 * @brief Массив для хранения предыдущих срезов переменных блока
	 *
	 * Перед занесением в данный массив списки динамических и статических
	 * переменных объединяются в единый динамический список.
	 */
	struct stat_accum records[NUM_RECORDS];

	/**
	 * @brief Число актуальных срезов в массиве records
	 */
	int recordsn;

	/**
	 * @brief Для актуальных блоков -2, для последнего свободного блока в
	 *        списке -1, для остальных свободных блоков индекс следующего
	 *        свободного блока в списке
	 */
	int next_free;

#ifdef CFG_graphite_addr
	/**
	 * @brief Объединённый список переменных для отправки в Графит
	 *
	 * Данный список очищается каждый раз после истечения периода накопления
	 * переменных для передачи в Графит.
	 */
	struct stat_accum periodic;

	/**
	 * @brief Начало текущего периода сбора данных для отправки в Графит
	 */
	ev_tstamp period_start;

	/**
	 * @brief Время текущего периода сбора данных, до которого были собраны
	 *        данные для отправки в Графит
	 */
	ev_tstamp period_stop;
#endif
};

/**
 * @brief Указатель на массив блоков для сбора статистики
 *
 * Изначально массив пуст.
 */
static struct stat_base* g_stat_bases = NULL;

/**
 * @brief Общее число блоков в массиве
 *
 * Изначально массив пуст.
 */
static int g_stat_basen = 0;

/**
 * @brief Индекс первого свободного блока в массиве
 *
 * Свободные блоки связаны в список с помощью поля next_free, в котором находится
 * индекс следующего свободного в списке. Если данное поле равно -1, то больше
 * свободных блоков в списке нет. Если данное поле равно -2, то блок занят.
 *
 * Изначально свободных блоков нет.
 */
static int g_stat_free = -1;

#if CFG_graphite_addr
#import <graphite.h>

/**
 * @brief Отправить накопленные в блоке переменные (periodic) в Графит
 */
static void
stat_base_print_to_graphite (struct stat_base* _bs)
{
	//
	// Если этот блок не актуален, то вообще ничего не делаем
	//
	if (!_bs->name || (_bs->next_free != -2))
		return;

	//
	// Величина периода измерений не должна быть меньше 0.8 секунды
	//
	// Если меньше, то сразу выходим без очистки накопленных данных и переходу
	// к следующему периоду наблюдений, пусть данные копятся дальше в текущем
	// периоде
	//
	double dtime = _bs->period_stop - _bs->period_start;
	if (dtime < 0.8)
		return;

	//
	// Если нет соединения с Графитом, то ничего не отправляем, но идём на
	// очистку данных блока и переходу к следующему периоду наблюдений
	//
	if (graphite_sock < 0)
		goto end;

	//
	// Для всех накопленных в блоке переменных
	//
	mh_foreach (_accum, &_bs->periodic.values, k)
	{
		struct accum* ac = mh_accum_slot (&_bs->periodic.values, k);
		assert ((ac->type != SACC_UNDEFINED) && (ac->cnt > 0));

		if (ac->type == SACC_ACCUM)
		{
			//
			// Средняя сумма значений в секунду
			//
			double sumps = ac->sum/dtime;

			//
			// Оправляем единственный параметр, так как с учётом того, что
			// данные в Графит отправляются раз в секунду, то sumps приблизительно
			// равна sum. Ну а число измерений в секунду не слишком полезный
			// параметр, так что только трафик забивать
			//
			graphite_send2 (_bs->name, ac->name->str, sumps);
		}
		else if (ac->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (ac, &avg, &stddev, &p68, &p95, &p99);

			//
			// Среднее количество измерений случайной величины за секунду
			//
			double cntps = ac->cnt/dtime;
			//
			// Средняя сумма значений случайной величины за секунду
			//
			double sumps = ac->sum/dtime;

			//
			// Отправляем базовые параметры случайной величины
			//
			graphite_send3 (_bs->name, ac->name->str, "cnt"    , ac->cnt);
			graphite_send3 (_bs->name, ac->name->str, "sum"    , ac->sum);
			graphite_send3 (_bs->name, ac->name->str, "sum2"   , ac->sum2);
			graphite_send3 (_bs->name, ac->name->str, "avg"    , avg);
			graphite_send3 (_bs->name, ac->name->str, "dev"    , stddev);
			graphite_send3 (_bs->name, ac->name->str, "min"    , ac->min);
			graphite_send3 (_bs->name, ac->name->str, "max"    , ac->max);
			graphite_send3 (_bs->name, ac->name->str, "cnt_rps", cntps);
			graphite_send3 (_bs->name, ac->name->str, "sum_rps", sumps);

			//
			// В качестве процентилей отправляем несколько завышенные
			// значения для нормального распределения, но хуже точно
			// не будет. Вычисление перцентелей в предыдущей версии
			// на основе гистограммы тоже было далеко от точности
			//
			graphite_send3 (_bs->name, ac->name->str, "p50", p68);
			graphite_send3 (_bs->name, ac->name->str, "p90", p95);
			graphite_send3 (_bs->name, ac->name->str, "p99", p99);
		}
		else if (ac->type == SACC_GAUGE)
		{
			graphite_send2 (_bs->name, ac->name->str, ac->sum);
		}
	}

end:
	//
	// В любом случае сбрасываем накопленные данные
	//
	stat_accum_reset (&_bs->periodic);

	//
	// Регистрируем новое начало периода измерений
	//
	_bs->period_start = _bs->period_stop;
}

/**
 * @brief Отправить всю накопленную статистику в Графит
 */
static void
stat_send_to_graphite ()
{
	static ev_tstamp last = 0.0;
	ev_tstamp now = floor (ev_now ()/60.0);

	if ((last > 0.0) && (last < now))
	{
		for (int i = 0; i < g_stat_basen; ++i)
			stat_base_print_to_graphite (&g_stat_bases[i]);

		graphite_flush_now ();
	}

	last = now;
}
#endif

/**
 * @brief Список констант для определения статического списка переменных
 *        для сбора статистики по использованию системных ресурсов
 */
#define CPUSTAT(_)       \
	_(CPU_USER      , 0) \
	_(CPU_SYS       , 1) \
	_(CPU           , 2) \
	_(MINOR_FAULT   , 3) \
	_(MAJOR_FAULT   , 4) \
	_(CTXSW_VOLUNT  , 5) \
	_(CTXSW_INVOLUNT, 6) \
	_(VM_SIZE       , 7) \
	_(VM_RSS        , 8) \
	_(VM_SWAP       , 9)

/**
 * @brief Определяем числовые значения констант
 */
enum cpu_stat ENUM_INITIALIZER(CPUSTAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_cpu_stat_names[] = ENUM_STR_INITIALIZER(CPUSTAT);

static double g_prevtime = 0;
static double g_prevuser = 0;
static double g_prevsys = 0;
static struct rusage g_prevusage;
static ssize_t g_vm_size = 0;
static ssize_t g_vm_rss = 0;
static ssize_t g_vm_swap = 0;

#if HAVE_CLOCK_GETTIME
#if defined(CLOCK_MONOTONIC_RAW)
#define USE_CLOCK CLOCK_MONOTONIC_RAW
#elif defined(CLOCK_MONOTONIC)
#define USE_CLOCK CLOCK_MONOTONIC
#else
#define USE_CLOCK CLOCK_REALTIME
#endif

static int g_use_clock = USE_CLOCK;

/**
 * @brief Инициализация типа используемых часов
 *
 * Из-за атрибута constructor запускается автоматически и явного вызова не
 * требует.
 */
static void __attribute__((constructor))
init_use_clock ()
{
	struct timespec ts;
	if (clock_gettime (g_use_clock, &ts))
		g_use_clock = CLOCK_REALTIME;
}

static double
get_current_time ()
{
	struct timespec ts;
	if (clock_gettime (g_use_clock, &ts))
		return 0;

	return (double)ts.tv_sec + (double)ts.tv_nsec*1e-9;
}
#else
#define get_current_time() ev_time()
#endif

/**
 * @brief Преобразование времени из timeval в секунды
 */
static double
timeval2double (struct timeval* _tv)
{
	return (double)_tv->tv_sec + (double)_tv->tv_usec*1e-6;
}

static int
stat_read_rss ()
{
	static ev_tstamp last = 0;

	ev_tstamp cur = floor (ev_now ()/60);
	if (cur == last)
		return g_vm_size != 0;

	cur = last;
	FILE* f = fopen ("/proc/self/status", "r");
	if (!f)
		return g_vm_size != 0;

	char*  line = NULL;
	size_t cap  = 0;
	size_t sz   = 0;
	int    cnt  = 3;

	while ((cnt > 0) && ((sz = getline (&line, &cap, f)) > 0))
	{
		if (strncmp (line, "VmSize:", 7) == 0)
		{
			char* l = line + 7;
			while ((*l > 0) && ((*l < '0') || (*l > '9')))
				++l;
			if (*l > 0)
				g_vm_size = (size_t)atol (l)*1024;
			--cnt;
		}
		else if (strncmp (line, "VmRSS:", 6) == 0)
		{
			char* l = line + 6;
			while ((*l > 0) && ((*l < '0') || (*l > '9')))
				++l;
			if (*l > 0)
				g_vm_rss = (size_t)atol (l)*1024;
			--cnt;
		}
		else if (strncmp (line, "VmSwap:", 7) == 0)
		{
			char* l = line + 7;
			while ((*l > 0) && ((*l < '0') || (*l > '9')))
				++l;
			if (*l > 0)
				g_vm_swap = (size_t)atol (l)*1024;
			--cnt;
		}
		else if (strncmp (line, "volunt", 6) == 0)
		{
			break;
		}
	}

	fclose (f);
	if (line)
		free (line);

	return g_vm_size != 0;
}

/**
 * @brief Функция для выполнения нарезки статистических данных на периоды
 */
static void
stat_shift_all (ev_periodic* _w _unused_, int _revents _unused_)
{
#ifdef CFG_graphite_addr
	//
	// Сначала отправляем в графит статистику, накопленную за прошедший период
	// в periodic переменных для всех блоков
	//
	stat_send_to_graphite ();
#endif

	//
	// Для всех блоков
	//
	for (int base = 0; base < g_stat_basen; ++base)
	{
		//
		// Текущий блок
		//
		struct stat_base* bs = &g_stat_bases[base];

		//
		// Пропускаем все блоки, которые связаны в цепочку свободных (то есть
		// имеют next_free == -1 (последний свободный блок в списке) или
		// next_free >= 0 (ссылается на следующий свободный блок в списке))
		//
		if (!bs->name || (bs->next_free != -2))
			continue;

		//
		// Предварительно вызываем пользовательскую функцию для занесения
		// статистических данных в текущий срез
		//
		if (bs->cb)
			bs->cb (base, bs->cb_data);

		//
		// Перемещаем на стек динамические переменные
		//
		struct stat_accum sa = bs->dynamic_names;
		//
		// Сбрасываем исходные динамические переменные в блоке. Здесь нельзя
		// использовать stat_accum_destruct, так как нужно, чтобы переменные
		// не были удалены, а переехали в sa
		//
		memset (&bs->dynamic_names, 0, sizeof (bs->dynamic_names));
		stat_accum_init (&bs->dynamic_names);

		//
		// Добавляем все статические переменные в динамический список на стеке
		//
		for (int i = 0; i < bs->static_names.n; ++i)
		{
			//
			// Статическая переменная
			//
			struct accum* v = &bs->static_names.v[i];
			//
			// Если статическая переменная не определена или ей ни разу не
			// присваивалось значение, то пропускаем её
			//
			if (!v->name || (v->type == SACC_UNDEFINED))
				continue;

			//
			// Добавляем статическую переменную в динамический список
			//
			stat_accum_add_accum (&sa, v);

			//
			// Сбрасываем значение исходной переменной в блоке
			//
			accum_reset (v);
		}

		//
		// Удаляем последний срез статистических данных из истории и сдвигаем
		// историю вправо
		//
		// Нормально работает и для ещё неинициализированных списков переменных
		//
		stat_accum_destruct (&bs->records[nelem (bs->records) - 1]);
		for (int i = nelem (bs->records) - 1; i > 0; --i)
			bs->records[i] = bs->records[i - 1];

		//
		// Запоминаем свежий срез статистических данных в истории в виде
		// списка динамических переменных
		//
		bs->records[0] = sa;
		bs->recordsn   = MIN (bs->recordsn + 1, nelem (bs->records));

#ifdef CFG_graphite_addr
		//
		// Для графита дополнительно выполняем объединение текущего
		// среза статистических данных с накопленными, чтобы не заниматься
		// этим при отправке данных
		//
		stat_accum_merge (&bs->periodic, &sa);
		bs->period_stop = ev_now ();
#endif
	}
}

/**
 * @brief Сравнить две переменные по именам
 *
 * Сравниваем по самим именам, так как нам нужно не просто понять совпадают
 * они или нет, а упорядочить в лексикографическом порядке.
 */
static int
qsort_accum_compare (const void* _a, const void* _b)
{
	const struct accum* a = *(struct accum**)_a;
	const struct accum* b = *(struct accum**)_b;

	return strcmp (a->name->str, b->name->str);
}

/**
 * @brief Пробел или запятая в зависимости от значения заданной переменной
 *        и её сброс
 */
#define COMMA(_first) (({bool f = (_first); (_first) = false; f;}) ? " " : ", ")

/**
 * @brief Вывод собранных переменных в заданный буфер
 */
static void
stat_admin_out (struct stat_accum* _sa, struct tbuf* _b)
{
	//
	// Количество переменных
	//
	int acount = mh_size (&_sa->values);

	//
	// Массив указателей на собранные переменные
	//
	struct accum** accums = p0alloc (fiber->pool, acount*sizeof (struct accum*));

	//
	// Разбираем переменные из списка в массив
	//
	struct accum** pac = accums;
	mh_foreach (_accum, &_sa->values, k)
		*(pac++) = mh_accum_slot (&_sa->values, k);

	//
	// Упорядочиваем переменные по именам в лексикографическом порядке
	//
	qsort (accums, acount, sizeof (struct accums*), qsort_accum_compare);

	//
	// Выводим отсортированные переменные в буфер
	//
	// Буфер для хранения имён переменных, чтобы минимизировать перераспределение
	// памяти
	//
	struct tbuf name = TBUF (NULL, 0, fiber->pool);
	for (pac = accums; pac < (accums + acount); ++pac)
	{
		struct accum* ac = *pac;
		assert ((ac->type != SACC_UNDEFINED) && (ac->cnt > 0));

		tbuf_printf (&name, "%.*s:", ac->name->len, ac->name->str);

		if (ac->type == SACC_ACCUM)
		{
			//
			// Среднее количество измерений в секунду
			//
			double cntps = (double)ac->cnt/NUM_RECORDS;
			//
			// Средняя сумма значений в секунду
			//
			double sumps = (double)ac->sum/NUM_RECORDS;

			tbuf_printf(_b, "  %-25.*s {", tbuf_len (&name), (char*)name.ptr);

			bool first = true;
			tbuf_printf (_b, "%scnt: %"PRIu32, COMMA (first), ac->cnt);
			tbuf_printf (_b, "%ssum: %.3f"   , COMMA (first), ac->sum);
			tbuf_printf (_b, "%scntps: %.3f" , COMMA (first), cntps);
			tbuf_printf (_b, "%ssumps: %.3f" , COMMA (first), sumps);

			tbuf_printf (_b, " }\r\n");
		}
		else if (ac->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (ac, &avg, &stddev, &p68, &p95, &p99);

			//
			// Среднее количество измерений случайной величины за один
			// срез истории (в самом начале даёт заниженный результат из-за
			// того, что история не заполнена). С учётом того, что один
			// срез истории делается раз в секунду можно считать, что это
			// среднее количество измерений случайной величины за секунду
			//
			double cntps = (double)ac->cnt/NUM_RECORDS;
			//
			// Средняя сумма значений случайной величины за одни срез
			// истории (в самом начале даёт заниженный результат из-за
			// того, что история не заполнена). С учётом того, что один
			// срез истории делается раз в секунду можно считать, что это
			// средняя сумма значений случайной величины за секунду
			//
			double sumps = ac->sum/NUM_RECORDS;

			tbuf_printf (_b, "  %-25.*s {", tbuf_len(&name), (char*)name.ptr);

			bool first = true;
			tbuf_printf (_b, "%scnt: %"PRIu32, COMMA (first), ac->cnt);
			tbuf_printf (_b, "%ssum: %.3f"   , COMMA (first), ac->sum);
			tbuf_printf (_b, "%ssum2: %.3f"  , COMMA (first), ac->sum2);
			tbuf_printf (_b, "%savg: %.3f"   , COMMA (first), avg);
			tbuf_printf (_b, "%sdev: %.3f"   , COMMA (first), stddev);
			tbuf_printf (_b, "%smin: %.3f"   , COMMA (first), ac->min);
			tbuf_printf (_b, "%smax: %.3f"   , COMMA (first), ac->max);
			tbuf_printf (_b, "%sp68: %.3f"   , COMMA (first), p68);
			tbuf_printf (_b, "%sp95: %.3f"   , COMMA (first), p95);
			tbuf_printf (_b, "%sp99: %.3f"   , COMMA (first), p99);
			tbuf_printf (_b, "%scntps: %.3f" , COMMA (first), cntps);
			tbuf_printf (_b, "%ssumps: %.3f" , COMMA (first), sumps);

			tbuf_printf (_b, " }\r\n");
		}
		else if (ac->type == SACC_GAUGE)
		{
			tbuf_printf (_b, "  %-25.*s %.3f\r\n", tbuf_len (&name), (char*)name.ptr, ac->sum);
		}

		tbuf_reset (&name);
	}
}

/**
 * @brief Изменить размер памяти @a _op под новый размер @a _ns
 *
 * Размер памяти под данные может как увеличиваться, так и уменьшаться.
 */
static void*
tmp_realloc (void* _op, size_t _ns)
{
	//
	// Задание в качестве нового размера памяти нуля означает удаление
	// имеющегося блока. Поскольку он размещён в пуле памяти нити, то
	// ничего не удаляем, а просто возвращаем NULL
	//
	if (_ns == 0)
		return NULL;

	//
	// Указатель на размер области данных для предыдущего блока памяти
	//
	size_t* op = _op ? (_op - sizeof (size_t)) : NULL;

	//
	// Новый блок памяти заданного размера вместе с местом под хранение
	// размера области данных
	//
	size_t* np = palloc (fiber->pool, _ns + sizeof (size_t));
	//
	// Сохраняем размер области данных в начале блока
	//
	*np = _ns;

	//
	// Копируем данные из предыдущего блока в новый
	//
	if (op)
		memcpy ((void*)(np + 1), (void*)(op + 1), MIN (*op, *np));

	//
	// Возвращаем указатель на данные в новом блоке
	//
	return (void*)(np + 1);
}

void
stat_print (struct tbuf* _buf)
{
	struct mh_cstr_t stats = {.realloc = tmp_realloc};
	mh_cstr_initialize (&stats);

	//
	// Идём по всему списку блоков
	//
	for (int i = 0; i < g_stat_basen; ++i)
	{
		struct stat_base* bs = &g_stat_bases[i];

		//
		// Пропускаем пустые блоки
		//
		if (!bs->name || (bs->next_free != -2) || (bs->recordsn == 0))
			continue;

		//
		// Объединяем все блоки с одним и тем же именем в один блок
		// переменных с объединением значений переменных с одним и тем
		// же именем из разных блоков в одну переменную
		//
		struct stat_accum* sa = NULL;
		u32 k = mh_cstr_get (&stats, bs->name);
		if (k != mh_end (&stats))
			sa = (struct stat_accum*)mh_cstr_value (&stats, k);

		//
		// Если для блока с заданным именем ещё нет блока для объединения
		// переменных, то распределяем его в пуле памяти нити
		//
		if (!sa)
		{
			sa = p0alloc (fiber->pool, sizeof (struct stat_accum));
			sa->name_pool = fiber->pool;
			sa->values.realloc = tmp_realloc;
			mh_accum_initialize (&sa->values);
			mh_cstr_put (&stats, bs->name, sa, NULL);
		}

		//
		// Объединяем историю в один список переменных начиная с конца, чтобы
		// для SACC_GAUGE в качестве результата осталось самое новое значение
		//
		for (int j = bs->recordsn - 1; j >= 0; --j)
			stat_accum_merge (sa, &bs->records[j]);
	}

	//
	// Выводим собранный список
	//
	mh_foreach (_cstr, &stats, k)
	{
		char const* name = mh_cstr_key (&stats, k);
		struct stat_accum* sa = (struct stat_accum*)mh_cstr_value (&stats, k);
		if (strcmp (name, "stat") == 0)
			tbuf_printf (_buf, "statistics:\r\n");
		else
			tbuf_printf(_buf, "statistics@%s:\r\n", name);
		stat_admin_out (sa, _buf);
	}
}

int
stat_register_any (char const* _base_name, stat_get_current_callback _cb,
				   void* _cb_data, char const* const* _vnames, size_t _vcount)
{
	assert (_base_name);

	//
	// Если свободных блоков нет, то надо добавить новые
	//
	if (g_stat_free == -1)
	{
		//
		// Текущее количество блоков
		//
		int basen = g_stat_basen;
		//
		// Новое количество блоков равно удвоенному имеющемуся количеству
		// блоков. Изначальное число блоков равно 8
		//
		g_stat_basen = g_stat_basen*2 ?: 8;

		//
		// Перераспределяем память под новое количество блоков
		//
		g_stat_bases = xrealloc (g_stat_bases, sizeof (struct stat_base)*g_stat_basen);

		//
		// Обнуляем новые блоки
		//
		memset (g_stat_bases + basen, 0, sizeof (struct stat_base)*(g_stat_basen - basen));
		//
		// Связываем новые блоки в список свободных
		//
		for (int i = basen; i < g_stat_basen - 1; ++i)
		g_stat_bases[i].next_free = i + 1;
		//
		// Последний блок не указывает на новый
		//
		g_stat_bases[g_stat_basen - 1].next_free = -1;
		//
		// Начало списка свободных блоков равно первому из добавленых
		//
		g_stat_free = basen;
	}

	//
	// Извлекаем свободный блок из списка свободных блоков
	//
	int n = g_stat_free;
	struct stat_base* bs = &g_stat_bases[n];
	g_stat_free = bs->next_free;

	//
	// Помечаем блок как используемый
	//
	bs->next_free = -2;

	//
	// Имя и пользовательская функция
	//
	bs->name    = xstrdup (_base_name);
	bs->cb      = _cb;
	bs->cb_data = _cb_data;

	//
	// Инициализируем место под хранение динамических переменных
	//
	stat_accum_init (&bs->dynamic_names);

	//
	// Для статических переменных создаём специальный массив, который
	// максимально ускорит сбор статистики
	//
	bs->static_names.v = NULL;
	bs->static_names.n = 0;
	if (_vcount > 0)
	{
		bs->static_names.v = xcalloc (_vcount, sizeof (struct accum));
		bs->static_names.n = _vcount;
		for (int i = 0; i < _vcount; ++i)
		{
			//
			// Список имён может иметь пропуски
			//
			if (!_vnames[i])
				continue;

			//
			// Инициализируем статическую переменную
			//
			struct accum* v = &bs->static_names.v[i];
			v->name = stat_malloc_name (_vnames[i], strlen (_vnames[i]));
			v->hsh  = v->name->hsh;
			accum_reset (v);
		}
	}

#ifdef CFG_graphite_addr
	stat_accum_init (&bs->periodic);
	bs->period_start = ev_now ();
	bs->period_stop  = ev_now ();
#endif
	for (int i = 0; i < nelem (bs->records); ++i)
		stat_accum_init (&bs->records[i]);
	bs->recordsn = 0;

	return n;
}

void
stat_unregister (int _base)
{
	//
	// Индекс блока статистики должен быть в пределах распределённой
	// под блоки памяти
	//
	assert ((_base > -1) && (_base < g_stat_basen));

	//
	// Указатель на область памяти блока
	//
	struct stat_base* bs = &g_stat_bases[_base];
	//
	// Проверяем валидность памяти блока
	//
	assert (bs->name && (bs->next_free == -2));

	//
	// Удаляем имя блока из памяти
	//
	free ((void*)bs->name);
	bs->name = NULL;

	//
	// Очищаем данные для вызова пользовательской функции
	//
	bs->cb      = NULL;
	bs->cb_data = NULL;
	//
	// Очищаем динамические переменные
	//
	stat_accum_destruct (&bs->dynamic_names);
	//
	// Очищаем статические переменные
	//
	for (int i = 0; i < bs->static_names.n; ++i)
		free ((void*)bs->static_names.v[i].name);
	free (bs->static_names.v);
	bs->static_names.v = NULL;
	bs->static_names.n = 0;
	//
	// Очищаем историю
	//
	for (int i = 0; i < nelem (bs->records); ++i)
		stat_accum_destruct (&bs->records[i]);

	//
	// Помещаем заданный блок статистики в начало списка свободных
	// блоков. Это автоматически пометит блок как неиспользуемый
	//
	bs->next_free = g_stat_free;
	g_stat_free   = _base;
}

int
stat_register_callback (const char* _base_name, stat_get_current_callback _cb, void* _cb_data)
{
	return stat_register_any (_base_name, _cb, _cb_data, NULL, 0);
}

int
stat_register_named (const char* _base_name)
{
	return stat_register_any (_base_name, NULL, NULL, NULL, 0);
}

int
stat_register_static (const char* _base_name, const char* const* _opnames, size_t _count)
{
	return stat_register_any (_base_name, NULL, NULL, _opnames, _count);
}

void
stat_sum_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	accum_sum (ac, _value);
}

void
stat_gauge_named (int _base, char const * _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	accum_gauge (ac, _value);
}

void
stat_aggregate_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	accum_aggregate (ac, _value);
}

void
stat_sum_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_sum (ac, _value);
}

void
stat_gauge_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_gauge (ac, _value);
}

void
stat_aggregate_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_aggregate (ac, _value);
}

void
stat_sum_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	accum_sum (&bs->static_names.v[_name], _value);
}

void
stat_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	accum_gauge (&bs->static_names.v[_name], _value);
}

void
stat_aggregate_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	struct accum* ac = &bs->static_names.v[_name];
	accum_aggregate (ac, _value);
}

void
stat_report_sum (int _base, const char* _name, int _len, u32 _cnt, double _sum)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	ac->type = SACC_ACCUM;
	ac->cnt  = _cnt;
	ac->sum  = _sum;
	ac->sum2 = 0.0;
	ac->min  = ACC_MIN_UNDEFINED;
	ac->max  = ACC_MAX_UNDEFINED;
}

void
stat_report_gauge (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	ac->type = SACC_GAUGE;
	ac->cnt  = 1;
	ac->sum  = _value;
	ac->sum2 = 0.0;
	ac->min  = ACC_MIN_UNDEFINED;
	ac->max  = ACC_MAX_UNDEFINED;
}

void
stat_report_aggregate (int _base, const char* _name, int _len, u32 _cnt, double _sum, double _sum2, double _min, double _max)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->dynamic_names, hsh, _name, _len);
	ac->type = SACC_AGGREGATE;
	ac->cnt  = _cnt;
	ac->sum  = _sum;
	ac->sum2 = _sum2;
	ac->min  = _min;
	ac->max  = _max;
}

void
stat_report_sum_static (int _base, int _name, u32 _cnt, double _sum)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	struct accum* ac = &bs->static_names.v[_name];
	ac->type = SACC_ACCUM;
	ac->sum  = _cnt;
	ac->sum  = _sum;
	ac->sum2 = 0.0;
	ac->min  = ACC_MIN_UNDEFINED;
	ac->max  = ACC_MAX_UNDEFINED;
}

void
stat_report_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	struct accum* ac = &bs->static_names.v[_name];
	ac->type = SACC_GAUGE;
	ac->cnt  = 1;
	ac->sum  = _value;
	ac->sum2 = 0.0;
	ac->min  = ACC_MIN_UNDEFINED;
	ac->max  = ACC_MAX_UNDEFINED;
}

void
stat_report_aggregate_static (int _base, int _name, u32 _cnt, double _sum, double _sum2, double _min, double _max)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->static_names.n));

	struct accum* ac = &bs->static_names.v[_name];
	ac->type = SACC_AGGREGATE;
	ac->cnt  = _cnt;
	ac->sum  = _sum;
	ac->sum2 = _sum2;
	ac->min  = _min;
	ac->max  = _max;
}

int
stat_register (const char* const* _vnames, size_t _vcount)
{
	return stat_register_static ("stat", _vnames, _vcount);
}

void
stat_collect (int _base, int _name, i64 _value)
{
	stat_sum_static (_base, _name, (double)_value);
}

void
stat_collect_double (int _base, int _name, double _value)
{
	stat_aggregate_static (_base, _name, _value);
}

/**
 * @brief Функция сбора статистики по использованию CPU
 */
static void
stat_cpu_usage_cb (int _base, void* _data _unused_)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	double curtime = 0;
	double curuser = 0;
	double cursys  = 0;

	struct rusage curusage;
	if (stat_read_rss ())
	{
		stat_gauge_static (_base, VM_SIZE, g_vm_size);
		stat_gauge_static (_base, VM_RSS , g_vm_rss);
		stat_gauge_static (_base, VM_SWAP, g_vm_swap);
	}

	curtime = get_current_time ();
	if (curtime == 0)
		return;

	if (getrusage (RUSAGE_SELF, &curusage) != 0)
		return;

	curuser = timeval2double (&curusage.ru_utime);
	cursys  = timeval2double (&curusage.ru_stime);
	if (g_prevtime != 0)
	{
		double dlttime   = curtime - g_prevtime;
		double userusage = 100*(curuser - g_prevuser)/dlttime;
		double sysusage  = 100*(cursys - g_prevsys)/dlttime;
		double cpuusage  = userusage + sysusage;

		stat_aggregate_static (_base, CPU_USER      , userusage);
		stat_aggregate_static (_base, CPU_SYS       , sysusage);
		stat_aggregate_static (_base, CPU           , cpuusage);
		stat_aggregate_static (_base, MINOR_FAULT   , curusage.ru_minflt - g_prevusage.ru_minflt);
		stat_aggregate_static (_base, MAJOR_FAULT   , curusage.ru_majflt - g_prevusage.ru_majflt);
		stat_aggregate_static (_base, CTXSW_VOLUNT  , curusage.ru_nvcsw - g_prevusage.ru_nvcsw);
		stat_aggregate_static (_base, CTXSW_INVOLUNT, curusage.ru_nivcsw - g_prevusage.ru_nivcsw);
	}

	g_prevtime  = curtime;
	g_prevuser  = curuser;
	g_prevsys   = cursys;
	g_prevusage = curusage;
}

static void
stat_cpu_usage_init ()
{
	stat_register_any ("sys", stat_cpu_usage_cb, NULL, g_cpu_stat_names, nelem (g_cpu_stat_names));

	double curtime = get_current_time ();
	if (curtime == 0)
		return;

	if (getrusage (RUSAGE_SELF, &g_prevusage) != 0)
		return;

	g_prevtime = curtime;
	g_prevuser = timeval2double (&g_prevusage.ru_utime);
	g_prevsys  = timeval2double (&g_prevusage.ru_stime);
}

#if CFG_lua_path
void
stat_lua_callback (int _base, void* _data _unused_)
{
	lua_State* L = fiber->L;
	int top = lua_gettop (L);
	luaO_pushtraceback (L);
	lua_getglobal (L, "stat");
	lua_getfield (L, -1, "_report");
	lua_pushinteger (L, _base);

	/* try to call callback to make a report */
	if (lua_pcall (L, 1, 0, top + 1))
	{
		const char* reason = lua_tostring (L, -1);
		say_error ("%s lua stat callback error ([%d:%s]): %s", __func__, _base,
				   g_stat_bases[_base].name, reason);
	}

	lua_settop (L, top);
}
#endif

void
stat_init ()
{
	static ev_periodic g_stat_shift_all_periodic;

	ev_periodic_init (&g_stat_shift_all_periodic, stat_shift_all, 0.999, 1, 0);
	ev_periodic_start (&g_stat_shift_all_periodic);
	stat_cpu_usage_init ();
#if CFG_lua_path
	luaO_require_or_panic ("stat", true, NULL);
#endif
}

const struct stat_name*
stat_malloc_name (const char* _name, int _len)
{
	struct stat_name* nm = malloc (sizeof (struct stat_name) + _len + 1);

	nm->hsh = hash_name (_name, _len);
	nm->len = _len;
	memcpy (nm->str, _name, _len);
	nm->str[_len] = 0;

	return nm;
}

register_source ()
