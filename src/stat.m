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

#include <util.h>
#include <fiber.h>
#include <octopus_ev.h>
#include <say.h>

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#include <stat.h>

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
	 * @brief Копия поля name->hsh
	 *
	 * Данное поле необходимо для корректной работы хэш-таблицы, когда слот
	 * идентифициируется полем, входящим в сам слот, а не расположенным где-то
	 * ещё.
	 *
	 * При этом хэш-таблица памятью под name никак не управляет, для неё
	 * указатель на строку это всего-лишь часть слота. Поэтому управление
	 * памятью под name необходимо реализовывать отдельно.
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
 * @brief Сбросить переменную в неопределённое состояние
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
 * @brief Инициализация переменной
 *
 * Переменная не владеет памятью под имя. Управление памятью должно быть
 * реализовано отдельно.
 */
static void
accum_init (struct accum* _ac, const struct stat_name* _name)
{
	assert (_ac);
	assert (_name && (_name->hsh > 0) && (_name->len > 0));

	_ac->name = _name;
	_ac->hsh  = _ac->name->hsh;

	accum_reset (_ac);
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
}

/**
 * @brief Аналог оператора @a _ac += @a _av
 *
 * Переменные должны иметь одно и тоже имя и либо @a _ac не должна быть ещё
 * определена либо типы переменных должны совпадать. При этом @a _av обязана
 * быть определённой.
 */
static void
accum_add (struct accum* _ac, const struct accum* _av)
{
	assert (_av && (_av->type != SACC_UNDEFINED) && (_av->cnt > 0));
	assert (_ac && ((_ac->type == SACC_UNDEFINED) || (_ac->type == _av->type)));

	switch (_ac->type)
	{
		case SACC_AGGREGATE:
			if (_ac->max < _av->max)
				_ac->max = _av->max;
			if (_ac->min > _av->min)
				_ac->min = _av->min;
			_ac->sum2 += _av->sum2;
		case SACC_ACCUM:
			_ac->sum += _av->sum;
			_ac->cnt += _av->cnt;
			break;

		//
		// Данный случай подходит для любых типов переменных @a _from когда
		// переменная @a _to ещё не имеет типа или когда она имеет тип GAUGE.
		// Поэтому копируем все данные
		//
		default:
			_ac->type = _av->type;
			_ac->cnt  = _av->cnt;
			_ac->sum  = _av->sum;
			_ac->sum2 = _av->sum2;
			_ac->min  = _av->min;
			_ac->max  = _av->max;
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
	assert (_ac && (_ac->type == SACC_AGGREGATE) && (_ac->cnt > 0));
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
	*_p95 = *_avg + copysign (2.0*(*_stddev), *_avg);
	//
	// 99.7%-й процентиль (ограничение сверху по абсолютной величине)
	//
	*_p99 = *_avg + copysign (3.0*(*_stddev), *_avg);
}

//
// Определяем хэш-таблицу для хранения переменных
//
// Хэш таблица должна располагаться в непрерывной области памяти, для быстрого
// доступа к её элементам через mh_accum_slot (в основном с циклах), поэтому
// устанавливаем MH_INCREMENTAL_RESIZE в 0! В этом случае при необходимости
// добавить новые слоты в таблицу память будет перераспределяться с помощью
// функции, заданной в mh_accum_t::realloc, а не будет строится список из
// нескольких хэш-таблиц, основной и вспомогательных (shadow).
//
#define MH_STATIC 1
#define load_factor 0.55
#define mh_name _accum
#define mh_neighbors 1
#define mh_byte_map 0
#define MH_QUADRATIC_PROBING 1
#define MH_INCREMENTAL_RESIZE 0
#define mh_slot_t struct accum
#define mh_slot_key(_h, _s) ((_s)->hsh)
#define mh_hash(_h, _hsh) (_hsh)
#define mh_eq(_h, _a, _b) ((_a) == (_b))
#include <mhash.h>
#undef mh_eq
#undef mh_hash
#undef mh_slot_key
#undef mh_slot_t
#undef MH_INCREMENTAL_RESIZE
#undef MH_QUADRATIC_PROBING
#undef mh_byte_map
#undef mh_neighbors
#undef mh_name
#undef load_factor
#undef MH_STATIC

/**
 * @brief Динамический список переменных
 *
 * Время жизни списка переменных ограничено и ни один список не живёт долго,
 * поэтому опасаться слишком большого разрастания пула памяти не нужно, так
 * как он будет удалён вместе со списком. Кроме того, особенностью данного
 * списка является то, что переменные в него только добавляются, но никогда
 * не удаляются по отдельности, только всем списком целиком.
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
 * @brief Инициализация динамического списка переменных в привязке к текущей
 *        нити
 *
 * Инициализирует список переменных так, чтобы вся память распределялась в пуле
 * памяти текущей нити. Парного stat_accum_destruct_fiber не имеет, так как
 * память будет очищаться вызовом fiber_gc. Использовать stat_accum_destruct
 * для таких списков нельзя!
 */
static void
stat_accum_init_fiber (struct stat_accum* _sa)
{
	assert (fiber);
	assert (_sa && !_sa->name_pool);

	_sa->name_pool = fiber->pool;
	_sa->values.realloc = fiber_realloc;
	mh_accum_initialize (&_sa->values);
}

/**
 * @brief Инициализация динамического списка переменных
 */
static void
stat_accum_init (struct stat_accum* _sa)
{
	assert (_sa && !_sa->name_pool);

	_sa->name_pool = palloc_create_pool (g_stat_pool_cfg);

	mh_accum_initialize (&_sa->values);
}

/**
 * @brief Полное разрушение динамического списка переменных без удаления
 *        самого списка
 *
 * После вызова данной функции список можно удалять. Любое повторное
 * использование переменной возможно только после вызова stat_accum_init.
 */
static void
stat_accum_destruct (struct stat_accum* _sa)
{
	assert (_sa && _sa->name_pool && (_sa->name_pool != fiber->pool));

	mh_accum_destruct (&_sa->values);
	memset (&_sa->values, 0, sizeof (_sa->values));

	palloc_destroy_pool (_sa->name_pool);
	_sa->name_pool = NULL;
}

/**
 * @brief Создать имя для переменной в заданном списке
 */
static struct stat_name*
stat_accum_alloc_name (struct stat_accum* _sa, u64 _hsh, char const* _name, int _len)
{
	assert (_sa && (_hsh > 0) && _name && (_len > 0));

	struct stat_name* nm = palloc (_sa->name_pool, sizeof (struct stat_name) + _len + 1);

	nm->hsh = _hsh;
	nm->len = _len;
	memcpy (nm->str, _name, _len);
	nm->str[_len] = '\0';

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

	//
	// Ищем индекс заданной переменной в хэш-таблице
	//
	u32 ix = mh_accum_get (&_sa->values, _hsh);

	//
	// Если переменной с таким именем в списке ещё нет
	//
	if (ix == mh_end (&_sa->values))
	{
		//
		// Добавляем пустую переменную с заданным именем
		//
		struct accum ac;
		accum_init (&ac, stat_accum_alloc_name (_sa, _hsh, _name, _len));
		mh_accum_sput (&_sa->values, &ac, NULL);

		//
		// Ищем индекс только что созданной переменной в хэш-таблице
		//
		ix = mh_accum_get (&_sa->values, _hsh);
		assert (ix != mh_end (&_sa->values));
	}

	//
	// Возвращаем указатель на найденный слот
	//
	return mh_accum_slot (&_sa->values, ix);
}

/**
 * @brief Добавить заданную переменную в список
 */
static void
stat_accum_add_accum (struct stat_accum* _sa, const struct accum* _av)
{
	assert (_sa);
	assert (_av && _av->name && (_av->name->hsh > 0));
	assert ((_av->type != SACC_UNDEFINED) && (_av->cnt > 0));

	//
	// Получить соответствующую переменную в списке _sa
	//
	struct accum* ac = stat_accum_get_accum (_sa, _av->name->hsh, _av->name->str, _av->name->len);
	assert (ac);

	//
	// Если типы переменных не совпадают, то выводим предупреждение
	// и предыдущие данные не затираем
	//
	if ((ac->type != SACC_UNDEFINED) && (ac->type != _av->type))
	{
		say_warn ("%s: accum types doesn't match for %.*s : %d != %d", __func__,
				  _av->name->len, _av->name->str, ac->type, _av->type);
		return;
	}

	//
	// Добавляем данные из _v в ac
	//
	accum_add (ac, _av);
}

/**
 * @brief Глубина истории в количестве срезов
 */
#define NUM_RECORDS 5

/**
 * @brief Блок переменных для сбора статистики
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
	stat_callback cb;

	/**
	 * @brief Пользовательские данные для вызова пользовательской функции
	 */
	void* cbdata;

	/**
	 * @brief Динамический список переменных
	 */
	struct stat_accum dynamic_names;

	/**
	 * @brief Статический список переменных
	 */
	struct
	{
		/**
		 * @brief Указатель на предварительно созданный массив переменных
		 */
		struct accum* v;

		/**
		 * @brief Число переменных в массиве
		 */
		int n;
	} static_names;

	/**
	 * @brief История срезов переменных блока
	 *
	 * Перед занесением в историю списки динамических и статических переменных
	 * объединяются в общий динамический список.
	 */
	struct stat_accum records[NUM_RECORDS];

	/**
	 * @brief Время выполнения каждого среза в истории
	 *
	 * +1 - время выполнения среза до наиболее старого среза в истории или
	 * время создания блока переменных. Нужно, чтобы корректно посчитать
	 * период сбора данных для каждого среза.
	 */
	ev_tstamp recordt[NUM_RECORDS + 1];

	/**
	 * @brief Число актуальных срезов в истории
	 */
	int recordsn;

	/**
	 * @brief Для актуальных блоков -2, для последнего свободного блока в
	 *        списке -1, для остальных свободных блоков индекс следующего
	 *        свободного блока в списке
	 */
	int next_free;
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

/**
 * @brief Собрать в заданный список переменные из истории
 */
static void
stat_base_collect (struct stat_accum* _sa, struct stat_base* _sb)
{
	assert (_sa);
	assert (_sb && _sb->name && (_sb->next_free == -2));

	//
	// Объединяем историю в один список переменных. Объединение делаем с конца
	// истории, чтобы для GAUGE переменных остались только самые "свежие"
	// значения. При этом если GAUGE переменная начиная с какого-то момента
	// больше не регистрируется, то она будет отображаться, пока не выйдет за
	// пределы истории
	//
	// Для остальных типов переменных без разницы как их объединять, поэтому
	// объединяем их так же
	//
	for (int i = _sb->recordsn - 1; i >= 0; --i)
	{
 		mh_foreach (_accum, &_sb->records[i].values, ix)
			stat_accum_add_accum (_sa, mh_accum_slot (&_sb->records[i].values, ix));
	}
}

#if CFG_graphite_addr
#include <graphite.h>

/**
 * @brief Отправить список переменных в Графит с заданным префиксом
 */
static void
stat_accum_gsend (const char* _base, ev_tstamp _dtime, struct stat_accum* _sa)
{
	assert (_base);
	assert (_sa);

	//
	// Для заданного списка переменных
	//
	mh_foreach (_accum, &_sa->values, ix)
	{
		struct accum* av = mh_accum_slot (&_sa->values, ix);
		assert (av->name && (av->type != SACC_UNDEFINED) && (av->cnt > 0));

		if (av->type == SACC_ACCUM)
		{
			//
			// Отправляем среднюю сумму параметра в секунду
			//
			graphite_send2 (_base, av->name->str, av->sum/_dtime);
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &stddev, &p68, &p95, &p99);

			//
			// Отправляем полные данные, на основе которых делается расчёт
			// Нужно учитывать, что это данные за NUM_RECORDS секундное
			// окно, которое сдвигается на секунду за раз. То есть расчёт
			// идёт по перекрывающимся окнам данных, поэтому эти данные
			// нужны больше для контроля самого расчёте, нежели для контроля
			// параметра
			//
			graphite_send3 (_base, av->name->str, "cnt" , av->cnt);
			graphite_send3 (_base, av->name->str, "sum" , av->sum);
			graphite_send3 (_base, av->name->str, "sum2", av->sum2);
			graphite_send3 (_base, av->name->str, "min" , av->min);
			graphite_send3 (_base, av->name->str, "max" , av->max);

			//
			// Отправляем основные характеристики, которые описывают данный
			// параметр. На основе этих и последующих данных должен выполняться
			// контроль параметра администраторами
			//
			graphite_send3 (_base, av->name->str, "cntps", av->cnt/_dtime);
			graphite_send3 (_base, av->name->str, "sumps", av->sum/_dtime);
			graphite_send3 (_base, av->name->str, "avg"  , avg);
			graphite_send3 (_base, av->name->str, "dev"  , stddev);
			graphite_send3 (_base, av->name->str, "p68"  , p68);
			graphite_send3 (_base, av->name->str, "p95"  , p95);
			graphite_send3 (_base, av->name->str, "p99"  , p99);
		}
		else if (av->type == SACC_GAUGE)
		{
			//
			// Для GAUGE cnt всегда равен 1, так что отправляем единственный
			// существенный параметр
			//
			graphite_send2 (_base, av->name->str, av->sum);
		}
	}
}

/**
 * @brief Отправить в Графит статистику, собранную в блоке
 *
 * Данная функция запускается в рамках нити обработки событий (sched), которая
 * имеет собственный пул памяти и который чистится каждый раз после завершения
 * очередного цикла обработки событий, так что можно пользоваться fiber->pool
 * так же, как и для любой другой нити.
 */
static void
stat_base_gsend (struct stat_base* _sb)
{
	assert (_sb && _sb->name && (_sb->next_free == -2) && (_sb->recordsn > 0));

	//
	// Если нет соединения с Графитом, то ничего не делаем
	//
	if (!graphite_is_active ())
		return;

	//
	// Если история ещё не заполнена полностью, то ничего не отправляем,
	// сначала нужно дождаться, пока накопится окно данных
	//
	if (_sb->recordsn < nelem (_sb->records))
		return;

	//
	// Период сбора статистики в блоке
	//
	ev_tstamp dtime = _sb->recordt[0] - _sb->recordt[_sb->recordsn];

	//
	// Собираем переменные из истории в один список
	//
	struct stat_accum sa = { .name_pool = NULL };
	stat_accum_init_fiber (&sa);
	stat_base_collect (&sa, _sb);

	//
	// Отправляем переменные блока в Графит
	//
	stat_accum_gsend (_sb->name, dtime, &sa);
}
#endif

/**
 * @brief Размер блока для обработки статистики
 */
#define STAT_BLOCK_SIZE 10

/**
 * @brief Функция нарезки статистических данных на периоды и заполнения
 *        истории
 */
static void
stat_shift_next (ev_timer* _w _unused_, int _revents _unused_)
{
	//
	// Начало текущего блока для обработки
	//
	static int g_base = 0;

	//
	// Начало очередного прохода по всей статистике
	//
	static ev_tstamp g_bstart = 0.0;

	//
	// Если это начало очередного прохода по статистике
	//
	if ((g_bstart > 0.0) && (g_base == 0))
	{
		//
		// Если с начала предыдущего прохода прошло меньше времени чем
		// минимальный период между проходами, то ничего не делаем
		//
		if ((ev_now () - g_bstart) < cfg.stat_collect_interval)
			return;
	}

	//
	// Отмечаем время начала очередного прохода
	//
	if (g_base == 0)
		g_bstart = ev_now ();

	//
	// Обрабатываем статистику по 10 блоков за раз
	//
	say_debug ("%s: block %i/%i", __func__, g_base, g_stat_basen);
	for (int base = 0; (base < STAT_BLOCK_SIZE) && ((g_base + base) < g_stat_basen); ++base)
	{
		//
		// Отбираем только активные блоки
		//
		struct stat_base* sb = &g_stat_bases[g_base + base];
		if (!sb->name || (sb->next_free != -2))
			continue;

		//
		// Перед выполнением среза вызываем пользовательскую функцию для
		// занесения данных в блок переменных
		//
		if (sb->cb)
			sb->cb (g_base + base, sb->cbdata);

		//
		// Перемещаем все статические переменные блока в динамический список.
		// Данные в них будут накапливаться заново
		//
		for (int i = 0; i < sb->static_names.n; ++i)
		{
			struct accum* av = &sb->static_names.v[i];
			if (!av->name || (av->type == SACC_UNDEFINED))
				continue;

			stat_accum_add_accum (&sb->dynamic_names, av);
			accum_reset (av);
		}

		//
		// Удаляем последний срез статистических данных из истории и сдвигаем
		// историю вправо вместе с временнЫми отметками
		//
		stat_accum_destruct (&sb->records[nelem (sb->records) - 1]);
		for (int i = nelem (sb->records) - 1; i > 0; --i)
			sb->records[i] = sb->records[i - 1];
		for (int i = nelem (sb->recordt) - 1; i > 0; --i)
			sb->recordt[i] = sb->recordt[i - 1];

		//
		// Перемещаем динамический список переменных блока в историю и отмечаем
		// время его создания
		//
		sb->records[0] = sb->dynamic_names;
		sb->recordt[0] = ev_now ();
		//
		// Текущая глубина истории для блока
		//
		sb->recordsn = MIN (sb->recordsn + 1, nelem (sb->records));

		//
		// Очищаем динамический список переменных блока
		//
		// Без использования stat_accum_destruct, так как данные из этого списка
		// переехали в историю и будут очищены, когда выйдут за пределы глубины
		// истории
		//
		memset (&sb->dynamic_names, 0, sizeof (sb->dynamic_names));
		stat_accum_init (&sb->dynamic_names);

#ifdef CFG_graphite_addr
		//
		// Отправляем статистику в Графит
		//
		stat_base_gsend (sb);
#endif
	}

	//
	// Смещаемся на следующий блок
	//
	g_base += STAT_BLOCK_SIZE;
	if (g_base >= g_stat_basen)
		g_base = 0;
}

/**
 * @brief Сравнить два блока по их именам
 */
static int
qsort_stat_base_compare (const void* _a, const void* _b)
{
	assert (_a && _b);

	const struct stat_base* a = *(const struct stat_base**)_a;
	const struct stat_base* b = *(const struct stat_base**)_b;

	assert (a && a->name && (a->next_free == -2));
	assert (b && b->name && (b->next_free == -2));
	return strcmp (a->name, b->name);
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
	assert (_a && _b);

	const struct accum* a = *(struct accum**)_a;
	const struct accum* b = *(struct accum**)_b;

	assert (a && a->name && (a->name->len > 0));
	assert (b && b->name && (b->name->len > 0));
	return strcmp (a->name->str, b->name->str);
}

/**
 * @brief Пробел или запятая в зависимости от значения заданной переменной
 *        и её сброс
 */
#define COMMA(_first) (({bool f = (_first); (_first) = false; f;}) ? " " : ", ")

/**
 * @brief Вывод списка переменных в заданный буфер
 */
static void
stat_accum_info (struct tbuf* _out, u8 _indent, u8 _fmt, ev_tstamp _dtime, struct stat_accum* _sa)
{
	assert (_sa);
	assert (_out);

	//
	// Количество переменных
	//
	int accumn = mh_size (&_sa->values);

	//
	// Массив указателей на собранные переменные
	//
	struct accum** accums = palloc (fiber->pool, accumn*sizeof (struct accum*));

	//
	// Разбираем переменные из списка в массив
	//
	struct accum** avp = accums;
	mh_foreach (_accum, &_sa->values, ix)
		*(avp++) = mh_accum_slot (&_sa->values, ix);

	//
	// Упорядочиваем переменные по именам
	//
	qsort (accums, accumn, sizeof (struct accums*), qsort_accum_compare);

	//
	// Выводим отсортированные переменные в буфер
	//
	for (avp = accums; avp < (accums + accumn); ++avp)
	{
		struct accum* av = *avp;
		assert ((av->type != SACC_UNDEFINED) && (av->cnt > 0));

		if (av->type == SACC_ACCUM)
		{
			if (_fmt == IFMT_YAML)
				tbuf_printf (_out, "%s%.*s: {cnt: %"PRIu32", sum: %.3f, cntps: %.3f, sumps: %.3f}"CRLF,
							 indent (_indent, _fmt), av->name->len, av->name->str,
							 av->cnt, av->sum, av->cnt/_dtime, av->sum/_dtime);
			else
				tbuf_printf (_out, "STAT %s%.*s {cnt: %"PRIu32", sum: %.3f, cntps: %.3f, sumps: %.3f}"CRLF,
							 indent (_indent, _fmt), av->name->len, av->name->str,
							 av->cnt, av->sum, av->cnt/_dtime, av->sum/_dtime);
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &stddev, &p68, &p95, &p99);

			if (_fmt == IFMT_YAML)
				tbuf_printf (_out, "%s%.*s: {cnt: %"PRIu32", sum: %.3f, sum2: %.3f, min: %.3f, max: %.3f, "
											"avg: %.3f, dev: %.3f, p68: %.3f, p95: %.3f, p99: %.3f, "
											"cntps: %.3f, sumps: %.3f}"CRLF,
							 indent (_indent, _fmt), av->name->len, av->name->str, av->cnt, av->sum, av->sum2,
							 av->min, av->max, avg, stddev, p68, p95, p99, av->cnt/_dtime, av->sum/_dtime);
			else
				tbuf_printf (_out, "STAT %s%.*s {cnt: %"PRIu32", sum: %.3f, sum2: %.3f, min: %.3f, "
								   "max: %.3f, avg: %.3f, dev: %.3f, p68: %.3f, p95: %.3f, p99: %.3f, "
								   "cntps: %.3f, sumps: %.3f}"CRLF,
							 indent (_indent, _fmt), av->name->len, av->name->str, av->cnt, av->sum, av->sum2,
							 av->min, av->max, avg, stddev, p68, p95, p99, av->cnt/_dtime, av->sum/_dtime);
		}
		else
		{
			if (_fmt == IFMT_YAML)
				tbuf_printf (_out, "%s%.*s: %.3f"CRLF, indent (_indent, _fmt), av->name->len, av->name->str, av->sum);
			else
				tbuf_printf (_out, "STAT %s%.*s %.3f"CRLF, indent (_indent, _fmt), av->name->len, av->name->str, av->sum);
		}
	}
}

void
stat_info (struct tbuf* _out, u8 _ind, u8 _fmt, const char* _pfx)
{
	//
	// Полная длина префикса (вместе с служебным символом '*')
	//
	int  pfxlen = (_pfx) ? strlen (_pfx) : 0;

	//
	// Отбирать блоки по префиксу или полному совпадению
	//
	bool exact = false;

	//
	// Корректируем длину префикса и условие выборки в зависимости от
	// наличия символа '*' в конце префикаса
	//
	if (pfxlen > 0)
	{
		exact = _pfx[pfxlen - 1] != '*';
		if (!exact)
			pfxlen -= 1;
	}

	//
	// Распределяем память сразу под максимально возможное количество блоков
	//
	struct stat_base** bases = palloc (fiber->pool, g_stat_basen*sizeof (struct stat_base*));
	//
	// Заносим актуальные блоки с историей в этот список с подсчётом их
	// количества
	//
	int basen = 0;
	for (int i = 0; i < g_stat_basen; ++i)
	{
		if (g_stat_bases[i].name && (g_stat_bases[i].next_free == -2) && (g_stat_bases[i].recordsn > 0))
			bases[basen++] = &g_stat_bases[i];
	}

	//
	// Упорядочиваем блоки по именам
	//
	qsort (bases, basen, sizeof (struct stat_base*), qsort_stat_base_compare);

	//
	// Имя предыдущего блока
	//
	const char* name_before = NULL;
	//
	// Начинаем вывод статистики
	//
	if (_fmt == IFMT_YAML)
		tbuf_printf (_out, "%sstatistics:"CRLF, indent (_ind, _fmt));
	else
		tbuf_printf (_out, "STAT %s[statistics]"CRLF, indent (_ind, _fmt));
	for (int i = 0; i < basen; ++i)
	{
		struct stat_base* sb = bases[i];

		//
		// Пропускаем невалидные блоки
		//
		if (!sb->name || (sb->next_free != -2))
			continue;

		//
		// Пропускаем блоки, имя которых не соответствует заданному префиксу
		//
		if (pfxlen > 0)
		{
			if (exact)
			{
				if (strcasecmp (_pfx, sb->name) != 0)
					continue;
			}
			else
			{
				if ((strlen (sb->name) < pfxlen) || (strncasecmp (_pfx, sb->name, pfxlen) != 0))
					continue;
			}
		}

		//
		// Если история ещё не заполнена полностью, то ничего не отправляем,
		// сначала нужно дождаться, пока накопится окно данных
		//
		if (sb->recordsn < nelem (sb->records))
			continue;

		//
		// Период сбора статистики в блоке
		//
		ev_tstamp dtime = sb->recordt[0] - sb->recordt[sb->recordsn];

		//
		// Собираем переменные из истории в один список
		//
		struct stat_accum sa = { .name_pool = NULL };
		stat_accum_init_fiber (&sa);
		stat_base_collect (&sa, sb);

		//
		// Выводим заголовок блока, если он не совпадает с выведенным ранее
		//
		// Таким образом происходит объединение переменных блоков с одинаковыми
		// именами в выводе, но без объединения переменных!
		//
		if (!name_before || (strcmp (sb->name, name_before) != 0))
		{
			if (_fmt == IFMT_YAML)
				tbuf_printf (_out, "%s%s:"CRLF, indent (_ind + 1, _fmt), sb->name);
			else
				tbuf_printf (_out, "STAT %s[%s]"CRLF, indent (_ind + 1, _fmt), sb->name);
		}

		//
		// Выводим переменные блока
		//
		stat_accum_info (_out, _ind + 2, _fmt, dtime, &sa);

		//
		// Запоминаем имя выведенного блока
		//
		name_before = sb->name;

		//
		// Выводим не более 10 блоков за раз
		//
		if (i >= STAT_BLOCK_SIZE)
		{
			say_warn ("%s: no more than %i stat block can be shown at once", __func__, STAT_BLOCK_SIZE);
			break;
		}
	}
}

int
stat_register_any (char const* _bname, stat_callback _cb, void* _cbdata,
				   char const* const* _vnames, size_t _vcount)
{
	assert (_bname);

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
		// Блоки статистики это не слишком активно распределяемый ресурс,
		// поэтому используем менее агрессивную арифметическую прогрессию
		// каждый раз добавляя место под 16 новых блоков
		//
		g_stat_basen += 16;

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
	struct stat_base* sb = &g_stat_bases[n];
	g_stat_free = sb->next_free;

	//
	// Помечаем блок как используемый
	//
	sb->next_free = -2;

	//
	// Имя и пользовательская функция
	//
	sb->name   = xstrdup (_bname);
	sb->cb     = _cb;
	sb->cbdata = _cbdata;

	//
	// Инициализируем место под хранение динамических переменных
	//
	stat_accum_init (&sb->dynamic_names);

	//
	// Для статических переменных создаём специальный массив, который
	// максимально ускорит сбор статистики
	//
	assert (!sb->static_names.v && (sb->static_names.n == 0));
	if (_vcount > 0)
	{
		sb->static_names.v = xcalloc (_vcount, sizeof (struct accum));
		sb->static_names.n = _vcount;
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
			struct accum* v = &sb->static_names.v[i];
			accum_init (v, stat_malloc_name (_vnames[i], strlen (_vnames[i])));
		}
	}

	//
	// Инициализируем историю
	//
	for (int i = 0; i < nelem (sb->records); ++i)
		stat_accum_init (&sb->records[i]);
	sb->recordsn = 0;
	//
	// Отмечаем время начала сбора данных
	//
	sb->recordt[0] = ev_now ();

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
	struct stat_base* sb = &g_stat_bases[_base];
	//
	// Проверяем валидность памяти блока
	//
	assert (sb->name && (sb->next_free == -2));

	//
	// Удаляем имя блока из памяти
	//
	free ((void*)sb->name);
	sb->name = NULL;

	//
	// Очищаем данные для вызова пользовательской функции
	//
	sb->cb     = NULL;
	sb->cbdata = NULL;
	//
	// Разрушаем динамический список переменных
	//
	stat_accum_destruct (&sb->dynamic_names);
	//
	// Разрушаем статический список переменные
	//
	for (int i = 0; i < sb->static_names.n; ++i)
		free ((void*)sb->static_names.v[i].name);
	free (sb->static_names.v);
	sb->static_names.v = NULL;
	sb->static_names.n = 0;
	//
	// Разрушаем историю срезов
	//
	for (int i = 0; i < nelem (sb->records); ++i)
		stat_accum_destruct (&sb->records[i]);
	sb->recordsn = 0;

	//
	// Помещаем заданный блок статистики в начало списка свободных
	// блоков. Это автоматически пометит блок как неиспользуемый
	//
	sb->next_free = g_stat_free;
	g_stat_free   = _base;
}

int
stat_register_callback (const char* _bname, stat_callback _cb, void* _cbdata)
{
	return stat_register_any (_bname, _cb, _cbdata, NULL, 0);
}

int
stat_register_named (const char* _bname)
{
	return stat_register_any (_bname, NULL, NULL, NULL, 0);
}

int
stat_register_static (const char* _bname, const char* const* _vnames, size_t _vcount)
{
	return stat_register_any (_bname, NULL, NULL, _vnames, _vcount);
}

void
stat_sum_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_sum (ac, _value);
}

void
stat_gauge_named (int _base, char const * _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_gauge (ac, _value);
}

void
stat_aggregate_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_aggregate (ac, _value);
}

void
stat_sum_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_sum (ac, _value);
}

void
stat_gauge_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_gauge (ac, _value);
}

void
stat_aggregate_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, _name->hsh,
											 _name->str, _name->len);
	accum_aggregate (ac, _value);
}

void
stat_sum_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	accum_sum (&sb->static_names.v[_name], _value);
}

void
stat_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	accum_gauge (&sb->static_names.v[_name], _value);
}

void
stat_aggregate_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	accum_aggregate (&sb->static_names.v[_name], _value);
}

void
stat_report_sum (int _base, const char* _name, int _len, u32 _cnt, double _sum)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_reset (ac);

	ac->type = SACC_ACCUM;
	ac->cnt  = _cnt;
	ac->sum  = _sum;
}

void
stat_report_gauge (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_reset (ac);

	ac->type = SACC_GAUGE;
	ac->cnt  = 1;
	ac->sum  = _value;
}

void
stat_report_aggregate (int _base, const char* _name, int _len, u32 _cnt, double _sum, double _sum2, double _min, double _max)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&sb->dynamic_names, hsh, _name, _len);
	accum_reset (ac);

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

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	struct accum* ac = &sb->static_names.v[_name];
	accum_reset (ac);

	ac->type = SACC_ACCUM;
	ac->cnt  = _cnt;
	ac->sum  = _sum;
}

void
stat_report_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	struct accum* ac = &sb->static_names.v[_name];
	accum_reset (ac);

	ac->type = SACC_GAUGE;
	ac->cnt  = 1;
	ac->sum  = _value;
}

void
stat_report_aggregate_static (int _base, int _name, u32 _cnt, double _sum, double _sum2, double _min, double _max)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->static_names.n));

	struct accum* ac = &sb->static_names.v[_name];
	accum_reset (ac);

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

#if CFG_lua_path
void
stat_lua_callback (int _base, void* _data _unused_)
{
	//
	// Вызываем LUA-функцию stat._report для записи данных в блок переменных
	// с передачей её параметра @a _base
	//
	lua_State* L = fiber->L;
	int top = lua_gettop (L);
	luaO_pushtraceback (L);
	lua_getglobal (L, "stat");
	lua_getfield (L, -1, "__get_current__");
	lua_pushinteger (L, _base);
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
	//
	// Проверяем корректность интервала сбора статистики
	//
	if (cfg.stat_collect_interval < 1.0)
		panic ("%s: stat_collect_interval can't be less than 1 second", __func__);

	//
	// Запускаем обработку статистики
	//
	static ev_timer g_stat_shift_next;
	ev_timer_init (&g_stat_shift_next, stat_shift_next, 0.5, 0.5);
	ev_timer_start (&g_stat_shift_next);

#if CFG_lua_path
	//
	// Загружаем в LUA-машину модуль статистики (src-lua/stat.lua)
	//
	luaO_require_or_panic ("stat", true, NULL);
#endif
}

register_source ()
