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
	*_p95 = *_avg + copysign (2*(*_stddev), *_avg);
	//
	// 99.7%-й процентиль (ограничение сверху по абсолютной величине)
	//
	*_p99 = *_avg + copysign (3*(*_stddev), *_avg);
}

//
// Определяем хэш-таблицу для хранения переменных
//
// Хэш таблица должна располагаться в непрерывной области памяти, для
// быстрого доступа к её элементам через mh_accum_slot, поэтому устанавливаем
// MH_INCREMENTAL_RESIZE в 0! В этом случае при необходимости добавить новые
// слоты в таблицу память будет перераспределяться с помощью функции, заданной
// в mh_accum_t::realloc, а не будет строится список из нескольких хэш-таблиц,
// основной и вспомогательных (shadow).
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
	assert (_sa && _sa->name_pool);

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
 * @brief Аналог оператора @a _sa += @a _sv
 */
static void
stat_accum_add (struct stat_accum* _sa, struct stat_accum* _sv)
{
	mh_foreach (_accum, &_sv->values, ix)
		stat_accum_add_accum (_sa, mh_accum_slot (&_sv->values, ix));
}

/**
 * @brief Глубина истории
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
	stat_get_current_callback cb;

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

#if CFG_graphite_addr
#import <graphite.h>

/**
 * @brief Отправить свежий срез из истории блока в Графит
 *
 * Поскольку мы не отправляем в Графит период времени, за который были собраны
 * данные, то во избежании всплесков на графиках отправляем всегда данные,
 * которые были накоплены за период выполнения одного среза (1 секунда). Это
 * гарантирует относительную плавность изменения всех величин на графиках,
 * включая накопительные суммы даже в случае пропадания связи с Графитом и
 * его восстановления. Просто на графиках будут пропуски за то время, пока
 * связи не было.
 */
static void
stat_base_send_to_graphite (struct stat_base* _sb)
{
	assert (_sb && _sb->name && (_sb->next_free == -2) && (_sb->recordsn > 0));

	//
	// Если нет соединения с Графитом, то ничего не делаем
	//
	if (graphite_sock < 0)
		return;

	//
	// Период сбора данных для свежего среза истории
	//
	ev_tstamp dtime = _sb->recordt[0] - _sb->recordt[1];
	//
	// Если прошло слишком мало времени, то ничего не отправляем
	//
	// Такое возможно для свежесозданных блоков, срез для которых собирался
	// слишком мало времени. Такие срезы в Графит не отправляем
	//
	if (dtime < 0.8)
		return;

	//
	// Для свежего среза истории
	//
	mh_foreach (_accum, &_sb->records[0].values, ix)
	{
		struct accum* av = mh_accum_slot (&_sb->records[0].values, ix);
		assert (av->name && (av->type != SACC_UNDEFINED) && (av->cnt > 0));

		if (av->type == SACC_ACCUM)
		{
			//
			// Оправляем единственный параметр, так как с учётом того, что
			// в Графит отправляются данные, собранные в течении секунды, то
			// sum показывает сумму в секунду. Ну а число измерений в секунду
			// не слишком полезный параметр, так что не забиваем трафик
			//
			graphite_send2 (_sb->name, av->name->str, av->sum);
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &stddev, &p68, &p95, &p99);

			//
			// Отправляем базовые параметры случайной величины
			//
			// cnt_rps и sum_rps отправляются для совместимости. Поскольку
			// мы отправляем данные, собранные за секунду, то они равны cnt
			// и sum соответственно
			//
			graphite_send3 (_sb->name, av->name->str, "cnt"    , av->cnt);
			graphite_send3 (_sb->name, av->name->str, "sum"    , av->sum);
			graphite_send3 (_sb->name, av->name->str, "min"    , av->min);
			graphite_send3 (_sb->name, av->name->str, "max"    , av->max);
			graphite_send3 (_sb->name, av->name->str, "cnt_rps", av->cnt);
			graphite_send3 (_sb->name, av->name->str, "sum_rps", av->sum);
			graphite_send3 (_sb->name, av->name->str, "avg"    , avg);
			graphite_send3 (_sb->name, av->name->str, "dev"    , stddev);

			//
			// В качестве процентилей отправляем несколько завышенные
			// значения для нормального распределения, но хуже точно
			// не будет. Вычисление перцентелей в предыдущей версии
			// на основе гистограммы тоже было далеко от точности
			//
			graphite_send3 (_sb->name, av->name->str, "p50", p68);
			graphite_send3 (_sb->name, av->name->str, "p90", p95);
			graphite_send3 (_sb->name, av->name->str, "p99", p99);
		}
		else if (av->type == SACC_GAUGE)
		{
			//
			// Для GAUGE cnt всегда равен 1, так что отправляем единственный
			// существенный параметр
			//
			graphite_send2 (_sb->name, av->name->str, av->sum);
		}
	}
}
#endif

/**
 * @brief Функция нарезки статистических данных на периоды
 */
static void
stat_shift_all (ev_periodic* _w _unused_, int _revents _unused_)
{
	//
	// Для всех блоков
	//
	for (int base = 0; base < g_stat_basen; ++base)
	{
		//
		// Текущий блок
		//
		struct stat_base* sb = &g_stat_bases[base];

		//
		// Пропускаем все свободные блоки
		//
		if (!sb->name || (sb->next_free != -2))
			continue;

		//
		// Перед выполнением среза вызываем пользовательскую функцию для
		// переноса данных
		//
		if (sb->cb)
			sb->cb (base, sb->cbdata);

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
		sb->recordsn   = MIN (sb->recordsn + 1, nelem (sb->records));

		//
		// Очищаем динамический список переменных блока
		//
		// Без использования stat_accum_destruct, так как данные из этого
		// списка переехали в историю
		//
		memset (&sb->dynamic_names, 0, sizeof (sb->dynamic_names));
		stat_accum_init (&sb->dynamic_names);

#ifdef CFG_graphite_addr
		//
		// Отправляем свежий срез данных блока в Графит
		//
		stat_base_send_to_graphite (sb);
#endif
	}

#ifdef CFG_graphite_addr
	//
	// Отправляем накопленные в буфере, но ещё не отправленные данные в
	// Графит
	//
	graphite_flush_now ();
#endif
}

/**
 * @brief Сравнить два блока по их именам
 */
static int
qsort_stat_base_compare (const void* _a, const void* _b)
{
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
 * @brief Вывод списка переменных в заданный буфер
 */
static void
stat_accum_print (struct stat_accum* _sa, ev_tstamp _dtime, struct tbuf* _out)
{
	//
	// Количество переменных
	//
	int accumn = mh_size (&_sa->values);

	//
	// Массив указателей на собранные переменные
	//
	struct accum** accums = p0alloc (fiber->pool, accumn*sizeof (struct accum*));

	//
	// Разбираем переменные из списка в массив
	//
	struct accum** avp = accums;
	mh_foreach (_accum, &_sa->values, k)
		*(avp++) = mh_accum_slot (&_sa->values, k);

	//
	// Упорядочиваем переменные по именам
	//
	qsort (accums, accumn, sizeof (struct accums*), qsort_accum_compare);

	//
	// Выводим отсортированные переменные в буфер
	//
	// Для имён переменных используем общий буфер, чтобы минимизировать
	// перераспределение памяти
	//
	struct tbuf name = TBUF (NULL, 0, fiber->pool);
	for (avp = accums; avp < (accums + accumn); ++avp)
	{
		struct accum* av = *avp;
		assert ((av->type != SACC_UNDEFINED) && (av->cnt > 0));

		//
		// Добавляем двоеточие к имени переменной, чтобы при выводе выровнять
		// его вместе с двоеточием
		//
		tbuf_printf (&name, "%.*s:", av->name->len, av->name->str);

		if (av->type == SACC_ACCUM)
		{
			//
			// Среднее количество измерений в секунду
			//
			double cntps = (double)av->cnt/_dtime;
			//
			// Средняя сумма значений в секунду
			//
			double sumps = (double)av->sum/_dtime;

			tbuf_printf(_out, "  %-25.*s {", tbuf_len (&name), (char*)name.ptr);

			bool first = true;
			tbuf_printf (_out, "%scnt: %"PRIu32, COMMA (first), av->cnt);
			tbuf_printf (_out, "%ssum: %.3f"   , COMMA (first), av->sum);
			tbuf_printf (_out, "%scntps: %.3f" , COMMA (first), cntps);
			tbuf_printf (_out, "%ssumps: %.3f" , COMMA (first), sumps);

			tbuf_printf (_out, " }\r\n");
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики распределения случайной величины
			//
			double avg, stddev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &stddev, &p68, &p95, &p99);

			//
			// Среднее количество измерений в секунду
			//
			double cntps = (double)av->cnt/_dtime;
			//
			// Средняя сумма значений в секунду
			//
			double sumps = av->sum/_dtime;

			tbuf_printf (_out, "  %-25.*s {", tbuf_len(&name), (char*)name.ptr);

			bool first = true;
			tbuf_printf (_out, "%scnt: %"PRIu32, COMMA (first), av->cnt);
			tbuf_printf (_out, "%ssum: %.3f"   , COMMA (first), av->sum);
			tbuf_printf (_out, "%smin: %.3f"   , COMMA (first), av->min);
			tbuf_printf (_out, "%smax: %.3f"   , COMMA (first), av->max);
			tbuf_printf (_out, "%savg: %.3f"   , COMMA (first), avg);
			tbuf_printf (_out, "%sdev: %.3f"   , COMMA (first), stddev);
			tbuf_printf (_out, "%sp68: %.3f"   , COMMA (first), p68);
			tbuf_printf (_out, "%sp95: %.3f"   , COMMA (first), p95);
			tbuf_printf (_out, "%sp99: %.3f"   , COMMA (first), p99);
			tbuf_printf (_out, "%scntps: %.3f" , COMMA (first), cntps);
			tbuf_printf (_out, "%ssumps: %.3f" , COMMA (first), sumps);

			tbuf_printf (_out, " }\r\n");
		}
		else
		{
			tbuf_printf (_out, "  %-25.*s %.3f\r\n", tbuf_len (&name), (char*)name.ptr, av->sum);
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
fiber_realloc (void* _op, size_t _ns)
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
stat_print (struct tbuf* _out)
{
	//
	// Распределяем память сразу под максимальное количество блоков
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
	// Идём по отсортированному списку блоков
	//
	for (int i = 0; i < basen; ++i)
	{
		struct stat_base* sb = bases[i];

		//
		// Период сбора статистики в блоке
		//
		ev_tstamp dtime = sb->recordt[0] - sb->recordt[sb->recordsn];

		//
		// Список, в который будем собирать переменные за всю имеющуюся в
		// блоке историю. Чистить его потом не надо, так как вся память
		// распредяется в пуле памяти нити и будет освобождена в fiber_gc
		//
		struct stat_accum sa;
		sa.name_pool = fiber->pool;
		sa.values.realloc = fiber_realloc;
		mh_accum_initialize (&sa.values);

		//
		// Объединяем историю в один список переменных начиная с конца, чтобы
		// для SACC_GAUGE в качестве результата осталось самое новое значение.
		// Для других типов переменных порядок объединения не существеннен
		//
		for (int j = sb->recordsn - 1; j >= 0; --j)
			stat_accum_add (&sa, &sb->records[j]);

		//
		// Выводим заголовок блока, если он не совпадает с выведенным ранее
		//
		// Таким образом происходит объединение переменных блоков с одинаковыми
		// именами в выводе, но без объединения переменных!
		//
		if (!name_before || (strcmp (sb->name, name_before) != 0))
		{
			if (strcmp (sb->name, "stat") == 0)
				tbuf_printf (_out, "statistics:\r\n");
			else
				tbuf_printf (_out, "statistics@%s:\r\n", sb->name);
		}

		//
		// Выводим переменные блока
		//
		stat_accum_print (&sa, dtime, _out);

		//
		// Запоминаем имя выведенного блока
		//
		name_before = sb->name;
	}
}

int
stat_register_any (char const* _bname, stat_get_current_callback _cb, void* _cbdata,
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
stat_register_callback (const char* _bname, stat_get_current_callback _cb, void* _cbdata)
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

	struct accum* ac = &sb->static_names.v[_name];
	accum_aggregate (ac, _value);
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
	double curtime = get_current_time ();
	if (curtime == 0)
		return;

	if (getrusage (RUSAGE_SELF, &g_prevusage) != 0)
		return;

	g_prevtime = curtime;
	g_prevuser = timeval2double (&g_prevusage.ru_utime);
	g_prevsys  = timeval2double (&g_prevusage.ru_stime);

	stat_register_any ("sys", stat_cpu_usage_cb, NULL, g_cpu_stat_names, nelem (g_cpu_stat_names));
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
	lua_getfield (L, -1, "_report");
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
	// Запускаем нарезку статистики на периоды в конце (offset = 0.999) каждой
	// секунды (interval = 1.0) системного времени в течении всего времени
	// работы программы. То есть функция stat_shift_all будет запускаться
	// в моменты времени, например, 10:00:00.999, 10:00:01.999 ... 12:43:52.999
	// и так далее. При этом время рассчитывается не относительно предыдущего
	// момента срабатывания, как это делает таймер, а в привязке к системным
	// часам, поэтому отсутствует смещение по шкале времени
	//
	static ev_periodic g_stat_shift_all_periodic;
	ev_periodic_init (&g_stat_shift_all_periodic, stat_shift_all, 0.999, 1.0, 0);
	ev_periodic_start (&g_stat_shift_all_periodic);

	//
	// Запускаем сбор данных об использовании системы
	//
	stat_cpu_usage_init ();

#if CFG_lua_path
	//
	// Загружаем в LUA-модуль статистики (src-lua/stat.lua)
	//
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
