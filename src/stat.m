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
#include <ctype.h>
#include <time.h>
#include <math.h>

#include <palloc.h>
#include <fiber.h>
#include <say.h>

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#include <stat.h>

/**
 * @brief Имя переменной с рассчитанным для неё хэш-значением и длиной
 */
struct stat_name
{
	u64 hsh;
	int len;
	char str[0];
};

struct stat_name*
stat_name_alloc (u64 _hsh, const char* _name, int _len)
{
	assert (_name && (_len > 0));

	if (!_hsh)
		_hsh = hash_name (_name, _len);

	struct stat_name* nm = xmalloc (sizeof (struct stat_name) + _len + 1);
	nm->hsh = _hsh;
	nm->len = _len;
	memcpy (nm->str, _name, _len);
	nm->str[_len] = '\0';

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
	 */
	u64 hsh;

	/**
	 * @brief Имя переменной
	 *
	 * Храним его вместе с переменной для того, чтобы когда оно понадобится
	 * всегда было под рукой без дополнительных усилий.
	 *
	 * При этом хэш-таблица памятью под @a name никак не управляет, для неё
	 * указатель на строку это всего лишь часть слота. Поэтому управление
	 * памятью под @a name необходимо реализовывать отдельно.
	 */
	struct stat_name* name;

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

//
// Определяем хэш-таблицу для хранения статистических переменных
//
// Таблицы под переменные всегда небольшие поэтому INCREMENTAL_RESIZE
// отключаем
//
// Чтобы пока не заморачиваться с отдельным типом хэша под список имён
// переменных храним эти имена в таком же списке, как и сами переменные.
// Просто используем только поля hsh и name, а остальные игнорируем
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
#undef MH_STATIC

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
 * Переменная не владеет памятью под имя, а только держит указатель на него.
 * Управление именем должно быть реализовано отдельно и должно гарантировать,
 * что имя будет существовать в течении всего времени существования переменной.
 */
static void
accum_init (struct accum* _ac, struct stat_name* _name)
{
	assert (_ac);
	assert (_name && _name->hsh);

	_ac->hsh  = _name->hsh;
	_ac->name = _name;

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
 *
 * Использования для описания всех случайных величин в программе нормального
 * распределения это сознательное упрощение. Я опираюсь на центральную предельную
 * теорему (ЦТП) теории вероятностей, которая гласит, что при большом числе
 * слагаемых распределение суммы независимых случайных величин становится близким
 * к нормальному распределению, независимо от формы исходного распределения
 * этих величин. По сути для нас это означает что в условиях действия большого
 * числа случайных факторов на какую-то величину (например время выполнения
 * запроса) распределение этой случайной величины будет близко к нормальному.
 * Поскольку нам эти величины нужны не для научных исследований а для мониторинга
 * работы программы, то такое упрощение вполне уместно. Ну а накапливается и
 * считается нормальное распределение не в пример проще и памяти требуется
 * меньше.
 *
 * ЦТП хорошо работает для оценки данных в окрестности среднего значения. В
 * зоне "хвостов" (зоне 95%, 99% процентиля) она работает хуже, так как может
 * "недооценивать" значения, находящиеся в данной зоне. В реальности распределение
 * таких величин как время отклика часто подчиняется не нормальному, а
 * экспоненциальному или лог-нормальному распределению, у которых "хвосты"
 * появляются с большей вероятностью чем если бы они подчинялись просто
 * нормальному распределению. Поэтому дополнительно к параметрам распределения
 * мы считаем максимальное и минимальное значение параметра за период накопления
 * статистики. Эти значения дают абсолютно точное представление о диапазоне в
 * котором оказалась наблюдаемая случайная величина. Для задач алертинга или
 * при разбирательстве с проблемами это даёт возможность мониторить что не просто,
 * например, ответы на запросы укладываются в определённый диапазон времени с
 * определённой вероятностью, а что все ответы гарантировано уложились в этот
 * диапазон. Для low-latency/realtime сервисов это действительно важно.
 *
 * При отправке статистики в системы мониторинга там где неудобно использовать
 * точные значения процентилей выводим их как p68, p95 и p99. Там где это
 * возможно (например в Prometeus) задаём процентили более точно. Нужно понимать,
 * что это оценочные значения, вычисляемые по параметрам распределения случайной
 * величины, которое априори считается нормальным. Реальные процентили должны
 * считатся по всей совокупности реальных измерений, но их копить и считать
 * накладно и практически нецелесообразно. Более точное представление дал бы
 * подход с гистограммой значений случайной величины, но опять же я не вижу
 * практической необходимости в таком подходе. В итоге принят подход со средним
 * и значениями для 1/2/3σ вместе с максимальным и минимальным значением по
 * периоду наблюдений. Это покрывает как задачи приблизительной оценки значений
 * параметра, так и алертинга при выходе параметра за заданный диапазон.
 */
static inline void
accum_aggregate_gauss (struct accum* _ac, double* _avg, double* _dev,
					   double* _p68, double* _p95, double* _p99)
{
	assert (_ac && (_ac->type == SACC_AGGREGATE) && (_ac->cnt > 0));
	assert (_avg && _dev && _p68 && _p95 && _p99);

	//
	// Среднее значение случайной величины
	//
	*_avg = _ac->sum/_ac->cnt;
	//
	// Стандартное отклонение случайной величины
	//
	*_dev = sqrt (fabs (_ac->sum2/_ac->cnt - (*_avg)*(*_avg)));

	//
	// Для ограничения сверху по абсолютной величине с сохранением знака
	// среднего используем copysign. То есть берём всегда положительный
	// dev, добавляем к нему знак от _avg и складываем с _avg, таким
	// образом у нас получается значение, которое всегда больше чем _avg
	// по абсолютной величине
	//
	// Оценка значения для 68%-го процентиля (1σ, точное значение
	// процентиля 68.27%)
	//
	*_p68 = *_avg + copysign (*_dev, *_avg);
	//
	// Оценка значения для 95%-го процентиля (2σ, точное значение
	// процентиля 95.45%)
	//
	*_p95 = *_avg + copysign (2.0*(*_dev), *_avg);
	//
	// Оценка значения для 99%-го процентиля (3σ, точное значение
	// процентиля 99.73%)
	//
	*_p99 = *_avg + copysign (3.0*(*_dev), *_avg);
}

/**
 * @brief Динамический список переменных
 *
 * Переменные хранятся в хэш-массиве. Оборачивание в структуру сложилось
 * истрически и оставлено на случай необходимости добавить новые поля.
 */
struct stat_accum
{
	struct mh_accum_t values;
};

/**
 * @brief Инициализатор структуры stat_accum
 *
 * На старых компиляторах конструкция {} в качестве инициализатора вызывает
 * ошибку. Поэтому инициализируем в 0 первое поле mh_accum_t, что вызывает
 * автоматическую установку в 0 всех остальных полей.
 */
#define STAT_ACCUM_INITIALIZER(_sa) {{0}}

/**
 * @brief Инициализация динамического списка переменных с заданной
 *        функцией управления памятью
 *
 * Если функция управления памятью не задана (NULL), то используется
 * стандартная функция realloc.
 */
static void
stat_accum_init (struct stat_accum* _sa, void* (*_realloc) (void*, size_t))
{
	assert (_sa && !_sa->values.realloc);

	_sa->values.realloc = _realloc ?: xrealloc;
	mh_accum_initialize (&_sa->values);
}

/**
 * @brief Полное разрушение динамического списка переменных
 *
 * После вызова данной функции список можно удалять. Любое повторное
 * использование списка возможно только после вызова stat_accum_init.
 */
static void
stat_accum_destruct (struct stat_accum* _sa)
{
	assert (_sa && _sa->values.realloc);

	mh_accum_destruct (&_sa->values);
	_sa->values.realloc = NULL;
}

/**
 * @brief Получить переменную с заданным именем из списка
 *
 * Если такой переменной в данном списке нет, то она будет создана и
 * инициализирована в неопределённое значение.
 */
static struct accum*
stat_accum_get (struct stat_accum* _sa, struct stat_name* _name)
{
	assert (_sa && _name && _name->hsh);

	//
	// Ищем индекс заданной переменной в хэш-таблице
	//
	u32 ix = mh_accum_get (&_sa->values, _name->hsh);

	//
	// Если переменной с таким именем в списке ещё нет
	//
	if (ix == mh_end (&_sa->values))
	{
		//
		// Добавляем пустую переменную с заданным именем
		//
		struct accum ac;
		accum_init (&ac, _name);
		mh_accum_sput (&_sa->values, &ac, NULL);

		//
		// Обновляем индекс для только что созданной переменной
		//
		ix = mh_accum_get (&_sa->values, _name->hsh);
		assert (ix != mh_end (&_sa->values));
	}

	//
	// Возвращаем указатель на слот в хэш-таблице, содержащий заданную
	// переменную
	//
	return mh_accum_slot (&_sa->values, ix);
}

/**
 * @brief Добавить переменную @a _av в список
 *
 * Если переменная с этим именем уже есть в списке, то их значения будут
 * объединены.
 */
static void
stat_accum_add (struct stat_accum* _sa, const struct accum* _av)
{
	assert (_sa);
	assert (_av && _av->name);
	assert ((_av->type != SACC_UNDEFINED) && (_av->cnt > 0));

	//
	// Получить соответствующую переменную в списке _sa
	//
	struct accum* ac = stat_accum_get (_sa, _av->name);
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
	// Добавляем данные из _av в ac
	//
	accum_add (ac, _av);
}

/**
 * @brief Глубина истории в количестве периодов сбора статистики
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
	char* name;

	/**
	 * @brief Пользовательская функция
	 *
	 * В процессе закрытия периода, если задана, то данная функция будет вызвана
	 * и в ней можно занести в динамические или статические переменные любую
	 * необходимую информацию.
	 */
	stat_cb cb;

	/**
	 * @brief Пользовательские данные для вызова пользовательской функции
	 */
	void* cbdata;

	/**
	 * @brief Имена переменных блока хранятся в таком же списке, что и сами
	 *        переменные, чтобы не городить отдельного типа
	 *
	 * Память для хэш-таблицы распределяется в свободной памяти. Имена, хранимые
	 * в этой хэш-таблице так же распределяются в свободной памяти и удаляются
	 * только вместе с блоком. Все статистически переменные ссылаются на имена
	 * в этой таблице и ими не управляют.
	 */
	struct stat_accum vnames;

	/**
	 * @brief Динамический список статистических переменных
	 *
	 * Все имена переменных в данном списке ссылаются на имена переменных
	 * из списка @a vnames и отдельно никогда не создаются.
	 */
	struct stat_accum vdynamic;

	/**
	 * @brief Статический список статистических переменных
	 */
	struct
	{
		/**
		 * @brief Указатель на предварительно созданный массив переменных
		 *
		 * Все имена переменных в данном списке ссылаются на имена переменных
		 * из списка @a vnames и отдельно никогда не создаются.
		 */
		struct accum* v;

		/**
		 * @brief Число переменных в массиве
		 */
		int n;
	} vstatic;

	/**
	 * @brief Список закрытых периодов в истории сбора статистики от самого
	 *        свежего [0] и до самого старого [recordsn - 1]
	 *
	 * После объединения статических и динамических переменных блока в момент
	 * закрытия периода этот итоговый список заносится сюда, вытесняя самый
	 * старый период из конца истории.
	 */
	struct stat_accum records[NUM_RECORDS];

	/**
	 * @brief Время завершения предыдущего и начала следующего периода в
	 *        истории
	 *
	 * +1 - время начала самого старого периода в истории или время создания
	 * блока переменных. Нужно, чтобы корректно посчитать время сбора данных
	 * для самого старого периода и в целом по истории.
	 */
	ev_tstamp recordt[NUM_RECORDS + 1];

	/**
	 * @brief Число закрытых периодов в истории
	 */
	int recordsn;

	/**
	 * @brief Для актуальных блоков -2, для последнего свободного блока в
	 *        списке -1, для остальных свободных блоков индекс следующего
	 *        свободного блока в списке
	 *
	 * Подобное связывание свободных блоков в список с помощью индексов, а
	 * не указателей позволяет безопасно перераспределять массив блоков не
	 * корректируя каждый раз списки свободных блоков.
	 */
	int next_free;
};

/**
 * @brief Указатель на массив блоков для сбора статистики
 */
static struct stat_base* g_stat_bases = NULL;

/**
 * @brief Общее число блоков в массиве
 */
static int g_stat_basen = 0;

/**
 * @brief Индекс первого свободного блока в списке
 */
static int g_stat_free = -1;

/**
 * @brief Получить указатель на имя переменной для заданного блока
 *
 * Если переменной с таким именем в блоке ещё нет, то она будет занесена в
 * его список @a vnames.
 *
 * Основная идея -- собрать все имена статистических переменных в одном месте,
 * которое держит указатели на них и освобождать память только при очистке
 * блока. А во всех остальных местах использовать только указатели на имена
 * без каких-либо манипуляций с памятью.
 */
struct stat_name*
stat_base_vname (struct stat_base* _sb, u64 _hsh, const char* _name, int _len)
{
	assert (_sb && _sb->name && (_sb->next_free == -2));
	assert (_hsh || (_name && (_len > 0)));

	//
	// Если хэш не задан, то считаем его для заданного имени
	//
	if (!_hsh)
		_hsh = hash_name (_name, _len);

	//
	// Ищем индекс имени в списке имён переменных блока
	//
	u32 ix = mh_accum_get (&_sb->vnames.values, _hsh);

	//
	// Если такого имени в списке имён переменных блока ещё нет
	//
	if (ix == mh_end (&_sb->vnames.values))
	{
		//
		// Добавляем заданное имя в блок
		//
		struct accum ac;
		accum_init (&ac, stat_name_alloc (_hsh, _name, _len));
		mh_accum_sput (&_sb->vnames.values, &ac, NULL);

		//
		// Обновляем индекс для только что созданного имени
		//
		ix = mh_accum_get (&_sb->vnames.values, _hsh);
		assert (ix != mh_end (&_sb->vnames.values));
	}

	//
	// Возвращаем указатель на имя переменной
	//
	return mh_accum_slot (&_sb->vnames.values, ix)->name;
}

struct stat_name*
stat_name_get (int _base, u64 _hsh, const char* _name, int _len)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	return stat_base_vname (sb, _hsh, _name, _len);
}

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
			stat_accum_add (_sa, mh_accum_slot (&_sb->records[i].values, ix));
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
			// Средние сумма параметра и число замеров в секунду
			//
			graphite_send3 (_base, av->name->str, "cntps", av->cnt/_dtime);
			graphite_send3 (_base, av->name->str, "sumps", av->sum/_dtime);
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики случайной величины с нормальным
			// распределением
			//
			double avg, dev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &dev, &p68, &p95, &p99);

			//
			// Случайный параметр с нормальным распределением значений
			//
			graphite_send3 (_base, av->name->str, "cntps", av->cnt/_dtime);
			graphite_send3 (_base, av->name->str, "sumps", av->sum/_dtime);
			graphite_send3 (_base, av->name->str, "min"  , av->min);
			graphite_send3 (_base, av->name->str, "max"  , av->max);
			graphite_send3 (_base, av->name->str, "avg"  , avg);
			graphite_send3 (_base, av->name->str, "dev"  , dev);
			graphite_send3 (_base, av->name->str, "p68"  , p68);
			graphite_send3 (_base, av->name->str, "p95"  , p95);
			graphite_send3 (_base, av->name->str, "p99"  , p99);
		}
		else if (av->type == SACC_GAUGE)
		{
			//
			// Для GAUGE cnt всегда равен 1, так как для данного параметра
			// существенно только последнее значение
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
	// Если истории блока ещё нет, то ничего не отправляем, сначала нужно
	// дождаться, пока накопятся хоть какие-то данные
	//
	if (_sb->recordsn < 1)
		return;

	//
	// Период сбора статистики в блоке
	//
	ev_tstamp dtime = _sb->recordt[0] - _sb->recordt[_sb->recordsn];

	//
	// Собираем переменные из истории в один временный список, память
	// под который будет распределяться в пуле памяти нити
	//
	struct stat_accum sa = STAT_ACCUM_INITIALIZER (sa);
	stat_accum_init (&sa, fiber_realloc);
	stat_base_collect (&sa, _sb);

	//
	// Отправляем переменные блока в Графит
	//
	stat_accum_gsend (_sb->name, dtime, &sa);

	//
	// Очищаем временный список переменных
	//
	// Вообще говоря в этом нет необходимости, однако нет и вреда, так
	// что для чистоты кода делаем
	//
	stat_accum_destruct (&sa);
}
#endif

/**
 * @brief Функция нарезки статистических данных на периоды и заполнения
 *        истории
 *
 * Для push-модели отправки статистики она синхронизирована со сдвигом данных
 * в блоках. Пока так отправляются данные только в Graphite. Для pull-модели
 * используется stat_info, которая по запросу выводит данные в буфер в разных
 * форматах.
 */
static void
stat_shift_next (ev_timer* _w _unused_, int _revents _unused_)
{
	//
	// Начало следующего блока для обработки
	//
	static int g_base = 0;

	//
	// Если это начало очередного цикла закрытия периода сбора статистики
	//
	static ev_tstamp g_bstart = 0.0;
	if (g_base == 0)
	{
		//
		// Если очередной период сбора статистики ещё не истёк, то ничего
		// не делаем
		//
		if ((g_bstart + cfg.stat_collect_interval) > ev_now ())
			return;
		g_bstart = ev_now ();

		say_debug ("%s: stat iteration ...", __func__);
	}

	//
	// Обрабатываем заданное число блоков за раз
	//
	say_debug ("%s: block %i(%i)/%i", __func__, g_base, cfg.batch_size, g_stat_basen);
	for (int batch = 0; g_base < g_stat_basen; ++g_base)
	{
		//
		// Отбираем только активные блоки
		//
		struct stat_base* sb = &g_stat_bases[g_base];
		if (!sb->name || (sb->next_free != -2))
			continue;

		//
		// Не закрываем периоды сбора статистики, которые ещё слишком мало
		// собирались. BACKEND_MINTIME используем чтобы исключить незакрытие
		// периодов, которые собирались близкое к stat_collect_interval
		// время
		//
		if ((ev_now () - sb->recordt[0]) < (cfg.stat_collect_interval - BACKEND_MINTIME))
			continue;

		//
		// Прерываем итерацию если обработали заданное число блоков
		//
		if (++batch > cfg.batch_size)
			break;

		//
		// Перед выполнением закрытия периода для конкретного блока вызываем
		// пользовательскую функцию для занесения данных в переменные блока
		//
		if (sb->cb)
			sb->cb (g_base, sb->cbdata);

		//
		// Добавляем все статические переменные блока в динамический список
		// с объёдинением данных и сбрасываем статические переменные в
		// неопределённое значение. Данные в них будут накапливаться заново
		//
		for (int i = 0; i < sb->vstatic.n; ++i)
		{
			struct accum* av = sb->vstatic.v + i;
			if (!av->name || (av->type == SACC_UNDEFINED))
				continue;

			stat_accum_add (&sb->vdynamic, av);
			accum_reset (av);
		}

		//
		// Удаляем самый старый период накопления статистических данных из
		// истории и сдвигаем историю вправо вместе с временнЫми отметками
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
		sb->records[0] = sb->vdynamic;
		sb->recordt[0] = ev_now ();
		//
		// Текущая глубина истории для блока
		//
		sb->recordsn = MIN (sb->recordsn + 1, nelem (sb->records));

		//
		// Очищаем динамический список переменных блока
		//
		// Без использования stat_accum_destruct, так как данные из этого списка
		// переехали в историю и реально будут удалены, когда выйдут за пределы
		// глубины истории
		//
		sb->vdynamic.values.realloc = NULL;
		stat_accum_init (&sb->vdynamic, NULL);

#ifdef CFG_graphite_addr
		//
		// Отправляем статистику по блоку в Графит
		//
		stat_base_gsend (sb);
#endif
	}

	//
	// Если очередной период закрыт, то уходим на ожидание начала
	// следующего давая статистике накопиться
	//
	if (g_base >= g_stat_basen)
	{
		say_debug ("%s: stat iteration done in %0.3f seconds", __func__, ev_time () - g_bstart);
		g_base = 0;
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
	assert (_a && _b);

	const struct accum* a = *(struct accum**)_a;
	const struct accum* b = *(struct accum**)_b;

	assert (a && a->name && (a->name->len > 0));
	assert (b && b->name && (b->name->len > 0));
	return strcmp (a->name->str, b->name->str);
}

#if CFG_prometeus_labels
static char*
vbuf_prometeus_name (struct vbuf* _b, const char* _bname, const struct stat_name* _vname)
{
	assert (_b);
	assert (_bname);
	assert (_vname);

	static const char* pfx = "my:octopus4";
	unsigned char* p = vbuf_printf (_b, "%s:%s:%.*s", pfx, _bname, _vname->len, _vname->str);
	for (int i = 0; i < vbuf_len (_b); ++i)
	{
		if (!isalnum (p[i]) && (p[i] != ':') && (p[i] != '_'))
			p[i] = ':';
	}
	return (char*)p;
}
#endif

/**
 * @brief Вывод списка переменных в заданный буфер
 *
 * Для Prometeus используемая метка type не стандартная и присоединение серий
 * min/max к summary он не поймёт. Для него это просто дополнительные серии и
 * метку type он будет использовать на общих основаниях для индексации. Однако
 * она ему и не помешает и я счёл что это удобно для анализа данных в Prometeus
 * и сокращения количества # TYPE в выводе. Итоговая табличка по формату вывода
 * для Prometeus (автор таблички: Claude Code модель MiniMax-M2.7):
 * ┌────────────────┬───────────┬────────────────────────────────┬────────────┐
 * │      Тип       │ Prometeus │             Labels             │  Значения  │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │ SACC_ACCUM     │ gauge     │ type="sumps"                   │ sum/_dtime │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ type="cntps" (если cnt≠sum)    │ cnt/_dtime │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │ SACC_AGGREGATE │ summary   │ _sum{type="sumps"}             │ sum/_dtime │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ _count{type="cntps"}           │ cnt/_dtime │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ {type="p68",quantile="0.6827"} │ p68        │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ {type="p95",quantile="0.9545"} │ p95        │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ {type="p99",quantile="0.9973"} │ p99        │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ {type="min"}                   │ av->min    │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │                │           │ {type="max"}                   │ av->max    │
 * ├────────────────┼───────────┼────────────────────────────────┼────────────┤
 * │ SACC_GAUGE     │ gauge     │ type="gauge"                   │ av->sum    │
 * └────────────────┴───────────┴────────────────────────────────┴────────────┘
 *
 * Пример запроса в Grafana чтобы показать все процентили для параметра на
 * одном графике:
 *     my:octopus4:shard_20_box:TXN:exec_lua:loop:queued:cpu{host="snc-yoga",name="box1",service="music-coll",type=~"p.*"}
 *
 * Или для просмотра всех вариантов типов для данного параметра:
 *     count by (type) (my:octopus4:shard_20_box:TXN:exec_lua:loop:queued:cpu{host="snc-yoga"})
 */
static void
stat_accum_info (struct vbuf* _out, u8 _indent, u8 _fmt, ev_tstamp _dtime, struct stat_accum* _sa, struct stat_base* _sb)
{
	assert (_sa);
	assert (_out);
	assert (_sb);

	//
	// Количество переменных
	//
	int accumn = mh_size (&_sa->values);
	if (accumn == 0)
		return;

#if CFG_prometeus_labels
	//
	// Статический буфер для генерации имён
	//
	// Распределять на стеке слишком накладно, а использовать буфер,
	// привязанный к пулу потока не оптимально, так как выходной буфер
	// _out уже может использовать этот пул и наложение операций с памятью
	// на один пул не даст алгоритму приращения памяти prealloc просто
	// добавлять память к текущему буферу из того же чанка. Он будет
	// вынужден постоянно распределять новые блоки и копировать все
	// данные в новое место
	//
	// С учётом того, что у нас однопоточная программа и данная функция
	// никогда не передаёт управление другим fibers использование статического
	// буфера полностью безопасно
	//
	static char pnamebuf[1024];

	//
	// Имя машины, на которой запущен инстанс
	//
	char host[65] = {};
	if (gethostname (host, sizeof (host)) < 0)
		strcpy (host,  "unknown");
#endif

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
			//
			// Нормализованные ко времени сумма параметра и число замеров в секунду
			//
			switch (_fmt)
			{
				case IFMT_YAML:
					vbuf_printf (_out, "%s%.*s: {cntps: %.3f, sumps: %.3f}"CRLF,
								 indent (_indent, _fmt), av->name->len, av->name->str,
								 av->cnt/_dtime, av->sum/_dtime);
					break;

				case IFMT_STAT:
					vbuf_printf (_out, "STAT %s%.*s {cntps: %.3f, sumps: %.3f}"CRLF,
								 indent (_indent, _fmt), av->name->len, av->name->str,
								 av->cnt/_dtime, av->sum/_dtime);
					break;

#if CFG_prometeus_labels
				case IFMT_PROMETEUS:
					{
						struct vbuf pname;
						vbuf_rwfixed (&pname, pnamebuf, sizeof (pnamebuf));
						const char* vname = vbuf_prometeus_name (&pname, _sb->name, av->name);

						vbuf_printf (_out, "# TYPE %s gauge\n", vname);
						vbuf_printf (_out, "%s{type=\"sumps\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->sum/_dtime);
						if (av->cnt != av->sum)
							vbuf_printf (_out, "%s{type=\"cntps\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
										 vname, host, cfg.hostname,
										 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
										 av->cnt/_dtime);
					}
					break;
#endif

				default:
					break;
			}
		}
		else if (av->type == SACC_AGGREGATE)
		{
			//
			// Рассчитываем характеристики случайной величины с нормальным
			// распределением
			//
			double avg, dev, p68, p95, p99;
			accum_aggregate_gauss (av, &avg, &dev, &p68, &p95, &p99);

			//
			// Нормализованный ко времени параметр с нормальным распределением
			// значений
			//
			switch (_fmt)
			{
				case IFMT_YAML:
					vbuf_printf (_out, "%s%.*s: {cntps: %.3f, sumps: %.3f, min: %.3f, "
									   "max: %.3f, avg: %.3f, dev: %.3f, p68: %.3f, "
									   "p95: %.3f, p99: %.3f}"CRLF,
								 indent (_indent, _fmt), av->name->len, av->name->str,
								 av->cnt/_dtime, av->sum/_dtime, av->min, av->max,
								 avg, dev, p68, p95, p99);
					break;

				case IFMT_STAT:
					vbuf_printf (_out, "STAT %s%.*s {cntps: %.3f, sumps: %.3f, min: %.3f, "
									   "max: %.3f, avg: %.3f, dev: %.3f, p68: %.3f, "
									   "p95: %.3f, p99: %.3f}"CRLF,
								 indent (_indent, _fmt), av->name->len, av->name->str,
								 av->cnt/_dtime, av->sum/_dtime, av->min, av->max,
								 avg, dev, p68, p95, p99);
					break;

#if CFG_prometeus_labels
				case IFMT_PROMETEUS:
					{
						struct vbuf pname;
						vbuf_rwfixed (&pname, pnamebuf, sizeof (pnamebuf));
						const char* vname = vbuf_prometeus_name (&pname, _sb->name, av->name);

						vbuf_printf (_out, "# TYPE %s summary\n", vname);
						vbuf_printf (_out, "%s_sum{type=\"sumps\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->sum/_dtime);
						vbuf_printf (_out, "%s_count{type=\"cntps\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->cnt/_dtime);
						vbuf_printf (_out, "%s{type=\"p68\",quantile=\"0.6827\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 p68);
						vbuf_printf (_out, "%s{type=\"p95\",quantile=\"0.9545\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 p95);
						vbuf_printf (_out, "%s{type=\"p99\",quantile=\"0.9973\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 p99);
						vbuf_printf (_out, "%s{type=\"min\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->min);
						vbuf_printf (_out, "%s{type=\"max\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->max);
					}
					break;
#endif

				default:
					break;
			}
		}
		else
		{
			//
			// Для GAUGE cnt всегда равен 1, так как для данного параметра
			// существенно только последнее значение
			//
			switch (_fmt)
			{
				case IFMT_YAML:
					vbuf_printf (_out, "%s%.*s: %.3f"CRLF, indent (_indent, _fmt),
								 av->name->len, av->name->str, av->sum);
					break;

				case IFMT_STAT:
					vbuf_printf (_out, "STAT %s%.*s %.3f"CRLF, indent (_indent, _fmt),
								 av->name->len, av->name->str, av->sum);
					break;

#if CFG_prometeus_labels
				case IFMT_PROMETEUS:
					{
						struct vbuf pname;
						vbuf_rwfixed (&pname, pnamebuf, sizeof (pnamebuf));
						const char* vname = vbuf_prometeus_name (&pname, _sb->name, av->name);

						vbuf_printf (_out, "# TYPE %s gauge\n", vname);
						vbuf_printf (_out, "%s{type=\"gauge\",host=\"%s\",name=\"%s\"%s%s} %.3f\n",
									 vname, host, cfg.hostname,
									 cfg.prometeus_labels ? "," : "", cfg.prometeus_labels ?: "",
									 av->sum);
					}
					break;
#endif

				default:
					break;
			}
		}
	}
}

int
stat_info (struct vbuf* _out, int _batch, u8 _ind, u8 _fmt, const char* _pfx)
{
	assert (_out);
	assert (_batch >= 0);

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
	// Начинаем вывод статистики
	//
	if (_batch == 0)
	{
		switch (_fmt)
		{
			case IFMT_YAML:
				vbuf_printf (_out, "%sstatistics:"CRLF, indent (_ind, _fmt));
				break;

			case IFMT_STAT:
				vbuf_printf (_out, "STAT %s[statistics]"CRLF, indent (_ind, _fmt));
				break;

			default:
				break;
		}
	}

	//
	// Имя предыдущего блока на случай возможности объединения
	//
	const char* name_before = NULL;
	//
	// Блоки не сортируем, выводим их в том порядке как есть только с небольшой
	// оптимизацией что если у нас есть несколько подряд идущих блоков с одним
	// и тем же именем, то они будут представлены одним блоком. Городить здесь
	// что-то с сохранением состояния между итерациями я счёл ненужным
	//
	for (int batch = 0; _batch < g_stat_basen; ++_batch)
	{
		//
		// Отбираем только активные блоки
		//
		struct stat_base* sb = &g_stat_bases[_batch];
		if (!sb->name || (sb->next_free != -2))
			continue;

		//
		// Пропускаем блоки, имена которых не соответствуют заданному префиксу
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
				if (((int)strlen (sb->name) < pfxlen) || (strncasecmp (_pfx, sb->name, pfxlen) != 0))
					continue;
			}
		}

		//
		// Если в истории блока ещё ничего нет, то ничего не отправляем,
		// сначала нужно дождаться, пока накопятся какие-то данные
		//
		if (sb->recordsn < 1)
			continue;

		//
		// Генерируем стату только для заданного количества блоков за
		// один раз
		//
		if (++batch > cfg.batch_size)
			return _batch;

		//
		// Период сбора статистики в блоке
		//
		ev_tstamp dtime = sb->recordt[0] - sb->recordt[sb->recordsn];
		assert (dtime > BACKEND_MINTIME);

		//
		// Собираем переменные из истории в один временный список, память
		// под который будет распределяться в пуле памяти нити
		//
		struct stat_accum sa = STAT_ACCUM_INITIALIZER (sa);
		stat_accum_init (&sa, fiber_realloc);
		stat_base_collect (&sa, sb);

		//
		// Выводим заголовок блока, если он не совпадает с выведенным ранее
		//
		// Таким образом происходит объединение переменных блоков с одинаковыми
		// именами в выводе, но без объединения переменных!
		//
		if (!name_before || (strcmp (sb->name, name_before) != 0))
		{
			switch (_fmt)
			{
				case IFMT_YAML:
					vbuf_printf (_out, "%s%s:"CRLF, indent (_ind + 1, _fmt), sb->name);
					break;

				case IFMT_STAT:
					vbuf_printf (_out, "STAT %s[%s]"CRLF, indent (_ind + 1, _fmt), sb->name);
					break;

				default:
					break;
			}
		}

		//
		// Выводим переменные блока
		//
		stat_accum_info (_out, _ind + 2, _fmt, dtime, &sa, sb);

		//
		// Очищаем временный список переменных
		//
		stat_accum_destruct (&sa);

		//
		// Запоминаем имя выведенного блока
		//
		name_before = sb->name;
	}

	return -1;
}

int
stat_register_any (char const* _bname, stat_cb _cb, void* _cbdata,
				   char const* const* _vnames, int _vcount)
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
		bzero (g_stat_bases + basen, sizeof (struct stat_base)*(g_stat_basen - basen));
		//
		// Связываем новые блоки в список свободных
		//
		for (int i = basen; i < g_stat_basen - 1; ++i)
			g_stat_bases[i].next_free = i + 1;
		//
		// Отмечаем последний блок в списке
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
	// Имя блока
	//
	sb->name = xstrdup (_bname);

	//
	// Пользовательская функция и данные для неё
	//
	sb->cb     = _cb;
	sb->cbdata = _cbdata;

	//
	// Список имён переменных блока
	//
	stat_accum_init (&sb->vnames, NULL);

	//
	// Динамические переменные текущего периода сбора статистики
	//
	stat_accum_init (&sb->vdynamic, NULL);

	//
	// Для статических переменных создаём простой массив, который
	// максимально ускоряет сбор статистики
	//
	assert (!sb->vstatic.v && (sb->vstatic.n == 0));
	if (_vcount > 0)
	{
		sb->vstatic.v = xmalloc (_vcount*sizeof (struct accum));
		sb->vstatic.n = _vcount;
		bzero (sb->vstatic.v, sb->vstatic.n*sizeof (struct accum));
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
			accum_init (sb->vstatic.v + i, stat_base_vname (sb, 0, _vnames[i], strlen (_vnames[i])));
		}
	}

	//
	// Инициализируем историю
	//
	for (int i = 0; i < nelem (sb->records); ++i)
		stat_accum_init (&sb->records[i], NULL);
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
	// Указатель на блок
	//
	struct stat_base* sb = &g_stat_bases[_base];
	//
	// Проверяем валидность блока
	//
	assert (sb->name && (sb->next_free == -2));

	//
	// Разрушаем динамический список переменных
	//
	stat_accum_destruct (&sb->vdynamic);
	//
	// Разрушаем историю
	//
	for (int i = 0; i < nelem (sb->records); ++i)
		stat_accum_destruct (&sb->records[i]);
	sb->recordsn = 0;

	//
	// Удаляем список статических переменных блока
	//
	free (sb->vstatic.v);
	sb->vstatic.v = NULL;
	sb->vstatic.n = 0;

	//
	// Разрушаем список имён переменных блока и удаляем имена
	// переменных
	//
	mh_foreach (_accum, &sb->vnames.values, ix)
		free (mh_accum_slot (&sb->vnames.values, ix)->name);
	stat_accum_destruct (&sb->vnames);

	//
	// Внешние указатели
	//
	sb->cb     = NULL;
	sb->cbdata = NULL;

	//
	// Удаляем имя блока
	//
	free (sb->name);
	sb->name = NULL;

	//
	// Помещаем заданный блок в начало списка свободных блоков
	//
	sb->next_free = g_stat_free;
	g_stat_free   = _base;
}

int
stat_register_callback (const char* _bname, stat_cb _cb, void* _cbdata)
{
	return stat_register_any (_bname, _cb, _cbdata, NULL, 0);
}

int
stat_register_static (const char* _bname, const char* const* _vnames, int _vcount)
{
	return stat_register_any (_bname, NULL, NULL, _vnames, _vcount);
}

int
stat_register_named (const char* _bname)
{
	return stat_register_any (_bname, NULL, NULL, NULL, 0);
}

void
stat_sum_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
	accum_sum (ac, _value);
}

void
stat_gauge_named (int _base, char const * _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
	accum_gauge (ac, _value);
}

void
stat_aggregate_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
	accum_aggregate (ac, _value);
}

void
stat_sum_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->hsh && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, _name->hsh, _name->str, _name->len));
	accum_sum (ac, _value);
}

void
stat_gauge_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->hsh && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, _name->hsh, _name->str, _name->len));
	accum_gauge (ac, _value);
}

void
stat_aggregate_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->hsh && (_name->len > 0));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, _name->hsh, _name->str, _name->len));
	accum_aggregate (ac, _value);
}

void
stat_sum_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->vstatic.n));

	accum_sum (sb->vstatic.v + _name, _value);
}

void
stat_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->vstatic.n));

	accum_gauge (sb->vstatic.v + _name, _value);
}

void
stat_aggregate_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));
	assert ((_name > -1) && (_name < sb->vstatic.n));

	accum_aggregate (sb->vstatic.v + _name, _value);
}

void
stat_report_sum (int _base, const char* _name, int _len, u32 _cnt, double _sum)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_cnt > 0);

	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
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

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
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

	struct accum* ac = stat_accum_get (&sb->vdynamic, stat_base_vname (sb, 0, _name, _len));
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
	assert ((_name > -1) && (_name < sb->vstatic.n));

	struct accum* ac = sb->vstatic.v + _name;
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
	assert ((_name > -1) && (_name < sb->vstatic.n));

	struct accum* ac = sb->vstatic.v + _name;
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
	assert ((_name > -1) && (_name < sb->vstatic.n));

	struct accum* ac = sb->vstatic.v + _name;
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
stat_lua_cb (int _base, void* _data _unused_)
{
	assert (!fiber->L);

	//
	// Блок статистики
	//
	struct stat_base* sb = &g_stat_bases[_base];
	assert (sb->name && (sb->next_free == -2));

	//
	// Вызываем LUA-функцию stat.__get_current__ для записи данных в блок
	// переменных с передачей ей параметра _base
	//
	// Вызов всегда делается в корневом LUA контексте, поскольку данная
	// функция вызывается из stat_shift_next, который всегда запускается
	// в sched как callback
	//
	lua_State* L = luaO_getrootL ();
	int top = lua_gettop (L);
	luaO_pushtraceback (L);

	//
	// При первом вызове кэшируем идентификатор функции для ускорения
	// запусков
	//
	static int g_stat_get_current_i = -1;
	if (g_stat_get_current_i < 0)
	{
		luaO_getglobal (L, "__M_stat", "__get_current__");
		g_stat_get_current_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Настраиваем вызов функции запуска lua-скриптов с передачей ей
	// в качестве параметра имени блока статистических переменных
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, g_stat_get_current_i);
	lua_pushstring (L, sb->name);

	//
	// Запускаем LUA-функцию для регистрации статистики
	//
	if (lua_pcall (L, 1, 0, top + 1) != 0)
		say_error ("%s lua stat callback error ([%d:%s]): %s", __func__,
				   _base, sb->name, lua_tostring (L, -1));

	//
	// Восстанавливаем стек в начальное состояние
	//
	lua_settop (L, top);
}
#endif

/**
 * @brief Проверка новой конфигурации
 */
static int
stat_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	if (_new->batch_size < 10)
	{
		say_error ("%s: batch_size can't be less than 10", __func__);
		++errors;
	}

	if ((_new->batch_delay < BACKEND_MINTIME) || (_new->batch_delay > 1.0))
	{
		panic ("%s: batch_delay can't be less than %0.3f second or greater than 1 second",
			   __func__, BACKEND_MINTIME);
		++errors;
	}

	if ((_new->stat_collect_interval < 1.0) || (_new->stat_collect_interval > 60.0))
	{
		panic ("%s: stat_collect_interval can't be less than 1 second or greater than 60 seconds",
			   __func__);
		++errors;
	}

	return (errors > 0) ? -1 : 0;
}


/**
 * @brief Запускаем LUA часть модуля stat
 */
static void
stat_module_init ()
{
	//
	// Запускаем обработку статистики с начальной задержкой stat_collect_interval
	// и периодом batch_delay. Начальная задержка нужна, чтобы успела накопиться
	// хоть какая-то статистика
	//
	// Поскольку все инстансы запускаются не одновременно, то получается
	// относительно равномерное распределение отправки статистики в Графит
	// во времени и соответственно ни сеть ни сам Графит не DDOS'ятся, как
	// это было в octopus3. А это очень важно, чтобы не потерять данные, так
	// как доставка UDP пакетов не гарантируется и они могут быть отброшены
	// машиной, на которой установлены carbon'ы если они их не будут успевать
	// вычитывать
	//
	static ev_timer g_stat_shift_next;
	ev_timer_init (&g_stat_shift_next, stat_shift_next, cfg.stat_collect_interval,
				   cfg.batch_delay);
	ev_timer_start (&g_stat_shift_next);
}

//
// Инициализация модуля статистики
//
// Данный модуль имеет специфическую инициализацию, состоящую из двух частей:
//     1) первая часть, связанная с регистрацией блоков статистики, инициализируется
//        при первом вызове и может быть использована в любое время. Указывать
//        в зависимостях модуль stat не нужно
//     2) вторая часть инициализируется функцией инициализации модуля, которая
//        может быть запущена только при полной инициализации системы. Эта часть
//        запускает сдвиг и отправку статистики
//
// Такая схема инициализации необходима чтобы отправка статистики выполнялась
// только из основного процесса octopus и не работала в дочерних процессах,
// запущенных через процесс-шаблон spawner и в самом процессе-шаблоне при том,
// что используемые в этих процессах модули могут регистрировать блоки
// статистических переменных
//
static const char* g_module_depend[] = {"?lua", NULL};
static struct tnt_module g_module_stat =
{
	.name         = "stat",
	.depend       = g_module_depend,
	.init         = stat_module_init,
	.check_config = stat_config_check
};

register_module (g_module_stat)
register_source ()
