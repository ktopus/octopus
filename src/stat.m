/*
 * Copyright (C) 2010, 2011, 2012 Mail.RU
 * Copyright (C) 2010, 2011, 2012 Yuriy Vostrikov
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

#include <sys/time.h>
#include <sys/resource.h>
#include <time.h>
#import <util.h>
#import <fiber.h>
#import <octopus_ev.h>
#import <tbuf.h>
#import <say.h>
#include <cfg/defs.h>
#import <stat.h>
#include <assoc.h>

#if CFG_lua_path
#import <src-lua/octopus_lua.h>
#endif

#if CFG_graphite_addr
#import <graphite.h>
static void stat_send_to_graphite();
#endif

#define SECS 5

typedef u64 au64 __attribute__((__aligned__(1)));
typedef u32 au32 __attribute__((__aligned__(1)));

enum stat_base_type { SBASE_STATIC = 1, SBASE_DYNAMIC = 2, SBASE_CALLBACK = 3 };
enum stat_accum_type { SACC_ACCUM = 1, SACC_DOUBLE = 2, SACC_GAUGE = 3 };

struct stat_name
{
	u64 hsh;
	int len;
	char str[];
};

static u64 hash_name(const char* str, int len);

struct accum
{
	u64 hsh;
	const struct stat_name* name;
	enum stat_accum_type type;
	i64 cnt;
	double sum;
	double min;
	double max;
	au32* hist;
};

#define HIST_MIN (-10)
#define HIST_MAX (20)
#define HIST_STEP (0.5)
#define HIST_CNT (1+(int)((HIST_MAX - HIST_MIN)*2))

const u64 half_log2 = ((u64)0x15f61<<32)|(u64)0x9980c433ul; /* exact */
const u64 quot_log2 = (u64)0x518 << 40; /* approximate */
static inline int
hist_pos(double val) {
	int p = 0;
	if (val > 0) {
#if defined(__amd64__) || defined(__i386__)
		union {
			double fl;
			u64 i;
		} v = {.fl = val};
		/* approximate round(log2(v)*2) */
		p = (int)((v.i + quot_log2)>>51) - 2046;
#else
		p = (int)round(log(val)/M_LN2*2);
#endif
		p -= HIST_MIN * 2 - 1;
		if (p < 0) {
			p = 0;
		} else if (p >= HIST_CNT) {
			p = HIST_CNT-1;
		}
	}
	return p;
}

static inline double
hist_val(int p) {
	if (p == 0) return 0;
	p += HIST_MIN * 2 - 1;
#if defined(__amd64__) || defined(__i386__)
	union {
		double fl;
		u64 i;
	} v;
	v.i = ((u64)(p + 2046) << 51) - (u64)(p&1)*half_log2;
	return v.fl;
#else
	return pow((double)p/2, 2);
#endif
}

struct stat_percent
{
	double p50;
	double p90;
	double p99;
};

static struct stat_percent
hist_percent (uint32_t* _hist, uint32_t _cnt)
{
	uint32_t sum = 0;
	uint32_t c1  = _cnt/100;
	uint32_t c10 = _cnt/10;
	uint32_t c50 = _cnt/2;
	struct stat_percent p = { -1, -1, -1};

	for (int i = HIST_CNT - 1; i >= 0; --i)
	{
		if (_hist[i] == 0)
			continue;

		sum += _hist[i];
		if ((p.p99 < 0) && (sum >= c1))
			p.p99 = hist_val (i);

		if ((p.p90 < 0) && (sum >= c10))
			p.p90 = hist_val (i);

		if (sum >= c50)
		{
			p.p50 = hist_val (i);
			break;
		}
	}

	return p;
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
#define mh_hash(h, hsh) ( (hsh) )
#define mh_eq(h, a, b) ( (a) == (b) )
#include <mhash.h>

struct palloc_config stat_pool_cfg = {.name = "stat_names_pool"};

/**
 * @brief Хэш-массив статистических переменных
 */
struct stat_accum
{
	/**
	 * @brief Хэш переменных
	 */
	struct mh_accum_t values;

	/**
	 * @brief Пул памяти, в котором распределена память под имена переменных
	 */
	struct palloc_pool* name_pool;
};

static void
stat_accum_init (struct stat_accum* _sa)
{
	_sa->name_pool = palloc_create_pool (stat_pool_cfg);

	mh_accum_initialize (&_sa->values);
}

static void
stat_accum_destruct (struct stat_accum* _sa)
{
	mh_accum_destruct (&_sa->values);
	memset (&_sa->values, 0, sizeof (_sa->values));

	palloc_destroy_pool (_sa->name_pool);
	_sa->name_pool = NULL;
}

static struct stat_name*
stat_accum_alloc_name (struct stat_accum* _sa, u64 _hsh, char const* _name, int _len)
{
	struct stat_name* nm = palloc (_sa->name_pool, sizeof (struct stat_name) + _len + 1);

	nm->hsh = _hsh;
	nm->len = _len;
	memcpy (nm->str, _name, _len);
	nm->str[_len] = 0;

	return nm;
}

static struct accum*
stat_accum_get_accum (struct stat_accum* _sa, u64 _hsh, char const* _name, int _len)
{
	u32 k = mh_accum_get (&_sa->values, _hsh);
	if (k == mh_end (&_sa->values))
	{
		struct accum tmp = {.hsh = _hsh};
		tmp.name = stat_accum_alloc_name (_sa, tmp.hsh, _name, _len);
		tmp.type = 0;
		tmp.cnt = 0;
		tmp.sum = 0;
		tmp.min = 1e300;
		tmp.max = -1e300;
		mh_accum_sput (&_sa->values, &tmp, NULL);

		k = mh_accum_get (&_sa->values, _hsh);
 		assert(k != mh_end (&_sa->values));
	}

	/* rely on MH_INCREMENTAL_RESIZE == 0 */
	return mh_accum_slot (&_sa->values, k);
}

static void
stat_accum_dup_accum (struct stat_accum* _sa, const struct accum* _orig)
{
	struct accum cpy = *_orig;

	cpy.name = stat_accum_alloc_name (_sa, cpy.name->hsh, cpy.name->str, cpy.name->len);
	if (cpy.hist)
	{
		u32* hist = palloc (_sa->name_pool, HIST_CNT*sizeof (u32));
		memcpy (hist, cpy.hist, HIST_CNT*sizeof (u32));
		cpy.hist = hist;
	}

	mh_accum_sput (&_sa->values, &cpy, NULL);
}

#define NUM_RECORDS 5

/**
 * @brief Блок для сбора статистики
 */
struct stat_base
{
	/**
	 * @brief Имя блока
	 */
	const char* name;

	/**
	 * @brief Тип блока
	 */
	enum stat_base_type type;

	/**
	 * @brief Пользовательская функция для периодического заполнения блока
	 *        данными
	 */
	stat_get_current_callback cb;

	/**
	 * @brief Дополнительные данные для вызова пользовательской функции
	 */
	void* cb_data;

	/**
	 * @brief Текущий срез статистических переменных
	 *
	 * Не union, поскольку в одном блоке могут смешиваться и статические и
	 * динамические статистические переменные.
	 */
	struct
	{
		/**
		 * @brief Массив статических переменных
		 */
		struct
		{
			/**
			 * @brief Указатель на предварительно созданный массив
			 *        статистических переменных
			 */
			struct accum *v;

			/**
			 * @brief Число статистических переменных в массиве
			 */
			int n;
		} static_names;

		/**
		 * @brief Хэш-массив динамических статистических переменных
		 */
		struct stat_accum dynamic_names;
	} current;

	/**
	 * @brief Хэш-массив для хранения предыдущих срезов статистических
	 *        переменных
	 *
	 * Здесь в общий список объединены и статические и динамические переменные
	 * среза.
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
	struct stat_accum periodic;
	ev_tstamp period_start;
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

/**
 * @brief Зарегистрировать блок сбора статистики
 */
static int
stat_register_any (char const* _base_name, enum stat_base_type _type,
					stat_get_current_callback _cb, void* _cb_data,
					char const* const* _opnames, size_t _count)
{
	//
	// Если свободных блоков нет, то добавляем новые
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
	// Извлекаем свободный блок из списка свободных блоков статистики
	//
	int bn = g_stat_free;
	struct stat_base* bs = g_stat_bases + bn;
	g_stat_free = bs->next_free;

	//
	// Заполняем блок данными для сбора статистики
	//
	bs->next_free = -2;
	bs->type      = _type;
	bs->cb        = _cb;
	bs->cb_data   = _cb_data;
	bs->name      = xstrdup (_base_name);

	stat_accum_init (&bs->current.dynamic_names);
	if (_type == SBASE_STATIC)
	{
		struct accum* v = xcalloc (_count, sizeof (struct accum));
		bs->current.static_names.v = v;
		bs->current.static_names.n = _count;
		for (int i = 0; i < _count; ++i)
		{
			if (_opnames[i] == NULL)
				continue;

			v[i].name = stat_malloc_name(_opnames[i], strlen(_opnames[i]));
			v[i].hsh = v[i].name->hsh;
			v[i].type = 0;
			v[i].cnt = 0;
			v[i].sum = 0;
			v[i].max = -1e300;
			v[i].min = 1e300;
		}
	}
	else if (_type == SBASE_CALLBACK)
	{
		assert (_cb != NULL);
	}

#ifdef CFG_graphite_addr
	stat_accum_init (&bs->periodic);
	bs->period_start = ev_now ();
	bs->period_stop  = ev_now ();
#endif
	for (int i = 0; i < nelem (bs->records); ++i)
		stat_accum_init (&bs->records[i]);
	bs->recordsn = 0;

	return bn;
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
	// Помещаем заданный блок статистики в начало списка свободных блоков
	//
	bs->next_free = g_stat_free;
	g_stat_free = _base;

	//
	// Удаляем имя блока из памяти и помечаем блок как неиспользуемый для
	// операций со статистикой. Это альтернативный способ заданию
	// next_free != -2, используется в stat_print (хотя это конечно дурной
	// тон использовать два варианта для одного и того же, но так сложилось
	// исторически)
	//
	free ((void*)bs->name);
	bs->name = NULL;

	//
	// Очищаем память, распределённую под статические блоки
	//
	if (bs->type == SBASE_STATIC)
	{
		struct accum* v = bs->current.static_names.v;
		for (int i = 0; i < bs->current.static_names.n; ++i)
		{
			if (v[i].hist)
				free (v[i].hist);

			free ((void*)v[i].name);
		}

		free (v);
	}

	//
	// Очищаем память динамических блоков
	//
	stat_accum_destruct (&bs->current.dynamic_names);
	for (int i = 0; i < nelem (bs->records); ++i)
		stat_accum_destruct (&bs->records[i]);
}

/**
 * @brief Добавить срез данных @a _from в единый срез данных @a _to
 */
static void
merge_stat (const char* _basename, struct stat_accum* _from, struct stat_accum* _to)
{
	//
	// Для всех статистических переменных из @a _from
	//
	mh_foreach (_accum, &_from->values, k)
	{
		struct accum* ac = mh_accum_slot (&_from->values, k);

		//
		// Ищем соответствующую переменную в @a _to
		//
		uint32_t ix = mh_accum_get (&_to->values, ac->hsh);
		//
		// Если такой переменной нет, то просто дублируем данные из @a _from
		// в @a _to
		//
		if (ix == mh_end (&_to->values))
		{
			stat_accum_dup_accum (_to, ac);
		}
		else
		{
			/* we rely on MH_INCREMENTAL_RESIZE == 0 here */
			//
			// Значение переменной из @a _to
			//
			struct accum* bc = mh_accum_slot (&_to->values, ix);

			//
			// Если типы переменных не совпадают, то выводим предупреждение
			// и предыдущие данне не затираем
			//
			if (bc->type != ac->type)
			{
				say_warn ("%s: stat types doesn't match for %s.%.*s : %d != %d",
						  __func__, _basename, ac->name->len, ac->name->str,
						  ac->type, bc->type);
				continue;
			}

			//
			// Добавляем данные из @a _from[vname] в @a _to[vname]
			//
			if (ac->type == SACC_ACCUM)
			{
				bc->sum += ac->sum;
			}
			else if (ac->type == SACC_DOUBLE)
			{
				bc->cnt += ac->cnt;
				bc->sum += ac->sum;
				if (bc->max < ac->max)
					bc->max = ac->max;
				if (bc->min > ac->min)
					bc->min = ac->min;
				for (int i = 0; i < HIST_CNT; ++i)
					bc->hist[i] += ac->hist[i];
			}
			else if (ac->type == SACC_GAUGE)
			{
				bc->sum = ac->sum;
			}
			else
			{
				say_warn ("%s: unknown stat type for %s.%.*s: %d", __func__,
						  _basename, ac->name->len, ac->name->str, ac->type);
			}
		}
	}
}

static void stat_cpu_usage ();

/**
 * @brief Периодическая функция для сбора статистики
 */
static void
stat_shift_all (ev_periodic* w _unused_, int revents _unused_)
{
#ifdef CFG_graphite_addr
	//
	// Сначала отправляем статистику, накопленную за прошедший период в
	// periodic переменных, для всех разделов в графит
	//
	stat_send_to_graphite ();
#endif

	//
	// Собираем статистику по использованию процессора и памяти
	//
	stat_cpu_usage ();

	//
	// Для всех блоков статистики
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
		// Вызываем пользовательскую функцию для сбора статистики (то есть
		// пользовательская статистика собирается один раз в начале периода
		// сбора статистических данных, но далее обрабатывается на общих
		// основаниях)
		//
		if (bs->type == SBASE_CALLBACK)
		{
			bs->cb (base, bs->cb_data);
		}

		//
		// Запоминаем текущий срез статистических данных раздела в cur и
		// очищаем текущие данные для сбора статистики за новый период
		//
		struct stat_accum cur;
		if ((bs->type == SBASE_CALLBACK) || (bs->type == SBASE_DYNAMIC))
		{
			cur = bs->current.dynamic_names;

			memset (&bs->current.dynamic_names, 0, sizeof (bs->current.dynamic_names));
			stat_accum_init (&bs->current.dynamic_names);
		}
		else if (bs->type == SBASE_STATIC)
		{
			memset (&cur, 0, sizeof (cur));
			stat_accum_init (&cur);

			struct accum* v = bs->current.static_names.v;
			for (int i = 0; i < bs->current.static_names.n; ++i)
			{
				if (v[i].name == NULL || v[i].type == 0)
					continue;

				stat_accum_dup_accum (&cur, &v[i]);
				v[i].type = 0;
				v[i].cnt  = 0;
				v[i].sum  = 0;
				v[i].max  = -1e300;
				v[i].min  = 1e300;
				if (v[i].hist)
				{
					for (int j = 0; j < HIST_CNT; ++j)
						v[i].hist[j] = 0;
				}
			}
		}
		else
		{
			panic ("unknown stat type");
		}

		//
		// Удаляем последний срез статистических данных из истории и сдвигаем
		// историю вправо
		//
		stat_accum_destruct (&bs->records[nelem (bs->records) - 1]);
		for (int i = nelem (bs->records) - 1; i > 0; --i)
			bs->records[i] = bs->records[i - 1];

		//
		// Запоминаем свежий срез статистических данных в истории
		//
		bs->records[0] = cur;
		bs->recordsn = MIN (bs->recordsn + 1, nelem (bs->records));

#ifdef CFG_graphite_addr
		//
		// Для графита дополнительно выполняем объединение текущего
		// среза статистических данных с накопленными, чтобы не заниматься
		// этим при отправке данных
		//
		merge_stat (bs->name, &cur, &bs->periodic);
		bs->period_stop = ev_now ();
#endif
	}
}

/**
 * @brief Сравнить две переменные по именам
 */
static int
stat_compare_accums (const void* _a, const void* _b)
{
	const struct accum* a = _a;
	const struct accum* b = _b;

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
	struct accum* accums = p0alloc (fiber->pool, acount*sizeof (struct accum));

	//
	// Разбираем переменные из хэша в массив
	//
	struct accum* p = accums;
	mh_foreach (_accum, &_sa->values, k)
		*(p++) = *mh_accum_slot (&_sa->values, k);

	//
	// Упорядочиваем переменные по именам
	//
	qsort (accums, acount, sizeof (*accums), stat_compare_accums);

	//
	// Выводим отсортированные переменные в буфер
	//
	// Буфер для хранения имён переменных, чтобы минимизировать перераспределение
	// памяти
	//
	struct tbuf name = TBUF (NULL, 0, fiber->pool);
	for (p = accums; p < (accums + acount); ++p)
	{
		tbuf_printf (&name, "%.*s:", p->name->len, p->name->str);

		if (p->type == SACC_ACCUM)
		{
			double rps = p->sum/NUM_RECORDS;

			tbuf_printf (_b, "  %-25.*s { rps: %-8.3f }\r\n", tbuf_len (&name), (char*)name.ptr, rps);
		}
		else if (p->type == SACC_DOUBLE)
		{
			bool first = true;

			tbuf_printf(_b, "  %-25.*s {", tbuf_len(&name), (char*)name.ptr);

			if (p->cnt != 0)
			{
				tbuf_printf(_b, "%savg: %-8.3f", COMMA (first), p->sum/p->cnt);
			}

			if (p->min != 1e300)
			{
				struct stat_percent pcnt = hist_percent (p->hist, p->cnt);

				tbuf_printf (_b, "%smin: %-8.3f", COMMA (first), p->min);
				tbuf_printf (_b, "%smax: %-8.3f", COMMA (first), p->max);
				tbuf_printf (_b, "%sp50: %-8.3f", COMMA (first), pcnt.p50);
				tbuf_printf (_b, "%sp90: %-8.3f", COMMA (first), pcnt.p90);
				tbuf_printf (_b, "%sp99: %-8.3f", COMMA (first), pcnt.p99);
			}

			if (p->cnt != 0)
				tbuf_printf (_b, "%scnt: %-8"PRIi64, COMMA (first), p->cnt);

			if ((p->cnt != 0) || (p->sum != 0))
				tbuf_printf (_b, "%ssum: %-8.3f", COMMA (first), p->sum);

			if (p->cnt != 0)
				tbuf_printf(_b, "%scnt_rps: %-8"PRIi64, COMMA (first), p->cnt/NUM_RECORDS);

			if (p->sum != 0)
				tbuf_printf(_b, "%ssum_rps: %-8.3f", COMMA (first), p->sum/NUM_RECORDS);

			tbuf_printf (_b, " }\r\n");
		}
		else if (p->type == SACC_GAUGE)
		{
			tbuf_printf (_b, "  %-25.*s %-8.3f\r\n", tbuf_len (&name), (char*)name.ptr, p->sum);
		}

		tbuf_reset (&name);
	}
}

/**
 * @brief Изменить размер памяти @a _p под новый размер @a _nsize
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
		// Если для блока с заданным именем ещё нет модуля для объединения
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
		// Объединяем переменные с конца, чтобы для SACC_GAUGE в качестве
		// результата осталось самое последнее значение
		//
		for (int j = bs->recordsn - 1; j >= 0; --j)
			merge_stat (bs->name, &bs->records[j], sa);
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
stat_register_callback (const char* _base_name, stat_get_current_callback _cb, void* _cb_data)
{
	return stat_register_any (_base_name, SBASE_CALLBACK, _cb, _cb_data, NULL, 0);
}

int
stat_register_named (const char* _base_name)
{
	return stat_register_any (_base_name, SBASE_DYNAMIC, NULL, NULL, NULL, 0);
}

int
stat_register_static (const char* _base_name, const char* const* _opnames, size_t _count)
{
	return stat_register_any (_base_name, SBASE_STATIC, NULL, NULL, _opnames, _count);
}

int
stat_register (const char* const* _opnames, size_t _count)
{
	return stat_register_static ("stat", _opnames, _count);
}

static void
acc_sum (struct accum* _ac, double _value)
{
	_ac->type = SACC_ACCUM;
	_ac->sum += _value;
}

static void
acc_gauge (struct accum* _ac, double value)
{
	_ac->type = SACC_GAUGE;
	_ac->sum = value;
}

static void
acc_aggregate (struct accum* _ac, double value)
{
	_ac->type = SACC_DOUBLE;
	_ac->cnt++;
	_ac->sum += value;
	if (_ac->max < value)
		_ac->max = value;
	if (_ac->min > value)
		_ac->min = value;
	_ac->hist[hist_pos (value)]++;
}

void
stat_sum_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	acc_sum (ac, _value);
}

void
stat_gauge_named (int _base, char const * _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	acc_gauge (ac, _value);
}

void
stat_aggregate_named (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && (_len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	if (!ac->hist)
		ac->hist = p0alloc (bs->current.dynamic_names.name_pool, HIST_CNT * sizeof(uint32_t));
	acc_aggregate (ac, _value);
}

void
stat_sum_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names,
											 _name->hsh, _name->str, _name->len);
	acc_sum (ac, _value);
}

void
stat_gauge_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names,
											 _name->hsh, _name->str, _name->len);
	acc_gauge (ac, _value);
}

void
stat_aggregate_fastnamed (int _base, const struct stat_name* _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));
	assert (_name && _name->str && (_name->len > 0));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names,
											 _name->hsh, _name->str, _name->len);

	if (!ac->hist)
		ac->hist = p0alloc (bs->current.dynamic_names.name_pool, HIST_CNT*sizeof (uint32_t));
	acc_aggregate (ac, _value);
}

void
stat_sum_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->current.static_names.n));

	acc_sum (&bs->current.static_names.v[_name], _value);
}

void
stat_gauge_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->current.static_names.n));

	acc_gauge (&bs->current.static_names.v[_name], _value);
}

void
stat_aggregate_static (int _base, int _name, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));
	assert ((_name > -1) && (_name < bs->current.static_names.n));

	struct accum* ac = &bs->current.static_names.v[_name];
	if (!ac->hist)
		ac->hist = xcalloc (HIST_CNT, sizeof (uint32_t));
	acc_aggregate (ac, _value);
}

void
stat_report_sum (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	ac->type = SACC_ACCUM;
	ac->sum = _value;
}

void
stat_report_gauge (int _base, const char* _name, int _len, double _value)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	ac->type = SACC_GAUGE;
	ac->sum = _value;
}

void
stat_report_aggregate (int _base, const char* _name, int _len, double _sum, i64 _cnt, double _min, double _max)
{
	assert ((_base > -1) && (_base < g_stat_basen));

	struct stat_base* bs = &g_stat_bases[_base];
	assert (bs->name && (bs->next_free == -2));

	u64 hsh = hash_name (_name, _len);
	struct accum* ac = stat_accum_get_accum (&bs->current.dynamic_names, hsh, _name, _len);
	ac->type = SACC_DOUBLE;
	ac->sum = _sum;
	ac->cnt = _cnt;
	ac->min = _min;
	ac->max = _max;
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

#ifdef CFG_graphite_addr
static void
stat_accum_reset (struct stat_accum* _sa)
{
	mh_accum_clear (&_sa->values);
	prelease (_sa->name_pool);
}

static void
stat_base_print_to_graphite (struct stat_base* _bs)
{
	double diff_time = _bs->period_stop - _bs->period_start;
	if (diff_time < 0.8)
		return;

	if (graphite_sock == -1)
		goto end;

	if (!_bs->name || (_bs->next_free != -2))
		goto end;

	mh_foreach (_accum, &_bs->periodic.values, k)
	{
		struct accum* ac = mh_accum_slot (&_bs->periodic.values, k);
		if (ac->type == SACC_ACCUM)
		{
			graphite_send2 (_bs->name, ac->name->str, ac->sum/diff_time);
		}
		else if (ac->type == SACC_DOUBLE)
		{
			if (ac->cnt != 0)
			{
				double avg = ac->sum/ac->cnt;
				double cnt = ac->cnt/diff_time;

				graphite_send3 (_bs->name, ac->name->str, "avg", avg);
				graphite_send3 (_bs->name, ac->name->str, "cnt_rps", cnt);
				graphite_send3 (_bs->name, ac->name->str, "cnt", ac->cnt);
			}

			if (ac->min != 1e300)
			{
				struct stat_percent pcnt = hist_percent (ac->hist, ac->cnt);

				graphite_send3 (_bs->name, ac->name->str, "min", ac->min);
				graphite_send3 (_bs->name, ac->name->str, "max", ac->max);
				graphite_send3 (_bs->name, ac->name->str, "p50", pcnt.p50);
				graphite_send3 (_bs->name, ac->name->str, "p90", pcnt.p90);
				graphite_send3 (_bs->name, ac->name->str, "p99", pcnt.p99);
			}

			if ((ac->sum != 0.0) || (ac->cnt != 0))
			{
				double sum = ac->sum/diff_time;

				graphite_send3 (_bs->name, ac->name->str, "sum", ac->sum);
				graphite_send3 (_bs->name, ac->name->str, "sum_rps", sum);
			}
		}
		else if (ac->type == SACC_GAUGE)
		{
			graphite_send2 (_bs->name, ac->name->str, ac->sum);
		}
	}

end:
	stat_accum_reset (&_bs->periodic);
	_bs->period_start = _bs->period_stop;
}

static void
stat_send_to_graphite()
{
	static ev_tstamp last = 0;
	ev_tstamp now = floor(ev_now()/60);
	int i;
	if (now == last)
		return;
	if (last == 0) {
		last = now;
		return;
	}
	last = now;

	for (i = 0; i < g_stat_basen; ++i)
		stat_base_print_to_graphite (&g_stat_bases[i]);
	graphite_flush_now ();
}
#endif

static double
timeval2double(struct timeval *tv)
{
	return (double)tv->tv_sec + (double)tv->tv_usec * 1e-6;
}

#if HAVE_CLOCK_GETTIME
#if defined(CLOCK_MONOTONIC_RAW)
#define USE_CLOCK CLOCK_MONOTONIC_RAW
#elif defined(CLOCK_MONOTONIC)
#define USE_CLOCK CLOCK_MONOTONIC
#else
#define USE_CLOCK CLOCK_REALTIME
#endif
static int use_clock = USE_CLOCK;

static void __attribute__((constructor))
init_use_clock()
{
	struct timespec ts;
	if (clock_gettime(use_clock, &ts))
		use_clock = CLOCK_REALTIME;
}

static double
get_current_time()
{
	struct timespec ts;
	if (clock_gettime(use_clock, &ts))
		return 0;
	return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9;
}
#else
#define get_current_time() ev_time()
#endif

#define CPUSTAT(_)       \
	_(CPU_USER, 1)       \
	_(CPU_SYS, 2)        \
	_(CPU, 3)            \
	_(MINOR_FAULT, 4)    \
	_(MAJOR_FAULT, 5)    \
	_(CTXSW_VOLUNT, 6)   \
	_(CTXSW_INVOLUNT, 7) \
	_(VM_SIZE, 8)        \
	_(VM_RSS, 9)         \
	_(VM_SWAP, 10)

enum cpu_stat ENUM_INITIALIZER(CPUSTAT);
static char const * const cpu_stat_names[] = ENUM_STR_INITIALIZER(CPUSTAT);
static int sys_stat_base;
static double prevtime = 0;
static double prevuser = 0;
static double prevsys = 0;
static struct rusage prevusage;
static int sysbase;
static ssize_t vm_size = 0;
static ssize_t vm_rss = 0;
static ssize_t vm_swap = 0;

static void
stat_cpu_usage_init ()
{
	sys_stat_base = stat_register_static ("sys", cpu_stat_names, nelem (cpu_stat_names));
	double curtime = get_current_time ();
	if (curtime == 0)
		return;
	if (getrusage(RUSAGE_SELF, &prevusage) != 0)
		return;
	prevtime = curtime;
	prevuser = timeval2double(&prevusage.ru_utime);
	prevsys = timeval2double(&prevusage.ru_stime);
}

static int
stat_read_rss() {
	static ev_tstamp last = 0;
	ev_tstamp cur = floor(ev_now() / 60);
	if (cur == last) {
		return vm_size != 0;
	}
	cur = last;
	FILE* f = fopen("/proc/self/status", "r");
	if (f == NULL) {
		return vm_size != 0;
	}
	char *line = NULL;
	size_t cap = 0, sz = 0;
	int cnt = 3;
	while (cnt > 0 && (sz = getline(&line, &cap, f)) > 0) {
		if (strncmp(line, "VmSize:", 7) == 0) {
			char *l = line + 7;
			while (*l > 0 && (*l < '0' || *l > '9')) l++;
			if (*l > 0)
				vm_size = (size_t)atol(l) * 1024;
			cnt--;
		} else if (strncmp(line, "VmRSS:", 6) == 0) {
			char *l = line + 6;
			while (*l > 0 && (*l < '0' || *l > '9')) l++;
			if (*l > 0)
				vm_rss = (size_t)atol(l) * 1024;
			cnt--;
		} else if (strncmp(line, "VmSwap:", 7) == 0) {
			char *l = line + 7;
			while (*l > 0 && (*l < '0' || *l > '9')) l++;
			if (*l > 0)
				vm_swap = (size_t)atol(l) * 1024;
			cnt--;
		} else if (strncmp(line, "volunt", 6) == 0) {
			break;
		}
	}
	fclose(f);
	if (line != NULL)
		free(line);
	return vm_size != 0;
}

static void
stat_cpu_usage()
{
	double curtime = 0, curuser = 0, cursys = 0;
	struct rusage curusage;
	if (stat_read_rss()) {
		stat_gauge_static(sysbase, VM_SIZE, vm_size);
		stat_gauge_static(sysbase, VM_RSS, vm_rss);
		stat_gauge_static(sysbase, VM_SWAP, vm_swap);
	}
	curtime = get_current_time();
	if (curtime == 0) {
		return;
	}
	if (getrusage(RUSAGE_SELF, &curusage) != 0) {
		return;
	}
	curuser = timeval2double(&curusage.ru_utime);
	cursys = timeval2double(&curusage.ru_stime);
	if (prevtime != 0) {
		double dlttime = curtime - prevtime;
		double userusage = 100 * (curuser - prevuser) / dlttime;
		double sysusage = 100 * (cursys - prevsys) / dlttime;
		double cpuusage = userusage + sysusage;
		stat_aggregate_static(sysbase, CPU_USER, userusage);
		stat_aggregate_static(sysbase, CPU_SYS, sysusage);
		stat_aggregate_static(sysbase, CPU, cpuusage);
		stat_aggregate_static(sysbase, MINOR_FAULT,
				curusage.ru_minflt - prevusage.ru_minflt);
		stat_aggregate_static(sysbase, MAJOR_FAULT,
				curusage.ru_majflt - prevusage.ru_majflt);
		stat_aggregate_static(sysbase, CTXSW_VOLUNT,
				curusage.ru_nvcsw - prevusage.ru_nvcsw);
		stat_aggregate_static(sysbase, CTXSW_INVOLUNT,
				curusage.ru_nivcsw - prevusage.ru_nivcsw);
	}
	prevtime = curtime;
	prevuser = curuser;
	prevsys = cursys;
	prevusage = curusage;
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

static ev_periodic stat_shift_all_periodic;
void
stat_init ()
{
	ev_periodic_init (&stat_shift_all_periodic, stat_shift_all, 0.999, 1, 0);
	ev_periodic_start (&stat_shift_all_periodic);
	stat_cpu_usage_init ();
#if CFG_lua_path
	luaO_require_or_panic ("stat", true, NULL);
#endif
}

static u64 hash_name(const char* str, int len) {
#define MULT1 0x6956abd6ed268a3bULL
#define MULT2 0xacd5ad43274593b1ULL
	u64 a = 0;
	u64 b = 0;
	if (len == 0) {
	} else if (len < 4) {
		u8 const * bs = (u8 const*)str;
		u64 v = bs[0] | (bs[len/2]<<8) | (bs[len-1]<<24);
		a = v;
		b = v;
	} else if (len <= 8) {
		u64 v1 = *(au32*)str;
		u64 v2 = *(au32*)(str+len-4);
		a = (v1<<32)|v2;
		b = (v2<<32)|v1;
	} else {
		u64 v;
		while (len > 8) {
			v = *(au64*)str;
			a ^= v; a=(a<<32)|(a>>32); a *= MULT1;
			b = (b<<32)|(b>>32); b^=v; b *= MULT2;
			str += 8;
			len -= 8;
		}
		v = *(au64*)(str+len-8);
		a ^= v; a=(a<<32)|(a>>32);
		b = (b<<32)|(b>>32); b ^= v;
	}
	a ^= (a >> 33) | ((u64)len << 32);
	b ^= b >> 33;
	a *= MULT1;
	b *= MULT2;
	a ^= a >> 32;
	b ^= b >> 32;
	a *= MULT1;
	b *= MULT2;
	return a ^ b ^ (a >> 32) ^ (b >> 33);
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

register_source()
