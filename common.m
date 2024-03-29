/**
 * @file
 * @brief Общие функции
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <stdlib.h>
#include <stdio.h>

#import <salloc.h>
#import <stat.h>
#import <say.h>

#import <mod/box/common.h>
#import <mod/box/tuple.h>
#import <mod/box/box.h>

/**
 * @brief Список символических имён для операций
 */
static char const* const g_box_ops[] = ENUM_STR_INITIALIZER(MESSAGES);

/**
 * @brief Дополнительная статистка по таблице (использование памяти)
 *
 * Используем динамические переменные, чтобы не возиться с доопределением
 * статических переменных.
 */
static void
object_space_stat_cb (int _base, void* _osp)
{
	struct object_space* osp = _osp;
	assert (osp && (osp->statbase == _base));

	char buf[128];
	int len;

	len = snprintf (buf, sizeof (buf) - 1, "space_%d_objects", osp->n);
	stat_gauge_named (_base, buf, len, [osp->index[0] size]);

	len = snprintf (buf, sizeof (buf) - 1, "space_%d_obj_bytes", osp->n);
	stat_gauge_named (_base, buf, len, osp->obj_bytes);

	len = snprintf (buf, sizeof (buf) - 1, "space_%d_slab_bytes", osp->n);
	stat_gauge_named (_base, buf, len, osp->slab_bytes);

	foreach_index (idx, osp)
	{
		len = snprintf (buf, sizeof (buf) - 1, "space_%d_ix_%d_slots", osp->n, idx->conf.n);
		stat_gauge_named (_base, buf, len, [idx slots]);

		len = snprintf (buf, sizeof (buf) - 1, "space_%d_ix_%d_size", osp->n, idx->conf.n);
		stat_gauge_named (_base, buf, len, [idx size]);

		len = snprintf (buf, sizeof (buf) - 1, "space_%d_ix_%d_bytes", osp->n, idx->conf.n);
		stat_gauge_named (_base, buf, len, [idx bytes]);
	}
}

const char*
box_op_name (u16 _op)
{
	return g_box_ops[_op];
}

void
object_space_stat_init (u16 _sid, struct object_space* _osp)
{
	assert (_osp);
	assert (_osp->statbase < 0);

	//
	// Набор буферов под имена переменных. Используем статическую память,
	// так как функции не параллелятся и можно не насиловать стек
	//
	static char bufs[BSS_MAX][128] = {};

	//
	// Полный набор статистических переменных для таблицы, собранных в
	// непрерывный массив. В массиве bufs указатели bufs[i] идут не подряд,
	// что связано с внутренней построчной организацией массива
	//
	// Массив инициализируем только один раз при первом вызове функции
	//
	static const char* names[BSS_MAX] = {};
	if (!names[0])
	{
		for (int i = 0; i < nelem (names); ++i)
			names[i] = bufs[i];
	}

	//
	// Заполняем имена статистических переменных для таблицы
	//
	snprintf (bufs[BSS_INSERT], sizeof (bufs[BSS_INSERT]) - 1, "space_%d_INSERT", _osp->n);
	snprintf (bufs[BSS_UPDATE], sizeof (bufs[BSS_UPDATE]) - 1, "space_%d_UPDATE", _osp->n);
	snprintf (bufs[BSS_DELETE], sizeof (bufs[BSS_DELETE]) - 1, "space_%d_DELETE", _osp->n);

	//
	// Заполняем имена статистических переменных для индексов таблицы
	//
	for (int i = 0; i < MAX_IDX; ++i)
	{
		snprintf (bufs[BSS_SELECT_IDX0 + i], sizeof (bufs[BSS_SELECT_IDX0 + i]) - 1,
				  "space_%d_ix_%d_SELECT", _osp->n, i);
		snprintf (bufs[BSS_SELECT_TIME_IDX0 + i], sizeof (bufs[BSS_SELECT_TIME_IDX0 + i]) - 1,
				  "space_%d_ix_%d_SELECT_TIME", _osp->n, i);
		snprintf (bufs[BSS_SELECT_KEYS_IDX0 + i], sizeof (bufs[BSS_SELECT_KEYS_IDX0 + i]) - 1,
				  "space_%d_ix_%d_SELECT_KEYS", _osp->n, i);
		snprintf (bufs[BSS_SELECT_TUPLES_IDX0 + i], sizeof (bufs[BSS_SELECT_TUPLES_IDX0 + i]) - 1,
				  "space_%d_ix_%d_SELECT_TUPLES", _osp->n, i);
	}

	//
	// Регистрируем блоки статистики для таблицы с привязкой к шарду
	//
	char buf[128];
	snprintf (buf, sizeof (buf) - 1, "shard_%"PRIu16"_box", _sid);
	_osp->statbase = stat_register_any (buf, object_space_stat_cb, _osp, names, BSS_MAX);
}

void
object_space_stat_free (struct object_space* _osp)
{
	if (_osp->statbase > -1)
		stat_unregister (_osp->statbase);
	_osp->statbase = -1;
}

void
box_stat_sum (struct Box* _self, int _name, double _v)
{
	assert (_self && (_self->statbase > -1));

	stat_sum_static (_self->statbase, _name, _v);
}

void
box_stat_aggregate (struct Box* _self, int _name, double _v)
{
	assert (_self && (_self->statbase > -1));

	stat_aggregate_static (_self->statbase, _name, _v);
}

void
box_stat_sum_named (struct Box* _self, const char* _name, int _n, double _v)
{
	assert (_self && (_self->statbase > -1));

	stat_sum_named (_self->statbase, _name, _n, _v);
}

void
box_stat_aggregate_named (struct Box* _self, const char* _name, int _n, double _v)
{
	assert (_self && (_self->statbase > -1));

	stat_aggregate_named (_self->statbase, _name, _n, _v);
}

void
box_osp_stat_sum (struct object_space* _osp, int _name, double _v)
{
	assert (_osp);

	if (_osp->statbase > -1)
		stat_sum_static (_osp->statbase, _name, _v);
}

void
box_osp_stat_aggregate (struct object_space* _osp, int _name, double _v)
{
	assert (_osp);

	if (_osp->statbase > -1)
		stat_aggregate_static (_osp->statbase, _name, _v);
}

void
box_stat_init (struct Box* _self)
{
	assert (_self);

	char buf[128];
	snprintf (buf, sizeof (buf) - 1, "shard_%"PRIu16"_box", [[_self shard] id]);

	_self->statbase = stat_register_static (buf, g_box_ops, nelem (g_box_ops));
}

void
box_stat_free (struct Box* _self)
{
	assert (_self);

	if (_self->statbase > -1)
		stat_unregister (_self->statbase);
	_self->statbase = -1;
}

void
bytes_usage (struct object_space* _osp, struct tnt_object* _obj, int _sign)
{
	switch (_obj->type)
	{
		case BOX_SMALL_TUPLE:
			_osp->obj_bytes += _sign*(tuple_bsize (_obj) + box_small_tuple_overhead);
			break;

		case BOX_TUPLE:
			_osp->obj_bytes += _sign*(tuple_bsize (_obj) + box_tuple_overhead);
			break;

		default:
			panic ("%s: unknown tuple type:%"PRIu8, __func__, _obj->type);
			break;
	}

	_osp->slab_bytes += _sign*salloc_usable_size (_obj);
}

const char*
dump (const void* _data, size_t _len)
{
	//
	// Массив для преобразования байт в их шестнадцатеричные представления
	//
	static const char hex[] = {'0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F'};

	//
	// Буфер для формирования текстового представления дампа памяти
	//
	static char buf[1024];

	//
	// Указатель для заполнения буфера
	//
	char* p = buf;

	//
	// Заполняем буфер текстовым представлением байт памяти в виде
	// шестнадцатеричных цифр
	//
	size_t i = 0;
	for (; (i < _len) && (p < (buf + sizeof (buf) - 3)); ++i)
	{
		if (p > buf)
			*p++ = ',';
		*p++ = hex[((const u8*)_data)[i] >> 4];
		*p++ = hex[((const u8*)_data)[i] & 0x0F];
	}

	//
	// Закрываем текущую сгенерированную строку
	//
	*p = '\0';

	//
	// Если дамп не уместился полностью в буфере
	//
	if (i < _len)
	{
		//
		// Заполняем последние четыре байта буфера последовательностью ...\0
		//
		// Если это затрёт часть вывода, то не страшно, всё равно хвоста дампа
		// нет
		//
		p = buf + sizeof (buf) - 1;
		*p-- = '\0';
		*p-- = '.';
		*p-- = '.';
		*p-- = '.';
	}

	return buf;
}

register_source ()
