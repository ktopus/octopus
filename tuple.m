/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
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
#include <objc.h>
#include <assert.h>

#include <salloc.h>
#include <say.h>
#include <net_io.h>

#include <mod/box/common.h>
#include <mod/box/tuple.h>
#include <mod/box/op.h>

/**
 * @brief Заглушка для настройки пула распределителя памяти
 *
 * Для распределения памяти под эти два типа объектов используем один
 * и тот же пул по объекту наибольшего размера. Это позволяет уменьшить
 * фрагментацию памяти мелкими объектами.
 */
union box_phi_union
{
	struct box_phi phi;
	struct box_phi_cell cell;
};

/**
 * @brief slab-кэш для распределения объектов box_phi и box_phi_cell
 */
static struct salloc_cache g_phi_cache;

void __attribute__((noreturn))
bad_object_type (void)
{
	raise_fmt ("bad object type");
}

struct tnt_object*
tuple_alloc (unsigned _cardinality, unsigned _size)
{
	struct tnt_object* obj = NULL;

	//
	// Если данные объекта могут быть упакованы компактно, то создаём
	// компактный объект
	//
	if ((_cardinality < 256) && (_size < 256))
	{
		obj = object_alloc (BOX_SMALL_TUPLE, 0, sizeof (struct box_small_tuple) + _size);

		struct box_small_tuple* tuple = box_small_tuple (obj);
		tuple->bsize       = _size;
		tuple->cardinality = _cardinality;
	}
	//
	// Иначе создаём обычный объект. Обычный объект создаётся со счётчиком
	// ссылок, так как при добавлении его в вывод мы не копируем его в буфер,
	// а добавляем туда ссылку. Это позволяет ускорить обработку объектов,
	// которые занимают много памяти
	//
	else
	{
		obj = object_alloc (BOX_TUPLE, 1, sizeof (struct box_tuple) + _size);
		object_incr_ref (obj);

		struct box_tuple* tuple = box_tuple (obj);
		tuple->bsize       = _size;
		tuple->cardinality = _cardinality;
	}

	say_debug3 ("%s (%u, %u) = %p", __func__, _cardinality, _size, obj->data);
	return obj;
}

void
tuple_free (struct tnt_object* _obj)
{
	assert (_obj);

	say_debug ("%s: (%p) of type (%i)", __func__, _obj, _obj->type);

	switch (_obj->type)
	{
		case BOX_SMALL_TUPLE:
			object_free (_obj);
			break;

		case BOX_TUPLE:
			object_decr_ref (_obj);
			break;

		default:
			//
			// Здесь не используется bad_object_type, так как это приведёт к
			// утечке памяти
			//
			panic ("%s: unknown tuple type:%"PRIu8, __func__, _obj->type);
	}
}

int
tuple_valid (struct tnt_object* _obj)
{
	assert (_obj);

	@try
	{
		//
		// Явно заданный размер объекта должен совпадать с вычисленным по его полям
		//
		return fields_bsize (tuple_cardinality (_obj), tuple_data (_obj), tuple_bsize (_obj)) == tuple_bsize (_obj);
	}
	@catch (Error* e)
	{
		say_error ("%s: %s", __func__, [e reason]);
		[e release];
		return 0;
	}
}

int
tuple_bsize (struct tnt_object* _obj)
{
	assert (_obj);

	switch (_obj->type)
	{
		case BOX_TUPLE:
			return box_tuple (_obj)->bsize;

		case BOX_SMALL_TUPLE:
			return box_small_tuple (_obj)->bsize;

		case BOX_PHI:
			return tuple_bsize (phi_obj (_obj));

		default:
			bad_object_type ();
	}
}

int
tuple_cardinality (struct tnt_object* _obj)
{
	assert (_obj);

	switch (_obj->type)
	{
		case BOX_TUPLE:
			return box_tuple (_obj)->cardinality;

		case BOX_SMALL_TUPLE:
			return box_small_tuple (_obj)->cardinality;

		case BOX_PHI:
			return tuple_cardinality (phi_obj (_obj));

		default:
			bad_object_type ();
	}
}

void*
tuple_data (struct tnt_object* _obj)
{
	assert (_obj);

	switch (_obj->type)
	{
		case BOX_TUPLE:
			return box_tuple (_obj)->data;

		case BOX_SMALL_TUPLE:
			return box_small_tuple (_obj)->data;

		case BOX_PHI:
			return tuple_data (phi_obj (_obj));

		default:
			bad_object_type ();
	}
}

const void*
next_field (const void* _f)
{
	assert (_f);

	//
	// Размер поля. Одновременно указатель _f смещается на начало
	// данных поля
	//
	u32 size = 0;
	_f = varint32_load (_f, &size);

	//
	// Следующее поле объекта
	//
	return _f + size;
}

ssize_t
fields_bsize (u32 _cardinality, const void* _data, u32 _len)
{
	//
	// Буфер для чтения данных из объекта
	//
	struct vbuf tmp;
	vbuf_ro (&tmp, _data, _len);

	//
	// Читаем все поля объекта
	//
	for (int i = 0; i < (int)_cardinality; ++i)
		vbuf_read_f (&tmp);

	//
	// Возвращаем реальный размер объекта, посчитанный по его полям
	//
	return tmp.ptr - _data;
}

const void*
tuple_field (struct tnt_object* _obj, int _i)
{
	assert (_obj);

	//
	// Проверяем, что индекс поля меньше числа полей объекта
	//
	if (_i >= tuple_cardinality (_obj))
		return NULL;

	//
	// Первое поле объекта
	//
	const void* f = tuple_data (_obj);

	//
	// Последовательно идём по всем полям пока не дойдём до поля
	// с заданным индексом
	//
	while (_i-- > 0)
		f = next_field (f);

	//
	// Возвращаем указатель на заданное поле
	//
	return f;
}

const void*
net_wbuf_add_tuple (net_wbuf* _wbuf, struct tnt_object* _obj)
{
	assert (_wbuf);
	assert (_obj);

	switch (_obj->type)
	{
		case BOX_SMALL_TUPLE:
		{
			struct box_small_tuple* small_tuple = box_small_tuple (_obj);

			//
			// Компактный объект передаётся как обычный объект, чтобы не
			// усложнять протокол. Память под него распределяется в пуле
			// буфера и будет удалена вместе с ним
			//
			struct box_tuple* tuple = net_wbuf_add_alloc (_wbuf, sizeof (struct box_tuple) + small_tuple->bsize);
			tuple->bsize       = small_tuple->bsize;
			tuple->cardinality = small_tuple->cardinality;
			memcpy (tuple->data, small_tuple->data, small_tuple->bsize);
			return tuple;
		}

		case BOX_TUPLE:
		{
			//
			// Объект для вывода в буфер
			//
			struct box_tuple* tuple = box_tuple (_obj);

			//
			// Полный размер объекта вместе с заголовком
			//
			size_t size = sizeof (struct box_tuple) + tuple->bsize;

			//
			// Вывод объекта в буфер
			//
			return net_wbuf_add_obj (_wbuf, _obj, tuple, size);
		}

		case BOX_PHI:
			//
			// Структура box_phi является внутренней и на сторону клиента не
			// передаётся
			//
			assert (false);

		default:
			bad_object_type ();
	}

	return NULL;
}

struct box_phi*
phi_alloc (Index<BasicIndex>* _idx, struct tnt_object* _obj, struct box_op* _bop)
{
	assert (_idx);
	assert (!_obj || (_obj->type != BOX_PHI));
	assert (_bop);

	//
	// Получаем блок памяти из фиксированного slab-кэша
	//
	struct box_phi* phi = salloc_cache_alloc (&g_phi_cache);
	//
	// ... и гарантируем его начальное состояние
	//
	bzero (phi, sizeof (*phi));

	//
	// Заполняем поля
	//
	phi->header.type = BOX_PHI;
	phi->index       = _idx;
	phi->obj         = _obj;
	phi->bop         = _bop;
	TAILQ_INIT (&phi->cells);

	say_debug3 ("%s: %p index:%i obj:%p", __func__, phi, _idx->conf.n, _obj);
	return phi;
}

struct box_phi_cell*
phi_cell_alloc (struct box_phi* _phi, struct tnt_object* _obj, struct box_op* _bop)
{
	assert (_phi);
	assert (!_obj || (_obj->type != BOX_PHI));
	assert (_bop);

	//
	// Получаем блок памяти из фиксированного slab-кэша
	//
	struct box_phi_cell* cell = salloc_cache_alloc (&g_phi_cache);
	//
	// ... и гарантируем его начальное состояние
	//
	bzero (cell, sizeof (*cell));

	//
	// Заполняем поля
	//
	cell->phi = _phi;
	cell->obj = _obj;
	cell->bop = _bop;

	//
	// Добавляем версию объекта в список версий объекта в индексе
	//
	TAILQ_INSERT_TAIL (&_phi->cells, cell, phi_link);

	say_debug3 ("%s: index:%d phi:%p cell:%p obj:%p", __func__, cell->phi->index->conf.n, cell->phi, cell, cell->obj);
	return cell;
}

void
phi_free (struct box_phi* _phi)
{
	sfree (_phi);
}

void
phi_cell_free (struct box_phi_cell* _cell)
{
	assert (_cell && _cell->bop);

	//
	// Убираем изменение из списка изменений, привязанных к операции
	//
	TAILQ_REMOVE (&_cell->bop->cells, _cell, bop_link);
	bzero (&_cell->bop_link, sizeof (_cell->bop_link));

	//
	// Удаляем изменение из памяти
	//
	sfree (_cell);
}

struct tnt_object*
phi_obj (struct tnt_object* _obj)
{
	assert (_obj->type == BOX_PHI);

	struct box_phi* phi = box_phi (_obj);

	return phi->obj ? phi->obj : TAILQ_FIRST (&phi->cells)->obj;
}

struct tnt_object*
phi_left (struct tnt_object* _obj)
{
	if (_obj && (_obj->type == BOX_PHI))
		_obj = box_phi (_obj)->obj;

	assert (!_obj || (_obj->type != BOX_PHI));
	return _obj;
}

struct tnt_object*
phi_right (struct tnt_object* _obj)
{
	if (_obj && (_obj->type == BOX_PHI))
		_obj = TAILQ_LAST (&box_phi (_obj)->cells, phi_cells)->obj;

	assert (!_obj || (_obj->type != BOX_PHI));
	return _obj;
}

struct tnt_object*
tuple_visible_left (struct tnt_object* _obj)
{
	return phi_left (_obj);
}

struct tnt_object*
tuple_visible_right (struct tnt_object* _obj)
{
	return phi_right (_obj);
}

bool
tuple_match (const struct index_conf* _ic, struct tnt_object* _obj)
{
	assert (_ic);
	assert (_obj && (_obj->type != BOX_PHI));

	//
	// Проверку делаем только для индексов, помеченных как частичные,
	// для остальных считаем что все записи должны им соответствовать
	//
	if (_ic->notnull)
	{
		//
		// Если число полей в записи не соответствует индексу, то и
		// запись в целом не может быть включена в индекс (то есть
		// считаем, что отсутствующие поля имеют NULL значения)
		//
		// Таким образом частичные индексы позволяют игнорировать
		// записи, которые вообще не содержат нужных полей ни в
		// каком виде
		//
		if (tuple_cardinality (_obj) < _ic->min_tuple_cardinality)
			return false;

		//
		// Чтобы ускорить проверку выполняем итеративный проход по полям
		// записи а не сканируем запись каждый раз с начала
		//
		u8          fxp = 0;
		const void* tfp = tuple_data (_obj);

		//
		// По всем полям индекса
		//
		// NULL значения могут находиться в полях любых типов, достаточно
		// записать в соответствующую позицию поле с нулевой длиной. Таким
		// образом можно создавать частичные индексы для записей, которые
		// могут содержать NULL поля даже для типов данных отличных от
		// STRING. Такие записи просто не будут включаться в частичный
		// индекс
		//
		for (int f = 0; f < _ic->cardinality; ++f)
		{
			//
			// Идём по массиву fill_order, в котором все индексируемые поля
			// перечислены в порядке их следования в записи. Это позволяет
			// идти по записи в порядке следования полей без возвратов
			//
			u8 n = _ic->fill_order[f];

			//
			// Идём от предыдущего поля до нужного
			//
			// Проверять, что индексируемое поле присутствует в записи не
			// надо, это уже было проверено ранее
			//
			for (u8 i = _ic->field[n].index - fxp; i > 0; --i)
				tfp = next_field (tfp);

			//
			// Проверяем длину поля и если она равна нулю то запись не
			// попадает в частичный индекс. Для этого достаточно проверить
			// только первый байт varint32 числа, если он равен нулю то и
			// всё число равно нулю
			//
			if ((*(const u8*)tfp) == 0)
				return false;

			//
			// Запоминаем индекс поля, до которого добрались
			//
			fxp = _ic->field[n].index;
		}
	}

	//
	// Запись должна попасть в индекс
	//
	return true;
}

void
phi_cache_init (void)
{
	salloc_cache_init (&g_phi_cache, sizeof (union box_phi_union), SALLOC_ARENA_GROW, "box/phi");
}

register_source ()
