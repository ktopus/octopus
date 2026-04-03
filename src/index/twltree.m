/**
 * @file
 * @brief Реализация TWLTree
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <salloc.h>
#include <say.h>
#include <index.h>

static bool
twl_tuple_2_index_key (void* _ikey, const void* _tkey, void* _arg)
{
	TWLTree* t   = (TWLTree*)_arg;
	tnt_ptr* obj = (tnt_ptr*)_tkey;
	struct index_node* node = _ikey;
	t->dtor (tnt_ptr2obj (*obj), node, t->dtor_arg);
	return true;
}

static int
twl_index_key_cmp (const void* _a, const void* _b, void* _arg)
{
	TWLTree* t = (TWLTree*)_arg;
	const struct index_node* an = _a;
	const struct index_node* bn = _b;

	return -t->compare (bn, an, t->dtor_arg);
}

static struct twltree_conf_t twltree_fast_conf = {
	.index_key_free        = NULL,
	.tuple_key_2_index_key = NULL,
	.tuple_key_cmp         = twl_index_key_cmp,
	.index_key_cmp         = NULL,
	.page_sizes            = NULL,
	.page_sizes_n          = 0
};

static struct twltree_conf_t twltree_compact_conf = {
	.index_key_free        = NULL,
	.tuple_key_2_index_key = twl_tuple_2_index_key,
	.tuple_key_cmp         = NULL,
	.index_key_cmp         = twl_index_key_cmp,
	.page_sizes            = NULL,
	.page_sizes_n          = 0
};

/**
 * @brief Поиск индекса кэша в заданном списке, для элементов не меньших
 *        чем заданный размер
 */
static inline size_t
twl_lowerbound (struct salloc_cache** _slabs, size_t _slabs_n, size_t _nsize)
{
	assert (_slabs);
	assert (_slabs_n > 0);

	//
	// Сразу проверяем крайние случаи
	//
	if (_nsize <= _slabs[0]->item_size)
		return 0;
	if (_nsize  > _slabs[_slabs_n - 1]->item_size)
		return _slabs_n;

	//
	// Индексы первого и последнего элементов массива
	//
	size_t low  = 0;
	size_t high = _slabs_n;

	//
	// Пока диапазон поиска не пуст
	//
	size_t mid;
	while (low < high)
	{
		//
		// Середина диапазона поиска
		//
		mid = low + (high - low)/2;

		//
		// Если заданный размер меньше или равен размеру элементов кэшей
		// слева, то корректируем правую границу диапазона поиска
		//
		if (_nsize <= _slabs[mid]->item_size)
			high = mid;

		//
		// Иначе корректируем левую границу диапазона
		//
		else
			low = mid + 1;
	}

	assert ((low > 0) && (low < _slabs_n));
	return low;
}

/**
 * @brief Базовая функция изменения размера страницы
 */
static void*
twl_realloc (void* _old, size_t _nsize)
{
	static size_t                twl_slabs_n = 0;
	static struct salloc_cache** twl_slabs   = NULL;

	//
	// Если страница больше не нужна, то удаляем её
	//
	if (_nsize == 0)
	{
		if (_old)
			sfree (_old);
		return NULL;
	}

	//
	// Выравниваем размер страницы по правилам salloc
	//
	// FIXME: у нас больше не работает вариант с кэшами ровно под размеры
	//        страниц индексов из-за выравнивания в salloc для LUA (и для
	//        тестирования под address-sanitize). Поэтому хитрим, округляя
	//        размеры страниц как в salloc и вот этот размер и ищем
	//
	_nsize = SALLOC_ALIGN_UP (_nsize, SALLOC_ALIGN);

	//
	// Ищем кэш для страниц соответствующего размера или место для вставки
	// нового. Алгоритм постоен так, что кэши упорядочены в списке от больших
	// размеров к меньшим
	//
	// FIXME: может быть использовать что-то похожее на std::lower_bound,
	//        а не простой перебор? Кэши пересортируются от меньшим к большим,
	//        но здесь нам без разницы
	//
	struct salloc_cache* cache = NULL;
	size_t i = twl_slabs_n;
	if (twl_slabs)
	{
		i = twl_lowerbound (twl_slabs, twl_slabs_n, _nsize);
		if ((i < twl_slabs_n) && (twl_slabs[i]->item_size == _nsize))
			cache = twl_slabs[i];
	}

	//
	// Если кэш не найден, то вставляем новый на найденное место, сохраняя
	// таким образом упорядоченность от больших к меньшим размерам страниц
	//
	if (!cache)
	{
		//
		// Создаём новый кэш. На assert проверяем, что вновь созданный кэш
		// мы затем найдём для аналогично выровненного размера
		//
		cache = xcalloc (1, sizeof (struct salloc_cache));
		salloc_cache_init (cache, _nsize, SALLOC_ARENA_GROW, "twl_common");
		assert (_nsize == cache->item_size);

		//
		// Добавляем новый кэш в найденную позицию списка кэшей
		//
		twl_slabs = xrealloc (twl_slabs, sizeof (twl_slabs[0])*(twl_slabs_n + 1));
		memmove (twl_slabs + i + 1, twl_slabs + i, sizeof (twl_slabs[0])*(twl_slabs_n - i));
		twl_slabs[i] = cache;
		++twl_slabs_n;
	}

	//
	// Кэш найден или создан, можно создавать страницу
	//
	void* new = salloc_cache_alloc (cache);
	if (!new)
		panic ("Out of memory");
	if (_old)
	{
		size_t osize = salloc_usable_size (_old);
		memcpy (new, _old, MIN (_nsize, osize));
		sfree (_old);
	}
	return new;
}

/**
 * @brief Функция изменения размера страницы для компактного индекса
 *
 * Компактным индексам часто требуются мелкие странички. Для того, чтобы
 * каждый индекс не нарубал себе собственный сет мелочи используем заранее
 * заданный общий набор размеров. Таким образом в зоне мелких страниц все
 * индексы используют один и тот же набор кэшей для страничек. Это немного
 * увеличивает перерасход памяти внутри кэша, однако снижает общую нагрузку
 * на память, когда ради пары мелких страничек каждый индекс держит свой
 * собственный кэш со страницей salloc в несколько мегабайт.
 */
static void*
twl_compact_realloc (void* _old, size_t _nsize)
{
	static struct salloc_cache** twl_compact_slabs = NULL;

	//
	// Если страница больше не нужна, то удаляем её
	//
	if (_nsize == 0)
	{
		if (_old)
			sfree (_old);
		return NULL;
	}

	//
	// Для мелких размеров создаём набор таблиц по заданной конфигурации
	//
	// Здесь важно, чтобы размеры задавались от меньших к большим. На этом
	// построен алгоритм поиска подходящего кэша
	//
	if (!twl_compact_slabs)
	{
		assert (twltree_compact_conf.page_sizes_n != 0);

		twl_compact_slabs = xcalloc (twltree_compact_conf.page_sizes_n, sizeof (*twl_compact_slabs));
		for (u32 i = 0; i < twltree_compact_conf.page_sizes_n; ++i)
		{
			//
			// Размер здесь равен: 2*4 + 2*8 + 6*twltree.c::default_sizes[i]
			//
			size_t size = twltree_page_header_size () + sizeof (tnt_ptr)*twltree_compact_conf.page_sizes[i];

			twl_compact_slabs[i] = xcalloc (1, sizeof (struct salloc_cache));
			salloc_cache_init (twl_compact_slabs[i], size, SALLOC_ARENA_GROW, "twl_compact");
			assert (twl_compact_slabs[i]->item_size == SALLOC_ALIGN_UP (size, SALLOC_ALIGN));
		}
	}

	//
	// Пытаемся распределить память для страницы в кэшах для мелких страниц
	//
	void* new = NULL;
	{
		size_t i = twl_lowerbound (twl_compact_slabs, twltree_compact_conf.page_sizes_n, _nsize);
		if (i < twltree_compact_conf.page_sizes_n)
		{
			new = salloc_cache_alloc (twl_compact_slabs[i]);
			if (!new)
				panic ("Out of memory");
		}
	}

	//
	// Если страницу не удалось создать в кэше для мелких размеров, то
	// распределяем память для страницы в динамическом наборе кэшей
	//
	if (!new)
		return twl_realloc (_old, _nsize);

	//
	// Копируем данные в новую страницу и удаляем старую
	//
	if (_old)
	{
		size_t osize = salloc_usable_size (_old);
		memcpy (new, _old, MIN (_nsize, osize));
		sfree (_old);
	}

	return new;
}

static void
twl_raise (twlerrcode_t _r)
{
	switch (_r)
	{
		case TWL_WRONG_CONFIG:
			index_raise ("Wrong config");
		case TWL_NOMEMORY:
			panic ("Out of memory");
		case TWL_SUPPORT:
			index_raise ("twl support");
		case TWL_DUPLICATE:
			index_raise ("Duplicate");
		case TWL_NOTFOUND:
			index_raise ("Not found");
		default:
			break;
	}
}

@implementation TWLTree
-(u32)
size
{
	return tree.n_tuple_keys;
}

-(u32)
slots
{
	return tree.n_tuple_space;
}

-(size_t)
bytes
{
	return twltree_bytes (&tree);
}

-(void)
iterator_init_with_direction:(enum iterator_direction)_d
{
	twltree_iterator_init (&tree, &iter, (_d == iterator_forward) ? twlscan_forward : twlscan_backward);
}

-(void)
iterator_init_with_node:(const struct index_node*)_node direction:(enum iterator_direction)_d
{
	if (_node != &search_pattern)
		memcpy (&search_pattern, _node, node_size);

	twltree_iterator_init_set_index_key (&tree, &iter, &search_pattern,
										 (_d == iterator_forward) ? twlscan_forward : twlscan_backward);
}

- (void)
clear
{
	twltree_free (&tree);
	twl_raise (twltree_init (&tree));
}

- (id)
free
{
	twltree_free (&tree);
	return [super free];
}
@end

@implementation TWLFastTree
-(void)
set_sorted_nodes:(void*)_nodes count:(size_t)_count
{
	assert (node_size > 0);

	twltree_free (&tree);
	@try
	{
		if (!_nodes || (_count == 0))
			twl_raise (twltree_init (&tree));
		else
			twl_raise (twltree_bulk_load (&tree, _nodes, _count));
	}
	@catch (...)
	{
		twltree_free (&tree);
		@throw;
	}
	@finally
	{
		free (_nodes);
	}
}

-(TWLFastTree*)
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	[super init:_ic dtor:_dc];

	tree.conf             = &twltree_fast_conf;
	tree.tlrealloc        = twl_realloc;
	tree.sizeof_index_key = node_size;
	tree.sizeof_tuple_key = node_size;
	tree.arg              = self;

	twl_raise (twltree_init (&tree));
	return self;
}

-(void)
replace:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	twlerrcode_t r = twltree_insert (&tree, &node_a, true);
	if (r != TWL_OK)
		twl_raise (r);
}

-(int)
remove:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	twlerrcode_t r = twltree_delete (&tree, &node_a);
	if ((r != TWL_OK) && (r != TWL_NOTFOUND))
		twl_raise (r);
	return r == TWL_OK;
}

-(void)
iterator_init_with_object:(struct tnt_object*)_obj direction:(enum iterator_direction)_d
{
	dtor (_obj, &node_a, dtor_arg);
	twltree_iterator_init_set (&tree, &iter, &node_a,
							   (_d == iterator_forward) ? twlscan_forward : twlscan_backward);
}

-(struct tnt_object*)
iterator_next
{
	struct index_node* r = twltree_iterator_next (&iter);
	return r ? r->obj : NULL;
}

-(struct tnt_object*)
iterator_next_check:(index_cmp_t)_check
{
	struct index_node* r;
	while ((r = twltree_iterator_next (&iter)))
	{
		switch (_check (&search_pattern, r, self->dtor_arg))
		{
			case 0:
				return r->obj;

			case -1:
			case 1:
				return NULL;

			case 2:
				continue;
		}
	}

	return NULL;
}

-(struct tnt_object*)
find_node:(const struct index_node*)_node
{
	struct index_node* r = twltree_find_by_index_key (&tree, _node, NULL);
	return r ? r->obj : NULL;
}
@end

@implementation TWLCompactTree
-(void)
set_sorted_nodes:(void*)_nodes count:(size_t)_count
{
	assert (node_size > 0);

	twltree_free (&tree);
	@try
	{
		if (!_nodes || (_count == 0))
			twl_raise (twltree_init (&tree));
		else
			twl_raise (twltree_bulk_load (&tree, index_node2ptr (_nodes, _count, node_size), _count));
	}
	@catch (...)
	{
		twltree_free (&tree);
		@throw;
	}
	@finally
	{
		free (_nodes);
	}
}

-(TWLCompactTree*)
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	[super init:_ic dtor:_dc];

	tree.conf             = &twltree_compact_conf;
	tree.tlrealloc        = twl_compact_realloc;
	tree.sizeof_index_key = node_size;
	tree.sizeof_tuple_key = sizeof (tnt_ptr);
	tree.arg              = self;

	twl_raise (twltree_init (&tree));
	return self;
}

-(void)
replace:(struct tnt_object*)_obj
{
	tnt_ptr ptr = tnt_obj2ptr (_obj);
	twlerrcode_t r = twltree_insert (&tree, &ptr, true);
	if (r != TWL_OK)
		twl_raise (r);
}

-(int)
remove:(struct tnt_object*)_obj
{
	tnt_ptr ptr = tnt_obj2ptr (_obj);
	twlerrcode_t r = twltree_delete (&tree, &ptr);
	if ((r != TWL_OK) && (r != TWL_NOTFOUND))
		twl_raise (r);
	return r == TWL_OK;
}

-(void)
iterator_init_with_object:(struct tnt_object*)_obj direction:(enum iterator_direction)_d
{
	tnt_ptr ptr = tnt_obj2ptr (_obj);
	twltree_iterator_init_set (&tree, &iter, &ptr, (_d == iterator_forward) ? twlscan_forward : twlscan_backward);
}

-(struct tnt_object*)
iterator_next
{
	tnt_ptr* r = twltree_iterator_next (&iter);
	return r ? tnt_ptr2obj (*r) : NULL;
}

-(struct tnt_object*)
iterator_next_check:(index_cmp_t)_check
{
	struct index_node* node_b = alloca (node_size);

	tnt_ptr* o;
	while ((o = twltree_iterator_next (&iter)))
	{
		struct index_node* r = GET_NODE (tnt_ptr2obj (*o), node_b);
		switch (_check (&search_pattern, r, self->dtor_arg))
		{
			case 0:
				return tnt_ptr2obj (*o);

			case -1:
			case 1:
				return NULL;

			case 2:
				continue;
		}
	}

	return NULL;
}

-(struct tnt_object*)
find_node:(const struct index_node*)_node
{
	tnt_ptr* r = twltree_find_by_index_key (&tree, _node, NULL);
	return r ? tnt_ptr2obj (*r) : NULL;
}
@end

register_source ()
