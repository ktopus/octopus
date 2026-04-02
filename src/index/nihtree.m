/**
 * @file
 * @brief Реализация NIHTree
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <salloc.h>
#include <say.h>
#include <index.h>

static bool
nih_tuple_2_index_key (const void* _tkey, void* _ikey, void* _arg)
{
	NIHTree* t   = (NIHTree*)_arg;
	tnt_ptr* obj = (tnt_ptr*)_tkey;
	struct index_node* node = _ikey;
	t->dtor (tnt_ptr2obj (*obj), node, t->dtor_arg);
	return true;
}

static int
nih_index_key_cmp (const void* _a, const void* _b, void* _arg)
{
	NIHTree* t = (NIHTree*)_arg;
	const struct index_node* an = _a;
	const struct index_node* bn = _b;

	return t->compare (an, bn, t->dtor_arg);
}

static void*
nih_realloc (void* _old, size_t _nsize, void* _arg)
{
	static int                   nih_slabs_n = 0;
	static struct salloc_cache** nih_slabs   = NULL;

	NIHTree* t = (NIHTree*)_arg;

	if (_nsize == 0)
	{
		if (_old)
		{
			t->used_bytes -= salloc_usable_size (_old);
			sfree (_old);
		}

		return NULL;
	}

	//
	// Логика и причины выравнивания ровно такие же как и для twltree.
	// Подробности смотри там
	//
	_nsize = SALLOC_ALIGN_UP (_nsize, SALLOC_ALIGN);

	//
	// Ищем кэш для страниц соответствующего размера или место для вставки
	// нового. Алгоритм постоен так, что кэши упорядочены в списке от больших
	// размеров к меньшим
	//
	struct salloc_cache *cache = NULL;
	int i = 0;
	for (; i < nih_slabs_n; ++i)
	{
		//
		// Нашли кэш для страниц ровно такого размера, как нам нужно
		//
		if (_nsize == nih_slabs[i]->item_size)
		{
			cache = nih_slabs[i];
			break;
		}

		//
		// Если остались только кэши для страниц меньшего размера то дальше
		// смотреть нет смысла
		//
		if (nih_slabs[i]->item_size < _nsize)
			break;
	}

	//
	// Если кэш не найден, то вставляем новый на найденное место. Страницы
	// могут распределяться произвольно а не в каком-то определённом порядке
	// размеров
	//
	if (!cache)
	{
		cache = xcalloc (1, sizeof (struct salloc_cache));
		salloc_cache_init (cache, _nsize, SALLOC_ARENA_GROW, "nih_tree");
		assert (_nsize == cache->item_size);

		nih_slabs = xrealloc (nih_slabs, sizeof (nih_slabs[0])*(nih_slabs_n + 1));
		memmove (nih_slabs + i + 1, nih_slabs + i, sizeof (nih_slabs[0])*(nih_slabs_n - i));
		nih_slabs[i] = cache;
		++nih_slabs_n;
	}

	//
	// Кэш найден или создан, можно создавать страницу
	//
	void* new = salloc_cache_alloc (cache);
	if (!new)
		panic ("Out of memory");
	t->used_bytes += salloc_usable_size (new);
	if (_old)
	{
		size_t osize = salloc_usable_size (_old);
		memcpy (new, _old, MIN (_nsize, osize));
		t->used_bytes -= osize;
		sfree (_old);
	}
	return new;
}

static void
nih_slots_changed (int32_t _capa_dt, void* _arg)
{
	NIHTree* t = (NIHTree*)_arg;
	t->used_slots += _capa_dt;
}

static void
nih_raise (niherrcode_t _r)
{
	switch(_r)
	{
		case NIH_WRONG_CONFIG:
			index_raise ("Wrong config");
		case NIH_NOMEMORY:
			panic ("Out of memory");
		case NIH_SUPPORT:
			index_raise ("nih support");
		case NIH_DUPLICATE:
			index_raise ("Duplicate");
		case NIH_NOTFOUND:
			index_raise ("Not found");
		default:
			break;
	}
}

@implementation NIHTree
-(u32)
size
{
	return nihtree_count (&tree);
}

-(u32)
slots
{
	return used_slots;
}

-(size_t)
bytes
{
	return used_bytes;
}

-(void)
iterator_init_with_direction:(enum iterator_direction)_d
{
	nihtree_iter_init (&tree, &tconf, &iter,
					   (_d == iterator_forward) ? nihscan_forward : nihscan_backward);
}

-(void)
iterator_init_with_node:(const struct index_node*)_node direction:(enum iterator_direction)_d
{
	if (_node != &search_pattern)
		memcpy (&search_pattern, _node, node_size);

	nihtree_iter_init_set_buf (&tree, &tconf, &iter, &search_pattern,
							   (_d == iterator_forward) ? nihscan_forward : nihscan_backward,
							   &node_b);
}

-(uint32_t)
position_with_node:(const struct index_node*)_key
{
	return nihtree_key_position_buf (&tree, &tconf, _key, NULL, &node_b);
}

-(uint32_t)
position_with_object:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	return nihtree_key_position_buf (&tree, &tconf, &node_a, NULL, &node_b);
}

-(void)
clear
{
	nihtree_release (&tree, &tconf);
}

-(id)
free
{
	nihtree_release (&tree, &tconf);
	return [super free];
}
@end

@implementation NIHCompactTree
-(void)
set_sorted_nodes:(void*)_nodes count:(size_t)_count
{
	assert (node_size > 0);

	nihtree_release (&tree, &tconf);
	@try
	{
		if (_nodes && (_count > 0))
			nih_raise (nihtree_append (&tree, &tconf, index_node2ptr (_nodes, _count, node_size), _count));
	}
	@catch (...)
	{
		nihtree_release (&tree, &tconf);
		@throw;
	}
	@finally
	{
		free (_nodes);
	}
}

-(NIHCompactTree*)
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	[super init:_ic dtor:_dc];

	tconf.sizeof_key          = node_size;
	tconf.sizeof_tuple        = sizeof (tnt_ptr);
	tconf.nhrealloc           = nih_realloc;
	tconf.tuple_space_changed = nih_slots_changed;
	tconf.inner_max           = 128;
	tconf.leaf_max            = 32;
	tconf.tuple_2_key         = nih_tuple_2_index_key;
	tconf.key_cmp             = nih_index_key_cmp;
	tconf.key_tuple_cmp       = NULL;
	tconf.arg                 = self;
	nih_raise (nihtree_conf_init (&tconf));

	iter.max_height = 6;
	used_bytes = 0;
	used_slots = 0;

	assert (sizeof (iter) + sizeof (__iter_padding) >= nihtree_iter_need_size (iter.max_height));
	nihtree_init (&tree);
	return self;
}

-(void)
replace:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	tnt_ptr ptr = tnt_obj2ptr (_obj);
	niherrcode_t r = nihtree_insert_key_buf (&tree, &tconf, &ptr, true, &node_a, &search_pattern);
	if (r != NIH_OK)
		nih_raise (r);
}

-(int)
remove:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	niherrcode_t r = nihtree_delete_buf (&tree, &tconf, &node_a, &search_pattern);
	if ((r != NIH_OK) && (r != NIH_NOTFOUND))
		nih_raise (r);
	return r == NIH_OK;
}

-(void)
iterator_init_with_object:(struct tnt_object*)_obj direction:(enum iterator_direction)_d
{
	dtor (_obj, &search_pattern, dtor_arg);
	nihtree_iter_init_set_buf (&tree, &tconf, &iter, &search_pattern,
							   (_d == iterator_forward) ? nihscan_forward : nihscan_backward,
							   &node_a);
}

-(struct tnt_object*)
iterator_next
{
	tnt_ptr* r = nihtree_iter_next (&iter);
	return r ? tnt_ptr2obj (*r) : NULL;
}

- (struct tnt_object *)
iterator_next_check:(index_cmp_t)_check
{
	tnt_ptr* o;
	while ((o = nihtree_iter_next (&iter)))
	{
		struct index_node* r = GET_NODE (tnt_ptr2obj (*o), &node_b);
		switch (_check (&search_pattern, r, self->dtor_arg))
		{
			case 0:
				return tnt_ptr2obj(*o);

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
	tnt_ptr* r = nihtree_find_by_key_buf (&tree, &tconf, _node, NULL, &node_b);
	return r ? tnt_ptr2obj (*r) : NULL;
}
@end

register_source ()
