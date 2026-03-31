/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Yuriy Vostrikov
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

#include <util.h>
#include <fiber.h>
#include <assoc.h>
#include <index.h>
#include <say.h>
#include <third_party/qsort_arg.h>

@implementation Tree

- (int)
eq:(struct tnt_object *)obj_a :(struct tnt_object *)obj_b
{
	struct index_node* node_b = alloca (node_size);
	struct index_node* na = GET_NODE (obj_a, &node_a);
	struct index_node* nb = GET_NODE (obj_b,  node_b);

	return eq (na, nb, self->dtor_arg);
}

-(index_cmp_t)
compare
{
	return compare;
}

- (u32)
size
{
	raise_fmt("Subclass responsibility");
	return 0;
}

- (u32)
slots
{
	raise_fmt("Subclass responsibility");
	return 0;
}

- (size_t)
bytes
{
	raise_fmt("Subclass responsibility");
	return 0;
}

- (void)
clear
{
	raise_fmt("Subclass responsibility");
}

- (struct tnt_object *)
find_key:(struct vbuf *)key_data cardinalty:(u32)cardinality
{
	init_pattern(key_data, cardinality, &node_a, dtor_arg);
	return [self find_node: &node_a];
}

- (struct tnt_object *)
find_obj:(struct tnt_object *)obj
{
	dtor(obj, &node_a, dtor_arg);
	return [self find_node: &node_a];
}

- (struct tnt_object *)
find_node:(const struct index_node *)node
{
	raise_fmt("Subclass responsibility");
	(void)node;
	return 0;
}

- (void)
replace:(struct tnt_object *)obj
{
	raise_fmt("Subclass responsibility");
	(void)obj;
}

- (int)
remove:(struct tnt_object *)obj
{
	raise_fmt("Subclass responsibility");
	(void)obj;
	return 0;
}

- (void)
iterator_init
{
	[self iterator_init_with_direction:iterator_forward];
}

- (void)
iterator_init_with_key:(struct vbuf *)key_data cardinalty:(u32)cardinality
{
	[self iterator_init_with_key:key_data cardinalty:cardinality direction:iterator_forward];
}

- (void)
iterator_init_with_object:(struct tnt_object *)obj
{
	[self iterator_init_with_object:obj direction:iterator_forward];
}

- (void)
iterator_init_with_node:(const struct index_node *)node
{
	[self iterator_init_with_node:node direction:iterator_forward];
}

- (void)
iterator_init_with_direction:(enum iterator_direction)direction
{
	(void)direction;
	raise_fmt("Subclass responsibility");
}

- (void)
iterator_init_with_key:(struct vbuf*)key_data
	    cardinalty:(u32)cardinality
	     direction:(enum iterator_direction)direction
{
	if (cardinality == 0) {
		[self iterator_init_with_direction: direction];
	} else {
		init_pattern(key_data, cardinality, &search_pattern, dtor_arg);
		[self iterator_init_with_node: &search_pattern direction: direction];
	}
}

- (void)
iterator_init_with_node:(const struct index_node *)node direction:(enum iterator_direction)direction
{
	raise_fmt("Subclass responsibility");
	(void)node; (void)direction;
}

- (void)
iterator_init_with_object:(struct tnt_object *)obj direction:(enum iterator_direction)direction
{
	raise_fmt("Subclass responsibility");
	(void)obj; (void)direction;
}

- (struct tnt_object *)
iterator_next
{
	raise_fmt("Subclass responsibility");
	return NULL;
}

- (struct tnt_object *)
iterator_next_check:(index_cmp_t)check
{
	raise_fmt("Subclass responsibility");
	(void)check;
	return NULL;
}

-(size_t)
sort_nodes:(void*)_nodes count:(size_t)_count onduplicate:(ixsort_on_duplicate)_ondup arg:(void*)_arg
{
	//
	// Сортируем массив ключей
	//
	qsort_arg (_nodes, _count, node_size, compare, dtor_arg);

	//
	// Ищем дубликаты начиная со второго ключа (если ключ один, то дубликатов
	// нет по определению)
	//
	size_t dups = 0;
	for (size_t i = 1; i < _count; ++i)
	{
		//
		// Поскольку ключи отсортированы, то дубликаты расположены строго подряд
		//
		struct index_node* prev = (struct index_node*)(_nodes + (i - 1)*node_size);
		struct index_node* node = (struct index_node*)(_nodes + (i - 0)*node_size);

		//
		// Сравниваем текущий и предыдущий узел
		//
		int r = compare (prev, node, dtor_arg);
		//
		// Поскольку ключи отсортированы, то предыдущий ключ не может быть
		// "больше" последующего
		//
		assert (r <= 0);

		//
		// Если для индекса задана уникальность записей и текущий ключ является
		// дубликатом предыдущего
		//
		if (conf.unique && (r == 0))
		{
			//
			// Увеличиваем общее число найденных дубликатов
			//
			++dups;

			//
			// Если задана функция реагирования на найденные дубликаты, то
			// вызываем её, передавая ей параметры сортировки, а так же
			// предыдущий и текущий дублирующиеся ключи индекса и позицию
			// дубликата в массиве ключей
			//
			if (_ondup)
				_ondup (_arg, prev, node, i);
		}
	}

	return dups;
}

-(void)
set_sorted_nodes:(void*)_nodes count:(size_t)_count
{
	(void)_nodes;
	(void)_count;

	raise_fast ("Subclass responsibility");
}
@end

register_source()
