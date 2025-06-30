/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014 Yuriy Vostrikov
 * Copyright (C) 2014 Sokolov Yurii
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
#include <stdio.h>
#include <stdlib.h>

//#include <third_party/qsort_arg.h>
#include <third_party/ptr_hash.h>
#include <index.h>

#define KNUTH_MULT 0x5851f42d4c957f2dULL

static u64
hash_key32 (void* _h _unused_, u64 _key)
{
	struct index_node* n = (struct index_node*)(uintptr_t)_key;

	u64 s = 0xbada5515bad^n->key.u32;
	s ^= s >> 11;
	s ^= s >> 13;
	s *= KNUTH_MULT;

	return s;
}

static u64
hash_object32 (void* _h, void* _o)
{
	PHash* h = _h;

	struct tnt_object* o = (struct tnt_object*)_o;
	h->dtor (o, &h->search_pattern, h->dtor_arg);

	u64 s = 0xbada5515bad^h->search_pattern.key.u32;
	s ^= s >> 11;
	s ^= s >> 13;
	s *= KNUTH_MULT;

	return s;
}

static int
equal_key32 (void* _h, void* _o, u64 _key)
{
	PHash* h = _h;

	struct index_node* n = (struct index_node*)(uintptr_t)_key;
	struct tnt_object* o = (struct tnt_object*)_o;
	h->dtor (o, &h->search_pattern, h->dtor_arg);

	return n->key.u32 == h->search_pattern.key.u32;
}

static u64
hash_key (void* _h, u64 _key)
{
	PHash* h = _h;

	struct index_node* n = (struct index_node*)(uintptr_t)_key;

	return gen_hash_node (n, &h->conf);
}

static u64
hash_object (void* _h, void* _o)
{
	PHash* h = _h;

	struct tnt_object* o = (struct tnt_object*)_o;
	h->dtor (o, &h->search_pattern, h->dtor_arg);

	return gen_hash_node (&h->search_pattern, &h->conf);
}

static int
equal_key (void* _h, void* _o, u64 _key)
{
	PHash* h = _h;

	struct index_node* n = (struct index_node*)(uintptr_t)_key;
	struct tnt_object* o = (struct tnt_object*)_o;
	h->dtor (o, &h->search_pattern, h->dtor_arg);

	return h->eq (n, &h->search_pattern, &h->conf);
}

static const struct ptr_hash_desc num32 =
	{
		.hash       = hash_object32,
		.hashKey    = hash_key32,
		.equalToKey = equal_key32
	};

static const struct ptr_hash_desc generic =
	{
		.hash       = hash_object,
		.hashKey    = hash_key,
		.equalToKey = equal_key
	};

@implementation PHash
-(id)
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	[super init:_ic dtor:_dc];

	h = malloc (sizeof (struct ptr_hash));
	memset (h, 0, sizeof (*h));

	int type = _ic->field[0].type;
	if ((_ic->cardinality == 1) && ((type == UNUM32) || (type == SNUM32) || (type == UNUM8) || (type == SNUM8) || (type == UNUM16) || (type == SNUM16)))
		h->desc = &num32;
	else
		h->desc = &generic;

	return self;
}

-(void)
clear
{
	ph_destroy (h, self);
}

-(void)
free
{
	ph_destroy (h, self);
	free (h);

	[super free];
}

-(struct tnt_object*)
get:(u32)_i
{
	return ph_iter_fetch (h, _i);
}

-(void)
resize:(u32)_buckets
{
	ph_resize (h, _buckets, self);
}

-(struct tnt_object*)
find_key:(struct tbuf*)_key cardinalty:(u32)_cardinality
{
	init_pattern (_key, _cardinality, &node_a, dtor_arg);
	return ph_get_key (h, (uintptr_t)&node_a, self);
}

-(struct tnt_object*)
find_obj:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	return ph_get_key (h, (uintptr_t)&node_a, self);
}

-(struct tnt_object*)
find_node:(const struct index_node*)_node
{
	return ph_get_key (h, (uintptr_t)_node, self);
}

-(u32)
size
{
	return h->size;
}

-(u32)
slots
{
	return ph_capa (h);
}

-(size_t)
bytes
{
	return ph_bytes (h);
}

-(void)
replace:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	ph_insert (h, _obj, (uintptr_t)&node_a, self);
}

-(int)
remove:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	return ph_delete_key (h, (uintptr_t)&node_a, self) != NULL;
}

-(struct tnt_object*)
iterator_next
{
	struct tnt_object* obj = NULL;
	while ((iter != SIZE_MAX) && !obj)
	{
		obj  = ph_iter_fetch (h, iter);
		iter = ph_iter_next (h, iter);
	}

	return obj;
}

-(void)
iterator_init_with_object:(struct tnt_object*)_obj
{
	dtor (_obj, &node_a, dtor_arg);
	iter = ph_get_key_iter (h, (uintptr_t)&node_a, self);
}

-(void)
iterator_init_with_node:(const struct index_node*)_node
{
	iter = ph_get_key_iter (h, (uintptr_t)_node, self);
}

-(void)
iterator_init_with_key:(struct tbuf*)_key cardinalty:(u32)_cardinality
{
	init_pattern (_key, _cardinality, &node_a, dtor_arg);
	iter = ph_get_key_iter (h, (uintptr_t)&node_a, self);
}
@end
