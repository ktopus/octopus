/**
 * @file
 * @brief Реализация PHash
 * @author Yuriy Vostrikov
 * @author Yuriy Sokolov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <stdio.h>
#include <stdlib.h>

#include <palloc.h>
#include <index.h>

#include <third_party/ptr_hash.h>

#define PH_SMALL_PAGE (1 << 15)
#include <third_party/ptr_hash.c>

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

	struct index_node* node_b = alloca (h->node_size);
	h->dtor (o, node_b, h->dtor_arg);
	return hash_key32 (_h, (uintptr_t)node_b);
}

static int
equal_key32 (void* _h, void* _o, u64 _key)
{
	PHash* h = _h;

	struct index_node* n = (struct index_node*)(uintptr_t)_key;
	struct tnt_object* o = (struct tnt_object*)_o;

	struct index_node* node_b = alloca (h->node_size);
	h->dtor (o, node_b, h->dtor_arg);
	return n->key.u32 == node_b->key.u32;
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

	struct index_node* node_b = alloca (h->node_size);
	h->dtor (o, node_b, h->dtor_arg);
	return gen_hash_node (node_b, &h->conf);
}

static int
equal_key (void* _h, void* _o, u64 _key)
{
	PHash* h = _h;

	struct index_node* n = (struct index_node*)(uintptr_t)_key;
	struct tnt_object* o = (struct tnt_object*)_o;

	struct index_node* node_b = alloca (h->node_size);
	h->dtor (o, node_b, h->dtor_arg);
	return h->eq (n, node_b, &h->conf);
}

static const struct ptr_hash_desc num32 =
	{
		.hash       = hash_object32,
		.hashKey    = hash_key32,
		.equalToKey = equal_key32,

		.realloc    = pchunk_realloc,
		.usable     = pchunk_usable,
		.dontneed   = pchunk_dontneed
	};

static const struct ptr_hash_desc generic =
	{
		.hash       = hash_object,
		.hashKey    = hash_key,
		.equalToKey = equal_key,

		.realloc    = pchunk_realloc,
		.usable     = pchunk_usable,
		.dontneed   = pchunk_dontneed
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
find_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	init_pattern (_key, _c, &search_pattern, dtor_arg);
	return ph_get_key (h, (uintptr_t)&search_pattern, self);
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
iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	init_pattern (_key, _c, &search_pattern, dtor_arg);
	iter = ph_get_key_iter (h, (uintptr_t)&search_pattern, self);
}
@end
