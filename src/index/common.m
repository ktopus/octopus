/*
 * Copyright (C) 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2012, 2013, 2014, 2016 Yuriy Vostrikov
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

#import <config.h>
#import <index.h>
#import <assoc.h>
#import <say.h>

/*
  Note about *_addr() compare functions:
  it's ok to return 0: sptree_iterator_init_set() will select
  leftmost node in case of equality.
  it is guaranteed that pattern is a first arg.
*/

int
u32_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u32 a = na->key.u32, b = nb->key.u32;
	return CMP(a, b);
}
int
i32_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	i32 a = na->key.i32, b = nb->key.i32;
	return CMP(a, b);
}
int
u64_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u64 a = na->key.u64, b = nb->key.u64;
	return CMP(a, b);
}
static inline int
lstr_field_compare(const union index_field *fa, const union index_field *fb)
{
	if (fa->str.prefix1 < fb->str.prefix1) return -1;
	if (fa->str.prefix1 > fb->str.prefix1) return 1;
	if (fa->str.prefix2 < fb->str.prefix2) return -1;
	if (fa->str.prefix2 > fb->str.prefix2) return 1;
	if (fa->str.len <= 6) {
		return CMP(fa->str.len, fb->str.len);
	}
	if (fb->str.len <= 6) return 1;
	const char *d1 = fa->str.len <= 14 ? fa->str.data.bytes : fa->str.data.ptr;
	const char *d2 = fb->str.len <= 14 ? fb->str.data.bytes : fb->str.data.ptr;
	int r = memcmp(d1, d2, MIN(fa->str.len, fb->str.len) - 6);
	return CMP(r, 0) ?: CMP(fa->str.len, fb->str.len);
}
int
i64_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	i64 a = na->key.i64, b = nb->key.i64;
	return CMP(a, b);
}
int
lstr_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return lstr_field_compare(&na->key, &nb->key);
}
int
cstr_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return CMP(strcmp(na->key.ptr, nb->key.ptr), 0);
}


int
u32_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return u32_compare(nb, na, x);
}
int
i32_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return i32_compare(nb, na, x);
}
int
u64_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return u64_compare(nb, na, x);
}
int
i64_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return u64_compare(nb, na, x);
}
int
lstr_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return lstr_compare(nb, na, x);
}
int
cstr_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return cstr_compare(nb, na, x);
}

static inline int
addr_compare(const struct index_node *na, const struct index_node *nb)
{
	if ((uintptr_t)na->obj <= 1)
		return 0;

	return CMP(na->obj, nb->obj);
}

int
u32_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u32 a = na->key.u32, b = nb->key.u32;
	return CMP(a, b) ?: addr_compare(na, nb);
}
int
i32_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	i32 a = na->key.i32, b = nb->key.i32;
	return CMP(a, b) ?: addr_compare(na, nb);
}
int
u64_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u64 a = na->key.u64, b = nb->key.u64;
	return CMP(a, b) ?: addr_compare(na, nb);
}
int
i64_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	i64 a = na->key.i64, b = nb->key.i64;
	return CMP(a, b) ?: addr_compare(na, nb);
}
int
lstr_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{

	int r = lstr_field_compare(&na->key, &nb->key);
	return r ?: addr_compare(na, nb);
}
int
cstr_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
        int r = strcmp(na->key.ptr, nb->key.ptr);
	return CMP(r, 0) ?: addr_compare(na, nb);
}


int
u32_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return u32_compare_with_addr(nb, na, x);
}
int
i32_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return i32_compare_with_addr(nb, na, x);
}
int
u64_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return u64_compare_with_addr(nb, na, x);
}
int
i64_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return i64_compare_with_addr(nb, na, x);
}
int
lstr_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return lstr_compare_with_addr(nb, na, x);
}
int
cstr_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return cstr_compare_with_addr(nb, na, x);
}


int
u32_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u32 a = na->key.u32, b = nb->key.u32;
	return a == b;
}
int
u64_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u64 a = na->key.u64, b = nb->key.u64;
	return a == b;
}
static inline int
lstr_field_eq(const union index_field *fa, const union index_field *fb)
{
	if (fa->str.len != fb->str.len) return 0;
	if (fa->str.prefix1 != fb->str.prefix1) return 0;
	if (fa->str.prefix2 != fb->str.prefix2) return 0;
	if (fa->str.len <= 6) return 1;
	if (fa->str.len <= 14) {
		return fa->str.data.u64 == fb->str.data.u64;
	} else {
		const u8 *d1 = fa->str.data.ptr;
		const u8 *d2 = fb->str.data.ptr;
		return memcmp(d1, d2, fa->str.len - 6) == 0;
	}
}
int
lstr_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return lstr_field_eq(&na->key, &nb->key);
}
int
cstr_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
        return strcmp(na->key.ptr, nb->key.ptr) == 0;
}

int
u32_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u32 a = na->key.u32, b = nb->key.u32;
	return a == b && na->obj == nb->obj;
}
int
u64_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	u64 a = na->key.u64, b = nb->key.u64;
	return a == b && na->obj == nb->obj;
}
int
lstr_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
	return  lstr_eq(na, nb, x) && na->obj == nb->obj;
}
int
cstr_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)))
{
        return cstr_eq(na, nb, x) && na->obj == nb->obj;
}

void
u32_init_pattern(struct tbuf *key, int cardinality,
		 struct index_node *pattern, void *x __attribute__((unused)))
{
	pattern->obj = NULL;

	u32 len;
	switch (cardinality) {
	case 0: pattern->key.u32 = 0;
		break;
	case 1: len = read_varint32(key);
		if (len != sizeof(u32))
			index_raise("key is not u32");
		pattern->key.u32 = read_u32(key);
		break;
	default:
		index_raise("cardinality too big");
	}
}

void
i32_init_pattern(struct tbuf *key, int cardinality,
		 struct index_node *pattern, void *x __attribute__((unused)))
{
	pattern->obj = NULL;

	u32 len;
	switch (cardinality) {
	case 0: pattern->key.u32 = INT32_MIN;
		break;
	case 1: len = read_varint32(key);
		if (len != sizeof(u32))
			index_raise("key is not i32");
		pattern->key.u32 = read_u32(key);
		break;
	default:
		index_raise("cardinality too big");
	}
}

void
u64_init_pattern(struct tbuf *key, int cardinality,
		 struct index_node *pattern, void *x __attribute__((unused)))
{
	pattern->obj = NULL;

	u32 len;
	switch (cardinality) {
	case 0: pattern->key.u64 = 0;
		break;
	case 1: len = read_varint32(key);
		if (len != sizeof(u64))
			index_raise("key is not i64");
		pattern->key.u64 = read_u64(key);
		break;
	default:
		index_raise("cardinality too big");
	}
}

void
i64_init_pattern(struct tbuf *key, int cardinality,
		 struct index_node *pattern, void *x __attribute__((unused)))
{
	pattern->obj = NULL;

	u32 len;
	switch (cardinality) {
	case 0: pattern->key.u64 = INT64_MIN;
		break;
	case 1: len = read_varint32(key);
		if (len != sizeof(u64))
			index_raise("key is not i64");
		pattern->key.u64 = read_u64(key);
		break;
	default:
		index_raise("cardinality too big");
	}
}

void
set_lstr_field_noninline(union index_field *f, u32 len, const u8* s)
{
	set_lstr_field(f, len, s);
}

void
lstr_init_pattern(struct tbuf *key, int cardinality,
		 struct index_node *pattern, void *x __attribute__((unused)))
{
	pattern->obj = NULL;
	if (cardinality == 1) {
		u32 size = read_varint32(key);
		if (size > 0xffff)
			index_raise("string key too long");
		set_lstr_field(&pattern->key, size, read_bytes(key, size));
	} else if (cardinality == 0) {
		set_lstr_field(&pattern->key, 0, NULL);
	}
	else
		index_raise("cardinality too big");
}



static inline int
field_compare(union index_field *f1, union index_field *f2, enum index_field_type type)
{
	switch (type) {
	case SNUM8:
	case SNUM16:
	case SNUM32:
		return f1->i32 > f2->i32 ? 1 : f1->i32 == f2->i32 ? 0 : -1;
	case UNUM8:
	case UNUM16:
	case UNUM32:
		return f1->u32 > f2->u32 ? 1 : f1->u32 == f2->u32 ? 0 : -1;
	case SNUM64:
		return f1->i64 > f2->i64 ? 1 : f1->i64 == f2->i64 ? 0 : -1;
	case UNUM64:
		return f1->u64 > f2->u64 ? 1 : f1->u64 == f2->u64 ? 0 : -1;
	case STRING:
		return lstr_field_compare(f1, f2);
	case UNDEF:
		abort();
	}
	abort();
}

int
tree_node_compare(struct index_node *na, struct index_node *nb, struct index_conf *ic)
{
	/* if pattern is partialy specified compare only significant fields.
	   it's ok to return 0 here: sptree_iterator_init_set() will select
	   leftmost node in case of equality.
	   it is guaranteed that pattern is a first arg.
	*/

	int n = (uintptr_t)na->obj < ic->cardinality ? (uintptr_t)na->obj : ic->cardinality;

	if (n > 0) {
		int r = field_compare(&na->key, &nb->key, ic->field[0].type) * ic->field[0].sort_order;
		if (n == 1 || r != 0)
			return r;
	}

	for (int i = 1; i < n; ++i) {
		union index_field *akey = (void *)&na->key + ic->field[i].offset;
		union index_field *bkey = (void *)&nb->key + ic->field[i].offset;
		int r = field_compare(akey, bkey, ic->field[i].type);
		if (r != 0)
			return r * ic->field[i].sort_order;
	}
	return 0;
}

int
tree_node_compare_with_addr(struct index_node *na, struct index_node *nb, struct index_conf *ic)
{
	int r = tree_node_compare(na, nb, ic);
	if (r != 0)
		return r;

	if ((uintptr_t)na->obj < nelem(ic->field)) /* `na' is a pattern */
		return r;

	if (na->obj > nb->obj)
		return 1;
	else if (na->obj < nb->obj)
		return -1;
	else
		return 0;
}

static int
field_eq(union index_field *f1, union index_field *f2, enum index_field_type type)
{
	switch (type) {
	case SNUM8:
	case UNUM8:
	case SNUM16:
	case UNUM16:
	case SNUM32:
	case UNUM32:
		return f1->u32 == f2->u32;
	case SNUM64:
	case UNUM64:
		return f1->u64 == f2->u64;
	case STRING:
		return lstr_field_eq(f1, f2);
	case UNDEF:
		abort();
	}
	abort();
}

int
tree_node_eq(struct index_node *na, struct index_node *nb, struct index_conf *ic)
{
	/* if pattern is partialy specified compare only significant fields.
	   it's ok to return 0 here: sptree_iterator_init_set() will select
	   leftmost node in case of equality.
	   it is guaranteed that pattern is a first arg.
	*/

	int n = (uintptr_t)na->obj < nelem(ic->field) ? (uintptr_t)na->obj : ic->cardinality;

	if (n > 0) {
		if (field_eq(&na->key, &nb->key, ic->field[0].type) == 0)
			return 0;
	}

	for (int i = 1; i < n; ++i) {
		union index_field *akey = (void *)&na->key + ic->field[i].offset;
		union index_field *bkey = (void *)&nb->key + ic->field[i].offset;
		int r = field_eq(akey, bkey, ic->field[i].type);
		if (r == 0)
			return 0;
	}
	return 1;
}

int
tree_node_eq_with_addr(struct index_node *na, struct index_node *nb, struct index_conf *ic)
{
	return na->obj == nb->obj && tree_node_eq(na, nb, ic);
}

#define MULT1 0x6956abd6ed268a3bULL
#define MULT2 0xacd5ad43274593b1ULL
#define ROTL32(h) (((h) << 32) | ((h) >> 32))

static void
mix_u32(u32 v, u64 *a, u64 *b)
{
	*a = ROTL32(*a); *a ^= v; *a *= MULT1;
	*b = ROTL32(*b); *b ^= v; *b *= MULT2;
}

static void
mix_u64(u64 v, u64 *a, u64 *b)
{
	*a ^= v; *a = ROTL32(*a); *a *= MULT1;
	*b = ROTL32(*b); *b ^= v; *b *= MULT2;
}

static u64
fin(u64 a, u64 b)
{
	a ^= a >> 32;
	b ^= b >> 32;
	a *= MULT1;
	b *= MULT2;
	return a ^ b ^ (a >> 32) ^ (b >> 33);
}

static void
lstr_hash(const union index_field *f, u64 *a, u64 *b) {
	mix_u32(f->str.len, a, b);
	if (f->str.len > 6) {
		if (f->str.len > 14) {
			const u8 *d = f->str.data.ptr;
			u32 l = f->str.len - 6;
			while (l >= 4) {
				mix_u32(*(u32*)d, a, b);
				d += 4;
				l -= 4;
			}
			u32 v = 0;
			if (l & 1) v ^= d[0];
			if (l & 2) {
				v <<= 8;
				v ^= *(u16*)(d+(l&1));
			}
			mix_u32(v, a, b);
		} else {
			mix_u64(f->str.data.u64, a, b);
		}
	}
	mix_u32(f->str.prefix2, a, b);
	mix_u32(f->str.prefix1, a, b);
}

u64
gen_hash_node(const struct index_node *n, struct index_conf *ic)
{
	u64 a = seed[0], b = seed[1];
	int c = ic->cardinality;

	if (c == 1) {
		switch (ic->field[0].type) {
		case SNUM8:
		case UNUM8:
		case SNUM16:
		case UNUM16:
		case SNUM32:
		case UNUM32:
			a ^= n->key.u32;
			a ^= a >> 11; a ^= a >> 13;
			a *= MULT1;
			a -= b;
			return a ^ (a>>32);
		case SNUM64:
		case UNUM64:
			mix_u64(n->key.u64, &a, &b);
			return fin(a, b);
		case STRING:
			lstr_hash(&n->key, &a, &b);
			return fin(a, b);
		default:
			abort();
		}
	}

	for (int i = 0; i < c; ++i) {
		union index_field *key = (void *)&n->key + ic->field[i].offset;
		switch(ic->field[i].type) {
		case SNUM8:
		case UNUM8:
		case SNUM16:
		case UNUM16:
		case SNUM32:
		case UNUM32:
			mix_u32(key->u32, &a, &b);
			break;
		case SNUM64:
		case UNUM64:
			mix_u64(key->u64, &a, &b);
			break;
		case STRING:
			lstr_hash(key, &a, &b);
			break;
		case UNDEF:
			abort();
		}
	}
	return fin(a, b);
}

void
gen_set_field (union index_field* _f, enum index_field_type _type, int _len, const void* _data)
{
	switch (_type)
	{
		case UNUM8:
			switch (_len)
			{
				case sizeof (u8):
					_f->u32 = (u32)*(u8*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected u8");
			}

			return;

		case SNUM8:
			switch (_len)
			{
				case sizeof (i8):
					_f->i32 = (i32)*(i8*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected i8");
			}
			return;

		case UNUM16:
			switch (_len)
			{
				case sizeof (u8):
					_f->u32 = (u32)*(u8*)_data;
					break;

				case sizeof (u16):
					_f->u32 = (u32)*(u16*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected u8 or u16");
			}
			return;

		case SNUM16:
			switch (_len)
			{
				case sizeof (i8):
					_f->i32 = (i32)*(i8*)_data;
					break;

				case sizeof (i16):
					_f->i32 = (i32)*(i16*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected i8 or i16");
			}
			return;

		case UNUM32:
			switch (_len)
			{
				case sizeof (u8):
					_f->u32 = (u32)*(u8*)_data;
					break;

				case sizeof (u16):
					_f->u32 = (u32)*(u16*)_data;
					break;

				case sizeof (u32):
					_f->u32 = (u32)*(u32*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected u8 or u16 or u32");
			}
			return;

		case SNUM32:
			switch (_len)
			{
				case sizeof (i8):
					_f->i32 = (i32)*(i8*)_data;
					break;

				case sizeof (i16):
					_f->i32 = (i32)*(i16*)_data;
					break;

				case sizeof (i32):
					_f->i32 = (i32)*(i32*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected i8 or i16 or i32");
			}
			return;

		case UNUM64:
			switch (_len)
			{
				case sizeof (u8):
					_f->u64 = (u64)*(u8*)_data;
					break;

				case sizeof (u16):
					_f->u64 = (u64)*(u16*)_data;
					break;

				case sizeof (u32):
					_f->u64 = (u64)*(u32*)_data;
					break;

				case sizeof (u64):
					_f->u64 = (u64)*(u64*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected u8 or u16 or u32 or u64");
			}
			return;

		case SNUM64:
			switch (_len)
			{
				case sizeof (i8):
					_f->i64 = (i64)*(i8*)_data;
					break;

				case sizeof (i16):
					_f->i64 = (i64)*(i16*)_data;
					break;

				case sizeof (i32):
					_f->i64 = (i64)*(i32*)_data;
					break;

				case sizeof (i64):
					_f->i64 = (i64)*(i64*)_data;
					break;

				default:
					index_raise ("key size mismatch, expected i8 or i16 or i32 or i64");
			}
			return;

		case STRING:
			if (_len > 0xffff)
				index_raise ("string key too long");
			set_lstr_field (_f, _len, _data);
			return;

		case UNDEF:
			panic ("%s: field type can't be undefined", __func__);
	}

	panic ("%s: field type can't be undefined", __func__);
}

void
gen_init_pattern(struct tbuf *key_data, int cardinality, struct index_node *pattern_, void *arg)
{
	struct index_node *pattern = (void *)pattern_;
	struct index_conf *ic = arg;

	if (cardinality > ic->cardinality || cardinality > nelem(ic->field))
                index_raise("cardinality too big");

	for (int i = 0; i < cardinality; i++) {
		u32 len = read_varint32(key_data);
		void *key = read_bytes(key_data, len);

		union index_field *f = (void *)&pattern->key + ic->field[i].offset;
		gen_set_field(f, ic->field[i].type, len, key);
	}

	pattern->obj = (void *)(uintptr_t)cardinality;
}

void
index_conf_sort_fields(struct index_conf *d)
{
	for (int i = d->cardinality-1; i > 0; i--)
		for (int j = 0; j < i; j++) {
			int inda = d->fill_order[j];
			int indb = d->fill_order[j+1];

			if (d->field[inda].index > d->field[indb].index) {
				d->fill_order[j+1] = inda;
				d->fill_order[j] = indb;
			} else if (d->field[inda].index == d->field[indb].index) {
				index_raise("index_conf.field[_].index is duplicate");
			}
		}
}

void
index_conf_validate(struct index_conf *d)
{
	if (d->n > 8)
		index_raise("index_conf.n is too big");
	if (d->cardinality == 0)
		index_raise("index_conf.cardinality is 0");
	if (d->cardinality > nelem(d->field))
		index_raise("index_conf.cardinality is too big");
	if (d->type < 0 || d->type >= MAX_INDEX_TYPE)
		index_raise("index_conf.type is invalid");
	//if (d->unique > 1)
		//index_raise("index_conf.unique is not bool");
	if (d->unique == false && (d->type == HASH || d->type == NUMHASH || d->type == PHASH))
		index_raise("hash index should be unique");

	for (int k = 0; k < d->cardinality; k++) {
		d->fill_order[k] = k;
		if (d->field[k].sort_order != ASC && d->field[k].sort_order != DESC)
			index_raise("index_conf.field[_].sort_order is invalid");
		if (d->field[k].type < UNUM16 || d->field[k].type > SNUM8)
			index_raise("index_conf.field[_].type is invalid");
		if (d->field[k].index + 1 > d->min_tuple_cardinality)
			d->min_tuple_cardinality = d->field[k].index + 1;
	}

	index_conf_sort_fields(d);
}

void
index_conf_merge_unique (struct index_conf* _to, struct index_conf* _from)
{
	//
	// Дополнять полями уникального индекса можно только поля
	// неуникального индекса
	//
	assert (!_to->unique && _from->unique);

	//
	// Запоминаем исходное число полей в индексе, который будем
	// дополнять до уникального
	//
	int to_cardinality = _to->cardinality;

	//
	// По всем полям уникального индекса
	//
	for (int i = 0; i < _from->cardinality; ++i)
	{
		//
		// Ищем соответствующее поле в неуникальном индексе
		//
		int j = 0;
		for (; j < _to->cardinality; ++j)
		{
			if (_to->field[j].index == _from->field[i].index)
				break;
		}

		//
		// Если такое поле из уникального индекса было найдено в неуникальном
		// индексе то ничего больше делать не нужно
		//
		if (j < _to->cardinality)
			continue;

		//
		// Если вышли за пределы максимального числа индексируемых
		// полей
		//
		if (_to->cardinality == nelem (_to->field))
			index_raise ("index_conf.cardinality is too big during merge");

		//
		// Дополняем неуникальный индекс полем из уникального индекса
		// и отмечаем его как заданное неявно. Все поля из уникального
		// индекса добавляются после полей, явно заданных в неуникальном
		// индексе, чтобы не нарушать порядок сканирования индекса при
		// неполном задании списка полей
		//
		_to->fill_order[j] = j;
		_to->field[j]      = _from->field[i];
		_to->cardinality   = j + 1;
	}

	//
	// Если неуникальный индекс был дополнен, то заново пересортируем
	// его поля
	//
	if (to_cardinality != _to->cardinality)
		index_conf_sort_fields (_to);

	//
	// Объединённый индекс является уникальным, так как уникален один
	// из исходных объединяемых индексов
	//
	_to->unique = true;
}

void
index_conf_read(struct tbuf *data, struct index_conf *c)
{
	char version = read_i8(data);
	if ((version != 0x10) && (version != 0x11))
		index_raise("index_conf bad version");

	c->cardinality = read_u8(data);
	c->type = read_i8(data);
	c->unique = read_u8(data);
	c->notnull = (version >= 0x11) ? read_u8 (data) : 0;

	if (c->cardinality > nelem(c->field))
		index_raise("index_conf.cardinality is too big");

	for (int i = 0; i < c->cardinality; i++) {
		c->field[i].index = read_u8(data);
		c->field[i].sort_order = read_i8(data);
		c->field[i].type = read_i8(data);
	}
}

const char *
index_type(enum index_type t)
{
	switch (t) {
	case HASH: return "HASH";
	case NUMHASH: return "NUMHASH";
	case SPTREE: return "SPTREE";
	case FASTTREE: return "FASTTREE";
	case COMPACTTREE: return "COMPACTTREE";
	case POSTREE: return "POSTREE";
	case PHASH: return "PHASH";
	case MAX_INDEX_TYPE: break;
	}

	panic ("%s: unknown index type:%i", __func__, t);
	return NULL;
}

const char *
index_field_type(enum index_field_type t)
{
	switch (t) {
	case UNUM16: return "UNUM16";
	case SNUM16: return "SNUM16";
	case UNUM32: return "UNUM32";
	case SNUM32: return "SNUM32";
	case UNUM64: return "UNUM64";
	case SNUM64: return "SNUM64";
	case STRING: return "STRING";
	case UNUM8: return "UNUM8";
	case SNUM8: return "SNUM8";
	case UNDEF: break;
	}

	panic ("%s: unknown index field type:%i", __func__, t);
	return NULL;
}

const char *
index_sort_order(enum index_sort_order t)
{
	switch (t) {
	case ASC: return "ASC";
	case DESC: return "DESC";
	};

	panic ("%s: unknown index sort order:%i", __func__, t);
	return NULL;
}
void
index_conf_print(struct tbuf *out, const struct index_conf *c)
{
	tbuf_printf(out, "i:%i min_tuple_cardinality:%i cardinality:%i type:%s unique:%i notnull:%i",
			c->n, c->min_tuple_cardinality, c->cardinality, index_type(c->type), c->unique, c->notnull);
	for (int i = 0; i < c->cardinality; i++)
		tbuf_printf(out, " field%i:{index:%i type:%s sort:%s}", i,
			    c->field[i].index, index_field_type(c->field[i].type),
			    index_sort_order(c->field[i].sort_order));
}

void
index_conf_write(struct tbuf *data, struct index_conf *c)
{
	char version = !c->notnull ? 0x10 : 0x11;
	write_i8(data, version);

	write_i8(data, c->cardinality);
	write_i8(data, c->type);
	write_i8(data, c->unique);
	if (version >= 0x11)
		write_i8(data, c->notnull);

	for (int i = 0; i < c->cardinality; i++) {
		write_i8(data, c->field[i].index);
		write_i8(data, c->field[i].sort_order);
		write_i8(data, c->field[i].type);
	}
}

register_source()
