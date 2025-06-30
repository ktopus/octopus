/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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

#ifndef INDEX_H
#define INDEX_H

#include <util.h>
#include <pickle.h>
#include <objc.h>

#include <stdbool.h>
#include <string.h>
#include <third_party/twltree/twltree.h>
#include <third_party/nihtree/nihtree.h>


union index_field {
	i32 i32;
	u32 u32;
	i64 i64;
	u64 u64;
	const void *ptr;
	char chr[16]; /* for LuaJIT casts */
	struct {
		u32 prefix1;
		u16 prefix2;
		u16 len;
		union {
			char bytes[sizeof(u64)];
			u64 u64;
			const void *ptr;
		} data;
	} str __attribute__((packed));
};

struct index_node {
	struct tnt_object *obj;
	union index_field key; /* array with overlapping tails.
				  Unused tail part of union used by next key */
};

enum index_sort_order {
	ASC = 1, DESC = -1
};
enum index_field_type {
	UNDEF, UNUM16, SNUM16, UNUM32, SNUM32, UNUM64, SNUM64, STRING, UNUM8, SNUM8
};
struct index_field_desc {
	u8 offset /* offset of key part in index_node,
		     union index_field *key = &node->key + index_conf->field[i].offset */,
	   index /* of tuple field */;
	char sort_order, type;
};

enum index_type {
	HASH, NUMHASH, SPTREE, FASTTREE, COMPACTTREE, POSTREE, PHASH, MAX_INDEX_TYPE
};
static inline bool index_type_is_hash(enum index_type tp) {
	return tp == HASH || tp == NUMHASH || tp == PHASH;
}
static inline bool index_type_is_tree(enum index_type tp) {
	return tp == SPTREE || tp == FASTTREE || tp == COMPACTTREE || tp == POSTREE;
}

struct index_conf {
	char min_tuple_cardinality /* минимальное количество полей записи */;
	char cardinality; /* количество полей индекса */
	char type;
	bool unique; /* признак уникальности индекса. В итоге все индексы уникальны */
	bool notnull; /* будут ли индексироваться объекты с NULL значениями индексируемых
					 полей (notnull == 0) или не будут (notnull != 0) */
	char n;
	char fill_order[8]; /* indexes of field[] ordered as they appear in tuple,
			       used by sequential scan in box_tuple_gen_dtor */
	struct index_field_desc field[8]; /* key fields ordered as they appear in index */
};
void index_conf_validate(struct index_conf *d);
void index_conf_sort_fields(struct index_conf *d);

/**
 * @brief Дополнить неуникальный индекс @a _to полями из уникального индекса
 *        @a _from так, чтобы гарантировать уникальность индекса @a _to
 */
void index_conf_merge_unique (struct index_conf* _to, struct index_conf* _from);

void index_conf_write(struct tbuf *data, struct index_conf *c);
void index_conf_read(struct tbuf *data, struct index_conf *c);
void index_conf_print(struct tbuf *out, const struct index_conf *c);
const char * index_type(enum index_type t);
const char * index_field_type(enum index_field_type t);
const char * index_sort_order(enum index_sort_order t);

typedef struct index_node *(index_dtor)(struct tnt_object *obj, struct index_node *node, void *arg);
struct dtor_conf {
	index_dtor *u32, *u64, *lstr, *generic;
};

#ifdef __amd64__
/**
 * @brief Для архитектуры x86_64 определяем ключ записи как младшие 48 бит
 *        указателя на объект
 *
 * В архитектуре x86_64 до настоящего времени процессоры используют адресацию
 * с помощью только максимум 48-битных адресов, так как и так объём адресуемой
 * памяти получается более чем достаточным.
 *
 * Данный тип используется в TWLCompactTree для минимизации использования
 * памяти индексом за счёт хранения в индексе только указателей на объекты
 * с динамическим вычислением ключа индекса. Используя указанные выше сведения
 * дополнительно экономим по два байта на объект.
 */
struct ptr_for_index
{
	intptr_t ptr:48;
} __attribute__((packed));
typedef struct ptr_for_index tnt_ptr;
#define tnt_ptr2obj(p) ((struct tnt_object*)(intptr_t)(p).ptr)
#define tnt_obj2ptr(o) ((tnt_ptr){ .ptr = (intptr_t)o })
#else
typedef struct tnt_object* tnt_ptr;
#define tnt_ptr2obj(p) (p)
#define tnt_obj2ptr(o) (o)
#endif

/* Following selectors used by LuaJIT bindings and MUST NOT throw exceptions:
   find:
   find_by_node:
   get:
   iterator_init
   iterator_init_with_node:
   iterator_init_with_object:
   iterator_next
*/

@protocol BasicIndex
	-(int) eq:(struct tnt_object*)_a :(struct tnt_object*)_b;
	-(struct tnt_object*) find:(const char*)_key;
	-(struct tnt_object*) find_obj:(struct tnt_object*)_obj;
	-(struct tnt_object*) find_node:(const struct index_node*)_node;
	-(struct tnt_object*) find_key:(struct tbuf*)_key cardinalty:(u32)_cardinality;
	-(int) remove: (struct tnt_object*)_obj;
	-(void) replace: (struct tnt_object*)_obj;
	-(void) valid_object: (struct tnt_object*)_obj;

	-(void) iterator_init;
	-(void) iterator_init_with_key:(struct tbuf*)_key cardinalty:(u32)_cardinality;
	-(void) iterator_init_with_object:(struct tnt_object*)_obj;
	-(void) iterator_init_with_node:(const struct index_node*)_node;
	-(struct tnt_object*) iterator_next;
	-(u32) size;
	-(u32) slots;
	-(size_t) bytes;
	-(u32) cardinality;
	-(void) clear;
@end

#define GET_NODE(obj, node) ({ dtor(obj, &node, dtor_arg); &node; })
@interface Index: Object {
	@public
		struct index_conf conf;
		Index* next;

		size_t node_size;
		index_dtor* dtor;
		void* dtor_arg;

		int (*eq) (const void* _a, const void* _b, void*);
		int (*compare) (const void* _a, const void* _b, void*);
		void (*init_pattern) (struct tbuf* _key, int _cardinality, struct index_node* _pattern, void*);

		struct index_node node_a;
		union index_field  __padding_a[7];

		struct index_node search_pattern;
		union index_field __tree_padding[7];
	}

	+ (id)new_conf:(const struct index_conf *)ic dtor:(const struct dtor_conf *)dc;
	- (id)init:(const struct index_conf *)ic dtor:(const struct dtor_conf *)dc;
	- (void) valid_object:(struct tnt_object*)obj;
	- (u32)cardinality;

	/* common method */
	- (int)eq:(struct tnt_object*)_a :(struct tnt_object*)_b;
	- (struct tnt_object*)find:(const char*)_key;
	- (u32)size;
	- (const char*)info;
@end

static inline bool
index_is_hash (const Index* _idx)
{
	return index_type_is_hash (_idx->conf.type);
}

static inline bool
index_is_tree (const Index* _idx)
{
	return index_type_is_tree (_idx->conf.type);
}

/**
 * @brief Протокол для резервирования размера хэша
 *
 * Не все хэши (например PHash) поддерживают полный HashIndex протокол, однако
 * поддерживают метод резервирования размера. Поэтому данный метод вынесен в
 * отдельный протокол.
 */
@protocol HashResize
	-(void) resize:(u32)_buckets;
@end

@protocol HashIndex<BasicIndex, HashResize>
	-(struct tnt_object*) get:(u32)_i;
	-(u32) cur_iter;
	-(void) iterator_init_pos:(u32)_i;
@end

@interface Hash: Index
	{
		size_t iter;
	}

	-(void) iterator_init;
	-(void) iterator_init_pos:(u32)_pos;
	-(u32) cur_iter;
@end

@interface Int32Hash: Hash<HashIndex>
	{
		struct mh_i32_t* h;
	}
@end

@interface Int64Hash: Hash<HashIndex>
	{
		struct mh_i64_t* h;
	}
@end

@interface CStringHash: Hash<HashIndex>
	{
		struct mh_cstr_t* h;
	}
@end

@interface GenHash: Hash<HashIndex>
	{
		struct mh_gen_t* h;
	}
@end

@interface PHash: Hash<HashIndex>
	{
		struct ptr_hash* h;
	}
@end

/* must be same as sptree_direction_t */
enum iterator_direction {
	iterator_forward = 1,
	iterator_backward = -1
};

@protocol IterIndex
- (void)iterator_init_with_direction:(enum iterator_direction)direction;
- (void)iterator_init_with_key:(struct tbuf *)key_data cardinalty:(u32)cardinality direction:(enum iterator_direction)direction;
- (void)iterator_init_with_object:(struct tnt_object *)obj direction:(enum iterator_direction)direction;
- (void)iterator_init_with_node:(const struct index_node *)node direction:(enum iterator_direction)direction;

typedef int (*index_cmp)(const void *, const void *, void *);
- (struct tnt_object *)iterator_next_check:(index_cmp)check;
- (index_cmp) compare;
@end

typedef void (*ixsort_on_duplicate)(void* arg, struct index_node* a, struct index_node* b, uint32_t position);
@interface Tree: Index <BasicIndex, IterIndex>
- (void)set_sorted_nodes:(void *)nodes_ count:(size_t)count;
- (bool)sort_nodes:(void *)nodes_ count:(size_t)count onduplicate:(ixsort_on_duplicate)ondup arg:(void*)arg;
@end

@interface SPTree: Tree {
@public
        struct sptree_t *tree;
	struct sptree_iterator *iterator;
}
@end

@interface TWLTree : Tree {
@public
	struct twltree_t tree;
	struct twliterator_t iter;
}
@end

@interface TWLFastTree : TWLTree
@end

@interface TWLCompactTree : TWLTree
@end

@interface NIHTree : Tree {
@public
	nihtree_t tree;
	nihtree_conf_t tconf;

        //stat counter:
        size_t used_bytes;
        uint32_t used_slots;

	struct index_node node_b;
	union index_field __padding_b[7];
	nihtree_iter_t iter;
	void* __iter_padding[2*6]; /* spare space for iter */
}
- (uint32_t) position_with_node:(const struct index_node *)key;
- (uint32_t) position_with_object:(struct tnt_object*)obj;
@end

@interface NIHCompactTree : NIHTree
@end

@interface IndexError: Error
@end

void index_raise_(const char *file, int line, const char *msg)
	__attribute__((noreturn)) oct_cold;
#define index_raise(msg) index_raise_(__FILE__, __LINE__, (msg))


int u32_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i32_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i64_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_compare(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

int u32_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i32_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i64_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_compare_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

int u32_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i32_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i64_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_compare_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

int u32_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i32_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int i64_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_compare_with_addr_desc(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

int u32_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_eq(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

int u32_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int u64_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int cstr_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));
int lstr_eq_with_addr(const struct index_node *na, const struct index_node *nb, void *x __attribute__((unused)));

void i32_init_pattern(struct tbuf *key, int cardinality, struct index_node *pattern, void *x __attribute__((unused)));
void u32_init_pattern(struct tbuf *key, int cardinality, struct index_node *pattern, void *x __attribute__((unused)));
void i64_init_pattern(struct tbuf *key, int cardinality, struct index_node *pattern, void *x __attribute__((unused)));
void u64_init_pattern(struct tbuf *key, int cardinality, struct index_node *pattern, void *x __attribute__((unused)));
void lstr_init_pattern(struct tbuf *key, int cardinality, struct index_node *pattern, void *x __attribute__((unused)));

int tree_node_compare(struct index_node *na, struct index_node *nb, struct index_conf *ic);
int tree_node_compare_with_addr(struct index_node *na, struct index_node *nb, struct index_conf *ic);
int tree_node_eq(struct index_node *na, struct index_node *nb, struct index_conf *ic);
int tree_node_eq_with_addr(struct index_node *na, struct index_node *nb, struct index_conf *ic);
void gen_init_pattern(struct tbuf *key_data, int cardinality, struct index_node *pattern_, void *arg);
void gen_set_field (union index_field* _f, enum index_field_type _type, int _len, const void* _data);
u64 gen_hash_node(const struct index_node *n, struct index_conf *ic);

static inline int llexstrcmp(const void *a, const void *b)
{
	int al, bl;
	int r;

	al = LOAD_VARINT32(a);
	bl = LOAD_VARINT32(b);

	r = memcmp(a, b, al <= bl ? al : bl);

	return r != 0 ? r : al - bl;
}

static inline void
lstr_load_prefix (union index_field* _f, const u8* _s, u32 _len)
{
	u32 p1 = 0;
	u16 p2 = 0;

	switch (_len)
	{
		case 6: p2 |= ((u16)_s[5]);
		case 5: p2 |= ((u16)_s[4]) << 8;

		case 4: p1 |= ((u32)_s[3]);
		case 3: p1 |= ((u32)_s[2]) << 8;
		case 2: p1 |= ((u32)_s[1]) << 16;
		case 1: p1 |= ((u32)_s[0]) << 24;
	}

	_f->str.prefix1 = p1;
	_f->str.prefix2 = p2;
}

static inline void
set_lstr_field (union index_field* _f, u32 _len, const u8* _s)
{
	_f->str.len      = _len;
	_f->str.data.ptr = NULL;

	if (_len <= 6)
	{
		lstr_load_prefix (_f, _s, _len);
	}
	else
	{
		lstr_load_prefix (_f, _s, 6);
		if (_len <= 14)
			memcpy (_f->str.data.bytes, _s + 6, _len - 6);
		else
			_f->str.data.ptr = _s + 6;
	}
}

void set_lstr_field_noninline(union index_field *f, u32 len, const u8* s);

#endif
