/**
 * @file
 * @brief Реализация хэш-индексов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <third_party/qsort_arg.h>

#include <util.h>
#include <index.h>
#include <vbuf.h>

//
// Без этой опции на больших хэшах могут возникать тормоза на копировании
// большого количества объектов
//
#define MH_INCREMENTAL_RESIZE 1

//
// Сгенерированные функции хэш-таблиц будут доступны только в рамках данного
// файла
//
#define MH_STATIC 1

#define mh_var_slot(_h, _i) ((typeof ((_h)->slots))((char*)(_h)->slots + (_i)*mh_slot_size (_h)))

#define mh_may_skip 1
#define mh_name _i32
#define mh_slot_t struct index_node
#define mh_slot_key(_h, _slot) (_slot)->key.u32
#define mh_slot_val(_slot) (_slot)->obj
#define mh_slot_size(_h) (sizeof (void*) + sizeof (u32))
#define mh_slot mh_var_slot
#include <mhash.h>

#define mh_name _i64
#define mh_slot_t struct index_node
#define mh_slot_key(_h, _slot) (_slot)->key.u64
#define mh_slot_val(_slot) (_slot)->obj
#define mh_slot_size(_h) (sizeof (void*) + sizeof (u64))
#define mh_slot mh_var_slot
#define mh_hash(_h, _a) ({ (uint32_t)((_a)>>33^(_a)^(_a)<<11); })
#include <mhash.h>

@implementation Hash
-(void)
iterator_init
{
	iter = 0;
}

-(void)
iterator_init_pos:(u32)_pos
{
	iter = _pos;
}

-(u32)
cur_iter
{
	return iter;
}
@end

/**
 * @brief Шаблон реализации базовых методов для целочисленных хэшей
 */
#define DEFINE_METHODS(_type)                                      \
-(id)                                                              \
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc     \
{                                                                  \
	[super init:_ic dtor:_dc];                                     \
	h = mh_##_type##_init (xrealloc);                              \
	return self;                                                   \
}                                                                  \
-(void)                                                            \
clear                                                              \
{                                                                  \
	mh_##_type##_clear (h);                                        \
}                                                                  \
-(id)                                                              \
free                                                               \
{                                                                  \
	mh_##_type##_destroy (h);                                      \
	return [super free];                                           \
}                                                                  \
-(struct tnt_object*)                                              \
get:(u32)_i                                                        \
{                                                                  \
	if ((_i >= mh_end (h)) || !mh_##_type##_slot_occupied (h, _i)) \
		return NULL;                                               \
	return mh_##_type##_value (h, _i);                             \
}                                                                  \
-(void)                                                            \
resize:(u32)_buckets                                               \
{                                                                  \
	mh_##_type##_start_resize (h, _buckets);                       \
}                                                                  \
-(struct tnt_object*)                                              \
find_obj:(struct tnt_object*)_obj                                  \
{                                                                  \
	struct index_node* node = GET_NODE (_obj, &node_a);            \
	u32 k = mh_##_type##_sget (h, (void*)node);                    \
	if (k != mh_end (h))                                           \
		return mh_##_type##_value (h, k);                          \
	return NULL;                                                   \
}                                                                  \
-(struct tnt_object*)                                              \
find_node:(const struct index_node*)_node                          \
{                                                                  \
	u32 k = mh_##_type##_sget (h, (void*)_node);                   \
	if (k != mh_end (h))                                           \
		return mh_##_type##_value (h, k);                          \
	return NULL;                                                   \
}                                                                  \
-(void)                                                            \
replace:(struct tnt_object*)_obj                                   \
{                                                                  \
	struct index_node* node = GET_NODE (_obj, &node_a);            \
	mh_##_type##_sput (h, (void*)node, NULL);                      \
}                                                                  \
-(int)                                                             \
remove:(struct tnt_object*)_obj                                    \
{                                                                  \
	struct index_node* node = GET_NODE (_obj, &node_a);            \
	u32 k = mh_##_type##_sget (h, (void*)node);                    \
	if (k != mh_end (h))                                           \
	{                                                              \
		node->obj = NULL;                                          \
		mh_##_type##_del (h, k);                                   \
		return 1;                                                  \
	}                                                              \
	return 0;                                                      \
}                                                                  \
-(void)                                                            \
iterator_init_with_object:(struct tnt_object*)_obj                 \
{                                                                  \
	struct index_node* node = GET_NODE (_obj, &node_a);            \
	iter = mh_##_type##_sget (h, (void*)node);                     \
}                                                                  \
-(void)                                                            \
iterator_init_with_node:(const struct index_node*)_node            \
{                                                                  \
	iter = mh_##_type##_sget (h, (void*)_node);                    \
}                                                                  \
-(struct tnt_object*)                                              \
iterator_next                                                      \
{                                                                  \
	for (; iter < mh_end (h); ++iter)                              \
	{                                                              \
		if (!mh_##_type##_slot_occupied (h, iter))                 \
			continue;                                              \
		return mh_##_type##_value (h, iter++);                     \
	}                                                              \
	return NULL;                                                   \
}                                                                  \
-(u32)                                                             \
size                                                               \
{                                                                  \
	return mh_size (h);                                            \
}                                                                  \
-(u32)                                                             \
slots                                                              \
{                                                                  \
	return mh_end (h);                                             \
}                                                                  \
-(size_t)                                                          \
bytes                                                              \
{                                                                  \
	return mh_##_type##_bytes (h);                                 \
}

/**
 * @brief Прочитать заданный ключ как 32-х битное целое
 */
static i32
key2num32 (struct vbuf* _key, u32 _c)
{
	assert (_key);

	if (_c != 1)
		index_raise ("hash cardinality must match key cardinality");

	u32 ksize = vbuf_read_varint32 (_key);
	switch (ksize)
	{
		case sizeof (u8):
		case sizeof (u16):
		case sizeof (u32):
			break;

		default:
			index_raise ("key is not i32 compatible");
	}

	i32 num = 0;
	switch (ksize)
	{
		case sizeof (u8):
			num = vbuf_read_u8 (_key);
			break;

		case sizeof (u16):
			num = vbuf_read_u16 (_key);
			break;

		case sizeof (u32):
			num = vbuf_read_u32 (_key);
			break;
	}

	return num;
}

/**
 * @brief Прочитать заданный ключ как 64-х битное целое
 */
static i64
key2num64 (struct vbuf* _key, u32 _c)
{
	if (_c != 1)
		index_raise ("hash cardinality must match key cardinality");

	u32 ksize = vbuf_read_varint32 (_key);
	switch (ksize)
	{
		case sizeof (u8):
		case sizeof (u16):
		case sizeof (u32):
		case sizeof (u64):
			break;

		default:
			index_raise ("key is not i64 compatible");
	}

	i64 num = 0;
	switch (ksize)
	{
		case sizeof (u8):
			num = vbuf_read_u8 (_key);
			break;

		case sizeof (u16):
			num = vbuf_read_u16 (_key);
			break;

		case sizeof (u32):
			num = vbuf_read_u32 (_key);
			break;

		case sizeof (u64):
			num = vbuf_read_u64 (_key);
			break;
	}

	return num;
}

@implementation Int32Hash
DEFINE_METHODS (i32)

-(int)
eq:(struct tnt_object*)_a :(struct tnt_object*)_b
{
	struct index_node* node_b = alloca (node_size);
	struct index_node* na = GET_NODE (_a, &node_a);
	struct index_node* nb = GET_NODE (_b,  node_b);

	return na->key.u32 == nb->key.u32;
}

-(struct tnt_object*)
find:(const char*)_key
{
	i32 num = *(i32*)_key;
	u32 k = mh_i32_get (h, num);
	if (k != mh_end (h))
		return mh_i32_value (h, k);

	return NULL;
}

-(struct tnt_object*)
find_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	i32 num = key2num32 (_key, _c);
	u32 k = mh_i32_get (h, num);
	if (k != mh_end (h))
		return mh_i32_value (h, k);
	return NULL;
}

-(void)
iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	i32 num = key2num32 (_key, _c);
	iter = mh_i32_get (h, num);
}
@end

@implementation Int64Hash
DEFINE_METHODS (i64)

-(int)
eq:(struct tnt_object*)_a :(struct tnt_object*)_b
{
	struct index_node* node_b = alloca (node_size);
	struct index_node* na = GET_NODE (_a, &node_a);
	struct index_node* nb = GET_NODE (_b,  node_b);

	return na->key.u64 == nb->key.u64;
}

-(struct tnt_object*)
find:(const char*)_key
{
	i64 num = *(i64*)_key;
	u32 k = mh_i64_get (h, num);
	if (k != mh_end (h))
		return mh_i64_value (h, k);
	return NULL;
}

-(struct tnt_object*)
find_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	i64 num = key2num64 (_key, _c);
	u32 k = mh_i64_get (h, num);
	if (k != mh_end (h))
		return mh_i64_value (h, k);
	return NULL;
}

-(void)
iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	i64 num = key2num64 (_key, _c);
	iter = mh_i64_get (h, num);
}
@end

struct mh_gen_t;

typedef struct gen_slot_t
{
	tnt_ptr ptr;
	uint8_t hsh : 7;
	uint8_t collision : 1;
} __attribute__((packed)) gen_slot_t;

static const struct index_node* gen_hash_slot_key (const struct mh_gen_t* _h, const gen_slot_t* _slot);

#define mh_byte_map              1
#define mh_may_skip              1
#define mh_neighbors             2
#define MH_QUADRATIC_PROBING     1
#define mh_name                  _gen
#define mh_slot_t                gen_slot_t
#define mh_custom_map            1
#define mh_map_t                 uint8_t
#define mh_get_hashik(_k)        ((_k)%125 + 1)
#define mh_exist(_h, _i)         (mh_slot (_h, _i)->hsh)
#define mh_setfree(_h, _i)       (mh_slot (_h, _i)->hsh = 0)
#define mh_mayequal(_h, _i, _hk) (mh_slot (_h, _i)->hsh == _hk)
#define mh_setexist(_h, _i, _hk) (mh_slot (_h, _i)->hsh = _hk)
#define mh_dirty(_h, _i)         (mh_slot (_h, _i)->collision)
#define mh_setdirty(_h, _i)      (mh_slot (_h, _i)->collision = 1)
#define mh_slot_copy(_h, _a, _b) ((_a)->ptr = (_b)->ptr)
#define mh_arg_t                 GenHash*

#define mh_slot_key(_h, _slot) gen_hash_slot_key (_h, _slot)
#define mh_slot_key_eq(_h, _i, _key)                                          \
	({                                                                        \
		GenHash* hs = (_h)->arg;                                              \
		void* keybuf = alloca (hs->node_size);                                \
		hs->dtor (tnt_ptr2obj (mh_slot (_h, _i)->ptr), keybuf, hs->dtor_arg); \
		hs->eq (_key, keybuf, &hs->conf);                                     \
	})
#define mh_slot_set_key(_h, _slot, _key)
#define mh_hash(_h, _key) ({ gen_hash_node ((_key), &(_h)->arg->conf); })
#include <mhash.h>

/**
 * @brief Ключ для заданного слота хэш-таблицы
 *
 * @warning Следует учитывать, что ключ генерируется во временном буфере
 *          Index::node_a, поэтому он валиден только пока не сгенерирован
 *          ключ для другого слота или пока этот буфер не был использован
 *          для других целей.
 */
static const struct index_node*
gen_hash_slot_key (const struct mh_gen_t* _h, const gen_slot_t* _slot)
{
	assert (_h && _h->arg);

	GenHash* hs = _h->arg;
	hs->dtor (tnt_ptr2obj (_slot->ptr), &hs->node_a, hs->dtor_arg);
	return &hs->node_a;
}

@implementation GenHash
-(id)
init:(struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	[super init:_ic dtor:_dc];

	h = mh_gen_init (xrealloc);
	h->arg = self;

	return self;
}

-(void)
clear
{
	mh_gen_clear (h);
}

-(id)
free
{
	mh_gen_destroy (h);

	return [super free];
}

-(struct tnt_object*)
get:(u32)_i
{
	if ((_i >= mh_end (h)) || !mh_gen_slot_occupied (h, _i))
		return NULL;

	return tnt_ptr2obj (mh_gen_slot (h, _i)->ptr);
}

-(void)
resize:(u32)_buckets
{
	mh_gen_start_resize (h, _buckets);
}

-(struct tnt_object*)
find_obj:(struct tnt_object*)_obj
{
	gen_slot_t p = {.ptr = tnt_obj2ptr (_obj), .hsh = 0, .collision = 0};
	u32 k = mh_gen_sget (h, &p);
	if (k != mh_end (h))
		return tnt_ptr2obj (mh_gen_slot (h, k)->ptr);
	return NULL;
}

-(struct tnt_object*)
find_node:(const struct index_node*)_node
{
	u32 k = mh_gen_sget_by_key (h, _node);
	if (k != mh_end (h))
		return tnt_ptr2obj (mh_gen_slot (h, k)->ptr);

	return NULL;
}

-(void)
replace:(struct tnt_object*)_obj
{
	gen_slot_t p = {.ptr = tnt_obj2ptr (_obj), .hsh = 0, .collision = 0};
	mh_gen_sput (h, &p, NULL);
}

-(int)
remove:(struct tnt_object*)_obj
{
	gen_slot_t p = {.ptr = tnt_obj2ptr (_obj), .hsh = 0, .collision = 0};
	return mh_gen_sremove (h, &p, NULL);
}

-(void)
iterator_init_with_object:(struct tnt_object*)_obj
{
	gen_slot_t p = {.ptr = tnt_obj2ptr (_obj), .hsh = 0, .collision = 0};
	iter = mh_gen_sget (h, &p);
}

-(void)
iterator_init_with_node:(const struct index_node*)_node
{
	iter = mh_gen_sget_by_key (h, _node);
}

-(struct tnt_object*)
iterator_next
{
	for (; iter < mh_end (h); ++iter)
	{
		if (!mh_gen_slot_occupied (h, iter))
			continue;

		return tnt_ptr2obj (mh_gen_slot (h, iter++)->ptr);
	}

	return NULL;
}

-(u32)
size
{
	return mh_size (h);
}

-(u32)
slots
{
	return mh_end (h);
}

-(size_t)
bytes
{
	return mh_gen_bytes (h);
}

-(struct tnt_object*)
find_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	if (_c != (u32)conf.cardinality)
		index_raise ("hash cardinality should match key cardinality");

	init_pattern (_key, _c, &search_pattern, dtor_arg);
	return [self find_node:&search_pattern];
}

-(void)
iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c
{
	if (_c != (u32)conf.cardinality)
		index_raise ("hash cardinality should match key cardinality");

	init_pattern (_key, _c, &search_pattern, dtor_arg);
	[self iterator_init_with_node:&search_pattern];
}
@end
