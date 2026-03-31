/**
 * @file
 * @brief Реализация общих функций индексирования
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>
#include <say.h>
#include <index.h>

//
// Включить или выключить проверку на assert'ах. Выключение assert'ов
// даёт небольшую прибавку к производительности
//
#define INDEX_DEBUG 0

/**
 * @brief Сравнение 32-х битных полей без знака
 */
static inline int
u32_field_compare (const union index_field* _fa, const union index_field* _fb)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	return CMP (_fa->u32, _fb->u32);
}

/**
 * @brief Сравнение 32-х битных полей со знаком
 */
static inline int
i32_field_compare (const union index_field* _fa, const union index_field* _fb)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	return CMP (_fa->i32, _fb->i32);
}

/**
 * @brief Сравнение 64-х битных полей без знака
 */
static inline int
u64_field_compare (const union index_field* _fa, const union index_field* _fb)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	return CMP (_fa->u64, _fb->u64);
}

/**
 * @brief Сравнение 64-х битных полей со знаком
 */
static inline int
i64_field_compare (const union index_field* _fa, const union index_field* _fb)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	return CMP (_fa->i64, _fb->i64);
}

/**
 * @brief Сравнение строковых полей
 */
static int
str_field_compare (const union index_field* _fa, const union index_field* _fb)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	//
	// Сравниваем префиксы строк
	//
	if (_fa->str.prefix1 < _fb->str.prefix1)
		return -1;
	if (_fa->str.prefix1 > _fb->str.prefix1)
		return 1;
	if (_fa->str.prefix2 < _fb->str.prefix2)
		return -1;
	if (_fa->str.prefix2 > _fb->str.prefix2)
		return 1;

	//
	// Если одна из строк не имеет суффикса, то сравниваем длины строк
	//
	if ((_fa->str.len <= 6) || (_fb->str.len <= 6))
		return CMP (_fa->str.len, _fb->str.len);

	//
	// Выбираем суффиксы строк (это либо скопированные в bytes байты, либо
	// указатели на область памяти)
	//
	const char* sfx1 = (_fa->str.len <= 14) ? _fa->str.data.bytes : _fa->str.data.ptr;
	const char* sfx2 = (_fb->str.len <= 14) ? _fb->str.data.bytes : _fb->str.data.ptr;
	//
	// Сравниваем суффиксы. Если они равны, то сравниваем их размеры
	//
	return memcmp (sfx1, sfx2, MIN (_fa->str.len, _fb->str.len) - 6) ?: CMP (_fa->str.len, _fb->str.len);
}

/**
 * @brief Сравнение полей с учётом типа
 */
static int
field_compare (union index_field* _fa, union index_field* _fb, enum index_field_type _type)
{
#if INDEX_DEBUG
	assert (_fa);
	assert (_fb);
#endif

	switch (_type)
	{
		case SNUM8:
		case SNUM16:
		case SNUM32:
			return i32_field_compare (_fa, _fb);

		case UNUM8:
		case UNUM16:
		case UNUM32:
			return u32_field_compare (_fa, _fb);

		case SNUM64:
			return i64_field_compare (_fa, _fb);

		case UNUM64:
			return u64_field_compare (_fa, _fb);

		case STRING:
			return str_field_compare (_fa, _fb);

		default:
			break;
	}

	panic ("%s: unknown field type %i", __func__, (int)_type);
}

/**
 * @brief Дополнительное сравнение адресов объектов
 *
 * Используется для упорядочивания объектов с одинаковыми значениями ключей
 * при использовании неуникальных индексов для однозначности сортировки и
 * поиска объектов. Сравнение по адресам всегда выполняется в порядке ASC.
 */
static inline int
addr_compare (const struct index_node* _na, const struct index_node* _nb)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return CMP (_na->obj, _nb->obj);
}

int
u32_compare (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_field_compare (&_na->key, &_nb->key);
}

int
i32_compare (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i32_field_compare (&_na->key, &_nb->key);
}

int
u64_compare (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_field_compare (&_na->key, &_nb->key);
}

int
i64_compare (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i64_field_compare (&_na->key, &_nb->key);
}

int
str_compare (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_field_compare (&_na->key, &_nb->key);
}

int
u32_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_compare (_nb, _na, _x);
}

int
i32_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i32_compare (_nb, _na, _x);
}

int
u64_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_compare (_nb, _na, _x);
}

int
i64_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i64_compare (_nb, _na, _x);
}

int
str_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_compare (_nb, _na, _x);
}

int
u32_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_compare (_na, _nb, _x) ?: addr_compare (_na, _nb);
}

int
i32_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i32_compare (_na, _nb, _x) ?: addr_compare (_na, _nb);
}

int
u64_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_compare (_na, _nb, _x) ?: addr_compare (_na, _nb);
}

int
i64_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i64_compare (_na, _nb, _x) ?: addr_compare (_na, _nb);
}

int
str_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_field_compare (&_na->key, &_nb->key) ?: addr_compare (_na, _nb);
}

int
u32_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_compare_with_addr (_nb, _na, _x);
}

int
i32_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i32_compare_with_addr (_nb, _na, _x);
}

int
u64_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_compare_with_addr (_nb, _na, _x);
}

int
i64_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return i64_compare_with_addr (_nb, _na, _x);
}

int
str_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_compare_with_addr (_nb, _na, _x);
}

int
u32_eq (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_compare (_na, _nb, _x) == 0;
}

int
u64_eq (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_compare (_na, _nb, _x) == 0;
}

int
str_eq (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_compare (_na, _nb, _x) == 0;
}

int
u32_eq_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u32_eq (_na, _nb, _x) && (addr_compare (_na, _nb) == 0);
}

int
u64_eq_with_addr(const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return u64_eq (_na, _nb, _x) && (addr_compare (_na, _nb) == 0);
}

int
str_eq_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
#endif

	return str_eq (_na, _nb, _x) && (addr_compare (_na, _nb) == 0);
}

int
gen_compare (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
	assert (_ic);
	assert (_ic->cardinality > 0);
#endif

	//
	// Число сравниваемых полей берём либо из ключей либо из конфигурации
	// индекса. Нам нужно минимальное значение
	//
	uintptr_t n = MIN ((uintptr_t)_na->obj, (uintptr_t)_nb->obj);
	if (n > (uintptr_t)_ic->cardinality)
		n = (uintptr_t)_ic->cardinality;

	//
	// Сравниваем поля
	//
	for (uintptr_t i = 0; i < n; ++i)
	{
		//
		// Извлекаем поля
		//
		union index_field* fa = (union index_field*)(_na->bytes + _ic->field[i].offset);
		union index_field* fb = (union index_field*)(_nb->bytes + _ic->field[i].offset);

		//
		// Сравниваем значения
		//
		int r = field_compare (fa, fb, _ic->field[i].type);
		if (r)
			return r*_ic->field[i].sort_order;
	}

	//
	// Если сравнивались два ключа без привязки к объектам, то они
	// упорядочиваются по cardinality и равны только если равны их
	// cardinality
	//
	if (((uintptr_t)_na->obj < (uintptr_t)_ic->cardinality) && ((uintptr_t)_nb->obj < (uintptr_t)_ic->cardinality))
		return CMP (_na->obj, _nb->obj);

	//
	// Если ключ сравнивался с объектом или сравнивались ключи двух
	// объектов, то они совпадают если совпадают их поля, заданные
	// ключом с меньшим cardinality
	//
	return 0;
}

int
gen_compare_with_addr (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
	assert (_ic);
	assert (_ic->cardinality > 0);
	assert (!_ic->unique);
#endif

	//
	// Сравнение объектов по значениям полей
	//
	int r = gen_compare (_na, _nb, _ic);

	//
	// Если объекты не совпадают или один из них является ключом без
	// привязки к объекту то возвращаем результат сравнения как есть
	//
	if (r || ((uintptr_t)_na->obj < (uintptr_t)_ic->cardinality) || ((uintptr_t)_nb->obj < (uintptr_t)_ic->cardinality))
		return r;

	//
	// При сравнении объектов с равными ключами упорядочиваем их по
	// адресам
	//
	return addr_compare (_na, _nb);
}

int
gen_eq (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
	assert (_ic);
#endif

	return gen_compare (_na, _nb, _ic) == 0;
}

int
gen_eq_with_addr (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_na);
	assert (_nb);
	assert (_ic);
#endif

	return gen_compare_with_addr (_na, _nb, _ic) == 0;
}

void
u32_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
#endif

	_n->obj = NULL;

	switch (_c)
	{
		case 0:
			_n->key.u32 = 0;
			break;

		case 1:
		{
			u32 len = vbuf_read_varint32 (_key);
			if (len != sizeof (u32))
				index_raise ("key is not u32");

			_n->key.u32 = vbuf_read_u32 (_key);
			break;
		}

		default:
			index_raise ("cardinality too big");
	}
}

void
i32_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
#endif

	_n->obj = NULL;

	switch (_c)
	{
		case 0:
			_n->key.i32 = INT32_MIN;
			break;

		case 1:
		{
			u32 len = vbuf_read_varint32 (_key);
			if (len != sizeof (i32))
				index_raise ("key is not i32");

			_n->key.i32 = vbuf_read_i32 (_key);
			break;
		}

		default:
			index_raise ("cardinality too big");
	}
}

void
u64_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
#endif

	_n->obj = NULL;

	switch (_c)
	{
		case 0:
			_n->key.u64 = 0;
			break;

		case 1:
		{
			u32 len = vbuf_read_varint32 (_key);
			if (len != sizeof (u64))
				index_raise ("key is not u64");

			_n->key.u64 = vbuf_read_u64 (_key);
			break;
		}

		default:
			index_raise ("cardinality too big");
	}
}

void
i64_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
#endif

	_n->obj = NULL;

	switch (_c)
	{
		case 0:
			_n->key.i64 = INT64_MIN;
			break;

		case 1:
		{
			u32 len = vbuf_read_varint32 (_key);
			if (len != sizeof (i64))
				index_raise ("key is not i64");

			_n->key.i64 = vbuf_read_i64 (_key);
			break;
		}

		default:
			index_raise ("cardinality too big");
	}
}

void
str_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x _unused_)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
#endif

	_n->obj = NULL;

	switch (_c)
	{
		case 0:
			set_str_field (&_n->key, 0, NULL);
			break;

		case 1:
		{
			u32 size = vbuf_read_varint32 (_key);
			if (size > 0xffff)
				index_raise ("string key too long");

			set_str_field (&_n->key, size, vbuf_read_bytes (_key, size));
			break;
		}

		default:
			index_raise ("cardinality too big");
	}
}

void
gen_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x)
{
#if INDEX_DEBUG
	assert (_key);
	assert (_n);
	assert (_x);
#endif

	struct index_conf* ic = _x;

	if ((_c > ic->cardinality) || (_c > nelem (ic->field)))
		index_raise ("cardinality too big");

	_n->obj = (void*)(uintptr_t)_c;

	for (int i = 0; i < _c; ++i)
	{
		u32   len = vbuf_read_varint32 (_key);
		void* key = vbuf_read_bytes (_key, len);

		union index_field* f = (union index_field*)(_n->bytes + ic->field[i].offset);
		gen_set_field (f, ic->field[i].type, len, key);
	}
}

/**
 * @brief Сохранить 6-байтный префикс строки в поле ключа
 */
static inline void
str_load_prefix (union index_field* _f, const u8* _s, u32 _len)
{
	u32 p1 = 0;
	u16 p2 = 0;

	//
	// ВНИМАНИЕ!!! Байты с меньшими индексами храним в старших байтах
	//             соответствующих чисел. Это гарантирует правильное
	//             сравнение строк с использованием арифметических
	//             команд сравнения процессора на платформах с хранением
	//             чисел от младших байт к старшим но приводит к архитектурной
	//             не переносимости кода на платформы с другим порядком
	//             хранения многобайтовых чисел
	//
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

void
set_str_field (union index_field* _f, u32 _len, const u8* _s)
{
#if INDEX_DEBUG
	assert (_f);
#endif

	_f->str.len      = _len;
	_f->str.data.ptr = NULL;

	if (_len <= 6)
	{
		str_load_prefix (_f, _s, _len);
	}
	else
	{
		str_load_prefix (_f, _s, 6);
		if (_len <= 14)
			memcpy (_f->str.data.bytes, _s + 6, _len - 6);
		else
			_f->str.data.ptr = _s + 6;
	}
}

void
gen_set_field (union index_field* _f, enum index_field_type _type, int _len, const void* _data)
{
#if INDEX_DEBUG
	assert (_f);
#endif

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
			set_str_field (_f, _len, _data);
			return;

		default:
			panic ("%s: field type can't be undefined", __func__);
	}

	panic ("%s: field type can't be undefined", __func__);
}

#define MULT1 0x6956abd6ed268a3bULL
#define MULT2 0xacd5ad43274593b1ULL
#define ROTL32(_h) (((_h) << 32) | ((_h) >> 32))

static inline void
mix_u32 (u32 _v, u64* _a, u64* _b)
{
	*_a = ROTL32 (*_a); *_a ^= _v; *_a *= MULT1;
	*_b = ROTL32 (*_b); *_b ^= _v; *_b *= MULT2;
}

static inline void
mix_u64 (u64 _v, u64* _a, u64* _b)
{
	*_a ^= _v; *_a = ROTL32 (*_a); *_a *= MULT1;
	*_b = ROTL32 (*_b); *_b ^= _v; *_b *= MULT2;
}

static inline u64
fin (u64 _a, u64 _b)
{
	_a ^= _a >> 32;
	_b ^= _b >> 32;
	_a *= MULT1;
	_b *= MULT2;

	return _a^_b^(_a >> 32)^(_b >> 33);
}

static void
str_hash (const union index_field* _f, u64* _a, u64* _b)
{
#if INDEX_DEBUG
	assert (_f);
	assert (_a);
	assert (_b);
#endif

	mix_u32 (_f->str.len, _a, _b);

	if (_f->str.len > 6)
	{
		if (_f->str.len > 14)
		{
			const u8* sfx = _f->str.data.ptr;
			u32 len = _f->str.len - 6;

			while (len >= 4)
			{
				mix_u32 (*(u32*)sfx, _a, _b);
				sfx += 4;
				len -= 4;
			}

			u32 v = 0;
			if (len&1)
				v ^= sfx[0];

			if (len&2)
			{
				v <<= 8;
				v ^= *(u16*)(sfx+(len&1));
			}

			mix_u32 (v, _a, _b);
		}
		else
		{
			mix_u64 (_f->str.data.u64, _a, _b);
		}
	}

	mix_u32 (_f->str.prefix2, _a, _b);
	mix_u32 (_f->str.prefix1, _a, _b);
}

u64
gen_hash_node (const struct index_node* _n, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_n);
	assert (_ic);
#endif

	u64 a = seed[0];
	u64 b = seed[1];
	int c = _ic->cardinality;

	if (c == 1)
	{
		switch (_ic->field[0].type)
		{
			case SNUM8:
			case UNUM8:
			case SNUM16:
			case UNUM16:
			case SNUM32:
			case UNUM32:
				a ^= _n->key.u32;
				a ^= a >> 11; a ^= a >> 13;
				a *= MULT1;
				a -= b;
				return a^(a>>32);

			case SNUM64:
			case UNUM64:
				mix_u64 (_n->key.u64, &a, &b);
				return fin (a, b);

			case STRING:
				str_hash (&_n->key, &a, &b);
				return fin (a, b);

			default:
				panic ("%s: unknown field [0] type %i", __func__, (int)_ic->field[0].type);
		}
	}

	for (int i = 0; i < c; ++i)
	{
		union index_field* f = (union index_field*)(_n->bytes + _ic->field[i].offset);
		switch(_ic->field[i].type)
		{
			case SNUM8:
			case UNUM8:
			case SNUM16:
			case UNUM16:
			case SNUM32:
			case UNUM32:
				mix_u32 (f->u32, &a, &b);
				break;

			case SNUM64:
			case UNUM64:
				mix_u64 (f->u64, &a, &b);
				break;

			case STRING:
				str_hash (f, &a, &b);
				break;

			default:
				panic ("%s: unknown field [%i] type %i", __func__, i, (int)_ic->field[i].type);
		}
	}

	return fin (a, b);
}

const char*
index_type (enum index_type _t)
{
	switch (_t)
	{
		case HASH:
			return "HASH";
		case NUMHASH:
			return "NUMHASH";
		case SPTREE:
			return "SPTREE";
		case FASTTREE:
			return "FASTTREE";
		case COMPACTTREE:
			return "COMPACTTREE";
		case POSTREE:
			return "POSTREE";
		case PHASH:
			return "PHASH";
		case MAX_INDEX_TYPE:
		default:
			break;
	}

	panic ("%s: unknown index type:%i", __func__, _t);
	return NULL;
}

const char*
index_field_type (enum index_field_type _t)
{
	switch (_t)
	{
		case UNUM16:
			return "UNUM16";
		case SNUM16:
			return "SNUM16";
		case UNUM32:
			return "UNUM32";
		case SNUM32:
			return "SNUM32";
		case UNUM64:
			return "UNUM64";
		case SNUM64:
			return "SNUM64";
		case STRING:
			return "STRING";
		case UNUM8:
			return "UNUM8";
		case SNUM8:
			return "SNUM8";
		default:
			break;
	}

	panic ("%s: unknown index field type:%i", __func__, _t);
	return NULL;
}

const char*
index_sort_order (enum index_sort_order _t)
{
	switch (_t)
	{
		case ASC:
			return "ASC";
		case DESC:
			return "DESC";
		default:
			break;
	};

	panic ("%s: unknown index sort order:%i", __func__, _t);
	return NULL;
}

void
index_conf_sort_fields (struct index_conf* _d)
{
#if INDEX_DEBUG
	assert (_d);
#endif

	for (int i = _d->cardinality - 1; i > 0; --i)
	{
		for (int j = 0; j < i; ++j)
		{
			int ixa = _d->fill_order[j];
			int ixb = _d->fill_order[j + 1];

			if (_d->field[ixa].index > _d->field[ixb].index)
			{
				_d->fill_order[j + 1] = ixa;
				_d->fill_order[j]     = ixb;
			}
			else if (_d->field[ixa].index == _d->field[ixb].index)
			{
				index_raise ("index_conf.field[_].index is duplicate");
			}
		}
	}
}

void
index_conf_validate (struct index_conf* _d)
{
#if INDEX_DEBUG
	assert (_d);
#endif

	if (_d->n > 8)
		index_raise ("index_conf.n is too big");

	if (_d->cardinality == 0)
		index_raise ("index_conf.cardinality is 0");

	if (_d->cardinality > nelem (_d->field))
		index_raise ("index_conf.cardinality is too big");

	if ((_d->type < 0) || (_d->type >= MAX_INDEX_TYPE))
		index_raise ("index_conf.type is invalid");

	if ((_d->unique != 0) && (_d->unique != 1))
		index_raise ("index_conf.unique is invalid");

	if (!_d->unique && index_type_is_hash (_d->type))
		index_raise ("hash index should be unique");

	//
	// Проверяем типы полей и сортировки и вычисляем минимальное
	// количество полей индексируемого объекта
	//
	for (int k = 0; k < _d->cardinality; ++k)
	{
		if ((_d->field[k].sort_order != ASC) && (_d->field[k].sort_order != DESC))
			index_raise("index_conf.field[_].sort_order is invalid");

		if ((_d->field[k].type < UNUM16) || (_d->field[k].type >= MAX_FIELD_TYPE))
			index_raise("index_conf.field[_].type is invalid");

		//
		// Начальное заполнение порядка обхода полей
		//
		_d->fill_order[k] = k;

		//
		// Вычисляем минимальное количество полей объекта
		//
		if (_d->min_tuple_cardinality < (_d->field[k].index + 1))
			_d->min_tuple_cardinality = _d->field[k].index + 1;
	}

	//
	// Сортируем порядок обхода полей объекта при заполнении ключа
	//
	index_conf_sort_fields (_d);
}

void
index_conf_merge_unique (struct index_conf* _to, struct index_conf* _from)
{
#if INDEX_DEBUG
	assert (_to);
	assert (_from);
#endif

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
		// Дополняем неуникальный индекс полем из уникального индекса. Все
		// дополнительные поля из уникального индекса добавляются после полей,
		// явно заданных в неуникальном индексе, чтобы не нарушать порядок
		// сортировки записей
		//
		_to->fill_order[j] = j;
		_to->field[j]      = _from->field[i];
		++_to->cardinality;
	}

	//
	// Если неуникальный индекс был дополнен, то заново пересортируем
	// порядок обхода полей индексируемого объекта при заполнении ключа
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
index_conf_write (struct vbuf* _b, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_b);
	assert (_ic);
#endif

	char version = !_ic->notnull ? 0x10 : 0x11;
	vbuf_write_i8 (_b, version);

	vbuf_write_i8 (_b, _ic->cardinality);
	vbuf_write_i8 (_b, _ic->type);
	vbuf_write_i8 (_b, _ic->unique);
	if (version >= 0x11)
		vbuf_write_i8 (_b, _ic->notnull);

	for (int i = 0; i < _ic->cardinality; ++i)
	{
		vbuf_write_i8 (_b, _ic->field[i].index);
		vbuf_write_i8 (_b, _ic->field[i].sort_order);
		vbuf_write_i8 (_b, _ic->field[i].type);
	}
}

void
index_conf_read (struct vbuf* _b, struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_b);
	assert (_ic);
#endif

	char version = vbuf_read_i8 (_b);
	if ((version != 0x10) && (version != 0x11))
		index_raise ("index_conf bad version");

	_ic->cardinality = vbuf_read_u8 (_b);
	_ic->type        = vbuf_read_i8 (_b);
	_ic->unique      = (bool)vbuf_read_u8 (_b);
	_ic->notnull     = (version >= 0x11) ? (bool)vbuf_read_u8 (_b) : false;

	if (_ic->cardinality > nelem(_ic->field))
		index_raise ("index_conf.cardinality is too big");

	for (int i = 0; i < _ic->cardinality; ++i)
	{
		_ic->field[i].index      = vbuf_read_u8 (_b);
		_ic->field[i].sort_order = vbuf_read_i8 (_b);
		_ic->field[i].type       = vbuf_read_i8 (_b);
	}
}

void
index_conf_print (struct vbuf* _out, const struct index_conf* _ic)
{
#if INDEX_DEBUG
	assert (_out);
	assert (_ic);
#endif

	vbuf_printf (_out, "i:%i min_tuple_cardinality:%i cardinality:%i type:%s unique:%i notnull:%i",
				_ic->n, _ic->min_tuple_cardinality, _ic->cardinality, index_type (_ic->type),
				 _ic->unique, _ic->notnull);

	for (int i = 0; i < _ic->cardinality; ++i)
	{
		vbuf_printf (_out, " field%i:{index:%i type:%s sort:%s}", i,
						_ic->field[i].index, index_field_type (_ic->field[i].type),
						index_sort_order (_ic->field[i].sort_order));
	}
}

void*
index_node2ptr (void* _nodes, size_t _count, size_t _nmemb)
{
	for (size_t i = 0; i < _count; ++i)
	{
		struct index_node* src = _nodes + i*_nmemb;
		struct tnt_ptr*    dst = _nodes + i*sizeof (struct tnt_ptr);

		*dst = tnt_obj2ptr (src->obj);
	}

	return _nodes;
}

register_source ()
