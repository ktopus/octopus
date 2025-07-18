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

#include <util.h>
#include <stdbool.h>

#include <tbuf.h>
#include <fiber.h>
#include <pickle.h>
#include <say.h>
#include <index.h>

@implementation IndexError
@end

void __attribute__((noreturn)) oct_cold
index_raise_ (const char* _file, int _line, const char* _msg)
{
	@throw [[IndexError with_reason: _msg] init_line:_line file:_file];
}

/**
 * @brief Выбрать функцию сравнения в зависимости от сочетания полей
 *        sort_order и unique
 */
#define COMPARE(_type, _conf)                                                                                 \
	((_conf)->field[0].sort_order != DESC) ?                                                                  \
		((_conf)->unique ? (index_cmp_t)_type##_compare      : (index_cmp_t)_type##_compare_with_addr     ) : \
		((_conf)->unique ? (index_cmp_t)_type##_compare_desc : (index_cmp_t)_type##_compare_with_addr_desc)

/**
 * @brief Выбрать функцию сравнения на эквивалентность
 */
#define EQ(_type, _conf) ((_conf)->unique ? (index_cmp_t)_type##_eq : (index_cmp_t)_type##_eq_with_addr)

@implementation Index
+(id)
new_conf:(const struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	Index* ix = nil;

	//
	// Проверяем тип индекса и распределяем память для индекса
	// соответствующего типа
	//
	switch (_ic->type)
	{
		case NUMHASH:
			if (!_ic->unique)
				index_raise ("NUMHASH index must be unique");

			if (_ic->cardinality != 1)
				index_raise ("NUMHASH can index only one field");

			switch (_ic->field[0].type)
			{
				case SNUM8:
				case UNUM8:
				case SNUM16:
				case UNUM16:
				case SNUM32:
				case UNUM32:
					ix = [Int32Hash alloc];
					break;

				case SNUM64:
				case UNUM64:
					ix = [Int64Hash alloc];
					break;

				default:
					index_raise ("field type of NUMHASH index must be one of the numeric type");
			}
			break;

		case HASH:
			if (!_ic->unique)
				index_raise ("HASH index must be unique");

			ix = [GenHash alloc];
			break;

		case PHASH:
			if (!_ic->unique)
				index_raise ("PHASH index must be unique");

			ix = [PHash alloc];
			break;

		case SPTREE:
			ix = [SPTree alloc];
			break;

		case FASTTREE:
			ix = [TWLFastTree alloc];
			break;

		case COMPACTTREE:
			ix = [TWLCompactTree alloc];
			break;

		case POSTREE:
			ix = [NIHCompactTree alloc];
			break;

		default:
			index_raise ("unknown index type");
			break;
	}

	//
	// Инициализируем и возвращаем индекс
	//
	return [ix init:_ic dtor:_dc];
}

-(id)
init:(const struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc
{
	assert (_ic);
	assert (_dc);

	[super init];

	memcpy (&conf, _ic, sizeof (*_ic));

	//
	// Для большей скорости в случае одноколоночных индексов определённых
	// типов используем специализированные варианты функций вместо функций
	// общего вида
	//
	if (_ic->cardinality == 1)
	{
		conf.field[0].offset = 0;

		//
		// Настройка общих параметров для типов со знаком и без знака
		//
		switch (_ic->field[0].type)
		{
			case SNUM32:
			case UNUM32:
				node_size = sizeof (struct tnt_object*) + field_sizeof (union index_field, u32);
				eq        = EQ (u32, &conf);
				dtor      = _dc->u32;
				dtor_arg  = (void*)(uintptr_t)_ic->field[0].index;
				break;

			case SNUM64:
			case UNUM64:
				node_size = sizeof (struct tnt_object*) + field_sizeof (union index_field, u64);
				eq        = EQ (u64, &conf);
				dtor      = _dc->u64;
				dtor_arg  = (void*)(uintptr_t)_ic->field[0].index;
				break;

			case STRING:
				node_size    = sizeof (struct tnt_object*) + field_sizeof (union index_field, str);
				init_pattern = str_init_pattern;
				eq           = EQ (str, &conf);
				compare      = COMPARE (str, &conf);
				dtor         = _dc->str;
				dtor_arg     = (void*)(uintptr_t)_ic->field[0].index;
				break;

			default:
				break;
		}

		//
		// Донастройка дополнительных параметров для типов со знаком и
		// без знака
		//
		switch (_ic->field[0].type)
		{
			case SNUM32:
				init_pattern = i32_init_pattern;
				compare      = COMPARE (i32, &conf);
				break;

			case UNUM32:
				init_pattern = u32_init_pattern;
				compare      = COMPARE (u32, &conf);
				break;

			case SNUM64:
				init_pattern = i64_init_pattern;
				compare      = COMPARE (i64, &conf);
				break;

			case UNUM64:
				init_pattern = u64_init_pattern;
				compare      = COMPARE (u64, &conf);
				break;

			default:
				break;
		}
	}

	if (node_size == 0)
	{
		int offset = 0;
		for (int i = 0; i < _ic->cardinality; ++i)
		{
			conf.field[i].offset = offset;
			switch (_ic->field[i].type)
			{
				case SNUM8:
				case SNUM16:
				case SNUM32:
					offset += field_sizeof (union index_field, i32);
					break;

				case UNUM8:
				case UNUM16:
				case UNUM32:
					offset += field_sizeof (union index_field, u32);
					break;

				case SNUM64:
					offset += field_sizeof (union index_field, i64);
					break;

				case UNUM64:
					offset += field_sizeof (union index_field, u64);
					break;

				case STRING:
					offset += field_sizeof (union index_field, str);
					break;

				default:
					panic ("%s: unknown field [%i] type %"PRIu8, __func__, i, _ic->field[i].type);
			}
		}

		node_size    = sizeof (struct tnt_object*) + offset;
		init_pattern = gen_init_pattern;
		eq           = conf.unique ? (index_cmp_t)gen_eq : (index_cmp_t)gen_eq_with_addr;
		compare      = conf.unique ? (index_cmp_t)gen_compare : (index_cmp_t)gen_compare_with_addr;
		dtor         = _dc->gen;
		dtor_arg     = &conf;
	}

	assert (node_size > 0);
	assert (init_pattern);
	assert (eq);
	assert (compare);
	assert (dtor);
	return self;
}

-(u32)
cardinality
{
	return conf.cardinality;
}

-(int)
eq:(struct tnt_object*)_a :(struct tnt_object*)_b
{
	struct index_node node_b;

	dtor (_a, &node_a, dtor_arg);
	dtor (_b, &node_b, dtor_arg);

	return eq (&node_a, &node_b, self->dtor_arg);
}

-(void)
valid_object:(struct tnt_object*)_o
{
	dtor (_o, &node_a, dtor_arg);
}

-(struct tnt_object*)
find:(const char*)_key
{
	search_pattern.obj = (void*)(uintptr_t)1; /* cardinality */
	switch (conf.field[0].type)
	{
		case SNUM8:
			search_pattern.key.i32 = (i32)*(i8*)_key;
			break;

		case UNUM8:
			search_pattern.key.u32 = (u32)*(u8*)_key;
			break;

		case SNUM16:
			search_pattern.key.i32 = (i32)*(i16*)_key;
			break;

		case UNUM16:
			search_pattern.key.u32 = (u32)*(u16*)_key;
			break;

		case SNUM32:
			search_pattern.key.i32 = *(i32*)_key;
			break;

		case UNUM32:
			search_pattern.key.u32 = *(u32*)_key;
			break;

		case SNUM64:
			search_pattern.key.i64 = *(i64*)_key;
			break;

		case UNUM64:
			search_pattern.key.u64 = *(u64*)_key;
			break;

		case STRING:
			set_str_field (&search_pattern.key, strlen (_key), (const u8*)_key);
			break;

		default:
			panic ("%s: unknown field type %i", __func__, (int)conf.field[0].type);
	}

	return [(id<BasicIndex>)self find_node: &search_pattern];
}

-(u32)
size
{
	raise_fmt ("must be implemented in subclass");

	return 0;
}

-(const char*)
info
{
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	tbuf_printf (&b, "%s ", [[self class] name]);
	index_conf_print (&b, &conf);
	return b.ptr;
}
@end

register_source()
