/**
 * @file
 * @brief Вспомогательные функций работы с динамическим буфером из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <objc.h>
#include <say.h>

#include "index_lua.h"

const struct index_conf*
luaO_index_conf (const struct Index* _ix)
{
	assert (_ix);

	return &_ix->conf;
}

struct index_node*
luaO_index_searchpattern (const struct Index* _ix)
{
	assert (_ix);

	return &((struct Index*)_ix)->search_pattern;
}

struct tnt_object*
luaO_index_find_node (const struct Index* _ix, const struct index_node* _node)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);
	assert (_node);

	return [(id<BasicIndex>)_ix find_node:_node];
}

u32
luaO_index_size (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	return [(id<BasicIndex>)_ix size];
}

u32
luaO_index_slots (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	return [(id<BasicIndex>)_ix slots];
}

struct tnt_object*
luaO_index_iterator_next (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	return [(id<BasicIndex>)_ix iterator_next];
}

void
luaO_index_iterator_init (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	[(id<BasicIndex>)_ix iterator_init];
}

void
luaO_index_iterator_init_with_node (const struct Index* _ix, const struct index_node* _n)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);
	assert (_n);

	[(id<BasicIndex>)_ix iterator_init_with_node:_n];
}

void
luaO_index_iterator_init_with_object (const struct Index* _ix, struct tnt_object* _o)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);
	assert (_o);

	[(id<BasicIndex>)_ix iterator_init_with_object:_o];
}

void
luaO_index_iterator_init_with_direction (const struct Index* _ix, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);

	[(id<IterIndex>)_ix iterator_init_with_direction:_d];
}

void
luaO_index_iterator_init_with_node_direction (const struct Index* _ix, const struct index_node* _n, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);
	assert (_n);

	[(id<IterIndex>)_ix iterator_init_with_node:_n direction:_d];
}

void
luaO_index_iterator_init_with_object_direction (const struct Index* _ix, struct tnt_object* _o, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);
	assert (_o);

	[(id<IterIndex>)_ix iterator_init_with_object:_o direction:_d];
}

u32
luaO_index_position_with_node (const struct Index* _ix, const struct index_node* _n)
{
	assert (_ix);
	assert ([_ix isKindOf:[NIHTree class]]);
	assert (_n);

	return [(NIHTree*)_ix position_with_node:_n];
}

u32
luaO_index_position_with_object (const struct Index* _ix, struct tnt_object* _o)
{
	assert (_ix);
	assert ([_ix isKindOf:[NIHTree class]]);
	assert (_o);

	return [(NIHTree*)_ix position_with_object:_o];
}

struct tnt_object*
luaO_index_get (const struct Index* _ix, u32 _i)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	return [(id<HashIndex>)_ix get:_i];
}

u32
luaO_index_cur_iter (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	return [(id<HashIndex>)_ix cur_iter];
}

void
luaO_index_iterator_init_pos (const struct Index* _ix, u32 _i)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	[(id<HashIndex>)_ix iterator_init_pos:_i];
}

/**
 * @brief Инициализация модуля tbuf
 *
 * Вообще говоря данная библиотека не требует специальной инициализации,
 * но всё равно резервируем под неё место для правильного порядка.
 */
static const char* g_module_depend[] = {"lua/root", NULL};
static struct tnt_module g_module_index =
{
	.name   = "lua/index",
	.depend = g_module_depend
};

register_module (g_module_index)
register_source ()
