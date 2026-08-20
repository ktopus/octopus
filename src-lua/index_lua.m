/**
 * @file
 * @brief Вспомогательные функций работы с индексами из LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <objc.h>
#include <say.h>

#include "octopus_lua.h"
#include "index_lua.h"

/**
 * @brief Общая реализация перехвата исключений и их обработки
 *
 * Отдельно IndexError не перехватываем, он не даёт ничего нового к
 * Error.
 */
#define INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR() \
	@catch (Error* e) \
	{ \
		say_error ("%s: %s", __func__, [e reason]); \
		struct lua_State* L = luaO_getL (); \
		lua_pushfstring (L, "%s: %s", __func__, [e reason]); \
		[e release]; \
		lua_error (L); \
	} \
	@catch (...) \
	{ \
		panic ("%s: %s", __func__, "unknown error"); \
	}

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

	@try
	{
		return [(id<BasicIndex>)_ix find_node:_node];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return NULL;
}

u32
luaO_index_size (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	@try
	{
		return [(id<BasicIndex>)_ix size];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return 0;
}

u32
luaO_index_slots (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	@try
	{
		return [(id<BasicIndex>)_ix slots];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return 0;
}

struct tnt_object*
luaO_index_iterator_next (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	@try
	{
		return [(id<BasicIndex>)_ix iterator_next];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return NULL;
}

void
luaO_index_iterator_init (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);

	@try
	{
		[(id<BasicIndex>)_ix iterator_init];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

void
luaO_index_iterator_init_with_node (const struct Index* _ix, const struct index_node* _n)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);
	assert (_n);

	@try
	{
		[(id<BasicIndex>)_ix iterator_init_with_node:_n];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

void
luaO_index_iterator_init_with_object (const struct Index* _ix, struct tnt_object* _o)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(BasicIndex)]);
	assert (_o);

	@try
	{
		[(id<BasicIndex>)_ix iterator_init_with_object:_o];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

void
luaO_index_iterator_init_with_direction (const struct Index* _ix, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);

	@try
	{
		[(id<IterIndex>)_ix iterator_init_with_direction:_d];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

void
luaO_index_iterator_init_with_node_direction (const struct Index* _ix, const struct index_node* _n, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);
	assert (_n);

	@try
	{
		[(id<IterIndex>)_ix iterator_init_with_node:_n direction:_d];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

void
luaO_index_iterator_init_with_object_direction (const struct Index* _ix, struct tnt_object* _o, enum iterator_direction _d)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(IterIndex)]);
	assert (_o);

	@try
	{
		[(id<IterIndex>)_ix iterator_init_with_object:_o direction:_d];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
}

u32
luaO_index_position_with_node (const struct Index* _ix, const struct index_node* _n)
{
	assert (_ix);
	assert ([_ix isKindOf:[NIHTree class]]);
	assert (_n);

	@try
	{
		return [(NIHTree*)_ix position_with_node:_n];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return 0;
}

u32
luaO_index_position_with_object (const struct Index* _ix, struct tnt_object* _o)
{
	assert (_ix);
	assert ([_ix isKindOf:[NIHTree class]]);
	assert (_o);

	@try
	{
		return [(NIHTree*)_ix position_with_object:_o];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return 0;
}

struct tnt_object*
luaO_index_get (const struct Index* _ix, u32 _i)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	@try
	{
		return [(id<HashIndex>)_ix get:_i];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return NULL;
}

u32
luaO_index_cur_iter (const struct Index* _ix)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	@try
	{
		return [(id<HashIndex>)_ix cur_iter];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();

	return 0;
}

void
luaO_index_iterator_init_pos (const struct Index* _ix, u32 _i)
{
	assert (_ix);
	assert ([_ix conformsToProtocol:@protocol(HashIndex)]);

	@try
	{
		[(id<HashIndex>)_ix iterator_init_pos:_i];
	}
	INDEX_LUA_CATCH_SAY_AND_RELEASE_ERROR ();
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
