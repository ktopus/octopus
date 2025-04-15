/**
 * @file
 * @brief Интеграция функций управления iproto-соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __IPROTO_LUA_H
#define __IPROTO_LUA_H

#include <iproto.h>
#include "octopus_lua.h"

struct luaO_iproto_egress
{
	struct iproto_egress* peer;
};

void luaO_iproto_egress_init (struct luaO_iproto_egress* _e);
const char* luaO_iproto_egress_peername (struct luaO_iproto_egress* _e);
void luaO_iproto_egress_connect (struct luaO_iproto_egress* _e, const char* _addr);
void luaO_iproto_egress_close (struct luaO_iproto_egress* _e);

struct luaO_iproto_mbox
{
	struct iproto_mbox* mbox;
};

void luaO_iproto_mbox_init (struct luaO_iproto_mbox* _mbox);
int luaO_iproto_mbox_send (struct luaO_iproto_mbox* _mbox, struct luaO_iproto_egress* _e, u16 _msg, u16 _sid, void* _data, int _len);
//int gc_iproto_mbox_wait (struct luaO_iproto_mbox* _mbox, int _count, double _timeout);
int luaO_iproto_mbox_sent (struct luaO_iproto_mbox* _mbox);
int luaO_iproto_mbox_count (struct luaO_iproto_mbox* _mbox);
struct iproto* luaO_iproto_mbox_get (struct luaO_iproto_mbox* _mbox);
struct iproto* luaO_iproto_mbox_peek (struct luaO_iproto_mbox* _mbox);
void luaO_iproto_mbox_reset (struct luaO_iproto_mbox* _mbox);
void luaO_iproto_mbox_release (struct luaO_iproto_mbox* _mbox);

/**
 * @brief Инициализация функций библиотеки iproto
 */
int luaO_iproto_openlib (lua_State* _L);

#endif /* __IPROTO_LUA_H */
