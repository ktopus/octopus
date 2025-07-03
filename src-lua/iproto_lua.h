/**
 * @file
 * @brief Интеграция функций управления iproto-соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __IPROTO_LUA_H
#define __IPROTO_LUA_H

#include <iproto_mbox.h>
#include <net_egress_iproto.h>
#include <net_service_iproto.h>

#include "octopus_lua.h"

struct luaO_iproto_mbox
{
	struct iproto_mbox* mbox;
};

void luaO_iproto_mbox_init (struct luaO_iproto_mbox* _mbox);
int luaO_iproto_mbox_sent (struct luaO_iproto_mbox* _mbox);
int luaO_iproto_mbox_count (struct luaO_iproto_mbox* _mbox);
struct iproto* luaO_iproto_mbox_peek (struct luaO_iproto_mbox* _mbox);
struct iproto* luaO_iproto_mbox_get (struct luaO_iproto_mbox* _mbox);
void luaO_iproto_mbox_reset (struct luaO_iproto_mbox* _mbox);
void luaO_iproto_mbox_release (struct luaO_iproto_mbox* _mbox);

struct luaO_iproto_egress
{
	net_egress_iproto* peer;
};

void luaO_iproto_egress_init (struct luaO_iproto_egress* _e);
void luaO_iproto_egress_connect (struct luaO_iproto_egress* _e, const char* _addr);
const char* luaO_iproto_egress_peername (struct luaO_iproto_egress* _e);
uint32_t luaO_iproto_egress_send_mbox (struct luaO_iproto_egress* _e, struct luaO_iproto_mbox* _mbox,
									   u16 _msg, u16 _sid, void* _data, int _len);
void luaO_iproto_egress_close (struct luaO_iproto_egress* _e);
void luaO_iproto_egress_release (struct luaO_iproto_egress* _e);

struct luaO_iproto_service
{
	net_service_iproto* service;
};

void luaO_iproto_service_init (struct luaO_iproto_service* _s);
void luaO_iproto_service_bind (struct luaO_iproto_service* _s, const char* _addr, int _climit, int _wlimit);
void luaO_iproto_service_clear (struct luaO_iproto_service* _s);
void luaO_iproto_service_stop (struct luaO_iproto_service* _s);
void luaO_iproto_service_release (struct luaO_iproto_service* _s);

#endif /* __IPROTO_LUA_H */
