/*
 * Copyright (C) 2016, 2017 Mail.RU
 * Copyright (C) 2016 Yura Sokolov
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
#include <cfg/defs.h>
#import <util.h>
#import <fiber.h>
#import <octopus_ev.h>
#import <tbuf.h>
#import <say.h>
#import <stat.h>
#include <unistd.h>
#include <stdio.h>
#include <net_io.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <stdarg.h>
#include <graphite.h>
#ifdef CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

#define mtu (1400)
static char g_graphite_head[256];
static int g_graphite_head_len = 0;

static struct sockaddr_in g_graphite_addr;
int graphite_sock = -1;

static char g_graphite_buffer[2048];
static int g_graphite_buflen;

static ev_prepare  g_graphite_flush_prepare;
static ev_periodic g_graphite_send_version_periodic;

static void
reload_graphite_addr (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	const char* ga = _new->graphite_addr;
	bool valid = false;

#ifdef GRAPHITE_ADDR
#define _str(x) #x
#define str(x) _str(x)
#define graddr str (GRAPHITE_ADDR)
	if (!ga || (ga[0] == 0))
			ga = graddr;
#endif

	if (ga && (ga[0] != 0))
	{
		valid = !atosin (ga, &g_graphite_addr);
		if (!valid)
			say_warn ("graphite_addr: %s invalid", ga);
	}
	else
	{
		say_warn ("graphite_addr not given");
	}

	if (valid && (graphite_sock == -1))
	{
		graphite_sock = socket (PF_INET, SOCK_DGRAM, 0);
		if (graphite_sock == -1)
			say_syserror ("graphite socket");
	}
	else if (!valid && (graphite_sock != -1))
	{
		close (graphite_sock);
		graphite_sock = -1;
	}
}

static void
graphite_flush (int _addlen)
{
	if ((graphite_sock == -1) || ((g_graphite_buflen == 0) && (_addlen == 0)))
		return;

	if ((_addlen > 0) && ((g_graphite_buflen + _addlen) < mtu))
	{
		g_graphite_buflen += _addlen;
		ev_prepare_start (&g_graphite_flush_prepare);
		return;
	}

	sendto (graphite_sock, g_graphite_buffer, g_graphite_buflen, MSG_DONTWAIT,
			(struct sockaddr*)&g_graphite_addr, sizeof (g_graphite_addr));

	if ((_addlen > 0) && ((g_graphite_buflen + _addlen) < sizeof (g_graphite_buffer)))
	{
		memmove (g_graphite_buffer, g_graphite_buffer + g_graphite_buflen, _addlen);
		g_graphite_buflen = _addlen;
	}
	else
	{
		g_graphite_buflen = 0;
		ev_prepare_stop (&g_graphite_flush_prepare);
	}
}

void
graphite_flush_now ()
{
	graphite_flush (0);
}

static void
graphite_flush_cb (ev_prepare* _w _unused_, int _revents _unused_)
{
	graphite_flush (0);
}

static void
graphite_send_version (ev_periodic* _w _unused_, int _revents _unused_)
{
	static u64 g_vers = -1;

	if (g_vers == -1)
	{
			extern const char octopus_bundle_string[];
			g_vers = atoll (octopus_bundle_string);
	}

	if (g_vers > 0)
		graphite_send2 ("version", "version", g_vers);
}

void
graphite_send1 (char const* _name, double _value)
{
	if (graphite_sock == -1)
		return;

	int oldlen = g_graphite_buflen;
	int addlen = snprintf (g_graphite_buffer + oldlen, sizeof( g_graphite_buffer) - oldlen,
						   "%.*s.%s %.3f %d\n", g_graphite_head_len, g_graphite_head,
						   _name, _value, (u32)ev_now ());

	graphite_flush (addlen);
}

void
graphite_send2 (char const* _base, char const* _name, double _value)
{
	if (graphite_sock == -1)
		return;

	int oldlen = g_graphite_buflen;
	int addlen = snprintf (g_graphite_buffer + oldlen, sizeof (g_graphite_buffer) - oldlen,
						   "%.*s.%s.%s %.3f %d\n", g_graphite_head_len, g_graphite_head,
						   _base, _name, _value, (u32)ev_now());

	graphite_flush (addlen);
}

void
graphite_send3 (char const *_base, char const *_name, char const *_suffix, double _value)
{
	if (graphite_sock == -1)
		return;

	int oldlen = g_graphite_buflen;
	int addlen = snprintf (g_graphite_buffer + oldlen, sizeof (g_graphite_buffer) - oldlen,
						   "%.*s.%s.%s.%s %.3f %d\n", g_graphite_head_len, g_graphite_head,
						   _base, _name, _suffix, _value, (u32)ev_now());

	graphite_flush (addlen);
}

static struct tnt_module g_graphite_mod =
{
	.reload_config = reload_graphite_addr,
};

void
graphite_init ()
{
	char buf[65] = {};
	if (gethostname (buf, sizeof (buf)) != 0)
		strcpy (buf,  "unknown");

	char *addr = NULL;
#if CFG_primary_addr
	addr = cfg.primary_addr;
#endif

	g_graphite_head_len = snprintf (g_graphite_head, sizeof (g_graphite_head) - 1,
									"my.octopus.%s%s%s%s", buf, addr ? ":" : "",
									addr ?: "", cfg.custom_proc_title ?: "");
	if (g_graphite_head_len > sizeof (g_graphite_head) - 1)
		g_graphite_head_len = sizeof (g_graphite_head) - 1;

	/* between s/[. ()]/_/ */
	for (int i = 11/*strlen ("my.octopus.")*/; i < g_graphite_head_len; ++i)
	{
		if ((g_graphite_head[i] == '.') || (g_graphite_head[i] == ' ') ||
			(g_graphite_head[i] == '(') || (g_graphite_head[i] == ')'))
		{
			g_graphite_head[i] = '_';
		}
	}
	g_graphite_head[g_graphite_head_len] = 0;

	reload_graphite_addr (NULL, &cfg);
	ev_prepare_init (&g_graphite_flush_prepare, graphite_flush_cb);
	ev_periodic_init (&g_graphite_send_version_periodic, graphite_send_version, 59.999, 60, 0);
	ev_periodic_start (&g_graphite_send_version_periodic);
#if CFG_lua_path
	luaO_require_or_panic ("graphite", true, NULL);
#endif
}

register_module (g_graphite_mod)
register_source ()
