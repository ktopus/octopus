/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017  Yuriy Vostrikov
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

#import <util.h>
#import <fiber.h>
#import <log_io.h>
#import <net_io.h>
#import <iproto.h>
#import <pickle.h>
#import <say.h>
#import <util.h>

#include <third_party/crc32.h>

#include <string.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/ioctl.h>
#include <sys/types.h>

#if CFG_lua_path
#import <src-lua/octopus_lua.h>
#endif

#import <mod/feeder/feeder.h>
#import <mod/feeder/feeder_version.h>

const char *filter_type_names[] = {
	"ID",
	"LUA",
	"C"
};

struct registered_callback {
	char name[REPLICATION_FILTER_NAME_LEN];
	filter_callback filter;
};

struct registered_callbacks {
	struct registered_callback *callbacks;
	int capa, count;
};

static struct registered_callbacks registered = {NULL, 0, 0};

static Feeder *feeder;
@implementation Feeder
- (id) init_fd:(int)fd_
{
	[super init];
	fd = fd_;
	shard_id = -1;
	keepalive_fiber_enabled = false;
	reader = [[XLogReader alloc] init_recovery:(id)self];
	return self;
}

+ (void)
register_filter: (const char*)name call: (filter_callback)filter
{
	if (strlen(name) >= REPLICATION_FILTER_NAME_LEN) {
		panic("Filter callback name '%s' too long", name);
	}

	if (registered.capa == 0) {
		registered.callbacks = xcalloc(sizeof(*registered.callbacks), 4);
		registered.capa = 4;
	} else if (registered.count == registered.capa) {
		registered.callbacks = xrealloc(registered.callbacks, sizeof(*registered.callbacks) * registered.capa * 2);
		registered.capa *= 2;
	}

	int i;
	for(i=0; i < registered.count; i++) {
		if (strncmp(name, registered.callbacks[i].name,
				       	REPLICATION_FILTER_NAME_LEN) == 0) {
			panic("feeder filter callback '%s' already registered", name);
		}
	}

	strncpy(registered.callbacks[registered.count].name, name,
		       	REPLICATION_FILTER_NAME_LEN);
	registered.callbacks[registered.count].filter = filter;
	registered.count++;
}

static void
writef(int fd, const char *b, size_t len)
{
	do {
		ssize_t r = write(fd, b, len);
		if (r < 0 && errno == EINTR)
			continue;
		if (r <= 0) {
			say_syserror("write");
			_exit(EXIT_SUCCESS);
		}
		b += r;
		len -= r;
	} while (len > 0);
}


struct row_v12 *
id_filter(struct row_v12 *r, __attribute((unused)) const char *arg, __attribute__((unused)) int arglen)
{
	return r;
}

struct row_v12*
shard_filter (struct row_v12* _row, const char* _arg, int _arglen)
{
	if (_row == NULL)
	{
		if (_arglen)
			feeder->shard_id = atoi (_arg);
		return NULL;
	}

	if ((_row->scn == -1) || ((_row->lsn == 0) && (_row->scn == 0)))
		return _row;

	if ((feeder->shard_id != -1) && (_row->shard_id != feeder->shard_id))
		return NULL;

	return _row;
}

#if CFG_lua_path
struct row_v12 *
lua_filter(struct row_v12 *r, __attribute((unused)) const char *arg, __attribute__((unused)) int arglen)
{
	struct lua_State *L = fiber->L;

	lua_pushvalue(L, 2);
	lua_pushvalue(L, 3);
	if (r) {
		lua_pushlightuserdata(L, r);
	} else {
		lua_pushnil(L);
	}
	lua_pushvalue(L, 4);

	if (lua_pcall(L, 3, 1, 1) != 0) {
		say_error("lua filter error: %s", lua_tostring(L, -1));
		_exit(EXIT_FAILURE);
	}

	if (lua_isboolean(L, -1) || lua_isnil(L, -1)) {
		if (!lua_toboolean(L, -1))
			r = NULL;
	} else {
		r = *(struct row_v12 **)lua_topointer(L, -1);
	}
	lua_pop(L, 1);

	if (r != NULL) {
		r->data_crc32c = crc32c(0, r->data, r->len);
		r->header_crc32c = crc32c(0, (u8 *)r + sizeof(r->header_crc32c),
					  sizeof(r) - sizeof(r->header_crc32c));
	}

	return r;
}
#endif

- (void)
send_row:(struct row_v12 *)row
{
	/* FIXME: we should buffer writes */
	if (will_say(DEBUG)) {
		static struct palloc_pool *debug_pool = NULL;
		static struct tbuf buf;
		if (debug_pool == NULL) {
			debug_pool = palloc_create_pool((struct palloc_config){
					.name="feeder_debug_pool"});
			buf = TBUF(NULL, 0, debug_pool);
		}
		print_row(&buf, row, NULL);
		say_debug("send_row %*s", tbuf_len(&buf), (char *)buf.ptr);
		tbuf_reset(&buf);
	}
	writef(fd, (const char *)row, sizeof(*row) + row->len);
}

- (void)
recover_row:(struct row_v12 *)row
{
	if (keepalive_fiber_enabled == false && cfg.wal_feeder_keepalive_timeout > 0.0) {
		static double prev_time = 0;
		if (prev_time == 0) {
			prev_time = ev_time();
		} else {
			double cur_time = ev_time();
			if (cur_time - prev_time > cfg.wal_feeder_keepalive_timeout / 3.0) {
				struct row_v12* sysnop = control_row (0, nop|TAG_SYS, 0, NULL, feeder_pool);
				[self send_row:sysnop];
				prev_time = cur_time;
			}
		}
	}

	if ((row->scn != 0 && min_scn && row->scn < min_scn) ||
	    (row->lsn != 0 && min_lsn && row->lsn < min_lsn))
		return;

	if ((row = filter(row, NULL, 0)))
		[self send_row:row];
}

- (void)
wal_final_row
{
	[self recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, feeder_pool)];
}

- (void)
setup_filter:(struct feeder_filter*)_filter
{
	int i;

	switch (_filter->type) {
	case FILTER_TYPE_ID:
		filter = id_filter;
		break;
	case FILTER_TYPE_LUA:
#if CFG_lua_path
		luaO_pushtraceback(fiber->L);
		lua_getglobal(fiber->L, "__feederentrypoint");
		lua_getglobal(fiber->L, "replication_filter");
		lua_getfield(fiber->L, -1, _filter->name);
		lua_remove(fiber->L, -2);
		if (!lua_isfunction(fiber->L, -1)) {
			say_error("nonexistent lua filter: %s", _filter->name);
			_exit(EXIT_FAILURE);
		}
		if (_filter->arg) {
			lua_pushlstring(fiber->L, _filter->arg, _filter->arglen);
		} else {
			lua_pushnil(fiber->L);
		}
		filter = lua_filter;
#else
		say_error("no lua support");
		_exit(EXIT_FAILURE);
#endif
		break;
	case FILTER_TYPE_C:
		for(i = 0; i < registered.count; i++) {
			if (strncmp(registered.callbacks[i].name, _filter->name,
					       	REPLICATION_FILTER_NAME_LEN) == 0)
				break;
		}
		if (i == registered.count) {
			say_error("nonexistent C filter: %s", _filter->name);
			_exit(EXIT_FAILURE);
		}
		filter = registered.callbacks[i].filter;
		break;
	}

	/* setup filter, set shard_id */
	if (_filter->arg)
		filter(NULL, _filter->arg, _filter->arglen);

	if (_filter->type == FILTER_TYPE_ID)
		say_info("%s filter: type=ID", __func__);
	else if (_filter->type == FILTER_TYPE_C && filter == shard_filter) {
		say_info("%s shard:%i filter: type=%s name='%s' arg:'%.*s'", __func__,
			 shard_id, filter_type_names[_filter->type], _filter->name,
			 _filter->arglen, (char *)_filter->arg);
	}
	else
		say_info("%s filter: type=%s name='%s'", __func__,
			 filter_type_names[_filter->type], _filter->name);
}

- (void)
load_from:(i64)xid
{
	say_info ("%s initial_xid:%"PRIi64, __func__, xid);

	if (xid == 0)
	{
		//
		// full load from last valid snapshot
		//
		[reader load_full:nil];
		return;
	}

	//
	// special case: newborn peer without WALs
	//
	if (xdir_greatest_lsn (g_snap_dir) > 0)
	{
		while (xdir_greatest_lsn (g_wlog_dir) <= 0)
		{
			sleep (1);
			keepalive ();
		}
	}

	XLog* initial_wal = nil;
	if (shard_id != -1)
	{
		min_scn = xid;

		initial_wal = xdir_find_with_scn (g_wlog_dir, xid, shard_id);
		if (initial_wal == nil)
			raise_fmt ("unable to find initial WAL with scn:%"PRIi64" and shard:%i", xid, shard_id);
	}
	else
	{
		min_lsn = xid;

		initial_wal = xdir_find_with_lsn (g_wlog_dir, xid);
		if (initial_wal == nil)
			raise_fmt ("unable to find initial WAL with lsn:%li", xid);
	}

	[reader load_incr:initial_wal];
}

- (void)
follow
{
	[self wal_final_row];
	[reader recover_follow:cfg.wal_dir_rescan_delay];
}

- (void)
set_keepalive_fiber_enabled
{
	keepalive_fiber_enabled = true;
}

static i64
handshake(int sock, struct iproto *req, struct feeder_filter *filter)
{
	struct tbuf *rep = tbuf_alloc(fiber->pool);

	if (req->data_len < sizeof(struct replication_handshake_base)) {
		say_error("bad handshake len");
		_exit(EXIT_FAILURE);
	}

	filter->type = FILTER_TYPE_ID;
	filter->arglen = 0;
	filter->arg    = NULL;

	struct replication_handshake_base *hshake = (void *)&req->data;
	struct replication_handshake_v2 *hshake2 = (void *)&req->data;
	switch (hshake->ver) {
	case 1:
		if (req->data_len != sizeof(struct replication_handshake_v1)) {
			say_error("bad handshake len");
			_exit(EXIT_FAILURE);
		}
		if (strnlen(hshake->filter, sizeof(hshake->filter)) > 0) {
			filter->type = FILTER_TYPE_LUA;
			filter->name = hshake->filter;
		}
		break;
	case 2: {
		if (req->data_len != sizeof(*hshake2) + hshake2->filter_arglen) {
			say_error("bad handshake len");
			_exit(EXIT_FAILURE);
		}
		if (hshake2->filter_type >= FILTER_TYPE_MAX) {
			say_error("bad handshake filter type %d", hshake2->filter_type);
			_exit(EXIT_FAILURE);
		}
		if (strnlen(hshake2->filter, sizeof(hshake2->filter)) > 0) {
			filter->type = hshake2->filter_type;
			filter->name = hshake->filter;
			if (hshake2->filter_arglen > 0) {
				filter->arglen = hshake2->filter_arglen;
				filter->arg = hshake2->filter_arg;
			}
		}
		}
		break;
	default:
		say_error("bad replication version");
		_exit(EXIT_FAILURE);
	}
	tbuf_append(rep, &(struct iproto_retcode)
			 { .msg_code = req->msg_code,
			   .data_len = sizeof(g_version_11) +
				       field_sizeof(struct iproto_retcode, ret_code),
			   .sync = req->sync,
			   .ret_code = 0 },
		    sizeof(struct iproto_retcode));

	tbuf_append(rep, &g_version_12, sizeof(g_version_12));
	writef(sock, rep->ptr, tbuf_len(rep));

	return hshake->scn;
}

@end


static void
eof_monitor(void)
{
	say_info("client gone, exiting");
	_exit(0);
}

//
// FIXME: Удалять! Новые сервера пишут NOP в журнал, так как там очень
//        много функций на эти NOP возложены
//
static void
keepalive_send(va_list ap)
{
	Feeder *feeder = va_arg(ap, typeof(feeder));
	struct row_v12* sysnop = control_row (0, nop|TAG_SYS, 0, NULL, feeder_pool);

	for (;;) {
		if (cfg.wal_feeder_keepalive_timeout > 0.0) {
			[feeder send_row: sysnop]; /* this call skip filters: lua filter expect that
						      lua stack is non empty (it's filled in prepare_from_scn)
						      calling lua_filter from this fiber will result in crash */
			fiber_sleep(cfg.wal_feeder_keepalive_timeout / 3.0);
		} else {
			fiber_sleep(5.0);
		}
	}
}

static void
recover_feed_slave(int sock, struct iproto *req)
{
	struct sockaddr_in addr;
	socklen_t addrlen = sizeof(addr);
	const char *peer_name = "<unknown>";
	ev_io io = { .coro = 0 };
	struct feeder_filter filter;
	memset(&filter, 0, sizeof(filter));

	if (getpeername(sock, (struct sockaddr *)&addr, &addrlen) != -1)
		peer_name = sintoa(&addr);
	say_info("connect peer:%s", peer_name);
	title("feeder_handler/%s", peer_name);

#if CFG_lua_path
	luaO_require_or_panic("feeder", false, NULL);
	luaO_require_or_panic("feeder_init", false, NULL);
	luaO_require_or_panic("init", false, NULL);
#endif
	[Feeder register_filter:"shard" call:shard_filter];
	feeder = [[Feeder alloc] init_fd:sock];

	i64 xid = handshake(sock, req, &filter);
	[feeder setup_filter:&filter];
	[feeder load_from:xid];
	[feeder follow];

	ev_io_init(&io, (void *)eof_monitor, sock, EV_READ);
	ev_io_start(&io);

	fiber_create("feeder/keepalive_send", keepalive_send, feeder);

	ev_timer tm = { .coro = 0 };
	ev_timer_init(&tm, (void*)keepalive, 1, 1);
	if (!cfg.wal_feeder_debug_no_fork)
		ev_timer_start(&tm);

	[feeder set_keepalive_fiber_enabled];
	ev_run(0);
}

/**
 * @brief Получить полный запрос от клиента через заданный дескриптор
 */
static struct iproto*
recv_req (int fd)
{
	struct tbuf* input = tbuf_alloc (fiber->pool);
	for (;;)
	{
		//
		// Сразу резервируем блок памяти в 4Кб
		//
		tbuf_ensure (input, 4096);

		//
		// Ожидаем прихода данных от клиента
		//
		ssize_t r = tbuf_recv (input, fd);

		//
		// Если просьба повторить приём данных
		//
		if ((r < 0) && errno == EINTR)
			continue;

		//
		// Если ошибка, то закрываем процесс взаимодействия с клиентом
		//
		if (r <= 0)
		{
			say_syserror ("closing connection, recv");
			_exit (EXIT_SUCCESS);
		}

		//
		// Если в буфере ещё нет даже размера запроса, то продолжаем
		// приём данных
		//
		if (tbuf_len (input) < sizeof (i64))
			continue;

		//
		// Если получен корректный запрос, то его и возвращаем. Иначе
		// продолжаем получение запроса от клиента
		//
		struct iproto* req = iproto_parse (input);
		if (req)
			return req;
	}
}

/**
 * @brief Обработчик запросов
 *
 * Запускается в отдельном пустом процессе.
 */
static int
feeder_worker (int _parent_fd, int _fd, void* _data, int _len)
{
	//
	// Корректность переданных данных не проверяем, так как это гарантируется
	// внешним кодом
	//

	//
	// Закрываем свою сторону пары сокетов для взаимодействия с вызвавшим
	// нас процессом
	//
	close (_parent_fd);

	//
	// Запускаем взаимодействие с клиентом либо передавая ему полный запрос
	// который за нас приняла подсистема iproto, либо полученный от клиента
	// напрямую через сокет
	//
	recover_feed_slave (_fd, (_len > 1) ? _data : recv_req (_fd));

	return 0;
}

/**
 * @brief Запуск процесса-обработчика на основе пустого процесса-шаблона для
 *        обработки запросов от клиента
 *
 * Обрабатывать запросы к фидеру по одному соединению мы не можем, так как
 * запросы к feeder'у являются запросами с глобальным состоянием, которое
 * влияет на состав всех данных, передаваемых по одному соединению. Поэтому
 * на каждый запрос мы запускаем отдельный процесс. Поскольку никаких данных
 * кроме глобальных каталогов и дескриптора для взаимодействия с клиентом
 * этим процессам не нужно, то запускаем эти процессы на основе пустого
 * процесса-шаблона, запущенного в начале программы с минимумом данных.
 *
 * Для передачи нужна отдельная нить, т.к. spawn_child использует глобальные
 * блокировки wlock/wunlock и может заблокировать всю программу.
 */
static void
feeder_spawn_worker (va_list _ap)
{
	int               fd  = va_arg (_ap, int);
	struct netmsg_io* io  = va_arg (_ap, void*);
	void*             req = va_arg (_ap, void*);
	int               len = va_arg (_ap, int);

	//
	// Нам должна либо быть передана ссылка на @a io на соединение с
	// клиентом, либо валидный дескриптор соединения с клиентом
	//
	assert (io || (fd > 0));
	//
	// Мы обязательно должны получить хоть какие-то данные для передачи
	// через spawn_child
	//
	// FIXME: надо проверить, что это точно так
	//

	//
	// Дополнительно настраиваем сокет
	//
	struct timeval tm = { .tv_sec = cfg.wal_feeder_write_timeout, .tv_usec = 0 };
	setsockopt (fd, SOL_SOCKET, SO_RCVTIMEO, &tm, sizeof (tm));
	setsockopt (fd, SOL_SOCKET, SO_SNDTIMEO, &tm, sizeof (tm));

	int opt = 0;
	if (ioctl (fd, FIONBIO, &opt) < 0)
		say_syserror ("ioctl");

	//
	// Передаём сокет для обработки процессу, созданному на основе пустого
	// процесса-шаблона. То есть здесь данный процесс сам не форкается а
	// просто запрашивает об этом процесс-шаблон
	//
	// Здесь мы можем подвиснуть на блокировке в ожидании запуска процесса-
	// обработчика, однако закрытия дескриптора, переданного нам через @a io,
	// в результате его релиза до передачи его процессу-обработчику можно не
	// бояться, так как мы захватили ранее свою ссылку на него
	//
	struct child child = spawn_child ("feeder/worker", feeder_worker, (io ? io->fd : fd), req, len);

	//
	// Релизим ранее захваченную в запустившей нас функции iproto_feeder_cb
	// свою ссылку на @a io, здесь же будет закрыта и наша копия дескриптора,
	// который мы передали процессу-обработчику, если это была последняя
	// ссылка
	//
	if (io)
		[io release];
	//
	// Если дескриптор был передан без @a _io, то явно закрываем свою копию
	// дескриптора
	//
	else
		close (fd);

	//
	// Если процесс-обработчик успешно запущен, то свою сторону переданной нам
	// для взаимодействия с ним пары сокетов можно закрывать
	//
	if (child.pid > 0)
	{
		say_info ("WAL feeder client started successfully");
		close (child.fd);
	}
}

static void
feeder_accept (int _fd, void* _data __attribute__((unused)))
{
	if (cfg.wal_feeder_debug_no_fork)
	{
		recover_feed_slave (_fd, recv_req (_fd));
		close (_fd);
		return;
	}

	fiber_create ("feeder_spawn_worker", feeder_spawn_worker, _fd, NULL, "\0", 1);
}

static void
iproto_feeder_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	struct netmsg_io* io = container_of (_wbuf, struct netmsg_io, wbuf);
	assert (io->fd >= 0);

	//
	// Захватываем io, так как нам нужно гарантировать, что он не будет
	// удалён вызвавшей нас подсистемой когда мы вернём управление
	//
	[io retain];

	//
	// Запускаем нить для передачи сокета другому процессу
	//
	fiber_create ("feeder_spawn_worker", feeder_spawn_worker, -1, io, _req, sizeof (struct iproto) + _req->data_len);
}

void
feeder_services (struct iproto_service* _s)
{
	//
	// Если feeder заблокирован, то ничего не делаем
	//
	if (cfg.wal_writer_inbox_size == 0)
		return;

	//
	// Соединение с feeder'ом через IProto-запрос
	//
	service_register_iproto (_s, MSG_REPLICA, iproto_feeder_cb, IPROTO_LOCAL);
}

static void
init (void)
{
	struct sockaddr_in server_addr;

	if ((cfg.wal_feeder_bind_addr == NULL) || (cfg.wal_writer_inbox_size == 0))
	{
		say_info ("WAL feeder is disabled");
		return;
	}

	if ((cfg.wal_dir == NULL) || (cfg.snap_dir == NULL))
		panic ("can't start feeder without snap_dir or wal_dir");

	if (atosin (cfg.wal_feeder_bind_addr, &server_addr) == -1)
		panic ("bad wal_feeder_bind_addr: '%s'", cfg.wal_feeder_bind_addr);

	//
	// Приём соединений с feeder'ом на заданном порту
	//
	fiber_create ("feeder/acceptor", tcp_server, cfg.wal_feeder_bind_addr, feeder_accept, NULL, NULL);
}

static int
feeder_fixup_addr(struct octopus_cfg *cfg)
{
	extern void out_warning (int _v, char* _fmt, ...);

	if (net_fixup_addr (&cfg->wal_feeder_bind_addr, cfg->wal_feeder_bind_port) < 0)
		out_warning(0, "Option 'wal_feeder_bind_addr' is overridden by 'wal_feeder_bind_port'");

	return 0;
}

static struct tnt_module mod_feeder =
{
	.name = "feeder",
	.version = feeder_version_string,
	.check_config = feeder_fixup_addr,
	.init = init
};

register_module (mod_feeder)
register_source ()
