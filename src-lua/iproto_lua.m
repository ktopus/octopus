/**
 * @file
 * @brief Интеграция функций управления iproto-соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <salloc.h>
#include <say.h>
#include <fiber.h>
#include <net.h>
#include <octopus.h>

#include "fiber_lua.h"
#include "iproto_lua.h"

/**
 * @brief slab-кэш для распределения mbox'ов
 */
static struct slab_cache g_luaO_iproto_mbox_cache;

//
// Отладка многопоточной работы с боксом сообщений
//
#define MBOX_POOL_CHECK 1
#define MBOX_POOL_CHECK_INFO 0
#if MBOX_POOL_CHECK
#define luaO_checkpool(_mbox)                                                                      \
	{                                                                                              \
		const struct luaO_iproto_mbox* _0_mbox = (_mbox);                                          \
		if (_0_mbox->mbox->pool != fiber->pool)                                                    \
			panic ("%s: mbox %p, mbox->mbox %p, mbox->mbox->pool %p, fiber %p, fiber->pool %p",    \
				   __func__, _0_mbox, _0_mbox->mbox, _0_mbox->mbox->pool, fiber, fiber->pool);     \
		else if (MBOX_POOL_CHECK_INFO)                                                             \
			say_info ("%s: mbox %p, mbox->mbox %p, mbox->mbox->pool %p, fiber %p, fiber->pool %p", \
					  __func__, _0_mbox, _0_mbox->mbox, _0_mbox->mbox->pool, fiber, fiber->pool);  \
	}
#else
#define luaO_checkpool(_mbox) ((void)0)
#endif

void
luaO_iproto_mbox_init (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox);
	assert (!_mbox->mbox);

	_mbox->mbox = slab_cache_alloc (&g_luaO_iproto_mbox_cache);
	iproto_mbox_init (_mbox->mbox, fiber->pool);
	luaO_checkpool (_mbox);
}

/**
 * @brief LUA iproto_mbox.wait вторая часть
 */
static int
luaO_iproto_mbox_wait0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (_L);
	assert (lua_gettop (_L) == 3);

	//
	// Параметры функции
	//
	const struct luaO_iproto_mbox* b = lua_topointer (_L, 1);
	lua_Integer                    c = lua_tointeger (_L, 2);
	lua_Number                     t = lua_tonumber  (_L, 3);

	//
	// Ждём прихода сообщений
	//
	int r = iproto_mbox_wait (b->mbox, c, t);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushnumber (_L, r);
	return 1;
}

/**
 * @brief LUA iproto_mbox.wait первая часть
 */
static int
luaO_iproto_mbox_wait (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	luaO_checkctx (_L, "mbox.wait");

	//
	// Первый параметр обязателей
	//
	if (lua_gettop (_L) < 1)
	{
		lua_pushliteral (_L, "mbox.wait: expect at least pointer");
		lua_error (_L);
	}

	//
	// Первым аргументом _self должен быть указатель на дескриптор коллектора
	//
	const struct luaO_iproto_mbox* b = lua_topointer (_L, 1);
	if (!b)
	{
		lua_pushliteral (_L, "mbox.wait: first arg must be a pointer");
		lua_error (_L);
	}

	luaO_checkpool (b);

	//
	// Второй параметр _sount опционален
	//
	if ((lua_gettop (_L) < 2) || lua_isnil (_L, 2))
	{
		lua_pushinteger (_L, b->mbox->sent);
		if (lua_gettop (_L) > 2)
			lua_replace (_L, 2);
	}

	//
	// Третий параметр _timeout опционален
	//
	if ((lua_gettop (_L) < 3) || lua_isnil (_L, 3))
	{
		lua_pushnumber (_L, 0.0);
		if (lua_gettop (_L) > 3)
			lua_replace (_L, 3);
	}

	//
	// Если здесь количество агрументов не равно трём, то это ошибка
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "mbox.wait: expect one or no more than three args");
		lua_error (_L);
	}

	//
	// Проверяем и корректируем значение счётчика ожидаемых сообщений
	//
	lua_Integer count = lua_tointeger (_L, 2);
	if ((count <= 0) || (b->mbox->sent < count))
		count = b->mbox->sent;

	//
	// Если в итоге ожидаемое количество сообщений 0, то возвращаем его
	// как результат, ждать нечего
	//
	if (count == 0)
	{
		lua_pushinteger (_L, count);
		return 1;
	}

	//
	// Если счётчик поменялся относительно заданного значения, то меняем
	// соответствующий параметр на стеке
	//
	if (count != lua_tointeger (_L, 2))
	{
		lua_pushinteger (_L, count);
		lua_replace (_L, 2);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_iproto_mbox_wait0;
	return lua_yield (_L, lua_gettop (_L));
}

int
luaO_iproto_mbox_sent (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	luaO_checkpool (_mbox);

	return _mbox->mbox->sent;
}

int
luaO_iproto_mbox_count (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	luaO_checkpool (_mbox);

	return mbox_count (_mbox->mbox);
}

struct iproto*
luaO_iproto_mbox_peek (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	assert (_mbox->mbox->pool == fiber->pool);
	luaO_checkpool (_mbox);

	return iproto_mbox_peek (_mbox->mbox);
}

struct iproto*
luaO_iproto_mbox_get (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	assert (_mbox->mbox->pool == fiber->pool);
	luaO_checkpool (_mbox);

	return iproto_mbox_get (_mbox->mbox);
}

void
luaO_iproto_mbox_reset (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	assert (_mbox->mbox->pool == fiber->pool);
	luaO_checkpool (_mbox);

	iproto_mbox_reset (_mbox->mbox);
}

void
luaO_iproto_mbox_release (struct luaO_iproto_mbox* _mbox)
{
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);

	//
	// Данная функция может вызываться из сборщика мусора, который
	// может быть запущен другой нитью (в том числе и sched), поэтому
	// отличие пула коллектора от пула нити не проверяем
	//
	// Внутри iproto_mbox_reset есть другие проверки, которые
	// обеспечивают достаточную защиту от попыток удаление коллектора,
	// на котором выполняется ожидание
	//

	iproto_mbox_reset (_mbox->mbox);
	slab_cache_free (&g_luaO_iproto_mbox_cache, _mbox->mbox);
	_mbox->mbox = NULL;
}

/**
 * @brief Преобразовать число (изначально u32 iproto.sync) в строку чтобы
 *        использовать в table его как ключ в хэш-таблице а не индекс в
 *        массиве
 *
 * Пользуемся тем, что изначально iproto.sync является 32-х битным беззнаковым
 * целым. Это позволяет экономить память и чуть ускорить работу программы.
 */
static int
luaO_iproto_key (lua_State* _L)
{
	assert (_L);

	//
	// На входе должно быть число
	//
	if ((lua_gettop (_L) != 1) || !lua_isnumber (_L, 1))
	{
		lua_pushliteral (_L, "iproto.key: expect a number");
		lua_error (_L);
	}

	//
	// Возвращаем ключ как строку
	//
	u32 v = (u32)lua_tointeger (_L, 1);
	lua_pushlstring (_L, (void*)&v, sizeof (v));
	return 1;
}

/**
 * @brief Обратное преобразование строки в ключ
 */
static int
luaO_iproto_sync (lua_State* _L)
{
	assert (_L);

	//
	// На входе должна быть строка
	//
	if ((lua_gettop (_L) != 1) || !lua_isstring (_L, 1))
	{
		lua_pushliteral (_L, "iproto.sync: expect a key");
		lua_error (_L);
	}

	size_t      len;
	const char* key = lua_tolstring (_L, 1, &len);
	if (len != sizeof (u32))
	{
		lua_pushfstring (_L, "iproto.sync: expect a key with size = %i", sizeof (u32));
		lua_error (_L);
	}

	//
	// Возвращаем строку как число
	//
	lua_pushinteger (_L, *(u32*)key);
	return 1;
}

void
luaO_iproto_egress_init (struct luaO_iproto_egress* _e _unused_)
{
	assert (_e);
	assert (_e->peer == NULL);
}

void
luaO_iproto_egress_connect (struct luaO_iproto_egress* _e, const char* _addr)
{
	assert (_e);

	//
	// Специальные имена для подключения к локальным сервисам обслуживания
	// шардированных iproto-запросов через сетевую подсистему
	//
#if CFG_primary_addr
	if (_addr && (strcasecmp (_addr, "__primary.local") == 0))
		_addr = cfg.primary_addr;
#if CFG_secondary_addr
	else
#endif
#endif
#if CFG_secondary_addr
	if (_addr && (strcasecmp (_addr, "__secondary.local") == 0))
		_addr = cfg.secondary_addr;
#endif

	//
	// Проверяем валидность адреса
	//
	if (!_addr)
		raise_fmt ("%s: invalid address", __func__);

	//
	// Преобразуем адрес из текстового вида во внутренний
	//
	struct sockaddr_in daddr;
	if (atosaddr (_addr, (struct sockaddr*)&daddr) < 0)
		raise_fmt ("%s: can't parse address %s", __func__, _addr);

	//
	// Закрываем предыдущее соединение
	//
	luaO_iproto_egress_close (_e);

	//
	// Собственно запускаем установку соединения
	//
	// Здесь может запускаться новая нить, но она не содержит LUA контекста
	// и сразу же возвращает управление обратно. Уведомление ранее созданной
	// нити о новых соединениях выполняется через асинхронную передачу
	// сообщений. Поэтому здесь можно не мудрить с двуфазностью
	//
	_e->peer = net_egress_iproto_connect (&daddr);
}

const char*
luaO_iproto_egress_peername (struct luaO_iproto_egress* _e)
{
	assert (_e);

	return (_e->peer && (net_io_getfd (_e->peer) >= 0)) ?
				net_fd_name (net_io_getfd (_e->peer)) : "not connected";
}

uint32_t
luaO_iproto_egress_send_mbox (struct luaO_iproto_egress* _e, struct luaO_iproto_mbox* _mbox,
							  u16 _msg, u16 _sid, void* _data, int _len)
{
	assert (_e);
	assert (_mbox && _mbox->mbox && _mbox->mbox->pool);
	luaO_checkpool (_mbox);

	struct iproto msg = {.msg_code = _msg, .shard_id_full = _sid, .data_len = 0};
	struct iovec data = {_data, _len};

	return net_egress_iproto_send_mbox (_e->peer, _mbox->mbox, &msg, &data, 1);
}

/**
 * @brief LUA iproto.egress.send вторая часть
 */
static int
luaO_iproto_egress_send0 (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (_L);
	assert (lua_gettop (_L) == 5);

	//
	// Параметры функции
	//
	const struct luaO_iproto_egress* e    = lua_topointer (_L, 1);
	lua_Integer                      msg  = lua_tointeger (_L, 2);
	lua_Integer                      sid  = lua_tointeger (_L, 3);
	void* const*                     data = lua_topointer (_L, 4);
	lua_Integer                      size = lua_tointeger (_L, 5);

	//
	// Отправляем сообщение с ожиданием ответа
	//
	struct iproto  head = {.msg_code = (u16)msg, .shard_id_full = (u16)sid, .data_len = 0};
	struct iovec   body = {*data, (size_t)size};
	struct iproto* v    = net_egress_iproto_send (e->peer, &head, &body, 1);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	// Используем lightuserdata, поскольку LUA не должен управлять этой
	// памятью
	//
	lua_settop (_L, 0);
	lua_pushlightuserdata (_L, v);
	return 1;
}

/**
 * @brief LUA iproto.egress.send первая часть
 */
static int
luaO_iproto_egress_send (lua_State* _L)
{
	assert (!fiber_is_sched ());
	assert (_L);

	//
	// Проверяем контекст вызова
	//
	luaO_checkctx (_L, "egress.send");

	//
	// Первые два параметра обязательны
	//
	if (lua_gettop (_L) < 2)
	{
		lua_pushliteral (_L, "egress.send: expect at least egress pointer and message");
		lua_error (_L);
	}

	//
	// Третий параметр опционален
	//
	if ((lua_gettop (_L) < 3) || lua_isnil (_L, 3))
	{
		lua_pushinteger (_L, 0);
		if (lua_gettop (_L) > 3)
			lua_replace (_L, 3);
	}

	//
	// Четвёртый параметр опционален, но может быть и nil
	//
	if (lua_gettop (_L) < 4)
		lua_pushnil (_L);

	//
	// Пятый параметр опционален
	//
	if ((lua_gettop (_L) < 5) || lua_isnil (_L, 5))
	{
		lua_pushinteger (_L, 0);
		if (lua_gettop (_L) > 5)
			lua_replace (_L, 5);
	}

	//
	// Если здесь количество агрументов не равно пяти, то это ошибка
	//
	if (lua_gettop (_L) != 5)
	{
		lua_pushliteral (_L, "egress.send: expect two or no more than five args");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель
	//
	const struct luaO_iproto_egress* s = lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "egress.send: first arg must be a pointer");
		lua_error (_L);
	}
	//
	// Проверяем валидность соединения
	//
	if (!s->peer)
	{
		lua_pushliteral (_L, "egress.send: connection is invalid");
		lua_error (_L);
	}

	//
	// Вторым аргументом должно быть число
	//
	if (!lua_isnumber (_L, 2))
	{
		lua_pushliteral (_L, "egress.send: second arg must be a message code");
		lua_error (_L);
	}
	//
	// Код должен лежать в диапазоне [1, UINT16_MAX]
	//
	int msg_code = lua_tonumber (_L, 2);
	if ((msg_code < 1) || (msg_code > UINT16_MAX))
	{
		lua_pushfstring (_L, "egress.send: msg_code must be between 1 and %d", UINT16_MAX);
		lua_error (_L);
	}

	//
	// Третьим аргументом должно быть число
	//
	if (!lua_isnumber (_L, 3))
	{
		lua_pushliteral (_L, "egress.send: third arg must be a shard id");
		lua_error (_L);
	}

	//
	// Четвёртым аргументом должен быть указатель на область памяти
 	//
	void* const* data = lua_topointer (_L, 4);
	if (!data || !*data)
	{
		lua_pushliteral (_L, "egress.send: four arg must be a pointer to data");
		lua_error (_L);
	}

	//
	// Пятым аргументом должно быть число
	//
	if (!lua_isnumber (_L, 5))
	{
		lua_pushliteral (_L, "egress.send: five arg must be a data size");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaO_iproto_egress_send0;
	return lua_yield (_L, lua_gettop (_L));
}

void
luaO_iproto_egress_close (struct luaO_iproto_egress* _e)
{
	assert (_e);

	[_e->peer close];
}

void
luaO_iproto_egress_release (struct luaO_iproto_egress* _e)
{
	assert (_e);

	if (_e->peer)
		[_e->peer release];
	_e->peer = NULL;
}

/**
 * @brief Восстановление стека виртуальной LUA-машины в заданное значение
 */
static void
restore_top (int* _top)
{
	lua_settop (luaO_getL (), *_top);
}

/**
 * @brief Кэш функции враппера для вызова пользовательской функции
 */
static int g_iproto_service_callback_i = -1;

/**
 * @brief Вызов LUA функций, зарегистрированных с использованием флага
 *        NONBLOCK
 */
static void
luaO_iproto_service_nonblock_cb (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data)
{
	//
	// В _data приходит ссылка на LUA функцию, зарегистрированную с
	// помощью luaL_ref (_L, LUA_REGISTRYINDEX)
	//
	int callback = (int)(uintptr_t)_data;

	//
	// Проверяем возможность вызова пользовательской функции
	//
	if (callback < 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "registered callback is not callable");

	//
	// Контекст для вызова LUA-функции
	//
	// Может вызываться и из других потоков LUA (например потока reloadfile
	// при деструкции функции)
	//
	lua_State* L = luaO_getL ();

	//
	// Если данную функцию вызвали как деструктор, то удаляем ссылку
	// на пользовательскую функцию
	//
	if (!_wbuf || !_msg)
	{
		luaL_unref (L, LUA_REGISTRYINDEX, callback);
		return;
	}

	//
	// Текущий размер стека с автовосстановлением
	//
	int __attribute__((cleanup(restore_top))) top_to_restore = lua_gettop (L);

	//
	// Кэшируем функцию-враппер для быстрого вызова
	//
	if (g_iproto_service_callback_i < 0)
	{
		lua_getglobal (L, "iproto");
		lua_getfield (L, -1, "__service_callback__");
		lua_remove (L, -2);

		g_iproto_service_callback_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Помещаем на стек функцию обработки ошибок
	//
	luaO_pushtraceback (L);
	//
	// Помещаем на стек функцию-враппер
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, g_iproto_service_callback_i);
	//
	// Помещаем на стек пользовательскую функцию
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, callback);
	//
	// Помещаем на стек указатель на буфер вывода
	//
	lua_pushlightuserdata (L, _wbuf);
	//
	// ... и указатель на запрос
	//
	lua_pushlightuserdata (L, (void*)_msg);

	//
	// Вызываем функцию враппер с тремя аргументами и функцией обработки
	// ошибок
	//
	if (lua_pcall (L, 3, 0, -5) != 0)
		@throw luaO_exc (L);
}

/**
 * @brief Вызов LUA функций, зарегистрированных без использования флага
 *        NONBLOCK
 */
static void
luaO_iproto_service_block_cb (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data)
{
	//
	// В _data приходит ссылка на LUA функцию, зарегистрированную с
	// помощью luaL_ref (_L, LUA_REGISTRYINDEX)
	//
	int callback = (int)(uintptr_t)_data;

	//
	// Проверяем возможность вызова пользовательской функции
	//
	if (callback < 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "registered callback is not callable");

	//
	// Контекст для вызова LUA-функции
	//
	// Может вызываться и из других потоков LUA (например потока reloadfile
	// при деструкции функции)
	//
	lua_State* L = luaO_getL ();

	//
	// Если данную функцию вызвали как деструктор, то удаляем ссылку
	// на пользовательскую функцию
	//
	if (!_wbuf || !_msg)
	{
		luaL_unref (L, LUA_REGISTRYINDEX, callback);
		return;
	}

	//
	// Текущий размер стека с автовосстановлением
	//
	int __attribute__((cleanup(restore_top))) top_to_restore = lua_gettop (L);

	//
	// Кэшируем функцию-враппер для быстрого вызова
	//
	if (g_iproto_service_callback_i < 0)
	{
		lua_getglobal (L, "iproto");
		lua_getfield (L, -1, "__service_callback__");
		lua_remove (L, -2);

		g_iproto_service_callback_i = luaL_ref (L, LUA_REGISTRYINDEX);
	}

	//
	// Помещаем на стек функцию-враппер
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, g_iproto_service_callback_i);
	//
	// Помещаем на стек пользовательскую функцию
	//
	lua_rawgeti (L, LUA_REGISTRYINDEX, callback);
	//
	// Помещаем на стек указатель на буфер вывода
	//
	lua_pushlightuserdata (L, _wbuf);
	//
	// ... и указатель на запрос
	//
	lua_pushlightuserdata (L, (void*)_msg);

	//
	// Вызываем функцию враппер с тремя аргументами в отдельном
	// LUA потоке. При ошибке данная функция сама выбросит
	// исключение
	//
	luaO_tcall (L, 3);
}

void
luaO_iproto_service_init (struct luaO_iproto_service* _s _unused_)
{
	assert (_s);
	assert (_s->service == NULL);
}

void
luaO_iproto_service_bind (struct luaO_iproto_service* _s, const char* _addr, int _wlimit)
{
	assert (_s);

	luaO_iproto_service_release (_s);
	_s->service = [[net_service_iproto alloc] init_with_addr:_addr workers:_wlimit];
	luaO_iproto_service_clear (_s);
}

void
luaO_iproto_service_clear (struct luaO_iproto_service* _s)
{
	assert (_s);
	assert (_s->service);

	//
	// Очищаем список обработчиков
	//
	net_service_iproto_clear (_s->service);

	//
	// По умолчанию всегда доступна команда эха
	//
	net_service_iproto_register (_s->service, MSG_PING, net_service_iproto_ping,
								 NET_SERVICE_IPROTO_NONBLOCK);
}

/**
 * @brief Регистрация обработчика
 */
static int
luaO_iproto_service_register (lua_State* _L)
{
	assert (_L);

	//
	// Если аргументов недостаточно, то сообщаем об ошибке
	//
	if (lua_gettop (_L) < 3)
	{
		lua_pushliteral (_L, "iproto_service_register: at least three args are expected");
		lua_error (_L);
	}

	//
	// Первым аргументом должен быть указатель на дескриптор
	//
	struct luaO_iproto_service* s = (void*)lua_topointer (_L, 1);
	if (!s)
	{
		lua_pushliteral (_L, "iproto_service_register: first arg must be a pointer");
		lua_error (_L);
	}
	//
	// Регистрация возможна только для запущенного сервиса
	//
	if (!s->service)
	{
		lua_pushliteral (_L, "iproto_service_register: service must be runned");
		lua_error (_L);
	}

	//
	// Вторым аргументом должен быть код сообщения
	//
	if (!lua_isnumber (_L, 2))
	{
		lua_pushliteral (_L, "iproto_service_register: second arg must be a number");
		lua_error (_L);
	}
	//
	// Код должен быть либо -1 либо лежать в диапазоне [1, UINT16_MAX]
	//
	int msg_code = lua_tonumber (_L, 2);
	if ((msg_code != -1) && ((msg_code < 1) || (msg_code > UINT16_MAX)))
	{
		lua_pushfstring (_L, "iproto_service_register: msg_code must be a -1 or between 1 and %d", UINT16_MAX);
		lua_error (_L);
	}

	//
	// Третьим аргументом должна быть функция
	//
	if (!lua_isfunction (_L, 3))
	{
		lua_pushliteral (_L, "iproto_service_register: third arg must be function");
		lua_error (_L);
	}

	//
	// Четвёртым аргументом должно быть число, представляющее собой флаги или
	// его может не быть
	//
	int flags = 0;
	if (!lua_isnoneornil (_L, 4))
	{
		if (!lua_isnumber (_L, 4))
		{
			lua_pushliteral (_L, "iproto_service_register: four arg must be a number");
			lua_error (_L);
		}

		//
		// Обязательно снимаем флаги со стека! На вершине стека должна
		// остаться функция
		//
		flags = lua_tointeger (_L, 4);
		lua_pop (_L, 1);
	}
	//
	// Проверяем корректность флагов
	//
	if ((flags&NET_SERVICE_IPROTO_NONBLOCK) != flags)
	{
		lua_pushfstring (_L, "iproto_service_register: wrong flags %i", flags);
		lua_error (_L);
	}

	//
	// Снимаем функцию с вершины стека и запоминаем ссылку на неё в
	// глобальной таблице, так как нам нужно будет её вызывать позже
	//
	int callback = luaL_ref (_L, LUA_REGISTRYINDEX);

	//
	// Регистрируем враппер для вызываемой функции в записимости от
	// флагов
	//
	if (flags&NET_SERVICE_IPROTO_NONBLOCK)
		net_service_iproto_register_full (s->service, msg_code, NULL, luaO_iproto_service_nonblock_cb,
										  (void*)(uintptr_t)callback, flags);
	else
		net_service_iproto_register_full (s->service, msg_code, NULL, luaO_iproto_service_block_cb,
										  (void*)(uintptr_t)callback, flags);

	//
	// Убираем все оставшиеся аргументы со стека
	//
	lua_settop (_L, 0);
	return 0;
}

void
luaO_iproto_service_stop (struct luaO_iproto_service* _s)
{
	assert (_s);

	if (_s->service)
		net_service_stop (_s->service);
}

void
luaO_iproto_service_release (struct luaO_iproto_service* _s)
{
	assert (_s);

	if (_s->service)
		[_s->service release];
	_s->service = NULL;
}

/**
 * @brief Инициализация функций библиотеки iproto
 */
static void
luaO_module_iproto_init ()
{
	//
	// Регистрируем аллокатор для боксов
	//
	slab_cache_init (&g_luaO_iproto_mbox_cache, sizeof (struct iproto_mbox),
					 SLAB_GROW, "luaO_iproto_mbox_cache");

	//
	// Функции LUA-модуля iproto.lib
	//
	static const struct luaL_Reg lib [] =
		{
			{"iproto_mbox_wait"       , luaO_iproto_mbox_wait       },
			{"iproto_key"             , luaO_iproto_key             },
			{"iproto_sync"            , luaO_iproto_sync            },
			{"iproto_egress_send"     , luaO_iproto_egress_send     },
			{"iproto_service_register", luaO_iproto_service_register},
			{NULL, NULL}
		};

	luaL_register (luaO_getrootL (), "iproto.lib", lib);
	lua_pop (luaO_getrootL (), 1);
}

/**
 * @brief Инициализация модуля iproto
 */
static const char* g_module_iproto_depend_on[] = {"net", "lua/root", NULL};
static struct tnt_module g_module_iproto =
{
	.name      = "lua/iproto",
	.depend_on = g_module_iproto_depend_on,
	.init      = luaO_module_iproto_init
};

register_module (g_module_iproto)
register_source ()
