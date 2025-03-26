/**
 * @file
 * @brief Интеграция функций управления сетевыми соединениями в LUA
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>
#include <net_io.h>

#include <fiber.h>

#include "octopus_lua.h"
#include "socket_lua.h"

/**
 * @brief Переменная для реализации TCP-сервера на LUA
 */
struct __tcp_server
{
	/**
	 * @brief Нить обработки запросов на входящие соединения
	 */
	Fiber* acceptor;

	/**
	 * @brief Указатель на пользовательскую LUA-функцию обработки входящих
	 *        соединений
	 */
	int user_callback;
};

/**
 * @brief Функция проброса входящего соединения в пользовательскую
 *        LUA-функцию через функцию-враппер
 */
static void
socket_lua_tcp_server_accept (int _fd, void* _data, struct tcp_server_state* _state _unused_)
{
	assert (fiber->L);
	assert (_fd >= 0);
	assert (_data);

	say_info ("%s", __func__);

	//
	// Дескриптор TCP-сервера
	//
	struct __tcp_server* s = _data;

	//
	// Проверяем возможность вызова пользовательской функции
	//
	if (s->user_callback <= 0)
	{
		say_error ("%s: user callback is not callable", __func__);
		return;
	}

	//
	// Кэшируем функцию-враппер для быстрого вызова
	//
	static int g_callback_i = 0;
	if (g_callback_i == 0)
	{
		lua_getglobal (fiber->L, "socket");
		lua_getfield (fiber->L, -1, "__callback__");
		lua_remove (fiber->L, -2);

		g_callback_i = luaL_ref (fiber->L, LUA_REGISTRYINDEX);
	}

	//
	// Помещаем на стек функцию обработки ошибок
	//
	luaO_pushtraceback (fiber->L);

	//
	// Помещаем на стек функцию-враппер
	//
	lua_rawgeti (fiber->L, LUA_REGISTRYINDEX, g_callback_i);

	//
	// Помещаем на стек пользовательскую функцию
	//
	lua_rawgeti (fiber->L, LUA_REGISTRYINDEX, s->user_callback);

	//
	// Помещаем на стек дескриптор соединения с клиентом
	//
	lua_pushinteger (fiber->L, _fd);

	//
	// Вызываем пользовательскую функцию
	//
	if (lua_pcall (fiber->L, 2, 0, -4) != 0)
	{
		//
		// Выводим ошибку в лог, так как её просто больше некуда девать
		//
		say_error ("lua_pcall: %s", lua_tostring (fiber->L, -1));
		//
		// И убираем её со стека
		//
		lua_pop (fiber->L, 1);
	}

	//
	// Убираем со стека функцию обработки ошибок
	//
	lua_pop (fiber->L, 1);
	say_info ("%s done", __func__);
}

/**
 * @brief Запуск TCP-сервера
 *
 * На стеке LUA-машины должны быть расположены указатель на структуру
 * socket_lua_tcp_server, адрес в виде строки и пользовательская callback
 * функция обработки входящего соединения.
 */
static int
socket_lua_tcp_server_run (lua_State* _L)
{
	assert (_L);
	say_info ("%s", __func__);

	//
	// Если аргументов недостаточно, то сообщаем об ошибке
	//
	if (lua_gettop (_L) != 3)
	{
		lua_pushliteral (_L, "tcp_server_run: three args are expected");
		lua_error (_L);
	}

	//
	// Дескриптор TCP-сервера
	//
	if (!lua_topointer (_L, 1))
	{
		lua_pushliteral (_L, "tcp_server_run: first arg must be a pointer");
		lua_error (_L);
	}
	struct __tcp_server* s = (void*)lua_topointer (_L, 1);

	//
	// Повторно запустить сервер нельзя, его нужно сначала остановить
	//
	if (s->acceptor)
	{
		lua_pushliteral (_L, "tcp_server_run: server is run allready, stop it first");
		lua_error (_L);
	}

	//
	// Адрес для приема входящих соединений в виде строки
	//
	if (!lua_isstring (_L, 2))
	{
		lua_pushliteral (_L, "tcp_server_run: second arg must be a string");
		lua_error (_L);
	}
	const char* addr = luaL_checklstring (_L, 2, NULL);

	//
	// Пользовательская функция для обработки принимаемых соединений
	//
	if (!lua_isfunction (_L, 3))
	{
		lua_pushliteral (_L, "tcp_server_run: third arg must be a function");
		lua_error (_L);
	}
	//
	// Запоминаем ссылку на неё в глобальной таблице, так как нам нужно
	// будет её вызывать позже
	//
	s->user_callback = luaL_ref (_L, LUA_REGISTRYINDEX);

	//
	// Запускаем нить приёма входящих TCP-соединений
	//
	s->acceptor = fiber_create ("socket_lua/tcp_server", tcp_server, addr,
								socket_lua_tcp_server_accept, NULL, s);
	if (!s->acceptor)
	{
		lua_pushliteral (_L, "tcp_server_run: can't start acceptor");
		lua_error (_L);
	}

	say_info ("%s done", __func__);
	return 0;
}

/**
 * @brief Остановка TCP-сервера
 */
static int
socket_lua_tcp_server_stop (lua_State* _L)
{
	assert (_L);
	say_info ("%s", __func__);

	//
	// Если аргументов недостаточно, то сообщаем об ошибке
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "tcp_server_free: one arg is expected");
		lua_error (_L);
	}

	//
	// Дескриптор TCP-сервера
	//
	if (!lua_topointer (_L, 1))
	{
		lua_pushliteral (_L, "tcp_server_run: first arg must be a pointer");
		lua_error (_L);
	}
	struct __tcp_server* s = (void*)lua_topointer (_L, 1);

	//
	// Удаляем ссылку на пользовательскую функцию обработки входящих
	// соединений (повторный run запустит сервер с новой функцией)
	//
	if (s->user_callback > 0)
		luaL_unref (_L, LUA_REGISTRYINDEX, s->user_callback);
	s->user_callback = 0;

	//
	// Останавливаем нить приёма входящих соединений
	//
	if (s->acceptor)
		fiber_cancel (s->acceptor);
	s->acceptor = nil;

	say_info ("%s done", __func__);
	return 0;
}

int
socket_lua_openlib (lua_State* _L)
{
	//
	// Функции LUA-модуля fiber
	//
	static const struct luaL_Reg lib [] =
		{
			{"tcp_server_run" , socket_lua_tcp_server_run},
			{"tcp_server_stop", socket_lua_tcp_server_stop},
			{NULL, NULL}
		};

	luaL_register (_L, "socket.lib", lib);
	lua_pop (_L, 1);
	return 0;
}

register_source ()
