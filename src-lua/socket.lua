--
-- LUA-интерфейс к подсистеме работы с сокетами
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local fbr = require ("fiber")
local slb = require ("socket.lib")

--
-- Определяем модуль в новом и старом стиле
--
local socket = socket or {}
module (...)

--
-- Определяем C-тип, описывающий дескриптор TCP-сервера
--
-- Данное определение должно полностью совпадать с определением в файле
-- socket_lua.m
--
ffi.cdef [[
	struct __tcp_server
	{
		struct Fiber* acceptor;
		int user_callback;
	};
]]

--
-- Методы управления TCP-сервером
--
local tcp_server_op = tcp_server_op or {
	--
	-- Запуск TCP-сервера на заданном адресе с заданной функцией обработки
	-- входящих соединений
	--
	run = function (_self, _addr, _callback)
		slb.tcp_server_run (_self, _addr, _callback)
	end,

	--
	-- Явная остановка TCP-сервера
	--
	-- Остановка может быть вызвана неявно при сборке мусора после удаления
	-- последней ссылки на переменную TCP-сервера. Однако когда требуется
	-- запустить новый сервер на том же адресе или максимально быстро остановить
	-- сервер, то можно явно вызвать данную функцию. Это моментально остановит
	-- приём входящих соединений и освободит порт, без обрыва обработчиков уже
	-- принятых соединений. Реальное освобождение памяти под переименную будет
	-- сделано уже позже, в процессе сбора мусора.
	--
	stop = function (_self)
		slb.tcp_server_stop (_self)
	end
}

--
-- Определяем тип данных для работы TCP-сервера
--
local __tcp_server_t = __tcp_server_t or ffi.metatype (ffi.typeof ('struct __tcp_server'),
						{
							__index = tcp_server_op,
							__gc    = slb.tcp_server_stop
						})

--
-- Функция-враппер, которая преобразует дескриптор сокета в объект для передачи
-- в пользовательскую функцию
--
function socket.__callback__ (_callback, _fd)
	_callback (_fd)
end

--
-- Функция запуска TCP-сервера
--
function socket.tcp_server (_addr, _callback)
	local s = __tcp_server_t ()
	s:run (_addr, _callback)
	return s
end

--
-- Возвращаем функции модуля
--
return socket
