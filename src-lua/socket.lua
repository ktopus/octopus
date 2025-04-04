--
-- LUA-интерфейс к подсистеме работы с сокетами
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local fbr = require ("fiber")
local tbf = require ("tbuf")
local net = require ("net")
local slb = require ("socket.lib")

--
-- Подключаем глобальные функции в локальное пространство модуля
--
local assert = assert

--
-- Определяем модуль в новом и старом стиле
--
local socket = {}
module (...)

--
-- C-определения дескрипторов сокета и TCP-сервера
--
-- Определение дескриптора TCP-сервера должно полностью совпадать с определением
-- в файле socket_lua.m
--
ffi.cdef [[
	struct __gc_socket
	{
		int fd;
	};

	struct __tcp_server
	{
		struct Fiber* acceptor;
		int user_callback;
	};

	const char* socket_peername (int _fd);
	ssize_t socket_recv (int _fd, struct tbuf* _rbuf, double _timeout);
	ssize_t socket_write (int _fd, const void *_buf, size_t _size, double _timeout);
	int close (int _fd);
]]

--
-- Методы управления сокетом
--
local socket_op = {
	--
	-- Привязать сокета к уже имеющемуся файловому дескриптору
	--
	assignfd = function (_self, _fd)
		_self.fd = _fd
	end,

	--
	-- Читабельное имя для сокета
	--
	name = function (_self)
		return ffi.string (ffi.C.socket_peername (_self.fd))
	end,

	--
	-- Чтение данных из сокета в RW-буфер
	--
	recv = function (_self, _buf, _timeout)
		assert (_buf and _buf.pool ~= nil)

		if _timeout == nil then
			_timeout = 0.0
		end
		return ffi.C.socket_recv (_self.fd, _buf, _timeout)
	end,

	--
	-- Записать заданный блок данных в сокет
	--
	write = function (_self, _buf, _len, _timeout)
		return ffi.C.socket_write (_self.fd, _buf, _len, _timeout)
	end,

	--
	-- Закрыть сокет
	--
	close = function (_self)
		if _self.fd >= 0 then
			ffi.C.close (_self.fd)
		end
		_self.fd = -1
	end
}

--
-- Определяем тип данных для работы сокета
--
local __socket_t = ffi.metatype (ffi.typeof ('struct __gc_socket'),
						{
							__index = socket_op,
							__gc = function (_self) _self:close () end
						})

--
-- Связать заданный файловый дескриптор с сокетом
--
function socket.fdnew (_fd)
	local s = __socket_t ()
	s:assignfd (_fd)
	return s
end

--
-- Методы управления TCP-сервером
--
local tcp_server_op = {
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
local __tcp_server_t = ffi.metatype (ffi.typeof ('struct __tcp_server'),
							{
								__index = tcp_server_op,
								__gc    = slb.tcp_server_stop
							})

--
-- Глобальная функция-враппер, которая преобразует дескриптор сокета в
-- объект для передачи в пользовательскую функцию
--
function __callback__ (_callback, _fd)
	_callback (socket.fdnew (_fd))
end

--
-- Глобальная функция запуска TCP-сервера
--
function tcp_server (_addr, _callback)
	local s = __tcp_server_t ()
	s:run (_addr, _callback)
	return s
end

--
-- ... в новом стиле
--
socket.tcp_server = tcp_server

--
-- Возвращаем функции модуля
--
return socket
