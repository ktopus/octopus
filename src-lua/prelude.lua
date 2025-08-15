--
-- Внешние файлы переопределяют вкомпилированные с теми же именами
--
-- Это на случай обновления версий скриптов без обновления бинарника octopus
--
package.loaders[2], package.loaders[1] = package.loaders[1], package.loaders[2]

--
-- Внешние скомпилированные библиотеки (*.so) запрещаем, их загрузка очень
-- опасна, так как можно полностью парализовать работу octopus
--
package.loaders[3] = nil
package.loaders[4] = nil

--
-- Системные модули, нужные для дальнейшей загрузки
--
local ffi = require ("ffi")
local dbg = require ("debug")

--
-- Модуль для отладки
--
local dmp = require ("ddump")

--
-- Загружаем определения, сгенерированные автоматически
--
require ("cdef_base")
require ("cdef")

--
-- Регистрируем общие глобальные типы данных
--
u8_t   = ffi.typeof ("u8")
u8p_t  = ffi.typeof ("u8*")
u16_t  = ffi.typeof ("u16")
u16p_t = ffi.typeof ("u16*")
u32_t  = ffi.typeof ("u32")
u32p_t = ffi.typeof ("u32*")
u64_t  = ffi.typeof ("u64")
u64p_t = ffi.typeof ("u64*")
i8_t   = ffi.typeof ("i8")
i8p_t  = ffi.typeof ("i8*")
i16_t  = ffi.typeof ("i16")
i16p_t = ffi.typeof ("i16*")
i32_t  = ffi.typeof ("i32")
i32p_t = ffi.typeof ("i32*")
i64_t  = ffi.typeof ("i64")
i64p_t = ffi.typeof ("i64*")

--
-- Объявляем тип указатель как целое без знака
--
uintptr_t = ffi.typeof ("uintptr_t")

--
-- Глобальные типы iproto-сообщений
--
-- Сами типы объявлены в автогенерируемом файле cdef.lua
--
-- Для ffi.sizeof используем iproto*_0 типы, у которых обрезано объявление
-- поля data. Если использовать тип с data[?] (iproto или iproto_retcode,
-- то ffi.sizeof не сможет определить размер такого типа). Для указателей
-- же используем объявление типа с полем data[?], чтобы можно было получать
-- доступ к данным запроса
--
iproto_t             = ffi.typeof ("struct iproto_0")
iproto_ptr_t         = ffi.typeof ("struct iproto*")
iproto_retcode_t     = ffi.typeof ("struct iproto_retcode_0")
iproto_retcode_ptr_t = ffi.typeof ("struct iproto_retcode*")

--
-- Глобальные типы для tnt_object
--
object_t     = ffi.typeof ("struct tnt_object")
object_ptr_t = ffi.typeof ("struct tnt_object*")

--
-- Добавляем к модулю os глобальные функции ev_time и ev_now
--
-- FIXME: вынести в os_ext.lua по аналогии с string_ext.lua?
--
function os.ev_time ()
	return ffi.C.ev_time ()
end
function os.ev_now ()
	return ffi.C.ev_rt_now
end

--
-- Функция print для вывода переданного в качестве параметров списка
-- в лог с уровнем Info по одной строке в логе на параметр
--
local __print = print

--
-- Переопределяем глобальную функцию print для вывода списка параметров в
-- виде одной записи в логе с разделением символом табуляции
--
function print (...)
	local msg = {}
	for i = 1, select ('#', ...) do
		table.insert (msg, tostring (select (i, ...)) or "nil")
	end
	__print (table.concat (msg, '\t'))
end

--
-- Определяем функцию форматированного вывода с использованием string.format
--
function printf (...)
	__print (string.format (...))
end

--
-- Делаем функцию ddump для вывода переменных в читабельном виде глобальной
--
ddump = dmp

--
-- Определяем глобальную функцию sddump для вывода переменных в
-- читабельном виде в лог octopus
--
function sddump (_v)
	local msg = {}
	table.insert (msg, '\n')
	dmp (_v,
		function (...)
			for i = 1, select ('#', ...) do
				table.insert (msg, select (i, ...))
			end
		end)
	__print (table.concat (msg))
end

--
--  Проверка аргумента функции на наличие и тип данных
--
function assertarg (_arg, _expected, _n, _level)
	local atype = type (_arg)
	if atype == "cdata" then
		if ffi.typeof (_arg) == _expected then
			return
		end
	elseif type (_expected) == "table" then
		if (atype == "table") and (getmetatable (_arg) == _expected) then
			return
		end
	else
		if atype == _expected then
			return
		end
	end

	local fname = dbg.getinfo (2 + (_level or 0), "n").name
	local etype = (type (_arg) ~= "cdata") and type (_arg) or tostring (ffi.typeof (_arg))
	local msg   = string.format ("bad argument #%s to '%s' (%s expected, got %s)",
					_n and tostring (_n) or '?', fname, expected, etype)
	error (msg)
end

--
-- Определяем субмодуль varint32
--
-- FIXME: функции чтения и записи данного субмодуля не контролируют выход
--        за границы памяти поэтому лучше использовать tbuf
--
varint32 = {
	read = function (_p)
		local p = ffi.cast (u8p_t, _p)

		local result = 0
		for i = 0, 4 do
			result = bit.bor (bit.lshift (result, 7), bit.band (p[i], 0x7f))
			if bit.band (p[i], 0x80) == 0 then
				return result, i + 1
			end
		end

		error ("bad varint32")
	end,

	write = function (_p, _v)
		local p = ffi.cast (u8p_t, _p)
		if _v < 128 then
			p[0] = _v
			return 1

		elseif _v < 128*128 then
			p[0] = bit.bor (bit.rshift (_v, 7), 0x80)
			p[1] = bit.band (_v, 0x7f)
			return 2

		else
			local n = 3
			local c = bit.rshift (_v, 21)
			while c > 0 do
				c = bit.rshift (c, 7)
				n = n + 1
			end

			p[n - 1] = bit.band (_v, 0x7f)
			_v = bit.rshift (_v, 7)
			for i = n - 2, 0, -1 do
				p[i] = bit.bor (bit.band (_v, 0x7f), 0x80)
				_v = bit.rshift (_v, 7)
			end
			return n
		end
	end
}

--
-- Методы операций с массивами с проверкой выхода за границы
--
-- Дополнительно в самой таблице, представляющей массив можно запоминать
-- переменную, которая держит память, которая представлена указателем
-- ptr. Таким образом пока кто-то удерживает массив будет удерживаться
-- и память (если конечно переменная является полноценной переменной LUA
-- и владеет данной памятью а не просто ссылается на неё)
--
local __safeptr_mt = {
	__index = function (_self, _i)
		if (_i < 1) or (_i > _self.nelem) then
			error ("index out of bounds", 2)
		end

		return _self.ptr[_i - 1]
	end,

	__len = function (_self)
		return _self.nelem
	end
}

--
-- Создать массив с контролем доступа к памяти
--
-- @param[in] _o объект, владеющий памятью на которую указывает _p
-- @param[in] _p указатель на начало памяти массива
-- @param[in] _n количество элементов в массиве
--
-- Сохранение в элементе с нулевым индексом @a _o гарантирует, что память
-- не будет удалена пока жив safeptr
--
function safeptr (_o, _p, _n)
	return setmetatable ({[0] = _o, ptr = _p, nelem = _n}, __safeptr_mt)
end

--
-- Глобальная функция вывода сообщения в лог
--
function say (_level, _fname, _line, _fmt, ...)
	if (_level < say_level.ERROR) or (_level > say_level.DEBUG3) then
		error ("bad log level", 2)
	end

	ffi.C._say (_level, _fname, _line, "%s", string.format (_fmt, ...))
end

--
-- Генерируем глобальные функции соответствующих уровней логирования
--
for _, slevel in ipairs ({"ERROR", "WARN", "INFO", "DEBUG", "DEBUG2", "DEBUG3"}) do
	local level = ffi.C[slevel]

	--
	-- 'if' required because dbg.getinfo disables JIT
	--
	_G[("say_%s"):format (slevel:lower ())] = function (_fmt, ...)
		if ffi.C.max_level >= level then
			local dinfo = dbg.getinfo (2, "Sl")
			local fname, line = dinfo.short_src, dinfo.currentline

			ffi.C._say (level, filename, line, "%s", string.format (_fmt, ...))
		end
	end
end

--
-- Обрезать стек трассировки
--
function cut_traceback (_deep)
	local current = dbg.traceback ('', 2)
	local match   = #_deep

	for i = 1, #current do
		if current:byte (-i) ~= _deep:byte (-i) then
			break
		end

		if current:byte (-i) == 10 then
			match = #_deep - i
		end
	end

	return _deep:sub (1, match)
end

--
-- Для совместимости делаем модуль fiber доступным через глобальную
-- переменную без использования require
--
fiber = require ("fiber")

--
-- Для совместимости делаем модуль stat доступным через глобальную переменную
-- без использования require
--
stat = require ("stat")
--
-- Так же для совместимости добавляем дополнительное имя для функции регистрации
-- блока статистических переменных
--
stat.new_with_graphite = stat.new

--
-- Кэшируем остальные модули для быстрой загрузки
--
require ("string_ext")
require ("tbuf")
require ("net")
require ("iproto")
require ("socket")
require ("reloadfile")
require ("onlineconf")
require ("packer")
