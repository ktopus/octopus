--
-- Упаковка параметров операций над записями
--

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
local __M = {}

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local bit = require ("bit")
local tbf = require ("tbuf")

--
-- Коды операций
--
local op = {
	INSERT        = 13,
	UPDATE_FIELDS = 19,
	DELETE        = 21
}

--
-- Глобальные буферы для формирования операций
--
-- Глобальный буфер позволяет чуть ускорить работу и, главное, сократить
-- объём используемой оперативной памяти и оптимизировать работу с ней
--
-- Второй буфер нужен для формирования аргументов операций в процессе
-- формирования самой операции или их списка
--
local opb = tbf.rwnew ()
local spb = tbf.rwnew ()

--
-- Записать в буфер переменную в соответствии с её типом
--
-- Если типом переменной для упаковки является число, то упаковываем её
-- с использованием дополнительного типа. Это позволяет меньше заботиться
-- о преобразованиях типов переменных при задании ключей в операциях
-- удаления и обновления
--
-- Проверку типов ведём от наиболее часто на практике встречающихся случаев
-- к наиболее редким для ускорения упаковки
--
local function packfield (_b, _v, _i, _type)
	if _i == nil then
		_i = "-"
	end

	if type (_v) == "number" then
		if _type == ffi.C.SNUM32 then
			_b:field_i32 (_v)
		elseif _type == ffi.C.UNUM32 then
			_b:field_u32 (_v)
		elseif _type == ffi.C.SNUM16 then
			_b:field_i16 (_v)
		elseif _type == ffi.C.UNUM16 then
			_b:field_u16 (_v)
		elseif _type == ffi.C.SNUM8 then
			_b:field_i8 (_v)
		elseif _type == ffi.C.UNUM8 then
			_b:field_u8 (_v)
		else
			error ("not allowed datatype [" .. _i .. "] = '" .. type (_v) .. "'")
		end
	elseif type (_v) == "string" then
		_b:field (_v)
	elseif ffi.istype (i64_t, _v) then
		_b:field_i64 (_v)
	elseif ffi.istype (u64_t, _v) then
		_b:field_u64 (_v)
	elseif ffi.istype (i32_t, _v) then
		_b:field_i32 (_v)
	elseif ffi.istype (u32_t, _v) then
		_b:field_u32 (_v)
	elseif ffi.istype (i16_t, _v) then
		_b:field_i16 (_v)
	elseif ffi.istype (u16_t, _v) then
		_b:field_u16 (_v)
	elseif ffi.istype (i8_t, _v) then
		_b:field_i8 (_v)
	elseif ffi.istype (u8_t, _v) then
		_b:field_u8 (_v)
	else
		error ("not allowed datatype [" .. _i .. "] = '" .. type (_v) .. "'")
	end
end

--
-- Упаковать параметры операции добавления/замены записи
--
local function insert (_osp, _flags, ...)
	assert (_osp ~= nil)

	opb:reset ()
	opb:u32 (_osp.n)
	opb:u32 (_flags)

	if (select ('#', ...) == 1) and (type (select (1, ...)) == "table") then
		local t = select (1, ...)
		opb:u32 (#t)
		for i, v in ipairs (t) do
			packfield (opb, v, i)
		end
	else
		opb:u32 (select ('#', ...))
		for i = 1, select ('#', ...) do
			packfield (opb, select (i, ...), i)
		end
	end

	return op.INSERT, opb:pack ()
end

--
-- Упаковать ключ
--
local function packkey (_b, _ix, _key)
	assert (_b ~= nil)
	assert (_ix ~= nil)
	assert (_key ~= nil)

	if type (_key) == "table" then
		_b:u32 (#_key)
		for i, v in ipairs (_key) do
			packfield (_b, v, i, _ix.__conf.field[i - 1].type)
		end
	else
		_b:u32 (1)
		packfield (_b, _key, 1, _ix.__conf.field[0].type)
	end
end

--
-- Упаковать операцию изменения записи
--
local function mop (_b, _osp, _op)
	assert (type (_op) == "table")
	assert (_op[1] > 0)

	_b:u32 (_op[1] - _osp.__base)
	if (_op[2] == "set") then
		_b:u8 (0)
		packfield (_b, _op[3], 3)
	elseif (_op[2] == "set16") then
		_b:u8 (0)
		_b:field_u16 (_op[3])
	elseif (_op[2] == "set32") then
		_b:u8 (0)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "set64") then
		_b:u8 (0)
		_b:field_u64 (_op[3])
	elseif (_op[2] == "add") then
		_b:u8 (1)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "and") then
		_b:u8 (2)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "or") then
		_b:u8 (3)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "xor") then
		_b:u8 (4)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "add16") then
		_b:u8 (1)
		_b:field_u16 (_op[3])
	elseif (_op[2] == "and16") then
		_b:u8 (2)
		_b:field_u16 (_op[3])
	elseif (_op[2] == "or16") then
		_b:u8 (3)
		_b:field_u16 (_op[3])
	elseif (_op[2] == "xor16") then
		_b:u8 (4)
		_b:field_u16 (_op[3])
	elseif (_op[2] == "add32") then
		_b:u8 (1)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "and32") then
		_b:u8 (2)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "or32") then
		_b:u8 (3)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "xor32") then
		_b:u8 (4)
		_b:field_u32 (_op[3])
	elseif (_op[2] == "add64") then
		_b:u8 (1)
		_b:field_u64 (_op[3])
	elseif (_op[2] == "and64") then
		_b:u8 (2)
		_b:field_u64 (_op[3])
	elseif (_op[2] == "or64") then
		_b:u8 (3)
		_b:field_u64 (_op[3])
	elseif (_op[2] == "xor64") then
		_b:u8 (4)
		_b:field_u64 (_op[3])
	elseif (_op[2] == "splice") then
		_b:u8 (5)
		spb:reset ()
		if _op[3] then
			spb:field_u32 (_op[3])
		else
			spb:u8 (0)
		end
		if _op[4] then
			spb:field_u32 (_op[4])
		else
			spb:u8 (0)
		end
		packfield (spb, _op[5], 5)
		_b:field_raw (spb:pack ())
	elseif (_op[2] == "delete") then
		_b:u8 (6)
		_b:u8 (0)
	elseif (_op[2] == "insert") then
		_b:u8 (7)
		packfield (_b, _op[3], 3)
	end
end

--
-- Операция замены записи
--
-- _flags == 1 => return tuple
--
function __M.replace (_osp, _flags, ...)
	return insert (_osp, _flags, ...)
end

--
-- Операция добавления записи
--
-- _flags == 3 => return tuple + add tuple flags
--
function __M.add (_osp, _flags, ...)
	return insert (_osp, bit.bor (_flags, 2), ...)
end

--
-- Операция удаления записи
--
function __M.delete (_osp, _flags, _key)
	assert (_osp ~= nil)

	opb:reset ()
	opb:u32 (_osp.n)
	opb:u32 (_flags)
	packkey (opb, _osp:index (0), _key)

	return op.DELETE, opb:pack ()
end

--
-- Операция обновления полей записи
--
function __M.update (_osp, _flags, _key, ...)
	assert (_osp ~= nil)

	local targs = nil
	local nmops = select ('#', ...)
	if nmops == 1 then
		local a1 = select (1, ...)
		if (type (a1) == "table") and (type (a1[1]) == "table") then
			targs = a1
			nmops = #a1
		end
	end

	opb:reset ()
	opb:u32 (_osp.n)
	opb:u32 (_flags)
	packkey (opb, _osp:index (0), _key)

	opb:u32 (nmops)
	if targs then
		for _, op in ipairs (targs) do
			mop (opb, _osp, op)
		end
	else
		for k = 1, nmops do
			mop (opb, _osp, select (k, ...))
		end
	end

	return op.UPDATE_FIELDS, opb:pack ()
end

--
-- Возвращаем определения модуля как результат require
--
return __M
