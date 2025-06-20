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
-- Записать в буфер переменную в соответствии с её типом
--
local function packfield (_b, _v, _i)
	if _i == nil then
		_i = "-"
	end

	if ffi.istype (u8_t, _v) then
		_b:field_u8 (_v)
	elseif ffi.istype (u16_t, _v) then
		_b:field_u16 (_v)
	elseif ffi.istype (u32_t, _v) then
		_b:field_u32 (_v)
	elseif ffi.istype (u64_t, _v) then
		_b:field_u64 (_v)
	elseif ffi.istype (i8_t, _v) then
		_b:field_i8 (_v)
	elseif ffi.istype (i16_t, _v) then
		_b:field_i16 (_v)
	elseif ffi.istype (i32_t, _v) then
		_b:field_i32 (_v)
	elseif ffi.istype (i64_t, _v) then
		_b:field_i64 (_v)
	elseif type (_v) == "string" then
		_b:field (_v)
	else
		error ("not allowed datatype [" .. _i .. "] = '" .. type (_v) .. "'")
	end
end

--
-- Упаковать параметры операции добавления/замены записи
--
local function insert (_flags, _n, ...)
	assert (_n ~= nil)

	local req = tbf.rwnew ()
	req:u32 (_n)
	req:u32 (_flags)

	if (select ('#', ...) == 1) and (type (select (1, ...)) == "table") then
		local t = select (1, ...)
		req:u32 (#t)
		for i, v in ipairs (t) do
			packfield (req, v, i)
		end
	else
		req:u32 (select ('#', ...))
		for i = 1, select ('#', ...) do
			packfield (req, select (i, ...), i)
		end
	end

	return op.INSERT, req:pack ()
end

--
-- Упаковать ключ
--
local function key (_p, _key)
	if type (_key) == "table" then
		_p:u32 (#_key)
		for i, v in ipairs (_key) do
			packfield (_p, v, i)
		end
	else
		_p:u32 (1)
		packfield (_p, _key, 1)
	end
end

--
-- Упаковать операцию изменения записи
--
-- Поскольку нумерация полей идёт начиная с 1, то
--
local function mop (_base, _req, _op)
	assert (_op[1] > 0)

	_req:u32 (_op[1] - _base)
	if (_op[2] == "set") then
		_req:u8 (0)
		packfield (_req, _op[3], 3)
	elseif (_op[2] == "set16") then
		_req:u8 (0)
		_req:field_u16 (_op[3])
	elseif (_op[2] == "set32") then
		_req:u8 (0)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "set64") then
		_req:u8 (0)
		_req:field_u64 (_op[3])
	elseif (_op[2] == "add") then
		_req:u8 (1)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "and") then
		_req:u8 (2)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "or") then
		_req:u8 (3)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "xor") then
		_req:u8 (4)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "add16") then
		_req:u8 (1)
		_req:field_u16 (_op[3])
	elseif (_op[2] == "and16") then
		_req:u8 (2)
		_req:field_u16 (_op[3])
	elseif (_op[2] == "or16") then
		_req:u8 (3)
		_req:field_u16 (_op[3])
	elseif (_op[2] == "xor16") then
		_req:u8 (4)
		_req:field_u16 (_op[3])
	elseif (_op[2] == "add32") then
		_req:u8 (1)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "and32") then
		_req:u8 (2)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "or32") then
		_req:u8 (3)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "xor32") then
		_req:u8 (4)
		_req:field_u32 (_op[3])
	elseif (_op[2] == "add64") then
		_req:u8 (1)
		_req:field_u64 (_op[3])
	elseif (_op[2] == "and64") then
		_req:u8 (2)
		_req:field_u64 (_op[3])
	elseif (_op[2] == "or64") then
		_req:u8 (3)
		_req:field_u64 (_op[3])
	elseif (_op[2] == "xor64") then
		_req:u8 (4)
		_req:field_u64 (_op[3])
	elseif (_op[2] == "splice") then
		_req:u8(5)
		local s = tbf.rwnew ()
		if _op[3] then
			s:field_u32 (_op[3])
		else
			s:u8 (0)
		end
		if _op[4] then
			s:field_u32 (_op[4])
		else
			s:u8 (0)
		end
		packfield (s, op[5], 5)
		_req:field_raw (s:pack ())
	elseif (_op[2] == "delete") then
		_req:u8 (6)
		_req:u8 (0)
	elseif (_op[2] == "insert") then
		_req:u8 (7)
		packfield (_req, _op[3], 3)
	end
end

--
-- Операция замены записи
--
-- _flags == 1 => return tuple
--
function __M.replace (_base, _flags, _n, ...)
	return insert (_flags, _n, ...)
end

--
-- Операция добавления записи
--
-- _flags == 3 => return tuple + add tuple flags
--
function __M.add (_base, _flags, _n, ...)
	return insert (bit.bor (_flags, 2), _n, ...)
end

--
-- Операция удаления записи
--
function __M.delete (_base, _flags, _n, _key)
	assert (_n ~= nil)

	local req = tbf.rwnew ()
	req:u32 (_n)
	req:u32 (_flags)
	key (req, _key)

	return op.DELETE, req:pack ()
end

--
-- Операция обновления полей записи
--
function __M.update (_base, _flags, _n, _key, ...)
	assert (_n ~= nil)

	local tabarg = nil
	local nmops  = select ('#', ...)
	if nmops == 1 then
		local arg = select (1, ...)
		if type (arg[1]) == 'table' then
			tabarg = arg
			nmops  = #arg
		end
	end

	local req = tbf.rwnew ()
	req:u32 (_n)
	req:u32 (_flags)
	key (req, _key)

	req:u32 (nmops)
	if tabarg then
		for _, op in ipairs (tabarg) do
			mop (_base, req, op)
		end
	else
		for k = 1, nmops do
			mop (_base, req, select (k, ...))
		end
	end

	return op.UPDATE_FIELDS, req:pack ()
end

--
-- Возвращаем определения модуля как результат require
--
return __M
