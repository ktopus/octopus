--
-- Доопределение стандартного модуля string новыми функциями
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local tbf = require ("tbuf")

--
-- Определяем тип, который будет использоваться для преобразований
--
ffi.cdef[[
	typedef union
	{
		char ch[8];
		u8   u8;
		u16  u16;
		u32  u32;
		u64  u64;
		i8   i8;
		i16  i16;
		i32  i32;
		i64  i64;
	} pack_it_gently;
]]

--
-- Распределяем глобальный буфер для преобразований чтобы не дёргать
-- память каждый раз
--
local ptg = ffi.new ("pack_it_gently")

--
-- Буфер для функци преобразования tovarint32 и tofield
--
local sbuf = tbf.rwnew ()

--
-- Преобразование числа в строку, содержащую представление числа как
-- 8-битного беззнакового целого
--
function string.tou8 (_i)
	if type (_i) == "string" then
		ptg.u8 = tonumber (_i);
	else
		ptg.u8 = _i;
	end

	return ffi.string (ptg.ch, 1)
end

function string.tou16 (_i)
	if type (_i) == "string" then
		ptg.u16 = tonumber (_i);
	else
		ptg.u16 = _i
	end

	return ffi.string (ptg.ch, 2)
end

function string.tou32 (_i)
	if type (_i) == "string" then
		ptg.u32 = tonumber (_i)
	else
		ptg.u32 = _i;
	end

	return ffi.string (ptg.ch, 4)
end

function string.tou64 (_i)
	if type (_i) == "string" then
		ptg.u64 = ffi.C.strtoull (_i, NULL, 10)
	else
		ptg.u64 = _i
	end

	return ffi.string (ptg.ch, 8)
end

--
-- Преобразование числа в строку, содержащую представление числа как
-- 8-битного целого со знаком
--
function string.toi8 (_i)
	if type (_i) == "string" then
		ptg.i8 = tonumber (_i);
	else
		ptg.i8 = _i;
	end

	return ffi.string (ptg.ch, 1)
end

function string.toi16 (_i)
	if type (_i) == "string" then
		ptg.i16 = tonumber (_i);
	else
		ptg.i16 = _i
	end

	return ffi.string (ptg.ch, 2)
end

function string.toi32 (_i)
	if type (_i) == "string" then
		ptg.i32 = tonumber (_i)
	else
		ptg.i32 = _i;
	end

	return ffi.string (ptg.ch, 4)
end

function string.toi64 (_i)
	if type (_i) == "string" then
		ptg.i64 = ffi.C.strtoll (_i, NULL, 10)
	else
		ptg.i64 = _i
	end

	return ffi.string (ptg.ch, 8)
end

function string.tovarint32 (_i)
	sbuf:reset ()

	if (type (_i) == "string") then
		sbuf:varint32 (tonumber (_i))
	else
		sbuf:varint32 (_i)
	end

	return sbuf:read_string ()
end

function string.getu8 (_s, _i)
	if not _i then
		_i = 1
	end

	return _s:byte (_i)
end

function string.getu16 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1] = _s:byte (_i, _i + 1)
	return ptg.u16
end

function string.getu32 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1], ptg.ch[2], ptg.ch[3] = _s:byte (_i, _i + 3)
	return ptg.u32
end

function string.getu64 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1], ptg.ch[2], ptg.ch[3] = _s:byte (_i, _i + 3)
	ptg.ch[4], ptg.ch[5], ptg.ch[6], ptg.ch[7] = _s:byte (_i + 4, _i + 7)
	return ptg.u64
end

function string.geti8 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0] = _s:byte (_i)
	return ptg.i8
end

function string.geti16 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1] = _s:byte (_i, _i + 1)
	return ptg.i16
end

function string.geti32 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1], ptg.ch[2], ptg.ch[3] = _s:byte (_i, _i + 3)
	return ptg.i32
end

function string.geti64 (_s, _i)
	if not _i then
		_i = 1
	end

	ptg.ch[0], ptg.ch[1], ptg.ch[2], ptg.ch[3] = _s:byte (_i, _i + 3)
	ptg.ch[4], ptg.ch[5], ptg.ch[6], ptg.ch[7] = _s:byte (_i + 4, _i + 7)
	return ptg.i64
end

function string.varint32 (_s)
	return tbf.ronew (_s, #_s):read_varint32 ()
end

--
-- Закодировать заданную строку в виде пары {"длина строки в BER", "строка"}
-- и вернуть как новую строку
--
function string.tofield (_s)
	sbuf:reset ()
	sbuf:field (_s)
	return b:read_string ()
end
