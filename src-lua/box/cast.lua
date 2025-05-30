--
-- Вспомогательные функции преобразования типов
--

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
local __M = {}

--
-- Загружаем необходимые дополнительные модули
--
local ffi = require ("ffi")

--
-- Прочитать из заданного буфера начиная с заданного смещения число,
-- закодированное в BER-формате и вернуть прочитанное число и смещение
-- до начала данных
--
function __M.decode_varint32 (_p, _offt)
	local v, len = varint32.read (ffi.cast (u8p_t, _p) + _offt)

	return v, _offt + len
end

--
-- Субмодуль декодирования данных константной записи
--
__M.decode = {}

function __M.decode.varint32 (_o, _offt)
	return _o:datacast ("varint32", _offt)
end

function __M.decode.string (_o, _offt, _len)
	return _o:datacast ("string", _offt, _len)
end

function __M.decode.u8 (_o, _offt)
	return _o:datacast ("uint8_t", _offt)
end

function __M.decode.u16 (_o, _offt)
	return _o:datacast ("uint16_t", _offt)
end

function __M.decode.u32 (_o, _offt)
	return _o:datacast ("uint32_t", _offt)
end

--
-- Функция вычисления длины строки
--
local strlen = string.len

--
-- Субмодуль преобразования строки в число заданного типа
--
__M.bytes_to_int = {}
for _, v in ipairs({8, 16, 32}) do
	local t  = "uint" .. v .. "_t"
	local pt = "const " .. t .. "*"

	local function f (_s)
		assertarg (_s, "string", 1)
		assert (strlen (_s) == ffi.sizeof (t), "Invalid bytes length: !!want " .. ffi.sizeof (t) .. " but given " .. strlen (_s))

		return ffi.cast (pt, _s)[0]
	end

	__M.bytes_to_int[v]        = f
	__M.bytes_to_int["u" .. v] = f
end

--
-- Субмодуль преобразования строки в массив чисел заданного типа
--
__M.bytes_to_arr = {}
for _, v in ipairs({8, 16, 32}) do
	local t  = "uint" .. v .. "_t"
	local pt = "const " .. t .. "*"

	local function f (_s)
		assertarg (_s, "string", 1)
		assert ((strlen (_s)%ffi.sizeof (t)) == 0, "Invalid bytes length: " .. strlen (_s) .. " isn't multiple of " .. ffi.sizeof (t))

		local p = ffi.cast (pt, _s)
		local r = {}
		for i = 1, strlen (_s)/ffi.sizeof (t) do
			r[i] = tonumber (p[i - 1])
		end

		return r
	end

	__M.bytes_to_arr[v]        = f
	__M.bytes_to_arr["u" .. v] = f
end

--
-- legacy compat of cast.u32 ()
--
__M.cast = __M.bytes_to_int

--
-- Возвращаем определения модуля как результат require
--
return __M
