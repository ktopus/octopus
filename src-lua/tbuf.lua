--
-- LUA-интерфейс к подсистеме работы с динамическими буферами
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local bit = require ("bit")

--
-- FIXME: нифига не могу понять, зачем это нужно, но без этого почему-то
--        данные функции не видны
--
local type, tonumber = type, tonumber

--
-- Определяем модуль в новом и старом стиле
--
local tbuf = tbuf or {}
module (...)

--
-- Дополнительные функции для работы с буфером из LUA
--
ffi.cdef[[
	void tbuf_init (struct tbuf* _b);
	void tbuf_destroy (struct tbuf* _b);
]]

--
-- Объявляем локальные типы для прямой работы с памятью буфера
--
local i8p  = ffi.typeof ('int8_t*')
local i16p = ffi.typeof ('int16_t*')
local i32p = ffi.typeof ('int32_t*')
local i64p = ffi.typeof ('int64_t*')
local u8p  = ffi.typeof ('uint8_t*')
local u16p = ffi.typeof ('uint16_t*')
local u32p = ffi.typeof ('uint32_t*')
local u64p = ffi.typeof ('uint64_t*')

--
-- Методы управления динамическим буфером
--
-- Используем ffi варианты функций для работы с буфером из-за бОльшей
-- скорости их вызова относительно LUA C-API.
--
-- Интерфейс развесистый и с дубликатами, но это нужно, чтобы сохранить
-- совместимость с предыдущими реализациями.
--
local tbuf_op = tbuf_op or {
	--
	-- Инициализация буфера
	--
	init = function (_self)
		ffi.C.tbuf_init (_self)
	end,

	--
	-- Явное разрушение буфера
	--
	-- Несмотря на то, что автоматическое разрушение буфера будет работать
	-- корректно тем не менее хорошей практикой является явная чистка буфера
	-- перед завершением работы с ним. Это позволяет максимально быстро
	-- освободить используемые им ресурсы.
	--
	destroy = function (_self)
		ffi.C.tbuf_destroy (_self)
	end,

	--
	-- Полная очистка буфера
	--
	-- Помимо очистки буфер привязывается к пулу памяти текущей нити и освобождает
	-- ссылку на ранее использованный пул. Такая схема позволяет освобождать
	-- память, которая связана с "зомби"-пулами. Так как такие пулы не чистятся,
	-- то если оставить буфер привязанным к ним, то память в итоге переполнится.
	--
	-- Например при старте программы запускаются LUA-скрипты создающие глобальные
	-- буфера, которые потом просто переиспользуются. Поскольку это выполняется
	-- в нити, которая потом переходит в статус "зомби", то связанный с ней пул
	-- памяти так же становится "зомби" и отключается от неё. Если все так и
	-- оставить, то такой буфер при использовании постепенно переполнит этот
	-- пул и программа упадёт после выжирания всей свободной памяти. Для того,
	-- чтобы этого не происходило перед каждым использованием такого буфера для
	-- него вызывается reset и он перепривязывается к новому пулу памяти, а от
	-- предыдущего отключается.
	--
	reset = function (_self)
		_self:destroy ()
		_self:init ()
	end,

	--
	-- Гарантировать заданный размер свободной области буфера
	--
	willneed = ffi.C.tbuf_willneed,

	--
	-- b:need () возвращает "стабильное" смещение от начала занятой области
	-- буфера и отмечает область в буфере заданного размера как занятую.
	-- Возможное использование результата:
	--    local off = b:need (xbytes)
	--    ffi.cast ('mytype*', b.ptr + off)[0] = value
	--
	need = function (_self, _xbytes)
		self:willneed (_xbytes)

		local off  = _self.stop - _self.ptr
		_self.stop = _self.stop + _xbytes
		_self.free = _self.free - _xbytes

		return off
	end,

	--
	-- Возврат указателя на область данных с резервированием участка буфера
	-- заданного размера без предварительной проверки достаточности места в
	-- буфере. Поэтому данная функция не безопасна, однако она позволяет
	-- ускорить запись данных в буфер, если общий необходимый размер свободной
	-- области заранее зарезервирован
	--
	_need = function (_self, _xbytes)
		local p    = _self.stop
		_self.stop = _self.stop + _xbytes
		_self.free = _self.free - _xbytes

		return p
	end,

	--
	-- Аналог _need, но с предварительной проверкой наличия необходимого
	-- свободного места в буфере
	--
	need_ptr = function (_self, _xbytes)
		_self:willneed (_xbytes)
		return _self:_need (_xbytes)
	end,

	raw = ffi.C.tbuf_append,

	u8 = function(_self, _i)
		ffi.C.write_i8 (_self, tonumber (_i))
	end,

	u16 = function (_self, _i)
		ffi.C.write_i16 (_self, tonumber (_i))
	end,

	u32 = function (_self, _i)
		ffi.C.write_i32 (_self, tonumber (_i))
	end,

	u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.atoll (_i)
		end

		ffi.C.write_i64 (_self, _i)
	end,

	ber = function (_self, _i)
		ffi.C.write_varint32 (_self, tonumber (_i))
	end,

	varint32 = function (_self, _i)
		ffi.C.write_varint32 (_self, tonumber (_i))
	end,

	string = function (_self, _s)
		ffi.C.tbuf_append (_self, _s, #_s)
	end,

	field = function (_self, _s)
		ffi.C.write_field_s (_self, _s, #_s)
	end,

	field_raw = function (_self, _s, _ln)
		ffi.C.write_field_s (_self, _s, _ln)
	end,

	field_u8 = function (_self, _i)
		ffi.C.write_field_i8 (_self, tonumber (_i))
	end,

	field_u16 = function (_self, _i)
		ffi.C.write_field_i16 (_self, tonumber (_i))
	end,

	field_u32 = function (_self, _i)
		ffi.C.write_field_i32 (_self, tonumber (_i))
	end,

	field_u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.atoll (_i)
		end

		ffi.C.write_field_i64 (_self, _i)
	end,

	bersize = function (_self, _i)
		if type (_i) == "string" then
			_i = tonumber (_i)
		end
		if _i < 128 then
			return 1
		elseif _i < 128*128 then
			return 2
		else
			local c = bit.rshift (_i, 21)
			for n = 3, 5 do
				if c == 0 then
					return n
				end

				c = bit.rshift (c, 7)
			end
		end
	end,

	_u8 = function (_self, _i)
		self:_need (1)[0] = tonumber (_i)
	end,

	_u16 = function (_self, _i)
		ffi.cast (i16p, _self:_need (2))[0] = tonumber (_i)
	end,

	_u32 = function (_self, _i)
		ffi.cast (i32p, _self:_need (4))[0] = tonumber (_i)
	end,

	_u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.atoll (_i)
		end

		ffi.cast (i64p, _self:_need (8))[0] = _i
	end,

	_ber = function (_self, _i)
		if type (_i) == "string" then
			_i = tonumber (_i)
		end

		if _i < 128 then
			self:_u8 (_i)
		elseif _i < 128*128 then
			local p = _self:_need (2)
			p[0] = bit.bor (bit.rshift (_i, 7), 0x80)
			p[1] = bit.band (_i, 0x7f)
		else
			local n = 3
			local c = bit.rshift (_i, 21)
			while c > 0 do
				c = bit.rshift (c, 7)
				n = n + 1
			end
			local ptr = self:_need (n)
			ptr[n - 1] = bit.band (_i, 0x7f)
			_i = bit.rshift (_i, 7)
			for j = n - 2, 0, -1 do
				ptr[j] = bit.bor (bit.band (_i, 0x7f), 0x80)
				_i = bit.rshift (_i, 7)
			end
		end
	end,

	_string = function (_self, _s)
		ffi.copy (_self:_need (#_s), _s, #_s)
	end,

	_field = function (_self, _s)
		_self:_ber (#_s)
		_self:_string (_s)
	end,

	_raw = function (_self, _v, l)
		ffi.copy (_self:_need (l), _v, l)
	end,

	len = function (_self)
		return _self.stop - _self.ptr
	end,

	pack = function (_self)
		local ptr = _self.ptr
		local len = _self.stop - ptr
		_self.ptr = _self.stop

		return ptr, len
	end
}

tbuf_op._varint32 = tbuf_op._ber

--
-- Определяем тип данных для динамического буфера
--
local __tbuf_t = __tbuf_t or ffi.metatype (ffi.typeof ('struct tbuf'),
						{
							__index = tbuf_op,
							__gc    = ffi.C.tbuf_destroy
						})

--
-- Функция создания нового буфера
--
function tbuf.new ()
	local b = __tbuf_t ()
	b:init ()
	return b
end

--
-- Возвращаем функции модуля
--
return tbuf
