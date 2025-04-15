--
-- Реализация упаковщика/распаковщика данных для буфера/записи
--
-- После импорта глобальных функций с помощью require ("packer")
-- необходимо дополнительно импортировать объявленя в локальное
-- простантсво имён с помощью:
--     local packer, tuple_packer, unpacker = packer, tuple_packer, unpacker
--

--
-- Подключаем дополнительные модули
--
local ffi  = require ("ffi")
local tbuf = require ("tbuf")

--
-- Импортируем глобальные функции в локальное простанство модуля
--
local pcall        = pcall
local setmetatable = setmetatable

--
-- Объявляем тип указателя на 32-битное целое без знака
--
local u32p = ffi.typeof ("uint32_t*")
--
-- Объявляем тип указатель как целое без знака
--
local uintptr_t = ffi.typeof ("uintptr_t")

--
-- Базовый упаковщик данных (по факту просто динамический буфер для записи)
--
function packer ()
	return tbuf.rwnew ()
end

--
-- Методы упаковщика данных в запись
--
-- Упаковщик состоит из буфера и счётчика полей записи. Запись представляет
-- собой непрерывную область памяти состоящую из двух 32-битных полей в первом
-- из которых хранится размер данных записи в байтах без учёта этих двух полей,
-- а во втором -- количество полей в записи. Далее идёт список полей, каждое
-- из которых состоит из размера данных поля в байтах закодированного в
-- BER-формате и собственно данных.
--
local tuple_packer_op = {
	--
	-- Инициализировать упаковщик записей
	--
	-- Даный метод необходимо вызывать каждый раз после получения записи с
	-- помощью функций get и pack.
	--
	reset = function (_self)
		_self.n = 0;
		_self.p:reset ()
		_self.p:u32 (0)
		_self.p:u32 (0)
	end,

	--
	-- Запись в буфер размера поля с увеличением общего числа полей записи
	--
	start_field = function (_self, _len)
		_self.p:ber (_len)
		_self.n = _self.n + 1
	end,

	--
	-- Добавить в запись 8-битное целое без знака
	--
	append_u8 = function (_self, _n)
		_self.p:u8 (_n)
	end,

	--
	-- Добавить в запись 16-битное целое без знака
	--
	append_u16 = function (_self, _n)
		_self.p:u16 (_n)
	end,

	--
	-- Добавить в запись 32-битное целое без знака
	--
	append_u32 = function (_self, _n)
		_self.p:u32 (_n)
	end,

	--
	-- Добавить в запись 64-битное целое без знака
	--
	append_u64 = function (_self, _n)
		_self.p:u64 (_n)
	end,

	--
	-- Добавить в запись 8-битное целое со знаком
	--
	append_i8 = function (_self, _n)
		_self.p:i8 (_n)
	end,

	--
	-- Добавить в запись 16-битное целое со знаком
	--
	append_i16 = function (_self, _n)
		_self.p:i16 (_n)
	end,

	--
	-- Добавить в запись 32-битное целое со знаком
	--
	append_i32 = function (_self, _n)
		_self.p:i32 (_n)
	end,

	--
	-- Добавить в запись 64-битное целое со знаком
	--
	append_i64 = function (_self, _n)
		_self.p:i64 (_n)
	end,

	--
	-- Добавить в запись строку
	--
	append_str = function (_self, _s)
		_self.p:string (_s)
	end,

	--
	-- Добавить в запись произвольные данные заданного размера
	--
	append_raw = function (_self, _s, _ln)
		_self.p:raw (_s, _ln)
	end,

	--
	-- Упаковка 8-битного целого без знака в поле записи
	--
	u8 = function (_self, _n)
		_self.p:field_u8 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 16-битного целого без знака в поле записи
	--
	u16 = function (_self, _n)
		_self.p:field_u16 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 32-битного целого без знака в поле записи
	--
	u32 = function (_self, _n)
		_self.p:field_u32 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 64-битного целого без знака в поле записи
	--
	u64 = function (_self, _n)
		_self.p:field_u64 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 8-битного целого со знаком в поле записи
	--
	i8 = function (_self, _n)
		_self.p:field_i8 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 16-битного целого со знаком в поле записи
	--
	i16 = function (_self, _n)
		_self.p:field_i16 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 32-битного целого со знаком в поле записи
	--
	i32 = function (_self, _n)
		_self.p:field_i32 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка 64-битного целого со знаком в поле записи
	--
	i64 = function (_self, _n)
		_self.p:field_i64 (_n)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка бинарной строки в поле записи
	--
	str = function (_self, _s)
		_self.p:field (_s)
		_self.n = _self.n + 1
	end,

	--
	-- Упаковка произвольных данных заданного размера в поле записи
	--
	raw = function (_self, _s, _ln)
		_self.p:field_raw (_s, _ln)
		_self.n = _self.n + 1
	end,

	--
	-- Получить запись в виде бинарной строки
	--
	-- После вызова данной функции буфер упаковщика будет полностью очищен.
	-- Для повторного использования упаковщика необходимо вызвать для него
	-- метод reset.
	--
	get = function (_self)
		if _self.p:len () < 8 then
			return nil
		end

		local head = ffi.cast (u32p, _self.p.ptr)
		head[0] = _self.p:len () - 8
		head[1] = _self.n

		return ffi.string (_self.p:pack ())
	end,

	--
	-- Получить запись в виде пары: {указатель, длина}
	--
	-- После вызова данной функции буфер упаковщика будет полностью очищен.
	-- Для повторного использования упаковщика необходимо вызвать для него
	-- метод reset.
	--
	pack = function (_self)
		if _self.p:len () < 8 then
			return nil, 0
		end

		local head = ffi.cast (u32p, _self.p.ptr)
		head[0] = _self.p:len () - 8
		head[1] = _self.n

		return _self.p:pack ()
	end
}

--
-- Упаковщик данных в запись
--
-- Упаковщик представляет собой таблицу (структуру) из двух полей:
-- n -- число упакованных записей и p -- динамический буфер для
-- упаковки.
--
function tuple_packer ()
	local b = setmetatable ({n = 0, p = packer ()}, {__index = tuple_packer_op})
	b:reset ()

	return b
end

--
-- Коды обработки ошибок
--
local NO_ERROR = 0
local HAS_ERROR = 1
local RAISE_ON_ERROR = 2

--
-- Методы распаковщика данных
--
-- Данный распаковщик является другим вариантом буфера для чтения с
-- возможностью отключения выброса исключений при загрузке данных.
-- Помимо этого сюда добавлены функции повторного анализа блока данных.
-- Если этот функционал не требуется, то можно напрямую использовать
-- буфер без использования данного враппера.
--
-- Так же этот распаковщик обеспечивает обратную совместимость со
-- старым кодом.
--
local unpacker_op = {
	--
	-- Количество распакованных данных
	--
	unpacked = function (_self)
		return tonumber (ffi.cast (uintptr_t, _self.p.ptr) - ffi.cast (uintptr_t, _self.b))
	end,

	--
	-- Текущая позиция распаковки
	--
	pos = function (_self)
		return tonumber (ffi.cast (uintptr_t, _self.p.ptr) - ffi.cast (uintptr_t, _self.b))
	end,

	--
	-- Количество оставшихся данных для распаковки
	--
	rest = function (_self)
		return _self.p:len ()
	end,

	--
	-- Начать разбор данных с заданной позиции
	--
	set_pos = function (_self, _n)
		_self.p:roinit (_self.b + _n, _self.p:len () + (_self:pos () - _n))
	end,

	--
	-- Текущая ошибка чтения данных
	--
	error = function (_self)
		if _self.haserror == HAS_ERROR then
			return _self.err
		end

		return nil
	end,

	--
	-- Сбросить состояние ошибки
	--
	clear_error = function (_self)
		if _self.haserror == HAS_ERROR then
			_self.haserror = NO_ERROR
			_self.err      = nil
		end
	end,

	--
	-- Начать разбор данных заново
	--
	reset = function (_self)
		_self:clear_error ()
		_self.p:roinit (_self.b, _self.p:len () + (_self.p.ptr - _self.b))
	end,

	--
	-- Установить способ обработки ошибок (с выбросом исключения или нет)
	--
	-- Если ошибка уже установлена, то исключение будет выброшено немедленно.
	--
	raise_on_error = function (_self)
		if _self.haserror == NO_ERROR then
			_self.haserror = RAISE_ON_ERROR
		elseif _self.haserror == HAS_ERROR then
			error (_self:error (), 3)
		end
	end,

	--
	-- Установить ошибку для данного распаковщка
	--
	set_error = function (_self, _err, ...)
		if _self.haserror == NO_ERROR or _self.haserror == RAISE_ON_ERROR then
			local pos = ("(cur pos %d)"):format (_self:pos ())

			if select ('#', ...) == 0 then
				_self.err = _err .. pos
			else
				_self.err = _err:format (...) .. pos
			end

			if _self.haserror == NO_ERROR then
				_self.haserror = HAS_ERROR
			else
				error (_self.err, 3)
			end
		end
	end,

	--
	-- Поиск заданной строки начиная с позиции _i
	--
	-- Если строка найдена, то возвращается индекс за найденной строкой, если
	-- не найдена, то -1
	--
	find = function (_self, _s, _i)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		return _self.p:find (_s, _i)
	end,

	--
	-- Распаковать 8-битное целое без знака
	--
	u8 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_u8, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 16-битное целое без знака
	--
	u16 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_u16, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 32-битное целое без знака
	--
	u32 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_u32, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 64-битное целое без знака
	--
	u64 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_u64, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 8-битное целое со знаком
	--
	i8 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_i8, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 16-битное целое со знаком
	--
	i16 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_i16, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 32-битное целое со знаком
	--
	i32 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_i32, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать 64-битное целое со знаком
	--
	i64 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_i64, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать строку заданного размера
	--
	string = function (_self, _n)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_string, _self.p, _n)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Вернуть распаковщик для блока данных заданного размера
	--
	unpacker = function (_self, _n)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_tbuf, _self.p, _n)
		if success then
			return setmetatable ({
									haserror = NO_ERROR,
									b = result.data (),
									p = result
								 },
								 {
									__index = unpacker_op
								 })
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Пропустить блок данных заданного размера
	--
	skip = function (_self, _n)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.skip, _self.p, _n)
		if success then
			return
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
	end,

	--
	-- Прочитать заголовок iproto-запроса
	--
	-- В отличии от остальных методов чтения данный метод не устанавливает
	-- признак ошибки, если чтение не удалось и не выбрасывает исключений,
	-- а просто возвращает nil
	--
	iproto = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		return _self.p:read_iproto ()
	end,

	--
	-- Прочитать заголовок iproto-ответа
	--
	-- В отличии от остальных методов чтения данный метод не устанавливает
	-- признак ошибки, если чтение не удалось и не выбрасывает исключений,
	-- а просто возвращает nil
	--
	iproto_retcode = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		return _self.p:read_iproto_retcode ()
	end,

	--
	-- Распаковать число, закодированное в BER-формате
	--
	ber = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_ber, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Распаковать число, закодированное в BER-формате и сравнить его
	-- с заданным
	--
	berconst = function (_self, _v)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_ber, _self.p)
		if success then
			if result ~= _v then
				_self:set_error ("BER doesn't match: want %d, got %d", _v, result)
			end
			return
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
	end,

	--
	-- Прочитать из буфера 8-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_u8 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_u8, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 16-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_u16 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_u16, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 32-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_u32 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_u32, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 64-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_u64 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_u64, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 8-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_i8 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_i8, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 16-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_i16 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_i16, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 32-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_i32 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_i32, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из буфера 64-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	field_i64 = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_i64, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать из поля число, закодированное в BER-формате
	--
	field_ber = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		--
		-- Читаем поле в виде буфера
		--
		local success_field, field = pcall (_self.p.read_field_tbuf, _self.p)
		if success_field then
			--
			-- Читаем из данного буфера число в BER-формате
			--
			local success_vber, vber = pcall (field.read_ber, field)
			if success_vber then
				--
				-- Проверяем что данные прочитаны полностью
				--
				local success_atend, msg = pcall (field.atend, field)
				if success_atend then
					return vber
				else
					result = msg
				end
			else
				result = vber
			end
		else
			result = field
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Прочитать поле как бинарную строку
	--
	field_string = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_string, _self.p)
		if success then
			return result
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Вернуть распаковщик для поля
	--
	field_unpacker = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.read_field_tbuf, _self.p)
		if success then
			return setmetatable ({
									haserror = NO_ERROR,
									b = result.data (),
									p = result
								 },
								 {
									__index = unpacker_op
								 })
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
		return nil
	end,

	--
	-- Пропустить поле
	--
	field_skip = function (_self)
		if _self.haserror == HAS_ERROR then
			return nil
		end

		local success, result = pcall (_self.p.skip_field, _self.p)
		if success then
			return
		end

		_self:set_error ("error %s at pos %d", result, _self:pos ())
	end
}

--
-- Распаковщик данных из заданной области памяти
--
-- Распаковщик данных представляет собой таблицу (структуру) из четырёх полей:
-- haserror -- признак ошибки/способ обработки, err -- сообщение об ошибке,
-- b -- указатель на начало блока данных (не меняется при работе и используется
-- для возврата к началу или заданному месту блока данных) и p -- буфер, из
-- которого читаются данные.
--
-- Распаковщик данных не копирует память, на которую указывает _ptr и не
-- захватывает её. Поэтому вызывающий код отвечает за то, чтобы данная
-- память была валидна в течении всего времени использования распаковщика.
--
-- Данную функцию удобно применять вместе с буфером для записи, в котором
-- копятся данные от клиента. Используя данную функцию мы получаем распаковщик,
-- который можно использовать для предпросмотра данных в буфере не убирая оттуда
-- прочитанные данные и исключая их из него только если данные успешно прочитаны
-- и ровно столько, сколько данных прочитано. В следующем примере показано как
-- разобрать произвольный поток iproto-запросов от клиента:
-- @code
-- function handler (_peer)
--     local buf = tbuf.rwnew ()
--     while true do
--         --
--         -- Защищаемся от клиентов, которые бесконечно шлют непонятные данные
--         -- или слишком большие запросы
--         --
--         if buf:len () > MAX_BUF_SIZE then
--             say_error ("peer " .. _peer:name () .. " disconnected, size of buf: "
--                            .. buf:len () .. " greate than: " .. MAX_BUF_SIZE)
--             break
--         end
--
--         --
--         -- Приём данных от клиента с ожиданием либо данных либо закрытия
--         -- соединения со стороны клиента либо истечения заданного таймаута
--         --
--         if _peer:recv (buf, 1.0) <= 0 then
--             break
--         end
--
--         --
--         -- Разбираем из буфера все полученные запросы
--         --
--         while true do
--             --
--             -- Читаем заголовок запроса с проверкой наличия полного запроса
--             -- в буфере
--             --
--             local req = buf:iproto ()
--
--             --
--             -- Если в буфере не осталось полных запросов, то чистим
--             -- память нити и идём на ожидание новых данных от клиента
--             --
--             -- Память unp будет освобождена автоматически при сборке
--             -- мусора в LUA (не в fiber.gc!)
--             --
--             if not req then
--                 fiber.gc ()
--                 break
--             end
--
--             --
--             -- Для того, чтобы исключить выход за границы запроса используем
--             -- unpacker. Данные запроса из буфера выкидываем, так как по любому
--             -- запрос будет считаться обработанным
--             --
--             -- Здесь вместо unpacker можно было бы использовать buf:read_tbuf,
--             -- но тогда при ошибках распаковки будут выбрасываться исключения
--             --
--             local data = unpacker (buf:read_raw (req.data_len), req.data_len)
--
--             --
--             -- Выполняем обработку запроса и отправку ответа клиенту
--             --
--             -- Передаём в функцию именно unp, так как это позволяет не
--             -- копировать данные из одного места в памяти в другое, то
--             -- есть обеспечивает максимальную эффективность
--             --
--             do_request (_peer, req, data)
--
--             --
--             -- Вычёркиваем обработанный запрос из буфера и идём на разбор
--             -- следующего (на assert требуем, чтобы do_request полностью
--             -- прочитал запрос из unp, но ровно один)
--             --
--             assert (unp:unpacked () == (sizeof (iproto_hdr) + iproto_hdr.data_len))
--             buf:skip (unp:unpacked ())
--         end
--     end
--
--     buf:destroy ()
--     _peer:close ()
-- end
-- @endcode
--
function unpacker (_ptr, _len)
	if type (_ptr) == "string" and _len == nil then
		_len = #_ptr
	end

	return setmetatable ({
							haserror = NO_ERROR,
							b = _ptr,
							p = tbuf.ronew (_ptr, _len)
						 },
						 {
							__index = unpacker_op
						 })
end
