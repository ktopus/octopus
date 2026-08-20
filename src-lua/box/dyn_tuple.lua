--
-- Модуль для работы с записями как с LUA-переменными
--
-- Поддерживается работа как с записями с индексацией начиная с 0 (в старом
-- стиле), так и с записями с индексацией начиная с 1 (в новом стиле, который
-- соответствует идеологии LUA)
--
-- Вместе с записями так же работают и новые индексы. При этом __field_indexes
-- полностью совпадает с индексируемыми записями и корректно инициализируется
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
local tbf = require ("tbuf")
local net = require ("net")

--
-- Дополнительные C-определения
--
ffi.cdef[[
	enum object_type
	{
		BOX_TUPLE       = 1,
		BOX_SMALL_TUPLE = 2
	};

	struct box_tuple
	{
		u32 bsize; /* byte size of data[] */
		u32 cardinality;
		u8 data[0];
	} __attribute__((packed));

	struct box_small_tuple
	{
		u8 bsize; /* byte size of data[] */
		u8 cardinality;
		u8 data[0];
	} __attribute__((packed));

	const void* luaT_tuple_field (u32 _bsize, int _cardinality, const void* _data, int _i, const void* _f);
	u32 luaT_tuple_field_size (const void* _f);
	u32 luaT_tuple_field_len (const void* _f);
	const void* luaT_tuple_field_data (const void* _f);
	const void* net_wbuf_add_tuple (struct net_wbuf* _wbuf, struct tnt_object* _obj);
	const void* net_wbuf_add_obj (struct net_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len);
]]

--
-- Локальные типы данных
--
local box_tuple_t           = ffi.typeof ("struct box_tuple")
local box_tuple_ptr_t       = ffi.typeof ("struct box_tuple*")
local box_small_tuple_t     = ffi.typeof ("struct box_small_tuple")
local box_small_tuple_ptr_t = ffi.typeof ("struct box_small_tuple*")

--
-- Глобальный буфер для эффективного использования памяти при преобразованиях
--
local dtb = tbf.rwnew ()

--
-- Кэш типов указателей на заданные типы. Тип может быть задан строкой
-- или переменной ffi.ctype
--
local ptrof = setmetatable ({}, {
	__index = function (_self, _ctype)
		--
		-- Если тип задан не строкой, то считаем что это ffi.ctype и
		-- возвращаем указатель на этот тип
		--
		if type (_ctype) ~= "string" then
			return ffi.typeof ("$*", _ctype)
		end

		--
		-- Иначе кэшируем указатель на заданный тип и возвращаем его
		--
		_self[_ctype] = ffi.typeof ("$*", ffi.typeof (_ctype))
		return _self[_ctype]
	end
})

--
-- Кэш типов указателей по размерам данных, на которые они указывают. Тип
-- может быть задан строкой или переменной ffi.ctype
--
local datacast_type_cache = setmetatable ({}, {
	__index = function (_self, _ctype)
		--
		-- Если тип задан не строкой, то считаем, что это ffi.ctype и
		-- просто формируем для него пару: {"тип указателя", "размер"}
		--
		if type (_ctype) ~= "string" then
			return { ffi.typeof ("$*", _ctype), ffi.sizeof (_ctype) }
		end

		--
		-- Если тип задан строкой, то кэшируем пару {"тип указателя",
		-- "размер"} для соответствующего типа в таблице и возвращаем
		--
		_self[_ctype] = { ptrof[_ctype], ffi.sizeof (ffi.typeof (_ctype)) }
		return _self[_ctype]
	end
})

--
-- Сформировать ключ по заданному индексу для записи, которая представлена
-- таблицей с целочисленными индексами. Все поля ключа будут представлены
-- строками
--
-- В принципе данная функция работает для любых таблиц с целочисленными
-- индексами включая таблицы const tuple с любой базой. Однако если база
-- для таблицы определена то она должна совпадать с базой индекса
--
local function tuple2key (_t, _ix)
	assert (type (_t) == "table")
	assert (_ix ~= nil)
	assert ((_t.__base == nil) or (_t.__base == _ix.__base))

	--
	-- База для определения индекса поля записи
	--
	local base = (_t.__base or 1) - _ix.__base

	--
	-- Собранный ключ записи
	--
	local key = {}

	--
	-- Частый случай одного поля обрабатываем без цикла для скорости
	--
	if (#_ix.__field_indexes == 1) then
		table.insert (key, _t[_ix.__field_indexes[1] + base])

	--
	-- Иначе используем цикл
	--
	else
		--
		-- По всем индексируемым полям в порядке перечисления в индексе
		--
		for _, fx in ipairs (_ix.__field_indexes) do
			table.insert (key, _t[fx + base])
		end
	end

	return key
end

--
-- Операции с таблицей с числовыми индексами как с записью
--
-- Таблица должна быть проиндексирована числами. Размер таблицы, возвращаемый
-- оператором # считается cardinality соответствующей записи.
--
-- Если необходимо задать часть полей равными NULL, то используются строки с
-- нулевой длиной. Значениями таблицы могут быть любые типы, которые могут
-- храниться в таблицах Box. Если необходимо передать в качестве полей записи
-- произвольные данные в бинарном формате, то они должны быть представлены
-- как строки
--
-- На текущий момент между записью в табличной форме и записью в виде блока
-- данных осталось одно существенное различие. При получении значения поля
-- с помощью оператора [] табличная запись возвращает данные с тем типом,
-- который использовался при их занесении в таблицу. Запись в виде блока
-- данных всегда возвращает в этом случае string. К сожалению сделать по
-- другому нельзя так как в самой записи никакой информации о типах полей
-- не содержится. Более того для полей, которые не участвуют в каком либо
-- индексе вообще нигде нет никакой информации о типе поля
--
local __tuple_table_op = {
	--
	-- Двоичное представление записи вместе с заголовком не поддерживается
	-- для записей в виде таблиц так как они не являются tnt-объектами
	--
	-- Работает только для записей, обёрнутых в структуру tnt_object
	--
	raw_tuple = function (_self)
		error ("raw_tuple method is not supported for table as tuple")
	end,

	--
	-- Указатель на поле записи во внутреннем представлении не поддерживается
	-- для записей в виде таблиц, так как для них отсутствует указатель на
	-- начало данных (data)
	--
	raw_field = function (_self, _c, _f)
		error ("raw_field method is not supported for table as tuple")
	end,

	--
	-- Указатель на поле и его длина
	--
	ptrfield = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u8_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (u8_t)
		elseif ffi.istype (u16_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (u16_t)
		elseif ffi.istype (u32_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (u32_t)
		elseif ffi.istype (u64_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (u64_t)
		elseif ffi.istype (i8_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (i8_t)
		elseif ffi.istype (i16_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (i16_t)
		elseif ffi.istype (i32_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (i32_t)
		elseif ffi.istype (i64_t, v) then
			return ffi.cast (u8p_t, v), ffi.sizeof (i64_t)
		elseif type (v) == "string" then
			return ffi.cast (u8p_t, v), #v
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Метод field не поддерживается для записей в виде таблиц, так как
	-- для них отсутствует указатель на начало данных (data)
	--
	field = function (_self, _i)
		error ("field method is not supported for table as tuple")
	end,

	--
	-- Поле в виде бинарной строки
	--
	strfield = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u8_t, v) then
			return string.tou8 (v)
		elseif ffi.istype (u16_t, v) then
			return string.tou16 (v)
		elseif ffi.istype (u32_t, v) then
			return string.tou32 (v)
		elseif ffi.istype (u64_t, v) then
			return string.tou64 (v)
		elseif ffi.istype (i8_t, v) then
			return string.toi8 (v)
		elseif ffi.istype (i16_t, v) then
			return string.toi16 (v)
		elseif ffi.istype (i32_t, v) then
			return string.toi32 (v)
		elseif ffi.istype (i64_t, v) then
			return string.toi64 (v)
		elseif type (v) == "string" then
			return v
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 8-битного поля в виде числа (тип number)
	--
	u8field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u8_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (u8_t) then
				error ("field size not equal to " .. ffi.sizeof (u8_t))
			end

			return ffi.cast (u8p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 16-битного поля в виде числа (тип number)
	--
	u16field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u16_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (u16_t) then
				error ("field size not equal to " .. ffi.sizeof (u16_t))
			end

			return ffi.cast (u16p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 32-битного поля в виде числа (тип number)
	--
	u32field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u32_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (u32_t) then
				error ("field size not equal to " .. ffi.sizeof (u32_t))
			end

			return ffi.cast (u32p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 64-битного поля в виде CDATA
	--
	u64field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u64_t, v) then
			return v
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (u64_t) then
				error ("field size not equal to " .. ffi.sizeof (u64_t))
			end

			return ffi.cast (u64p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 8-битного поля со знаком в виде числа (тип number)
	--
	i8field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (i8_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (i8_t) then
				error ("field size not equal to " .. ffi.sizeof (i8_t))
			end

			return ffi.cast (i8p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 16-битного поля со знаком в виде числа (тип number)
	--
	i16field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (i16_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (i16_t) then
				error ("field size not equal to " .. ffi.sizeof (i16_t))
			end

			return ffi.cast (i16p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 32-битного поля со знаком в виде числа (тип number)
	--
	i32field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (i32_t, v) then
			return tonumber (v)
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (i32_t) then
				error ("field size not equal to " .. ffi.sizeof (i32_t))
			end

			return ffi.cast (i32p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение 64-битного поля со знаком в виде CDATA
	--
	i64field = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (i64_t, v) then
			return v
		elseif type (v) == "string" then
			if #v ~= ffi.sizeof (i64_t) then
				error ("field size not equal to " .. ffi.sizeof (i64_t))
			end

			return ffi.cast (i64p_t, v)[0]
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Значение числового поля в виде числа LUA
	--
	-- ВНИМАНИЕ!!! Все поля интерпретируются как целые числа и возвращаются как
	--             тип number кроме 64-х битных полей, которые возвращаются как
	--             CDATA без преобразования. При преобразовании полей типа
	--             string они интерпретируются как беззнаковые целые числа
	--
	numfield = function (_self, _i)
		local v = _self[_i]

		if ffi.istype (u8_t, v) then
			return tonumber (v)
		elseif ffi.istype (u16_t, v) then
			return tonumber (v)
		elseif ffi.istype (u32_t, v) then
			return tonumber (v)
		elseif ffi.istype (u64_t, v) then
			return v
		elseif ffi.istype (i8_t, v) then
			return tonumber (v)
		elseif ffi.istype (i16_t, v) then
			return tonumber (v)
		elseif ffi.istype (i32_t, v) then
			return tonumber (v)
		elseif ffi.istype (i64_t, v) then
			return v
		elseif type (v) == "string" then
			if #v == ffi.sizeof (u8_t) then
				return ffi.cast (u8p_t, v)[0]
			elseif #v == ffi.sizeof (u16_t) then
				return ffi.cast (u16p_t, v)[0]
			elseif #v == ffi.sizeof (u32_t) then
				return ffi.cast (u32p_t, v)[0]
			elseif #v == ffi.sizeof (u64_t) then
				return ffi.cast (u64p_t, v)[0]
			else
				error ("field size not equal to " ..
							ffi.sizeof (u8_t) .. ", " ..
							ffi.sizeof (u16_t) .. ", " ..
							ffi.sizeof (u32_t) .. " or " ..
							ffi.sizeof (u64_t))
			end
		else
			error ("not allowed datatype " .. type (v))
		end
	end,

	--
	-- Представить поле как массив из элементов типа _ctype
	--
	arrfield = function (_self, _i, _ctype)
		local ctinfo = datacast_type_cache[_ctype]
		local v = _self:strfield (_i)
		if #v%ctinfo[2] ~= 0 then
			error ("bad field size " .. #v)
		end

		local p = ffi.cast (ctinfo[1], v)
		return safeptr (v, p, #v/ctinfo[2])
	end,

	--
	-- Преобразовать заданную _offt, _len область данных в заданный в
	-- _ctype тип
	--
	-- К записям типа таблица данный метод неприменим
	--
	datacast = function (_self, _ctype, _offt, _len)
		error ("datacast method is not supported for table as tuple")
	end,

	--
	-- Привязать время жизни версии записи к времени жизни LUA переменной,
	-- которая представляет данную версию записи
	--
	-- Записи типа таблица уже имеют время жизни равной времени жизни LUA
	-- переменной, поэтому данный метод ничего не делает
	--
	make_long_living = function (_self)
	end,

	--
	-- Вернуть поля записи как стандарную LUA таблицу проиндексированных в
	-- диапазоне [1, _self.cardinality] строк, каждая из которых представляет
	-- собой внутреннее представление поля по порядку их следования в записи
	--
	to_string_array = function (_self)
		local arr = {}

		for i = 1, #_self do
			table.insert (arr, _self:strfield (i))
		end

		return arr
	end,

	--
	-- Ключ для записи
	--
	key = tuple2key,

	--
	-- Вывести таблицу как запись в буфер и вернуть указатель на его
	-- начало в виде записи
	--
	tobuf = function (_self, _buf)
		assert (ffi.istype (tbf.tbuf_t, _buf))

		--
		-- Добавляем в буфер место под заголовок записи и получаем указатель
		-- на него
		--
		local tuple = ffi.cast (box_tuple_ptr_t, _buf:need (ffi.sizeof (box_tuple_t)))

		--
		-- Заполняем параметры заголовка. bsize сейчас используем для
		-- запоминания текущей позиции в буфере, чтобы потом вычислить
		-- реальный размер данных
		--
		tuple.cardinality = #_self
		tuple.bsize       = _buf:len ()

		--
		-- Формируем поля записи. В процессе этого память в буфере может
		-- перераспределиться и переменная tuple окажется невалидной
		--
		for i = 1, #_self do
			_buf:field_raw (_self:ptrfield (i))
		end

		--
		-- Снова получаем указатель на запись, так как память в буфере при
		-- упаковке полей могла перераспределиться
		--
		tuple = ffi.cast (box_tuple_ptr_t, _buf.ptr)

		--
		-- Устанавливаем реальный размер данных записи
		--
		tuple.bsize = _buf:len () - tuple.bsize

		--
		-- Возвращаем указатель на начало записи
		--
		return tuple
	end,

	--
	-- Вывести таблицу как запись в выходной буфер
	--
	-- ВНИМАНИЕ!!! Запись в данном случае не обязательно представляет собой
	--             непрерывную область памяти. Безопасно обращаться можно
	--             только к полям заголовка
	--
	towbuf = function (_self, _wbuf)
		assert (ffi.istype (net.wbuf_t, _wbuf))

		local tuple       = ffi.cast (box_tuple_ptr_t, _wbuf:add_alloc (ffi.sizeof (box_tuple_t)))
		tuple.cardinality = #_self

		tuple.bsize = _wbuf.bytes
		for i = 1, #_self do
			_wbuf:add_field (_self:ptrfield (i))
		end
		tuple.bsize = _wbuf.bytes - tuple.bsize

		return tuple
	end,

	--
	-- Представить запись как набор cardinality, data, bsize для возможной
	-- передачи в функцию new
	--
	-- Данная функция используется очень редко, поэтому предпочитаем надёжность
	-- скорости и не возвращаем память, ссылающуюся на буфер, которая может
	-- быть перезаписана при следующем вызове данной функции. Таким образом
	-- возвращаемые данные можно безопасно сохранять для дальнейшего
	-- использования
	--
	tuple = function (_self)
		dtb:reset ()

		--
		-- Копируем данные из буфера в блок памяти под управлением LUA,
		-- так как буфер может быть перезаписан
		--
		local tuple = _self:tobuf (dtb)
		local data  = ffi.new ('char[?]', tuple.bsize)
		ffi.copy (data, tuple.data, tuple.bsize)

		return tuple.cardinality, data, tuple.bsize
	end
}

--
-- Мета-таблица работы с таблицами как записями
--
-- Записи такого типа можно свободно модифицировать и менять.
--
local __tuple_table_mt = {
	__index = __tuple_table_op
}

--
-- Преобразовать таблицу или заданный набор параметров в запись
--
-- На вход должна подаваться таблица с числовыми индексами или просто
-- список параметров
--
function __M.tuple (...)
	local first = select (1, ...)

	if (select ('#', ...) > 1) or (type (first) ~= "table") then
		return setmetatable ({...}, __tuple_table_mt)
	end

	if (first == nil) or getmetatable (first) then
		error ("can't mark as tuple nil value or table with metatable")
	end

	return setmetatable (first, __tuple_table_mt)
end

--
-- Функция преобразования tnt_object в указатель на запись
--
local function __tuple (_o)
	assert (_o ~= nil)

	--
	-- Получаем указатель на внутренние данные записи (после
	-- struct tnt_object) с преобразованием к нужному типу
	--
	local tuple = nil
	if (ffi.C.object_type (_o) == ffi.C.BOX_TUPLE) then
		tuple = ffi.cast (box_tuple_ptr_t, _o + 1)
	elseif (ffi.C.object_type (_o) == ffi.C.BOX_SMALL_TUPLE) then
		tuple = ffi.cast (box_small_tuple_ptr_t, _o + 1)
	else
		error ("unknown tuple type " .. ffi.C.object_type (_o))
	end

	return tuple
end

--
-- Таблица методов для работы с записью в виде константного блока данных
--
local __tuple_const_op = {
	--
	-- Двоичное представление записи вместе с заголовком
	--
	-- Работает только для записей, обёрнутых в структуру tnt_object
	--
	raw_tuple = function (_self)
		return __tuple (_self.__obj)
	end,

	--
	-- Указатель на поле записи во внутреннем представлении начиная с
	-- закодированного в поле размера области данных
	--
	-- Возвращает пару {"указатель на начало области памяти поля", "размер
	-- области памяти"} для возможности передачи сразу в add_dup буфера для
	-- отправки выбранного поля сразу без промежуточных декодирований,
	-- кодирований и распределения в памяти
	--
	-- Если задано поле _f то отсчёт полей начинается с него. _c задаёт
	-- количество полей, начиная с _f, где начинается нужное поле. _c это
	-- не индекс поля в записи, в счётчик!!!
	--
	raw_field = function (_self, _c, _f)
		assert (_self.data ~= nil)

		if _c == nil then
			_c = 0
		end

		local fld = ffi.C.luaT_tuple_field (_self.bsize, _self.cardinality,
											_self.data, _c, _f)
		local len = ffi.C.luaT_tuple_field_size (fld)

		return fld, len
	end,

	--
	-- Указатель на поле и его длина
	--
	-- В отличии от raw_field возвращается указатель на данные поля и длина
	-- этих данных. Указатель на данные возвращаем как указатель на u8, чтобы
	-- можно было выполнять арифметические действия с указателем
	--
	ptrfield = function (_self, _i)
		assert (_self.data)

		_i = tonumber (_i)
		if _i == nil then
			error ("index of field must be given as a number")
		end

		local fld = ffi.C.luaT_tuple_field (_self.bsize, _self.cardinality,
											_self.data, _i - _self.__base, nil)

		local data = ffi.C.luaT_tuple_field_data (fld)
		local len  = ffi.C.luaT_tuple_field_len (fld)
		return ffi.cast (u8p_t, data), len
	end,

	--
	-- Длина поля и смещение в байтах относительно начала данных (data)
	--
	-- Данный метод реализован больше для совместимости. В новых приложениях
	-- рекомендуется использовать ptrfield, который сразу возвращает указатель
	-- на данные
	--
	field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		--
		-- Пересчитываем указатель на данные в смещение относительно начала
		-- data
		--
		return len, data - _self.data
	end,

	--
	-- Внутреннее представление поля с заданным индексом в виде бинарной
	-- строки
	--
	-- Поле сразу кэшируется под заданным индексом, чтобы не распределять
	-- под него память каждый раз
	--
	strfield = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		--
		-- Кэшируем поле как элемент таблицы с соответствующим индексом
		--
		_self[_i] = ffi.string (data, len)

		--
		-- Возвращаем закэшированный элемент. В дальнейшем мы сюда для этого
		-- индекса больше не попадём, так как всё время будет возвращаться
		-- закэшированный элемент. Это логика самого LUA
		--
		return _self[_i]
	end,

	--
	-- Значение 8-битного поля в виде числа (тип number)
	--
	u8field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (u8_t) then
			error ("field size not equal to " .. ffi.sizeof (u8_t))
		end

		return ffi.cast (u8p_t, data)[0]
	end,

	--
	-- Значение 16-битного поля в виде числа (тип number)
	--
	u16field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (u16_t) then
			error ("field size not equal to " .. ffi.sizeof (u16_t))
		end

		return ffi.cast (u16p_t, data)[0]
	end,

	--
	-- Значение 32-битного поля в виде числа (тип number)
	--
	u32field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (u32_t) then
			error ("field size not equal to " .. ffi.sizeof (u32_t))
		end

		return ffi.cast (u32p_t, data)[0]
	end,

	--
	-- Значение 64-битного поля в виде CDATA
	--
	u64field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (u64_t) then
			error ("field size not equal to " .. ffi.sizeof (u64_t))
		end

		return ffi.cast (u64p_t, data)[0]
	end,

	--
	-- Значение 8-битного поля со знаком в виде числа (тип number)
	--
	i8field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (i8_t) then
			error ("field size not equal to " .. ffi.sizeof (i8_t))
		end

		return ffi.cast (i8p_t, data)[0]
	end,

	--
	-- Значение 16-битного поля со знаком в виде числа (тип number)
	--
	i16field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (i16_t) then
			error ("field size not equal to " .. ffi.sizeof (i16_t))
		end

		return ffi.cast (i16p_t, data)[0]
	end,

	--
	-- Значение 32-битного поля со знаком в виде числа (тип number)
	--
	i32field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (i32_t) then
			error ("field size not equal to " .. ffi.sizeof (i32_t))
		end

		return ffi.cast (i32p_t, data)[0]
	end,

	--
	-- Значение 64-битного поля со знаком в виде CDATA
	--
	i64field = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len ~= ffi.sizeof (i64_t) then
			error ("field size not equal to " .. ffi.sizeof (i64_t))
		end

		return ffi.cast (i64p_t, data)[0]
	end,

	--
	-- Значение числового поля в виде числа LUA
	--
	-- ВНИМАНИЕ!!! Все поля интерпретируются как беззнаковые целые числа и
	--             возвращаются как тип number кроме 64-х битных полей, которые
	--             возвращаются как CDATA без преобразования
	--
	numfield = function (_self, _i)
		local data, len = _self:ptrfield (_i)

		if len == ffi.sizeof (u8_t) then
			return ffi.cast (u8p_t, data)[0]
		elseif len == ffi.sizeof (u16_t) then
			return ffi.cast (u16p_t, data)[0]
		elseif len == ffi.sizeof (u32_t) then
			return ffi.cast (u32p_t, data)[0]
		elseif len == ffi.sizeof (u64_t) then
			return ffi.cast (u64p_t, data)[0]
		else
			error ("field size not equal to " ..
						ffi.sizeof (u8_t) .. ", " ..
						ffi.sizeof (u16_t) .. ", " ..
						ffi.sizeof (u32_t) .. " or " ..
						ffi.sizeof (u64_t))
		end
	end,

	--
	-- Представить поле как массив из элементов типа _ctype
	--
	-- Для не _long_living записей массив будет жить до завершения транзакции.
	-- Если необходимо сохранить массив дольше, то нужно сделать запись вне
	-- транзакции методом make_long_living. После этого массив будет жить
	-- пока существует хотя бы одна ссылка на него, включая переменные,
	-- которые были возвращены данным методом
	--
	arrfield = function (_self, _i, _ctype)
		local ctinfo = datacast_type_cache[_ctype]

		local data, len = _self:ptrfield (_i)
		if (len == 0) or (len%ctinfo[2] ~= 0) then
			error ("bad field size " .. len)
		end

		local p = ffi.cast (ctinfo[1], data)
		return safeptr (_self, p, len/ctinfo[2])
	end,

	--
	-- Преобразовать заданную _offt, _len область данных в заданный в
	-- _ctype тип
	--
	-- _len учитывается только если задан тип string, в остальных случаях
	-- реальная длина определяется типом данных и _len можно не задавать.
	-- Если _len не задан для типа "string" то вернётся строка от заданного
	-- смещения и до конца записи
	--
	datacast = function (_self, _ctype, _offt, _len)
		_offt = tonumber (_offt)
		if _offt == nil then
			_offt = 0
		end
		if _offt < 0 then
			error ("out of bounds")
		end

		--
		-- Использование буфера гарантирует невыход за границы памяти
		--
		local b = tbf.ronew (_self.data, _self.bsize)

		--
		-- Пропускаем все данные до заданного смещения
		--
		b:skip (_offt)

		--
		-- Для строки возвращаем саму строку и её длину
		--
		if _ctype == "string" then
			local s = b:read_string (_len)
			return s, #s
		end

		--
		-- Для типа varint32 возвращаем смещение от начала области данных
		-- записи до начала данных после "varint32" и значение "varint32".
		-- То есть возвращаем "указатель" на поле данных и его длину
		--
		-- ВНИМАНИЕ!!! Здесь сначала возвращается длина, а уже затем смещение.
		--             Это так и нужно для совместимости с предыдущими версиями
		--             кода
		--
		if _ctype == "varint32" then
			local v = b:read_varint32 ()
			local n = b.ptr - _self.data
			return v, n
		end

		--
		-- Для всех остальных типов возвращаем значение соответствующего поля,
		-- извлечённое из записи преобразованное к заданному типу и размер типа
		--
		local ctinfo = datacast_type_cache[_ctype]
		if ctinfo[2] > b:len () then
			error ("out of bounds")
		end
		return ffi.cast (ctinfo[1], b.ptr)[0], ctinfo[2]
	end,

	--
	-- Привязать время жизни версии записи к времени жизни LUA переменной,
	-- которая представляет данную версию записи
	--
	-- При обычной работе с записями предполагается, что LUA переменные,
	-- которые связаны с записями, используются только в рамках транзакции
	-- и после её завершения к ним обращения уже не будет. Поэтому нет
	-- необходимости в гарантии, что запись будет жива пока жива LUA
	-- переменная
	--
	-- Однако иногда необходимо, чтобы версия записи жила до тех пор, пока
	-- живёт ссылающаяся на неё LUA переменная даже если данная версия записи
	-- уже удалена из всех таблиц. Тогда нужно использовать данный метод
	--
	-- Функция работает только с записями, для которых установлено поле
	-- __obj и не установлен флаг __long_living. То есть повторные вызовы
	-- данного метода и его вызовы для записей, созданных без исходного
	-- объекта полностью безопасны
	--
	make_long_living = function (_self)
		--
		-- Если версия записи ещё не привязана к данной LUA переменной
		--
		if (_self.__obj ~= nil) and not _self.__long_living then
			--
			-- Указатель на заголовок записи
			--
			local tuple = _self:raw_tuple ()

			--
			-- Для записей с подсчётом ссылок захватываем собственную ссылку и
			-- настраиваем сборщик мусора LUA для её освобождения при удалении
			-- данной переменной
			--
			if ffi.istype (box_tuple_ptr_t, tuple) then
				ffi.C.object_incr_ref_lua (_self.__obj)
				ffi.gc (_self.__obj, ffi.C.object_decr_ref_lua)
			--
			-- Для записей без подсчёта ссылок делаем копию в памяти под
			-- управлением LUA. Здесь ffi.new гарантирует, что память под
			-- запись будет удалена после исчезновения последней ссылки
			-- на неё
			--
			-- Необходимо держать отдельно то, что вернул ffi.new, так как
			-- ffi.cast возвращает сырой указатель а не ссылку
			--
			elseif ffi.istype (box_small_tuple_ptr_t, tuple) then
				local size  = ffi.sizeof (object_t) + ffi.sizeof (box_small_tuple_t) + _self.bsize
				_self.__clone = ffi.new ('char[?]', size)
				ffi.copy (_self.__clone, _self.__obj, size)
				_self.__obj = ffi.cast (object_ptr_t, _self.__clone)
				_self.data  = ffi.cast (box_small_tuple_ptr_t, _self.__obj + 1).data
			--
			-- Для контроля проверяем оба варианта, не ленимся
			--
			else
				error ("unknown tuple type")
			end

			--
			-- Отмечаем что версия записи привязана к переменной LUA для
			-- игнорирования последующих вызовов make_long_living
			--
			_self.__long_living = true
		end
	end,

	--
	-- Вернуть поля записи как стандарную LUA таблицу проиндексированных в
	-- диапазоне [1, _self.cardinality] строк, каждая из которых представляет
	-- собой внутреннее представление поля по порядку их следования в записи
	--
	to_string_array = function (_self)
		local arr = {}

		local base = 1 - _self.__base
		for i = 1, _self.cardinality do
			table.insert (arr, _self:strfield (i - base))
		end

		return arr
	end,

	--
	-- Ключ для записи
	--
	key = tuple2key,

	--
	-- Добавить запись в буфер
	--
	tobuf = function (_self, _buf)
		assert (_self.data)
		assert (ffi.istype (tbf.tbuf_t, _buf))

		local tuple = ffi.cast (box_tuple_ptr_t, _buf:need (ffi.sizeof (box_tuple_t) + _self.bsize))
		tuple.bsize       = _self.bsize
		tuple.cardinality = _self.cardinality
		_buf:raw (_self.data, _self.bsize)

		--
		-- Здесь можно вернуть tuple, так как память в буфере заранее
		-- зарезервирована так, чтобы он не перераспределялся
		--
		return tuple
	end,

	--
	-- Добавить запись в выходной буфер
	--
	towbuf = function (_self, _wbuf)
		assert (_self.data)
		assert (ffi.istype (net.wbuf_t, _wbuf))

		local tuple = nil

		if (_self.__obj) then
			tuple = ffi.cast (box_tuple_ptr_t, ffi.C.net_wbuf_add_tuple (_wbuf, _self.__obj))
		else
			tuple = ffi.cast (box_tuple_ptr_t, _wbuf:add_alloc (ffi.sizeof (box_tuple_t)))
			tuple.bsize       = _self.bsize
			tuple.cardinality = _self.cardinality
			_wbuf:add_dup (_self.data, _self.bsize)
		end

		return tuple
	end,

	--
	-- Представить запись как набор cardinality, data, bsize
	--
	-- Аналогично реализации для таблицы предпочитаем надёжность скорости
	--
	tuple = function (_self)
		--
		-- Копируем данные из записи в блок памяти под управлением LUA,
		-- так как запись может быть удалена
		--
		local data = ffi.new ('char[?]', _self.bsize)
		ffi.copy (data, _self.data, _self.bsize)

		return _self.cardinality, data, _self.bsize
	end
}

--
-- Получение следующего поля записи
--
local function __tuple_const_next (_t, _i)
	if _i == nil then
		return _t.__base, _t[_t.__base]
	end
	if _i < (_t.cardinality + _t.__base) then
		return _i + 1, _t[_i + 1]
	end

	return nil
end

--
-- Определяем список методов для работы с записью в виде константного блока
-- данных
--
local __tuple_const_mt = {
	--
	-- В случае целочисленного индекса возвращаем внутреннее представление
	-- поля как строку (с кэшированием значения для ускорения последующих
	-- вызовов)
	--
	-- В случае строкового индекса возвращается соответствующий метод из
	-- таблицы __tuple_const_op
	--
	__index = function (_self, _key)
		if type (_key) == "number" then
			return _self:strfield (_key)
		else
			return __tuple_const_op[_key]
		end
	end,

	--
	-- Универсальный итератор по полям записи
	--
	__ipairs = function (_self)
		return __tuple_const_next, _self
	end,

	--
	-- Работает как #v только при включенном -DLUAJIT_ENABLE_LUA52COMPAT
	--
	__len = function (_self)
		return _self.cardinality
	end,

	--
	-- Преобразование записи в строковое представление
	--
	__tostring = function (_self)
		return tostring (_self.__obj and _self:raw_tuple () or _self.data)
	end
}

--
-- Функция преобразования tnt_object в LUA-переменную записи
--
-- Данная функция не копирует запись и не захватывает ссылку на неё, а
-- работает с той память, которую ей передали. Поэтому надо внимательно
-- следить за тем, чтобы запись существовала всё время, пока данная
-- переменная используется. Если необходимо сохранить данную переменную
-- на более длительное время, то следует воспользоваться функцие
-- make_long_living
--
function __M.object (_o, _base)
	if _o == nil then
		return nil
	end

	--
	-- На вход поступает нетипизированный указатель, преобразуем его
	-- в указатель на тип
	--
	local o = ffi.cast (object_ptr_t, _o)

	--
	-- Получаем указатель на внутренние данные записи (после struct tnt_object)
	-- с преобразованием к нужному типу
	--
	local tuple = __tuple (o)

	--
	-- Возвращаем переменную LUA, через которую удобно работать с записью
	--
	return setmetatable ({
							__obj       = o,
							__base      = _base or 0,
							bsize       = tuple.bsize,
							cardinality = tuple.cardinality,
							data        = tuple.data
						 },  __tuple_const_mt)
end

--
-- Создать LUA-переменную, описывающую новую запись, заданную количеством
-- полей, блоком данных и его размером
--
function __M.new (_cardinality, _data, _bsize, _base)
	return setmetatable ({
							__base      = _base or 0,
							bsize       = _bsize,
							cardinality = _cardinality,
							data        = _data
						 }, __tuple_const_mt)
end

--
-- Получить данные записи из объекта
--
function __M.ctuple (_obj)
	assert ((_obj ~= nil) and (_obj.__obj ~= nil))

	return _obj:raw_tuple ()
end

--
-- Проверка типа данных
--
function __M.isTuple (_v)
	return (type (_v) == "table") and
				((getmetatable (_v) == __tuple_const_mt) or
				 (getmetatable (_v) == __tuple_table_mt))
end

--
-- Возвращаем определения модуля как результат require
--
return __M
