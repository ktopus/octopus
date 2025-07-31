--
-- Модуль для работы с индексами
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
-- Дополнительные C-определения
--
ffi.cdef[[
	struct Index;

	//
	// Общие методы для всех типов индексов
	//
	const struct index_conf* luaO_index_conf (const struct Index* _ix);
	struct index_node* luaO_index_searchpattern (const struct Index* _ix);
	struct tnt_object* luaO_index_find_node (const struct Index* _ix, const struct index_node* _node);
	u32 luaO_index_size (const struct Index* _ix);
	u32 luaO_index_slots (const struct Index* _ix);
	struct tnt_object* luaO_index_iterator_next (const struct Index* _ix);
	void luaO_index_iterator_init (const struct Index* _ix);
	void luaO_index_iterator_init_with_node (const struct Index* _ix, const struct index_node* _n);
	void luaO_index_iterator_init_with_object (const struct Index* _ix, struct tnt_object* _o);

	//
	// Дополнительные методы для HASH-индексов
	//
	struct tnt_object* luaO_index_get (const struct Index* _ix, u32 _i);
	u32 luaO_index_cur_iter (const struct Index* _ix);
	void luaO_index_iterator_init_pos (const struct Index* _ix, u32 _i);

	//
	// Дополнительные методы для Tree-индексов
	//
	void luaO_index_iterator_init_with_direction (const struct Index* _ix, enum iterator_direction _d);
	void luaO_index_iterator_init_with_node_direction (const struct Index* _ix, const struct index_node* _n, enum iterator_direction _d);
	void luaO_index_iterator_init_with_object_direction (const struct Index* _ix, struct tnt_object* _o, enum iterator_direction _d);

	//
	// Дополнительные методы для PosTree-индексов
	//
	u32 luaO_index_position_with_node (const struct Index* _ix, const struct index_node* _n);
	u32 luaO_index_position_with_object (const struct Index* _ix, struct tnt_object* _o);
]]

--
-- Указатель на поле ключа
--
local index_field_ptr_t = ffi.typeof ("union index_field*")

--
-- Универсальный указатель для записи количества полей ключа в виде
-- указателя на объект
--
local void_ptr_t = ffi.typeof ("void*")

--
-- Для преобразования перечислений в целые числа
--
local int_t = ffi.typeof ("int")

--
-- Таблица преобразований направлений итерирования
--
local directions = setmetatable ({
		forward  = int_t (ffi.C.iterator_forward),
		backward = int_t (ffi.C.iterator_backward),
	}, {
		__index = function (_self)
			return int_t (ffi.C.iterator_forward)
		end
	})

--
-- Упаковать заданное значение _v для типа поля _type начиная с заданной
-- позиции _offt в ключ _node. При необходимости и возможности выполняется
-- преобразование значения _v к нужному типу
--
local function packfield (_node, _type, _offt, _v)
	assert (_node ~= nil)

	--
	-- Указатель на поле в ключе
	--
	local f = ffi.cast (index_field_ptr_t, _node.bytes + _offt)

	--
	-- В зависимости от типа поля упаковываем значение
	--
	if _type == ffi.C.STRING then
		if type (_v) ~= "string" then
			error ("not allowed data type " .. type (_v))
		end

		ffi.C.set_str_field (f, #_v, _v)
	elseif _type == ffi.C.SNUM64 then
		if type (_v) == "string" then
			_v = _v:geti64 ()
		end
		f.i64 = _v
	elseif _type == ffi.C.UNUM64 then
		if type (_v) == "string" then
			_v = _v:getu64 ()
		end
		f.u64 = _v
	elseif _type == ffi.C.SNUM32 then
		if type (_v) == "string" then
			_v = _v:geti32 ()
		end
		f.i32 = _v
	elseif _type == ffi.C.UNUM32 then
		if type (_v) == "string" then
			_v = _v:getu32 ()
		end
		f.u32 = _v
	elseif _type == ffi.C.SNUM16 then
		if type (_v) == "string" then
			_v = _v:geti16 ()
		end
		f.i32 = _v
	elseif _type == ffi.C.UNUM16 then
		if type (_v) == "string" then
			_v = _v:getu16 ()
		end
		f.u32 = _v
	elseif _type == ffi.C.SNUM8 then
		if type (_v) == "string" then
			_v = _v:geti8 ()
		end
		f.i32 = _v
	elseif _type == ffi.C.UNUM8 then
		if type (_v) == "string" then
			_v = _v:getu8 ()
		end
		f.u32 = _v
	else
		error ("unknown field type " .. _type)
	end
end

--
-- Сгенерировать ключ из списка параметров для передачи в функции индекса в
-- соответствии с конфигурацией индекса в заданном буфере
--
-- В интерфейсе BasicIndex имеется вспомогательная функция iterator_init_with_key,
-- которая генерирует ключ из буфера и cardinality, но пользоваться ей из LUA не
-- очень удобно, так как всё равно нужно упаковывать поля в соответствии с типами
-- полей индекса, но при этом добавляется этап перепаковки. Сейчас же мы сразу
-- пакуем данные во внутренний поисковый буфер индекса и для ряда индексов не
-- нужно даже копировать сгенерированный ключ во внутренний буфер, что даёт
-- максимальный выигрыш по скорости
--
local function packnode (_node, _ixconf, ...)
	assert (_node)
	assert (_ixconf)

	--
	-- Число полей ключа
	--
	local kcount = select ('#', ...)
	if kcount == 0 then
		error ("empty key")
	elseif kcount > _ixconf.cardinality then
		error ("number of keys " .. kcount .. " more than index cardinality "
				.. _ixconf.cardinality)
	end

	--
	-- Упаковываем в буфер число полей ключа
	--
	_node.obj = ffi.cast (void_ptr_t, kcount)

	--
	-- Упаковываем заданные значения в буфер в соответствии с их типами
	-- и позицией в порядке перечисления
	--
	for i = 1, kcount do
		local v = select (i, ...)
		if v == nil then
			error ("key value [" .. i .. "] is nil")
		end

		packfield (_node, _ixconf.field[i - 1].type, _ixconf.field[i - 1].offset, v)
	end

	--
	-- Возвращаем буфер
	--
	return _node
end

--
-- Следующий объект индекса
--
local function __next (_ix)
	assert (_ix)

	local p = nil
	local o = nil

	repeat
		p = ffi.C.luaO_index_iterator_next (_ix.__ptr)
		o = _ix.__object (_ix.__visible (p, _ix.__ptr), _ix.__base)
	until (o ~= nil) or (p == nil)

	return o
end

--
-- Смещение до заданной позиции в индексе в порядке итерирования. Возвращает
-- пару {функция итерирования, состояние} поэтому может быть использована там,
-- где используется метод index:iter, как промежуточная функция, смещающая
-- итератор к заданной позиции
--
-- Пример использования:
--     local idx = require ("index")
--     index = ...
--     key   = ...
--     for t in idx.offset (1000, index:iter (key)) do
--         ...
--     end
--
-- Используем прямой вызов luaO_index_iterator_next, а не переданную функцию
-- _nxt чтобы не создавать каждый раз LUA переменную, поэтому данная функция
-- работает быстрее чем итерирование по индексу только средствами LUA
--
function __M.offset (_off, _nxt, _ix)
	assert (_nxt == __next)
	assert (_ix)

	local o = nil
	while _off > 0 do
		local o = ffi.C.luaO_index_iterator_next (_ix.__ptr)
		if o == nil then
			break
		end
		if _ix.__visible (o, _ix.__ptr) then
			_off = _off - 1
		end
	end

	return _nxt, _ix
end

--
-- Первый объект индекса в порядке итерирования
--
-- Пример использования:
--     local idx = require ("index")
--     local index = ...
--     local key   = ...
--
--     local t = idx.first (index:iter (key))
--
-- Можно использовать совместно и с __M.offset:
--     local t = idx.first (idx.offset (1000, index:iter (key)))
--
function __M.first (_nxt, _ix)
	assert (_nxt)
	assert (_ix)

	return _nxt (_ix)
end

--
-- Общие методы для всех типов индексов
--
local basic_mt = {
	__index = {
		--
		-- Итератор по индексу в "прямом" направлении начиная с заданного
		-- ключа
		--
		-- Для хэш-индексов итератор идёт в порядке слотов для объектов в
		-- индексе. Порядок объектов никак не определён и может произвольно
		-- меняться. Объекты с частично совпадающими ключами могут быть
		-- размещены по всему индексу
		--
		-- Для древовидных индексов порядок объектов определяется заданной
		-- при создании сортировкой и объекты с частично совпадающими ключами
		-- располагаются рядом
		--
		iter = function (_self, ...)
			--
			-- Если ключ не задан или первый элемент ключа nil
			--
			if (select ('#', ...) == 0) or (select (1, ...) == nil) then
				ffi.C.luaO_index_iterator_init (_self.__ptr)
			--
			-- Если ключ является таблицей, то это должен быть объект
			--
			elseif type (select (1, ...)) == "table" then
				local o = select (1, ...)
				assert (o.__obj)

				ffi.C.luaO_index_iterator_init_with_object (_self.__ptr, o.__obj)
			--
			-- Во всех остальных случаях рассматриваем параметры как список
			-- полей ключа
			--
			else
				ffi.C.luaO_index_iterator_init_with_node (_self.__ptr,
					packnode (_self.__searchpattern, _self.__conf, ...))
			end

			--
			-- Возвращаем функцию итерирования и индекс как состояние
			--
			return __next, _self
		end,

		--
		-- Найти объект, соответствующий заданному ключу
		--
		find = function (_self, ...)
			return _self.__object (
						_self.__visible (
							ffi.C.luaO_index_find_node (_self.__ptr,
								packnode (_self.__searchpattern, _self.__conf, ...)),
							_self.__ptr),
						_self.__base)
		end,

		--
		-- Первый объект в индексе с заданным ключём
		--
		first = function (_self, ...)
			return __M.first (_self:iter (...))
		end,

		--
		-- Количество объектов в индексе
		--
		size = function (_self)
			return tonumber (ffi.C.luaO_index_size (_self.__ptr))
		end,

		--
		-- Количество слотов в индексе
		--
		-- Семантика возвращаемого числа зависит от реализации индекса
		--
		slots = function (_self)
			return tonumber (ffi.C.luaO_index_slots (_self.__ptr))
		end
	},

	--
	-- Строковое представление индекса
	--
	__tostring = function (_self)
		return tostring (_self.__ptr)
	end
}

--
-- Дополнительные методы для хэш-индексов
--
local hash_mt = {
	__index = {
		--
		-- Объект в заданном слоте хэш-индекса
		--
		-- ВНИМАНИЕ!!! _i это не позиция объекта в индексе а именно слот!
		--
		get = function (_self, _i)
			local p = ffi.C.luaO_index_get (_self.__ptr, ffi.cast (u32_t, _i))
			if p == nil then
				return nil
			end

			return _self.__object (_self.__visible (p, _self.__ptr), _self.__base)
		end,

		--
		-- Текущая позиция итерирования по индексу
		--
		cur_iter = function (_self)
			return tonumber (ffi.cast (u32_t, ffi.C.luaO_index_cur_iter (_self.__ptr)))
		end,

		--
		-- Инициализация итерирования с заданной позиции
		--
		iter_from_pos = function (_self, _i)
			ffi.C.luaO_index_iterator_init_pos (_self.__ptr, ffi.cast (u32_t, _i or 0))
			return __next, _self
		end,

		--
		-- Строковое представление типа индекса
		--
		type = function (_self)
			return "HASH"
		end,
	},

	--
	-- Строковое представление индекса
	--
	__tostring = basic_mt.__tostring
}

--
-- Хэш-индекс является частным случаем индекса
--
setmetatable (hash_mt.__index, basic_mt)

--
-- Дополнительные методы для древовидных индексов
--
local tree_mt = {
	__index = {
		--
		-- Итератор для обхода древовидного индекса в заданном направлении
		-- начиная с заданного ключа
		--
		diter = function (_self, _d, ...)
			if type (_d) == "string" then
				_d = directions[_d]
			end

			if (select ('#', ...) == 0) or (select (1, ...) == nil) then
				ffi.C.luaO_index_iterator_init_with_direction (_self.__ptr, _d)
			elseif type (select (1, ...)) == "table" then
				local o = select (1, ...)
				assert (o.__obj)

				ffi.C.luaO_index_iterator_init_with_object_direction (_self.__ptr, o.__obj, _d)
			else
				ffi.C.luaO_index_iterator_init_with_node_direction (_self.__ptr,
					packnode (_self.__searchpattern, _self.__conf, ...), _d)
			end

			return __next, _self
		end,

		--
		-- Итератор по древовидному индексу в "обратном" направлении
		-- начиная с заданного ключа
		--
		riter = function (_self, ...)
			return _self:diter (int_t (ffi.C.iterator_backward), ...)
		end,

		--
		-- Строковое представление типа индекса
		--
		type = function (_self)
			return "TREE"
		end,
	},

	--
	-- Строковое представление индекса
	--
	__tostring = basic_mt.__tostring
}

--
-- Древовидный-индекс является частным случаем индекса
--
setmetatable (tree_mt.__index, basic_mt)

--
-- Дополнительные методы для PosTree-индексов
--
local postree_mt = {
	__index = {
		--
		-- Позиция объекта или первого объекта с заданным ключем в индексе
		--
		position = function (_self, _o, ...)
			assert ((type (_o) ~= "table") or _o.__obj)

			if type (_o) == "table" then
				return tonumber (ffi.C.luaO_index_position_with_object (_self.__ptr, _o.__obj))
			elseif _o ~= nil then
				return tonumber (ffi.C.luaO_index_position_with_node (_self.__ptr,
									packnode (_self.__searchpattern, _self.__conf, _o, ...)))
			else
				error ("bad call of postree:position")
			end
		end
	},

	--
	-- Строковое представление индекса
	--
	__tostring = basic_mt.__tostring
}

--
-- PosTree-индекс является частным случаем древовидного индекса
--
setmetatable (postree_mt.__index, tree_mt)

--
-- Список реализаций индексов
--
local index_mt = setmetatable ({
		[tonumber (ffi.C.SPTREE     )] = tree_mt,
		[tonumber (ffi.C.FASTTREE   )] = tree_mt,
		[tonumber (ffi.C.COMPACTTREE)] = tree_mt,
		[tonumber (ffi.C.POSTREE    )] = postree_mt,
		[tonumber (ffi.C.HASH       )] = hash_mt,
		[tonumber (ffi.C.NUMHASH    )] = hash_mt,
		[tonumber (ffi.C.PHASH      )] = hash_mt
	}, {
		__index = function (_self, _key)
			error ("unknown index type " .. _key)
		end,

		__newindex = function ()
			error ("table of index implementations immutable")
		end
	})

--
-- Базовый вариант реализации функции видимости объекта
--
local function visible (_p, _ix)
	if (_p ~= nil) and ffi.C.object_ghost (_p) then
		return nil
	end

	return _p
end

--
-- Базовый вариант преобразования объекта в LUA-переменную
--
local function object (_o, _base)
	if _o == nil then
		return nil
	end

	return ffi.cast (object_ptr_t, _o)
end

--
-- Функция преобразования указателя на индекс в LUA-переменную
--
-- _ix уже должен быть типа ffi.C.Index*
--
function __M.cast (_ix, _visible, _object, _base)
	_visible = _visible or visible
	_object  = _object or object
	_base    = _base or 0

	--
	-- Настраиваем параметры индекса
	--
	-- Для того, чтобы избежать постоянных преобразований внуренних
	-- структур индекса в ffi-типы дополнительно сразу запоминаем
	-- часто используемые данные в таблице LUA-индекса
	--
	local ix = {
		__base          = _base,
		__object        = _object,
		__visible       = _visible,
		__ptr           = _ix,
		__conf          = ffi.C.luaO_index_conf (_ix),
		__searchpattern = ffi.C.luaO_index_searchpattern (_ix),
		__field_indexes = {}
	}

	--
	-- Настраиваем маппинг поля индекса на поле записи в соответствии
	-- с конфигурацией индекса и заданой базой, от которой считаются
	-- поля записи
	--
	for i = 1, ix.__conf.cardinality do
		table.insert (ix.__field_indexes, _base + tonumber (ix.__conf.field[i - 1].index))
	end

	return setmetatable (ix, index_mt[tonumber (ix.__conf.type)])
end

--
-- Проверка типа индекса
--
function __M.isHash (_ix)
	return type (_ix == "table") and (getmetatable (_ix) == hash_mt)
end

--
-- Проверка типа индекса
--
function __M.isTree (_ix)
	return type (_ix == "table") and
			((getmetatable (_ix) == tree_mt) or
			 (getmetatable (_ix) == postree_mt))
end

--
-- Проверка типа индекса
--
function __M.isPosTree (_ix)
	return type (_ix == "table") and (getmetatable (_ix) == postree_mt)
end

--
-- Возвращаем определения модуля как результат require
--
return __M
