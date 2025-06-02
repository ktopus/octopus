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
local bit = require ("bit")
local obc = require ("objc")

--
-- Дополнительные C-определения
--
ffi.cdef[[
	//
	// Учитываем, что Index является классом, то есть первым полем является
	// указатель на описание класса
	//
	struct Index
	{
		struct
		{
			void* isa;
		};

		const struct index_conf conf;
	};
]]

--
-- Общие методы для всех типов индексов
--
local find_node                 = obc.msg_lookup ("find_node:")
local index_size                = obc.msg_lookup ("size")
local index_slots               = obc.msg_lookup ("slots")
local iterator_init             = obc.msg_lookup ("iterator_init")
local iterator_init_with_node   = obc.msg_lookup ("iterator_init_with_node:")
local iterator_init_with_object = obc.msg_lookup ("iterator_init_with_object:")
local iterator_next             = obc.msg_lookup ("iterator_next")

--
-- Дополнительные методы для Tree-индексов
--
local iterator_init_with_direction        = obc.msg_lookup ("iterator_init_with_direction:")
local iterator_init_with_node_direction   = obc.msg_lookup ("iterator_init_with_node:direction:")
local iterator_init_with_object_direction = obc.msg_lookup ("iterator_init_with_object:direction:")

--
-- Дополнительные методы для PosTree-индексов
--
local position_with_node   = obc.msg_lookup ("position_with_node:")
local position_with_object = obc.msg_lookup ("position_with_object:")

--
-- Дополнительные методы для HASH-индексов
--
local get               = obc.msg_lookup ("get:")
local cur_iter          = obc.msg_lookup ("cur_iter")
local iterator_init_pos = obc.msg_lookup ("iterator_init_pos:")

--
-- Типы для генерации ключей
--
local index_node_t   = ffi.typeof ("struct index_node")
local index_nodep_t  = ffi.typeof ("struct index_node*")
local index_field_t  = ffi.typeof ("union index_field")
local index_fieldp_t = ffi.typeof ("union index_field*")

--
-- Глобальный буфер для генерации ключей поиска
--
-- Размер буфера определяется максимально возможным размером ключа
--
local bufsize = ffi.sizeof (index_node_t) + 8*ffi.sizeof (index_field_t)
local bufnode = ffi.cast (index_nodep_t, ffi.C.malloc (bufsize))

--
-- Универсальный указатель для записи количества полей ключа в виде
-- указателя на объект
--
local voidp_t = ffi.typeof ("void*")

--
-- Для преобразования перечислений в целые числа
--
local int = ffi.typeof ("int")

--
-- Таблица преобразований направлений итерирования
--
local directions = setmetatable
	({
		forward  = int (ffi.C.iterator_forward),
		backward = int (ffi.C.iterator_backward),
	},
	{
		__index = function (_self)
			return int (ffi.C.iterator_forward)
		end
	})

--
-- Упаковать заданное значение ключа _v типа _type начиная с заданной
-- позиции _offt в буфер _node
--
local function packfield (_node, _type, _offt, _v)
	--
	-- Позиция поля в ключе
	--
	local f = ffi.cast (index_fieldp_t, _node.key.chr + _offt)

	--
	-- В зависимости от типа поля упаковываем значение
	--
	if _type == ffi.C.SNUM8 then
		f.i32 = _v
	elseif _type == ffi.C.UNUM8 then
		f.u32 = _v
	elseif _type == ffi.C.SNUM16 then
		f.i32 = _v
	elseif _type == ffi.C.UNUM16 then
		f.u32 = _v
	elseif _type == ffi.C.SNUM32 then
		f.i32 = _v
	elseif _type == ffi.C.UNUM32 then
		f.u32 = _v
	elseif _type == ffi.C.SNUM64 then
		f.i64 = _v
	elseif _type == ffi.C.UNUM64 then
		f.u64 = _v
	elseif _type == ffi.C.STRING then
		ffi.C.set_lstr_field_noninline (f, #_v, _v)
	else
		errorn ("unknown field type " .. _type)
	end
end

--
-- Следующий объект индекса
--
local function iter_next (_ix)
	local p
	local o

	repeat
		p = iterator_next (_ix.__ptr)
		o = _ix.__object (_ix.__visible (p))
	until (o ~= nil) or (p == nil)

	return o
end

--
-- Перейти к заданной позиции индекса
--
local function offset (_off, _nxt, _ix)
	assert (_nxt == iter_next)

	local o = nil
	while _off > 0 do
		local o = iterator_next (_ix.__ptr)
		if o == nil then
			break
		end
		if _ix.__visible (o) then
			_off = _off - 1
		end
	end

	return _nxt, _ix
end

--
-- Первый объект индекса
--
local function first (_nxt, _ix)
	assert (_nxt == iter_next)

	return _nxt (_ix)
end

--
-- Общие методы для всех типов индексов
--
local basic_mt = {
	__index =
	{
		--
		-- Упаковать ключ из списка параметров в буфер для передачи
		-- в функции индекса
		--
		packnode = function (_self, ...)
			--
			-- Число полей ключа
			--
			local kcount = select ('#', ...)
			if kcount == 0 then
				error ("empty key")
			elseif kcount > _self.__ptr.conf.cardinality then
				error ("number of keys " .. kcount .. " more than index cardinality "
						.. tonumber (_self.__ptr.conf.cardinality))
			end

			--
			-- Упаковываем в глобальный буфер число полей ключа
			--
			bufnode.obj = ffi.cast (voidp_t, kcount)

			--
			-- Упаковываем в глобальный буфер поля ключа в соответствии
			-- с их типами и позицией в индексе
			--
			for i = 1, kcount do
				local v = select (i, ...)
				if v == nil then
					error ("key value [" .. i .. "] is nil")
				end

				packfield (bufnode,
							_self.__ptr.conf.field[i - 1].type,
							_self.__ptr.conf.field[i - 1].offset,
							v)
			end

			--
			-- Возвращаем глобальный буфер
			--
			return bufnode
		end,

		--
		-- Найти первый объект, соответствующий заданному ключу
		--
		find = function (_self, ...)
			return _self.__object (_self.__visible (find_node (_self.__ptr, _self:packnode (...))))
		end,

		--
		-- Количество объектов в индексе
		--
		size = function (_self)
			return tonumber (index_size (_self.__ptr))
		end,

		--
		-- Количество слотов в индексе
		--
		slots = function (_self)
			return tonumber (index_slots (self.__ptr))
		end,

		--
		-- Итератор по индексу
		--
		iter = function (_self, ...)
			--
			-- Если ключ не задан или первый элемент ключа nil
			--
			if select ('#', ...) == 0 or select (1, ...) == nil then
				iterator_init (_self.__ptr)
			--
			-- Если ключ является таблицей
			--
			elseif type (select (1, ...)) == "table" then
				local o = select (1, ...)

				--
				-- У таблицы должно быть задано специальное поле __obj
				--
				assert (o.__obj)
				iterator_init_with_object (_self.__ptr, o.__obj)
			--
			-- Во всех остальных случаях рассматриваем параметры как список
			-- полей ключа
			--
			else
				iterator_init_with_node (_self.__ptr, _self:packnode (...))
			end

			--
			-- Возвращаем функцию итерирования и индекс как состояние
			--
			return iter_next, _self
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
local hash_mt =
{
	__index =
	{
		--
		-- Объект в заданном слоте хэш-индекса
		--
		-- ВНИМАНИЕ!!! Это не позиция объекта в индексе а именно слот!
		--
		get = function (_self, _i)
			local p = get (_self.__ptr, ffi.cast (i32_t, _i))
			if p == nil then
				return nil
			end

			return _self.__object (_self.__visible (p))
		end,

		cur_iter = function (_self)
			return tonumber (ffi.cast (u32_t, cur_iter (_self.__ptr)))
		end,

		iter_from_pos = function (_self, _pos)
			iterator_init_pos (_self.__ptr, ffi.cast (u32_t, _pos or 0))
			return iter_next, _self
		end,

		type = function (_self)
			return "HASH"
		end,
	},

	__tostring = basic_mt.__tostring
}

--
-- Хэш-индекс является частным случаем индекса
--
setmetatable (hash_mt.__index, basic_mt)

--
-- Дополнительные методы для древовидных индексов
--
local tree_mt =
{
	__index =
	{
		--
		-- Итератор для обхода древовидного индекса в заданном направлении
		-- начиная с заданного ключа
		--
		diter = function (_self, _d, ...)
			if type (_d) == "string" then
				_d = directions[_d]
			end

			if (select ('#', ...) == 0) or (select (1, ...) == nil) then
				iterator_init_with_direction (_self.__ptr, _d)
			elseif type (select (1, ...)) == "table" then
				local o = select (1, ...)

				assert (o.__obj)
				iterator_init_with_object_direction (_self.__ptr, o.__obj, _d)
			else
				iterator_init_with_node_direction (_self.__ptr, _self:packnode (...), _d)
			end

			return iter_next, _self
		end,

		iter = function (_self, ...)
			return _self:diter ("forward", ...)
		end,

		riter = function (_self, ...)
			return _self:diter ("backward", ...)
		end,

		first = function (_self, ...)
			return _self:iter (...) (_self)
		end,

		type = function (_self)
			return "TREE"
		end,
	},

	__tostring = basic_mt.__tostring
}

--
-- Древовидный-индекс является частным случаем индекса
--
setmetatable (tree_mt.__index, basic_mt)

--
-- Дополнительные методы для PosTree-индексов
--
local postree_mt =
{
	__index =
	{
		--
		-- Позиция объекта или первого объекта с заданным ключем в индексе
		--
		position = function (_self, _o, ...)
			if type (_o) == "table" then
				assert (_o.__obj)
				return tonumber (ffi.cast (u32_t, position_with_object (_self.__ptr, _o.__obj)))
			elseif _o ~= nil then
				return tonumber (ffi.cast (u32_t, position_with_node (_self.__ptr, _self:packnode (_o, ...))))
			else
				error ("bad call to postree:position")
			end
		end
	},

	__tostring = basic_mt.__tostring
}

--
-- PosTree-индекс является частным случаем древовидного индекса
--
setmetatable (postree_mt.__index, tree_mt)

--
-- Список реализаций индексов
--
local index_mt = setmetatable
	({
		[tonumber(ffi.C.SPTREE     )] = tree_mt,
		[tonumber(ffi.C.FASTTREE   )] = tree_mt,
		[tonumber(ffi.C.COMPACTTREE)] = tree_mt,
		[tonumber(ffi.C.POSTREE    )] = postree_mt,
		[tonumber(ffi.C.HASH       )] = hash_mt,
		[tonumber(ffi.C.NUMHASH    )] = hash_mt,
		[tonumber(ffi.C.PHASH      )] = hash_mt
	},
	{
		__index = function (_self, _key)
			error ("unknown index type " .. _key)
		end,

		__newindex = function ()
			error ("table of index implementations immutable")
		end
	})

--
-- Базовый вариант преобразования объекта в LUA-переменную
--
local function object (_o)
	if _o == nil then
		return nil
	end

	return ffi.cast (object_ptr_t, _o)
end

--
-- Базовый вариант реализации функции видимости объекта
--
local function visible (_p)
	if _p ~= nil and ffi.C.object_ghost (_p) then
		return nil
	end

	return _p
end

--
-- Функция преобразования указателя на индекс в переменную
--
-- _ix должен быть типа ffi.C.Index*
--
function __M.cast (_ix)
	local ix =
	{
		__object        = object,
		__visible       = visible,
		__ptr           = _ix,
		__field_indexes = {}
	}

	for i = 1, _ix.conf.cardinality do
		ix.__field_indexes[i] = tonumber (_ix.conf.field[i - 1].index)
	end

	return setmetatable (ix, index_mt[tonumber (_ix.conf.type)])
end

--
-- Смещение до заданной позиции
--
-- Пример использования:
--     local idx = require ("index")
--     index = ...
--     key   = ...
--     idx.offset (1000, index:iter (key))
--
__M.offset = offset

--
-- Первый объект индекса
--
-- Пример использования:
--     local idx = require ("index")
--     index = ...
--     key   = ...
--     idx.first (index:iter (key))
--
__M.first = first

--
-- Возвращаем определения модуля как результат require
--
return __M
