--
-- Модуль для работы с динамическими конфигурациями
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_onlineconf = __M_onlineconf or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
local __M = {}

--
-- Подключаем внешние модули
--
local ffi = require ("ffi")
local dbg = require ("debug")

--
-- Подключаем определения C типов и функций
--
ffi.cdef[[
	struct ckv_str
	{
		const char* str;
		int len;
	};

	int onlineconf_get (const char* _name, const char* _key, struct ckv_str* _result);
	int onlineconf_get_json (const char* _name, const char* _key, struct ckv_str* _result);
	int onlineconf_geti (const char* _name, const char* _key, int _default);
	int64_t onlineconf_geti64 (const char* _name, const char* _key, int64_t _default);
	bool onlineconf_get_bool (const char* _name, const char* _key);
	bool onlineconf_registered (const char* _name);
]]

--
-- Определяем локальную переменную для получения результатов вызова функций,
-- чтобы потом не дёргать память
--
local result = ffi.new (ffi.typeof ("struct ckv_str[1]"));

--
-- Получить значение параметра конфигурации по умолчанию в виде строки
--
function __M.get (_key)
	if ffi.C.onlineconf_get (nil, _key, result) == 1 then
		return ffi.string (result[0].str, result[0].len)
	else
		return nil
	end
end

--
-- Получить значение параметра конфигурации по умолчанию в виде строки
-- в формате JSON
--
function __M.json_raw (_key)
	if ffi.C.onlineconf_get_json (nil, _key, result) == 1 then
		return ffi.string (result[0].str, result[0].len)
	else
		return nil
	end
end

--
-- Получить значение параметра конфигурации по умолчанию в виде числа
--
function __M.geti (_key, _default)
	return ffi.C.onlineconf_geti (nil, _key, _default or -1)
end

--
-- Получить значение параметра конфигурации по умолчанию в виде 64-х
-- битного числа
--
function __M.geti64 (_key, _default)
	return ffi.C.onlineconf_geti64 (nil, _key, _default or -1)
end

--
-- Получить значение параметра конфигурации по умолчанию в виде булевского
-- значения
--
function __M.bool (_key)
	return ffi.C.onlineconf_get_bool (nil, _key)
end

--
-- Глобальный список LUA реакций на изменение конфигураций, не очищаемый
-- при перезагрузках модуля
--
__M_onlineconf.callbacks = __M_onlineconf.callbacks or {}

--
-- Проверить наличие конфигурации с заданным именем
--
function __M.is_loaded (_name)
	return ffi.C.onlineconf_registered (_name)
end

--
-- Зарегистрировать LUA-функцию под именем _fname для реакции на изменение
-- конфигурации с именем _name
--
-- Задаваемой функции при вызове будет передано два параметра: _name и
-- _kv прокси таблица для доступа к параметрам конфигурации с именем _name
--
-- Следует учитывать, что заданная функция вызывается в корневом LUA-контексте
-- поэтому она не может прямо или косвенно передавать управление с помощью
-- fiber.yield
--
function __M.register (_name, _fname, _f)
	assert (_fname)
	assert (_f and (type (_f) == "function"))

	--
	-- Если имя не задано, то используем имя конфигурации по умолчанию
	--
	if _name == nil then
		_name = ""
	end

	--
	-- Проверяем наличие конфигурации с именем _name
	--
	if not ffi.C.onlineconf_registered (_name) then
		error ("onlineconf namespace '" .. _name .. "' is not registered")
	end

	--
	-- Если это первая регистрируемая функция, то создаём необходимую
	-- таблицу
	--
	if __M_onlineconf.callbacks[_name] == nil then
		__M_onlineconf.callbacks[_name] = {}
	end

	--
	-- Регистрируем функцию в таблице
	--
	__M_onlineconf.callbacks[_name][_fname] = _f
end

--
-- Для совместимости со старым кодом
--
__M.register_callback = __M.register

--
-- Удалить регистрацию LUA-функции под именем _fname для реакции на
-- изменение конфигурации с именем _name
--
function __M.unregister (_name, _fname)
	assert (_fname)

	--
	-- Если имя не задано, то используем имя конфигурации по умолчанию
	--
	if _name == nil then
		_name = ""
	end

	--
	-- Проверяем наличие конфигурации с именем _name
	--
	if not ffi.C.onlineconf_registered (_name) then
		error ("onlineconf namespace '" .. _name .. "' is not registered")
	end

	--
	-- Удаляем регистрацию функции из таблицы
	--
	__M_onlineconf.callbacks[_name][_fname] = nil

	--
	-- Если это последняя зарегистрированная функция, то удаляем и саму
	-- таблицу
	--
	if rawequal (next (__M_onlineconf.callbacks[_name]), nil) then
		__M_onlineconf.callbacks[_name] = nil
	end
end

--
-- Мы используем метатаблицу для проксирования полей таблицы в имена
-- параметров конфигурации. Однако необходимо дополнительно передавать
-- имя самой конфигурации, в которой будут искаться эти параметры
--
-- Эта задача решается через установку дополнительного поля таблицы kv_name
-- в значение имени конфигурации. Чтобы гарантировать непересечение этого
-- поля таблицы с любым именем, которое может задать пользователь используем
-- newproxy для создания специального пустого но уникального имени поля
--
local kv_name = newproxy ()

--
-- Таблица методов прокси объекта
--
local __kv_op =
{
	--
	-- Получить значение параметра конфигурации в виде строки
	--
	get = function (_self, _key)
		if ffi.C.onlineconf_get (_self[kv_name], _key, result) == 1 then
			return ffi.string (result[0].str, result[0].len)
		else
			return nil
		end
	end,

	--
	-- Получить значение параметра конфигурации в виде строки в формате JSON
	--
	json_raw = function (_self, _key)
		if ffi.C.onlineconf_get_json (_self[kv_name], _key, result) == 1 then
			return ffi.string (result[0].str, result[0].len)
		else
			return nil
		end
	end,

	--
	-- Получить значение параметра конфигурации в виде числа
	--
	geti = function (_self, _key, _default)
		return ffi.C.onlineconf_geti (_self[kv_name], _key, _default or -1)
	end,

	--
	-- Получить значение параметра конфигурации в виде 64-х битного числа
	--
	geti64 = function (_self, _key, _default)
		return ffi.C.onlineconf_geti64 (_self[kv_name], _key, _default or -1)
	end,

	--
	-- Получить значение параметра конфигурации в виде булевского значения
	--
	bool = function (_self, _key)
		return ffi.C.onlineconf_get_bool (_self[kv_name], _key)
	end
}

--
-- Метатаблица для проксирования обращения к полям таблицы в обращение
-- к параметрам конфигурации
--
local __kv_mt =
{
	__metatable = "onlineconf",

	__index = __kv_op,

	__newindex = function (_self, _key, _v)
		error ("onlineconf namespace immutable")
	end
}

--
-- Создать прокси таблицу для доступа к параметрам конфигурации с заданным
-- именем с проверкой наличия такой конфигурации
--
local function proxy (_name)
	if not ffi.C.onlineconf_registered (_name) then
		error ("onlineconf namespace '" .. _name .. "' is not registered")
	end

	return setmetatable ({[kv_name] = _name}, __kv_mt)
end

--
-- Функция для доступа к параметрам конфигурации с заданным именем
--
__M.additional = proxy

--
-- Функция вызова зарегистрированных LUA-функций при изменении конфигураций.
-- Вызывается из onlineconf.m
--
function __M_onlineconf.__call_callbacks__ (_name)
	assert (_name)

	--
	-- Текущий набор функций для заданной конфигурации
	--
	local cbs = __M_onlineconf.callbacks[_name]
	if cbs == nil then
		return
	end

	--
	-- Кэшируем текущий набор функций для заданной конфигурации, так как
	-- его разрешено менять непосредственно в этих функциях
	--
	local cbs_f = {}
	for _, f in pairs (cbs) do
		table.insert (cbs_f, f)
	end

	--
	-- Создаём прокси таблицу для данной конфигурации
	--
	local kv = proxy (_name)

	--
	-- Вызываем все зарегистрированные функции с трассировкой и перехватом
	-- ошибок. Ошибка в одной функции не повод прекращать вызов остальных
	--
	for _, f in ipairs (cbs_f) do
		local ok, trace = xpcall (f, dbg.traceback, _name, kv)
		if not ok then
			say_error (cut_traceback (trace))
		end
	end
end

--
-- При обращении к незаданным полям модуля реализуем доступ к конфигурациям
-- с соответствующими именами как альтернативу доступа через функцию additional
--
-- То есть вариант:
--     local aconf = require ("onlineconf").additional ("aconf")
--     local value = aconf:get ("key")
--
-- аналогичен варианту:
--     local aconf = require ("onlineconf")["aconf"]
--     local value = aconf:get ("key")
--
__M = setmetatable (__M,
	{
		__index = function (_self, _name)
			return proxy (_name)
		end,

		__newindex = function (_self, _name, _v)
			error ("onlineconf module immutable")
		end
	})

--
-- Возвращаем определения модуля как результат require
--
return __M
