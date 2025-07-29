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
	int onlineconf_geti (const char* _name, const char* _key, int _default);
	unsigned int onlineconf_getu (const char* _name, const char* _key, unsigned int _default);
	int64_t onlineconf_geti64 (const char* _name, const char* _key, int64_t _default);
	uint64_t onlineconf_getu64 (const char* _name, const char* _key, uint64_t _default);
	double onlineconf_getf (const char* _name, const char* _key, double _default);
	bool onlineconf_getb (const char* _name, const char* _key, bool _default);
	int onlineconf_get_json (const char* _name, const char* _key, struct ckv_str* _result);

	bool onlineconf_is_loaded (const char* _name);
]]

--
-- Определяем локальную переменную для получения результатов вызова функций,
-- чтобы потом не дёргать память
--
local result = ffi.new (ffi.typeof ("struct ckv_str"));

--
-- Получить строку
--
function __M.get (_key)
	if ffi.C.onlineconf_get (nil, _key, result) == 1 then
		return ffi.string (result.str, result.len)
	else
		return nil
	end
end

--
-- Получить целое число со знаком
--
function __M.geti (_key, _default)
	return ffi.C.onlineconf_geti (nil, _key, _default or -1)
end

--
-- Получить целое число без знака
--
function __M.getu (_key, _default)
	return ffi.C.onlineconf_getu (nil, _key, _default or 0)
end

--
-- Получить целое 64-х битное число со знаком
--
function __M.geti64 (_key, _default)
	return ffi.C.onlineconf_geti64 (nil, _key, _default or i64_t (-1))
end

--
-- Получить целое 64-х битное число без знака
--
function __M.getu64 (_key, _default)
	return ffi.C.onlineconf_getu64 (nil, _key, _default or u64_t (0))
end

--
-- Получить число с плавающей точкой
--
function __M.getf (_key, _default)
	return ffi.C.onlineconf_getf (nil, _key, _default or 0.0)
end

--
-- Получить логическое значение
--
function __M.getb (_key, _default)
	return ffi.C.onlineconf_getb (nil, _key, _default or false)
end

--
-- Получить строку в формате JSON без разбора
--
function __M.get_json (_key)
	if ffi.C.onlineconf_get_json (nil, _key, result) == 1 then
		return ffi.string (result.str, result.len)
	else
		return nil
	end
end

--
-- Варианты для обратной совместимости
--
__M.bool     = __M.getb
__M.json_raw = __M.get_json

--
-- Глобальный список LUA реакций на изменение конфигураций, не очищаемый
-- при перезагрузках модуля
--
__M_onlineconf.callbacks = __M_onlineconf.callbacks or {}

--
-- Проверить наличие конфигурации с заданным именем
--
__M.is_loaded = ffi.C.onlineconf_is_loaded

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
-- Допускается регистрация/дерегистрация функций для ещё не загруженных
-- конфигураций. Это позволяет запустить приложение, а конфигурацию
-- подключить и загрузить позже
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
	-- Если это первая регистрируемая функция для заданной конфигурации,
	-- то создаём необходимую таблицу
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
	-- Удаляем регистрацию функции из таблицы
	--
	__M_onlineconf.callbacks[_name][_fname] = nil

	--
	-- Если это последняя зарегистрированная функция для заданной
	-- конфигурации, то удаляем и саму таблицу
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
	-- Имя конфигурации
	--
	name = function (_self)
		return _self[kv_name]
	end,

	--
	-- Получить строку
	--
	get = function (_self, _key)
		if ffi.C.onlineconf_get (_self[kv_name], _key, result) == 1 then
			return ffi.string (result.str, result.len)
		else
			return nil
		end
	end,

	--
	-- Получить целое число со знаком
	--
	geti = function (_self, _key, _default)
		return ffi.C.onlineconf_geti (_self[kv_name], _key, _default or -1)
	end,

	--
	-- Получить целое число без знака
	--
	getu = function (_self, _key, _default)
		return ffi.C.onlineconf_getu (_self[kv_name], _key, _default or 0)
	end,

	--
	-- Получить целое 64-х битное число со знаком
	--
	geti64 = function (_self, _key, _default)
		return ffi.C.onlineconf_geti64 (_self[kv_name], _key, _default or i64_t (-1))
	end,

	--
	-- Получить целое 64-х битное число без знака
	--
	getu64 = function (_self, _key, _default)
		return ffi.C.onlineconf_getu64 (_self[kv_name], _key, _default or u64_t (0))
	end,

	--
	-- Получить число с плавающей точкой
	--
	getf = function (_self, _key, _default)
		return ffi.C.onlineconf_getf (_self[kv_name], _key, _default or 0.0)
	end,

	--
	-- Получить логическое значение
	--
	getb = function (_self, _key, _default)
		return ffi.C.onlineconf_getb (_self[kv_name], _key, _default or false)
	end,

	--
	-- Получить строку в формате JSON без разбора
	--
	get_json = function (_self, _key)
		if ffi.C.onlineconf_get_json (_self[kv_name], _key, result) == 1 then
			return ffi.string (result.str, result.len)
		else
			return nil
		end
	end,

	--
	-- Варианты для обратной совместимости
	--
	bool     = getb,
	json_raw = get_json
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
-- именем
--
-- Отсутствие конфигурации эквивалентно пустой конфигурации
--
local function proxy (_name)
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
