--
-- Модуль для работы с конфигурацией
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_onlineconf = __M_onlineconf or {}

--
-- Глобальный пакет определений модуля
--
-- Доступен для работы с конфигурацией в неименованном конфигурационном
-- пространстве и функциями регистрации/дерегистрации наблюдателей за
-- изменениями конфигурации
--
onlineconf = onlineconf or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- В данном случае будет возвращаться не стандартный пакет, а специальный
-- прокси пакет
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
		char const * str;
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
-- Глобальная функция получения значение параметра конфигурации неименованного
-- конфигурационного пространства в виде строки
--
function onlineconf.get (_key)
	if ffi.C.onlineconf_get (nil, _key, result) == 1 then
		return ffi.string (result[0].str, result[0].len)
	else
		return nil
	end
end

--
-- Глобальная функция получения значение параметра конфигурации неименованного
-- конфигурационного пространства в виде строки в формате JSON
--
function onlineconf.json_raw (_key)
	if ffi.C.onlineconf_get_json (nil, _key, result) == 1 then
		return ffi.string (result[0].str, result[0].len)
	else
		return nil
	end
end

--
-- Глобальная функция получения значение параметра конфигурации неименованного
-- конфигурационного пространства в виде числа
--
function onlineconf.geti (_key, _default)
	return ffi.C.onlineconf_geti (nil, _key, _default or -1)
end

--
-- Глобальная функция получения значение параметра конфигурации неименованного
-- конфигурационного пространства в виде 64-х битного целого числа типа
-- ffi.u64_t
--
function onlineconf.geti64 (_key, _default)
	return ffi.C.onlineconf_geti64 (nil, _key, _default or -1)
end

--
-- Глобальная функция получения значение параметра конфигурации неименованного
-- конфигурационного пространства в виде булевского значения
--
function onlineconf.bool (_key)
	return ffi.C.onlineconf_get_bool (nil, _key)
end

--
-- Глобальный список LUA функций, не очищаемый при перезагрузках модуля
--
__M_onlineconf.callbacks = __M_onlineconf.callbacks or {}

--
-- Глобальная функция регистрации LUA-функции под именем _fname для реакции
-- на изменение конфигурационного пространства с именем _name
--
-- Задаваемой функции при вызове будет передано два параметра: _name и
-- _kv прокси таблица для доступа к параметрам конфигурации конфигурационного
-- пространства с именем _name
--
function onlineconf.register (_name, _fname, _f)
	assert (_fname)
	assert (_f and (type (_f) == "function"))

	if _name == nil then
		_name = ""
	end

	--
	-- Проверяем наличие конфигурационного пространства с именем _name
	--
	if not ffi.C.onlineconf_registered (_name) then
		error ("onlineconf namespace '" .. _name .. "' is not registered")
	end

	--
	-- Если это первая регистрируемая функция, то создаём необходимую таблицу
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
onlineconf.register_callback = onlineconf.register

--
-- Глобальная функция завершения регистрации LUA-функции под именем _fname
-- для реакции на изменение конфигурационного пространства с именем _name
--
function onlineconf.unregister (_name, _fname)
	assert (_fname)

	if _name == nil then
		_name = ""
	end

	--
	-- Проверяем наличие конфигурационного пространства с именем _name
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
-- имя самого конфигурационного пространства, в котором будут искаться
-- эти параметры.
--
-- Эта задача решается через установку дополнительного поля таблицы
-- kv_key в значение имени конфигурационного пространства. Чтобы
-- гарантировать непересечение этого поля таблицы с любым именем,
-- которое может задать пользователь используем newproxy для создания
-- специального пустого имени поля
--
local kv_key = newproxy ()

--
-- Таблица методов прокси объекта
--
local __kv_op =
{
	get = function (_self, _key)
		if ffi.C.onlineconf_get (_self[kv_key], _key, result) == 1 then
			return ffi.string (result[0].str, result[0].len)
		else
			return nil
		end
	end,

	json_raw = function (_self, _key)
		if ffi.C.onlineconf_get_json (_self[kv_key], _key, result) == 1 then
			return ffi.string (result[0].str, result[0].len)
		else
			return nil
		end
	end,

	geti = function (_self, _key, _default)
		return ffi.C.onlineconf_geti (_self[kv_key], _key, _default or -1)
	end,

	geti64 = function (_self, _key, _default)
		return ffi.C.onlineconf_geti64 (_self[kv_key], _key, _default or -1)
	end,

	bool = function (_self, _key)
		return ffi.C.onlineconf_get_bool (_self[kv_key], _key)
	end
}

--
-- Метатаблица для проксирования обращения к полям таблицы в обращение
-- к параметрам конфигурации заданного конфигурационного пространства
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
-- Создать прокси таблицу для доступа к параметрам конфигурации заданного
-- именованного конфигурационного пространства
--
local function proxy (_name)
	if not ffi.C.onlineconf_registered (_name) then
		error ("onlineconf namespace '" .. _name .. "' is not registered")
	end

	return setmetatable ({[kv_key] = _name}, __kv_mt)
end

--
-- Глобальная функция модуля для вызова зарегистрированных LUA-функций при
-- изменении конфигурации. Вызывается из onlineconf.m
--
function __M_onlineconf.__call_callbacks__ (_name)
	assert (_name)

	--
	-- Текущий набор функций для заданного конфигурационного пространства
	--
	local cbs = __M_onlineconf.callbacks[_name]
	if cbs == nil then
		return
	end

	--
	-- Кэшируем текущий набор функций для заданного конфигурационного
	-- пространства, так как он может меняться непосредственно в процессе
	-- вызова этих функций
	--
	local cbs_f = {}
	for _, f in pairs (cbs) do
		cbs_f[#cbs_f + 1] = f
	end

	--
	-- Создаём прокси таблицу для данного конфигурационного пространствва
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
-- Определяем пустую таблицу модуля с проксированием обращений к её полям
-- в обращения к конфигурационным пространствам с соответствующими именами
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
