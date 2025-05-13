--
-- LUA-интерфейс к подсистеме статистики octopus. Поддерживается работа с
-- динамическими статистическими переменными и обратные вызовы для переноса
-- статистики из внутренних переменных LUA в блоки статистических переменных
--

--
-- Подключаем внешние модули
--
local ffi = require 'ffi'

--
-- C-определения функций работы со статистикой
--
ffi.cdef [[
	typedef void (*stat_cb) (int _base, void* _data);

	void stat_lua_cb (int _base, void* _data);
	int stat_register_callback (const char* _bname, stat_cb _cb, void* _cbdata);
	int stat_register_named (const char* _bname);
	void stat_unregister (int _base);

	void stat_sum_named (int _base, const char* _name, int _len, double _value);
	void stat_gauge_named (int _base, const char* _name, int _len, double _value);
	void stat_aggregate_named (int _base, const char* _name, int _len, double _value);

	void stat_report_sum (int _base, const char* _name, int _len, u32 _cnt, double _sum);
	void stat_report_gauge (int _base, const char* _name, int _len, double _value);
	void stat_report_aggregate (int _base, const char* _name, int _len, u32 _cnt, double _sum, double _sum2, double _min, double _max);
]]

--
-- Функция проверки, что заданный объект является функциональным объектом
--
local function is_callable (_v)
	return _v and ((type (_v) == 'function') or ((type (getmetatable (_v)) == 'table') and is_callable (getmetatable (_v).__call)))
end

--
-- Глобальный объект stat, в котором будем копить зарегистрированные
-- статблоки с защитой от повторной загрузки данного модуля
--
-- Защищаем переменную от сброса в начальное состояние при перезагрузке
-- модуля
--
stat = stat or {}

--
-- Глобальные списки блоков статистических переменных, зарегистрированных
-- из LUA-скриптов (по имени и по номеру)
--
stat.collectors_by_name = {}
stat.collectors_by_base = {}

--
-- Функция, которая вызывается из модуля stat.m для сохранения данных в блоке
-- статистических переменных если для блока для заданной _base был определён
-- функциональный объект get_current
--
function stat.__get_current__ (_base)
	--
	-- Запись о блоке статистических переменных в списке stat.collector,
	-- которая соответствует _base
	--
	local sb = assert (stat.collectors_by_base[_base], "no collector registered")

	--
	-- Вызываем для него зарегистрированную функцию get_current с передачей
	-- самого блока в качестве параметра
	--
	-- Вызванная функция может дёргать любые методы преданного объекта для
	-- сохранения статистических данных
	--
	sb.get_current (sb)
end

--
-- Класс объекта статистики
--
stat.klass = {__index = {}}

--
-- Определяем метод класса для создания нового блока статистических переменных
-- с заданным именем и, возможно, заданной функцией сохранения статистических
-- данных в блоке
--
-- Функцию _get_current надо задавать тогда, когда статистические данные
-- собираются вне подсистемы статистики и должны быть в неё перенесены
-- перед выполнением среза накопленной статистики. Перенос данных выполняется
-- вызовом методов stat.klass для переданного в качестве параметра объекта
--
function stat.klass:new (_name, _get_current)
	--
	-- Наименование блока статистических переменных
	--
	local name = tostring (_name)

	--
	-- Если блок с таким именем уже есть, то его и возвращаем
	--
	if stat.collectors_by_name[name] then
		return stat.collectors_by_name[name]
	end

	--
	-- Проверяем, что если _get_current задан, то он является функциональным
	-- объектом
	--
	if _get_current and not is_callable (_get_current) then
		error ('stat collector get_current should be callable or empty')
	end

	--
	-- Создаём описатель блока статистических переменных
	--
	local sb = setmetatable ({
		name        = name,
		get_current = _get_current,
	}, self)

	--
	-- Если задан параметр _get_current, то регистрируем блок с заданием
	-- обратного вызова функции, которая перенаправит этот вызов через
	-- функцию __get_current__ в заданный функциональный объект _get_current
	--
	if _get_current then
		sb.base = ffi.C.stat_register_callback (name, ffi.C.stat_lua_cb, NULL)
	--
	-- Если _get_current не задана, то регистрируем блок только с динамическими
	-- переменными
	--
	else
		sb.base = ffi.C.stat_register_named (name)
	end

	--
	-- Запоминаем зарегистрированный блок в глобальной таблице и под именем
	-- и под идентификатором блока
	--
	stat.collectors_by_name[sb.name] = sb
	stat.collectors_by_base[sb.base] = sb

	return sb
end

--
-- Глобальная функция регистрации блока
--
function stat.new (_name, _get_current)
	return stat.klass:new (_name, _get_current)
end

--
-- Удаление блока статистических переменных
--
function stat.klass.__index:unregister ()
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	stat.collectors_by_name[sb.name] = nil
	stat.collectors_by_base[sb.base] = nil
	ffi.C.stat_unregister (sb.base)
end

--
-- Метод объекта типа stat.klass для вызова stat_sum_named с 1 в качестве
-- значения
--
function stat.klass.__index:add1 (_name)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_sum_named (sb.base, name, #name, 1)
end

--
-- Метод объекта типа stat.klass для вызова stat_sum_named с _v в качестве
-- значения
--
function stat.klass.__index:add (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_sum_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_gauge_named
--
function stat.klass.__index:gauge (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_gauge_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_aggregate_named
--
function stat.klass.__index:avg (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_aggregate_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_sum_named
--
function stat.klass.__index:report_sum (_name, _cnt, _sum)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_sum (sb.base, name, #name, _cnt, _sum)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_gauge_named
--
function stat.klass.__index:report_gauge (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_gauge (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_aggregate_named
--
function stat.klass.__index:report_aggregate (_name, _cnt, _sum, _sum2, _min, _max)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors_by_base[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_aggregate (sb.base, name, #name, _cnt, _sum, _sum2, _min, _max)
end

--
-- Функция сбора статистики по использованию LUA
--
-- Заодно это пример вызова регистрации статистики в блоке. В эту функцию
-- можно добавлять регистрацию и других параметров использования LUA, для
-- этого не нужно определять дополнительные функции.
--
local function stat_lua_cb (_sb)
	_sb:gauge ("gc_count", collectgarbage ("count"))
end

--
-- Регистрация блока статистики, в котором будет накапливаться информация
-- по использованию LUA. Хранить возвращённую ссылку на блок отдельно не
-- нужно, она будет храниться в таблицах stat.collectors_by_* и передаваться
-- в качестве параметра при вызове stat_lua_cb.
--
stat.new ("lua", stat_lua_cb)

--
-- Возвращаем глобальное описание модуля статистики
--
return stat
