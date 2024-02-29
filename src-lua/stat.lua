--
-- Подключаем внешний модуль ffi
--
local ffi = require 'ffi'

--
-- Функция проверки, что заданный объект является функциональным объектом
--
local function is_callable (_v)
	return _v and ((type (_v) == 'function') or ((type (getmetatable (_v)) == 'table') and is_callable (getmetatable (_v).__call)))
end

--
-- Объявляем модуль stat
--
stat = stat or {}

--
-- Глобальный список блоков статистических переменных, зарегистрированных из
-- LUA-скриптов
--
stat.collectors = {}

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
	local sb = assert (stat.collectors[_base], "no collector registered")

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
	if stat.collectors[name] then
		return stat.collectors[name]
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
		sb.base = ffi.C.stat_register_callback (name, ffi.C.stat_lua_callback, NULL)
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
	stat.collectors[sb.name] = sb
	stat.collectors[sb.base] = sb

	return sb
end

--
-- Глобальная функция регистрации блока
--
function stat.new (_name, _get_current)
	return stat.klass:new (_name, _get_current)
end

--
-- Просто локальное сокращение для более короткой записи определений методов
-- объекта класса
--
local meths = stat.klass.__index

--
-- Удаление блока статистических переменных
--
function meths:unregister ()
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	ffi.C.stat_unregister (sb.base)
	stat.collectors[sb.name] = nil
	stat.collectors[sb.base] = nil
end

--
-- Метод объекта типа stat.klass для вызова stat_sum_named с 1 в качестве
-- значения
--
function meths:add1 (_name)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_sum_named (sb.base, name, #name, 1)
end

--
-- Метод объекта типа stat.klass для вызова stat_sum_named с _v в качестве
-- значения
--
function meths:add (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_sum_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_gauge_named
--
function meths:gauge (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_gauge_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_aggregate_named
--
function meths:avg (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_aggregate_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_sum_named
--
function meths:report_sum (_name, _cnt, _sum)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_sum_named (sb.base, name, #name, _cnt, _sum)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_gauge_named
--
function meths:report_gauge (_name, _v)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_gauge_named (sb.base, name, #name, _v)
end

--
-- Метод объекта типа stat.klass для вызова stat_report_aggregate_named
--
function meths:report_aggregate (_name, _cnt, _sum, _sum2, _min, _max)
	--
	-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
	--
	local sb = assert (stat.collectors[self.base], "no collector registered")

	local name = tostring (_name)
	ffi.C.stat_report_aggregate_named (sb.base, name, #name, _cnt, _sum, _sum2, _min, _max)
end
