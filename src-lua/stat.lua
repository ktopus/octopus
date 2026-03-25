--
-- LUA-интерфейс к подсистеме статистики octopus
--
-- Поддерживается работа с динамическими статистическими переменными и
-- обратные вызовы для переноса статистики из внутренних переменных LUA
-- в блоки статистических переменных
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_stat = __M_stat or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
__M = {}

--
-- Подключаем внешние модули
--
local ffi = require ("ffi")

--
-- C-определения функций работы со статистикой
--
ffi.cdef[[
	double luaO_gc_used ();
	double luaO_gc_allocated ();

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
	return _v and
				((type (_v) == 'function') or
				 ((type (getmetatable (_v)) == 'table') and
					is_callable (getmetatable (_v).__call)))
end

--
-- Глобальный список блоков статистических переменных, зарегистрированных
-- из LUA-скриптов
--
-- Блоки в этом списке организованы по именам. Регистрация по целочисленным
-- идентификаторам затруднена особенностями реализации таблиц в LUA (см.
-- комментарии к функции iproto.lua:key)
--
__M_stat.collectors = __M_stat.collectors or {}

--
-- Глобальная функция, которая вызывается из модуля stat.m для сохранения
-- данных в блоке статистических переменных если для блока для заданной
-- _base был определён функциональный объект get_current
--
function __M_stat.__get_current__ (_name)
	--
	-- Запись о блоке статистических переменных в списке collectors, которая
	-- соответствует _name
	--
	local sb = assert (__M_stat.collectors[_name], "no collector registered")

	--
	-- Вызываем для него зарегистрированную функцию get_current с передачей
	-- самого блока в качестве параметра
	--
	-- Вызванная функция может дёргать любые методы преданного объекта для
	-- сохранения статистических данных
	--
	sb:get_current ()
end

--
-- Операции блока статистики
--
local __stat_op = {
	--
	-- Удаление блока статистических переменных
	--
	unregister = function (_self)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		__M_stat.collectors[sb.name] = nil
		ffi.C.stat_unregister (sb.base)
	end,

	--
	-- Вызов stat_sum_named с 1 в качестве значения
	--
	add1 = function (_self, _name)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_sum_named (sb.base, _name, #_name, 1)
	end,

	--
	-- Вызов stat_sum_named с _v в качестве значения
	--
	add = function (_self, _name, _v)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_sum_named (sb.base, _name, #_name, _v)
	end,

	--
	-- Вызов stat_gauge_named
	--
	gauge = function (_self, _name, _v)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_gauge_named (sb.base, _name, #_name, _v)
	end,

	--
	-- Вызов stat_aggregate_named
	--
	avg = function (_self, _name, _v)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_aggregate_named (sb.base, _name, #_name, _v)
	end,

	--
	-- Вызов stat_report_sum_named
	--
	report_sum = function (_self, _name, _cnt, _sum)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_report_sum (sb.base, _name, #_name, _cnt, _sum)
	end,

	--
	-- Вызов stat_report_gauge_named
	--
	report_gauge = function (_self, _name, _v)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_report_gauge (sb.base, _name, #_name, _v)
	end,

	--
	-- Вызов stat_report_aggregate_named
	--
	report_aggregate = function (_self, _name, _cnt, _sum, _sum2, _min, _max)
		--
		-- Проверяем, что данный блок ещё не был удалён из подсистемы статистики
		--
		local sb = assert (__M_stat.stat.collectors[_self.name], "no collector registered")

		_name = tostring (_name)
		ffi.C.stat_report_aggregate (sb.base, _name, #_name, _cnt, _sum, _sum2, _min, _max)
	end
}

--
-- Метатаблица объекта статистки
--
local __stat_mt = {
	__index = __stat_op
}

--
-- Глобальная функция регистрации блока статистики
--
-- Функцию _get_current надо задавать тогда, когда статистические данные
-- собираются вне подсистемы статистики и должны быть в неё перенесены
-- перед выполнением среза накопленной статистики. Перенос данных выполняется
-- вызовом методов stat.klass для переданного в качестве параметра объекта
--
function __M.new (_name, _get_current)
	--
	-- Гарантируем что наименование блока статистических переменных
	-- будет задано в виде строки
	--
	_name = tostring (_name)

	--
	-- Проверяем, что если _get_current задан, то он является функциональным
	-- объектом
	--
	if (_get_current ~= nil) and not is_callable (_get_current) then
		error ('stat collector get_current should be callable or empty')
	end

	--
	-- Проверяем наличие блока с таким именем
	--
	local sb = __M_stat.collectors[_name]
	if not sb then
		--
		-- Создаём новый блок статистических переменных
		--
		sb = setmetatable ({ name = _name, get_current = _get_current }, __stat_mt)

		--
		-- Если задан параметр _get_current, то регистрируем блок в общей системе
		-- статистики с заданием обратного вызова функции, которая перенаправит
		-- этот вызов через функцию __get_current__ в заданный функциональный
		-- объект _get_current
		--
		if _get_current ~= nil then
			sb.base = ffi.C.stat_register_callback (_name, ffi.C.stat_lua_cb, NULL)
		--
		-- Если _get_current не задана, то регистрируем блок только с динамическими
		-- переменными
		--
		else
			sb.base = ffi.C.stat_register_named (_name)
		end

		--
		-- Запоминаем зарегистрированный блок в глобальной таблице
		--
		__M_stat.collectors[sb.name] = sb
	end

	return sb
end

--
-- Функция сбора статистики по использованию LUA
--
-- Заодно это пример вызова регистрации статистики в блоке. В эту функцию
-- можно добавлять регистрацию и других параметров использования LUA, для
-- этого не нужно определять дополнительные функции.
--
local function stat_cb (_sb)
	_sb:gauge ("gc_count"    , collectgarbage ("count"))
	_sb:gauge ("gc_used"     , ffi.C.luaO_gc_used ())
	_sb:gauge ("gc_allocated", ffi.C.luaO_gc_allocated ())
end

--
-- Регистрация блока статистики, в котором будет накапливаться информация
-- по использованию LUA. Хранить возвращённую ссылку на блок отдельно не
-- нужно, она будет храниться в глобальной таблице и передаваться в качестве
-- параметра при вызове stat_cb
--
__M.new ("lua", stat_cb)

--
-- Возвращаем определение модуля как результат require
--
return __M
