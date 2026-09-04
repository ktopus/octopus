--
-- Модуль доступа к функционалу Box
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_box = __M_box or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
local __M = {}

--
-- Подключаем дополнительные модули
--
local ffi  = require ("ffi")
local bit  = require ("bit")
local dbg  = require ("debug")
local idx  = require ("index")
local fbr  = require ("fiber")
local blb  = require ("box.lib")
local net  = require ("net")
local stat = require ("stat")
local tpl  = require ("box.dyn_tuple")
local bop  = require ("box.op")

ffi.cdef[[
	struct Index;
	struct object_space
	{
		int n;
		int cardinality;
		int statbase;
		size_t obj_bytes;
		size_t slab_bytes;
		const struct Index* index[32];
	};

	struct Box;
	struct box_txn;
	struct tnt_object;

	struct Box* shard_box ();
	int    box_shard_id (struct Box* _box);
	int    shard_box_id ();
	int    box_opstate ();
	int    box_version ();
	struct object_space* object_space_l (struct Box* _box, int n);
	bool   luaT_box_is_primary (struct Box *box);

	void   box_commit (struct box_txn* _txn);
	void   box_rollback (struct box_txn* _txn);

	extern const int object_space_max_idx;
	struct tnt_object* box_tuple_visible (struct tnt_object* _obj, const struct Index* _idx);

	void net_wbuf_add_tuple (struct net_wbuf* _wbuf, struct tnt_object* _obj);
]]

--
-- Сохраняем функцию доступа к переменному списку параметров, так как
-- имя select будет использовано для доступа к таблицам
--
local aselect = select

--
-- Версия модуля. Её нельзя уносить в комментарии, на неё ориентируется
-- часть скриптов, чтобы понимать, под какой версией они запущены
--
__M.VERSION = 2.03

--
-- Экспортируем функцию получения записи из объекта из модуля dyn_tuple
-- как часть модуля Box
--
__M.ctuple = tpl.ctuple

--
-- Экспортируем функцию получения записи из таблицы из модуля dyn_tuple
-- как часть модуля Box
--
__M.tuple = tpl.tuple

--
-- Экпортируем функцию выделения ключа из записи из модуля dyn_tuple
-- как часть модуля Box
--
__M.key = tpl.key

--
-- Регистрируем блок статистики по вызову LUA-функций из запросов
--
-- Здесь можно не бороться с повторной загрузкой, так как stat.new вернёт
-- ссылку на ранее зарегистрированный блок с заданным именем и дубликаты
-- появляться не будут
--
local box_stat = stat.new ("lua.box")

--
-- Зарегистрировать вызов функции с типом вызова, временем выполнения
-- и кодом ответа
--
local function add_stat_exec_lua (_name, _wrap, _rcode, _dtime)
	assert (type (_name) == "string")

	if _wrap == nil then
		_wrap = "direct"
	elseif _wrap == -1 then
		_wrap = "NU"
	elseif _wrap == 0 then
		_wrap = "v0"
	elseif _wrap == 1 then
		_wrap = "v1"
	else
		_wrap = "unknown"
	end

	_rcode = _rcode or 0
	_dtime = _dtime or 0.0
	if _rcode == 0 then
		box_stat:avg (_wrap .. "." .. _name .. ".ok", _dtime)
	else
		box_stat:avg (_wrap .. "." .. _name .. "." .. _rcode, _dtime)
	end
end

--
-- Максимальный номер таблицы
--
local maxidx = tonumber (ffi.C.object_space_max_idx)

--
-- Операции с таблицей
--
local __osp_op = {
	--
	-- Индекс таблицы с заданным номером
	--
	index = function (_self, _i)
		--
		-- Номер индекса
		--
		_i = tonumber (_i)

		--
		-- Всегда проверяем, что индекс существует, так как он может быть
		-- удалён уже после кэширования
		--
		if (_i == nil) or (_i < 0) or (_i >= maxidx) or not _self.__ptr.index[_i] then
			if _i and (_i >= 0) and (_i < maxidx) then
				_self.__indexes[_i] = nil
			end

			error ("no such index: " .. tostring (_i))
		end

		--
		-- Если индекс ранее был закэширован и не изменился, то его и
		-- возвращаем
		--
		if (_self.__indexes[_i] ~= nil) and (_self.__indexes[_i].__ptr == _self.__ptr.index[_i]) then
			return _self.__indexes[_i]
		end

		--
		-- Иначе кэшируем индекс и возвращаем его
		--
		local ix = idx.cast (_self.__ptr.index[_i], _self.__visible, _self.__object, _self.__base)
		_self.__indexes[_i] = ix
		return ix
	end,

	--
	-- Операция выборки данных по заданному индексу для заданного списка
	-- ключей
	--
	-- Возвращаем по одной записи на ключ. Если записи нет, то в таблицу ничего
	-- не добавляется и в качестве результата возращается nil. Если отбирается
	-- только одна запись то как результат она и возвращается. В остальных
	-- случаях возвращается таблица записей в порядке перечисления ключей
	--
	select = function (_self, _ix, ...)
		local ix = _self:index (tonumber (_ix))

		local rs = {}
		for i = 1, aselect ('#', ...) do
			local k = aselect (i, ...)
			local t = nil
			if type (k) == "table" then
				t = ix:find (unpack (k))
			else
				t = ix:find (k)
			end
			if t ~= nil then
				table.insert (rs, t)
			end
		end

		if #rs < 1 then
			return nil
		elseif #rs == 1 then
			return rs[1]
		end
		return rs
	end,

	--
	-- Количество объектов в таблице
	--
	size = function (_self)
		return _self:index (0):size ()
	end,

	--
	-- Объём памяти, занимаемой объектами таблицы
	--
	bytes = function (_self)
		return tonumber (_self.__ptr.obj_bytes)
	end,

	--
	-- Объём памяти, распределённой для объектов таблицы
	--
	slab_bytes = function (_self)
		return tonumber (_self.__ptr.slab_bytes)
	end
}

--
-- Генерируем методы для операций над записями таблицы
--
for _, v in pairs{"add", "replace", "delete", "update"} do
	--
	-- Функция упаковки данных операции
	--
	local op = bop[v]

	--
	-- Операция с возвратом результата (flags = BOX_RETURN_TUPLE (1))
	--
	__osp_op[v .. "_ret"] = function (_self, ...)
		return _self.__object (blb._dispatch (op (_self, 1, ...)), _self.__base)
	end

	--
	-- Операция без возврата результата (flags = 0)
	--
	__osp_op[v .. "_noret"] = function (_self, ...)
		blb._dispatch (op (_self, 0, ...))
	end
end

--
-- Операции без суффиксов эквивалентны операциям с возвратом результата
--
__osp_op.add     = __osp_op.add_ret
__osp_op.replace = __osp_op.replace_ret
__osp_op.update  = __osp_op.update_ret
__osp_op.delete  = __osp_op.delete_ret

--
-- Метатаблица операций с Box-таблицами
--
local __osp_mt = {
	__index = __osp_op,

	__tostring = function (_self)
		return tostring (_self.__ptr)
	end
}

--
-- Операции с шардом
--
local __ushard_op = {
	object_space = function (_self, _n)
		--
		-- Номер таблицы
		--
		_n = tonumber (_n)

		--
		-- Всегда проверяем существование таблицы, так как она может быть
		-- удалена уже после кэширования. Заодно проверяем здесь корректность
		-- параметра n
		--
		local osp = ffi.C.object_space_l (_self.__ptr, _n)
		if osp == nil then
			_self.__spaces[_n] = nil
			error (string.format ("no such object_space: %s", tostring (_n)))
		end

		--
		-- Если таблица ранее уже была закэширована и не изменилась, то её
		-- и возвращаем
		--
		if (_self.__spaces[_n] ~= nil) and (_self.__spaces[_n].__ptr == osp) then
			return _self.__spaces[_n]
		end

		--
		-- Иначе кэшируем таблицу и возвращаем её
		--
		local space = setmetatable
						({
							__base      = _self.__base,
							__object    = _self.__object,
							__visible   = _self.__visible,
							__ptr       = osp,
							n           = osp.n,
							cardinality = osp.cardinality,
							__indexes   = {},
						}, __osp_mt)
		_self.__spaces[_n] = space
		return space
	end,

	--
	-- Операция выборки данных по первичному ключу заданной таблицы для
	-- заданного списка ключей
	--
	select = function (_self, _n, ...)
		return _self:object_space (tonumber (_n)):select (...)
	end,

	--
	-- Является ли данный инстанс лидером шарда
	--
	is_primary = function (_self)
		return ffi.C.luaT_box_is_primary (_self.__ptr)
	end,

	--
	-- Идентификатор шарда
	--
	id = function (_self)
		return ffi.C.box_shard_id (_self.__ptr)
	end,

	--
	-- Версия интерфейса шарда
	--
	-- На текущий момент совпадает с __base, но в общем случае это разные
	-- сущности
	--
	version = function (_self)
		return _self.__base
	end
}

--
-- Генерируем операции с записями таблиц для шарда
--
for _, v in pairs{"add", "replace", "delete", "update"} do
	--
	-- Операция с возвратом результата
	--
	__ushard_op[v .. "_ret"] = function (_self, _n, ...)
		local osp = _self:object_space (_n)
		return osp[v .. "_ret"] (osp, ...)
	end

	--
	-- Операция без возврата результата
	--
	__ushard_op[v .. "_noret"] = function (_self, _n, ...)
		local osp = _self:object_space (_n)
		osp[v .. "_noret"] (osp, ...)
	end
end

--
-- Операции без суффиксов эквивалентны операциям с возвратом результата
--
__ushard_op.add     = __ushard_op.add_ret
__ushard_op.replace = __ushard_op.replace_ret
__ushard_op.update  = __ushard_op.update_ret
__ushard_op.delete  = __ushard_op.delete_ret

--
-- Метатаблица операций с шардом
--
local __ushard_mt = {
	__index = __ushard_op,

	__tostring = function (_self)
		return tostring (_self.__ptr)
	end
}

--
-- Кэш шардов для интерфейсов версии 0
--
local ushards_v0 = {}

--
-- Кэш шардов для интерфейсов версии 1
--
local ushards_v1 = {}

--
-- Текущий шард
--
-- Параметр _uversion задаёт версию интерфейса шардов:
--     0 - версия шардов с полями записей, проиндексированных в диапазоне
--         [0, cardinality - 1]
--     1 - версия шардов с полями записей, проиндексированных стандартным
--         для LUA способом в диапазоне [1, cardinality]
--
function __M.ushard (_uversion)
	--
	-- Проверяем доступность шарда
	--
	-- В случае если данная функция вызвана вне транзакции шард не будет
	-- доступен и здесь вернётся -1. В этом случае работа с данными будет
	-- невозможна и здесь будет сгенерирована ошибка
	--
	local i = ffi.C.shard_box_id ()
	if i < 0 then
		error ("shard is not available")
	end

	--
	-- Определяемся с версией интерфейса к данным
	--
	_uversion = tonumber (_uversion)
	if _uversion == nil then
		_uversion = 0
	end
	if (_uversion ~= 0) and (_uversion ~= 1) then
		error ("wrong version " .. _uversion)
	end

	--
	-- Версия таблиц меняется каждый раз при изменении структуры. Это даёт
	-- возможность перезагружать кэш только при изменении структуры
	--
	local version = ffi.C.box_version ()
	assert (version >= 0)

	--
	-- Параметры версии интерфейса шарда
	--
	-- То, что base совпадает с версией это не обязательно, но в данный
	-- момент это так и мы этим пользуемся для сокращения кода
	--
	local base    = _uversion
	local ushards = nil
	if _uversion == 0 then
		ushards = ushards_v0
	elseif _uversion == 1 then
		ushards = ushards_v1
	else
		say_error ("unsupported ushard version " .. _uversion)
		return nil
	end

	--
	-- Создаём и возвращаем шард выбранной версии
	--
	local cached = ushards[i]
	if (cached == nil) or (cached.__version ~= version) then
		ushards[i] = setmetatable ({
							__base    = base,
							__object  = tpl.object,
							__visible = ffi.C.box_tuple_visible,
							__ptr     = ffi.C.shard_box (),
							__spaces  = {},
							__version = version
						}, __ushard_mt)
	end
	return ushards[i]
end

--
-- Время вывода сообщения об устаревшей функции
--
local tss = {}

--
-- Сообщение об устаревшей функции выводится не чаще чем раз в 60 секунд
--
local function deprecate (_name)
	local ts = tss[_name]

	if (ts == nil) or (os.ev_now () > (ts + 60)) then
		say_warn ("box." .. _name .. " is deprecated")
		tss[_name] = os.ev_now ()
	end
end

--
-- Устаревшие функции модуля
--
-- Устаревшими являются функции, вызываемые без явного обращения к шарду,
-- что не даёт возможности указать версию. Поэтому все эти функции работают
-- только с нулевой версией интерфейса к данным, поскольку это необходимо
-- для обеспечения совместимости с имеющимся кодом
--
local deprecated = {
	"select",

	"add",
	"replace",
	"delete",
	"update",

	"add_ret",
	"replace_ret",
	"delete_ret",
	"update_ret",

	"add_noret",
	"replace_noret",
	"delete_noret",
	"update_noret"
}

--
-- Генерируем реализации устаревших функций
--
for _, name in ipairs (deprecated) do
	__M[name] = function (...)
		deprecate (name)
		local u = __M.ushard ()
		return u[name] (u, ...)
	end
end

--
-- Для реализации устаревших вариантов доступа к таблицам текущего шарда
-- по их номерам в качестве индекса определяем специальный объект
--
local object_space = setmetatable ({}, {
		__index = function (_self, _i)
			deprecate ("object_space")
			return __M.ushard ():object_space (_i)
		end
	})

--
-- Генерируем варианты устаревшего доступа к таблицам текущего шарда:
--    box.object_space_registry[i]
--    box.object_space[i]
--    box.space[i]
--
for _, name in ipairs{"object_space_registry", "object_space", "space"} do
	__M[name] = object_space
end

--
-- Выполнить заданную функцию с заданными аргументами в рамках именованной
-- транзакции
--
-- Все функции, которые работают с данными (как только читающие данные, так и
-- читающие и изменяющие их) должны работать только в рамках транзакций. Это
-- позволяет контролировать корректность потока управления (блокировки шардов,
-- длительные операции и передачу управления с помощью функций fiber.yield и
-- fiber.sleep). В исключительных случаях возможно использование функций
-- чтения данных, которые работают вне транзакций, однако на такие функции
-- налагаются те же ограничения, что и на обработчики iproto-запросов с флагом
-- IPROTO_NONBLOCK. Для этого средства итерирования по данным имеют собственную
-- защиту от переключения контекста
--
-- Для LUA-скриптов, которые запущены в рамках обработки iproto-запроса,
-- транзакции открываются автоматически и явно этого делать не нужно.
-- Для простого примера использования данной функции, см.
-- example_proc.lua:drop_first_tuple
--
-- Функции _txn_alloc и _submit определены и подключены к LUA в moonbox.m
-- и загружаются в составе модуля box.lib
--
function __M.with_named_txn (_uversion, _sid, _name, _cb, ...)
	--
	-- Открываем транзакцию с блокировкой шарда (при завершении транзакции шард
	-- будет автоматически разблокирован). При этом гарантируется, что вложенных
	-- транзакций не возникнет и будут проверены условия работы и соответствующим
	-- образом выставлен режим работы транзакции
	--
	-- Здесь выполнение данной нити может подвисать на ожидании блокировки и
	-- подтверждения конфигурации
	--
	local txn = blb._txn_alloc (_sid, _name)
	if txn == nil then
		return false, "can't start transaction '" .. _name .. "'", 0.0
	end

	--
	-- Шард, с которым будет работать транзакция. Открываем только после
	-- того, как создана транзакция, так как шард создаётся только при
	-- условии открытии транзакции
	--
	local u = __M.ushard (_uversion)
	if u == nil then
		ffi.C.box_rollback (txn)
		return false, "can't open shard with version " .. _uversion ..
						" for txn '" .. _name .. "'", 0.0
	end

	--
	-- Запускаем заданную функцию с перехватом ошибок и трассировкой стека
	-- с упаковкой результатов в виде таблицы с целочисленными индексами
	--
	-- Первым элементов всегда будет признак наличия или отсутствия
	-- исключения
	--
	local rs = {xpcall (_cb, dbg.traceback, u, ...)}
	--
	-- Пишем транзакцию в журнал и подтверждаем или откатываем её в зависимости
	-- от результата выполнения функции и записи в журнал. В данном блоке
	-- транзакция будет обязательно подтверждена или откачена, а шард
	-- разблокирован
	--
	if rs[1] then
		if blb._submit (txn) < 0 then
			ffi.C.box_rollback (txn)
			return false, "can't submit transaction '" .. _name .. "'", 0.0
		else
			ffi.C.box_commit (txn)
		end
	else
		ffi.C.box_rollback (txn)
	end

	--
	-- Возвращаем то, что вернула вызываемая функция развёртывая таблицу
	-- обратно на стек
	--
	return unpack (rs)
end

--
-- Обёртка для выполнения функции с аргументами в рамках транзакции если
-- её имя не существено
--
function __M.with_txn (_uv, _sid, _cb, ...)
	return __M.with_named_txn (_uv, _sid, "lua.unnamed", _cb, ...)
end

--
-- Упаковать в буфер число как 32-х битное беззнаковое целое
--
local function append_u32 (_out, _v)
	ffi.cast (u32p_t, _out:add_alloc (ffi.sizeof (u32_t)))[0] = _v
end

--
-- Упаковка значения в буфер для отправки клиенту
--
local function append_value (_out, _v)
	--
	-- Если это запись, то используем её метод towbuf
	--
	if tpl.isTuple (_v) then
		_v:towbuf (_out)

	--
	-- Для бинарной строки просто пакуем её в буфер как есть. Это позволяет
	-- отправить клиенту произвольные данные
	--
	elseif type (_v) == "string" then
		_out:add_string (_v)

	--
	-- Числа отправляем как 32-х битные беззнаковые целые
	--
	elseif type (_v) == "number" then
		append_u32 (_out, _v)

	--
	-- Другие типы данных в таблице не поддерживаются
	--
	else
		error ("unexpected type of result value: " .. type (_v))
	end
end

--
-- Упаковка результата в буфер для отправки клиенту
--
-- ВНИМАНИЕ!!! Если результат представляет собой таблицу строк (даже если это
--             таблица из одной строки), то перед их записью будет отправлено
--             общее количество записей в таблице, а если результат представляет
--             собой строку то будет отправлена только сама строка без каких-либо
--             дополнительных данных. Поэтому {ffi.string (...)} и ffi.string (...)
--             будут упакованы по разному
--
local function append (_out, _req, _rcode, _res)
	--
	-- Формируем заголовок ответа в буфере с заданным кодом ответа
	--
	local reply = _out:add_iproto_reply (_req, _rcode)

	--
	-- Если возвращается какой-то результат
	--
	if _res ~= nil then
		--
		-- Если результат представляет собой одну запись (поскольку запись это
		-- тоже таблица только специального вида, то эта проверка обязательно
		-- должна идти перед проверкой на тип "table")
		--
		if tpl.isTuple (_res) then
			--
			-- Пакуем число записей как 32-х битное беззнаковое целое
			--
			append_u32 (_out, 1)

			--
			-- Пакуем запись
			--
			_res:towbuf (_out)

		--
		-- Если результат представляет собой таблицу, то пакуем в начале количество
		-- данных в таблице, а затем сами данные
		--
		elseif type (_res) == "table" then
			--
			-- Пакуем количество данных в таблице в виде 32-х битного беззнакового
			-- целого
			--
			append_u32 (_out, #_res)

			--
			-- Пакуем сами данные
			--
			for _, v in ipairs (_res) do
				append_value (_out, v)
			end

		--
		-- Для бинарной строки просто пакуем её в буфер как есть. Это позволяет
		-- отправить клиенту произвольные данные
		--
		elseif type (_res) == "string" then
			_out:add_string (_res)

		--
		-- Если результат представляет собой число, то пакуем его как 32-битное
		-- беззнаковое целое
		--
		elseif type (_res) == "number" then
			append_u32 (_out, _res)

		--
		-- Другие типы результата не поддерживаются
		--
		else
			error ("unexpected type of result: " .. type (_res))
		end
	end

	--
	-- Пересчитываем размер ответа и выполняем трансляцию шарда если нужно
	--
	_out:iproto_fixup (reply)
end

--
-- Метатаблица кэша функций для ускорения их вызова через entry
--
local __fn_cache_mt = {
	--
	-- В данном случае в качестве индекса используем не таблицу операций
	-- а функцию
 	--
	__index = function (_self, _name)
		--
		-- Начинаем с глобального пространства имён
		--
		local fn = _G

		--
		-- Итеративно ищем функцию по всем вложенным пространствам имён
		-- разбивая заданное имя по точкам
		--
		for k in _name:gmatch ("[^%.]+") do
			fn = fn[k]
			if not fn then
				error ("function '" .. _name .. "' not found")
			end
		end

		--
		-- Если найденный объект не является функцией
		--
		if type (fn) ~= "function" then
			error ("'" .. _name .. "' is not a function")
		end

		--
		-- Запоминаем функцию под соответствующим именем, чтобы не искать
		-- при повторном вызове
		--
		_self[_name] = fn

		--
		-- Возвращаем найденную функцию
		--
		return fn
	end
}

--
-- Кэш функций, вызываемых через __entry__
--
local fn_cache = setmetatable ({}, __fn_cache_mt)

--
-- Раз в секунду очищаем кэш, чтобы можно было перезагружать функции в
-- процессе работы octopus
--
-- Использование fiber.loop позволяет не возиться с перезапуском цикла и
-- автоматически ведёт подсчёт статистики. Конфигурации у нас нет, так
-- что просто ничего не задаём
--
fbr.loop ("box_cache_clear", function ()
	--
	-- Сбрасываем кэш
	--
	fn_cache = setmetatable ({}, __fn_cache_mt)

	--
	-- Возвращаем state, sleep. Поскольку состояние нас не интересует,
	-- то просто возвращаем хоть что-то чтобы задать позицию для sleep
	--
	return true, 1
end)

--
-- Список функций для вызова со специальной передачей параметров и упаковкой
-- результата в буфер вывода
--
-- Задаём специальный режим связи с данными в таблице при которой если на
-- ключ таблицы остаётся ссылка только в данной таблице, то данные будут
-- удалены при сборке мусора. Таким образом когда функция, обёрнутая во
-- wrap, будет удалена из всех мест кроме данной таблицы то она будет
-- удалена и из данной таблицы
--
local wrapped = setmetatable ({}, {__mode = "k"})

--
-- Вызов заданной функции с параметрами из запроса (из moonbox.m). Все параметры
-- передаются в виде строк, отдельных типов для передачи чисел или каких-то
-- структур не предусмотрено, разработчик функции должен сам декодировать
-- переданные данные.
--
-- Всего реализовано три варианта, которые выбираются разработчиком функции:
--     0. самый простой вариант, когда определяется глобальная функция, которой
--        на вход передаются буфер для формирования результата, iproto-запрос
--        и параметры, переданные в запросе. Разработчик функции должен сам
--        вывести результат в буфер в виде корректного iproto-ответа. Необходимо
--        учитывать, что при вызове будет открыта транзакция в соответствии с
--        запросом EXEC_LUA или EXEC_LUA_RO. Буфер для формирования результата
--        можно использовать непосредственно без использования врЕменного буфера.
--        В случае ошибки (error) ранее записанные в буфер данные будут удалены
--        и будет сформирован корректный ответ с сообщением об ошибке. Любые
--        результаты, возвращённые функцией в return будут проигнорированы. Этот
--        вариант очень хорош если нужно писать максимально эффективные функции,
--        которые используют при работе минимум памяти LUA
--
--     1. второй вариант упрощает разработку функций, так как разработчику не надо
--        самому заботиться об упаковке данных в буфер. На вход функции передаются
--        только параметры, переданные в запросе. В качестве результата ожидается
--        возврат пары: код ответа в виде целого числа и значения типов:
--            * целое число (которое будет упаковано в беззнаковое 32-х битное
--              целое);
--            * строка, которая будет возвращена как есть без дополнительного
--              обёртывания (таким образом можно возвращать произвольные данные);
--            * запись (tuple), которая эквивалентна возврату таблицы с одной
--              записью;
--            * таблица, для которой будет отправлено число строк таблицы в виде
--              32-х битного беззнакового целого и в произвольном сочетании:
--                  * целые числа (которые будут упакованы в 32-х битные беззнаковые
--                    целые);
--                  * строки, которые будут передаваться как есть даже без указания
--                    длины (это даёт возможность представлять в виде строк любые
--                    данные);
--                  * записи (tuple).
--        Чтобы определить такую функцию нужно обернуть её определение через
--        вызов специальной функции box.wrap_vNU (box.wrap_old -- как вариант
--        для обратной совместимости). Функция может вернуть только код ответа,
--        если нужно вернуть только его или не возвращать ничего, если устраивает
--        OK в качестве кода ответа. Поля записей (tuple), возвращаемых при
--        доступе к таблицам, при таком варианте вызова всегда индексируются
--        начиная с 0 (для обратной совместимости). Доступ к данным шарда,
--        с которым связана транзакция, нужно получать самостоятельно через
--        глобальную функцию box.ushard () или использовать глобальные функции
--        box.update, box.replace, box.delete и box.object_space, которые
--        оставлены для обратной совместимости
--
--     2. третий вариант по сути эквивалентен второму варианту, за исключением
--        того, что первым параметром будет передан объект шарда, при обращении
--        к которому была вызвана функция. Чтобы определить такую функцию нужно
--        обернуть её определение через вызов специальной функции box.wrap_v0
--        (box.wrap -- как вариант для обратной совместимости) если требуется
--        индексация полей записей извлекаемых из таблиц (tuple) начиная с 0
--        или box.wrap_v1 если требуется индексация полей записей начиная с 1
--        как это принято для массивов LUA
--
function __M_box.__entry__ (_name, _out, _req, ...)
	--
	-- Преобразуем безтиповые указатели во внутренние типы LUA для удобства
	-- использования в вызываемых процедурах
	--
	_out = net.wbuf_ptr_t (_out)
	_req = iproto_ptr_t (_req)

	--
	-- Засекаем время начала выполнения функции
	--
	local a = os.ev_time ()

	--
	-- Результаты вызова функции
	--
	local rcode = nil
	local res   = nil

	--
	-- Получаем код функции с заданным именем
	--
	local proc = fn_cache[_name]

	--
	-- Версия способа вызова и возврата результата
	--
	local wrap = wrapped[proc]

	--
	-- Если используется неверсионированный вызов функции
	--
	if wrap == nil then
		proc (_out, _req, ...)

	--
	-- Иначе используется версионированный вызов функции
	--
	else
		--
		-- Если используется вызов функции с передачей шарда версии 0 в
		-- качестве первого параметра
		--
		if wrap == 0 then
			rcode, res = proc (__M.ushard (0), ...)
		--
		-- Если используется вызов функции с передачей шарда версии 1 в
		-- качестве первого параметра
		--
		elseif wrap == 1 then
			rcode, res = proc (__M.ushard (1), ...)
		--
		-- Иначе используется вызов функции только с передачей заданных
		-- в запросе параметров без шарда
		--
		elseif wrap == -1 then
			rcode, res = proc (...)
		--
		-- Ошибка: неизвестная версия враппинга
		--
		else
			error ("unsupported wrap version " .. wrap)
		end

		--
		-- Упаковываем результат в выходной буфер
		--
		append (_out, _req, rcode, res)
	end

	--
	-- Время выполнения функции
	--
	local dtime = 1000.0*(os.ev_time () - a)

	--
	-- Статистика по общему времени выполнения LUA-функций
	--
	box_stat:avg ("cpu", dtime)

	--
	-- Общее число завершённых вызовов функции в разрезе способов вызова
	-- и кодов результата с оценкой времени выполнения (в миллисекундах)
	--
	add_stat_exec_lua (_name, wrap, rcode, dtime)
end

--
-- Версия передачи параметров в функцию без шарда, но с упаковкой результатов
-- в выходной буфер через специальную функцию append (wrap_N(o)U(shard))
--
function __M.wrap_vNU (_proc)
	if type (_proc) ~= "function" then
		return nil
	end

	wrapped[_proc] = -1
	return _proc
end

--
-- Версия передачи параметров в функцию с шардом версии 0 и с упаковкой
-- результатов в выходной буфер через специальную функцию append
--
function __M.wrap_v0 (_proc)
	if type (_proc) ~= "function" then
		return nil
	end

	wrapped[_proc] = 0
	return _proc
end

--
-- Версия передачи параметров в функцию с шардом версии 1 и с упаковкой
-- результатов в выходной буфер через специальную функцию append
--
function __M.wrap_v1 (_proc)
	if type (_proc) ~= "function" then
		return nil
	end

	wrapped[_proc] = 1
	return _proc
end

--
-- Для совместимости даём возможность использовать версию без шарда
-- и под именем wrap_old
--
-- Сейчас считается что это не устаревший, а просто один из вариантов
-- вызовов процедуры
--
__M.wrap_old = __M.wrap_vNU

--
-- Для совместимости в качестве базовой используем версию wrap_v0
--
__M.wrap = __M.wrap_v0

--
-- Возвращаем определения модуля как результат require
--
return __M
