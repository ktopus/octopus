local sddump = sddump

local assert, error, print, type, pairs, ipairs, table, setmetatable, getmetatable =
      assert, error, print, type, pairs, ipairs, table, setmetatable, getmetatable

local string, tostring, tonumber =
      string, tostring, tonumber

local rawget, rawset = rawget, rawset
local printf = printf
local say_info, say_error, say_warn = say_info, say_error, say_warn

local ffi, bit, debug = require("ffi"), require("bit"), require("debug")
local index = require('index')
local fiber = require("fiber")
local os = require('os')
local netmsg_ptr = require("net").netmsg_ptr
local object, varint32, packer = object, varint32, packer
local safeptr, assertarg = safeptr, assertarg
local lselect = select
local pcall, xpcall, error, traceback = pcall, xpcall, error, debug.traceback
local unpack = unpack

local dyn_tuple = require('box.dyn_tuple')
local box_op = require('box.op')
require('box.string_ext')
for k, v in pairs(require('box.cast')) do
	_G[k] = v
end

--
-- Регистрируем блок статистики по вызову LUA-функций из запросов
--
-- Здесь можно не бороться с повторной загрузкой, так как stat.new вернёт
-- ссылку на ранее зарегистрированный блок с заданным именем и дубликаты
-- появляться не будут
--
require('stat')
local box_stat = stat.new('lua.box')

--
-- Зарегистрировать вызов функции
--
-- Так же используется для регистрации вызова not_wrapped-функций как в
-- целом, так и по каждой функции в отдельности
--
local function add_stat_exec_lua(_name)
	box_stat:add1(_name)
end

--
-- Зарегистрировать успешный вызов функции
--
local function add_stat_exec_lua_ok(_name)
	box_stat:add1(_name..".ok")
end

--
-- Зарегистрировать вызов функции с заданным кодом ответа
--
local function add_stat_exec_lua_rcode(_name, _rcode)
	if (_rcode == 0) then
		add_stat_exec_lua_ok(_name)
	else
		add_stat_exec_lua(_name.."."..tostring(_rcode))
	end
end

local _G = _G

module(...)

VERSION = 2.02

local function cache_call(table, k)
    local v = table[k]
    if v then return v end
    v = table.__ctor(k)
    table[k] = v
    return v
end
local function cache(fun)
    return setmetatable({__ctor = fun}, {__call = cache_call })
end

user_proc = {}

ffi.cdef[[
struct object_space {
	int n;
	int cardinality;
	int statbase;
	size_t obj_bytes;
	size_t slab_bytes;
	const struct BasicIndex *index[10];
};
struct Box;
struct Box* shard_box ();
int    box_shard_id (struct Box* _box);
int    shard_box_id ();
int    box_opstate ();
int    box_version ();
struct object_space* object_space_l (struct Box* _box, int n);
bool   box_is_primary (struct Box *box);
int    shard_box_next_primary_n (int n);

struct box_txn* box_txn_alloc (int _sid, const char* _name, bool _rlock);
int    box_submit (struct box_txn* _txn);
void   box_commit (struct box_txn* _txn);
void   box_rollback (struct box_txn* _txn);

extern const int object_space_max_idx;
struct tnt_object* box_tuple_visible (struct tnt_object* _obj);
]]

--
-- Функция _dispatch определена и подключена к LUA в moonbox.m
--
local function dispatch(op, body, len)
	return object(_dispatch(op, body, len))
end

local maxidx = tonumber(ffi.C.object_space_max_idx)

--
-- Доступ к таблице
--
local object_space_mt = {
	__index = {
		index = function (self, i)
			--
			-- Номер индекса
			--
			i = tonumber(i)

			--
			-- Всегда проверяем, что индекс существует, так как он может быть
			-- удалён уже после кэширования
			--
			if (i == nil) or (i < 0) or (i >= maxidx) or (self.__ptr.index[i] == nil) then
				if (i ~= nil) and (i >= 0) and (i < maxidx) then
					self.__indexes[i] = nil
				end

				error("no such index: %s", tostring(i))
			end

			--
			-- Если индекс ранее был закэширован и не изменился, то его и
			-- возвращаем
			--
			if (self.__indexes[i] ~= nil) and (self.__indexes[i].__ptr == self.__ptr.index[i]) then
				return self.__indexes[i]
			end

			--
			-- Иначе кэшируем индекс и возвращаем его
			--
			local ind = index.cast(self.__ptr.index[i])
			ind.__visible = ffi.C.box_tuple_visible
			self.__indexes[i] = ind
			return ind
		end,

		size = function (self)
			return self:index(0):size()
		end,

		bytes = function (self)
			return tonumber(self.__ptr.obj_bytes)
		end,

		slab_bytes = function (self)
			return tonumber(self.__ptr.slab_bytes)
		end,
	},
	__tostring = function(self)
		return tostring(self.__ptr)
	end
}

for _, v in pairs{'add', 'replace', 'delete', 'update'} do
    local pack = box_op.pack[v]
    object_space_mt.__index[v .. '_ret'] = function (object_space, ...)
        return dispatch(pack(1 --[[ flags = BOX_RETURN_TUPLE ]], object_space.n, ...))
    end
    object_space_mt.__index[v .. '_noret'] = function (object_space, ...)
        _dispatch(pack(0, object_space.n, ...))
    end
end
object_space_mt.__index.add     =     object_space_mt.__index.add_ret
object_space_mt.__index.replace =     object_space_mt.__index.replace_ret
object_space_mt.__index.update  =     object_space_mt.__index.update_ret
object_space_mt.__index.delete  =     object_space_mt.__index.delete_ret

object_space_mt.__index.select = function (self, ...)
    local index = self:object_space(self.n):index(0)
    local result = {}
    for k = 1, lselect('#', ...) do
        result[k] = index[lselect(k, ...)]
    end
    return result
end

--
-- Реализация доступа к таблицам шарда
--
local ushard_mt = {
	__index = {
		object_space = function (self, n)
			--
			-- Номер таблицы
			--
			n = tonumber(n)

			--
			-- Всегда проверяем существование таблицы, так как она может быть
			-- удалена уже после кэширования. Заодно проверяем здесь корректность
			-- параметра n
			--
			local ptr = ffi.C.object_space_l(self.__ptr, n)
			if ptr == nil then
				self.__spaces[n] = nil
				error(string.format("no such object_space: %s", tostring(n)))
			end

			--
			-- Если таблица ранее уже была закэширована и не изменилась, то её
			-- и возвращаем
			--
			if (self.__spaces[n] ~= nil) and (self.__spaces[n].__ptr == ptr) then
				return self.__spaces[n]
			end

			--
			-- Иначе кэшируем таблицу и возвращаем её
			--
			local space = setmetatable({
								__shard = self,
								__ptr = ptr,
								n = ptr.n,
								cardinality = ptr.cardinality,
								__indexes = {},
							}, object_space_mt)
			self.__spaces[n] = space
			return space
		end,

		is_primary = function(self)
			return ffi.C.box_is_primary(self.__ptr)
		end,

		id = function(self)
			return ffi.C.box_shard_id(self.__ptr)
		end,

		__tostring = function(self)
			return tostring(self.__ptr)
		end
	}
}

for _, v in pairs{'add', 'replace', 'delete', 'update'} do
    local pack = box_op.pack[v]
    ushard_mt.__index[v..'_ret'] = function (shard, n, ...)
        return dispatch(pack(1, n, ...))
    end
    ushard_mt.__index[v..'_noret'] = function (shard, n, ...)
        _dispatch(pack(0, n, ...))
    end
end

ushard_mt.__index.add     = ushard_mt.__index.add_ret
ushard_mt.__index.replace = ushard_mt.__index.replace_ret
ushard_mt.__index.update  = ushard_mt.__index.update_ret
ushard_mt.__index.delete  = ushard_mt.__index.delete_ret

local ushards = {}
local function ushard()
    local i = ffi.C.shard_box_id()
    if i < 0 then
        return nil
    end

    local version = ffi.C.box_version()
    local cached = ushards[i]
    if cached == nil or cached.__version ~= version then
        ushards[i] = setmetatable({
            __ptr = ffi.C.shard_box(),
            __spaces = {},
            __version = version
        }, ushard_mt)
    end
    return ushards[i]
end
_M.ushard = ushard

function _M.next_primary_ushard_n(n)
    return ffi.C.shard_box_next_primary_n(n)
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
-- example_proc.m:drop_first_tuple
--
function with_named_txn (_sid, _name, _cb, ...)
	--
	-- Открываем транзакцию с блокировкой шарда (при завершении транзакции шард
	-- будет автоматически разблокирован). При этом гарантируется, что вложенных
	-- транзакций не возникнет и будут проверены условия работы и соответствующим
	-- образом выставлен режим работы транзакции
	--
	local txn = ffi.C.box_txn_alloc (_sid, _name, true)
	if txn == nil then
		return false, "no such shard or can't start transaction '" .. _name .. "'"
	end

	--
	-- Запускаем заданную функцию (предполагается, что все исключения будут
	-- перехвачены внутри данного вызова, иначе транзакция зависнет)
	--
	local ret = {xpcall (_cb, traceback, ushard(), ...)}
	local ok  = ret[1]
	--
	-- Пишем транзакцию в журнал и подтверждаем или откатываем её в зависимости
	-- от результата выполнения функции и записи в журнал. В данном блоке
	-- транзакция будет обязательно подтверждена или откачена, а шард
	-- разблокирован
	--
	if ok then
		if ffi.C.box_submit (txn) < 0 then
			ffi.C.box_rollback (txn)
			return false, "can't submit trasaction '" .. _name .. "'"
		else
			ffi.C.box_commit (txn)
		end
	else
		ffi.C.box_rollback (txn)
	end

	--
	-- Возвращаем то, что вернула вызываемая функция
	--
	return unpack (ret)
end

--
-- Обёртка для выполнения функции с аргументами в рамках транзакции если
-- её имя не существено
--
function with_txn (_sid, _cb, ...)
	return with_named_txn (_sid, "lua.unnamed", _cb, ...)
end

do
    local ts = os.ev_now()
    local function deprecate(name)
        if os.ev_now() > ts + 10 then
            say_warn("box."..name.." is deprecated")
            ts = os.ev_now()
        end
    end
    local deprecated = {'select', 'add', 'replace', 'delete', 'update',
                        'add_ret', 'replace_ret', 'delete_ret', 'update_ret',
                        'add_noret', 'replace_noret', 'delete_noret', 'update_noret'}
    for _, name in ipairs(deprecated) do
        _M[name] = function (...)
            deprecate(name)
            local sh = ushard()
            return sh[name](sh, ...)
        end
    end
    local object_space = setmetatable({},
        { __index = function (t, i)
            deprecate("object_space")
            return ushard():object_space(i)
        end}
    )
    for _, name in ipairs{'object_space_registry', 'space', 'object_space'} do
        _M[name] = object_space
    end
end

--
-- Получить данные записи из объекта
--
function ctuple(obj)
	assert(obj ~= nil and obj.__tuple ~= nil)
	return obj.__tuple
end

--
-- Пустая мета-таблица только для обозначения таблицы как записи
--
local tuple_mt = {}

--
-- Обозначить таблицу или заданный набор параметров как записи
--
function tuple(...)
	local farg = lselect(1, ...)
	if (type(farg) == 'table') then
		return setmetatable(farg, tuple_mt)
	else
		return setmetatable({...}, tuple_mt)
	end
end

local wrapped = setmetatable({}, {__mode = "k"})
function wrap(proc_body)
        if type(proc_body) ~= "function" then
                return nil
        end
        wrapped[proc_body] = true

        return proc_body
end

function wrap_old(proc_body)
        if type(proc_body) ~= "function" then
                return nil
        end
        wrapped[proc_body] = 'old'

        return proc_body
end

local u32ptr = ffi.typeof('uint32_t *')
local uintptr = ffi.typeof('uintptr_t')
local u32buf = ffi.new('uint32_t[1]')
local p = packer()

ffi.cdef 'void net_tuple_add(struct netmsg_head *h, struct tnt_object *obj);'

--
-- Упаковка объекта в буфер для отправки клиенту
--
-- Поддерживаются только бинарные строки и записи
--
local function append_value(out, v)
	--
	-- Для бинарной строки просто пакуем её в буфер
	--
	if type(v) == "string" then
		out:add_iov_string(v)

	--
	-- Если это запись с уже имеющейся бинарной версией, то пакуем эту
	-- версию ничего не перепаковывая
	--
	elseif type(v) == "table" and v.__obj then
		ffi.C.net_tuple_add(out, v.__obj)

	--
	-- Если бинарной версии нет, но при этом таблица обозначена как
	-- запись
	--
	elseif type(v) == "table" and getmetatable(v) == tuple_mt then
		--
		-- Добавляем место под bsize и cardinality
		--
		p:string("....----")

		--
		-- Теперь пакуем в запись все поля таблицы
		--
		for i = 1, #v do
			p:field(v[i])
		end

		--
		-- Теперь можно задать поля в начале записи
		--
		local u32 = ffi.cast(u32ptr, p.ptr)
		u32[0] = p:len() - 8 -- bsize = общему размеру записи минус место под
							 -- bsize и cardinality
		u32[1] = #v
		out:add_iov_dup(p:pack())
	else
		error("unexpected type of result: " .. type(v), 2)
	end
end

--
-- Упаковка результата в буфер для отправки клиенту
--
local function append(result, out)
	out = netmsg_ptr(out)
	p:reset()

	--
	-- Если результат представляет собой список, то пакуем вначале количество
	-- данных в списке, а затем сами данные. Для ускорения работы с наиболее
	-- часто встречающимися случаями сделаны хуки (для избежания цикла)
	--
	if type(result) == "table" then
		u32buf[0] = #result
		out:add_iov_dup(u32buf, 4)

		if #result == 1 then
			append_value(out, result[1])
		elseif #result == 2 then
			append_value(out, result[1])
			append_value(out, result[2])
		elseif #result == 3 then
			append_value(out, result[1])
			append_value(out, result[2])
			append_value(out, result[3])
		else
			for _, v in ipairs(result) do
				append_value(out, v)
			end
		end
	--
	-- Если результат представляет собой число, то пакуем его как 32-битное
	-- беззнаковое целое
	--
	elseif type(result) == "number" then
		out:add_iov_string(string.tou32(result))
	--
	-- Другие варианты результата не поддерживаются
	--
	else
		error("unexpected type of result: " .. type(result), 2)
	end
end

--
-- Кэш функций для ускорения их вызова через entry
--
local fn_cache_mt = {__index = function(t, name)
	--
	-- Глобальное пространство имён
	--
	local fn = _G

	--
	-- Итеративно ищем функцию по всем вложенным пространствам имён
	-- разбивая заданное имя по точкам
	--
	for k in name:gmatch('[^%.]+') do
		fn = fn[k]
		if not fn then
			error("function '"..name.."' not found")
		end
	end

	--
	-- Если найденный объект не является функцией
	--
	if type(fn) ~= 'function' then
		error("'"..name.."' is not a function")
	end

	--
	-- Запоминаем функцию под соответствующим именем, чтобы не искать
	-- при повторном вызове
	--
	t[name] = fn

	--
	-- Возвращаем найденную функцию
	--
	return fn
end}
local fn_cache = setmetatable({}, fn_cache_mt)

--
-- Раз в секунду очищаем кэш, чтобы можно было перезагружать функции в
-- процессе работы octopus
--
local function clear_cache()
	while true do
		fiber.sleep(1)
		fn_cache = setmetatable({}, fn_cache_mt)
	end
end
fiber.create(clear_cache)

--
-- Вызов заданной функции с параметрами
--
-- Всего реализовано три варианта, которые выбираются разработчиком функции:
--     0. самый простой вариант, когда просто определяется глобальная
--        функция, которой на вход передаются буфер для формирования
--        результата, iproto-запрос и параметры, переданные в вызове.
--        Разработчик функци должен сам разобрать все параметры и
--        вывести результат в буфер в виде корректного iproto-ответа.
--        Необходимо учитывать, что при вызове будет открыта транзакция
--        в соответствии с запросом EXEC_LUA или EXEC_LUA_RO. Буфер для
--        формирования результата временный, так что его можно использовать
--        непосредственно для формирования результата в случае ошибки буфер
--        будет очищен и будет сформирован корректный ответ с сообщением об
--        ошибке
--
--     1. второй вариант упрощает разработку функций, так как разработчику
--        не надо самому заботиться об упаковке данных в буфер. На вход
--        функции передаются только параметры, переданные в запросе. В
--        качестве результата ожидается возврат кода результата в виде
--        целого числа и либо целое число (которое будет упаковано в 32-х
--        битное целое) либо таблицу, которая может содержать либо бинарные
--        строки, либо записи таблиц. Чтобы определить такую функцию нужно
--        обернуть её определение в вызов специальной функции box.wrap_old
--
--     2. третий вариант по сути эквивалентен предыдущему варианту, за
--        исключением того, что первым параметром будет передан объект
--        шарда, при обращении к которому вызвана функция. Чтобы определить
--        такую функцию нужно обернуть её определение в вызов специальной
--        функции box.wrap. Этот вариант является наиболее предпочтительным
--        при разработке LUA-функций обработки данных шардов
--
function entry(name, wbuf, request, ...)
	--
	-- Общее число вызовов функции с заданным именем
	--
	add_stat_exec_lua(name)

	--
	-- Получаем код функции из кэша
	--
	local proc = fn_cache[name]
	--
	-- Вариант способа вызова и возврата результата
	--
	local w = wrapped[proc]
	--
	-- Если используется вызов со стандартной упаковокой результата
	--
	if w then
		local rcode, res
		--
		-- Если используется вызов функции с передачей шарда в качестве
		-- первого параметра
		--
		if w == true then
			rcode, res = proc(ushard(), ...)
		--
		-- Если используется вызов функции только с передачей заданных
		-- в запросе параметров
		--
		else
			rcode, res = proc(...)
		end

		--
		-- Общее число вызовов функции с данным кодом ответа
		--
		add_stat_exec_lua_rcode(name, rcode)

		--
		-- Функция упаковки результата, код ответа и результат для упаковки
		--
		return append, rcode, res
	end

	--
	-- Просто вызваем функцию, которая должна самостоятельно упаковать
	-- код ответа и результат в буфер для передачи клиенту
	--
	add_stat_exec_lua("not_wrapped")
	add_stat_exec_lua(name..".not_wrapped")
	proc(netmsg_ptr(wbuf), request, ...)
	add_stat_exec_lua_ok(name)
end
