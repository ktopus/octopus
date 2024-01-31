local box = require ("box")
local ffi = require ("ffi")

local tonumber = tonumber
local print    = print

user_proc = user_box or {}
local user_proc = user_proc

module (...)

ffi.cdef [[
	int box_meta_truncate (int _id, int _n);
]]

--
-- Удалить все записи из заданной таблицы заданного шарда
--
-- @param[in] _id числовой идентификатор шарда
-- @param[in] _n числовой идентификатор таблицы
--
-- Запускать через интерфейс администатора нужно в виде:
--     * для вывода результата непосредственно в консоли администратора:
--           exec lua return user_proc.meta_truncate(.., ..)
--     * для вывода результата в лог инстанса:
--           exec lua =user_proc.meta_truncate(.., ..)
--
function meta_truncate (_id, _n)
	_id = tonumber (_id)
	if _id == nil then
		return "error: shard number is not defined"
	end

	_n = tonumber (_n)
	if _n == nil then
		return "error: object space number is not defined"
	end

	local r = ffi.C.box_meta_truncate (_id, _n)
	if r == 0 then
		return "ok"
	elseif r == -1 then
		return "error: can't run meta_truncate inside iproto handler, use admin interface or TRUNCATE iproto command"
	elseif r == -2 then
		return "error: shard " .. _id .. " is out of range"
	elseif r == -3 then
		return "error: object space " .. _n .. " is out of range"
	elseif r == -4 then
		return "error: shard " .. _id .. " is not exist"
	elseif r == -5 then
		return "error: shard " .. _id .. " is not a Box"
	elseif r == -6 then
		return "error: object space " .. _n .. " in shard " .. _id .. " is not exist"
	elseif r == -7 then
		return "error: can't run meta_truncate on shard " .. _id .. " in follower mode"
	elseif r == -8 then
		return "error: shard " .. _id .. " object space " .. _n .. " run meta_truncate faild (see log for detail)"
	else
		return "error: shard " .. _id .. " object space " .. _n .. " run meta_truncate faild (unknown result, call for developers)"
	end
end

--
-- Запоминаем функцию в глобальной таблице для её вызова через интерфейс
--
user_proc.meta_truncate = meta_truncate
