local box = require("box")
local index = require("index")
local ffi = require("ffi")
local string, tonumber, table, box, select = string, tonumber, table, box, select

dump = dump or {}
local dump = dump

module(...)

-- Возвращает все кортежи начиная с начала индекса или с элемента, следующего за переданным в аргументах после limit
-- Предпалагается использование в первый раз с пустым ключом, дальше передается ключ из последнего кортежа предыдущей выдачи,
-- поэтому первая запись при повторных вызовах игнорируется
dump.iterator = box.wrap(function (ushard, obj_space_num, idx_num, limit, ...)
	local os = ushard:object_space(obj_space_num)
	local idx = os:index(idx_num)
	local result = {}

        -- Размер кортежа (ключа) в запросе
        local keylen = select('#', ...)

        -- Конфигурация индекса, по которому итерируемся
        local idxconf = idx.__ptr.conf

        -- Ключ в запросе должен быть или пустой или совпадать с выбранным индексом
        if keylen ~= 0 and keylen ~= idxconf.cardinality then
                error(string.format("index cardinality (%d) do not match key length (%d)", idxconf.cardinality, keylen))
        end

        -- Преобразуем кортеж из запроса из бинарных данных в конкретные типы,
        -- согласно конфигурации индекса.
        -- Это нужно потому, что далее метод iter (diter) у индекса принимает только типизированные данные на вход
        local key = {}
        if keylen > 0 then
                for i = 0, idxconf.cardinality - 1 do
                        local fdata = select(i+1, ...)
                        local f = nil
                        local ftype = tonumber(idxconf.field[i].type)
                        if ftype == ffi.C.UNUM8 then
                                f = string.getu8(fdata)
                        elseif ftype == ffi.C.SNUM8 then
                                f = string.geti8(fdata)
                        elseif ftype == ffi.C.UNUM16 then
                                f = string.getu16(fdata)
                        elseif ftype == ffi.C.SNUM16 then
                                f = string.geti16(fdata)
                        elseif ftype == ffi.C.UNUM32 then
                                f = string.getu32(fdata)
                        elseif ftype == ffi.C.SNUM32 then
                                f = string.geti32(fdata)
                        elseif ftype == ffi.C.UNUM64 then
                                f = string.getu64(fdata)
                        elseif ftype == ffi.C.SNUM64 then
                                f = string.geti64(fdata)
                        else
                                f = fdata
                        end
                        table.insert(key, f)
                end
        end

        if limit == nil then
                limit = 1024
        else
                limit = tonumber(limit)
	end

	local next, state
	if idx:type() == 'TREE' then
		next, state = idx:diter('forward', table.unpack(key))
	else
		next, state = idx:iter(table.unpack(key))
	end

        -- Если начинаем не с начала индекса, то пропускаем первую запись, поскольку ее выдали в прошлой выдаче
        if keylen ~= 0 then
                next(state)
        end

	for tuple in next, state do
		table.insert(result, tuple)
		limit = limit - 1
		if limit == 0 then
			break
		end
	end

	return 0, result
end)
