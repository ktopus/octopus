local G = _G
local bit = bit
local ffi = require("ffi")

local print = print
local assert = assert
local error = error
local tonumber = tonumber
local require = require
local pcall = pcall

module(...)

local C = ffi.C

local netmsg_t = ffi.typeof('struct netmsg *')
iproto_ptr = ffi.typeof('struct iproto *')
local iproto_ptr_t = ffi.typeof('struct iproto *')
local iproto_t = ffi.typeof('struct iproto')
local iproto_retcode0_t = ffi.typeof('struct iproto_retcode_0')

local ref -- forward decl

local netmsg_op = {}
function netmsg_op:add_iov_dup(obj, len) C.net_add_iov_dup(self, obj, len) end
function netmsg_op:add_iov_ref(obj, len, v) C.net_add_ref_iov(self, v or ref(obj), obj, len) end
function netmsg_op:add_iov_string(str)
    if #str < 512 then
        C.net_add_iov_dup(self, str, #str)
    else
        C.net_add_ref_iov(self, ref(str), str, #str)
    end
end
function netmsg_op:add_iov_iproto_header(request)
   assert(request ~= nil)
   local request = ffi.new(iproto_ptr_t, request)
   local header = ffi.new(iproto_retcode0_t, request.msg_code, request.shard_id, 4, request.sync)
   self:add_iov_ref(header, ffi.sizeof(iproto_retcode0_t))
   return header
end

local netmsg_head_t = ffi.metatype(ffi.typeof('struct netmsg_head'), { __index = netmsg_op,
								       __gc = C.netmsg_head_dealloc })
netmsg_ptr = ffi.typeof('struct netmsg_head *')
function netmsg()
   local h = netmsg_head_t()
   ffi.C.netmsg_head_init(h, nil)
   return h
end

function iproto_copy(req)
   local c = ffi.new(iproto_t, req.data_len)
   ffi.copy(c, req, ffi.sizeof(c))
   return c
end

--
-- Глобальный массив объектов LUA, которые отправляются через буфер netmsg
-- и которые не должны чиститься Garbage Collector'ом до момента явного
-- удаления из буфера
--
-- Идея состоит в том, что LUA на самом деле хранит ссылки на переменные
-- и поэтому до тех пор, пока существует хоть одна ссылка не переменную
-- память под неё не будет освобождена, поэтому запоминаем переменную в
-- глобальном массиве и возвращаем в качестве указателя положение переменной
-- в этом массиве после специального преобразования, позволяющего отличить
-- такие "указатели" от обычных указателей
--
-- Изначально свободных слотов в данном массиве нет (в нулевой позиции
-- находится 0)
--
local ref_registry = {[0]=0}

ref = function(obj)
	--
	-- В нулевой позиции массива находится индекс первого свободного слота
	-- в списке свободных слотов
	--
	local ref = ref_registry[0]
	--
	-- Если в массиве есть свободные слоты, то запоминаем в нулевой позиции
	-- массива следующий свободный слот
	--
	if ref > 0 then
		ref_registry[0] = ref_registry[ref]
	--
	-- Если свободного слота нет, то добавляем переменную в конец массива
	--
	else
		ref = #ref_registry + 1
	end

	--
	-- Запоминаем ссылку на переменную в слоте в заданной позции
	--
	ref_registry[ref] = obj

	--
	-- Сдвигаем позицию LUA-объекта в ref_registry на один бит вправо и
	-- устанавливаем младший бит в 1, чтобы отличать такие ссылки от
	-- C-объектов (C-объекты всегда выравниваются в памяти поэтому для
	-- них младший бит адреса всегда 0)
	--
	return ref*2 + 1
end

G.ref = ref

--
-- Функция освобождения ссылок на LUA-переменные из заданной области буфера
--
-- То, что (from + count) <= m.count гарантируется вызывающей функцией
--
function G.__netmsg_unref(m, from, count)
	local m = netmsg_t(m)
	for i = from, (from + count) do
		--
		-- Указатель на объект в заданной позиции
		--
		local ref = tonumber(m.ref[i])

		--
		-- Если это переменная LUA (установлен младший бит)
		--
		if bit.band(ref, 1) == 1 then
			--
			-- Сдвигаем "указатель" вправо на один бит преобазуя его в индекс
			-- переменной в глобальном массиве
			--
			ref = bit.rshift(ref, 1)
			--
			-- Освобождаем ссылку на переменную в глобальном массиве объектов
			-- LUA запоминая в ней вместо объекта позицию предыдущего свободного
			-- слота в массиве
			--
			ref_registry[ref] = ref_registry[0]
			--
			-- Помещаем позицию освобождённого слота в нулевой слот массива.
			-- Таким образом все свободные слоты оказываются связанными в
			-- список
			--
			ref_registry[0] = ref

			--
			-- Здесь уже нет ссылок на переменную LUA в глобальном массиве и
			-- Garbage Collector может освободить занимаемую ею память
			--
		end
	end
end
