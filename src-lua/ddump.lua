--
-- Отладочная функция ddump, позволяющая распечатать в читабельном виде
-- любую переменную
--
local dbg = require ("debug")

local ref = {}
local closure_count = 0
local write = io.write

local fdisp
local disp

local function _fill_ref (_v)
	local fill = fdisp[type (_v)]
	if fill then
		fill (_v)
	end
end

local function _add_ref (_v)
	local cnt = (ref[_v] or 0) + 1
	ref[_v] = cnt
	return cnt
end

fdisp = {
	["function"] = function (_v)
		if _add_ref (_v) ~= 1 then
			return
		end

		if dbg.getupvalue (_v, 1) ~= nil then
			local i = 1
			while true do
				local name, upvalue = dbg.getupvalue (_v, i)
				if name == nil then
					break
				end

				_fill_ref (upvalue)
				i = i + 1
			end
		end
	end,

	["table"] = function (_v)
		if _add_ref (_v) ~= 1 then
			return
		end

		for k, v in pairs (_v) do
			_fill_ref (k)
			_fill_ref (v)
		end

		local meta = dbg.getmetatable (_v)
		if meta then
			_fill_ref (meta)
		end
	end
}

local function fill_ref (_v)
	_fill_ref (_v)
	local _ref = {}
	for k, v in pairs (ref) do
		if v > 1 then
			_ref[k] = false
		end
	end
	ref = _ref
end

local il = 0
local indent = setmetatable({}, {__index = function(t, k)
                                     local s = {}
                                     for i = 1, k do table.insert(s, "  ") end
                                     t[k] = table.concat(s)
                                     return t[k]
                                end})

local function dumpv(value)
    disp[type(value)](value)
end

local ident_chars = {}
for i=string.byte('A'),string.byte('Z') do
    ident_chars[i] = true
    ident_chars[i+32] = true
end
for i=string.byte('0'),string.byte('9') do
    ident_chars[i] = true
end
ident_chars[string.byte('_')] = true
local reserved = {}
local lua_reserved_keywords = {
  'and', 'break', 'do', 'else', 'elseif', 'end', 'false', 'for',
  'function', 'if', 'in', 'local', 'nil', 'not', 'or', 'repeat',
  'return', 'then', 'true', 'until', 'while' }
for _, v in ipairs(lua_reserved_keywords) do
    reserved[v] = true
end

local function dumpk(value)
    if type(value) == 'string' and not reserved[value] then
        local is_ident = true
        for i=1,#value do
            if not ident_chars[string.byte(value, i)] then
                is_ident = false
                break
            end
        end
        if is_ident then
            write(indent[il], value, ' = ')
            return
        end
    end
    write(indent[il], '[')
    dumpv(value)
    write('] = ')
end

local function dumpt(value)
    local notempty = false
    local numidx = 1
    for k, v in pairs(value) do
        notempty = true
        if numidx ~= 1 then
            write(',\n')
        else
            write('\n')
        end
        if k == numidx then
            numidx = numidx + 1
            write(indent[il])
        else
            numidx = nil
            dumpk(k)
        end
        dumpv(v)
    end
    return notempty
end

local c_functions = {}
for _,lib in pairs{'_G', 'string', 'table', 'math',
    'io', 'os', 'coroutine', 'package', 'debug', 'ffi', 'bit', 'jit'} do
  local t = _G[lib] or {}
  lib = lib .. "."
  if lib == "_G." then lib = "" end
  for k,v in pairs(t) do
    if type(v) == 'function' and not pcall(string.dump, v) then
      c_functions[v] = lib..k
    end
  end
end

local function dumpf(value)
    local i = dbg.getinfo(value, "S")
    write("<function: ", i.short_src, '@', i.linedefined, ">")
end

local function dump_other(value)
    write('<', tostring(value), '>')
end

disp = setmetatable({
    string = function(value) write(string.format('%q', value)) end,
    number = function(value) write(value) end,
    boolean = function(value) write(tostring(value)) end,
    ['nil'] = function(value) write('nil') end,
    ['function'] = function(value)
        if value == ddump then
            write('ddump.dump')
            return
        end
        local ok, body = pcall(string.dump, value)
        if not ok then
            if c_functions[value] then
                write(c_functions[value])
            else
                write('<', tostring(value), '>')
            end
            return
        end

        if ref[value] then write('closure(', ref[value], ')'); return end

        if dbg.getupvalue(value, 1) == nil then
            dumpf(value)
        else
            closure_count = closure_count + 1
            ref[value] = closure_count
            write('closure(', ref[value], ", ")
            dumpf(value)
            write(', {\n')
            il = il + 1
            local i = 1
            while true do
                local name, upvalue = dbg.getupvalue(value, i)
                if name == nil then break
                elseif i ~= 1 then write(',\n') end

                dumpk(name)
                dumpv(upvalue)
                i = i + 1
            end
            write("})")
            il = il - 1
        end
    end,
    ['table'] = function(value)
        if ref[value] then
            write('table(', ref[value], ')')
            return
        end

        local meta = dbg.getmetatable(value)
        if ref[value] == nil then
            if meta then
                write('setmetatable({')
            else
                write('{')
            end
        else
            ref[value] = tostring(value):gsub('^%w+: ', '') -- "foo: 0xdeadbead" -> "0xdeadbead"
            write('table(',ref[value],', {')
        end


        il = il + 1
        local notempty = dumpt(value)
        write("}")
        if meta then
            if notempty then
                write(',\n',indent[il])
            else
                write(',')
            end
            dumpv(meta)
            write(')')
        elseif ref[value] ~= nil then
            write(')')
        end

        il = il - 1
    end
    },
    {__index = function(t, k) return dump_other end}
)

function dump (_v, _w)
	ref = {}
	closure_count = 0
	write = _w or io.write
	fill_ref (_v)
	dumpv (_v)
end

return dump
