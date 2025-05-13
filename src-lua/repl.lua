local tbuf   = require ('tbuf')
local socket = require ('socket')

local ddump = ddump

local function write (_s, _str)
	_s:write (tbuf.ronew (_str, #_str))
end

local function make_env (_s)
	local function repl_print (...)
		local n = select ('#', ...)
		for i = 1, n do
			local str = tostring ((select(i, ...))) or 'nil'
				write (_s, str)
				if i ~= n then
					write (_s, "\t")
				else
					write (_s, "\r\n")
				end
			end
		end

		local function writen (...)
			local n = select('#', ...)
			for i = 1, n do
				write (_s, tostring (select(i, ...)))
		end
	end

	local function repl_ddump (v)
		ddump (v, writen)
		write (_s, "\r\n")
	end

	setfenv (0, setmetatable ({print = repl_print, ddump = repl_ddump}, {__index = _G}))
end

return make_env
