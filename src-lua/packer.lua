local ffi  = require ("ffi")
local bit  = require ("bit")
local tbuf = require ("tbuf")
local C = ffi.C
local setmetatable = setmetatable
local type, tonumber = type, tonumber

local i8p = ffi.typeof('int8_t*')
local i16p = ffi.typeof('int16_t*')
local i32p = ffi.typeof('int32_t*')
local i64p = ffi.typeof('int64_t*')
local u8p = ffi.typeof('uint8_t*')
local u16p = ffi.typeof('uint16_t*')
local u32p = ffi.typeof('uint32_t*')
local u64p = ffi.typeof('uint64_t*')

function packer ()
	return tbuf.new ()
end

local tp_meths = {
    u8 = function(self, n) self.p:field_u8(n); self.n = self.n + 1 end,
    u16 = function(self, n) self.p:field_u16(n); self.n = self.n + 1 end,
    u32 = function(self, n) self.p:field_u32(n); self.n = self.n + 1 end,
    u64 = function(self, n) self.p:field_u64(n); self.n = self.n + 1 end,
    str = function(self, s) self.p:field(s); self.n = self.n + 1 end,
    raw = function(self, s, l) self.p:field_raw(s, l); self.n = self.n + 1 end,
    raw_str = function(self, s) self.p:string(s); self.n = self.n + 1 end,
    raw_raw = function(self, s, l) self.p:raw(s, l); self.n = self.n + 1 end,
    get = function(self)
        local head = ffi.cast(u32p, self.p.ptr)
        head[0] = self.p:len() - 8
        head[1] = self.n
        self.n = 0
        return ffi.string(self.p:pack())
    end,
    start_field = function(self, len) self.p:ber(len); self.n = self.n + 1 end,
    append_u8 = function(self, n) self.p:u8(n) end,
    append_u16 = function(self, n) self.p:u16(n) end,
    append_u32 = function(self, n) self.p:u32(n) end,
    append_u64 = function(self, n) self.p:u64(n) end,
    append_string = function(self, s) self.p:string(s) end,
    append_raw = function(self, s, l) self.p:raw(s, l) end,
}
tp_meths.i8 = tp_meths.u8
tp_meths.i16 = tp_meths.u16
tp_meths.i32 = tp_meths.u32
tp_meths.i64 = tp_meths.u64
tp_meths.append_i8 = tp_meths.append_u8
tp_meths.append_i16 = tp_meths.append_u16
tp_meths.append_i32 = tp_meths.append_u32
tp_meths.append_i64 = tp_meths.append_u64
local tuple_packer_mt = {
    __index = tp_meths,
}

function tuple_packer()
    local p = packer()
    p:u32(0)
    p:u32(0)
    return setmetatable({n=0, p=p}, tuple_packer_mt)
end

ffi.cdef [[
    struct tread {
        u8 const * const beg;
        u8 const * ptr;
        i32 len;
        i32 haserror;
    };
]]
local unpack_t = ffi.typeof('struct tread')
local unpack_errors = setmetatable({}, {__mode="k"})

function unpacker(ptr, len)
    if type(ptr) == "string" and len == nil then
        len = #ptr
    end
    ptr = ffi.cast(u8p, ptr)
    return ffi.new(unpack_t, ptr, ptr, len, 0)
end

local function __line__()
    local d = debug.getinfo(2, 'lS')
    return d.source..':'..d.currentline
end

local function reader_func(name)
    local type = ffi.typeof(name.."*")
    local bytes = ffi.sizeof(ffi.typeof(name))
    local conv
    if name == 'u8' then
        conv = 'self.ptr[0]'
    else
        conv = 'ffi.cast(type, self.ptr)[0]'
    end
    local fab = loadstring(([[
        local ffi, type = ...
        return function (self)
            if self.haserror == HAS_ERROR then
                return nil
            end
            if self.len < %d then
                self:set_error("Not enough data for %s at pos %%d", self:pos())
                return nil
            end
            local v = %s
            self:_inc(%d)
            return v
        end
    ]]):format(bytes, name, conv, bytes), __line__())
    return fab(ffi, type)
end

local function reader_func_n(name, conv)
    local fab = loadstring(([[
        local ffi, unpacker = ...
        return function (self, n)
            if self.haserror == HAS_ERROR then
                return nil
            end
            if self.len < n then
                self:set_error("Not enough data for %s[%%d] at pos %%d", n, self:pos())
                return nil
            end
            local v = %s
            self:_inc(n)
            return v
        end
    ]]):format(name, conv), __line__())
    return fab(ffi, unpacker)
end

local function reader_field(name)
    local type = ffi.typeof(name.."*")
    local bytes = ffi.sizeof(ffi.typeof(name))
    local conv
    if name == 'u8' then
        conv = 'self.ptr[1]'
    else
        conv = 'ffi.cast(type, self.ptr+1)[0]'
    end
    local fab = loadstring(([[
        local ffi, type = ...
        return function (self)
            if self.haserror == HAS_ERROR then
                return nil
            end
            if self.len < %d then
                self:set_error("Not enough data for field %s")
                return nil
            end
            if self.ptr[0] ~= %d then
                self:set_error("Size should be %d for field %s")
                return nil
            end
            local v = %s
            self:_inc(%d)
            return v
        end
    ]]):format(bytes+1, name, bytes, bytes, name, conv, bytes+1), __line__())
    return fab(ffi, type)
end

local function reader_field_n(name, conv)
    local fab = loadstring(([[
        local ffi, unpacker = ...
        return function (self)
            local n = self:ber()
            if self.haserror == HAS_ERROR then
                return nil
            end
            if self.len < n then
                self:set_error("Not enough data for %s[%%d]", n)
                return nil
            end
            local v = %s
            self:_inc(n)
            return v
        end
    ]]):format(name, conv), __line__())
    return fab(ffi, unpacker)
end

local NO_ERROR = 0
local HAS_ERROR = 1
local RAISE_ON_ERROR = 2
unpack_meths = {
    _inc = function(self, n)
        self.ptr = self.ptr + n
        self.len = self.len - n
    end,
    set_error = function(self, err, ...)
        if self.haserror == NO_ERROR or self.haserror == RAISE_ON_ERROR then
            local pos = ("(cur pos %d)"):format(self:pos())
            if select('#', ...) == 0 then
                err = err .. pos
            else
                err = err:format(...) .. pos
            end
            if self.haserror == NO_ERROR then
                self.haserror = HAS_ERROR
                unpack_errors[self] = err:format(...) .. pos
            else
                error(err, 3)
            end
        end
    end,
    raise_on_error = function(self)
        if self.haserror == NO_ERROR then
            self.haserror = RAISE_ON_ERROR
        elseif self.haserror == HAS_ERROR then
            error(self:error(), 3)
        end
    end,
    error = function(self)
        if self.haserror == HAS_ERROR then
            return unpack_errors[self]
        end
        return nil
    end,
    clear_error = function(self)
        if self.haserror == HAS_ERROR then
            self.haserror = NO_ERROR
        end
    end,
    pos = function(self)
        return self.ptr - self.beg
    end,
    set_pos = function(self, n)
        self.len = self.len + (self:pos() - n)
        self.ptr = self.beg + n
    end,
    reset = function(self)
        self.len = self.len + (self.ptr - self.beg)
        self.ptr = self.beg
        if self.haserror == HAS_ERROR then
            self.haserror = NO_ERROR
        end
    end,
    u8  = reader_func('u8'),
    u16 = reader_func('u16'),
    u32 = reader_func('u32'),
    u64 = reader_func('u64'),
    i8  = reader_func('i8'),
    i16 = reader_func('i16'),
    i32 = reader_func('i32'),
    i64 = reader_func('i64'),
    string = reader_func_n('string', 'ffi.string(self.ptr, n)'),
    skip = reader_func_n('skip', 'nil'),
    unpacker = reader_func_n('unpacker', 'unpacker(self.ptr, n)'),
    ber = function(self)
        if self.haserror == HAS_ERROR then
            return nil
        end
        if self.len < 1 then
            self:set_error("Not enough data for ber")
            return nil
        end
        if self.ptr[0] < 128 then
            local v = self.ptr[0]
            self:_inc(1)
            return v
        end
        if self.len < 2 then
            self:set_error("Wrong ber at %d", self:pos())
            return nil
        end
        local v = bit.bor(bit.band(self.ptr[0], 0x7f) * 128, bit.band(self.ptr[1], 0x7f))
        if self.ptr[1] < 128 then
            self:_inc(2)
            return v
        end
        v = bit.bor(v * 128, bit.band(self.ptr[2], 0x7f))
        if self.ptr[2] < 128 then
            self:_inc(3)
            return v
        end
        local i = 3
        while i < self.len do
            v = v * 128 + self.ptr[i] % 128
            if self.ptr[i] < 128 then
                self:_inc(i+1)
                return v
            end
            i = i + 1
        end
        self:set_error("Wrong ber at %d", self:pos())
        return nil
    end,
    berconst = function(self, n)
        if self.haserror == HAS_ERROR then
            return
        end
        if n < 128 then
            local v = self.ptr[0]
            if v ~= n then
                self:set_error("Ber doesn't match: want %d, but first byte is %d", n, v)
                return
            end
            self:_inc(i+1)
            return
        end
        local ptr = self.ptr
        local v = self:ber()
        if v ~= n then
            self.ptr = ptr
            self:set_error("Ber doesn't match: want %d, got %d", n, v)
        end
    end,
    field_u8 = reader_field('u8'),
    field_u16 = reader_field('u16'),
    field_u32 = reader_field('u32'),
    field_u64 = reader_field('u64'),
    field_i8 = reader_field('i8'),
    field_i16 = reader_field('i16'),
    field_i32 = reader_field('i32'),
    field_i64 = reader_field('i64'),
    field_ber = function(self)
        if self.haserror == HAS_ERROR then
            return nil
        end
        if self.len < 2 then
            self:set_error("Not enough data for field ber")
            return nil
        end
        local bs = self.ptr[0]
        local ptr = self.ptr
        local v
        if bs > 5 then
            self:set_error("Could not parse ber with size %d > 5", bs)
            return nil
        end
        self:_inc(bs)
        if bs == 1 then
            v = ptr[1]
        elseif bs == 2 then
            return (ptr[1]-128)*128 + ptr[2]
        end
        local midv = ptr[1]*128*128 + ptr[2]*128 - (128^3 + 128^2) + ptr[3]
        if bs == 3 then
            return midv
        elseif bs == 4 then
            return (midv-128)*128 + ptr[4]
        elseif bs == 5 then
            return (midv-128)*128*128 + (ptr[4]-128)*128 + ptr[5]
        end
    end,
    field_string = reader_field_n('string', 'ffi.string(self.ptr, n)'),
    field_skip = reader_field_n('skip', 'nil'),
    field_unpacker = reader_field_n('unpacker', 'unpacker(self.ptr, n)'),
}
local unpack_mt = {
    __index = unpack_meths,
    __len = function(self) return self.len end
}
ffi.metatype(unpack_t, unpack_mt)

