--
-- LUA-интерфейс к подсистеме работы с буфером вывода
--
-- В отличии от динамических буферов tbuf буфер вывода позволяет оптимизировать
-- использование памяти за счёт того, что он не обязан занимать непрерывную
-- область памяти. Более того в буфер не обязательно копировать какие-либо
-- данные, а можно помещать только ссылки на них (скопированные в буфер данные
-- и ссылки на них можно комбинировать в произвольном порядке). При отправке
-- буфера все сохранённые в нём кусочки данных будут корректно отправлены в
-- том порядке, в котором они были в него занесены.
--
-- У данного подхода есть и недостаток -- если отправляется большое число
-- мелких объектов, то эффективнее сначала собрать их в более менее большой
-- непрерывный блок с помощью динамического буфера и уже затем поместить его
-- в буфер вывода для отправки. Поэтому данный буфер не поддерживает функции
-- вывода типов данных небольшого размера (например целых чисел). Впрочем при
-- необходимости это ограничение можно обойти.
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local bit = require ("bit")

--
-- Импортируем глобальные имена в локальное пространство имен
--
local assert   = assert
local type     = type
local tonumber = tonumber

--
-- Определяем модуль в новом и в старом стиле
--
local net = {}
module (...)

--
-- Объявление необходимых структур и функций
--
-- Генерируются: cpp -DOCT_OBJECT=1 -I. -I.. net_buf.h
--
ffi.cdef[[
	struct tbuf;

	struct netmsg;
	struct iovec;
	typedef struct netmsg_queue { struct netmsg *tqh_first; struct netmsg **tqh_last; } netmsg_queue;
	typedef struct netmsg_wbuf
	{
		struct netmsg_queue q;
		struct iovec* last_used_iov;
		size_t bytes;
	} netmsg_wbuf;

	uintptr_t netmsg_get_ref (struct netmsg* _m, int _i);
	void netmsg_wbuf_init (struct netmsg_wbuf* _wbuf);
	void netmsg_wbuf_reset (struct netmsg_wbuf* _wbuf);
	void netmsg_wbuf_dealloc (struct netmsg_wbuf* _wbuf);
	struct netmsg_wbuf* netmsg_wbuf_concat (struct netmsg_wbuf* _dst, struct netmsg_wbuf* _src);
	const void* netmsg_wbuf_add_iov (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len);
	void* netmsg_wbuf_add_alloc (struct netmsg_wbuf* _wbuf, size_t _len);
	void* netmsg_wbuf_add_iov_dup (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len);
	const void* netmsg_wbuf_add_iov_ref (struct netmsg_wbuf* _wbuf, uintptr_t _o, const void* _buf, size_t _len);
	const void* netmsg_wbuf_add_iov_obj (struct netmsg_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len);
	ssize_t netmsg_wbuf_writev (int _fd, struct netmsg_wbuf* _wbuf);
	void* netmsg_wbuf2buf (struct netmsg_wbuf* _wbuf, struct tbuf* _buf);
]]

--
-- Сами типы объявлены в автогенерируемом файле cdef.lua
--
-- Для ffi.sizeof используем iproto*_0 типы, у которых обрезано объявление
-- поля data. Если использовать тип с data[?] (iproto или iproto_retcode,
-- то ffi.sizeof не сможет определить размер такого типа). Для указателей
-- же используем объявление типа с полем data[?], чтобы можно было получать
-- доступ к данным запроса
--
local iproto_t             = ffi.typeof ('struct iproto_0')
local iproto_ptr_t         = ffi.typeof ('struct iproto*')
local iproto_retcode_t     = ffi.typeof ('struct iproto_retcode_0')
local iproto_retcode_ptr_t = ffi.typeof ('struct iproto_retcode*')

--
-- Указатель на внутреннюю структуру из которых состоит буфер
--
local netmsg_ptr_t = ffi.typeof ('struct netmsg*')

--
-- Глобальный массив объектов LUA, которые отправляются через буфер вывода и
-- которые не должны чиститься Garbage Collector'ом до момента их отправки
--
-- Идея состоит в том, что поскольку пока существует хоть одна ссылка на
-- переменную память под неё не будет освобождена, запоминаем переменную в
-- глобальном списке и возвращаем в качестве указателя положение переменной
-- в нём после специального преобразования, позволяющего отличить такие
-- "указатели" от обычных указателей. Таким образом даже если ссылок на эту
-- переменную больше нигде не останется, то она не будет удалена сборщиком
-- мусора, так как останется ссылка на неё в этом списке. После отправки
-- данных из буфера ссылка на эту переменную из списка будет автоматически
-- удалена и сборщик мусора сможет освободить занимаемую её память
--
-- Изначально свободных слотов в данном списке нет (в нулевой позиции
-- находится 0)
--
ref_registry = ref_registry or {[0] = 0}

--
-- Функция преобразования объекта в "указатель"
--
local function ref (_obj)
	--
	-- В нулевой позиции массива находится индекс первого свободного слота
	-- в списке свободных слотов
	--
	local rf = ref_registry[0]
	--
	-- Если в массиве есть свободные слоты, то запоминаем в нулевой позиции
	-- массива следующий свободный слот
	--
	if rf > 0 then
		ref_registry[0] = ref_registry[rf]
	--
	-- Если свободного слота нет, то добавляем переменную в конец массива
	--
	else
		rf = #ref_registry + 1
	end

	--
	-- Запоминаем ссылку на переменную в слоте в заданной позции
	--
	ref_registry[rf] = _obj

	--
	-- Сдвигаем позицию LUA-объекта в ref_registry на один бит вправо и
	-- устанавливаем младший бит в 1, чтобы отличать такие ссылки от
	-- C-объектов (C-объекты всегда выравниваются в памяти по чётным
	-- адресам поэтому для них младший бит адреса всегда 0)
	--
	return bit.bor (bit.lshift (rf, 1), 1)
end

--
-- Глобальная функция освобождения ссылок на LUA-переменные из заданной
-- области буфера
--
-- Данная функция вызывается из C-кода по имени. То, что (_from + _count)
-- <= _m.count гарантируется вызывающей функцией.
--
function __netmsg_unref__ (_m, _from, _count)
	assert (_m ~= nil)

	local m = netmsg_ptr_t (_m)
	for i = _from, (_from + _count - 1) do
		--
		-- Указатель на объект в заданной позиции
		--
		local rf = tonumber (ffi.C.netmsg_get_ref (m, i))

		--
		-- Если это переменная LUA (установлен младший бит)
		--
		if bit.band (rf, 1) == 1 then
			--
			-- Сдвигаем "указатель" вправо на один бит преобазуя его в индекс
			-- переменной в глобальном массиве
			--
			rf = bit.rshift (rf, 1)
			--
			-- Освобождаем ссылку на переменную в глобальном массиве объектов
			-- LUA запоминая в ней вместо объекта позицию предыдущего свободного
			-- слота в массиве
			--
			ref_registry[rf] = ref_registry[0]
			--
			-- Помещаем позицию освобождённого слота в нулевой слот массива.
			-- Таким образом все свободные слоты оказываются связанными в
			-- список
			--
			ref_registry[0] = rf

			--
			-- Здесь уже нет ссылок на переменную LUA в глобальном массиве и
			-- Garbage Collector может освободить занимаемую ею память, если
			-- ссылок больше не осталось
			--
		end
	end
end

--
-- Определяем список методов для работы с буфером вывода
--
local netmsg_wbuf_op = {
	--
	-- Поместить в буфер ссылку на существующую область памяти
	--
	-- Код, вызывающий данную функцию должен гарантировать, что пока данный
	-- буфер так или иначе не будет очищен переданная ему память будет
	-- оставаться валидной
	--
	add_iov = ffi.C.netmsg_wbuf_add_iov,

	--
	-- Поместить в буфер копию заданной области памяти
	--
	add_iov_dup = ffi.C.netmsg_wbuf_add_iov_dup,

	--
	-- Поместить в буфер заданную область памяти с регистрацией ссылки
	-- на заданный объект
	--
	-- Здесь память, которая реально будет отправлена в составе буфера
	-- задаётся парой {_v, _len}. Если задан параметр _obj, то это значит,
	-- что вызывающий код гарантирует, что ссылка на этот объект уже
	-- захвачена с помощью функции ref. Если _obj не задан, то будет захвачена
	-- ссылка на _v. Такой подход позволяет помещать в буфер для вывода
	-- часть объекта, а не весь объект
	--
	add_iov_ref = function (_self, _v, _len, _obj)
		ffi.C.netmsg_wbuf_add_iov_ref (_self, _obj or ref (_v), _v, _len)
	end,

	--
	-- Поместить в буфер заданную LUA-строку
	--
	add_iov_string = function (_self, _s)
		if #_s < 512 then
			ffi.C.netmsg_wbuf_add_iov_dup (_self, _s, #_s)
		else
			ffi.C.netmsg_wbuf_add_iov_ref (_self, ref (_s), _s, #_s)
		end
	end,

	--
	-- Добавить в буфер заголовок iproto-запроса
	--
	-- Возвращается указатель на заголовок, в котором можно пост-фактум
	-- менять значения полей
	--
	add_iov_iproto = function (_self, _msg_code, _shard_id, _size, _sync)
		if _sync == nil then
			_sync = 0
		end

		local hdr = ffi.new (iproto_t, _msg_code, _shard_id, _size, _sync)
		_self:add_iov_ref (hdr, ffi.sizeof (hdr))
		return hdr
	end,

	--
	-- Добавить в буфер заголовок ответа на заданный iproto-запрос
	--
	-- Возвращается указатель на заголовок, в котором можно пост-фактум
	-- менять значения полей
	--
	add_iov_iproto_retcode = function (_self, _req, _code)
		assert (_req ~= nil)
		if _code == nil then
			_code = 0
		end

		local req = iproto_ptr_t (_req)
		local hdr = ffi.new (iproto_retcode_t, req.msg_code, req.shard_id_full, 4, req.sync, _code)
		_self:add_iov_ref (hdr, ffi.sizeof (hdr))
		return hdr
	end,

	--
	-- Добавить в буфер сообщение об ошибке с заданным кодом в ответ на
	-- заданный iproto-запрос
	--
	add_iov_iproto_error = function (_self, _req, _code, _msg)
		assert (type (_msg) == 'string')

		local hdr = _self:add_iov_iproto_retcode (_req, _code)
		hdr.data_len = hdr.data_len + #_msg
		_self:add_iov_string (_msg)
		return hdr
	end,

	--
	-- Переместить в конец буфера данные из другого буфера
	--
	-- Перемещаемый буфер должен использовать тот же контекст памяти. Этот
	-- буфер будет автоматически полностью очищен. Это очень эффективная
	-- функция, которая не приводит к перераспределению памяти
	--
	concat = function (_self, _other)
		ffi.C.netmsg_wbuf_concat (_self, _other)
	end,

	--
	-- Перенести данные из буфера в заданный tbuf
	--
	-- Данные именно переносятся, а не копируются. То есть после вызова
	-- данного метода исходный буфер будет пуст. В выходной буфер данные
	-- копируются, даже если в исходный буфер они были занесены по ссылке.
	--
	tobuf = ffi.C.netmsg_wbuf2buf,

	--
	-- Размер данных в буфере в байтах
	--
	size = function (_self)
		return _self.bytes
	end,

	--
	-- Принудительная очистка буфера
	--
	reset = ffi.C.netmsg_wbuf_reset
}

--
-- Буфер данных
--
local netmsg_wbuf_t = ffi.metatype (ffi.typeof ('struct netmsg_wbuf'),
							{
								__index = netmsg_wbuf_op,
								__len = function (_self) return _self.bytes end,
								__gc = ffi.C.netmsg_wbuf_dealloc
							})

--
-- Указатель на буфер
--
local netmsg_wbuf_ptr_t = ffi.typeof ('struct netmsg_wbuf*')

--
-- Глобальный тип для преобразования переменной в указатель на буфер вывода
-- для использования и в старом и в новом стиле
--
-- Исторически сложилось, что данный тип объявлен без wbuf и суффикса _t.
-- Менять слишком сложно и больно.
--
netmsg_ptr     = netmsg_wbuf_ptr_t
net.netmsg_ptr = netmsg_wbuf_ptr_t

--
-- Глобальная функция создания буфера
--
-- В качестве контекста памяти будет использован контекст по умолчанию. Для
-- совместимости объявлена так, чтобы можно было использовать в старом стиле
--
function netmsg ()
	local h = netmsg_wbuf_t ()
	ffi.C.netmsg_wbuf_init (h, nil)
	return h
end

--
-- Доступ к функционалу через переменную модуля
--
net.netmsg_t     = netmsg_wbuf_t
net.netmsg_ptr_t = netmsg_wbuf_ptr_t
net.netmsg       = netmsg
return net
