--
-- LUA-интерфейс к подсистеме работы с буфером вывода
--
-- В отличии от динамического буфера не гарантирует расположения данных в
-- непрерывной области памяти. Позволяет собирать данные из кусков памяти
-- расположенной в разных местах и комбинировать данные, скопированные в
-- буфер с данными, помещёнными в буфер только по ссылкам на область
-- памяти
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_net = __M_net or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
local __M = {}

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")
local bit = require ("bit")

--
-- Объявление необходимых структур и функций
--
-- Генерируются: cpp -DOCT_OBJECT=1 -I. -I.. net_buf.h
--
ffi.cdef[[
	struct vbuf;

	struct netmsg;
	struct iovec;
	typedef struct netmsg_queue { struct netmsg *tqh_first; struct netmsg **tqh_last; } netmsg_queue;
	typedef struct net_wbuf
	{
		struct netmsg_queue q;
		int bytes;
		const void* ctx;
	} net_wbuf;

	bool net_addr_is_valid (const char* _addr);

	uintptr_t netmsg_get_ref (struct netmsg* _m, int _i);
	void net_wbuf_init (struct net_wbuf* _wbuf);
	void net_wbuf_reset (struct net_wbuf* _wbuf);
	void net_wbuf_destroy (struct net_wbuf* _wbuf);
	struct net_wbuf* net_wbuf_concat (struct net_wbuf* _dst, struct net_wbuf* _src);
	const void* net_wbuf_add (struct net_wbuf* _wbuf, const void* _buf, size_t _len);
	void* net_wbuf_add_alloc (struct net_wbuf* _wbuf, size_t _len);
	void* net_wbuf_add_dup (struct net_wbuf* _wbuf, const void* _buf, size_t _len);
	const void* net_wbuf_add_varint32 (struct net_wbuf* _wbuf, u32 _len);
	const void* net_wbuf_add_field (struct net_wbuf* _wbuf, const void* _buf, size_t _len);
	const void* net_wbuf_add_ref (struct net_wbuf* _wbuf, uintptr_t _o, const void* _buf, size_t _len);
	const void* net_wbuf_add_obj (struct net_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len);
	ssize_t net_wbuf_writev (int _fd, struct net_wbuf* _wbuf);
	void* net_wbuf2buf (struct net_wbuf* _wbuf, struct vbuf* _buf, bool _move);

	struct iproto;
	struct iproto_retcode;
	struct iproto* iproto_fixup (struct net_wbuf* _wbuf, struct iproto* _msg);
	struct iproto* iproto_msg (struct net_wbuf* _wbuf, u16 _msg_code, u16 _sid_full, u32 _sync);
	struct iproto_retcode* iproto_reply (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode);
	struct iproto_retcode* iproto_reply_small (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode);
	struct iproto_retcode* iproto_nerror (struct net_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _msg, u32 _len);
]]

--
-- Тип указателя на внутреннюю структуру из которых состоит буфер
--
local netmsg_ptr_t = ffi.typeof ("struct netmsg*")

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
__M_net.ref_registry = __M_net.ref_registry or {[0] = 0}

--
-- Функция преобразования объекта в "указатель"
--
local function ref (_obj)
	--
	-- В нулевой позиции массива находится индекс первого свободного слота
	-- в списке свободных слотов
	--
	local rf = __M_net.ref_registry[0]
	--
	-- Если в массиве есть свободные слоты, то запоминаем в нулевой позиции
	-- массива следующий свободный слот
	--
	if rf > 0 then
		__M_net.ref_registry[0] = __M_net.ref_registry[rf]
	--
	-- Если свободного слота нет, то добавляем переменную в конец массива
	--
	else
		rf = #__M_net.ref_registry + 1
	end

	--
	-- Запоминаем ссылку на переменную в слоте в заданной позции
	--
	__M_net.ref_registry[rf] = _obj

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
-- <= _m.count должно гарантироваться вызывающей функцией
--
function __M_net.__netmsg_unref__ (_m, _from, _count)
	assert (_m ~= nil)

	_m = netmsg_ptr_t (_m)
	for i = _from, (_from + _count - 1) do
		--
		-- Указатель на объект в заданной позиции
		--
		local rf = tonumber (ffi.C.netmsg_get_ref (_m, i))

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
			__M_net.ref_registry[rf] = __M_net.ref_registry[0]
			--
			-- Помещаем позицию освобождённого слота в нулевой слот массива.
			-- Таким образом все свободные слоты оказываются связанными в
			-- список
			--
			__M_net.ref_registry[0] = rf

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
local __wbuf_op = {
	--
	-- Инициализация буфера
	--
	init = ffi.C.net_wbuf_init,

	--
	-- Поместить в буфер ссылку на существующую область памяти
	--
	-- Код, вызывающий данную функцию должен гарантировать, что пока данный
	-- буфер так или иначе не будет очищен переданная ему память будет
	-- оставаться валидной
	--
	add = ffi.C.net_wbuf_add,

	--
	-- Распределить в буфере область памяти заданного размера и вернуть на
	-- неё указатель
	--
	add_alloc = ffi.C.net_wbuf_add_alloc,

	--
	-- Поместить в буфер копию заданной области памяти
	--
	add_dup = ffi.C.net_wbuf_add_dup,

	--
	-- Поместить в буфер заданное число в BER-формате
	--
	add_varint32 = ffi.C.net_wbuf_add_varint32,

	--
	-- Поместить в буфер копию заданной области памяти как поле
	--
	-- Данным поля предшествует его длина в формате varint32
	--
	add_field = ffi.C.net_wbuf_add_field,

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
	-- Это альтернатива add_dup для добавления в буфер больших объектов,
	-- копирование которых может быть накладным. В данном случае память
	-- не копируется, а просто переменная запоминается в глобальной
	-- таблице и существует до тех пор, пока буфер не скажет, что она
	-- больше не нужна
	--
	-- ВНИМАНИЕ!!! Если в качестве _v передаётся переменна, которая не
	--             управляет областью памяти на которую она ссылается
	--             (например передаётся переменная-указатель), то
	--             гарантия существования памяти работать не будет
	--
	add_ref = function (_self, _v, _len, _obj)
		ffi.C.net_wbuf_add_ref (_self, _obj or ref (_v), _v, _len)
	end,

	--
	-- Поместить в буфер заданную LUA-строку
	--
	add_string = function (_self, _s)
		if #_s < 512 then
			ffi.C.net_wbuf_add_dup (_self, _s, #_s)
		else
			ffi.C.net_wbuf_add_ref (_self, ref (_s), _s, #_s)
		end
	end,

	--
	-- Поместить в буфер заданную LUA-строку как поле
	--
	add_string_field = function (_self, _s)
		if #_s < 512 then
			ffi.C.net_wbuf_add_field (_self, _s, #_s)
		else
			ffi.C.net_wbuf_add_varint32 (_self, #_s)
			ffi.C.net_wbuf_add_ref (_self, ref (_s), _s, #_s)
		end
	end,

	--
	-- Пересчитать размер iproto-сообщения и выполнить трансляцию шарда,
	-- если задано
	--
	-- Данная функция может вызываться и для iproto_t и для iproto_retcode_t.
	--
	iproto_fixup = function (_self, _msg)
		return ffi.C.iproto_fixup (_self, ffi.cast (iproto_ptr_t, _msg))
	end,

	--
	-- Добавить в буфер заголовок iproto-сообщения
	--
	-- Возвращается указатель на заголовок для которого после записи в буфер
	-- необходимых данных нужно вызвать iproto_fixup
	--
	add_iproto = ffi.C.iproto_msg,

	--
	-- Добавить в буфер заголовок ответа на заданный iproto-запрос
	--
	-- Возвращается указатель на заголовок, в котором можно пост-фактум
	-- менять значения полей
	--
	add_iproto_reply = function (_self, _req, _rcode)
		return ffi.C.iproto_reply (_self, _req, _rcode or 0)
	end,

	--
	-- Добавить в буфер заголовок ответа на заданный iproto-запрос с кодом
	-- ответа но без данных
	--
	-- После вызова данной функции вызов iproto_fixup не выполняется!
	--
	add_iproto_reply_small = function (_self, _req, _rcode)
		return ffi.C.iproto_reply_small (_self, _req, _rcode or 0)
	end,

	--
	-- Добавить в буфер сообщение об ошибке с заданным кодом в ответ на
	-- заданный iproto-запрос
	--
	add_iproto_error = function (_self, _req, _rcode, _msg)
		assert (type (_msg) == "string")

		return ffi.C.iproto_nerror (_self, _req, _rcode, _msg, #_msg)
	end,

	--
	-- Переместить в конец буфера данные из другого буфера
	--
	-- Перемещаемый буфер должен использовать тот же контекст памяти. Этот
	-- буфер будет автоматически полностью очищен. Это очень эффективная
	-- функция, которая не приводит к перераспределению памяти
	--
	concat = ffi.C.net_wbuf_concat,

	--
	-- Скопировать/перенести данные из буфера в заданный tbuf
	--
	tobuf = function (_self, _wbuf, _move)
		if _move == nil then
			_move = 1
		end

		if _wbuf:enough (_self.bytes + 1) == 0 then
			error ("can't do tobuf")
		end
		_wbuf:willneed (_self.bytes + 1)
		ffi.C.net_wbuf2buf (_self, _wbuf, _move)
	end,

	--
	-- Принудительная очистка буфера
	--
	reset = ffi.C.net_wbuf_reset
}

--
-- Метатаблица буфера
--
local __wbuf_mt = {
	__index = __wbuf_op,
	__len = function (_self) return _self.bytes end,
	__gc = ffi.C.net_wbuf_destroy
}

--
-- Функция проверки валидности адреса
--
__M.addr_is_valid = ffi.C.net_addr_is_valid

--
-- Тип буфера данных
--
__M.wbuf_t = ffi.metatype (ffi.typeof ("struct net_wbuf"), __wbuf_mt)

--
-- Указателя на буфер
--
__M.wbuf_ptr_t = ffi.typeof ("struct net_wbuf*")

--
-- Функция создания буфера
--
function __M.wbuf ()
	local h = __M.wbuf_t ()
	h:init ()
	return h
end

--
-- Возвращаем определения модуля как результат require
--
return __M
