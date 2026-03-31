--
-- LUA-интерфейс к подсистеме работы с динамическими буферами
--
-- Буфер в LUA остался со старым названием, но базируется на новой реализации
-- более приспособленной для работы с LUA.
--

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

--
-- C-объявления для работы с динамическим буфером. Должно полностью
-- совпадать с объявления vbuf в vbuf.h
--
-- Объявление структуры нужно только для резервирования места, работа с
-- полем end выполняется через C-функции, поэтому проблем с совпадением
-- имени поля и служебного слова языка LUA не возникает.
--
-- Разрешено обращение к полям vbuf.ptr и vbuf.free напрямую, но только
-- для чтения. Модифицировать эти поля не разрешается.
--
ffi.cdef[[
	struct vbuf
	{
		void* ptr;
		void* end;
		uint32_t free;
		void* mem;
		int (*enlarge) (struct vbuf*, int _add);
	};

	long long strtoll (const char* b, char** e, int base);
	unsigned long long strtoull (const char* b, char** e, int base);

	void luaO_vbuf_roinit (struct vbuf* _b, const void* _ptr, int _size);
	void luaO_vbuf_rwinit (struct vbuf* _b);
	void luaO_vbuf_fxinit (struct vbuf* _b, void* _ptr, int _size);

	int luaO_vbuf_find (struct vbuf* _b, int _i, const void* _p, int _sz);

	void vbuf_destroy (struct vbuf* _b);
	int vbuf_len (struct vbuf* _b);
	void vbuf_can_read (struct vbuf* _b, int _n);
	void vbuf_read_atend (struct vbuf* _b, const char* _e);

	bool vbuf_enough (struct vbuf* _e, int _req);
	void vbuf_ensure (struct vbuf* _b, int _req);
	void vbuf_reset (struct vbuf *_b);

	void* vbuf_append (struct vbuf* _b, const void* _data, int _len);

	void* vbuf_read_bytes (struct vbuf* _b, u32 _n);
	u32 vbuf_read_varint32 (struct tbuf* _b);

	u8  vbuf_read_u8  (struct vbuf* _b);
	u16 vbuf_read_u16 (struct vbuf* _b);
	u32 vbuf_read_u32 (struct vbuf* _b);
	u64 vbuf_read_u64 (struct vbuf* _b);

	i8  vbuf_read_i8  (struct vbuf* _b);
	i16 vbuf_read_i16 (struct vbuf* _b);
	i32 vbuf_read_i32 (struct vbuf* _b);
	i64 vbuf_read_i64 (struct vbuf* _b);

	u8  vbuf_read_fu8  (struct vbuf* _b);
	u16 vbuf_read_fu16 (struct vbuf* _b);
	u32 vbuf_read_fu32 (struct vbuf* _b);
	u64 vbuf_read_fu64 (struct vbuf* _b);

	i8  vbuf_read_fi8  (struct vbuf* _b);
	i16 vbuf_read_fi16 (struct vbuf* _b);
	i32 vbuf_read_fi32 (struct vbuf* _b);
	i64 vbuf_read_fi64 (struct vbuf* _b);

	void* vbuf_write_varint32 (struct vbuf* _b, u32 _v);
	void* vbuf_write_fs (struct vbuf* _b, const u8* _s, u32 _n);

	void* vbuf_write_u8  (struct vbuf* _b, u8  _v);
	void* vbuf_write_u16 (struct vbuf* _b, u16 _v);
	void* vbuf_write_u32 (struct vbuf* _b, u32 _v);
	void* vbuf_write_u64 (struct vbuf* _b, u64 _v);

	void* vbuf_write_i8  (struct vbuf* _b, i8  _v);
	void* vbuf_write_i16 (struct vbuf* _b, i16 _v);
	void* vbuf_write_i32 (struct vbuf* _b, i32 _v);
	void* vbuf_write_i64 (struct vbuf* _b, i64 _v);

	void* vbuf_write_fu8  (struct vbuf* _b, u8  _v);
	void* vbuf_write_fu16 (struct vbuf* _b, u16 _v);
	void* vbuf_write_fu32 (struct vbuf* _b, u32 _v);
	void* vbuf_write_fu64 (struct vbuf* _b, u64 _v);

	void* vbuf_write_fi8  (struct vbuf* _b, i8  _v);
	void* vbuf_write_fi16 (struct vbuf* _b, i16 _v);
	void* vbuf_write_fi32 (struct vbuf* _b, i32 _v);
	void* vbuf_write_fi64 (struct vbuf* _b, i64 _v);
]]

--
-- Методы управления динамическим буфером
--
-- Используем ffi варианты функций для работы с буфером из-за бОльшей
-- скорости их вызова относительно LUA C-API.
--
-- Интерфейс развесистый и с дубликатами, но это нужно, чтобы сохранить
-- совместимость с предыдущими реализациями.
--
local __tbuf_op = {
	--
	-- Инициализация буфера только для чтения данных
	--
	-- Блок памяти, который задан для буфера не копируется и не захватывается.
	-- Внешний код должен гарантировать, что он будет существовать пока
	-- используется данный буфер.
	--
	-- Данный метод может вызываться только для неинициализированных буферов или
	-- для буферов, которые ранее были инициализированы только для чтения.
	--
	roinit = ffi.C.luaO_vbuf_roinit,

	--
	-- Инициализация буфера для чтения/записи данных с произвольным размером
	-- буфера (в пределах максимально допустимого размера)
	--
	-- Данный метод может вызываться только для неинициализированных буферов
	-- или для буферов, которые ранее были инициализированы для чтения/записи
	-- любым способом.
	--
	rwinit = ffi.C.luaO_vbuf_rwinit,

	--
	-- Инициализация буфера для чтения/записи данных с заданным блоком памяти
	--
	-- Блок памяти, который задан для буфера не копируется и не захватывается.
	-- Внешний код должен гарантировать, что он будет существовать пока
	-- используется данный буфер.
	--
	-- Данный метод может вызываться только для неинициализированных буферов
	-- или для буферов, которые ранее были инициализированы для чтения/записи
	-- любым способом.
	--
	fxinit = ffi.C.luaO_vbuf_fxinit,

	--
	-- Явное разрушение буфера
	--
	-- Несмотря на то, что автоматическое разрушение буфера будет работать
	-- корректно тем не менее хорошей практикой является явная чистка буфера
	-- перед завершением работы с ним. Это позволяет максимально быстро
	-- освободить используемые им ресурсы.
	--
	destroy = ffi.C.vbuf_destroy,

	--
	-- Полная очистка буфера
	--
	-- reset отличается от destroy тем, что после него можно снова использовать
	-- буфер. После destroy буфер необходимо сначала снова инициализировать, без
	-- этого его использование невозможно
	--
	reset = ffi.C.vbuf_reset,

	--
	-- Текущий размер актуальной области данных в буфере
	--
	-- Функции data () нет, предлагается использовать прямое обращение к полю
	-- буфера ptr. Это не намного, но все же ускоряет работу
	--
	len = ffi.C.vbuf_len,

	--
	-- Проверить возможность распределить в буфере заданный объём памяти
	--
	-- Реального распределения памяти данная функция не выполняет.
	--
	-- Данный метод рекомендуется применять в процессе добавления в буфер
	-- данных, когда есть потенциальная вероятность переполнения буфера.
	-- Это позволит избежать падения программы на assert при добавлении
	-- данных в буфер вне его максимального размера (текущий максимальный
	-- размер буфера равен 256 Мбайт).
	--
	-- Возвращает 1, если в буфере может быть распределён заданный объём
	-- памяти и 0 -- если нет.
	--
	enough = ffi.C.vbuf_enough,

	--
	-- Гарантировать, что в буфере есть заданный объём свободной памяти
	--
	willneed = ffi.C.vbuf_ensure,

	--
	-- Проверить, что буфер имеет не менее чем заданное количество данных
	-- и если это не так, то выбросить исключение
	--
	-- Параметром данного метода выступает количество байт, которое должно
	-- быть в буфере.
	--
	have = ffi.C.vbuf_can_read,

	--
	-- Проверить что буфер пуст и если это не так, то выбросить исключение
	--
	-- Параметром данного метода опционально выступае строка -- сообщение
	-- об ошибке.
	--
	atend = ffi.C.vbuf_read_atend,

	--
	-- Возврат указателя на новый блок памяти в буфере заданного размера
	--
	-- Если в буфере нет свободного места под данные заданного размера, то
	-- буфер будет увеличен. Если свободного места достаточно, то просто будет
	-- возвращён указатель и изменены позиции в буфере.
	--
	-- Результат данной функции должен быть использован немедленно, так как
	-- при последующих изменениях буфера возвращённый указатель может стать
	-- невалидным.
	--
	need = function (_self, _xbytes)
		return ffi.C.vbuf_append (_self, NULL, _xbytes);
	end,

	--
	-- Поиск подстроки _s в буфере начиная с позиции _i
	--
	-- Позиция _i может выходить за границы буфера. В этом случае метод вернёт
	-- -1
	--
	-- ВНИМАНИЕ: в отличии от самого LUA позиция _i является 0-based (то есть
	--           индексация позиций в буфере начинается с 0, а не с 1)
	--
	-- Возвращает позицию в буфере (0-based) следующую за найденной подстрокой
	-- или -1, если подстрока не найдена
	--
	-- Данный метод не влияет на сам буфер и может вызываться как для RO-буферов,
	-- так и для RW-буферов
	--
	find = function (_self, _s, _i)
		assert (_s ~= nil and (type (_s) == "string") and (#_s > 0))

		_i = tonumber (_i)
		if (_i == nil) or (_i < 0) then
			_i = 0
		end

		return ffi.C.luaO_vbuf_find (_self, _i, _s, #_s)
	end,

	--
	-- Записать в буфер число как 8-битное целое без знака
	--
	u8 = function(_self, _i)
		ffi.C.vbuf_write_u8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 16-битное целое без знака
	--
	u16 = function (_self, _i)
		ffi.C.vbuf_write_u16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 32-битное целое без знака
	--
	u32 = function (_self, _i)
		ffi.C.vbuf_write_u32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 64-битное целое без знака
	--
	u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoull (_i, NULL, 10)
		end

		ffi.C.vbuf_write_u64 (_self, _i)
	end,

	--
	-- Записать в буфер число как 8-битное целое со знаком
	--
	i8 = function(_self, _i)
		ffi.C.vbuf_write_i8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 16-битное целое со знаком
	--
	i16 = function (_self, _i)
		ffi.C.vbuf_write_i16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 32-битное целое со знаком
	--
	i32 = function (_self, _i)
		ffi.C.vbuf_write_i32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 64-битное целое со знаком
	--
	i64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoll (_i, NULL, 10)
		end

		ffi.C.vbuf_write_i64 (_self, _i)
	end,

	--
	-- Записать в буфер произвольную строку
	--
	string = function (_self, _s)
		ffi.C.vbuf_append (_self, _s, #_s)
	end,

	--
	-- Записать в буфер данные, заданные указателем и размером
	--
	raw = ffi.C.vbuf_append,

	--
	-- Записать в буфер число с кодированием его в BER-формате
	--
	ber = function (_self, _i)
		ffi.C.vbuf_write_varint32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число с кодированием его в BER-формате
	--
	varint32 = function (_self, _i)
		ffi.C.vbuf_write_varint32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u8 = function (_self, _i)
		ffi.C.vbuf_write_fu8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u16 = function (_self, _i)
		ffi.C.vbuf_write_fu16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u32 = function (_self, _i)
		ffi.C.vbuf_write_fu32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoull (_i, NULL, 10)
		end

		ffi.C.vbuf_write_fu64 (_self, _i)
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i8 = function (_self, _i)
		ffi.C.vbuf_write_fi8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i16 = function (_self, _i)
		ffi.C.vbuf_write_fi16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i32 = function (_self, _i)
		ffi.C.vbuf_write_fi32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoll (_i, NULL, 10)
		end

		ffi.C.vbuf_write_fi64 (_self, _i)
	end,

	--
	-- Записать в буфер пару {длина блока данных в BER-формате,
	-- блок данных}
	--
	field = function (_self, _s)
		ffi.C.vbuf_write_fs (_self, _s, #_s)
	end,

	--
	-- Записать в буфер пару {размер данных в BER-формате, данные}
	--
	field_raw = function (_self, _s, _ln)
		ffi.C.vbuf_write_fs (_self, _s, _ln)
	end,

	--
	-- Прочитать из буфера 8-битное целое без знака
	--
	read_u8 = ffi.C.vbuf_read_u8,

	--
	-- Прочитать из буфера 16-битное целое без знака
	--
	read_u16 = ffi.C.vbuf_read_u16,

	--
	-- Прочитать из буфера 32-битное целое без знака
	--
	read_u32 = ffi.C.vbuf_read_u32,

	--
	-- Прочитать из буфера 64-битное целое без знака
	--
	read_u64 = ffi.C.vbuf_read_u64,

	--
	-- Прочитать из буфера 8-битное целое со знаком
	--
	read_i8 = ffi.C.vbuf_read_i8,

	--
	-- Прочитать из буфера 16-битное целое со знаком
	--
	read_i16 = ffi.C.vbuf_read_i16,

	--
	-- Прочитать из буфера 32-битное целое со знаком
	--
	read_i32 = ffi.C.vbuf_read_i32,

	--
	-- Прочитать из буфера 64-битное целое со знаком
	--
	read_i64 = ffi.C.vbuf_read_i64,

	--
	-- Прочитать из буфера блок данных заданного размера
	--
	-- Используется память, которая была распределена в буфере, поэтому данные
	-- необходимо использовать немедленно. Однако это очень эффективная функция,
	-- поскольку она никакой дополнительной памяти не распределяет
	--
	read_raw = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		return ffi.C.vbuf_read_bytes (_self, _n)
	end,

	--
	-- Прочитать из буфера блок данных заданного размера и вернуть как
	-- бинарную строку
	--
	read_string = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		return ffi.string (ffi.C.vbuf_read_bytes (_self, _n), _n)
	end,

	--
	-- Прочитать из буфера блок данных заданного размера и вернуть как
	-- новый буфер для чтения
	--
	-- Используется память, которая была распределена в исходном буфере, поэтому
	-- данные необходимо использовать немедленно. Однако это очень эффективная
	-- функция, поскольку она никакой дополнительной памяти не распределяет
	--
	read_tbuf = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		return tbuf.ronew (ffi.C.vbuf_read_bytes (_self, _n), _n)
	end,

	--
	-- Пропустить в буфере блок данных заданного размера
	--
	skip = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		ffi.C.vbuf_read_bytes (_self, _n)
	end,

	--
	-- Прочитать из буфера 8-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u8 = ffi.C.vbuf_read_fu8,

	--
	-- Прочитать из буфера 16-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u16 = ffi.C.vbuf_read_fu16,

	--
	-- Прочитать из буфера 32-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u32 = ffi.C.vbuf_read_fu32,

	--
	-- Прочитать из буфера 64-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u64 = ffi.C.vbuf_read_fu64,

	--
	-- Прочитать из буфера 8-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i8 = ffi.C.vbuf_read_fi8,

	--
	-- Прочитать из буфера 16-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i16 = ffi.C.vbuf_read_fi16,

	--
	-- Прочитать из буфера 32-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i32 = ffi.C.vbuf_read_fi32,

	--
	-- Прочитать из буфера 64-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i64 = ffi.C.vbuf_read_fi64,

	--
	-- Прочитать 32-х битное целое без знака, закодированное в BER-формате
	--
	read_ber = ffi.C.vbuf_read_varint32,

	--
	-- Прочитать 32-х битное целое без знака, закодированное в BER-формате
	--
	read_varint32 = ffi.C.vbuf_read_varint32,

	--
	-- Прочитать из буфера поле как бинарную строку
	--
	read_field_string = function (_self)
		return _self:read_string (_self:read_varint32 ());
	end,

	--
	-- Вернуть поле как буфер
	--
	read_field_tbuf = function (_self)
		return _self:read_tbuf (_self:read_varint32 ())
	end,

	--
	-- Пропустить поле в буфере
	--
	skip_field = function (_self)
		_self:skip (_self:read_varint32 ())
	end,

	--
	-- Вернуть указатель на занятую область буфера и её размер без очистки
	-- буфера
	--
	gets = function (_self)
		return _self.ptr, _self:len ()
	end,

	--
	-- Вернуть указатель на занятую область буфера и её размер с очисткой
	-- буфера. В общем случае возвращённая память будет валидна до следующей
	-- записи в буфер
	--
	-- Подобный вариант данной функции (с очисткой буфера) оставлен из
	-- соображений совместимости с предыдущей версией octopus, хотя с точки
	-- зрения эффективности использования памяти лучше был бы вариант возврата
	-- здесь памяти без очистки с последующим вызовом reset
	--
	pack = function (_self)
		local len = ffi.C.vbuf_len (_self)
		local ptr = ffi.C.vbuf_read_bytes (_self, len);

		return ptr, len
	end
}

--
-- Метатаблица буфера
--
local __tbuf_mt = {
	__index = __tbuf_op,
	__len = function (_self) return _self:len () end,
	__gc = ffi.C.vbuf_destroy
}

--
-- Тип динамического буфера
--
__M.tbuf_t = ffi.metatype (ffi.typeof ("struct vbuf"), __tbuf_mt)

--
-- Тип указателя на динамический буфер
--
__M.tbuf_ptr_t = ffi.typeof ("struct vbuf*")

--
-- Глобальная функция создания нового буфера Read/Only
--
function __M.ronew (_p, _size)
	local b = __M.tbuf_t ()
	b:roinit (_p, _size)
	return b
end

--
-- Глобальная функция создания нового буфера Read/Write произвольного размера
--
function __M.rwnew ()
	local b = __M.tbuf_t ()
	b:rwinit ()
	return b
end

--
-- Глобальная функция создания нового буфера Read/Write фиксированного размера
--
function __M.fxnew (_p, _size)
	local b = __M.tbuf_t ()
	b:fxinit (_p, _size)
	return b
end

--
-- Возвращаем определения модуля как результат require
--
return __M
