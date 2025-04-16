--
-- LUA-интерфейс к подсистеме работы с динамическими буферами
--

--
-- Подключаем дополнительные модули
--
local ffi = require ("ffi")

--
-- Импортируем глобальные функции в локальное пространство модуля
--
local type     = type
local tonumber = tonumber
local assert   = assert

--
-- Определяем модуль в новом и старом стиле
--
local tbuf = {}
module (...)

--
-- C-объявления для работы с динамическим буфером
--
-- Объявление структуры нужно только для резервирования места, вся работа
-- с данными выполняется через C-функции, поэтому проблем с пересечением
-- имён полей и служебных слов языка LUA не возникает.
--
-- Разрешено обращение к полям tbuf.ptr и tbuf.free напрямую, но только
-- для чтения. Модифицировать эти поля не разрешается.
--
ffi.cdef[[
	struct palloc_pool;
	struct netmsg_head;
	struct tbuf
	{
		void* ptr;
		void* end;
		uint32_t free;
		struct palloc_pool* pool;
	};

	long long strtoll (const char* b, char** e, int base);
	unsigned long long strtoull (const char* b, char** e, int base);

	void luaO_tbuf_roinit (struct tbuf* _b, void* _ptr, size_t _size);
	void luaO_tbuf_rwinit (struct tbuf* _b);
	void luaO_tbuf_destroy (struct tbuf* _b);

	int luaO_tbuf_len (struct tbuf* _b);
	int luaO_tbuf_find (struct tbuf* _b, int _i, const void* _p, int _sz);

	int tbuf_enough (struct tbuf* _e, size_t _required);
	void tbuf_willneed (struct tbuf* _b, size_t _required);

	void* tbuf_append (struct tbuf* _b, const void* _data, size_t _len);
	void* netmsg_tobuf (struct tbuf* _buf, struct netmsg_head* _head);

	void write_u8  (struct tbuf* _b, u8  _v);
	void write_u16 (struct tbuf* _b, u16 _v);
	void write_u32 (struct tbuf* _b, u32 _v);
	void write_u64 (struct tbuf* _b, u64 _v);

	void write_i8  (struct tbuf* _b, i8  _v);
	void write_i16 (struct tbuf* _b, i16 _v);
	void write_i32 (struct tbuf* _b, i32 _v);
	void write_i64 (struct tbuf* _b, i64 _v);

	void write_varint32 (struct tbuf* _b, u32 _v);

	void write_field_u8  (struct tbuf* _b, i8  _v);
	void write_field_u16 (struct tbuf* _b, i16 _v);
	void write_field_u32 (struct tbuf* _b, i32 _v);
	void write_field_u64 (struct tbuf* _b, i64 _v);

	void write_field_i8  (struct tbuf* _b, i8  _v);
	void write_field_i16 (struct tbuf* _b, i16 _v);
	void write_field_i32 (struct tbuf* _b, i32 _v);
	void write_field_i64 (struct tbuf* _b, i64 _v);

	void write_field_s (struct tbuf* _b, const u8* _s, u32 _n);

	void read_must_have (struct tbuf* _b, i32 _n);
	void read_must_end (struct tbuf* _b, const char* _e);

	u8  luaO_read_u8  (struct tbuf* _b);
	u16 luaO_read_u16 (struct tbuf* _b);
	u32 luaO_read_u32 (struct tbuf* _b);
	u64 luaO_read_u64 (struct tbuf* _b);

	i8  luaO_read_i8  (struct tbuf* _b);
	i16 luaO_read_i16 (struct tbuf* _b);
	i32 luaO_read_i32 (struct tbuf* _b);
	i64 luaO_read_i64 (struct tbuf* _b);

	u8  read_field_u8  (struct tbuf* _b);
	u16 read_field_u16 (struct tbuf* _b);
	u32 read_field_u32 (struct tbuf* _b);
	u64 read_field_u64 (struct tbuf* _b);

	i8  read_field_i8  (struct tbuf* _b);
	i16 read_field_i16 (struct tbuf* _b);
	i32 read_field_i32 (struct tbuf* _b);
	i64 read_field_i64 (struct tbuf* _b);

	u32 read_varint32 (struct tbuf* _b);

	void* read_bytes (struct tbuf* _b, u32 _n);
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
local luaO_tbuf_op = {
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
	roinit = ffi.C.luaO_tbuf_roinit,

	--
	-- Инициализация буфера для чтения/записи данных
	--
	-- Данный метод может вызываться только для неинициализированных буферов
	-- или для буферов, которые ранее были инициализированы для чтения/записи.
	--
	-- Помимо очистки буфер привязывается к пулу памяти текущей нити и освобождает
	-- ссылку на ранее использованный пул. Такая схема позволяет освобождать
	-- память, которая связана с "зомби"-пулами. Так как такие пулы не чистятся,
	-- то если оставить буфер привязанным к ним, то память в итоге переполнится.
	--
	-- Например при старте программы запускаются LUA-скрипты создающие глобальные
	-- буфера, которые потом просто переиспользуются. Поскольку это выполняется
	-- в нити, которая потом переходит в статус "зомби", то связанный с ней пул
	-- памяти так же становится "зомби" и отключается от неё. Если все так и
	-- оставить, то такой буфер при использовании постепенно переполнит этот
	-- пул и программа упадёт после выжирания всей свободной памяти. Для того,
	-- чтобы этого не происходило перед каждым использованием такого буфера для
	-- него вызывается reset и он перепривязывается к новому пулу памяти, а от
	-- предыдущего отключается.
	--
	rwinit = ffi.C.luaO_tbuf_rwinit,

	--
	-- Явное разрушение буфера
	--
	-- Несмотря на то, что автоматическое разрушение буфера будет работать
	-- корректно тем не менее хорошей практикой является явная чистка буфера
	-- перед завершением работы с ним. Это позволяет максимально быстро
	-- освободить используемые им ресурсы.
	--
	destroy = ffi.C.luaO_tbuf_destroy,

	--
	-- Полная очистка буфера
	--
	-- reset отличается от destroy тем, что после него можно снова использовать
	-- буфер. После destroy буфер необходимо сначала снова инициализировать, без
	-- этого его использование невозможно
	--
	reset = ffi.C.luaO_tbuf_rwinit,

	--
	-- Текущий размер актуальной области данных в буфере
	--
	-- Функции data () нет, предлагается использовать прямое обращение к полю
	-- буфера ptr. Это не намного, но все же ускоряет работу
	--
	len = ffi.C.luaO_tbuf_len,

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
	enough = ffi.C.tbuf_enough,

	--
	-- Гарантировать, что в буфере есть заданный объём свободной памяти
	--
	willneed = ffi.C.tbuf_willneed,

	--
	-- Проверить, что буфер имеет не менее чем заданное количество данных
	-- и если это не так, то выбросить исключение
	--
	-- Параметром данного метода выступает количество байт, которое должно
	-- быть в буфере.
	--
	have = ffi.C.read_must_have,

	--
	-- Проверить что буфер пуст и если это не так, то выбросить исключение
	--
	-- Параметром данного метода опционально выступае строка -- сообщение
	-- об ошибке.
	--
	atend = ffi.C.read_must_end,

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
		return ffi.C.tbuf_append (_self, NULL, _xbytes);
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

		return ffi.C.luaO_tbuf_find (_self, _i, _s, #_s)
	end,

	--
	-- Записать в буфер число как 8-битное целое без знака
	--
	u8 = function(_self, _i)
		ffi.C.write_u8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 16-битное целое без знака
	--
	u16 = function (_self, _i)
		ffi.C.write_u16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 32-битное целое без знака
	--
	u32 = function (_self, _i)
		ffi.C.write_u32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 64-битное целое без знака
	--
	u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoull (_i, NULL, 10)
		end

		ffi.C.write_u64 (_self, _i)
	end,

	--
	-- Записать в буфер число как 8-битное целое со знаком
	--
	i8 = function(_self, _i)
		ffi.C.write_i8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 16-битное целое со знаком
	--
	i16 = function (_self, _i)
		ffi.C.write_i16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 32-битное целое со знаком
	--
	i32 = function (_self, _i)
		ffi.C.write_i32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число как 64-битное целое со знаком
	--
	i64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoll (_i, NULL, 10)
		end

		ffi.C.write_i64 (_self, _i)
	end,

	--
	-- Записать в буфер произвольную строку
	--
	string = function (_self, _s)
		ffi.C.tbuf_append (_self, _s, #_s)
	end,

	--
	-- Записать в буфер данные, заданные указателем и размером
	--
	raw = ffi.C.tbuf_append,

	--
	-- Перенести в буфер данные из сообщения
	--
	netmsg = ffi.C.netmsg_tobuf,

	--
	-- Записать в буфер число с кодированием его в BER-формате
	--
	ber = function (_self, _i)
		ffi.C.write_varint32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер число с кодированием его в BER-формате
	--
	varint32 = function (_self, _i)
		ffi.C.write_varint32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u8 = function (_self, _i)
		ffi.C.write_field_u8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u16 = function (_self, _i)
		ffi.C.write_field_u16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u32 = function (_self, _i)
		ffi.C.write_field_u32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_u64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoull (_i, NULL, 10)
		end

		ffi.C.write_field_u64 (_self, _i)
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i8 = function (_self, _i)
		ffi.C.write_field_i8 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i16 = function (_self, _i)
		ffi.C.write_field_i16 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i32 = function (_self, _i)
		ffi.C.write_field_i32 (_self, tonumber (_i))
	end,

	--
	-- Записать в буфер пару {размер числа в BER-формате, значение числа}
	--
	field_i64 = function (_self, _i)
		if type (_i) == "string" then
			_i = ffi.C.strtoll (_i, NULL, 10)
		end

		ffi.C.write_field_i64 (_self, _i)
	end,

	--
	-- Записать в буфер пару {длина блока данных в BER-формате,
	-- блок данных}
	--
	field = function (_self, _s)
		ffi.C.write_field_s (_self, _s, #_s)
	end,

	--
	-- Записать в буфер пару {размер данных в BER-формате, данные}
	--
	field_raw = function (_self, _s, _ln)
		ffi.C.write_field_s (_self, _s, _ln)
	end,

	--
	-- Прочитать из буфера 8-битное целое без знака
	--
	read_u8 = ffi.C.luaO_read_u8,

	--
	-- Прочитать из буфера 16-битное целое без знака
	--
	read_u16 = ffi.C.luaO_read_u16,

	--
	-- Прочитать из буфера 32-битное целое без знака
	--
	read_u32 = ffi.C.luaO_read_u32,

	--
	-- Прочитать из буфера 64-битное целое без знака
	--
	read_u64 = ffi.C.luaO_read_u64,

	--
	-- Прочитать из буфера 8-битное целое со знаком
	--
	read_i8 = ffi.C.luaO_read_i8,

	--
	-- Прочитать из буфера 16-битное целое со знаком
	--
	read_i16 = ffi.C.luaO_read_i16,

	--
	-- Прочитать из буфера 32-битное целое со знаком
	--
	read_i32 = ffi.C.luaO_read_i32,

	--
	-- Прочитать из буфера 64-битное целое со знаком
	--
	read_i64 = ffi.C.luaO_read_i64,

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

		return ffi.C.read_bytes (_self, _n)
	end,

	--
	-- Прочитать из буфера блок данных заданного размера и вернуть как
	-- бинарную строку
	--
	read_string = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		return ffi.string (ffi.C.read_bytes (_self, _n), _n)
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

		return tbuf.ronew (ffi.C.read_bytes (_self, _n), _n)
	end,

	--
	-- Пропустить в буфере блок данных заданного размера
	--
	skip = function (_self, _n)
		if _n == nil then
			_n = _self:len ()
		end

		ffi.C.read_bytes (_self, _n)
	end,

	--
	-- Прочитать из буфера 8-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u8 = ffi.C.read_field_u8,

	--
	-- Прочитать из буфера 16-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u16 = ffi.C.read_field_u16,

	--
	-- Прочитать из буфера 32-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u32 = ffi.C.read_field_u32,

	--
	-- Прочитать из буфера 64-битное целое без знака, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_u64 = ffi.C.read_field_u64,

	--
	-- Прочитать из буфера 8-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i8 = ffi.C.read_field_i8,

	--
	-- Прочитать из буфера 16-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i16 = ffi.C.read_field_i16,

	--
	-- Прочитать из буфера 32-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i32 = ffi.C.read_field_i32,

	--
	-- Прочитать из буфера 64-битное целое со знаком, записанное в виде
	-- пары {размер в BER-формате, значение}
	--
	read_field_i64 = ffi.C.read_field_i64,

	--
	-- Прочитать 32-х битное целое без знака, закодированное в BER-формате
	--
	read_ber = ffi.C.read_varint32,

	--
	-- Прочитать 32-х битное целое без знака, закодированное в BER-формате
	--
	read_varint32 = ffi.C.read_varint32,

	--
	-- Прочитать из буфера поле как бинарную строку
	--
	read_field_string = function (_self)
		return read_string (_self, read_varint32 (_self));
	end,

	--
	-- Вернуть поле как буфер
	--
	read_field_tbuf = function (_self)
		return read_tbuf (_self, read_varint32 (_self))
	end,

	--
	-- Пропустить поле в буфере
	--
	skip_field = function (_self)
		skip (_self, read_varint32 (_self))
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
	-- буфера
	--
	pack = function (_self)
		local len = ffi.C.luaO_tbuf_len (_self)
		local ptr = ffi.C.read_bytes (_self, len);

		return ptr, len
	end
}

--
-- Определяем тип для динамического буфера
--
local luaO_tbuf_t = ffi.metatype (ffi.typeof ('struct tbuf'),
					{
						__index = luaO_tbuf_op,
						__len = function (_self) return _self:len () end,
						__gc = ffi.C.luaO_tbuf_destroy
					})

--
-- Указатель на динамический буфер
--
local luaO_tbuf_ptr_t = ffi.typeof ("struct tbuf*")

--
-- Проверка типа
--
-- Здесь жёстко проверяем, что это именно сам буфер, а не указатель на него
--
function tbuf.is (_buf)
	return ffi.istype (luaO_tbuf_t, _buf) and not ffi.istype (luaO_tbuf_ptr_t, _buf)
end

--
-- Глобальная функция создания нового буфера
--
function tbuf.rwnew ()
	local b = luaO_tbuf_t ()
	b:rwinit ()
	return b
end

--
-- Глобальная функция создания нового буфера
--
function tbuf.ronew (_ptr, _size)
	local b = luaO_tbuf_t ()
	b:roinit (_ptr, _size)
	return b
end

--
-- Возвращаем функции модуля
--
return tbuf
