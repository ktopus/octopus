local fiber  = require ("fiber")
local box    = require ("box")
local index  = require ("index")
local ffi    = require ("ffi")
local bit    = require ("bit")
local net    = require ("net")
local expire = require ("box.expire")

local assert, pcall, error, print, ipairs, pairs, type = assert, pcall, error, print, ipairs, pairs, type
local string, tonumber, tostring, table, box, fiber = string, tonumber, tostring, table, box, fiber
local say_error = say_error

user_proc = user_proc or {}
local user_proc = user_proc

module(...)

--
-- Выдача всех записей заданной таблицы, которые находятся в её заданном
-- индексе (это не обязательно должен быть первичный ключ) и в заданном
-- индексом порядке
--
-- Выдача ограничена 10 тысячами записей, так как всё равно размер буфера
-- ограничен
--
user_proc.get_all_tuples = box.wrap(function (ushard, n, i)
	--
	-- Максимальное количество данных в результате. 0 - отключает контроль
	--
	local MAX_RESULT_SIZE = 10000

	--
	-- Таблица, из которой надо получить записи
	--
	local object_space = ushard:object_space (n)
	if not object_space then
		error ("no such object_space:" .. n .. " in shard:" .. ushard:id ())
	end

	--
	-- Индекс, по которому будем выполнять итерирование
	--
	if i == nil then
		i = 0
	end

	--
	-- Ссылки на записи, которые будут выданы в качестве результата
	--
	local result = {}

	--
	-- Проходим по всему заданному индексу
	--
	for t in object_space:index(i):iter () do
		--
		-- Если размер блока исчерпан, то завершаем цикл
		--
		if (#result >= MAX_RESULT_SIZE) then
			break
		end

		--
		-- Для записей в таблицу вставляется ссылка на неё а не сама
		-- запись
		--
		table.insert (result, t)
	end

	--
	-- При обработке ответа во враппере в буфер будут помещены ссылки на
	-- записи, а не их копии
	--
	return 0, result
end)

--
-- Получить список всех первичных ключей объектов для заданной таблицы
--
-- Не используем обёртку box.wrap, так как нам нужно самостоятельно сформировать
-- ответ в буфере, чтобы ускорить работу и сэкономить память за счёт помещения в
-- буфер не самих набранных блоков ключей, а ссылок на них
--
-- В данной функции предполагается, что первичным ключём всегда является
-- первое поле записи таблицы
--
user_proc.get_all_pkeys = function (out, request, n, batch_size)
	--
	-- Таблица, из которой надо извлечь первичные ключи
	--
	local object_space = box.ushard():object_space(n)
	if not object_space then
		error ("no such object_space:" .. n .. " in shard:" .. box.ushard():id())
	end

	--
	-- Размер блока записей в таблице, помещаемых в один пакет
	--
	if batch_size == nil or batch_size < 50 then
		batch_size = 50
	end

	--
	-- Общее число набранных ключей
	--
	local key_count = 0

	--
	-- Внутренняя функция набора одного блока первичных ключей размером
	-- batch_size записей
	--
	local function chunk (_index, _restart)
		local count, keys = 0, {}

		--
		-- Проходим по заданному индексу начиная с заданной записи
		--
		for t in _index:iter (_restart) do
			--
			-- Если набор блока первичных ключей закончен, то возвращаем в
			-- качестве точки перезапуска запись, ключ которой не был добавлен
			-- в блок и список первичных ключей
			--
			if (count >= batch_size) then
				return t, keys
			end

			--
			-- Вставляем первичный ключ (первое поле записи) в список ключей
			--
			table.insert (keys, string.tofield (t[0]))

			--
			-- Подсчёт обработанных записей
			--
			count = count + 1
		end

		--
		-- В качестве признака того, что записей больше нет возвращаем false
		-- а не nil в качестве точки перезапуска, иначе мы не сможем обработать
		-- последний блок (for обрабатывает false как продолжение итерации, так
		-- как это валидный объект, а мы уже сами прерываем цикл)
		--
		return false, keys
	end

	--
	-- Набор блоков
	--
	local packs = {}

	--
	-- Проходим по всему первичному ключу таблицы и собираем массив блоков
	-- первичных ключей
	--
	for restart, keys in chunk, object_space:index (0) do
		--
		-- Если очередной блок содержит ключи
		--
		if #keys > 0 then
			--
			-- Общее число ключей во всех блоках
			--
			key_count = key_count + #keys

			--
			-- Собираем блок в единое целое
			--
			local pack = table.concat (keys)

			--
			-- И добавляем его в список блоков
			--
			table.insert (packs, pack)
		end

		--
		-- Если в качестве точки перезапуска вернулось false, то явно
		-- прерываем цикл
		--
		if restart == false then
			break
		end
	end

	--
	-- Формируем в буфере заголовок ответа
	--
	local header = out:add_iov_iproto_retcode (request)
	--
	-- Текущий размер буфера, равен размеру добавленного заголовка
	--
	local bytes = out.bytes
	--
	-- Добавляем в буфер общее число ключей в виде 32-х битного числа
	--
	out:add_iov_string (string.tou32 (key_count))
	--
	-- Добавляем в буфер ссылки на блоки, в которые собраны первичные ключи
	--
	for _, pack in ipairs (packs) do
		out:add_iov_ref (pack, #pack)
	end
	--
	-- Размер добавленных после заголовка данных
	--
	bytes = out.bytes - bytes
	--
	-- Общий размер ответа равен размеру до добавления данных плюс размер
	-- добавленных данных (такие сложности нужны потому, что автоматически
	-- размер ответа не корректируется, а поле out.bytes всегда содержит
	-- текущий размер буфера)
	--
	header.data_len = header.data_len + bytes
end

--
-- Пример реализации фоновой обработки данных и использования fiber.sleep
--
user_proc.drop_first_tuple = box.wrap (function (_ushard, _n, _bs)
	--
	-- Функция извлечения из записи значений индексируемых полей в порядке,
	-- определяемом индексом. Если в качестве индекса задан первичный индекс,
	-- то будет извлечён первичный ключ записи
	--
	local function ixvalue (_idx, _tuple)
		ixv = {}

		for i, ti in ipairs (_idx.__field_indexes) do
			ixv[i] = _tuple:strfield (ti)
		end

		return ixv
	end

	--
	-- Функция обработки данных, выполняемая в отдельной транзакции
	--
	-- Удаляет блок заданного размера начальных записей из заданной таблицы.
	-- Если записи были удалены, то возвращает признак продолжения итераций
	-- (false), если записей больше не осталось, то возвращает признак
	-- остановки итераций (true) и сообщение для вывода в лог
	--
	local function drop_first_tuple_0 (_ushard, _n, _bs)
		assert ((_n ~= nil) and (_n >= 0))
		assert ((_bs ~= nil) and (_bs > 0))

		local object_space = _ushard:object_space (_n)
		local pkey         = object_space:index (0)

		local count = 0
		for t in pkey:iter () do
			if count >= _bs then
				return false
			end

			local tkey = ixvalue (pkey, t)
			print ("drop first tuple (0): step=" .. count .. " delete key={" .. table.concat (tkey, ", ") .. "} sid=" .. _ushard:id () .. " osp=" .. _n)
			_ushard:delete_noret (_n, tkey)
			count = count + 1
		end

		return true, "no tuple in sid=" .. _ushard:id () .. " osp=" .. _n
	end

	--
	-- Отдельная нить, запускаемая из обработчика запроса, в которой нет
	-- неявно открытых транзакций
	--
	-- Здесь fiber.sleep не только можно, но и нужно использовать, чтобы не
	-- заблокировать инстанс наглухо. Но так как это делается в отдельной нити,
	-- для которой на момент вызова fiber.sleep нет открытой транзакции, это не
	-- приводит к ошибкам. Работу с данными выполняем в отдельной функции, для
	-- которой явно открываем транзакцию
	--
	local function drop_first_tuple_fb (_sid, _n, _bs)
		assert ((_n ~= nil) and (_n >= 0))
		assert ((_bs ~= nil) and (_bs > 0))

		--
		-- Нить будет работать пока вызываемая функция не вернёт результат
		-- отличный от нуля или не возникнет ошибка транзакции
		--
		while true do
			--
			-- Ожидаем некоторое время
			--
			print ("drop first tuple (fb): sleeping")
			fiber.sleep (0.1)

			--
			-- Здесь будет открыта транзакция в привязке к конкретному шарду,
			-- выполнена заданная функция (которой будет передан соответствующий
			-- шард и параметры) и сделано подтверждение изменений данных
			--
			-- Первым результатом возвращается булевский признак успешного
			-- завершения транзакции, а в остальных --- результаты, которые
			-- возвращает вызываемая функция или сообщение об ошибке
			--
			-- В случае проблем с обработкой транзакции или если вызываемая
			-- функция выбросит исключение, то вернётся ok равное false, а
			-- в done_or_err будет содержаться её расшифровка. Выброс исключения
			-- это единственный способ для вызываемой функции отменить все
			-- изменения, сделанные в рамках транзакции
			--
			local ok, done_or_err, msg = box.with_named_txn (_sid, "drop_first_tuple_0", drop_first_tuple_0, _n, _bs)

			--
			-- Если транзакция закончилась неуспешно, то выводим сообщение в
			-- лог и завершаем работу нити
			--
			if not ok then
				print ("drop first tuple (fb): transaction failed with " .. done_or_err)
				break
			--
			-- Иначе если вызываемая функция вернула признак завершения цикла,
			-- то печатаем её сообщение в лог и завершаем работу нити
			--
			elseif done_or_err then
				print ("drop first tuple (fb) done with " .. msg)
				break
			end

			--
			-- Подчищаем память нити и уходим на повторное ожидание. Здесь это
			-- нужно делать явно, так как пока нить не завершится использованная
			-- память не будет очищена
			--
			fiber.gc ()
		end
	end

	--
	-- Преобразуем номер таблицы для удаления данных из строки в число
	-- с проверкой на NIL
	--
	_n = tonumber (_n) or 0
	--
	-- Преобразуем размер блока для удаления данных из строки в число
	-- с проверкой на nil
	--
	_bs = tonumber (_bs) or 10
	--
	-- Корректируем размер блока
	--
	if (_bs <= 0) or (_bs > 10) then
		_bs = 10
	end

	--
	-- Сам обработчик запроса запускается в рамках транзакции, однако ничего
	-- с данными не делает, а только запускает нить периодической обработки
	-- данных, передавая идентификатор шарда и размер блока
	--
	-- ВНИМАНИЕ: нить всегда оформляется как функция без параметров. Все
	--           параметры передаются в теле функции
	--
	fiber.create (function () drop_first_tuple_fb (_ushard:id (), _n, _bs) end)
	return 0
end)

local typemap = { [8] = ffi.typeof('uint64_t *'),
				  [4] = ffi.typeof('uint32_t *'),
				  [2] = ffi.typeof('uint16_t *')}

user_proc.sum_u64 = box.wrap(function (ushard, n, pk)
	local object_space = ushard:object_space(n)
	local obj = object_space:index(0):find(pk)
	if not obj then
		return 0x202, {"not found"}
	end

	--
	-- think twise before doing raw access to box_tuple
	--
	local t = obj:raw_box_tuple() -- "raw" pointer to slab allocated 'struct box_tuple'
	local f, offt, len = {}, 0
	for i = 0, t.cardinality - 1 do
		len, offt = box.decode_varint32(t.data, offt)
		local v
		if typemap[len] then
			v = ffi.cast(typemap[len], t.data + offt)[0]
		else
			v = ffi.string(t.data + offt, len)
		end

		table.insert(f, v)
		offt = offt + len
	end

	local sum = 0
	for k, v in ipairs(f) do
		local n = tonumber(v)
		if n ~= nil then
			sum = sum + n
		end
	end

	return 0, {box.tuple(tostring(sum))}
end)

user_proc.sum_u64_v2 = box.wrap(function (ushard, n, pk)
	local object_space = ushard:object_space(n)
	local tuple = object_space:index(0):find(pk)
	if not tuple then
		return 0x202, {"not found"}
	end

	local sum = 0
	for i = 0, tuple.cardinality - 1 do
		local ok, v = pcall(tuple.numfield, tuple, i) -- method call
		if not ok then
			v = tonumber(tuple:strfield(i))
		end
		if v then
			sum = sum + v
		end
	end

	return 0, {box.tuple(tostring(sum))}
end)

--
-- Полная очистка заданной таблицы с использованием стандартной операции
-- удаления записей
--
-- Использовать с осторожностью, так как для больших таблиц может занимать
-- много времени. Предпочтительнее использовать iproto-команду TRUNCATE,
-- которая работает гораздо быстрее, так же является атомарной и использует
-- минимум места в памяти и в журнале
--
-- В данной функции предполагается, что первичным ключём таблицы является
-- первое поле записи
--
-- FIXME: если удаление данных будет длиться дольше, чем период ожидания
--        подтверждающего NOP от лидера шарда, то при условии работы шарда
--        в RAFT режиме, по завершении данной функции в сохранении транзакции
--        может быть отказано, так как фолловеры могут уйти на перевыборы
--
user_proc.truncate = box.wrap(function (ushard, n)
	local object_space = ushard:object_space(n)
	if not object_space then
		error ("no such object_space: " .. n .. "in shard: " .. ushard:id())
	end

	local pk = object_space:index(0)
	local c = 0;

	print ("truncating object_space[".. n .. "] in shard:" .. ushard:id())
	for tuple in pk:iter () do
		object_space:delete (tuple[0])
		c = c + 1
		if c % 1000000 == 0 then
			print (" " .. c / 1000000 .. "M tuples")
		end
	end

	print ("truncated " .. c .. " tuples")
	return 0, 0
end)

--
-- Функция для проверки обхода составных древовидных индексов в заданном
-- порядке и заданным смещением и лимитом
--
user_proc.iterator = box.wrap(function (ushard, n, key, limit, dir, offset)
	local os = ushard:object_space(n)
	local pk = os:index(0)
	local result = {}
	local off = offset and tonumber(offset) or 0

	if limit == nil then
		limit = 1024
	else
		limit = tonumber(limit)
	end

	local next, state
	if pk:type() == 'TREE' then
		next, state = pk:diter(dir or 'forward', key)
	else
		next, state = pk:iter(key)
	end

	for tuple in index.offset(off, next, state) do
		table.insert(result, tuple)
		limit = limit - 1
		if limit == 0 then
			break
		end
	end

	return 0, result
end)

--
-- Функция для проверки обхода составных древовидных индексов в прямом
-- порядке
--
user_proc.iterator2 = box.wrap(function (ushard, n, key)
	local os = ushard:object_space(0)
	local pk = os:index(n)
	local result = {}

	for tuple in pk:iter(tonumber(key)) do
		table.insert(result, tuple)
	end

	return 0, result
end)

--
-- Функция для проверки обхода составных древовидных индексов в обратном
-- порядке
--
user_proc.iterator2r = box.wrap(function (ushard, n, key)
	local os = ushard:object_space(0)
	local pk = os:index(n)
	local result = {}

	for tuple in pk:riter(tonumber(key)) do
		table.insert(result, tuple)
	end

	return 0, result
end)

--
-- Функция для проверки защиты от переключения контекста при обходе индекса
--
-- В случае, если функция выполняется в рамках транзакции, то защита выполняется
-- на уровне вызова fiber.sleep. Однако если обход выполняется вне транзакции
-- то защита от переключения контекста выполняется на уровне самого итератора
--
-- Вообще говоря запустить итератор вне транзакции довольно сложно, так как
-- это требует специальных усилий, чтобы добраться до шарда, но при желании
-- всё же можно. Но такое поведение не тестируем, так как это ну очень уж
-- большая экзотика
--
user_proc.iterator3 = box.wrap(function (ushard)
	local os = ushard:object_space(0)
	local pk = os:index(0)

	for tuple in pk:iter() do
		fiber.sleep (0.1)
	end

	return 0
end)

local function test0()
	return 0, {box.tuple("abc", "defg", "foobar"), box.tuple("abc", "defg"), box.tuple("abc")}
end

local function test1()
	return 0, {box.tuple("abc", "defg", "foobar"), box.tuple("abc", "defg"), box.tuple("abc")}
end

local function tos(s)
	return tostring(s):gsub("0x%w+", "0xPTR")
end

local function test2(ushard)
	local os = ushard:object_space(0)

	local legacy_pk = os:index(0)
	local new_pk    = os:index(0)

	local a = tos(legacy_pk)
	local b = tos(new_pk)
	return 0, {box.tuple(a, b)}
end

local function test3(ushard)
	local os = ushard:object_space(0)
	local pk = os:index(0)

	local t = pk:find("11")
	return 0, {box.tuple(tos(t), t:strfield(0), t[0])}
end

local function test4(ushard)
	local os = ushard:object_space(0)
	local pk = os:index(0)

	local k = {}
	for i = 0, 1000 do
		k[i] = tostring(i)
	end

	local n = 0
	for i = 0, 1000 do
		local t = pk:find(k[i])
		if t ~= nil then
			n = n + 1
		end
	end

	local idx = os:index(1)
	for i = 0, 1000 do
		local t = idx:find(k[i], i, k[i])
		if t ~= nil then
			n = n + 1
		end
	end

	for i = 0, 1000 do
		local t = idx:find(k[i], i)
		if t ~= nil then
			n = n + 1
		end
	end

	return 0, {box.tuple(tostring(n))}
end

local function test5(ushard)
	local os = ushard:object_space(1)

	local result = {}

	table.insert(result, os:index(0):find(0))
	table.insert(result, os:index(1):find(0))
	table.insert(result, os:index(2):find(0))
	table.insert(result, os:index(3):find(0))

	return 0, result
end

local function test6(ushard)
	return 0, {ushard:replace(0, "\0\0\0\0", "\0\0\0\0", "\0\0\0\0")}
end

local function test7(ushard)
	local result = {}

	table.insert(result, ushard:object_space(0):index(0):find("99"))
	table.insert(result, ushard:update(0, "99", {2,"set","9999"}))
	table.insert(result, ushard:delete(0, "99"))
	table.insert(result, box.tuple{ tostring(ushard:object_space(0):index(0):find("99")) })

	return 0, result
end

local function test8(ushard)
	local result = {}

	table.insert(result, ushard:object_space(2):index(0):find(0, 0))
	table.insert(result, ushard:update(2, {"\0\0\0\0","\0\0\0\0"}, {2,"set","9999"}))
	table.insert(result, ushard:delete(2, {"\0\0\0\0","\0\0\0\0"}))
	table.insert(result, box.tuple{ tostring(ushard:object_space(2):index(0):find(0, 0)) })

	return 0, result
end

local function test9(ushard)
	local os = ushard:object_space(2)

	local result = {}
	table.insert(result, os:replace("\0\0\0\0", "\0\0\0\0", "","",""))
	table.insert(result, os:index(0):find(0, 0))
	table.insert(result, os:update({"\0\0\0\0","\0\0\0\0"}, {2,"set16",0}, {3,"set32", 0}, {4,"set64", 0}))
	table.insert(result, os:update({"\0\0\0\0","\0\0\0\0"}, {2,"add16", 0}, {3, "or32", 14}, {4, "xor64", 99}))
	table.insert(result, os:index(0):find(0, 0))

	return 0, result
end

local function test10(ushard)
	return 0, {ushard:replace(0, "\0\0\0\0", "dead", "beef")}
end

local function test11(ushard)
	ushard:replace(0, "\0\0\0\0", "dead", "beef")
	error("oops")
end

--
-- Функция для проверки блокировки косвенного вызова функции meta_truncate,
-- предназначенной для вызова только через интерфейс администратора, через
-- протокол iproto с использованием LUA-обёртки
--
local function test12(ushard, n)
	local r = user_proc.meta_truncate (ushard:id (), tonumber (n))
	if r ~= "ok" then
		error (r)
	end

	--
	-- Возвращаем только код ответа, так можно, если результат не нужен
	--
	return 0
end

--
-- Проверяем, что попытки передать управление при открытой транзакции
-- выбрасывают исключения
--
-- То, что данные функции работают нормально вне транзакций проверяется
-- при проверке работы модуля expire.lua, в котором используется модуль
-- fiber_loop, который и использует fiber.sleep
--
local function test13(ushard)
	fiber.yield ()
	return 0
end
local function test14(ushard)
	fiber.sleep (1)
	return 0
end

--
-- Для всех функций тестирования указываем, что они вызываются через враппер
--
for i, f in ipairs({test0, test1, test2, test3, test4, test5, test6, test7, test8, test9, test10, test11, test12, test13, test14}) do
	user_proc["test" .. tostring(i - 1)] = box.wrap(f)
end

user_proc.position = box.wrap(function(ushard, ind, i)
	local pos = ushard:object_space(0):index(tonumber(ind)):position(tonumber(i))
	return 0, {box.tuple{tostring(pos)}}
end)

user_proc.start_expire = box.wrap(function(ushard, n, ind)
	ind = tonumber (ind) or 0
	expire.start {
		end_sleep  = 0.05,
		space      = tonumber (n),
		index      = ind,
		batch_size = 4,
		filter     = function (_t)
			return _t:strfield (1) ~= '0'
		end,
	}

	return 0, {}
end)

user_proc.multi_insert_for_partial_shard = box.wrap(function(ushard, from, to, second)
	local space = ushard:object_space(0)
	for i = tonumber(from), tonumber(to) do
		space:replace{tostring(i), second}
	end

	return 0, {}
end)
