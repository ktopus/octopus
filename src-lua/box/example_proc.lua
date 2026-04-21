--
-- Модуль функций для тестирования
--

--
-- Глобальный пакет для определения тестовых функций
--
user_proc = user_proc or {}

--
-- Загружаем дополнительные модули
--
local fbr = require ("fiber")
local ffi = require ("ffi")
local bit = require ("bit")
local idx = require ("index")
local box = require ("box")
local exp = require ("box.expire")
local dmp = require ("box.dump")

--
-- Таблица "размер типа" -> "указатель на тип"
--
local typemap = {
	[ffi.sizeof (u8_t )] = u8p_t,
	[ffi.sizeof (u16_t)] = u16p_t,
	[ffi.sizeof (u32_t)] = u32p_t,
	[ffi.sizeof (u64_t)] = u64p_t
}

--
-- Экпортируем определения функций для вызова через EXEC_LUA*
--
user_proc.iterator       = dmp.iterator
user_proc.get_tuples     = dmp.get_tuples
user_proc.get_all_tuples = dmp.get_all_tuples
user_proc.get_keys       = dmp.get_keys
user_proc.get_all_keys   = dmp.get_all_keys
user_proc.get_all_pkeys  = dmp.get_all_pkeys

--
-- Пример реализации фоновой обработки данных и использования fiber.sleep
-- в вариантах с ожиданием и без ожидания результата
--
user_proc.drop_first_tuple = box.wrap_v1 (function (_u, _n, _bs, _wait)
	--
	-- Счётчик удалённых записей
	--
	local drop_count = 0
	--
	-- Признак возникновения ошибки
	--
	local exc = nil

	--
	-- Функция обработки данных, выполняемая в отдельной транзакции
	--
	-- Удаляет блок заданного размера начальных записей из заданной таблицы.
	-- Если записи были удалены, то возвращает признак продолжения итераций
	-- (false), если записей больше не осталось, то возвращает признак
	-- остановки итераций (true) и сообщение для вывода в лог
	--
	local function drop_first_tuple_0 (_u, _n, _bs)
		assert (_u ~= nil)
		assert ((_n ~= nil) and (_n >= 0))
		assert ((_bs ~= nil) and (_bs > 0))

		local pk = _u:object_space (_n):index (0)

		local tuples = {}
		for t in pk:iter () do
			table.insert (tuples, t)
			if #tuples == _bs then
				break
			end
		end

		for count, t in ipairs (tuples) do
			local tkey = t:key (pk)
			print ("drop first tuple (0): step=" .. (count - 1) ..
					" delete key={" .. table.concat (tkey, ", ") ..
					"} sid=" .. _u:id () .. " osp=" .. _n)
			_u:delete_noret (_n, tkey)
		end

		drop_count = drop_count + #tuples
		if #tuples == _bs then
			return false
		end
		return true, "no tuple in sid=" .. _u:id () .. " osp=" .. _n
	end

	--
	-- Отдельный fiber, запускаемый из обработчика запроса, в котором нет
	-- неявно открытых транзакций
	--
	-- Здесь fiber.sleep не только можно, но и нужно использовать, чтобы не
	-- заблокировать инстанс наглухо. Но так как это делается в отдельном fiber,
	-- для которого на момент вызова fiber.sleep нет открытой транзакции, это не
	-- приводит к ошибкам. Работу с данными выполняем в отдельной функции, для
	-- которой явно открываем транзакцию
	--
	local function drop_first_tuple_fb (_uversion, _sid, _n, _bs)
		assert ((_n ~= nil) and (_n >= 0))
		assert ((_bs ~= nil) and (_bs > 0))

		--
		-- Fiber будет работать пока вызываемая функция не вернёт результат
		-- отличный от нуля или не возникнет ошибка транзакции
		--
		while true do
			--
			-- Ожидаем некоторое время
			--
			print ("drop first tuple (fb): sleeping")
			fbr.sleep (0.1)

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
			local ok, done_or_err, msg = box.with_named_txn (_uversion, _sid, "drop_first_tuple_0",
															 drop_first_tuple_0, _n, _bs)

			--
			-- Если транзакция закончилась неуспешно, то выводим сообщение в
			-- лог и завершаем работу fiber
			--
			if not ok then
				print ("drop first tuple (fb): transaction failed with " .. done_or_err)
				exc = done_or_err
				break
			--
			-- Иначе если вызываемая функция вернула признак завершения цикла,
			-- то печатаем её сообщение в лог и завершаем работу fiber
			--
			elseif done_or_err then
				print ("drop first tuple (fb) done with " .. msg)
				break
			end

			--
			-- Подчищаем память fiber и уходим на повторное ожидание. Здесь это
			-- нужно делать явно, так как пока fiber не завершится использованная
			-- память не будет очищена
			--
			fbr.gc ()
		end
	end

	--
	-- Проверяем что процедура уже выполняется и если да, то блокируем
	-- параллельный запуск
	--
	if fbr.islocked ("drop_first_tuple_lock") then
		error ("drop_first_tuple is running, please retry later")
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
	-- с данными не делает, а только запускает fiber периодической обработки
	-- данных, передавая идентификатор шарда и размер блока
	--
	-- Запуск всегда выполняется с исключительной блокировкой. Это позволяет:
	--     1. гарантировать, что в один момент времени будет запущена ровно
	--        одна такая длительная процедура
	--     2. проверить запросом drop_first_tuple_isrun что процедура выполняется
	--     3. если задано, то подождать завершения процедуры
	--
	-- ВНИМАНИЕ: fiber всегда оформляется как функция без параметров. Все
	--           параметры передаются в теле функции
	--
	say_info ("drop first tuple ...")
	fbr.create (function () fbr.locked ("drop_first_tuple_lock", drop_first_tuple_fb, _u:version (), _u:id (), _n, _bs) end, "drop_first_tuple")
	if _wait then
		if fbr.lockwait ("drop_first_tuple_lock") then
			fbr.locked ("drop_first_tuple_lock")
		end
	end
	say_info ("drop first tuple done")

	if exc then
		error (exc)
	end
	return 0, box.tuple (tostring (drop_count))
end)

--
-- Проверить выполнение fiber drop_first_tuple
--
user_proc.drop_first_tuple_isrun = box.wrap_v1 (function ()
	return fbr.islocked ("drop_first_tuple_lock") and 1 or 0
end)

--
-- Сумма полей заданной записи (без использования внутреннего кэша записи)
--
user_proc.sum_u64 = box.wrap_v1 (function (_u, _n, _pk)
	local osp = _u:object_space (_n)
	local obj = osp:index (0):find (_pk)
	if not obj then
		error ("not found")
	end

	local sum = 0

	--
	-- Самостоятельно декодируем данные записи с минимальным расходом
	-- памяти и маскимальной скоростью
	--
	local b = tbf.ronew (obj.data, obj.bsize)
	while b:len () > 0 do
		local len = b:read_varint32 ()
		local v
		if typemap[len] then
			v = tonumber (ffi.cast (typemap[len], b.ptr)[0])
		else
			v = tonumber (ffi.string (b.ptr, len))
		end

		if v then
			sum = sum + v
		end

		b:skip (len)
	end

	return 0, {box.tuple (tostring (sum))}
end)

--
-- Вторая версия функции суммирования полей записи (с использованием
-- внутреннего кэша записи)
--
user_proc.sum_u64_v2 = box.wrap_v1 (function (_u, _n, _pk)
	local osp = _u:object_space (_n)
	local obj = osp:index (0):find (_pk)
	if not obj then
		error ("object with given primary key not found")
	end

	local sum = 0

	--
	-- Используем внутренний кэш записи для максимального удобства
	-- декодирования
	--
	for i = 1, #obj do
		--
		-- Вызываем метод получения числа из записи с перехватом ошибки
		--
		local ok, v = pcall (obj.numfield, obj, i)
		if not ok then
			v = tonumber (obj:strfield (i))
		end

		if v then
			sum = sum + v
		end
	end

	return 0, {box.tuple (tostring (sum))}
end)

--
-- Полная очистка заданной таблицы с использованием стандартной операции
-- удаления записей
--
-- Использовать с осторожностью, так как для больших таблиц может занимать
-- много времени. Предпочтительнее использовать iproto-команду TRUNCATE,
-- которая работает гораздо быстрее, является атомарной и использует
-- минимум места в памяти и в журнале
--
-- FIXME: если удаление данных будет длиться дольше, чем период ожидания
--        подтверждающего NOP от лидера шарда, то при условии работы шарда
--        в RAFT режиме, по завершении данной функции в сохранении транзакции
--        может быть отказано, так как фолловеры могут уйти на перевыборы
--
-- Если уж очень хочется удалять записи из таблицы самостоятельно то лучше
-- использовать expire
--
user_proc.truncate = box.wrap_v1 (function (_u, _n)
	local osp = _u:object_space (_n)
	if not osp then
		error ("no such object_space:" .. _n .. " in shard:" .. _u:id ())
	end

	print ("truncating object_space:" .. _n .. " in shard:" .. _u:id ())
	local pk = osp:index (0)

	local tuples = {}
	for t in pk:iter () do
		table.insert (tuples, t)
	end

	for c, t in ipairs (tuples) do
		osp:delete_noret (t:key (pk))
		if c % 1000000 == 0 then
			print ("\tdelete " .. c / 1000000 .. "M tuples")
		end
	end

	print ("truncated " .. #tuples .. " tuples")
	return 0, 0
end)

--
-- Функция для проверки обхода составных древовидных индексов в заданном
-- порядке и заданным смещением и лимитом
--
user_proc.iterator = box.wrap_v1 (function (_u, _n, _key, _lim, _dir, _off)
	local osp = _u:object_space (_n)
	if not osp then
		error ("no such object_space:" .. _n .. "in shard:" .. _u:id ())
	end

	local pk = osp:index (0)
	local rs = {}

	_off = tonumber (_off)
	if _off == nil then
		_off = 0
	end
	_lim = tonumber (_lim)
	if _lim == nil then
		_lim = 1024
	end

	local next, state
	if idx.isTree (pk) then
		next, state = pk:diter (_dir or "forward", _key)
	else
		next, state = pk:iter (_key)
	end

	for t in idx.offset (_off, next, state) do
		table.insert (rs, t)
		_lim = _lim - 1
		if _lim == 0 then
			break
		end
	end

	return 0, rs
end)

--
-- Функция для проверки обхода составных древовидных индексов в прямом
-- порядке
--
user_proc.iterator2 = box.wrap_v1 (function (_u, _n, _key)
	local osp = _u:object_space (0)
	if not osp then
		error ("no such object_space:" .. _n .. "in shard:" .. _u:id ())
	end

	local pk = osp:index (_n)
	local rs = {}

	for t in pk:iter (tonumber (_key)) do
		table.insert (rs, t)
	end

	return 0, rs
end)

--
-- Функция для проверки обхода составных древовидных индексов в обратном
-- порядке
--
user_proc.iterator2r = box.wrap_v1 (function (_u, _n, _key)
	local osp = _u:object_space (0)
	if not osp then
		error ("no such object_space:" .. _n .. "in shard:" .. _u:id ())
	end

	local pk = osp:index (_n)
	if not idx.isTree (pk) then
		error ("primary index is not tree: " .. pk:type () .. ", can't reverse iterate on it")
	end

	local rs = {}
	for t in pk:riter (tonumber (_key)) do
		table.insert (rs, t)
	end

	return 0, rs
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
user_proc.iterator3 = box.wrap_v1 (function (_u)
	local pk = _u:object_space (0):index (0)

	for t in pk:iter () do
		fbr.sleep (0.1)
	end

	return 0
end)

--
-- Проверяем возврат нескольких сгенерированных записей как результата
--
user_proc.test0 = box.wrap (function ()
	return 0, {box.tuple ("abc", "defg", "foobar"), box.tuple ("abc", "defg"), box.tuple ("abc")}
end)
user_proc.test100 = box.wrap_v1 (function ()
	return 0, {box.tuple ("abc", "defg", "foobar"), box.tuple ("abc", "defg"), box.tuple ("abc")}
end)

--
-- Проверяем возврат нескольких сгенерированных записей как результата
--
user_proc.test1 = box.wrap (function ()
	return 0, {box.tuple ("abc", "defg", "foobar"), box.tuple ("abc", "defg"), box.tuple ("abc")}
end)
user_proc.test101 = box.wrap_v1 (function ()
	return 0, {box.tuple ("abc", "defg", "foobar"), box.tuple ("abc", "defg"), box.tuple ("abc")}
end)

--
-- Преобразуем числовое значение адреса, который может меняться от запуска
-- к запуску в фиксированное значение
--
local function tos (_t)
	return tostring (_t):gsub ("0x%w+", "0xPTR")
end

--
-- Проверяем, что метод index возвращает всё время один и тот же индекс
--
user_proc.test2 = box.wrap (function (_u)
	local osp = _u:object_space (0)

	local pk0 = osp:index (0)
	local pk1 = osp:index (0)

	local a = tos (pk0)
	local b = tos (pk1)
	return 0, box.tuple (a, b, string.tou8 (tostring (pk0) == tostring (pk1)))
end)
user_proc.test102 = box.wrap_v1 (function (_u)
	local osp = _u:object_space (0)

	local pk0 = osp:index (0)
	local pk1 = osp:index (0)

	local a = tos (pk0)
	local b = tos (pk1)
	return 0, box.tuple (a, b, string.tou8 (tostring (pk0) == tostring (pk1)))
end)

--
-- Проверяем поиск по ключу и доступ к отдельным полям записи
--
user_proc.test3 = box.wrap (function (_u)
	local pk  = _u:object_space (0):index (0)

	local t = pk:find ("11")
	return 0, box.tuple (tos (t), t:strfield (0), t[0])
end)
user_proc.test103 = box.wrap_v1 (function (_u)
	local pk  = _u:object_space (0):index (0)

	local t = pk:find ("11")
	return 0, box.tuple (tos (t), t:strfield (1), t[1])
end)

--
-- Проверяем работу индексов
--
local function test4_104 (_u)
	local osp = _u:object_space (0)

	local k = {}
	for i = 0, 1000 do
		table.insert (k, tostring (i))
	end

	local pk = osp:index (0)
	local ix = osp:index (1)

	local n = 0

	for _, v in ipairs (k) do
		local t = pk:find (v)
		if t ~= nil then
			n = n + 1
		end
	end

	for _, v in ipairs (k) do
		local t = ix:find (v, tonumber (v), v)
		if t ~= nil then
			n = n + 1
		end
	end

	for _, v in ipairs (k) do
		local t = ix:find (v, tonumber (v))
		if t ~= nil then
			n = n + 1
		end
	end

	return 0, box.tuple (tostring (n))
end

user_proc.test4   = box.wrap    (test4_104)
user_proc.test104 = box.wrap_v1 (test4_104)

--
-- Проверяем работу индексов
--
local function test5_105 (_u)
	local osp = _u:object_space (1)

	local rs = {}
	table.insert (rs, osp:index (0):find (0))
	table.insert (rs, osp:index (1):find (0))
	table.insert (rs, osp:index (2):find (0))
	table.insert (rs, osp:index (3):find (0))
	return 0, rs
end

user_proc.test5   = box.wrap    (test5_105)
user_proc.test105 = box.wrap_v1 (test5_105)

--
-- Проверяем операцию обновления данных
--
local function test6_106 (_u)
	return 0, _u:replace (0, u32_t (0), u32_t (0), u32_t (0))
end

user_proc.test6   = box.wrap    (test6_106)
user_proc.test106 = box.wrap_v1 (test6_106)

--
-- Проверяем последовательность операций
--
local function test7_107 (_u)
	local bs = _u.__base
	local rs = {}

	table.insert (rs, _u:select (0, 0, "99"))
	table.insert (rs, _u:update (0, "99", {2 + bs, "set", "9999"}))
	table.insert (rs, _u:delete (0, "99"))
	table.insert (rs, box.tuple (tostring (_u:select (0, 0, "99"))))
	table.insert (rs, box.add (0, {"99", string.tou32 (99), "99"}))

	return 0, rs
end

user_proc.test7   = box.wrap    (test7_107)
user_proc.test107 = box.wrap_v1 (test7_107)

--
-- Проверяем последовательность операций для таблицы с составным ключем
--
local function test8_108 (_u)
	local bs = _u.__base
	local rs = {}

	table.insert (rs, _u:select (2, 0, {0, 0}))
	table.insert (rs, _u:update (2, {u32_t (0), u32_t (0)}, {2 + bs, "set", "9999"}))
	table.insert (rs, _u:delete (2, {u32_t (0), u32_t (0)}))
	table.insert (rs, box.tuple (tostring (_u:select (2, 0, {0, 0}))))
	table.insert (rs, box.add (2, {u32_t (0), i32_t (0), "----"}))

	return 0, rs
end

user_proc.test8   = box.wrap    (test8_108)
user_proc.test108 = box.wrap_v1 (test8_108)

--
-- Проверяем последовательность операций но через object_space
--
local function test9_109 (_u)
	local osp = _u:object_space (2)

	local bs = osp.__base
	local rs = {}

	table.insert (rs, osp:replace (u32_t (0), u32_t (0), "", "", ""))
	table.insert (rs, osp:index (0):find (0, 0))
	table.insert (rs, osp:update ({u32_t (0), u32_t (0)}, {2 + bs, "set16", 0}, {3 + bs, "set32", 0 }, {4 + bs, "set64", 0 }))
	table.insert (rs, osp:update ({u32_t (0), u32_t (0)}, {2 + bs, "add16", 0}, {3 + bs, "or32" , 14}, {4 + bs, "xor64", 99}))
	table.insert (rs, osp:index (0):find (0, 0))

	return 0, rs
end

user_proc.test9   = box.wrap    (test9_109)
user_proc.test109 = box.wrap_v1 (test9_109)

--
-- Проверяем изменение записи в таблице через вызов LUA-процедуры
--
user_proc.test10 = box.wrap_v1 (function (_u)
	return 0, _u:replace (0, u32_t (0), "dead", "beef")
end)

--
-- Проверяем, что в случае ошибки изменения не сохраняются
--
user_proc.test11 = box.wrap (function (_u)
	_u:replace (0, u32_t (0), "dead", "beef")
	error ("oops")
end)

--
-- Функция для проверки блокировки косвенного вызова функции meta_truncate,
-- предназначенной для вызова только через интерфейс администратора, через
-- протокол iproto с использованием LUA-обёртки
--
user_proc.test12 = box.wrap_v1 (function (_u, _n)
	local r = meta_truncate (_u:id (), tonumber (_n))
	if r ~= "ok" then
		error (r)
	end

	return 0
end)

--
-- Проверяем, что попытки передать управление при открытой транзакции
-- после доступа к данным выбрасывают исключения
--
-- То, что данные функции работают нормально вне транзакций проверяется
-- при проверке работы модуля expire.lua, в котором используется модуль
-- fiber_loop, который и использует fiber.sleep
--
user_proc.test13 = box.wrap (function (_u)
	_u:select (0, 0, "99")
	fbr.yield ()
	return 0
end)

--
-- Проверяем, что попытки передать управление при открытой транзакции
-- после доступа к данным выбрасывают исключения
--
user_proc.test14 = box.wrap_v1 (function (_u)
	_u:select (0, 0, "99")
	fbr.sleep (1)
	return 0
end)

--
-- Проверяем, что попытки передать управление при открытой транзакции
-- при запросе EXEC_LUA_RO выбрасывают исключения, а при запросе
-- EXEC_LUA всё проходит нормально если доступ к данным был сделан
-- после возврата управления
--
user_proc.test14_1 = box.wrap_v1 (function (_u)
	fbr.sleep (1)
	return 0, _u:select (0, 0, "99")
end)

--
-- Возвращаем позицию для заданного ключа в заданном индексе
--
user_proc.position = box.wrap (function (_u, _ix, _key)
	local pos = _u:object_space (0):index (tonumber (_ix)):position (tonumber (_key))
	return 0, box.tuple ({tostring (pos)})
end)

--
-- Запустить цикл удаления записей для заданной таблицы по заданному
-- индексу
--
user_proc.start_expire_v0 = box.wrap (function (_u, _n, _ix)
	_ix = tonumber (_ix) or 0
	exp.start ({
		end_sleep  = 0.05,
		space      = tonumber (_n),
		index      = _ix,
		batch_size = 4,
		filter     = function (_t, _ctx)
			return _t[1] ~= "0"
		end,
	})

	return 0, {}
end)

--
-- Запустить цикл удаления записей для заданной таблицы по заданному
-- индексу
--
user_proc.start_expire_v1 = box.wrap_v1 (function (_u, _n, _ix)
	_ix = tonumber (_ix) or 0
	exp.start ({
		uversion   = _u:version (),
		end_sleep  = 0.05,
		space      = tonumber (_n),
		index      = _ix,
		batch_size = 4,
		filter     = function (_t, _ctx)
			return _t[2] ~= "0"
		end,
	})

	return 0, {}
end)

--
-- Использовалось для тестирования частичных реплик, сейчас не используется,
-- но пока оставлено
--
user_proc.multi_insert_for_partial_shard = box.wrap_v1 (function (_u, _from, _to, _second)
	local osp = _u:object_space (0)
	for i = tonumber (_from), tonumber (_to) do
		osp:replace ({tostring (i), _second})
	end

	return 0, {}
end)
