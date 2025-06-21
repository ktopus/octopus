--
-- LUA реализация цикла чистки устаревших записей
--
-- Простой вариант использования:
--
-- --
-- -- Удалить все записи у которых первое поле < 100
-- --
-- local function ex (_t)
--     return _t:numfield (0) < 100
-- end
--
-- --
-- -- Запускаем обработку нулевой таблицы всех шардов типа Box
-- --
-- exp.start (0, ex)
--
-- Более сложный вариант использования:
--
-- --
-- -- Настраиваем выполняемое действие над записями. Все действия будут
-- -- выполнены вне цикла прохода по индексу поэтому никак не могут изменить
-- -- условия отбора записей
-- --
-- -- Если для контекста задать параметр sleep типа number, то он будет
-- -- использован как задержка до следующей итерации при переходе к новому
-- -- циклу итерирования. Если задать любой другой тип, то задержка будет
-- -- вычисляться исходя из заданной скорости обработки записей. Если этот
-- -- параметр не задавать, то задержка между шагами итерирования будет
-- -- вычисляться исходя из заданной скорости обработки записей, а между
-- -- циклами будет равна _conf.end_sleep (по умолчанию 1 секунда)
-- --
-- local function action_on_tuple (_t, _ctx)
--     _ctx.space:update (_t, {{1, "set", math.floor (os.ev_time ())}, {2, "add", 1}})
-- end
-- --
-- -- Или можно работать не с отдельными записями а со всем отобранным
-- -- блоком
-- --
-- local function action_on_batch (_b, _ctx)
--     local now = math.floor (os.ev_time ())
--     for _, t in ipairs (_b) do
--         _ctx.space:update (t, {{1, "set", now}, {2, "add", 1}})
--     end
-- end
--
-- --
-- -- Отбираем для модификации только записи у которых второе поле
-- -- содержит время которое меньше текущего на один час
-- --
-- local function filter_tuples (_t, _ctx)
--     return _t:u32field (1) < math.floor (os.ev_time () - 3600)
-- end
--
-- --
-- -- Выполняем запуск операций только для таблицы, объем распределённой
-- -- памяти которой больше 100Мб
-- --
-- local function precondition (_ctx)
--     if _ctx.space:slab_bytes () < 100*1024*1024 then
--         _ctx.key = nil -- перезапуск итерирования
--         return false
--     end
-- end
--
-- exp.start ({
--     --
--     -- Версия интерфейса шардов, которая будет использована при открытии
--     -- транзакций
--     --
--     -- Варианты: 0 и 1. Если не задано, то будет использована версия 0
--     --
--     uversion = 0,
--
--     --
--     -- Таблица для обхода
--     --
--     space = 1,
--
--     --
--     -- Индекс для обхода записей, по умолчанию 0 - первичный ключ
--     --
--     index = 1,
--
--     --
--     -- Функция отбора записей при обходе
--     --
--     filter = filter_tuples,
--     --
--     -- Альтернативно можно задать поле, которое должно быть 32-х битным
--     -- временем в секундах и период устаревания, который может быть либо
--     -- nil (тогда переод устаревания будет равен одному часу) либо числом
--     -- секунд либо функцией, которая вернёт число секунд
--     -- field  = 1,
--     -- period = 3600, -- function (_t, _ctx) return ... end
--
--     --
--     -- Действие над записью
--     --
--     action = action_on_tuple,
--     --
--     -- Альтернативно можно задать действие сразу над пакетом записей
--     --
--     -- По умолчанию действием является удаление всех отобранных записей
--     -- action_batch = action_on_batch,
--
--     --
--     -- Направление обхода индекса
--     --
--     -- nil        - "whole" для первичного или хэш-индекса, "head" для вторичного
--     --              древовидного индекса
--     -- "whole"    - обход всей таблицы от начала к концу
--     -- "head"     - для древовидного индекса "forward", всегда начинать с начала
--     --              и останавливаться на паузу когда функция фильтрации вернула
--     --              false
--     -- "tail"     - для древовидного индекса "backward", всегда начинать с начала
--                     и останавливаться на паузу когда функция фильтрации вернула
--                     false
--     -- "backward" - обходить весь древовидный индекс от конца к началу
--     direction = "head",
--
--     --
--     -- Количество записей за одну итерацию, по умолчанию 25
--     --
--     batch_size = 10,
--
--     --
--     -- Количество записей в секунду, по умолчанию 1000, может быть функцией
--     -- принимающей на вход ctx, который содержит общее число отобранных
--     -- записей за текущую итерацию
--     --
--     expires_per_second = 100,
--
--     --
--     -- Что будет использоваться в качестве количества записей для ограничения
--     -- скорости их обработки:
--     --     "filter" - общее число записей в таблице
--     --     "batch"  - число записей, отобранных для обработки
--     --
--     -- В случае если фильтр отбирает все записи эти два способа полностью
--     -- эквивалентны
--     --
--     encount = "filter",
--
--     --
--     -- Имя цикла, по умолчанию string.format ("box_expire_%d", space.n)
--     --
--     name = "expire_space_1",
--
--     --
--     -- precondition будет вызываться в начале каждой итерации, может
--     -- добавлять данные в _ctx, может изменять _ctx.key (при установке
--     -- _ctx.key в nil цикл будет перезапущен)
--     --
--     -- _ctx.key для хэш индекса содержит позицию, а для древовидного при
--     -- итерировании в режиме "whole" и "backward" содержит текущую запись
--     -- а при итерировании в режиме "head" и "tail" содержит true
--     --
--     -- При возврате nil или true ничего не происходит, при возврате false
--     -- итерирование приостанавливается на 1 секунду и перезапускается
--     -- (_ctx.key становится равным nil), при возврате числа итерирование
--     -- приостанавливается на данное число секунд и после продолжается
--     -- дальше
--     --
--     precondition = precondition,
--
--     --
--     -- Список шардов, для которых будет выполняться задача
--     --
--     shards = {2, 4, 6}
-- })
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
local index = require ("index")
local box   = require ("box")
local loop  = require ("box.loop")

--
-- Значения по умолчанию
--
local expires_per_second_def = 1000
local batch_size_def = 25

--
-- По умолчанию выполняем удаление всех отобранных записей
--
local function delete_batch (_b, _ctx)
	local pk = _ctx.space:index (0)
	for _, t in ipairs (_b) do
		_ctx.space:delete_noret (t:key (pk))
	end
end

--
-- Выполнение заданного действия для отобранных записей
--
local function do_batch (_b, _ctx)
	for _, t in ipairs (_b) do
		_ctx.conf.action (t, _ctx)
	end
end

--
-- Выполнение одного шага итерирования
--
-- Итерирование складывается из циклов (полного прохода по всем записям
-- заданной таблицы), состоящих из множества шагов, каждый из которых
-- состоит из заданного количества записей. Реализована возможность
-- раздельно вычислять временнУю задержку как между циклами так и между
-- циклами
--
local function loop_inner (_u, _key, _conf)
	local osp = _u:object_space (_conf.space)
	local idx = osp:index (_conf.index)
	local ctx = { ushard = _u, space = osp, conf = _conf }

	--
	-- Если в качестве ключа пришло булевское значение, то считаем его
	-- эквивалентным nil. Используем возврат булевского значения в случае
	-- если необходимо начать цикл (то есть аналогично _key == nil), но
	-- при этом через заданную задержку, а не задержку по умолчанию
	--
	-- Это обход проблемы luajit, когда он при выполнении unpack для
	-- таблицы с nil значениями останавливается как только обнаруживает
	-- первое nil значение и больше таблицу на стек не распаковывает.
	-- таким образом при передаче результатов данной функции через
	-- box.with_named_txn при возврате nil, sleep второй параметр
	-- через данную функцию не пробрасывается и игнорируется при
	-- расчёте задержки перед следующей итерацией
	--
	if type (_key) == "boolean" then
		_key = nil
	end

	--
	-- Если задана функция проверки предварительных условий
	--
	if _conf.precondition then
		--
		-- Устанавливаем ключ в контексте
		--
		ctx.key = _key

		--
		-- Вызываем функцию проверки предварительных условий
		--
		local sleep = _conf.precondition (ctx)

		--
		-- Ключ, который вернула precondition становится ключём с которого
		-- начнётся очередной шаг итерирования
		--
		_key = ctx.key

		--
		-- Если вернули булевское значение и оно равно false, то перезапускаем
		-- цикл итерирования
		--
		if (type (sleep) == "boolean") then
			if sleep == false then
				return nil, nil
			end
		--
		-- Если вернули число, то выполняем задержку итерирования на заданное
		-- число секунд и потом продолжаем дальше (или начинаем снова)
		--
		elseif type (sleep) == "number" then
			return _key or true, sleep
		end
	end

	local newkey = nil
	local batch  = {}
	local count  = 0

	--
	-- Выполняем набор подходящих записей в пакет
	--
	-- Для хэш индексов
	--
	if index.isHash (idx) then
		--
		-- Для хэш-индексов возможно только итеративное сканирование
		-- в прямом направлении
		--
		if _conf.direction and _conf.direction ~= "whole" then
			error (string.format ("iterate non-whole hash index %d of space %d (direction = %s)",
					_conf.index, _conf.space, _conf.direction))
		end

		--
		-- Выполняем сбор пакета записей
		--
		for t in idx:iter_from_pos (_key or 0) do
			--
			-- Если очередная запись нам подходит, то добавляем её
			-- в пакет
			--
			if _conf.filter (t, ctx) then
				table.insert (batch, t)
			end

			--
			-- Если набран весь пакет
			--
			count = count + 1
			if count == _conf.batch_size then
				newkey = idx:cur_iter ()
				break
			end
		end

	--
	-- Для древовидных индексов
	--
	else
		local direction = _conf.direction
		if not direction then
			direction = (_conf.index == 0) and "whole" or "head"
		end

		--
		-- Начало очередного шага итерирования
		--
		local nxt, state
		if direction == "whole" then
			nxt, state = idx:iter (_key)
		elseif direction == "backward" then
			nxt, state = idx:riter (_key)
		elseif direction == "head" then
			nxt, state = idx:iter ()
		elseif direction == "tail" then
			nxt, state = idx:riter ()
		else
			error (string.format ("unknown direction %s", direction))
		end

		--
		-- Выполняем сбор пакета записей
		--
		for t in nxt, state do
			--
			-- Если очередная запись нам подходит то добавляем её в пакет
			--
			if _conf.filter (t, ctx) then
				table.insert (batch, t)
			--
			-- Если не подходит то в случае если это не итеративное сканирование,
			-- то завершаем цикл набора пакета записей
			--
			elseif (direction == "head") or (direction == "tail") then
				break
			end

			--
			-- Если набран весь пакет
			--
			count = count + 1
			if count == _conf.batch_size then
				--
				-- Если это итеративное сканирование
				--
				if (direction ~= "head") and (direction ~= "tail") then
					--
					-- В следующий раз начнём со следующей записи за той,
					-- на которой остановились в этом цикле
					--
					newkey = nxt (state)
					if newkey ~= nil then
						newkey:make_long_living ()
					end
				end

				break
			end
		end
	end

	--
	-- Если какие-то записи были набраны, то выполняем их обработку
	--
	if #batch > 0 then
		_conf.action_batch (batch, ctx)
	end

	--
	-- Если закончился очередной цикл итерирования
	--
	if newkey == nil then
		--
		-- Если не задана задержка до следующего цикла итерирования или она
		-- равна false, то используем стандартную задержку (_conf.end_sleep)
		--
		if not ctx.sleep then
			return nil, nil
		end

		--
		-- Иначе задержка так или иначе будет вычислена и для того, чтобы
		-- она нормально прошла через box.with_named_txn гарантируем, что
		-- newkey не будет равен nil
		--
		newkey = true
	end

	--
	-- Если явно задана задержка между шагами/циклами итерирования
	--
	-- Возможность задания времени ожидания между циклами необходима для
	-- того, чтобы можно было управлять задержкой между шагами одного
	-- цикла или между циклами
	--
	-- Например это может понадобиться если данные представляют собой
	-- иерархию из нескольких таблиц и мы проходя по одной из них хотим
	-- выполнять обработку в других но так, чтобы пока обработка не
	-- закончилась задержка между шагами и циклами итерирования была
	-- минимальной
	--
	-- Задание значения задержки любого типа кроме number (например boolean)
	-- приведёт к тому, что задержка будет вычисляться исходя из заданной
	-- скорости обработки записей даже если это задержка между циклами
	--
	if type (ctx.sleep) == "number" then
		return newkey, ctx.sleep
	end

	--
	-- Вычисляем скорость обработки записей
	--
	local expires_per_second = _conf.expires_per_second
	if type (expires_per_second) == "function" then
		ctx.batch_size = #batch
		expires_per_second = expires_per_second (ctx)
		if expires_per_second < 1 then
			expires_per_second = 1
		end
	end

	--
	-- На основе заданной скорости обработки записей считаем задержку между
	-- шагами итерирования так чтобы среднее количество обрабатываемых записей
	-- в секунду приблизительно равнялась заданной в конфигурации
	--
	if _conf.encount == "batch" then
		sleep = (#batch + 1)*_conf.batch_size/((_conf.batch_size + 1)*expires_per_second)
	elseif _conf.encount == "filter" then
		sleep = (count + 1)*_conf.batch_size/((_conf.batch_size + 1)*expires_per_second)
	else
		error ("unknown encount type")
	end

	return newkey, sleep
end

--
-- Функтор вычисления периода итерирования
--
local period_filter_mt =
{
	__call = function (_self, _t, _ctx)
		return _t:u32field (_self.field) < (os.ev_now () - _self.period (_t, _ctx))
	end
}

--
-- Запустить цикл
--
function __M.start (_n, _conf, _uversion)
	_conf = _conf or {}

	--
	-- Если _n это таблица, то это и есть конфигурация
	--
	if type (_n) == "table" then
		_conf = _n
	--
	-- Если _conf это функция, то _n это номер таблицы а _conf это фильтр
	--
	elseif type (_conf) == "function" then
		_conf = { space = _n, filter = _conf, uversion = _uversion }
	--
	-- В остальных случаях _n это номер таблицы
	--
	else
		_conf.space = _n
	end

	--
	-- Настраиваем фильтр записей
	--
	if _conf.filter == nil then
		if _conf.field == nil then
			_conf.field = _conf.uversion
		end

		local period = _conf.period
		if period == nil then
			period = function () return 0 end
		elseif type (period) == "number" then
			period = function () return _conf.period end
		end

		_conf.filter = setmetatable ({field  = _conf.field, period = period}, period_filter_mt)
	end

	--
	-- Настраиваем индекс
	--
	if not _conf.index then
		_conf.index = 0
	end

	--
	-- Проверяем, что action и actin_batch не заданы одновременно
	--
	if _conf.action then
		if _conf.action_batch then
			error ("box.expire.start: either action or action_batch should be specified, not both")
		end

		_conf.action_batch = do_batch
	end

	--
	-- Если не задано, то задаём действие по умолчанию
	--
	if not _conf.action_batch then
		_conf.action_batch = delete_batch
	end

	--
	-- Количество записей в секунду
	--
	if not _conf.expires_per_second then
		_conf.expires_per_second = expires_per_second_def
	end

	--
	-- Размер пакета записей для обработки
	--
	if not _conf.batch_size then
		_conf.batch_size = batch_size_def
	end

	--
	-- Настраиваем способ расчёта задержки
	--
	if not _conf.encount then
		_conf.encount = "filter"
	end
	assert ((_conf.encount == "filter") or (_conf.encount == "batch"))

	--
	-- Настраиваем имя цикла
	--
	if not _conf.name then
		_conf.name = "box_expire_" .. _conf.space
	end

	--
	-- Функция итерирования
	--
	_conf.exec = loop_inner

	--
	-- Запускаем цикл
	--
	loop.start (_conf)
end

--
-- Возвращаем определения модуля как результат require
--
return __M
