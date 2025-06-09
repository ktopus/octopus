--
-- Модуль циклического запуска заданной функции в переделах транзакции для
-- шардов, заданных конфигурацией
--
-- Пример использования:
--
-- local box  = require ("box")
-- local loop = require ("box.loop")
--
-- local sleep = 0.1
-- local function action (_ushard, _state, _conf)
--     if _state == nil then
--         _state = initial_state_for_ushard () -- we just entered into ushard
--     end
--     local space = _ushard:object_space (_conf.space)
--     if we_do_some_useful_things_and_succeed (_state, space, _conf) then
--         modify (_state, _conf)
--         if done_with_this_ushard (_state, _conf) then
--             return nil, sleep
--         else
--             return _state, sleep
--         end
--     else -- go to next ushard
--         return nil, sleep
--     end
-- end
--
-- loop.start {name = "some_loop", exec = action, space = 1, other_op = 2}}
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
local fbr  = require ("fiber")
local stat = require ("stat")
local box  = require ("box")

--
-- Статистика циклов
--
local loops_stat = stat.new ("loops")

--
-- Следующий шард для обработки записей. Шард выбирается, если данный инстанс
-- является для него лидером и либо список шардов не задан или шард находится
-- в данном списке
--
local function next_primary_ushardn (_n, _conf)
	local n = _n

	repeat
		n = box.next_primary_ushard_n (n)
	until (n == -1) or (_conf.shards == nil) or (_conf.shards[string.tou16 (n)] == true)

	return n
end

--
-- Функция выполнения одной итерации по списку шардов с учетом состояния
-- и времени между итерациями по каждому шарду
--
local function loop (_state, _conf)
	--
	-- Максимальное время между итерациями. Устанавливаем в 0.05 секунды
	-- при тестировании или в 1 секунду при нормальной работе
	--
	local end_sleep = tonumber (_conf.end_sleep) or 1.0
	if end_sleep < 0.001 then
		end_sleep = 0.001
	end
	if end_sleep > 60 then
		end_sleep = 60
	end

	--
	-- Первый шард для обхода
	--
	local ushardn = next_primary_ushardn (-1, _conf)
	--
	-- Если такого шарда нет, то завершаем итерацию с возвратом пустого
	-- состояния и максимального времени между итерациями
	--
	if ushardn == -1 then
		return nil, end_sleep
	end

	--
	-- Если это первая итерация, то устанавливаем пустые значения для
	-- списков состояний и времени ожидания между итерациями по каждому
	-- шарду
	--
	if _state == nil then
		_state = {states = {}, sleeps = {}}
	end

	--
	-- Текущее время
	--
	local now = os.ev_now ()

	--
	-- Минимальное время между итерациями изначально равно
	-- максимальному времени
	--
	local min_sleep_till = now + end_sleep

	--
	-- Списки состояний и времени между итерациями по каждому шарду
	-- после завершения итерации
	--
	local states = {}
	local sleeps = {}

	--
	-- Имя для регистрации статистики по транзакциям для данной
	-- итерации
	--
	local txn_name = "loop:" .. _conf.name
	--
	-- Имя счетчика запусков функции обработки записей за одну
	-- итерацию
	--
	local stat_name = _conf.name .. "_box_cnt"

	--
	-- Начинаем обход шардов
	--
	repeat
		--
		-- Время между итерациями для данного шарда (0, если время не
		-- задано)
		--
		local sleep_till = _state.sleeps[ushardn] or 0
		--
		-- Предыдущее состояние для продолжения итерирования
		--
		local ustate = _state.states[ushardn]
		--
		-- Если время между итерациями для данного шарда истекло, то
		-- запускаем заданную функцию обработки записей
		--
		if sleep_till <= now then
			--
			-- Увеличиваем счётчик запусков функции
			--
			loops_stat:add1 (stat_name)

			--
			-- Запускаем функцию в рамках транзакции. Транзакция вернёт
			-- признак ошибки, состояние для следующей итерации или сообщение
			-- об ошибке и время до следующей итерации по данному шарду
			--
			local ok, state_or_err, sleep = box.with_named_txn (_conf.uversion, ushardn, txn_name,
																_conf.exec, ustate, _conf.user)

			--
			-- Если транзакция завершилась с ошибкой
			--
			if not ok then
				--
				-- Сообщаем об ошибке в лог инстанса
				--
				say_warn ("box.loop \"%s\"@%d: %s", _conf.name, ushardn, state_or_err)

				--
				-- Увеличиваем счетчик ошибочных вызовов функции
				--
				loops_stat:add1 (_conf.name .. "_box_error")

				--
				-- Сбрасываем сообщение об ошибке и устанавливаем время
				-- до следующей итерации по данному шарду в максимальное
				-- значение
				--
				state_or_err, sleep = nil, end_sleep

			--
			-- Если данная итерация завершила проход по всем записям и
			-- время до следующей итерации меньше максимального значения
			-- то устанавливаем время до следующей итерации в максимальное
			-- значение (иначе оставляем то время, которое вернула функция,
			-- то есть оно не может быть меньше максимального значения)
			--
			elseif (state_or_err == nil) and ((sleep or 0) < end_sleep) then
				sleep = end_sleep
			end

			--
			-- Иначе оставляем время до следующей итерации, которое вернула
			-- функция
			--

			--
			-- Поскольку транзакция могла выполняться какое-то время, то
			-- пересчитываем время до следующей итерации по данному шарду
			-- и запоминаем состояние для начала следующей итерации
			--
			now = os.ev_now ()
			sleep_till = now + (sleep or end_sleep)
			ustate = state_or_err
		end

		--
		-- Запоминаем состояние и время до следующей итерации для данного
		-- шарда в общем списке
		--
		states[ushardn] = ustate
		sleeps[ushardn] = sleep_till

		--
		-- Время до следующей итерации равно минимальному времени, которое
		-- вернула функция по всем шардам
		--
		if sleep_till < min_sleep_till then
			min_sleep_till = sleep_till
		end

		--
		-- Следующий шард для вызова функции
		--
		ushardn = next_primary_ushardn (ushardn, _conf)

	--
	-- Итерации продолжаем пока есть шарды для итерирования или для
	-- очередного шарда не оказалось задано время ожидания (то есть
	-- пока не был завершён один проход по всем доступным шардам)
	--
	until ushardn == -1 or sleeps[ushardn]

	--
	-- Если шардов для итерирования нет, то переходим к ожиданию
	-- в течении максимального времени
	--
	if ushardn == -1 then
		return nil, end_sleep
	end

	--
	-- Запоминаем новые состояния шардов и времени ожидания между
	-- итерациями
	--
	_state.states = states
	_state.sleeps = sleeps

	--
	-- Возвращаем во внешний цикл состояние итерирования по шардам
	-- и минимальное время ожидания между итерациями
	--
	return _state, ((min_sleep_till <= (now + 0.001)) and 0.001 or (min_sleep_till - now))
end

--
-- Запустить цикл с заданной конфигурацией
--
function __M.start (_conf)
	assert (type (_conf.name) == "string")

	--
	-- Преобразуем конфигурацию из удобной для задания пользователем
	-- в удобную для работы программы
	--
	local newconf =
		{
			uversion = _conf.uversion,
			exec     = _conf.exec,
			name     = _conf.name,
			user = {}
		}

	--
	-- Конфигурацию пользователя переносим в таблицу user
	--
	newconf.user = _conf

	--
	-- Сбрасываем ссылку на функцию итерирования
	--
	newconf.user.exec = nil

	--
	-- Переводим список шардов из простого массива в ассоциативный
	-- массив, где каждому элементу из исходного списка сопоставлен
	-- true. Такой двухуровневый способ задания конфигурации принят
	-- так как задавать список шардов удобнее простым перечислением,
	-- а вот проверять по ассоциативному массиву
	--
	-- В качестве ключей используем строки, а не числа, так как при
	-- использовании чисел LUA использует не ассоциативный массив а
	-- индексный массив
	--
	newconf.shards = nil
	if (_conf.shards ~= nil) and (#_conf.shards > 0) then
		newconf.shards = {}
		for _, n in ipairs (_conf.shards) do
			newconf.shards[string.tou16 (n)] = true
		end
	end

	--
	-- Запускаем цикл итерирования по шардам
	--
	fbr.loop (newconf.name, loop, newconf)
end

--
-- Возвращаем определения модуля как результат require
--
return __M
