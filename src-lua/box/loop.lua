local fiber = require ('fiber')
local box   = require ('box')

local assert    = assert
local say_error = say_error
local say_warn  = say_warn
local print     = print
local ev_now    = os.ev_now
local tonumber  = tonumber
local tostring  = tostring
local pairs, ipairs, type = pairs, ipairs, type

local loops_stat = stat.new('loops')

--
-- Пример использования
--
-- local box = require 'box'
-- local loop = require 'box.loop'
--
-- local sleep = 0.1
-- local function action(ushard, state, conf)
--     if state == nil then
--         state = initial_state_for_ushard() -- we just entered into ushard
--     end
--     local space = ushard:object_space(conf.space)
--     if we_do_some_useful_things_and_succeed(state, space, conf) then
--         modify(state, conf)
--         if done_with_this_ushard(state, conf) then
--             return nil, sleep
--         else
--             return state, sleep
--         end
--     else -- go to next ushard
--         return nil, sleep
--     end
-- end
--
-- loop.start{name="some_loop", exec=action, space=1, other_op=2}}
--

module(...)

--
-- Следующий шард для обработки записей. Шард выбирается, если данный инстанс
-- является для него лидером и либо список шардов не задан или шард находится
-- в данном списке
--
local function next_primary_ushardn(_n, _conf)
	local n = _n

	repeat
		n = box.next_primary_ushard_n(n)
	until (n == -1) or (_conf.shards == nil) or (_conf.shards[n] == true)

	return n
end

--
-- Функция выполнения одной итерации по списку шардов с учетом состояния
-- и времени между итерациями по каждому шарду
--
local function loop (state, conf)
	--
	-- Максимальное время между итерациями. Устанавливаем в 0.05 секунды
	-- при тестировании или в 1 секунду при нормальной работе
	--
	local end_sleep = tonumber (conf.end_sleep) or 1.0
	if end_sleep < 0.001 then
		end_sleep = 0.001
	end
	if end_sleep > 60 then
		end_sleep = 60
	end

	--
	-- Первый шард для обхода
	--
	local ushardn = next_primary_ushardn (-1, conf)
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
	if state == nil then
		state = {states = {}, sleeps = {}}
	end

	--
	-- Текущее время
	--
	local now = ev_now()

	--
	-- Минимальное время между итерациями изначально равно
	-- максимальному времени
	--
	local min_sleep_till = now + end_sleep

	--
	-- Списки состояний и времени между итерациями по каждому шарду
	-- после завершения итерации
	--
	local states, sleeps = {}, {}

	--
	-- Имя для регистрации статистики по транзакциям для данной
	-- итерации
	--
	local txn_name = "loop:"..conf.name
	--
	-- Имя счетчика запусков функции обработки записей за одну
	-- итерацию
	--
	local stat_name = conf.name .. "_box_cnt"

	--
	-- Начинаем обход шардов
	--
	repeat
		--
		-- Время между итерациями для данного шарда (0, если время не
		-- задано)
		--
		local sleep_till = state.sleeps[ushardn] or 0
		--
		-- Предыдущее состояние для продолжения итерирования
		--
		local ustate = state.states[ushardn]
		--
		-- Если время между итерациями для данного шарда истекло, то
		-- запускаем заданную функцию обработки записей
		--
		if sleep_till <= now then
			--
			-- Увеличиваем счётчик запусков функции
			--
			loops_stat:add1(stat_name)

			--
			-- Запускаем функцию в рамках транзакции. Транзакция вернёт
			-- признак ошибки, состояние для следующей итерации или сообщение
			-- об ошибке и время до следующей итерации по данному шарду
			--
			local ok, state_or_err, sleep = box.with_named_txn(ushardn, txn_name, conf.exec, ustate, conf.user)

			--
			-- Подчищаем память нити
			--
			fiber.gc()

			--
			-- Если транзакция завершилась с ошибкой
			--
			if not ok then
				--
				-- Сообщаем об ошибке в лог инстанса
				--
				say_warn('box.loop "%s"@%d: %s', conf.name, ushardn, state_or_err)

				--
				-- Увеличиваем счетчик ошибочных вызовов функции
				--
				loops_stat:add1(conf.name .. "_box_error")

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
			elseif state_or_err == nil and (sleep or 0) < end_sleep then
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
			now = ev_now()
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
		ushardn = next_primary_ushardn(ushardn, conf)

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
	state.states = states
	state.sleeps = sleeps

	--
	-- Возвращаем во внешний цикл состояние итерирования по шардам
	-- и минимальное время ожидания между итерациями
	--
	return state, ((min_sleep_till <= (now + 0.001)) and 0.001 or (min_sleep_till - now))
end

function start (conf)
	assert (type (conf.name) == "string")

	--
	-- Преобразуем конфигурацию из удобной для задания пользователем
	-- удобную для работы программы
	--
	local newconf = {exec = conf.exec, name = conf.name, user={}}

	--
	-- Конфигурацию пользователя переносим в таблицу user
	--
	for k,v in pairs(conf) do
		newconf.user[k] = v
	end

	--
	-- Сбрасываем ссылку на функцию итерирования
	--
	newconf.user.exec = nil

	--
	-- Переводим список шардов из простого массива в ассоциативный
	-- массив, где каждому элементу из исходного списка сопоставлен
	-- true. Такой двухуровневый способ задания конфигурации принят
	-- так как задавать список шардов удобнее списком, а вот проверять
	-- ассоциативно
	--
	if conf.shards ~= nil then
		newconf.shards = {}
		for _, v in ipairs(conf.shards) do
			newconf.shards[v] = true
		end
	end

	--
	-- Запускаем цикл итерирования по шардам
	--
	fiber.loop (newconf.name, loop, newconf)
end
