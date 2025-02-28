local box = require 'box'
local fiber = require 'fiber'
local assert = assert
local say_error = say_error
local say_warn = say_warn
local pairs, ipairs, type = pairs, ipairs, type
local ev_now = os.ev_now
local tostring = tostring
local loops_stat = stat.new('loops')

-- exmaple
--
-- local box = require 'box'
-- local loop = require 'box.loop'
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

module(...)

--
-- Поиск следующего шарда для запуска процедуры обработки записей. Шард
-- выбирается, если данный инстанс является для него лидером и либо
-- список шардов не задан или шард находится в данном списке
--
local function next_primary_ushardn(_n, _conf)
	local n = _n

	repeat
		n = box.next_primary_ushard_n(n)
	until (n == -1) or (_conf.shards == nil) or (_conf.shards[n] == true)

	return n
end

local function loop(state, conf)
    local end_sleep = _M.testing and 0.03 or 1
    local first = next_primary_ushardn(-1, conf)
    if first == -1 then
        return nil, end_sleep
    end
    if state == nil then
        state = {states={}, sleeps={}}
    end
    local ushardn = first
    local now = ev_now()
    local min_sleep_till = now + end_sleep
    local states, sleeps = {}, {}
    local txn_name = "loop:"..conf.name
    local stat_name = conf.name .. "_box_cnt"
    repeat
        local sleep_till = state.sleeps[ushardn] or 0
        local ustate = state.states[ushardn]
        if sleep_till <= now then
            loops_stat:add1(stat_name)
            local ok, state_or_err, sleep = box.with_named_txn(ushardn, txn_name, conf.exec, ustate, conf.user)
            fiber.gc()
            if not ok then
                say_warn('box.loop "%s"@%d: %s', conf.name, ushardn, state_or_err)
                loops_stat:add1(conf.name .. "_box_error")
                state_or_err = nil
                sleep = end_sleep
            elseif state_or_err == nil and (sleep or 0) < end_sleep then
                sleep = end_sleep
            end
            now = ev_now()
            sleep_till = now + (sleep or end_sleep)
            ustate = state_or_err
        end
        states[ushardn] = ustate
        sleeps[ushardn] = sleep_till
        if sleep_till < min_sleep_till then
            min_sleep_till = sleep_till
        end
        ushardn = next_primary_ushardn(ushardn, conf)
    until ushardn == -1 or sleeps[ushardn]

    if ushardn == -1 then
        return nil, end_sleep
    end
    state.states = states
    state.sleeps = sleeps

    return state, (min_sleep_till <= now and 0.001 or (min_sleep_till - now))
end

function start(conf)
	--
	-- Преобразуем конфигурацию пользователя в удобную для работы
	--
	local newconf = {exec = conf.exec, name = conf.name, user={}}
	local name = conf.name
	assert(type(name) == "string")
	newconf.user.exec = nil

	--
	-- Конфигурацию пользователя переносим в таблицу user
	--
	for k,v in pairs(conf) do
		newconf.user[k] = v
	end

	--
	-- Переводим список шардов из простого массива в ассоциативный массив,
	-- где каждому элементу из исходного списка сопоставлен true. Такой
	-- двухуровневый способ задания конфигурации принят так как задавать
	-- список шардов удобнее списком, а вот проверять ассоциативно
	--
	if conf.shards ~= nil then
		newconf.shards = {}
		for _, v in ipairs(conf.shards) do
			newconf.shards[v] = true
		end
	end

	fiber.loop(name, loop, newconf)
end
