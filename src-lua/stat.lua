stat = stat or {}
stat.collectors = {}
local ffi = require 'ffi'

--
-- Функция, которая вызывается для сохранения данных в блоке статистических
-- переменных если для коллектора для заданной base была определена функция
-- get_current
--
function stat._report(base)
	--
	-- Запись в таблице stat.collector, которая соответствует base
	--
	local st = assert(stat.collectors[base], "no collector registered")
	--
	-- Вызываем для неё метод get_current
	--
	local cur = st.get_current() or {}

	--
	-- Метод get_current должен вернуть список {ключ, значение}
	--
	for k,v in pairs(cur) do
		--
		-- Ключ --- это имя переменной
		--
		k = tostring(k)

		--
		-- Если значением является число, то сохраняем его как значение
		-- типа ACCUM с заданным ключём
		--
		if type(v) == 'number' then
			ffi.C.stat_report_sum(base, k, #k, 1, v)

		--
		-- Иначе если значением является таблица
		--
		elseif type(v) == 'table' then
			--
			-- Если задано поле с именем gauge и оно не равно 0, то сохраняем
			-- поле exact как значение типа GAUGE
			--
			if v.gauge then
				ffi.C.stat_report_gauge(base, k, #k, v.exact)

			--
			-- Иначе если для таблицы определены поля с индексами от 0 до
			-- 4, то сохраняем их как значение типа AGGREGATE, где:
			--     * v[0] - cnt;
			--     * v[1] - sum;
			--     * v[2] - sum2;
			--     * v[3] - min;
			--     * v[4] - max.
			--
			elseif v[0] and v[1] and v[2] and v[3] and v[4] and (v[0] > 0) then
				ffi.C.stat_report_aggregate(base, k, #k, v[0], v[1], v[2], v[3], v[4])

			--
			-- Иначе если заданы поля cnt, sum, sum2, min и max, то сохраняем
			-- их как значение типа AGGREGATE
			--
			elseif v.cnt and v.sum and v.sum2 and v.min and v.max and (v.cnt > 0) then
				ffi.C.stat_report_aggregate(base, k, #k, v.cnt, v.sum, v.sum2, v.min, v.max)
			end
		end
	end
end

stat.klass = {__index={}}
local meths = stat.klass.__index
local _ev_now = os.ev_now

--
-- Проверяем, что заданный объект является функцией или методом
--
local function is_callable(v)
	return v and (type(v) == 'function' or type(getmetatable(v)) == 'table' and
			is_callable(getmetatable(v).__call))
end

--
-- Создать новый объект для регистрации статистики с заданным именем и,
-- возможно, заданным методом получения статистических данных
--
-- Метод get_current надо задавать тогда, когда статистические данные
-- собираются вне подсистемы статистики и должны быть в неё перенесены
-- перед выполнением среза накопленной статистики
--
function stat.klass:new(name, get_current)
	--
	-- Наименование блока статистических переменных
	--
	name = tostring(name)

	--
	-- Если блок с таким именем уже есть, то его и возвращаем
	--
	if stat.collectors[name] then
		return stat.collectors[name]
	end

	--
	-- Проверяем, что если get_current задан, то он является функцией или
	-- методом
	--
	if get_current and not is_callable(get_current) then
		error('stat collector get_current should be callable or empty')
	end

	--
	-- Создаём описатель блока статистических переменных
	--
	local recs = setmetatable({
		name = name,
		get_current = get_current,
	}, self)

	--
	-- И запоминаем его в глобальной таблице под заданным именем
	--
	stat.collectors[name] = recs

	--
	-- Если задан параметр get_current, то создаём блок, с регистрацией
	-- обратного вызова функции, которая перенаправит этот вызов через
	-- функцию _report в функцию/метод get_current и занесёт в блок
	-- переменный возвращённый её результат
	--
	-- Идентификатор блока запоминаем в описателе
	--
	if get_current then
		recs.base = ffi.C.stat_register_callback(name, ffi.C.stat_lua_callback, NULL)
	--
	-- Если get_current не задана, то регистрируем блок только с динамическихи
	-- переменными и запоминаем его идентификатор
	--
	else
		recs.base = ffi.C.stat_register_named(name)
	end

	--
	-- Запоминаем описатель блока в глобальной таблице под его
	-- идентификатором (в дополнении с регистрацией под именем)
	--
	stat.collectors[recs.base] = recs
	return recs
end

--
-- Глобальный метод регистрации блока
--
function stat.new(name, get_current)
	return stat.klass:new(name, get_current)
end

--
-- Альтернативное имя регистрации блока
--
stat.new_with_graphite = stat.new

--
-- Глобальный метод для вызова stat_sum_named с 1 в качестве значения
--
function meths:add1(name)
	name = tostring(name)
	ffi.C.stat_sum_named(self.base, name, #name, 1)
end

--
-- Глобальный метод для вызова stat_sum_named с val в качестве значения
--
function meths:add(name, val)
	name = tostring(name)
	ffi.C.stat_sum_named(self.base, name, #name, val)
end

--
-- Глобальный метод для вызова stat_aggregate_named с val в качестве значения
--
function meths:avg(name, val)
	name = tostring(name)
	ffi.C.stat_aggregate_named(self.base, name, #name, val)
end

do
    local sum_mt = {
        __index = function(t, k) return 0 end
    }
    local statmt = {
        __index = function(t, k)
            local s = setmetatable({run = 0, ok = 0, [0] = 0}, sum_mt)
            t[k] = s
            return s
        end
    }
    function stat.request_collector(desc)
        local name, gen_name = desc.name, desc.gen_name
        if not name or (gen_name and not is_callable(gen_name)) then
            error("request_collector needs {name='stat', gen_name = function(k) return graphitename(k) end")
        end
        local collect = setmetatable({}, statmt)
        stat.klass:new(name, function()
            local cur = {}
            for f, st in pairs(collect) do
                for k, v in pairs(st) do
                    local n = gen_name and gen_name(f) or f
                    if v > 0 then
                        if k == 'run' then
                            cur[n] = v
                        elseif k == 'ok' then
                            cur[n..':ok'] = v
                        else
                            cur[string.format('%s:%04x', n, k)] = v
                        end
                    end
                end
            end
            collect = setmetatable({}, statmt)
            return cur
        end)
        return {
            add_run = function(name)
                local cur = collect[name]
                cur.run = cur.run + 1
            end,
            add_ok = function(name)
                local cur = collect[name]
                cur.ok = cur.ok + 1
            end,
            add_rcode = function(name, rcode)
                local cur = collect[name]
                cur[rcode] = cur[rcode] + 1
            end
        }
    end
end
