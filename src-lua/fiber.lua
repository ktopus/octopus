--
-- LUA-интерфейс к подсистеме управления нитями
--

--
-- Подключаем дополнительные модули
--
local ffi  = require ("ffi")
local os   = require ("os")
local fbr  = require ("fiber.lib")
local stat = require ("stat")

--
-- Импортируем локально глобальные функции
--
local setmetatable  = setmetatable
local type          = type
local table_insert  = table_insert
local table_remove  = table.remove
local xpcall        = xpcall
local unpack        = unpack
local traceback     = debug.traceback
local cut_traceback = cut_traceback
local say_error     = say_error
local print         = print

--
-- Определяем модуль в новом и старом стиле
--
local fiber = {}
module (...)

--
-- Подключаем часть функций через ffi
--
ffi.cdef [[
	unsigned oc_coro_switch_cnt ();
	u32 luaO_fiber ();
	int luaO_fiber_is_cancelled (u32 _fid);
	void luaO_fiber_wake (u32 _fid, void* _msg);
	void luaO_fiber_wake_cancel (u32 _fid);
	void fiber_gc ();
]]

--
-- Глобальная функция вызова заданной функции с перехватом ошибки
--
-- Данная функция вызывается, как правило, уже в отдельной нити работы
-- с клиентом и гарантирует, что при возникновении исключения подробное
-- сообщение об ошибке вместе со стеком будет выведено в лог
--
-- В самой функции потока не устанавливается функция трассировки,
-- поэтому если нужны подробности, то можно использовать данную
-- функцию
--
function fiber.try (_callback, ...)
	local ok, result = xpcall (_callback, traceback, ...)
	if not ok then
		say_error (result)
	end
end

--
-- Запуск заданной функции без параметров в отдельной нити
--
-- Возвращает идентификатор созданной нити. Если созданная нить завершится
-- сразу после создания до возврата управления, то будет возвращён 0.
--
fiber.create = fbr.create

--
-- Безусловно вернуть управление и ожидать прихода сообщения/сигнала/события
--
-- Данная функция возвращает неспецифицированный указатель, который можно
-- либо проигнорировать либо знать заранее, что это может быть и выполнить
-- соответствующее преобразование типа.
--
fiber.yield = fbr.yield

--
-- Передать управление на один цикл обработки событий
--
-- Возвращает 0, если управление вернулось после цикла, -1, если был установлен
-- флаг прерывания данной нити и -2, если возникло неизвестное событие
--
fiber.idle = fbr.idle

--
-- Подождать заданное время
--
-- В качестве параметра функция принимает время задержки выполнения потока
-- в секундах
--
-- Возвращает 0, если истекло заданное время, -1, если был установлен флаг
-- прерывания данной нити и -2, если возникло неизвестное событие
--
-- FIXME: приход сигнала об установке переменной для нити возвращает список
--        флагов (число больше нуля или равное ему), однако пока получить само
--        значение переданной переменной нельзя
--
fiber.sleep = fbr.sleep

--
-- Идентификатор текущей нити
--
-- Здесь несовместимость, раньше это было поле, а сейчас функция
--
fiber.current = ffi.C.luaO_fiber

--
-- Текущее значение счётчика переключения контекста
--
-- Здесь несовместимость, раньше это было поле, а сейчас функция
--
fiber.switch_cnt = ffi.C.oc_coro_switch_cnt

--
-- Запросить прерывание заданной нити
--
-- В качестве параметра функция принимает идентификатор прерываемого потока.
-- Если прерывается текущий поток, то устанавливается флаг прерывания и
-- функция немедленно возвращает управление. Если прерывается другой поток,
-- то функция устанавливает для него флаг прерывания и передаёт ему управление.
-- Как только поток завершится управление вернётся обратно в вызывающий поток
--
fiber.cancel = fbr.cancel

--
-- Проверить установку флага прерывания для заданной нити
--
-- Возвращает 0 если нить работает, 1 если остановлена или -1, если
-- нить с заданным id не существует
--
fiber.is_cancelled = ffi.C.luaO_fiber_is_cancelled

--
-- Отправить сигнал заданной нити
--
-- При передаче дополнительного параметра вызывающая функция отвечает
-- за его существование.
--
fiber.wake = ffi.C.luaO_fiber_wake

--
-- Отменить доставку сигнала для заданной нити
--
fiber.wake_cancel = ffi.C.luaO_fiber_wake_cancel

--
-- Запустить сборщик мусора нити
--
fiber.gc = ffi.C.fiber_gc

--
-- Для совместимости даём возможность получить текущий идентификатор
-- потока и счётчик переключений контекста через поля модуля
--
setmetatable (fiber, {
	__index = function (_module, _key)
		if _key == 'fid' then
			return _module.current ()
		elseif _key == 'switch_cnt' then
			return _module.switch_cnt ()
		end

		return nil
	end
})

--
-- Глобальный список блокировок
--
_locks = _locks or {}

--
-- Глобальный список блокировок доступен и через модуль
--
fiber._locks = _locks

--
-- Захватить заданный ключ с ожиданием его разблокировки
--
function fiber._lock (_key)
	if fiber._locks[_key] == nil then
		fiber._locks[_key] = {}
	else
		table_insert (fiber._locks[_key], fiber.current ())
		fiber.yield ()
	end
end

--
-- Разблокировать заданный ключ и пнуть на выполнение первый поток
-- в очереди ожидания
--
function fiber._unlock (_key)
	local q = fiber._locks[_key]
	if #q == 0 then
		fiber._locks[_key] = nil
	else
		fiber.wake (table_remove (q, 1))
	end
end

--
-- Вызвать заданную функцию в исключительном режиме по заданному ключу
-- с трассировкой ошибок
--
function fiber.locked (_key, _callback, ...)
	fiber._lock (_key)
	local results = {xpcall (_callback, traceback, ...)}
	fiber._unlock(_key)
	if not results[1] then
		error (cut_traceback (results[2]))
	end
	table_remove(results, 1)
	return unpack (results)
end

--
-- Периодический запуск заданной функции
--
--     local fiber = require ("fiber")
--
--     local function loop_body (_state, _conf)
--         if _state == nil then
--             _state = initial_state (_conf)
--         end
--         local new_state, time_to_sleep = do_some_action (_state, _conf)
--         return new_state, time_to_sleep
--     end
--
--     local loop_conf = {some = 1, args = 2}
--
--     fiber.loop ("my_loop", loop_body, loop_conf)
--
--     -- is loop running?
--     fiber.loops.my_loop.running
--     -- is loop paused?
--     fiber.loops.my_loop:paused ()
--     -- pause loop (state remains)
--     fiber.loops.my_loop:pause ()
--     -- unpause loop
--     fiber.loops.my_loop:unpause ()
--     -- stop loop
--     fiber.loops.my_loop:stop ()
--     -- run loop again (is it were stopped) (clears state)
--     fiber.loops.my_loop:run ()
--     -- error that stucks loop
--     fiber.loops.my_loop.error
--     -- change function and config
--     fiber.loop ("my_loop", other_body, other_conf)
--

--
-- Глобальный список циклов
--
loops = loops or {}
fiber.loops = loops

--
-- Статистика по запуску циклов
--
-- Одно и тоже имя всегда возвращает тот же самый объект статистики,
-- поэтому можно не заморачиваться
--
local loops_stat = stat.new ("loops")

--
-- Ожидание следующей итерации заданное время. В _while можно передать
-- функцию проверки дополнительных условий завершения ожидания
--
local function loop_sleep (_self, _sleep, _while)
	--
	-- Перед ожиданием чистим память нити
	--
	fiber.gc ()

	--
	-- В любом случае гарантируем, что цикл не заблокирует весь octopus
	--
	if _sleep < 0.001 then
		fiber.sleep (0.001)
		return
	end

	--
	-- Время, до которого будем ждать
	--
	local till = os.ev_now () + _sleep
	--
	-- Ждём с шагом в одну секунду чтобы не блокировать весь octopus частыми
	-- проверками но в то же время периодически проверять условия завершения
	-- цикла
	--
	while till > (os.ev_now () + 1) do
		--
		-- Цикл можно принудительно снять с ожидания либо с помощью
		-- fiber.wake (..., nil) либо с помощью fiber.cancel
		--
		if (fiber.sleep (1) < 0) and (fiber.is_cancelled (fiber.current ()) == 0) then
			return
		end

		--
		-- Проверяем завершение всего цикла
		--
		if not _self.running then
			return
		end

		--
		-- Проверяем дополнительное условие завершения ожидания
		--
		if _while and not _while () then
			return
		end
	end

	--
	-- Если осталось ещё немного подождать
	--
	if till > os.ev_now () then
		fiber.sleep (till - os.ev_now ())
	end
end

--
-- Сообщение об ошибке в цикле
--
local function loop_say_error (_self, _prefix)
	--
	-- Статистика ошибок
	--
	loops_stat:add1 (_self.name .. "_error")

	--
	-- Выводим сообщение об ошибке в лог
	--
	say_error ("%s in loop '%s' : %s", _prefix, _self.name, _self.error)

	--
	-- При ошибке ожидаем 60 секунд на снятие ошибки
	--
	loop_sleep (_self, 60, function () return _self.error end)
end

--
-- Выполнение цикла вызовов заданной функции
--
local function loop_run (_self)
	--
	-- Идентификатор нити, в которой выполнется цикл
	--
	_self.fiber_id = fiber.current ()

	--
	-- Имя счётчика циклов
	--
	local name_cnt = _self.name .. "_cnt"

	--
	-- Пока цикл не остановлен
	--
	while _self.running and (fiber.is_cancelled (_self.fiber_id) == 0) do
		--
		-- Если цикл приостановлен
		--
		if _self._paused then
			say_warn("Loop '%s' paused", self.name)
			loop_sleep (_self, 5, function () return self._paused end)
		--
		-- При ошибке
		--
		elseif _self.error then
			loop_say_error (_self, "Not resolved error")
		--
		-- Пока всё нормально
		--
		else
			--
			-- Количество выполненных вызовов заданной функции
			--
			loops_stat:add1 (name_cnt)

			--
			-- Вызываем заданную функцию с перехватом ошибок
			--
			local ok, state_or_err, sleep = xpcall (_self.func, traceback, _self.state, _self.conf)
			--
			-- Если в функции возникла ошибка
			--
			if not ok then
				_self.error = cut_traceback (state_or_err)
				loop_say_error (_self, "Error")
			--
			-- Иначе всё нормально
			--
			else
				--
				-- Если вызываемая функция не вернула время ожидания, то
				-- считаем его равным секунде
				--
				if sleep == nil then
					sleep = 1
				end

				--
				-- Если функция в качестве времени ожидания вернула не число,
				-- то это ошибка
				--
				if type (sleep) ~= "number" then
					_self.error = "sleep is not a number"
					loop_say_error (_self, "Error")
				--
				-- Всё нормально, сохраняем состояние и ждём заданное время
				--
				else
					_self.state = state_or_err
					loop_sleep (_self, sleep)
				end
			end
		end
	end

	_self.running  = nil
	_self.fiber_id = nil
end

--
-- Методы класса цикла
--
local Loop = {}

--
-- Запустить выполнение цикла в отдельном потоке
--
function Loop:run ()
	if self.running == nil then
		self.running = true
		self.state   = nil

		fiber.create (function ()
			loop_run (self)
		end)
	end
end

--
-- Остановить выполнение цикла
--
function Loop:stop ()
	if self.running ~= nil and self.running ~= false then
		self.running = false
		fiber.cancel (self.fiber_id)
	end
end

--
-- Приостановить или продолжить выполнение цикла
--
function Loop:pause (_pause)
	if _pause == nil then
		self._paused = true
	else
		self._paused = _pause or nil
	end
end

--
--  Проверить состояние приостановки цикла
--
function Loop:paused ()
	return self._paused
end

--
-- Класс объектов цикла
--
local loop_mt = { __index = Loop }

--
-- Создать/перезапустить/остановить цикл
--
function fiber.loop (_name, _func, _conf)
	local loop = fiber.loops[_name]

	if loop == nil then
		if _func == nil then
			return nil
		end

		loop = setmetatable ({name = _name, func = _func, conf = _conf}, loop_mt)
		fiber.loops[_name] = loop
		loop:run ()
	else
		if _func ~= nil then
			loop.func = _func
			loop.conf = _conf
			if loop.error then
				loop.error = nil
			end

			fiber.wake (loop.fiber_id)
		end
	end

	return loop
end

--
-- Возвращаем функции модуля
--
return fiber
