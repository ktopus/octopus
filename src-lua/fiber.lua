--
-- LUA-интерфейс к подсистеме управления fibers
--

--
-- Глобальный пакет определений модуля
--
-- Прямой доступ к глобальному пакету определений не предусмотрен
--
__M_fiber = __M_fiber or {}

--
-- Пакет определений модуля, возвращаемый функцией require
--
-- Весь функционал модуля доступен только через этот пакет
--
local __M = {}

--
-- Подключаем дополнительные модули
--
local ffi  = require ("ffi")
local os   = require ("os")
local dbg  = require ("debug")
local stat = require ("stat")
local fbl  = require ("fiber.lib")

--
-- Подключаем часть функций через ffi
--
ffi.cdef[[
	u32 luaO_fiber ();
	int luaO_fiber_is_cancelled (u32 _fid);
	void luaO_fiber_wake (u32 _fid, void* _msg);
	void luaO_fiber_wake_cancel (u32 _fid);
	void luaO_fiber_gc ();
]]

--
-- Запуск заданной функции без параметров в отдельном fiber
--
-- Возвращает идентификатор созданного fiber. Если созданный fiber завершится
-- сразу после создания до пердачи управления по yield, то будет возвращён
-- 0
--
-- Первым параметром должна быть задана функция. Второй может отсутсвовать,
-- либо быть равным nil и тогда fiber будет присвоено стандартное имя lua.
-- Или это должна быть строка, которая станет именем fiber с префиксом lua/.
-- Имя будет сохранено отдельно вне контекста LUA и автоматически удалится
-- после завершения fiber
--
__M.create = fbl.create

--
-- Безусловно отдать управление и ожидать прихода сообщения/сигнала/события
--
-- Данная функция возвращает неспецифицированный указатель, который можно
-- либо проигнорировать либо знать заранее, что это должно быть и выполнить
-- соответствующее преобразование типа
--
__M.yield = fbl.yield

--
-- Отдать управление на один цикл обработки событий
--
-- Возвращает 0, если управление вернулось после цикла, -1, если был установлен
-- флаг прерывания данной нити и -2, если возникло неизвестное событие
--
__M.idle = fbl.idle

--
-- Подождать заданное время
--
-- В качестве параметра функция принимает время задержки выполнения fiber
-- в секундах
--
-- Возвращает 0, если истекло заданное время, -1, если был установлен флаг
-- прерывания данной нити и -2, если возникло неизвестное событие
--
-- FIXME: приход сигнала об установке переменной для нити возвращает список
--        флагов (число больше нуля или равное ему), однако пока получить само
--        значение переданной переменной нельзя, просто не было такой нужды
--
__M.sleep = fbl.sleep

--
-- Идентификатор текущей нити
--
-- Здесь несовместимость, раньше это было поле, а сейчас функция
--
__M.current = ffi.C.luaO_fiber

--
-- Запросить прерывание заданного fiber
--
-- В качестве параметра функция принимает идентификатор прерываемого fiber.
-- Если прерывается текущий fiber, то устанавливается флаг прерывания и
-- функция немедленно возвращает управление. Если прерывается другой fiber,
-- то функция устанавливает для него флаг прерывания и передаёт ему управление
-- с NULL в качестве передаваемого параметра. Как только fiber завершится
-- управление вернётся обратно сюда
--
__M.cancel = fbl.cancel

--
-- Проверить установку флага прерывания для заданного fiber
--
-- Возвращает 0 если fiber работает, 1 если остановлена или -1, если
-- fiber с заданным id не существует
--
__M.is_cancelled = ffi.C.luaO_fiber_is_cancelled

--
-- Отправить сигнал заданному fiber
--
-- При передаче дополнительного параметра вызывающая функция отвечает
-- за его существование.
--
__M.wake = ffi.C.luaO_fiber_wake

--
-- Отменить доставку сигнала для заданного fiber
--
__M.wake_cancel = ffi.C.luaO_fiber_wake_cancel

--
-- Запустить сборщик мусора нити
--
-- Сборщик мусора очищает пул памяти нити и удаляет все autorelease данные
--
__M.gc = ffi.C.luaO_fiber_gc

--
-- Функция модуля для вызова заданной функции с перехватом ошибки
--
-- Данная функция вызывается, как правило, уже в отдельной нити работы
-- с клиентом и гарантирует, что при возникновении исключения подробное
-- сообщение об ошибке вместе со стеком будет выведено в лог
--
-- В самой функции fiber не устанавливается функция трассировки,
-- поэтому если нужны подробности, то можно использовать данную
-- функцию
--
function __M.try (_func, ...)
	local ok, result = xpcall (_func, dbg.traceback, ...)
	if not ok then
		say_error (result)
	end
end

--
-- Список блокировок хранится в глобальном пакете, чтобы он не удалялся
-- при потенциальной перезагрузке данного модуля. Это очень ВАЖНО так как
-- в этом списке находятся текущие fibers, которые ожидают переключения и
-- если список будет очищен, то они так и повиснут навсегда, так как их
-- больше никто не растормозит
--
__M_fiber.locks = __M_fiber.locks or {}

--
-- Захватить заданный ключ с ожиданием его разблокировки (при необходимости)
--
-- ВНИМАНИЕ!!! Первый fiber захватывает блокировку самим фактом установки
--             пустого списка. Поэтому для первого fiber не будет никакой
--             попытки передачи управления и поэтому данную функцию в этом
--             случае можно вызывать и в рамках транзакций. Однако попытка
--             вызвать данную функцию в рамках транзакции при захваченной
--             блокировке будет приводить к ошибке с откатом блокировки
--
local function lock (_key)
	if __M_fiber.locks[_key] == nil then
		__M_fiber.locks[_key] = {}
	else
		table.insert (__M_fiber.locks[_key], __M.current ())
		local ok, ex = pcall (__M.yield ())
		if not ok then
			table.remove (__M_fiber.locks[_key])
			error (ex)
		end
	end
end

--
-- Разблокировать заданный ключ или пнуть на выполнение первый
-- fiber в очереди ожидания
--
local function unlock (_key)
	local q = __M_fiber.locks[_key]
	if q == nil then
		error ("unlock without lock")
	end

	if #q == 0 then
		__M_fiber.locks[_key] = nil
	else
		__M.wake (table.remove (q, 1))
	end
end

--
-- Вызвать заданную функцию в исключительном режиме по заданному ключу
-- с трассировкой ошибок
--
function __M.locked (_key, _func, ...)
	lock (_key)
	local rs = {xpcall (_func, dbg.traceback, ...)}
	unlock(_key)

	if not rs[1] then
		error (cut_traceback (rs[2]))
	end

	table.remove (rs, 1)
	return unpack (rs)
end

--
-- Статистика по запуску циклов
--
-- Одно и тоже имя всегда возвращает один и тот же объект статистики,
-- поэтому можно не заморачиваться при перезагрузках модуля
--
local loops_stat = stat.new ("lua.loops")

--
-- Ожидание следующей итерации заданное время. В _while можно передать
-- функцию проверки дополнительных условий завершения ожидания
--
local function loop_sleep (_self, _sleep, _while)
	--
	-- Перед ожиданием чистим память нити
	--
	__M.gc ()

	--
	-- В любом случае гарантируем, что цикл не заблокирует весь octopus
	--
	if _sleep < 0.01 then
		_sleep = 0.01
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
		-- wake (..., nil) либо с помощью cancel
		--
		if __M.sleep (1) < 0 then
			return
		end

		--
		-- Проверяем признак немедленного завершения нити
		--
		if __M.is_cancelled (__M.current ()) ~= 0 then
			return
		end

		--
		-- Проверяем завершение всего цикла. Это альтернативный способ,
		-- оставленный для того чтобы можно было завершить цикл мягко,
		-- не прерывая текущие операции
		--
		if not _self.running then
			return
		end

		--
		-- Проверяем дополнительное условие завершения ожидания (аналогично
		-- предыдущему)
		--
		if _while and not _while () then
			return
		end
	end

	--
	-- Если осталось ещё немного подождать
	--
	if till > os.ev_now () then
		__M.sleep (till - os.ev_now ())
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
-- Выполнение вызовов заданной функции в цикле
--
local function loop_run (_self)
	assert (_self.fiber_id)

	--
	-- Пока цикл не остановлен тем или иным способом
	--
	while _self.running and (__M.is_cancelled (_self.fiber_id) == 0) do
		--
		-- Если цикл приостановлен
		--
		if _self.paused then
			say_warn ("loop '%s' paused", _self.name)
			loop_sleep (_self, 5, function () return _self.paused end)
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
			-- Вызываем заданную функцию с засечкой времени выполнения и
			-- перехватом ошибок
			--
			local start = os.ev_time ()
			local ok, state_or_err, sleep = xpcall (_self.func, dbg.traceback, _self.state, _self.conf)
			--
			-- Если в функции возникла ошибка
			--
			if not ok then
				loops_stat:add1 (_self.name .. ".errors")

				--
				-- Сообщение об ошибке
				--
				_self.error = cut_traceback (state_or_err)
				loop_say_error (_self, "error")
			--
			-- Иначе всё нормально
			--
			else
				loops_stat:avg (_self.name, 1000.0*(os.ev_time () - start))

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
					loop_say_error (_self, "error")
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
	_self.state    = nil
end

--
-- Глобальная таблица циклов
--
-- Нужна для эмуляции старого поведения цикла, когда его можно было
-- запустить и не запоминать переменную цикла
--
__M_fiber.loops = __M_fiber.loops or {}

--
-- Методы цикла
--
local __loop_op = {
	--
	-- Переустановка тела и конфигурации цикла без его остановки
	--
	set = function (_self, _func, _conf)
		_self.func = _func
		_self.conf = _conf
	end,

	--
	-- Запустить выполнение цикла в отдельной нити
	--
	run = function (_self)
		if _self.running == nil then
			assert (_self.fiber_id == nil)

			_self.running  = true
			_self.fiber_id = __M.create (function () loop_run (_self) end, _self.name)
		end
	end,

	--
	-- Остановить выполнение цикла
	--
	-- Остановку делаем только сбросом переменной (без cancel) чтобы не
	-- прерывать цикл внутри вызванной функции и дать ей нормально завершиться.
	-- Это важно, например, при изменении данных в Box чтобы не мешать
	-- текущей транзакции и не отменять параллельные. Никакой срочности
	-- в завершении цикла нет. Не завершится в эту секунду так завершится
	-- в следующую, без разницы
	--
	stop = function (_self)
		if _self.running ~= nil then
			_self.running = nil
		end
	end,

	--
	-- Приостановить или продолжить выполнение цикла
	--
	pause = function (_self, _pause)
		if (_pause == nil) or (_pause == true) then
			_self.paused = true
		else
			_self.paused = nil
		end
	end
}

--
-- Метатаблица цикла
--
local __loop_mt = {
	__index = __loop_op,

	--
	-- Удаление цикла. Вызываем _self:stop чисто для гарантии так
	-- как пока переменную цикла можно удалить из глобальной таблицы
	-- только вызвав done. Так что здесь он по любому будет остановлен.
	-- Если done не вызывать, то цикл так и будет существовать дальше
	-- пока кто-то не получит его снова и не завершит через done
	--
	__gc = function (_self) _self:stop () end
}

--
-- Создать/переустановить цикл
--
--     local fbr = require ("fiber")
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
--     --
--     -- Создание и запуск цикла
--     --
--     local loop = fbr.loop ("my_loop", loop_body, loop_conf)
--     --
--     -- ... или
--     --
--     fbr.loop ("my_loop", loop_body, loop_conf)
--
--     --
--     -- Имя цикла
--     --
--     loop.name
--
--     --
--     -- Проверить запущен ли цикл
--     --
--     if loop.running then ... end
--
--     --
--     -- Проверить приостановлен ли цикл
--     --
--     if loop:paused then ... end
--
--     --
--     -- Приостановить цикл
--     --
--     loop:pause ()
--     --
--     -- ... или
--     --
--     loop:pause (true)
--
--     --
--     -- Продолжить цикл
--     --
--     loop:pause (false)
--
--     --
--     -- Проверить ощибку цикла
--     --
--     if loop.error then ... end
--
--     --
--     -- Изменить функцию цикла и конфигурацию
--     --
--     loop:set (other_body, other_conf)
--     --
--     -- ... или
--     --
--     fbr.loop ("my_loop", other_body, other_conf)
--
--     --
--     -- Остановить цикл
--     --
--     loop:stop ()
--
--     --
--     -- Запустить цикл снова с начального состояния
--     --
--     loop:run ()
--
--     --
--     -- Снова получить переменную цикла по его имени
--     --
--     local loop = fbr.loop ("my_loop")
--
--     --
--     -- Остановить и удалить цикл
--     --
--     fbr.done ("my_loop")
--
function __M.loop (_name, _func, _conf)
	assert (type (_name) == "string")
	assert ((_func == nil) or (type (_func) == "function"))

	local loop = __M_fiber.loops[_name]
	if loop ~= nil then
		if _func ~= nil then
			loop:set (_func, _conf)
		end
	elseif _func ~= nil then
		loop = setmetatable ({name = _name, func = _func, conf = _conf}, __loop_mt)
		__M_fiber.loops[_name] = loop
		loop:run ()
	end

	return loop
end

--
-- Завершить цикл с удалением из глобальной таблицы
--
function __M.done (_name)
	assert (type (_name) == "string")

	local loop = __M_fiber.loops[_name]
	if loop then
		__M_fiber.loops[_name] = nil
		loop:stop ()
	end
end

--
-- Возвращаем определения модуля как результат require
--
return __M
