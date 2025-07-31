--
-- Определение глобальных функций для мета-операций с таблицами, доступных
-- через интерфейс администратора
--
-- Реализация запуска служебных функций через LUA-интерфейс позволяет не
-- реализовывать какой-то дополнительный механизм, достаточно возможности
-- выполнять LUA-код из интерфейса администратора
--

--
-- Загружаем необходимые дополнительные модули
--
local blb = require ("box.lib")

--
-- Удалить все записи из заданной таблицы заданного шарда
--
-- @param[in] _sid числовой идентификатор шарда
-- @param[in] _n числовой идентификатор таблицы
--
-- Запускать через интерфейс администатора нужно в виде:
--     * для вывода результата непосредственно в консоли администратора:
--           exec lua return meta_truncate(.., ..)
--     * для вывода результата в лог инстанса:
--           exec lua print (meta_truncate(.., ..))
--     * если просто запустить функцию как meta_truncate (.., ..), то
--       команда будет выполнена, но результат проигнорирован
--
function meta_truncate (_sid, _n)
	--
	-- Идентификатор шарда
	--
	_sid = tonumber (_sid)
	if _sid == nil then
		return "error: shard number is not defined"
	end

	--
	-- Идентификатор таблицы
	--
	_n = tonumber (_n)
	if _n == nil then
		return "error: object space number is not defined"
	end

	--
	-- Используем pcall так как вызывается C-функция и трассировка стека
	-- LUA не имеет смысла
	--
	local ok, r = pcall (blb._truncate, _sid, _n)
	if not ok then
		return "error: " .. r
	elseif r < 0 then
		return "error: in second phase, see octopus log for details"
	end

	return "ok"
end
