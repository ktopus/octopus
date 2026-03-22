--
-- Модуль перезагрузки LUA файла при его изменении
--

--
-- Глобальный пакет определений модуля
--
-- Пакет определений глобальный, но его использование явным образом не
-- предполагается, поэтому такое имя. Использовать нужно только глобальную
-- функцию reloadfile либо её же, но через результат require для данного
-- модуля
--
__M_reloadfile = __M_reloadfile or {}

--
-- Дополнительные пакеты
--
local dbg = require ("debug")
local fbr = require ("fiber")

--
-- Глобальный список LUA файлов
--
__M_reloadfile.files = __M_reloadfile.files or {}
--
-- Глобальный список LUA модулей
--
__M_reloadfile.modules = __M_reloadfile.modules or {}

--
-- Вывод в лог информационного сообщения с префиксом
--
local function iprint (_name, _msg)
	say_info ("reloadfile('%s'): %s", _name, _msg)
end

--
-- Вывод в лог предупреждения с префиксом
--
local function wprint (_name, _msg)
	say_warn ("reloadfile('%s'): %s", _name, _msg)
end

--
-- Преобразование имени файла с заменой . на / и добавлением суффикса
-- .lua с добавлением имени в блок данных, связанный с данным файлом
--
local function filename (_name)
	local stat = __M_reloadfile.files[_name]
	local name = stat.name:gsub ("%.lua$", ""):gsub ("([%w_-])%.([%w_-])", "%1/%2") .. ".lua"

	--
	-- Проверяем наличие данного файла на диске вызовом функции os.ctime
	--
	local r, v = pcall (os.ctime, name)
	if r then
		stat.filename = name
		return true
	end

	--
	-- Если такого файла нет
	--
	local err = ""
	--
	-- Если имя файла не содержит '/'
	--
	if not name:match ("/") then
		--
		-- Ищем модуль в заданных каталогах
		--
		r, err = package.searchpath (stat.module, package.path)
		--
		-- Если нашли, то привязываем соответствующее имя
		--
		if r then
			stat.filename = r
			return true
		end
	end

	--
	-- Ни файл ни модуль не найдены (ничего не возвращаем, это правильно!)
	--
	wprint (_name, v .. ";" .. err:gsub ("\n\t", ","))
end

--
-- Зарегистрировать файл/модуль для проверки и перезагрузки при обновлении
--
local function register (_name)
	--
	-- Если заданный файл ещё не зарегистрирован
	--
	if __M_reloadfile.files[_name] == nil then
		--
		-- Выделяем имя модуля отрезав от имени файла .lua
		--
		local module = _name:gsub ("^.*/", ""):gsub ("%.lua$", "")

		--
		-- Если такой модуль уже зарегистрирован
		--
		if __M_reloadfile.modules[module] then
			wprint (_name, "could not register cause module '" .. module .. "' already registered")
			return false
		end

		--
		-- Если такой модуль уже загружен
		--
		if package.loaded[module] then
			wprint (_name, "could not register cause module '" .. module .. "' already loaded")
			return false
		end

		--
		-- Дескриптор нового файла
		--
		local stat = {
			name    = _name,
			module  = module,
			ctm     = 0,
			err_ctm = 0,
			err_tm  = 0
		}

		--
		-- Заполняем параметры
		--
		__M_reloadfile.files[_name]    = stat
		__M_reloadfile.modules[module] = stat

		--
		-- Проверяем и заполняем имя файла
		--
		filename (_name)
	end

	return __M_reloadfile.files[_name]
end

--
-- Выполнить загрузку заданного файла с проверкой регистрации
--
local function do_reload (_name)
	assert (_name)

	local stat = __M_reloadfile.modules[_name]
	local file = assert (io.open (stat.filename))

	--
	-- Функция загрузки файла блоками с поиском версии в тексте модуля
	--
	-- Версия должна располагаться в первых 256 байтах файла иначе она будет
	-- проигнорирована
	--
	local version = nil
	local function do_load ()
		local chunk = file:read ((version == nil) and 256 or 4096)

		if (version == nil) and chunk then
			local v = chunk:match ("VERSION%s*=%s*(%S*)")
			version = v or false
		end

		return chunk
	end

	--
	-- Загружаем и компилируем файл
	--
	local code, err = load (do_load, stat.filename)
	--
	-- Явно закрываем файл для максимально быстрого освобождения ресурсов
	--
	file:close ()

	--
	-- Запускаем код на выполнение с упаковкой стека в таблицу (код может
	-- вернуть любое количество переменных)
	--
	assert (code, err)
	local res = { code (_name) }

	--
	-- Сообщаем об успешной загрузке
	--
	if version then
		iprint (stat.name, string.format ("{ver=%s, file='%s', require='%s'} success", version, stat.filename, _name))
	else
		iprint (stat.name, string.format ("{ver=unknown, file='%s', require='%s'} success", stat.filename, _name))
	end

	--
	-- Возвращаем в качестве результата то, что вернул код с развёртыванием
	-- таблицы обратно на стек
	--
	return unpack (res)
end

--
-- Функция для регистрации в таблице стандартных загрузчиков модулей.
-- Позволяет загружать ранее зарегистрированные модули с использованием
-- стандартной функции require
--
local function package_loader (_name)
	--
	-- Проверяем регистрацию заданного модуля
	--
	local stat = __M_reloadfile.modules[_name]
	if not stat then
		return nil
	end

	--
	-- Проверяем наличие соответствующего файла
	--
	if not stat.filename then
		if not filename (stat.name) then
			return "'" .. _name .. "' could not be found by reloadfile"
		end
	end

	--
	-- Возвращаем функцию, которая непосредственно выполняет загрузку
	--
	return do_reload
end

--
-- Регистрируем загрузчик в глобальной таблице в качестве предпочтительного
-- загрузчика
--
-- FIXME: при обновлении надо как-то убирать загрузчик от предыдущей версии
--        скрипта
--
table.insert (package.loaders, 1, package_loader)

--
-- Перезагрузка с проверкой времени изменения файла
--
local function check_and_reload (_name)
	--
	-- Проверяем регистрацию и имя файла
	--
	local stat = __M_reloadfile.files[_name]
	if not stat or (not stat.filename and not filename (_name)) then
		return
	end

	--
	-- Проверяем наличие файла
	--
	local ok, v = pcall (os.ctime, stat.filename)
	--
	-- Если файл найден
	--
	if ok then
		--
		-- Если со времени предыдущего изменения файла прошло больше одной
		-- секунды и с момента последней ошибочной загрузки прошло больше 5
		-- секунд (защита от перезагрузок часто сохраняемых файлов)
		--
		if (v > (stat.ctm + 1)) and ((v > (stat.err_ctm + 1)) or (os.time () > (stat.err_tm + 5))) then
			--
			-- Выбрасываем результат загрузки из глобального кэша
			--
			package.loaded[stat.module] = nil

			--
			-- Загружаем файл с использованием require (он автоматически
			-- вызовет наш загрузчик)
			--
			local ok, err = xpcall (require, dbg.traceback, stat.module)
			if ok then
				iprint (_name, "succeed")
				stat.ctm = v
			else
				wprint (_name, err)
				stat.err_ctm = v
				stat.err_tm  = os.time ()
			end
		end

		return
	end

	--
	-- Если файла нет, то через секунду повторим попытку с пересозданием
	-- имени файла (его могли переместить в рамках путей поиска)
	--
	stat.filename = nil
	wprint (_name, v)
end

--
-- Запускаем цикл проверки и перезагрузки файлов
--
-- Использование fbr.loop позволяет не возиться с перезапуском цикла и
-- автоматически ведёт подсчёт статистики. Конфигурации у нас нет, так
-- что просто ничего не задаём
--
fbr.loop ("reloadfile", function ()
		for name, _ in pairs (__M_reloadfile.files) do
			check_and_reload (name)
		end

		--
		-- Возвращаем state, sleep. Поскольку состояние нас не интересует,
		-- то просто возвращаем хоть что-то чтобы задать значение для sleep
		--
		return true, 1
	end)

--
-- Первоначальная загрузка файла
--
local function reload (_stat)
	--
	-- Проверям наличие заданного файла
	--
	local r, v = pcall (os.ctime, _stat.filename)
	--
	-- Если файл найден
	--
	if r then
		--
		-- Выполняем его загрузку с использованием require
		--
		local r, err = xpcall (require, dbg.traceback, _stat.module)
		if r then
			_stat.ctm = v
		else
			wprint (_stat.name, err)
			_stat.err_ctm = v
			_stat.err_tm  = os.time ()
		end
	--
	-- Если файл не найден
	--
	else
		_stat.filename = nil
		wprint (_stat.name, v)
	end
end

--
-- Глобальная функция для загрузки заданного файла/модуля и его регистрации
-- для повторной проверки и перезагрузки при изменении
--
-- Параметр _run можно использовать для отмены отслеживания и перезагруки
-- файла:
--     reloadfile ('name', false)
--
-- Например это можно использовать для остановки и отмены повторной загрузки
-- какого-либо файла сервиса. Правда это должен быть файл, который полностью
-- вычищает все глобальные данные соответствующего модуля и в конце вызывает
-- данную функцию (то есть получается некий деинсталлятор LUA приложения)
--
function reloadfile (_name, _run)
	assertarg (_name, 'string', 1)

	if _run == nil then
		_run = true
	end

	if _run == true then
		local stat = register (_name)
		if stat and stat.filename then
			reload (stat)
		end
	else
		local stat = __M_reloadfile.files[_name]
		if stat then
			package.loaded[stat.module] = nil
			__M_reloadfile.files[_name] = nil
		end
	end
end

--
-- В качестве результата require возвращаем функцию загрузки файла/модуля
-- с регистрацией для перезагрузки при изменениях
--
return reloadfile
