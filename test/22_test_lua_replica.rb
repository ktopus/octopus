#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

I01_ADMIN_PORT = 23015
I02_ADMIN_PORT = 23025
I03_ADMIN_PORT = 23035

##
# Окружение для определения нескольких процедур lua
#
class RunEnvX < RunEnvBox
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "box_init.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером
	#
	file "box_init.lua" do
		File.open("box_init.lua", "w") do |io|
			io.write <<~EOD
				local box = require 'box'

				--
				-- Выборка записи с предопределённым значением ключа из заданной
				-- таблицы
				--
				user_proc.select = box.wrap (function (shard, n)
					local object_space = shard:object_space (n)
					local pk = object_space:index (0)

					return 0, { pk:find ('0') }
				end)

				--
				-- Модификация записи с предопределённым значением ключа в
				-- заданной таблицы путём удаления заданного поля
				--
				user_proc.update = box.wrap (function (shard, n, i)
					i = tonumber(i)
					local object_space = shard:object_space (n)
					local pk = object_space:index (0)

					object_space:update ('0', { i, 'delete' } )
					return 0, { pk:find ('0') }
				end)

				--
				-- Функция, всегда инициирующая ошибку
				--
				user_proc.error = box.wrap (function (shard, n)
					error ('fooo')
				end)

				print ('box_init.lua loadded')
			EOD
		end
	end
end

##
# Инстанс, к которому могут выполняться запросы на изменение данных и
# с которого они будут забираться другими инстансами в режиме полной
# копии
#
class MasterEnv < RunEnvX
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_master"

		super
	end
end

##
# Инстанс, который будет запущен в режиме полной копии мастера
#
class SlaveEnv < RunEnvX
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_slave"

		#
		# Определяем смещение для портов, чтобы два инстанса не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 10

		super
	end

	##
	# Подключаем копию к мастеру
	#
	def config
		super + <<~EOD
			wal_feeder_addr = "127.0.0.1:23016"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу lua-процедур, определяемых пользователем !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Создаём инстанс мастера и запускаем его
#
master = MasterEnv.new
master.start
#
# Создаём инстанс копии и запускаем его
#
slave = SlaveEnv.new
slave.start

#
# Открываем соединение к мастеру, именуем и проверяем его
#
cmaster = master.connect
cmaster.connect_name = "master"
cmaster.ping

#
# Открываем соединение к копии, именуем и проверяем его
#
cslave = slave.connect
cslave.connect_name = "slave"
cslave.ping

#
# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
# будут созданы все таблицы, определённые в конфигурационном файле
#
cmaster.create_shard 0

#
# Вставяем тестовую запись
#
cmaster.insert ['0', 'a', 'b', 'c', 'd']

#
# Ждём синхронизацию данных копии с мастером
#
wait_for_sync 0, I01_ADMIN_PORT, 0, I02_ADMIN_PORT, 0

#
# Проверяем наличие записи на мастере и копии
#
cmaster.select '0'
cslave.select '0'

#
# Проверяем выборку записи с помощью lua-функции на мастере и копии
#
cmaster.lua 'user_proc.select', '0'
cslave.lua 'user_proc.select', '0'

cmaster.lua_ro 'user_proc.select', '0'
cslave.lua_ro 'user_proc.select', '0'

#
# Удаляем поле 'b' из записи на мастере
#
cmaster.lua 'user_proc.update', '0', '2'

#
# Ждём синхронизации данных копии и мастера
#
wait_for_sync 0, I01_ADMIN_PORT, 0, I02_ADMIN_PORT, 0

#
# Проверяем выборку записи с помощью lua-функции на мастере и копии,
# в них должно отсутствовать поле 'b'
#
cmaster.lua 'user_proc.select', '0'
cslave.lua 'user_proc.select', '0'

cmaster.lua_ro 'user_proc.select', '0'
cslave.lua_ro 'user_proc.select', '0'

#
# Проверяем, что модификация записи на копии невозможна
#
log_if_raise { cslave.lua 'user_proc.update', '0', '3' }
#
# И невозможна модификация на мастере, но в режиме RO
#
log_if_raise { cmaster.lua_ro 'user_proc.update', '0', '3' }

#
# Проверяем, что функция, возвращающая ошибку, одинаково срабатывает на
# мастере и копии
#
log_if_raise { cmaster.lua 'user_proc.error', '0' }
log_if_raise { cslave.lua 'user_proc.error', '0' }

log_if_raise { cmaster.lua_ro 'user_proc.error', '0' }
log_if_raise { cslave.lua_ro 'user_proc.error', '0' }

#
# Запускаем фоновую процедуру, которая должна удалить записи из
# таблицы 0 на реплике. Функция должна обломаться
#
cslave.lua "user_proc.drop_first_tuple", "0", "5"

#
# Ждём появления сообщения об ошибке
#
slave.env_eval do
	wait_for("drop_first_tuple error") do
		File.read("octopus.log").match(/transaction failed with/)
	end
end

#
# Закрываем соединение с копией
#
cslave = nil
#
# Останавливаем копию и анализируем её окружение
#
slave.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!!!'
	puts '! Slave environment !'
	puts '!!!!!!!!!!!!!!!!!!!!!'
	footprint

	#
	# Выводим все сообщения о фоновом удалении записей
	#
	puts 'grep "drop first tuple" in octopus.log'
	puts '==============================='
	puts `grep 'drop first tuple' octopus.log | sed 's/^[^ ]\\+ [^ ]\\+ //;s/\\([^ ]\\+\\) \\([_.0-9a-zA-Z]\\+\\):[0-9]\\+ /\\1 \\2:--- /;s/[0-9]\\+\\//---\\//'`
	puts
end

#
# Закрываем соединение с мастером
#
cslave = nil
#
# Останавливаем мастер и анализируем его окружение
#
# Мастер останавливаем после копии, чтобы копия не плевалась в лог сообщениями
# о недоступности мастера. Ни на что это не влияет, но просто некрасиво
#
master.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!!!!'
	puts '! Master environment !'
	puts '!!!!!!!!!!!!!!!!!!!!!!'
	footprint
end
