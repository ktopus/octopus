#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'

I01_ADMIN_PORT = 23015
I02_ADMIN_PORT = 23025
I03_ADMIN_PORT = 23035

##
# Окружение для определения нескольких процедур lua
#
class RunEnvX < RunEnv
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "box_init.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером и определять
	# кастомную функцию выборки, которая всегда выбирает запись с предопределённым
	# значением ключа, функцию обновления, которая обновляет запись с тем же
	# значением ключа, удаляя поле с заданным номером и функцию, которая всегда
	# выбрасывает исключение с заданным сообщением
	#
	file "box_init.lua" do
		File.open("box_init.lua", "w") do |io|
			io.write <<~EOD
				local box = require 'box'

				user_proc.select = box.wrap(function (shard, n)
					local object_space = shard:object_space(n)
					local pk = object_space:index(0)

					return 0, {pk:find('0')}
				end)

				user_proc.update = box.wrap(function (shard, n, i)
					i = tonumber(i)
					local object_space = shard:object_space(n)
					local pk = object_space:index(0)

					object_space:update('0', { i, 'delete' } )
					return 0, {pk:find('0')}
				end)

				user_proc.error = box.wrap(function (shard, n)
					error('fooo')
				end)

				print('box_init.lua loadded')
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
# Открываем соединение к мастеру
#
cmaster = master.connect
cmaster.connect_name = "master"

#
# Открываем соединение к копии
#
cslave = slave.connect
cslave.connect_name = "slave"

#
# На мастере создаём шард и вставляем начальную запись с ключём '0', модификацию
# которой с помощью lua-функций будем проверять
#
master.env_eval do
	#
	# Проверяем наличие соединения с сервером
	#
	cmaster.ping

	#
	# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
	# будут созданы все таблицы, определённые в конфигурационном файле
	#
	cmaster.create_shard 0

	#
	# Вставяем тестовую запись
	#
	cmaster.insert ['0', 'a', 'b', 'c', 'd']
end

#
# Для копии
#
slave.env_eval do
	#
	# Ждём синхронизацию данных копии и мастера
	#
	wait_for_sync 0, 23015, 0, 23025, 0

	#
	# Проверяем наличие записи на мастере и копии с помощью обычного select
	#
	cmaster.select '0'
	cslave.select '0'

	#
	# Проверяем выборку записи на мастере и копии с помощью lua-функции
	#
	cmaster.lua 'user_proc.select', '0'
	cslave.lua 'user_proc.select', '0'

	#
	# Удаляем поле 'b' из записи на мастере
	#
	cmaster.lua 'user_proc.update', '0', '2'

	#
	# Ждём синхронизации данных копии и мастера
	#
	wait_for_sync 0, I01_ADMIN_PORT, 0, I02_ADMIN_PORT, 0

	#
	# Проверяем выборку записи на мастере и копии с помощью lua-функции,
	# в них должно отсутствовать поле 'b'
	#
	cmaster.lua 'user_proc.select', '0'
	cslave.lua 'user_proc.select', '0'

	#
	# Проверяем, что модификация записи на копии невозможна
	#
	log_if_raise { cslave.lua 'user_proc.update', '0', '3' }

	#
	# Проверяем, что функция возвращающая ошибку одинаково срабатывает на
	# мастере и копии
	#
	log_if_raise { cmaster.lua 'user_proc.error', '0' }
	log_if_raise { cslave.lua 'user_proc.error', '0' }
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
