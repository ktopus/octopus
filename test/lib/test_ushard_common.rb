#!/usr/bin/ruby
# coding: utf-8

require 'run_env_box'

P01_ADMIN_PORT = 23015
P02_ADMIN_PORT = 23025
P03_ADMIN_PORT = 23035

#
# Определяем параметры для создания индекса
#
DEFIDX = {:type => :FASTTREE, :unique => 1, :field_0 => { :type => :STRING, :index => 0 , :sort_order => :DESC }}

##
# Определяем общий класс для всех инстансов для генерации общих LUA-процедур
#
class RunEnvBoxLUA < RunEnvBox
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "box_init.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером
	#
	# Определяем только функцию записи. В качестве функции чтения
	# используется get_all_tuples
	#
	file "box_init.lua" do
		File.write "box_init.lua", <<~EOD
			local box = require 'box'

			user_proc.add = box.wrap(function (shard, n, key, value)
				local r = shard:object_space(n):add({key, value})
				return 0, {r}
			end)
		EOD
	end
end

##
# Определяем первый инстанс для тестирования работы шардов
#
class P01Env < RunEnvBoxLUA
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p01"

		super
	end

	def config
		cfg = super(false, "p01")

		#
		# Выставляем sigint_send_noleader для быстрых перевыборов в режиме RAFT
		#
		cfg << <<~EOD
			sigint_send_noleader = 1
		EOD
	end
end

##
# Определяем второй инстанс для тестирования работы шардов
#
class P02Env < RunEnvBoxLUA
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p02"

		#
		# Определяем смещение для портов, чтобы инстансы не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 10

		super
	end

	def config
		cfg = super(false, "p02")

		#
		# Выставляем sigint_send_noleader для быстрых перевыборов в режиме RAFT
		#
		cfg << <<~EOD
			sigint_send_noleader = 1
		EOD
	end
end

##
# Определяем третий инстанс для тестирования работы шардов
#
class P03Env < RunEnvBoxLUA
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p03"

		#
		# Определяем смещение для портов, чтобы два инстанса не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 20

		super
	end

	def config
		cfg = super(false, "p03")

		#
		# Выставляем sigint_send_noleader для быстрых перевыборов в режиме RAFT
		#
		cfg << <<~EOD
			sigint_send_noleader = 1
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем создание и запуск трёх инстансов кластера !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Запускаем первый инстанс и проверяем, что он запущен
#
$p01 = P01Env.new
$p01.start
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Запускаем второй инстанс и проверяем, что он запущен
#
$p02 = P02Env.new
$p02.start
$p02.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p02"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Запускаем третий инстанс и проверяем, что он запущен
#
$p03 = P03Env.new
$p03.start
$p03.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Остановка и проверка логов для всех запущенных инстансов
#
def stop_all
	$p03.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! p03 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint false, false, true
	end

	$p02.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! p02 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint false, false, true
	end

	$p01.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! p01 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint false, false, true
	end
end
