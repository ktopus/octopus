#!/usr/bin/ruby
# coding: utf-8

require 'run_env_memcached'

##
# Определяем первый инстанс для тестирования работы Memcached
#
class P01Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p01"
		super
	end

	def config
		super("p01", P01_MEMCACHED_PORT)
	end
end

##
# Определяем второй инстанс для тестирования работы Memcached
#
class P02Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p02"
		@port_offset = 10
		super
	end

	def config
		super("p02", P02_MEMCACHED_PORT)
	end
end

##
# Определяем третий инстанс для тестирования работы Memcached
#
class P03Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p03"
		@port_offset = 20
		super
	end

	def config
		super("p03", P03_MEMCACHED_PORT)
	end
end

##
# Определяем четвёртый инстанс для тестирования работы Memcached
#
class P04Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p04"
		@port_offset = 30
		super
	end

	def config
		super("p04", P04_MEMCACHED_PORT)
	end
end

##
# Определяем пятый инстанс для тестирования работы Memcached
#
class P05Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p05"
		@port_offset = 40
		super
	end

	def config
		super("p05", P05_MEMCACHED_PORT)
	end
end

##
# Определяем шестой инстанс для тестирования работы Memcached
#
class P06Env < RunEnvMemcached
	def initialize
		@test_root_suffix = "_p06"
		@port_offset = 50
		super
	end

	def config
		super("p06", P06_MEMCACHED_PORT)
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Запускаем инстансы кластера !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
$p01 = P01Env.new
$p02 = P02Env.new
$p03 = P03Env.new
$p04 = P04Env.new
$p05 = P05Env.new
$p06 = P06Env.new
#
# Запускаем инстансы и проверяем их активность
#
[$p01, $p02, $p03, $p04, $p05, $p06].each do |env|
	env.env_eval do
		start
		connect_eval do
			@connect_name = env.hostname
			ping
		end
	end
end

#
# Функция остановки инстансов и проверки ошибок в логах
#
def stop_all
	#
	# Переключаем все шарды в режим POR, чтобы не было лишних ошибок
	# в логах при попытках перевыборов при остановке инстансов
	#
	$p01.connect.set_mode 0, :POR
	$p02.connect.set_mode 1, :POR
	$p03.connect.set_mode 2, :POR
	$p04.connect.set_mode 3, :POR

	#
	# Немного подождём, чтобы конфигурация разъехалась по инстансам
	#
	sleep 1

	#
	# Останавливаем инстансы и проверяем логи
	#
	[$p01, $p02, $p03, $p04, $p05, $p06].each do |env|
		env.env_eval do
			stop
			puts "!!!!!!!!!!!!!!!!!!!"
			puts "! #{@hostname} environment !"
			puts "!!!!!!!!!!!!!!!!!!!"
			footprint
		end
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Создаём шарды мемкэша !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Выводим изначальное состояние шардов на инстансах
#
show_info_all(0..3)

#
# Создаём шард 0, лидером которого будет первый инстанс
#
$p01.env_eval do |env|
	connect_eval do
		#
		# Задаём имя соединения, чтобы сделать более читаемым лог
		#
		@connect_name = env.hostname

		#
		# Проверяем наличие соединения с сервером
		#
		ping

		#
		# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
		# текущего (и через один по кругу, чтобы равноменно распределить
		# шарды по инстансам)
		#
		create_shard 0, :RAFT, "Memcached", "p03", "p05"
	end
end

#
# Создаём шард 1, лидером которого будет второй инстанс
#
$p02.env_eval do |env|
	connect_eval do
		@connect_name = env.hostname

		ping
		create_shard 1, :RAFT, "Memcached", "p04", "p06"
	end
end

#
# Создаём шард 2, лидером которого будет третий инстанс
#
$p03.env_eval do |env|
	connect_eval do
		@connect_name = env.hostname

		ping
		create_shard 2, :RAFT, "Memcached", "p05", "p01"
	end
end

#
# Создаём шард 3, лидером которого будет четвёртый инстанс
#
$p04.env_eval do |env|
	connect_eval do
		@connect_name = env.hostname

		ping
		create_shard 3, :RAFT, "Memcached", "p06", "p02"
	end
end

#
# Немного подождём, пока все шарды доедут до фолловеров
#
sleep 4

#
# Переключаем все шарды в режим RAFT
#
# Данное переключение помимо проверки основного режима работы кластера
# ещё и гарантирует быстрое распространение данных на фолловеры
#
$p01.connect.set_mode 0, :RAFT
$p02.connect.set_mode 1, :RAFT
$p03.connect.set_mode 2, :RAFT
$p04.connect.set_mode 3, :RAFT

#
# Снова ждём, пока до всех доедут данные, чтобы обеспечить повторяемость
# вывода информации о шардах
#
sleep 4

#
# Выводим состояние шардов на инстансах
#
show_info_all(0..3)
