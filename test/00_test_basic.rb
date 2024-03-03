#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_memcached'

#
# Должны следовать подряд, чтобы можно было по ним делать цикл 
# (P01_MEMCACHED_PORT..P05_MEMCACHED_PORT).each do ... end
#
P01_MEMCACHED_PORT = 11211
P02_MEMCACHED_PORT = 11212
P03_MEMCACHED_PORT = 11213
P04_MEMCACHED_PORT = 11214
P05_MEMCACHED_PORT = 11215

##
# Определяем первый инстанс для тестирования работы шардов
#
class P01Env < RunEnvMemcached
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p01"

		super
	end

	def config
		#
		# Определяем мемкэш, распределённый на четырёх шардах
		#
		super("p01") + <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{P01_MEMCACHED_PORT}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD
	end
end

##
# Определяем второй инстанс для тестирования работы шардов
#
class P02Env < RunEnvMemcached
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
		#
		# Определяем мемкэш, распределённый на четырёх шардах
		#
		super("p02") + <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{P02_MEMCACHED_PORT}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD
	end
end

##
# Определяем третий инстанс для тестирования работы шардов
#
class P03Env < RunEnvMemcached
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
		#
		# Определяем мемкэш, распределённый на четырёх шардах
		#
		super("p03") + <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{P03_MEMCACHED_PORT}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD
	end
end

##
# Определяем четвёртый инстанс для тестирования работы шардов
#
class P04Env < RunEnvMemcached
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p04"

		#
		# Определяем смещение для портов, чтобы два инстанса не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 30

		super
	end

	def config
		#
		# Определяем мемкэш, распределённый на четырёх шардах
		#
		super("p04") + <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{P04_MEMCACHED_PORT}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD
	end
end

##
# Определяем пятый инстанс для тестирования работы шардов
#
class P05Env < RunEnvMemcached
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p05"

		#
		# Определяем смещение для портов, чтобы два инстанса не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 40

		super
	end

	def config
		#
		# Определяем мемкэш, распределённый на четырёх шардах
		#
		super("p05") + <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{P05_MEMCACHED_PORT}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем создание и запуск пяти инстансов кластера !'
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
# Запускаем четвёртый инстанс и проверяем, что он запущен
#
$p04 = P04Env.new
$p04.start
$p04.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p04"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Запускаем пятый инстанс и проверяем, что он запущен
#
$p05 = P05Env.new
$p05.start
$p05.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p05"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end
