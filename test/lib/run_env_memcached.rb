#!/usr/bin/ruby
# coding: utf-8

require 'run_env'
require 'octopus-log'

#
# Порты для административных запросов
#
P01_ADMIN_PORT = 23015
P02_ADMIN_PORT = 23025
P03_ADMIN_PORT = 23035
P04_ADMIN_PORT = 23045
P05_ADMIN_PORT = 23055
P06_ADMIN_PORT = 23065

#
# Должны следовать подряд, чтобы можно было по ним делать цикл
# (P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do ... end
#
P01_MEMCACHED_PORT = 11211
P02_MEMCACHED_PORT = 11212
P03_MEMCACHED_PORT = 11213
P04_MEMCACHED_PORT = 11214
P05_MEMCACHED_PORT = 11215
P06_MEMCACHED_PORT = 11216

##
# Базовый класс для определения конфигурации инстансов
#
class RunEnvMemcached < RunEnv
	def config(hostname, memcport)
		cfg = super(hostname)

		#
		# Описание конфигурации кластера одинаково на всех инстансах
		#
		# Если тест не требует, то не обязательно запускать все
		# инстансы, достаточно запустить один. Однако в любом случае
		# должен быть задан hostname иначе инстанс не запустится,
		# так как без этого не будет работать управление шардами
		#
		cfg << <<~EOD
			hostname = "#{hostname}"
			peer = [
			{ name = "p01" addr = "127.0.0.1:23013" feeder_port = 23016 },
			{ name = "p02" addr = "127.0.0.1:23023" feeder_port = 23026 },
			{ name = "p03" addr = "127.0.0.1:23033" feeder_port = 23036 },
			{ name = "p04" addr = "127.0.0.1:23043" feeder_port = 23046 },
			{ name = "p05" addr = "127.0.0.1:23053" feeder_port = 23056 },
			{ name = "p06" addr = "127.0.0.1:23063" feeder_port = 23066 }]
		EOD

		#
		# Описание конфигурации мемкэша
		#
		cfg << <<~EOD
			memcached = [
				{ addr = "0.0.0.0:#{memcport}" algo = 0 leader_only = 1
					shards = [
						{ sid = 0 enabled = 1 master = 1 },
						{ sid = 1 enabled = 1 },
						{ sid = 2 enabled = 1 },
						{ sid = 3 enabled = 1 }
					]
				}
			]
		EOD

		cfg
	end
end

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
