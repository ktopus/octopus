#!/usr/bin/ruby
# coding: utf-8

require 'run_env'
require 'octopus-log'

P01_ADMIN_PORT = 23015
P02_ADMIN_PORT = 23025
P03_ADMIN_PORT = 23035
P04_ADMIN_PORT = 23045
P05_ADMIN_PORT = 23055

##
# Базовый класс для определения обзей конфигурации
#
class RunEnvMemcached < RunEnv
	def config(hostname)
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
			{ name = "p05" addr = "127.0.0.1:23053" feeder_port = 23056 }]
		EOD
	end
end
