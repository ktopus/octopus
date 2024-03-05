#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_memcached'

##
# Проверяем работу мемкэша в распределённой конфигурацией, но с отключённой
# записью в журнал
#
class NWRunEnvMemcached < RunEnvMemcached
	def config(hostname, memcport)
		super(hostname, memcport) + <<~EOD
			wal_writer_inbox_size = 0
		EOD
	end
end

##
# Определяем первый инстанс для тестирования работы Memcached
#
class NWP01Env < NWRunEnvMemcached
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
class NWP02Env < NWRunEnvMemcached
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
class NWP03Env < NWRunEnvMemcached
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
class NWP04Env < NWRunEnvMemcached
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
class NWP05Env < NWRunEnvMemcached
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
class NWP06Env < NWRunEnvMemcached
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
$p01 = NWP01Env.new
$p02 = NWP02Env.new
$p03 = NWP03Env.new
$p04 = NWP04Env.new
$p05 = NWP05Env.new
$p06 = NWP06Env.new
#
# Запускаем инстансы и проверяем их активность
#
[$p01, $p02, $p03, $p04, $p05, $p06].each do |env|
	env.env_eval do |env|
		start
		connect_eval do
			@connect_name = env.hostname
			ping
		end
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что с отключённым журналом нельзя создать шард на !'
puts '! нескольких инстансах                                         !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
[$p01, $p02, $p03, $p04].each do |env|
	env.connect_eval do
		@connect_name = env.hostname

		ping
		log_if_raise { create_shard 0, :RAFT, "Memcached", "p05", "p06" }
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Создаём четыре шарда мемкэша, размещённые на четырёх инстансах !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
show_info_all(0..3)
sid = 0
[$p01, $p02, $p03, $p04].each do |env|
	env.connect_eval do
		@connect_name = env.hostname

		ping
		create_shard sid, :RAFT, "Memcached"
	end

	sid += 1
end
sleep 3
show_info_all(0..3)

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Базовая проверка нормальной работы всех команд !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
test_basic

#
# Останавливаем работу инстансов
#
[$p01, $p02, $p03, $p04, $p05, $p06].each do |env|
	env.env_eval do
		stop
		puts "!!!!!!!!!!!!!!!!!!!"
		puts "! #{env.hostname} environment !"
		puts "!!!!!!!!!!!!!!!!!!!"
		footprint
	end
end
