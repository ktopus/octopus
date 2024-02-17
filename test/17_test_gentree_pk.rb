#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Проверка древовидного многосоставного индекса
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type   = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type    = "STR"
			object_space[0].index[0].key_field[1].fieldno = 1
			object_space[0].index[0].key_field[1].type    = "STR"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу древовидного многосоставного индекса !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
Env.env_eval do
	#
	# Подключаемся к серверу
	#
	connect_eval do
		#
		# Проверяем наличие соединения с сервером
		#
		ping

		#
		# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
		# будут созданы все таблицы, определённые в конфигурационном файле
		#
		create_shard 0

		#
		# Вставляем две записи в таблицу (0)
		#
		insert ["x16", "y16", 1]
		insert ["x22", "y22", 2]

		#
		# Проверяем, что записи вставлены
		#
		select ["x22"], ["x16"]
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint
end
