#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Переопределяем таблицы для тестирования
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "POSTREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "NUM"

			object_space[0].index[1].type = "POSTREE"
			object_space[0].index[1].unique = 1
			object_space[0].index[1].key_field[0].fieldno = 0
			object_space[0].index[1].key_field[0].type = "NUM"
			object_space[0].index[1].key_field[0].sort_order = "DESC"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу индекса POSTREE !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем 1000 записей в таблицу (0)
		#
		1.upto(1000) do |i|
			insert [i]
		end

		#
		# Выбираем записи с шагом 17 через первичный ключ
		#
		1.step(1000, 17) do |i|
			select i, :index => 0
		end
		#
		# Выбираем записи с шагом 17 через вторичный ключ
		#
		1.step(1000, 17) do |i|
			select i, :index => 1
		end

		#
		# Позиции записей для первичного индекса через каждый 13 записей
		#
		1.step(1000, 13) do |i|
			lua "user_proc.position", '0', i.to_s
		end

		#
		# Позиции записей для вторичного индекса через каждый 13 записей
		#
		1.step(1000, 13) do |i|
			lua "user_proc.position", '1', i.to_s
		end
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
