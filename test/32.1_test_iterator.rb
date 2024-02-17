#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем собственный набор таблиц для тестирования
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "NUM"
			object_space[0].index[0].key_field[1].fieldno = 1
			object_space[0].index[0].key_field[1].type = "NUM"

			object_space[0].index[1].type = "TREE"
			object_space[0].index[1].unique = 1
			object_space[0].index[1].key_field[0].fieldno = 0
			object_space[0].index[1].key_field[0].type = "NUM"
			object_space[0].index[1].key_field[1].fieldno = 1
			object_space[0].index[1].key_field[1].type = "NUM"
			object_space[0].index[1].key_field[1].sort_order = "DESC"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу итераторов в lua-функциях !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем записи в таблицу (0) в несортированном порядке
		#
		insert [1, 1]
		insert [1, 2]
		insert [0, 0]
		insert [2, 2]

		#
		# Проверяем прямую и обратную выборку по индексу 0 начиная с
		# ключа 1
		#
		lua 'user_proc.iterator2', '0', '1'
		lua 'user_proc.iterator2r', '0', '1'

		#
		# Проверяем прямую и обратную выборку по индексу 1 начиная с
		# ключа 1
		#
		lua 'user_proc.iterator2', '1', '1'
		lua 'user_proc.iterator2r', '1', '1'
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
