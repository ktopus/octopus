#!/usr/bin/ruby
# encoding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем собственную таблицу для тестирования
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1

			object_space[0].index[0].type   = "HASH"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type    = "STR"

			object_space[0].index[1].type   = "TREE"
			object_space[0].index[1].unique = 1
			object_space[0].index[1].key_field[0].fieldno = 1
			object_space[0].index[1].key_field[0].type    = "STR"

			object_space[0].index[2].type   = "TREE"
			object_space[0].index[2].unique = 0
			object_space[0].index[2].key_field[0].fieldno = 1
			object_space[0].index[2].key_field[0].type    = "STR"
			object_space[0].index[2].key_field[1].fieldno = 2
			object_space[0].index[2].key_field[1].type    = "UNUM32"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу индекса Compact Tree !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Десять раз
		#
		10.times do |i|
			#
			# Вставляем три записи с разными ключами
			#
			insert [i + 0, "abc#{i} + 0", i + 0]
			insert [i + 1, "abc#{i} + 1", i + 1]
			insert [i + 2, "abc#{i} + 2", i + 2]
			#
			# Проверяем, что записи вставлены
			#
			select i + 0, i + 1, i + 2

			#
			# Проверяем выборку по второму и третьему индексу (по третьему
			# индексу проверяем выборку по части и всему ключу)
			#
			select ["abc#{i} + 0"],        :index => 1, :limit => 1
			select ["abc#{i} + 0"],        :index => 2, :limit => 1
			select ["abc#{i} + 0", i + 0], :index => 2, :limit => 1

			select ["abc#{i} + 1"],        :index => 1, :limit => 1
			select ["abc#{i} + 1"],        :index => 2, :limit => 1
			select ["abc#{i} + 1", i + 1], :index => 2, :limit => 1

			select ["abc#{i} + 2"],        :index => 1, :limit => 1
			select ["abc#{i} + 2"],        :index => 2, :limit => 1
			select ["abc#{i} + 2", i + 2], :index => 2, :limit => 1

			#
			# Проверяем удаление записей с проверкой перед и после каждого
			# удаления
			#
			select i + 0, i + 1, i + 2
			delete i + 0
			select i + 0, i + 1, i + 2
			delete i + 1
			select i + 0, i + 1, i + 2
			delete i + 2
			select i + 0, i + 1, i + 2
		end

		#
		# Проверяем вставку записей с проверкой наличия записи до и после
		# вставки перед сбросом снапшота
		#
		10.times do |i|
			select i
			insert [i, "abc#{i}", i]
			select i
		end
	end

	#
	# Запрашиваем сброс снапшота
	#
	snapshot

	#
	# Ждём сброса снапшота 2*nop_hb_delay
	#
	sleep 10

	#
	# Перезапускаем сервер, чтобы проверить корректность восстановления
	# индексов из снапшота
	#
	restart

	#
	# Снова Подключаемся к серверу
	#
	connect_eval do
		#
		# Проверяем удаление записей, вставленных до сохранения снапшота с
		# проверкой наличия записи до и после удаления
		#
		10.times do |i|
			select i
			delete i
			select i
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
