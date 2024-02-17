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
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "NUM"

			object_space[1].enabled = 1
			object_space[1].index[0].type = "HASH"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 0
			object_space[1].index[0].key_field[0].type = "NUM"

			object_space[2].enabled = 1
			object_space[2].index[0].type = "HASH"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 0
			object_space[2].index[0].key_field[0].type = "NUM"

			object_space[2].index[1].type = "TREE"
			object_space[2].index[1].unique = 0
			object_space[2].index[1].key_field[0].fieldno = 1
			object_space[2].index[1].key_field[0].type = "STR"
			object_space[2].index[1].key_field[0].sort_order = "DESC"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы подсистемы, написанной на lua (box.expire) !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Для каждой таблицы
		#
		[0, 1, 2].each do |o|
			#
			# Вставляем 1000 записей, второе поле которых попеременно принимает
			# значения '0' и '1'
			#
			1.upto(100) do |i|
				insert [i, (i%2).to_s], :object_space => o
			end
		end

		#
		# Для каждой таблицы
		#
		[0, 1, 2].each do |o|
			#
			# Для таблицы 0 запускаем процедуру удаления записей со значением
			# второго поля > '0' (определена в mod/box/src-lua/box/example_proc.lua)
			# по индексу по умолчанию (0)
			#
			if o == 0
				lua "user_proc.start_expire", o.to_s
			#
			# Для остальных таблиц - по индексу из массива (0 или 1)
			#
			else
				lua "user_proc.start_expire", o.to_s, (['', '0', '1'][o])
			end
		end

		#
		# Ждём, пока функции удаления записей полностью отработают на всех
		# таблицах
		#
		sleep 0.5

		#
		# Для каждой таблицы
		#
		[0, 1, 2].each do |o|
			#
			# Проверяем, что записи со значением второго поля '1' удалены из
			# таблиц
			#
			1.upto(100) do |i|
				select i, :object_space => o
			end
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
