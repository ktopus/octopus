#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем собственный набор таблиц для тестирования с разным порядком
# сортировки
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "STR"

			object_space[1].enabled = 1
			object_space[1].index[0].type = "TREE"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 0
			object_space[1].index[0].key_field[0].type = "NUM"

			object_space[2].enabled = 1
			object_space[2].index[0].type = "TREE"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 0
			object_space[2].index[0].key_field[0].type = "NUM64"

			object_space[3].enabled = 1
			object_space[3].index[0].type = "TREE"
			object_space[3].index[0].unique = 1
			object_space[3].index[0].key_field[0].fieldno = 0
			object_space[3].index[0].key_field[0].type = "STR"
			object_space[3].index[0].key_field[1].fieldno = 1
			object_space[3].index[0].key_field[1].type = "NUM"

			object_space[4].enabled = 1
			object_space[4].index[0].type = "TREE"
			object_space[4].index[0].unique = 1
			object_space[4].index[0].key_field[0].fieldno = 0
			object_space[4].index[0].key_field[0].type = "STR"
			object_space[4].index[0].key_field[0].sort_order = "DESC"

			object_space[5].enabled = 1
			object_space[5].index[0].type = "TREE"
			object_space[5].index[0].unique = 1
			object_space[5].index[0].key_field[0].fieldno = 0
			object_space[5].index[0].key_field[0].type = "NUM"
			object_space[5].index[0].key_field[0].sort_order = "DESC"

			object_space[6].enabled = 1
			object_space[6].index[0].type = "TREE"
			object_space[6].index[0].unique = 1
			object_space[6].index[0].key_field[0].fieldno = 0
			object_space[6].index[0].key_field[0].type = "NUM64"
			object_space[6].index[0].key_field[0].sort_order = "DESC"

			object_space[7].enabled = 1
			object_space[7].index[0].type = "TREE"
			object_space[7].index[0].unique = 1
			object_space[7].index[0].key_field[0].fieldno = 0
			object_space[7].index[0].key_field[0].type = "STR"
			object_space[7].index[0].key_field[0].sort_order = "DESC"
			object_space[7].index[0].key_field[1].fieldno = 1
			object_space[7].index[0].key_field[1].type = "NUM"
			object_space[7].index[0].key_field[1].sort_order = "DESC"

			object_space[8].enabled = 1
			object_space[8].index[0].type = "TREE"
			object_space[8].index[0].unique = 1
			object_space[8].index[0].key_field[0].fieldno = 0
			object_space[8].index[0].key_field[0].type = "STR"
			object_space[8].index[0].key_field[0].sort_order = "DESC"
			object_space[8].index[0].key_field[1].fieldno = 1
			object_space[8].index[0].key_field[1].type = "NUM"

			object_space[9] = {
				enabled = 1
				index[0] = {
					type = "HASH"
					unique = 1
					key_field[0] = {
						fieldno = 0
						type = "STR"
					}
				}
				index[1] = {
					type = "TREE"
					unique = 0
					key_field[0] = {
						fieldno = 1
						type = "STR"
					}
					key_field[1] = {
						fieldno = 2
						type = "STR"
					}
				}
				index[2] = {
					type = "TREE"
					unique = 0
					key_field[0] = {
						fieldno = 1
						type = "STR"
					}
					key_field[1] = {
						fieldno = 2
						type = "STR"
						sort_order = "DESC"
					}
				}
			}
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем различные варианты сортировки для разных типов данных !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# В таблицы (0) и (4) вставляем по четыре записи со строковыми ключами
		#
		[0, 4].each do |o|
			[["a"], ["b"], ["c"], ["d"]].each do |x|
				insert x, :object_space => o
			end
		end

		#
		# В таблицы (1) и (5) вставляем по четыре записи с целочисленными
		# ключами
		#
		[1, 5].each do |o|
			[[1], [2], [3], [4]].each do |x|
				insert x, :object_space => o
			end
		end

		#
		# В таблицы (2) и (6) вставляем по четыре записи со строковыми ключами
		#
		[2, 6].each do |o|
			[["\0\0\0\0\0\0\0\1"], ["\0\0\0\0\0\0\0\2"], ["\0\0\0\0\0\0\0\3"], ["\0\0\0\0\0\0\0\4"]].each do |x|
				insert x, :object_space => o
			end
		end

		#
		# В таблицы (3) и (7) вставляем по четыре записи со строковыми ключами
		# и целочисленными значениями
		#
		[3, 7].each do |o|
			[["a", 1], ["b", 2], ["c", 3], ["d", 4]].each do |x|
				insert x, :object_space => o
			end
		end

		#
		# Для таблиц (0)-(7) не по порядку вызываем lua-функцию получения всех
		# записей
		#
		[0, 4, 1, 5, 2, 6, 3, 7].each do |o|
			lua 'user_proc.get_all_tuples', "#{o}"
		end

		#
		# В таблицу (9) вставляем записи с уникальными ключами и различными
		# комбинациями значений
		#
		i = 'a'
		%w/a b/.each do |j|
			%w/a b c d/.each do |k|
				insert [i, j, k], :object_space => 9

				i = i.succ
			end
		end

		#
		# Выбираем из таблицы (9) значения по индексам 1 и 2
		#
		select "a", "b", :object_space => 9, :index => 1
		select "a", "b", :object_space => 9, :index => 2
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
