#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем в конфигурации собственный набор тестовых таблиц без использования
# определений таблиц в базовой конфигурации
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			#
			# Таблица для тестирования индексов с 32-битными целыми
			#
			object_space[0].enabled = 1
			#
			# Первичный ключ состоит из значений второго поля
			#
			object_space[0].index[0].type   = "HASH"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 1
			object_space[0].index[0].key_field[0].type    = "STR"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 32-х битного целого
			#
			object_space[0].index[1].type   = "TREE"
			object_space[0].index[1].unique = 0
			object_space[0].index[1].key_field[0].fieldno = 0
			object_space[0].index[1].key_field[0].type    = "STR"
			object_space[0].index[1].key_field[1].fieldno = 1
			object_space[0].index[1].key_field[1].type    = "NUM"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как знакового 32-х битного целого
			#
			object_space[0].index[2].type   = "TREE"
			object_space[0].index[2].unique = 0
			object_space[0].index[2].key_field[0].fieldno = 0
			object_space[0].index[2].key_field[0].type    = "STR"
			object_space[0].index[2].key_field[1].fieldno = 1
			object_space[0].index[2].key_field[1].type    = "SNUM32"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 32-х битного целого
			#
			object_space[0].index[3].type   = "TREE"
			object_space[0].index[3].unique = 0
			object_space[0].index[3].key_field[0].fieldno = 0
			object_space[0].index[3].key_field[0].type    = "STR"
			object_space[0].index[3].key_field[1].fieldno = 1
			object_space[0].index[3].key_field[1].type    = "UNUM32"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 32-х битного целого с сортировкой по убыванию
			#
			object_space[0].index[4].type   = "TREE"
			object_space[0].index[4].unique = 0
			object_space[0].index[4].key_field[0].fieldno = 0
			object_space[0].index[4].key_field[0].type    = "STR"
			object_space[0].index[4].key_field[1].fieldno    = 1
			object_space[0].index[4].key_field[1].type       = "NUM32"
			object_space[0].index[4].key_field[1].sort_order = "DESC"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как знакового 32-х битного целого с сортировкой по убыванию
			#
			object_space[0].index[5].type   = "TREE"
			object_space[0].index[5].unique = 0
			object_space[0].index[5].key_field[0].fieldno = 0
			object_space[0].index[5].key_field[0].type    = "STR"
			object_space[0].index[5].key_field[1].fieldno    = 1
			object_space[0].index[5].key_field[1].type       = "SNUM32"
			object_space[0].index[5].key_field[1].sort_order = "DESC"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 32-х битного целого с сортировкой по убыванию
			#
			object_space[0].index[6].type   = "TREE"
			object_space[0].index[6].unique = 0
			object_space[0].index[6].key_field[0].fieldno = 0
			object_space[0].index[6].key_field[0].type    = "STR"
			object_space[0].index[6].key_field[1].fieldno    = 1
			object_space[0].index[6].key_field[1].type       = "UNUM32"
			object_space[0].index[6].key_field[1].sort_order = "DESC"

			#
			# Таблица для тестирования индексов с 64-битными целыми
			#
			object_space[1].enabled = 1
			#
			# Первичный ключ состоит из значений второго поля
			#
			object_space[1].index[0].type   = "HASH"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 1
			object_space[1].index[0].key_field[0].type    = "STR"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 64-х битного целого
			#
			object_space[1].index[1].type   = "TREE"
			object_space[1].index[1].unique = 0
			object_space[1].index[1].key_field[0].fieldno = 0
			object_space[1].index[1].key_field[0].type    = "STR"
			object_space[1].index[1].key_field[1].fieldno = 1
			object_space[1].index[1].key_field[1].type    = "NUM64"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как знакового 64-х битного целого
			#
			object_space[1].index[2].type   = "TREE"
			object_space[1].index[2].unique = 0
			object_space[1].index[2].key_field[0].fieldno = 0
			object_space[1].index[2].key_field[0].type    = "STR"
			object_space[1].index[2].key_field[1].fieldno = 1
			object_space[1].index[2].key_field[1].type    = "SNUM64"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 64-х битного целого
			#
			object_space[1].index[3].type   = "TREE"
			object_space[1].index[3].unique = 0
			object_space[1].index[3].key_field[0].fieldno = 0
			object_space[1].index[3].key_field[0].type    = "STR"
			object_space[1].index[3].key_field[1].fieldno = 1
			object_space[1].index[3].key_field[1].type    = "UNUM64"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 64-х битного целого с сортировкой по убыванию
			#
			object_space[1].index[4].type   = "TREE"
			object_space[1].index[4].unique = 0
			object_space[1].index[4].key_field[0].fieldno = 0
			object_space[1].index[4].key_field[0].type    = "STR"
			object_space[1].index[4].key_field[1].fieldno    = 1
			object_space[1].index[4].key_field[1].type       = "NUM64"
			object_space[1].index[4].key_field[1].sort_order = "DESC"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как знакового 64-х битного целого с сортировкой по убыванию
			#
			object_space[1].index[5].type   = "TREE"
			object_space[1].index[5].unique = 0
			object_space[1].index[5].key_field[0].fieldno = 0
			object_space[1].index[5].key_field[0].type    = "STR"
			object_space[1].index[5].key_field[1].fieldno    = 1
			object_space[1].index[5].key_field[1].type       = "SNUM64"
			object_space[1].index[5].key_field[1].sort_order = "DESC"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как беззнакового 64-х битного целого с сортировкой по убыванию
			#
			object_space[1].index[6].type   = "TREE"
			object_space[1].index[6].unique = 0
			object_space[1].index[6].key_field[0].fieldno = 0
			object_space[1].index[6].key_field[0].type    = "STR"
			object_space[1].index[6].key_field[1].fieldno    = 1
			object_space[1].index[6].key_field[1].type       = "UNUM64"
			object_space[1].index[6].key_field[1].sort_order = "DESC"

			#
			# Таблица для тестирования индексов с последовательностью байт
			#
			object_space[2].enabled = 1
			#
			# Первичный ключ состоит из значений второго поля
			#
			object_space[2].index[0].type   = "HASH"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 1
			object_space[2].index[0].key_field[0].type    = "STR"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как последовательности байт
			#
			object_space[2].index[1].type   = "TREE"
			object_space[2].index[1].unique = 0
			object_space[2].index[1].key_field[0].fieldno = 0
			object_space[2].index[1].key_field[0].type    = "STR"
			object_space[2].index[1].key_field[1].fieldno = 1
			object_space[2].index[1].key_field[1].type    = "STR"
			#
			# Неуникальный индекс по двум полям с интерпретацией второго поля
			# как последовательности байт с сортировкой по убыванию
			#
			object_space[2].index[2].type   = "TREE"
			object_space[2].index[2].unique = 0
			object_space[2].index[2].key_field[0].fieldno = 0
			object_space[2].index[2].key_field[0].type    = "STR"
			object_space[2].index[2].key_field[1].fieldno    = 1
			object_space[2].index[2].key_field[1].type       = "STR"
			object_space[2].index[2].key_field[1].sort_order = "DESC"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Тестирование целочисленных индексов разных типов и с разной сортировкой !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
Env.env_eval do
	#
	# Подключамся к серверу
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
		# Вставляем записи в таблицу по умолчанию (0)
		#
		# Запись представляет собой одно и то же значение первого поля и 32-х битное
		# значение со знаком
		#
		(-10..10).each do |v|
			insert ["a", v]
		end
		#
		# Шаблон распаковки 32-х битного значения из второго поля индекса
		#
		sig = [nil, 'L', 'l', 'L', 'L', 'l', 'L']
		#
		# Выбираем и печатаем записи по всем индексам так, как они находятся в
		# этих индексах. Данные выбираем по первому полю, а второе поле форматируем
		# так, как оно интерпретируется в данном индексе
		#
		(1..6).each do |i|
			s = select(["a"], { :index => i })
			puts s.map{ |row| row[1].unpack(sig[i]) }.join(", ")
			puts
		end

		#
		# Вставляем записи в таблицу (1)
		#
		# Запись представляет собой один и тот же строковый ключ и 64-х битное
		# значение со знаком
		#
		(-10..10).each do |v|
			v = [v].pack('q')
			insert ["a", v], { :object_space => 1 }
		end
		#
		# Шаблон распаковки 64-х битного значения из второго поля индекса
		#
		sig = [nil, 'Q', 'q', 'Q', 'Q', 'q', 'Q']
		#
		# Выбираем и печатаем записи по всем индексам так, как они находятся в
		# этих индексах. Данные выбираем по первому полю, а второе поле форматируем
		# так, как оно интерпретируется в данном индексе
		#
		(1..6).each do |i|
			s = select(["a"], { :object_space => 1, :index => i })
			puts s.map{ |row| row[1].unpack(sig[i]) }.join(", ")
			puts
		end

		#
		# Вставляем записи в таблицу (2)
		#
		# Запись представляет собой один и тот же строковый ключ и строковое
		# уникальное значение
		#
		['-10', '-9', '-8', '-7', '-6', '-5', '-4', '-3', '-2', '-1',
		   '0',  '1',  '2',  '3',  '4',  '5',  '6',  '7',  '8',  '9', '10'].each do |v|
			insert ["a", v], { :object_space => 2 }
		end
		#
		# Выбираем и печатаем записи по всем индексам так, как они находятся в
		# этих индексах. Данные выбираем по первому полю
		#
		(1..2).each do |i|
			s = select(["a"], { :object_space => 2, :index => i })
			puts s.map{ |row| row[1] }.join(", ")
			puts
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
