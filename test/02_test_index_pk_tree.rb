#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем в конфигурации собственный набор тестовых таблиц без использования
# определений таблиц в базовой конфигурации
#
# Данный тест полностью аналогичен 01_test_index.rb с той разницей, что
# типы первичных индексов всех таблиц изменены на противоположные. Вывод
# должен быть полностью эквивалентен выводу 01_test_index.rb
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			#
			# Первичным ключем является первое поле записи, интерпретируемое
			# как последовательность байт
			#
			object_space[0].index[0].type   = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type    = "STR"
			#
			# Второй индекс является уникальным индексом по второму полю,
			# интерпретируемому как последовательность байт
			#
			object_space[0].index[1].type   = "TREE"
			object_space[0].index[1].unique = 1
			object_space[0].index[1].key_field[0].fieldno = 1
			object_space[0].index[1].key_field[0].type    = "STR"
			#
			# Третий индекс является неуникальным индексом по второму и
			# третьему полям записи с интерпретацией третьего поля как
			# беззнакового 32-х разрядного целого числа
			#
			object_space[0].index[2].type   = "TREE"
			object_space[0].index[2].unique = 0
			object_space[0].index[2].key_field[0].fieldno = 1
			object_space[0].index[2].key_field[0].type    = "STR"
			object_space[0].index[2].key_field[1].fieldno = 2
			object_space[0].index[2].key_field[1].type    = "NUM"

			object_space[1].enabled = 1
			#
			# Первичным ключем является первое поле записи, интерпретируемое
			# как знаковое 64-х битное целое число
			#
			object_space[1].index[0].type   = "TREE"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 0
			object_space[1].index[0].key_field[0].type    = "NUM64"
			#
			# Второй индекс является неуникальныи индексом по второму и
			# третьему полям записи с интерпретацией второго поля как
			# знакового 64-х битного целого
			#
			object_space[1].index[1].type   = "TREE"
			object_space[1].index[1].unique = 0
			object_space[1].index[1].key_field[0].fieldno = 1
			object_space[1].index[1].key_field[0].type    = "NUM64"
			object_space[1].index[1].key_field[1].fieldno = 2
			object_space[1].index[1].key_field[1].type    = "STR"
			#
			# Третий индекс аналогичен второму с той разницей, что он
			# уникальный
			#
			object_space[1].index[2].type   = "TREE"
			object_space[1].index[2].unique = 1
			object_space[1].index[2].key_field[0].fieldno = 1
			object_space[1].index[2].key_field[0].type    = "NUM64"
			object_space[1].index[2].key_field[1].fieldno = 2
			object_space[1].index[2].key_field[1].type    = "STR"

			object_space[2].enabled = 1
			#
			# Первичным ключем является первое поле записи, интерпретируемое
			# как последовательность байт
			#
			object_space[2].index[0].type   = "HASH"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 0
			object_space[2].index[0].key_field[0].type    = "STR"
			#
			# Третий индекс является уникальным индексом по всем трём полям
			# записи в обратном порядке
			#
			object_space[2].index[1].type   = "TREE"
			object_space[2].index[1].unique = 1
			object_space[2].index[1].key_field[0].fieldno = 3
			object_space[2].index[1].key_field[0].type    = "NUM"
			object_space[2].index[1].key_field[1].fieldno = 1
			object_space[2].index[1].key_field[1].type    = "NUM64"
			object_space[2].index[1].key_field[2].fieldno = 0
			object_space[2].index[1].key_field[2].type    = "STR"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу индексов !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем запись в таблицу 0
		#
		insert ['1', '2', 3]
		#
		# Проверяем, что запись есть во всех индексах
		#
		select '1', :index => 0
		select '2', :index => 1
		select '2', 3, :index => 2

		#
		# Удаляем запись из таблицы 0
		#
		delete '1'
		#
		# Проверяем, что запись действительно удалена из всех индексов
		#
		select '1', :index => 0
		select '2', :index => 1
		select '2', 3, :index => 2

		#
		# Проверяем, что в таблицу (1) нельзя вставить запись, с полем первичного
		# ключа не соответствующего типа (целое число упаковывается в 32-х битное
		# целое, см. silverbox.rb)
		#
		log_if_raise { insert [0], :object_space => 1 }
		#
		# Аналогично для запроса на выборку записи
		#
		log_if_raise { select [0], :object_space => 1 }

		#
		# Вставляем две записи в таблицу (1). Здесь последовательность байт
		# интерпретируется как 64-х битное целое (8 байт), так что всё проходит
		# успешно
		#
		insert ["00000000", "00000000", "1"], :object_space => 1
		insert ["00000001", "00000000", "2"], :object_space => 1
		#
		# Проверяем, что записи вставились и выбираются по всем индексам
		#
		select "00000000", { :object_space => 1, :index => 0 }
		select "00000001", { :object_space => 1, :index => 0 }
		select "00000000", { :object_space => 1, :index => 1 }
		select "00000000", { :object_space => 1, :index => 2 }

		#
		# Проверяем, что нельзя вставить дубликаты по второму и третьему полям
		#
		log_if_raise { insert ["00000003", "00000000", "2"], :object_space => 1 }

		#
		# Вставляем запись в таблицу (2)
		#
		insert ["000", "00000000", 0, 0], { :object_space => 2 }
		#
		# Проверяем, что запись выбирается по первичному ключу
		#
		select "000", { :object_space => 2 }
		#
		# ... и по индексу и при этом порядок полей тот же, что и исходной записи,
		# а не в индексе
		#
		select 0, { :object_space => 2, :index => 1 }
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

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка блокировки вставки записей с недостаточным числом полей !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Проверяем невозможность вставить в таблицу (0) записи с числом полей,
		# недостаточным для всех индексов
		#
		log_if_raise { insert [] }
		log_if_raise { insert [1] }
		log_if_raise { insert [1, 2] }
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

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем разницу работы индексов с разными типами данных !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем 100 записей в таблицу 0, первичный ключ которых представляет
		# собой строковое представление числа
		#
		100.times {|i| insert [i.to_s, i.to_s, i]}

		#
		# Выбираем список всех первичных ключей таблицы
		#
		pks

		#
		# Выбираем запись по числовому представлению первичного ключа. Таких
		# записей быть не должно, так как 1 != 1.to_s
		#
		select 1
		#
		# Выбираем запись по строковому представлению первичного ключа. Должна
		# быть выбрана одна запись таблицы
		#
		select 1.to_s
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
