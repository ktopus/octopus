#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Переопределяем таблицу для тестирования, нам нужна таблица с составным
# первичным ключём
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "STR"
			object_space[0].index[0].key_field[1].fieldno = 1
			object_space[0].index[0].key_field[1].type = "STR"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем модификацию данных таблицы с составным первичным ключём !'
puts '! и работу --cat                                                    !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Проверяем вставку и удаление записи по составному ключу
		#
		insert %w[1 2 3]
		delete %w[1 2]
		select %w[1]

		#
		# Вставляем две записи с совпадением первичного ключа по первому полю
		#
		insert %w[1 2 3]
		insert %w[1 2a 3]

		#
		# Пытаемся обновить запись с неполным заданием первичного ключа
		#
		log_if_raise { update_fields %w[1], [1, :set, "aa"] }

		#
		# обновляем второе поле первой записи по полному первичному ключу
		#
		update_fields %w[1 2], [1, :set, "aa"]

		#
		# Выбираем обе записи по неполному значению первичного ключа
		#
		select %w[1]
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Проверяем работу команды --cat с файлом журнала
	#
	puts `./octopus --cat 00000000000000000002.xlog`.gsub(/ tm:\d+\.\d+ /, ' ')

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint
end
