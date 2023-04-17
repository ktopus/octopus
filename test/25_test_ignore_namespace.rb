#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'

##
# Определяем в конфигурации две таблицы, которые не создаются в процессе
# создания шарда
#
class Env < RunEnv
	def config
		super + <<~EOD
			object_space[1].enabled = 1
			object_space[1].ignored = 1
			object_space[1].index[0].type = "HASH"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 0
			object_space[1].index[0].key_field[0].type = "STR"

			object_space[2].enabled = 0
			object_space[2].ignored = 0
			object_space[2].index[0].type = "HASH"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 0
			object_space[2].index[0].key_field[0].type = "STR"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу параметров таблиц enabled и ignored                !'
puts '!                                                                     !'
puts '! Данные параметры полностью блокируют создание таблицы при создании  !'
puts '! шарда и в отличии от предыдущей версии работают полностью идентично !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Проверяем вставку записей
		#
		insert ["foo"]
		log_if_raise { insert ["foo"], :object_space => 1 }
		log_if_raise { insert ["foo"], :object_space => 2 }

		insert ["bar"]
		log_if_raise { insert ["bar"], :object_space => 1 }
		log_if_raise { insert ["bar"], :object_space => 2 }

		insert ["baz"]
		log_if_raise { insert ["baz"], :object_space => 1 }
		log_if_raise { insert ["baz"], :object_space => 2 }

		#
		# Проверяем выборку записей
		#
		select "foo", "bar", "bar"
		log_if_raise { select "foo", "bar", "baz", :object_space => 1 }
		log_if_raise { select "foo", "bar", "baz", :object_space => 2 }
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
