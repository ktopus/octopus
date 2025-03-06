#!/usr/bin/ruby
# encoding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Проверяем возможность настройки expire.lua для работы с разными шардами
#
class Env < RunEnvBox
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "box_init.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером
	#
	file "box_init.lua" do
		File.write "box_init.lua", <<~EOD
			local box = require 'box'
			local exp = require 'box.expire'

			--
			-- По очищаем записи с чётными ключами
			--
			exp.start{
				name = "cleanup1",
				space = 0,
				index = 0,
				batch_size = 10,
				expires_per_second = 1,
				shards = {0, 2},
				filter = function(tuple, ctx)
					return tuple:numfield (0)%2 == 0
				end
			}

			--
			-- По очищаем записи с нечётными ключами
			--
			exp.start{
				name = "cleanup2",
				space = 0,
				index = 0,
				batch_size = 10,
				expires_per_second = 1,
				shards = {1, 3},
				filter = function(tuple, ctx)
					return tuple:numfield (0)%2 ~= 0
				end
			}
		EOD
	end

	##
	# Переопределяем в конфигурации сервера тип первичного ключа нулевой
	# таблицы как целое число
	#
	def config
		super + <<~EOD
			object_space[0].index[0].key_field[0].type = "NUM"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем корректную работу функций expire по шардам !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Создаём четыре шарда. В них автоматически будут созданы все таблицы,
		# определённые в конфигурационном файле
		#
		create_shard 0
		create_shard 1
		create_shard 2
		create_shard 3

		#
		# Вставляем 100 записей в таблицу 0, первичный ключ которых представляет
		# собой строковое представление числа во всех шардах
		#
		10.times {|i| insert [i], :shard => 0}
		10.times {|i| insert [i], :shard => 1}
		10.times {|i| insert [i], :shard => 2}
		10.times {|i| insert [i], :shard => 3}

		#
		# Ждём пока отработают все expire
		#
		sleep 10

		#
		# Проверяем записи
		#
		10.times {|i| select i, :shard => 0}
		10.times {|i| select i, :shard => 1}
		10.times {|i| select i, :shard => 2}
		10.times {|i| select i, :shard => 3}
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
