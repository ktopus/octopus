#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Меняем тип индекса на 64-х битное целое и добавляем определение lua-функции
# для выборки двух записей по 64-х битному ключу (0 и все единицы)
#
class Env < RunEnv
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

			user_proc.select = box.wrap(function (shard, n)
				return 0, {shard:object_space(n):index(0):find (0ULL),
						   shard:object_space(n):index(0):find (0xffffffffffffffffULL) }
			end)
		EOD
	end

	#
	# переопределяем тип ключа таблицы (0)
	#
	def config
		super + <<~EOD
			object_space[0].index[0].key_field[0].type = "NUM64"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем вставку и выборку данных с 64-х битным ключём !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
Env.env_eval do
	connect_eval do
		#
		# Проверяем, что сервер запущен
		#
		ping

		#
		# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
		# будут созданы все таблицы, определённые в конфигурационном файле
		#
		create_shard 0

		#
		# Вставляем две записи с 64-х битными ключами
		#
		insert ["\x00\x00\x00\x00\x00\x00\x00\x00", "foo"]
		insert ["\xff\xff\xff\xff\xff\xff\xff\xff", "bar"]

		#
		# Проверяем выборку записи с помощью lua-функции
		#
		lua 'user_proc.select', '0'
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
