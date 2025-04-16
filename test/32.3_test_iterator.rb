#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Определяем собственный набор таблиц для тестирования
#
class Env < RunEnvBox
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "STR"
		EOD
	end
end

#
# Создаём окружение для тестирования
#
env = Env.new

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что при переключении контекста в LUA-скрипте в процессе !'
puts '! итерирования его работа завершается с ошибкой                      !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
env.env_eval do
	#
	# Запускаем сервер
	#
	start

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
		# Вставляем заданный список записей
		#
		keys = %w{00 aa abc abcd abce def}
		keys.each do |i|
			insert [i]
		end

		#
		# Запускаем lua-процедуру, которая выполняет переключение контекста
		# в процессе итерирования
		#
		log_if_raise { lua 'user_proc.iterator3' }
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
