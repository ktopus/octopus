#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу lua-итератора по хэш-индексу !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
RunEnv.env_eval do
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
		# Вставляем 100 записей в таблицу
		#
		100.times {|i| insert [i.to_s] }

		#
		# Выбираем все записи из таблицы 0
		#
		puts "lua 'user_proc.iterator', '0'"
		all = lua_nolog 'user_proc.iterator', '0'
		p all
		p all.size
		puts

		#
		# Выбираем 10 записей начиная с записи с ключём 68
		#
		puts "lua 'user_proc.iterator', '0', '68', '10'"
		f68 = lua_nolog 'user_proc.iterator', '0', '68', '10'
		p f68
		p f68.size
		puts

		#
		# Выбираем 10 записей начиная с записи с ключём 26
		#
		puts "lua 'user_proc.iterator', '0', '26', '10'"
		f26 = lua_nolog 'user_proc.iterator', '0', '26', '10'
		p f26
		p f26.size
		puts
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
