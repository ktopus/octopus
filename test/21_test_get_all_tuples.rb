#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы lua-процедуры get_all_tuples !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
RunEnvBox.env_eval do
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
		# Вставляем 200 записей в таблицу. Второе поле записи - строка "x",
		# взятая заданное число раз
		#
		200.times { |i| insert [i, "x"*i] }

		#
		# Вызываем процедуру get_all_tuples, берём значение второго поля и
		# сортируем их в порядке возрастания. Все значения выводим по одному
		# на строку
		#
		puts "lua('user_proc.get_all_tuples', '0', '0')"
		all = lua_nolog('user_proc.get_all_tuples', '0', '0')
		puts all.size
		all.map{ |t| t[1] }.sort.each{ |f| puts(f) }
		puts

		#
		# Вызываем процедуру get_all_tuples но уже через запрос RO, берём
		# значение второго поля и сортируем их в порядке возрастания. Все
		# значения выводим по одному на строку
		#
		puts "lua_ro('user_proc.get_all_tuples', '0', '0')"
		all = lua_ro_nolog('user_proc.get_all_tuples', '0', '0')
		puts all.size
		all.map{ |t| t[1] }.sort.each{ |f| puts(f) }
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
