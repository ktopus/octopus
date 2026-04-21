#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Переопределяем тестовые таблицы
#
class Env < RunEnvBox
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			object_space[0].index[0].type = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type = "STR"

			object_space[0].index[1].type = "TREE"
			object_space[0].index[1].unique = 0
			object_space[0].index[1].key_field[0].fieldno = 0
			object_space[0].index[1].key_field[0].type = "STR"
			object_space[0].index[1].key_field[1].fieldno = 1
			object_space[0].index[1].key_field[1].type = "NUM"
			object_space[0].index[1].key_field[2].fieldno = 2
			object_space[0].index[1].key_field[2].type = "STR"

			object_space[1].enabled = 1
			object_space[1].index[0].type = "HASH"
			object_space[1].index[0].unique = 1
			object_space[1].index[0].key_field[0].fieldno = 0
			object_space[1].index[0].key_field[0].type = "NUM32"

			object_space[1].index[1].type = "HASH"
			object_space[1].index[1].unique = 1
			object_space[1].index[1].key_field[0].fieldno = 1
			object_space[1].index[1].key_field[0].type = "NUM32"

			object_space[1].index[2].type = "HASH"
			object_space[1].index[2].unique = 1
			object_space[1].index[2].key_field[0].fieldno = 2
			object_space[1].index[2].key_field[0].type = "NUM64"

			object_space[1].index[3].type = "TREE"
			object_space[1].index[3].unique = 0
			object_space[1].index[3].key_field[0].fieldno = 0
			object_space[1].index[3].key_field[0].type = "NUM32"

			object_space[2].enabled = 1
			object_space[2].index[0].type = "TREE"
			object_space[2].index[0].unique = 1
			object_space[2].index[0].key_field[0].fieldno = 0
			object_space[2].index[0].key_field[0].type = "NUM32"
			object_space[2].index[0].key_field[1].fieldno = 1
			object_space[2].index[0].key_field[1].type = "NUM32"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу встроенных тестовых lua-процедур !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем 100 записей в таблицу (0)
		#
		100.times {|i| insert [i.to_s, i, i.to_s] }

		#
		# Вставляем запись в таблицу (1)
		#
		insert ["\0\0\0\0", "\0\0\0\0", "\0\0\0\0\0\0\0\0"], :object_space => 1

		#
		# Вставляем запись в таблицу (2)
		#
		insert ["\0\0\0\0", "\0\0\0\0", "----"], :object_space => 2

		#
		# Запускаем тестовые процедуры с 1-ой по 9-ю и с 100-й по 109-ю
		#
		(1..9).each do |i|
			lua "user_proc.test#{i}"
			lua "user_proc.test10#{i}"
		end

		#
		# Запускаем тестовые процедуры на блокировку передачи управления
		# в рамках транзакции
		#
		log_if_raise { lua "user_proc.test13" }
		log_if_raise { lua "user_proc.test14" }
		log_if_raise { lua "user_proc.test14_1" }

		log_if_raise { lua_ro "user_proc.test13" }
		log_if_raise { lua_ro "user_proc.test14" }
		log_if_raise { lua_ro "user_proc.test14_1" }

		#
		# Очищаем таблицу 0 шарда 0
		#
		truncate

		#
		# Вставляем 100 записей в таблицу (0)
		#
		100.times {|i| insert [i.to_s, i, i.to_s] }

		#
		# Проверяем наличие записей
		#
		lua_ro "user_proc.get_all_tuples", "0"

		#
		# Запускаем фоновую процедуру, которая должна удалить записи из
		# таблицы 0 блоками по 5 записей
		#
		lua "user_proc.drop_first_tuple", "0", "5"

		#
		# Ждём завершения удаления данных периодически опрашивая состояние
		# блокировки
		#
		while 1 do
			begin
				lua_ro_nolog "user_proc.drop_first_tuple_isrun"
				break
			rescue
				#
				# Ошибки выполнения блока пропускаем
				#
			end

			sleep 1
		end

		#
		# Проверяем, что все записи удалены
		#
		lua_ro "user_proc.get_all_tuples", "0"

		#
		# Снова вставляем 100 записей в таблицу (0)
		#
		100.times {|i| insert [i.to_s, i, i.to_s] }

		#
		# Проверяем наличие записей
		#
		lua_ro "user_proc.get_all_tuples", "0"

		#
		# Запускаем фоновую процедуру, которая должна удалить записи из
		# таблицы 0 блоками по 5 записей с ожиданием результата
		#
		lua "user_proc.drop_first_tuple", "0", "5", "X"

		#
		# Проверяем, что все записи удалены
		#
		lua_ro "user_proc.get_all_tuples", "0"
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint

	#
	# Выводим все сообщения о фоновом удалении записей
	#
	puts 'grep "drop first tuple" in octopus.log'
	puts '==============================='
	puts `grep 'drop first tuple' octopus.log | sed 's/^[^ ]\\+ [^ ]\\+ //;s/\\([^ ]\\+\\) \\([_.0-9a-zA-Z]\\+\\):[0-9]\\+ /\\1 \\2:--- /;s/[0-9]\\+\\//---\\//'`
	puts
end
