#!/usr/bin/ruby
# encoding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

I01_ADMIN_PORT = 23015

##
# Окружение с заблокированной возможностью запускать lua-функции через
# telnet соединение
#
class NormalEnv < RunEnvBox
	def config
		super + <<~EOD
			admin_exec_lua = 0
		EOD
	end
end

##
# Окружение с разрешённой возможностью запускать lua-функции через
# telnet соединение
#
class AdminEnv < RunEnvBox
	def config
		super + <<~EOD
			admin_exec_lua = 1
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем варианты работы команды truncate с отключённой возможностью !'
puts '! запуска lua-процедур через интерфейс администратора                   !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
NormalEnv.env_eval do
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
		# Проверяем работу LUA-функции полного удаления данных
		#
		# Данная функция работает только в рамках транзакции изменения
		# данных, которая автоматически запускается при выполнении LUA-функций
		# с использованием BOX/IProto-интерфейса
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		lua "user_proc.truncate", "0"
		select 1, 2, 3

		#
		# Проверяем работу специальной команды полного удаления данных,
		# которая относится к классу BOX/IProto-команд модификации
		# мета-информации
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		truncate
		select 1, 2, 3

		#
		# Проверяем работу LUA-процедуры полного удаления данных через админский
		# интерфейс. В данном случае процедура сработать не должна, так как
		# запуск LUA-скриптов заблокирован
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		puts 'run truncate over admin telnet interface'
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (0, 0)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалились
		#
		select 1, 2, 3
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Выводим состояние каталогов
	#
	footprint
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем варианты работы команды truncate с включённой возможностью !'
puts '! запуска lua-процедур через интерфейс администратора                  !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
AdminEnv.env_eval do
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
		# Проверяем работу LUA-функции полного удаления данных
		#
		# Данная функция работает только в рамках транзакции изменения данных,
		# которая автоматически запускается при выполнении LUA-функций через
		# iproto
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		lua "user_proc.truncate", "0"
		select 1, 2, 3

		#
		# Проверяем работу специальной команды полного удаления данных,
		# которая относится к классу BOX/IProto-команд модификации
		# мета-информации
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		truncate
		select 1, 2, 3

		#
		# Проверяем работу LUA-процедуры полного удаления данных через админский
		# интерфейс. В данном случае процедура должна в итоге сработать, но
		# сначала проверяем сообщения об ошибках при её вызове и то, что в
		# случае ошибок данные не удаляются
		#
		insert [1, "abc"]
		insert [2, "klm"]
		insert [3, "xyz"]
		select 1, 2, 3
		puts 'run truncate over admin telnet interface'
		#
		# Выполняем запуск команды для незаданного шарда
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate ()'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды для незаданной таблицы
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (0)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды для некорректного идентификатора шарда
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (25000, 0)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды для несуществующего шарда
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (1, 0)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды для некорректного идетификатора таблицы
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (0, -1)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды для несуществующей таблицы
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (0, 1)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Проверяем блокировку косвенного запуска meta_truncate через LUA-скрипт
		#
		log_if_raise { lua "user_proc.test12", "0" }
		#
		# Проверяем, что данные не удалены
		#
		select 1, 2, 3
		#
		# Выполняем запуск команды с корректными параметрами
		#
		TCPSocket.open(0, I01_ADMIN_PORT) do |s|
			s.puts 'exec lua return user_proc.meta_truncate (0, 0)'
			s.puts 'quit'
			s.flush

			puts s.read
		end
		#
		# Проверяем, что данные удалены
		#
		select 1, 2, 3
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Выводим состояние каталогов
	#
	footprint
end
