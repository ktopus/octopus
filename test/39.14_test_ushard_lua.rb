#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_ushard_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем запуск LUA-скриптов в разных режимах !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 10, "p01"
shard_info_show 0, P02_ADMIN_PORT, 10, "p02"
shard_info_show 0, P03_ADMIN_PORT, 10, "p03"

#
# Подключаемся к первому инстансу
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с инстансом
	#
	ping

	#
	# Создаём десятый шард на всех инстансах
	#
	create_shard 10, "p02", "p03"

	#
	# Создаём в данном шарде таблицу (0)
	#
	create_object_space 0, :shard => 10, :index => DEFIDX
end

#
# Ждём, чтобы шард доехал до всех инстансов
#
wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 10
wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 10

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 10, "p01"
shard_info_show 0, P02_ADMIN_PORT, 10, "p02"
shard_info_show 0, P03_ADMIN_PORT, 10, "p03"

#
# Проверяем, что запуск LUA-скрипта модификации данных проксируется
# на лидер с фолловера
#
$p02.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p02"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Вызываем lua-функцию, добавляющую запись в таблицу
	#
	lua 'user_proc.add', '0', 'foo1', 'bar1', :shard => 10

	#
	# Ждём синхронизацию данных
	#
	wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 10

	#
	# Проверяем наличие даных на данном инстансе
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10
end

#
# Снова подключаемся к фолловеру, но к другому
#
$p03.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с инстансом
	#
	ping

	#
	# Проверяем наличие данных на данном инстансе
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10

	#
	# Проверяем, что на данном инстансе нельзя запустить LUA-процедуру,
	# меняющую данные
	#
	log_if_raise{ lua_ro 'user_proc.add', '0', 'foo2', 'bar2', :shard => 10 }

	#
	# Проверяем неизменность данных на данном инстансе
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10
end

#
# Подключаемся к лидеру
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с инстансом
	#
	ping

	#
	# Проверяем наличие данных на данном инстансе
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10

	#
	# Проверяем, что данные добавляются
	#
	lua 'user_proc.add', '0', 'foo3', 'bar3', :shard => 10

	#
	# Проверяем что данные добавлены
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10

	#
	# Проверяем, что через функцию только-чтение данные нельзя
	# добавить и на лидере тоже
	#
	log_if_raise{ lua_ro 'user_proc.add', '0', 'foo4', 'bar4', :shard => 10 }

	#
	# Проверяем что данные не добавлены
	#
	lua_ro 'user_proc.get_all_tuples', '0', '0', :shard => 10
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 10, "p01"
shard_info_show 0, P02_ADMIN_PORT, 10, "p02"
shard_info_show 0, P03_ADMIN_PORT, 10, "p03"

#
# Останавливаем инстансы
#
stop_all
