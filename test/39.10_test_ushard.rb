#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0)
require '39_test_ushard'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем создание нескольких шардов на нескольких инстансах !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"

shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

#
# Подключаемся к первому серверу
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём первый шард, который размещён только на p01 и p02
	#
	create_shard 1, "p02"

	#
	# Создаём в данном шарде таблицу (1)
	#
	create_object_space 1, :shard => 1, :index => DEFIDX

	#
	# Вставляем записи в таблицу
	#
	(1..5).each do |i|
		insert [i, "data = #{i}"], :shard => 1, :object_space => 1
	end

	#
	# Проверяем, что записи вставлены
	#
	select 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,13, 14, 15, :shard => 1, :object_space => 1
end

#
# Ждём, пока все изменения распространятся по кластеру
#
sleep 4

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"

shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

#
# Подключаемся ко второму серверу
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
	# Создаём второй шард, который размещён только на p02 и p03
	#
	create_shard 2, "p03"

	#
	# Создаём в данном шарде таблицу (1)
	#
	create_object_space 1, :shard => 2, :index => DEFIDX

	#
	# Вставляем записи в таблицу
	#
	(6..10).each do |i|
		insert [i, "data = #{i}"], :shard => 2, :object_space => 1
	end

	#
	# Проверяем, что записи вставлены
	#
	select 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,13, 14, 15, :shard => 2, :object_space => 1
end

#
# Ждём, пока все изменения распространятся по кластеру
#
sleep 4

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"

shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

#
# Подключаемся к третьему серверу
#
$p03.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём третий шард, который размещён только на p03 и p01
	#
	create_shard 3, "p01"

	#
	# Создаём в данном шарде таблицу (1)
	#
	create_object_space 1, :shard => 3, :index => DEFIDX

	#
	# Вставляем записи в таблицу
	#
	(11..15).each do |i|
		insert [i, "data = #{i}"], :shard => 3, :object_space => 1
	end

	#
	# Проверяем, что записи вставлены
	#
	select 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,13, 14, 15, :shard => 3, :object_space => 1
end

#
# Ждём, пока все изменения распространятся по кластеру
#
sleep 4

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"

shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

#
# Прежде чем глушить сервера, чтобы в логах не было ошибок переключаем
# все шарды на первый сервер в качестве лидера
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Переключаем лидера для второго шарда
	#
	add_peer 2, "p01"
	wait_for_sync 0, P02_ADMIN_PORT, 0, P01_ADMIN_PORT, 2
	set_leader 2, "p01"

	#
	# Переключаем лидера для третьего шарда
	#
	set_leader 3, "p01"
end

#
# Ждём, пока все изменения распространятся по кластеру
#
sleep 4

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"

shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

#
# Останавливаем третий инстанс и анализируем его окружение
#
$p03.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p03 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

#
# Останавливаем второй инстанс и анализируем его окружение
#
$p02.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p02 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

#
# Останавливаем первый инстанс и анализируем его окружение
#
$p01.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p01 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end
