#!/usr/bin/ruby
# coding: utf-8

require 'run_env_memcached'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Запускаем инстансы кластера !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
$p01 = P01Env.new
$p01.start
$p01.connect_eval do
	@connect_name = "p01"
	ping
end

$p02 = P02Env.new
$p02.start
$p02.connect_eval do
	@connect_name = "p02"
	ping
end

$p03 = P03Env.new
$p03.start
$p03.connect_eval do
	@connect_name = "p03"
	ping
end

$p04 = P04Env.new
$p04.start
$p04.connect_eval do
	@connect_name = "p04"
	ping
end

$p05 = P05Env.new
$p05.start
$p05.connect_eval do
	@connect_name = "p05"
	ping
end

$p06 = P06Env.new
$p06.start
$p06.connect_eval do
	@connect_name = "p06"
	ping
end

#
# Функция остановки инстансов и проверки ошибок в логах
#
def stop_all
	$p01.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P01 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end

	$p02.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P02 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end

	$p03.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P03 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end

	$p04.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P04 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end

	$p05.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P05 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end

	$p06.env_eval do
		stop
		puts '!!!!!!!!!!!!!!!!!!!'
		puts '! P06 environment !'
		puts '!!!!!!!!!!!!!!!!!!!'
		footprint
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Создаём шарды мемкэша !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Выводим изначальное состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P01_ADMIN_PORT, 3, "p01"

shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"

shard_info_show 0, P03_ADMIN_PORT, 0, "p03"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

shard_info_show 0, P04_ADMIN_PORT, 0, "p04"
shard_info_show 0, P04_ADMIN_PORT, 1, "p04"
shard_info_show 0, P04_ADMIN_PORT, 2, "p04"
shard_info_show 0, P04_ADMIN_PORT, 3, "p04"

shard_info_show 0, P05_ADMIN_PORT, 0, "p05"
shard_info_show 0, P05_ADMIN_PORT, 1, "p05"
shard_info_show 0, P05_ADMIN_PORT, 2, "p05"
shard_info_show 0, P05_ADMIN_PORT, 3, "p05"

shard_info_show 0, P06_ADMIN_PORT, 0, "p06"
shard_info_show 0, P06_ADMIN_PORT, 1, "p06"
shard_info_show 0, P06_ADMIN_PORT, 2, "p06"
shard_info_show 0, P06_ADMIN_PORT, 3, "p06"

#
# Создаём шард 0, лидером которого будет первый инстанс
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
	# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
	# текущего (и через один по кругу, чтобы равноменно распределить
	# шарды по инстансам)
	#
	create_shard 0, :RAFT, "Memcached", "p03", "p05"
end

#
# Создаём шард 1, лидером которого будет второй инстанс
#
$p02.connect_eval do
	@connect_name = "p02"
	ping

	create_shard 1, :RAFT, "Memcached", "p04", "p06"
end

#
# Создаём шард 2, лидером которого будет третий инстанс
#
$p03.connect_eval do
	@connect_name = "p03"
	ping

	create_shard 2, :RAFT, "Memcached", "p05", "p01"
end

#
# Создаём шард 3, лидером которого будет третий инстанс
#
$p04.connect_eval do
	@connect_name = "p04"
	ping

	create_shard 3, :RAFT, "Memcached", "p06", "p02"
end

#
# Немного подождём, пока до все шарды доедут до фолловеров
#
sleep 1

#
# Переключаем все шарды в режим RAFT. Это можно делать с любого инстанса,
# так как размещение шардов зафиксировано
#
# Данное переключение помимо проверки основного режима работы кластера ещё и
# гарантирует быстрое распространение данных на фолловеры
#
$p01.connect_eval do
	@connect_name = "p01"
	ping

	set_mode 0, :RAFT
	set_mode 1, :RAFT
	set_mode 2, :RAFT
	set_mode 3, :RAFT
end

#
# Снова ждём, пока до всех доедут данные, чтобы обеспечить повторяемость
# вывода информации о шардах
#
sleep 1

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P01_ADMIN_PORT, 3, "p01"

shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"

shard_info_show 0, P03_ADMIN_PORT, 0, "p03"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"

shard_info_show 0, P04_ADMIN_PORT, 0, "p04"
shard_info_show 0, P04_ADMIN_PORT, 1, "p04"
shard_info_show 0, P04_ADMIN_PORT, 2, "p04"
shard_info_show 0, P04_ADMIN_PORT, 3, "p04"

shard_info_show 0, P05_ADMIN_PORT, 0, "p05"
shard_info_show 0, P05_ADMIN_PORT, 1, "p05"
shard_info_show 0, P05_ADMIN_PORT, 2, "p05"
shard_info_show 0, P05_ADMIN_PORT, 3, "p05"

shard_info_show 0, P06_ADMIN_PORT, 0, "p06"
shard_info_show 0, P06_ADMIN_PORT, 1, "p06"
shard_info_show 0, P06_ADMIN_PORT, 2, "p06"
shard_info_show 0, P06_ADMIN_PORT, 3, "p06"
