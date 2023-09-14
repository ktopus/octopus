#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0)
require '39_test_ushard'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем обращение к несуществующему шарду !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"

#
# Подключаемся к первому серверу
#
$p01.connect_eval do
	@connect_name = "p01"

	log_if_raise { select 1, 2, 3, :shard => 0 }
end

#
# Подключаемся ко второму серверу
#
$p02.connect_eval do
	@connect_name = "p02"

	log_if_raise { select 1, 2, 3, :shard => 0 }
end

#
# Подключаемся ко третьему серверу
#
$p03.connect_eval do
	@connect_name = "p03"

	log_if_raise { select 1, 2, 3, :shard => 0 }
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"

#
# Останавливаем третий инстанс и анализируем его окружение
#
$p03.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p03 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end

#
# Останавливаем второй инстанс и анализируем его окружение
#
$p02.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p02 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end

#
# Останавливаем первый инстанс и анализируем его окружение
#
$p01.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p01 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end
