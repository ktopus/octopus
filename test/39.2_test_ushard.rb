#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_ushard_common'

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
# Останавливаем инстансы
#
stop_all
