#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы функции set со временем устаревания даннных !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Добавляем данные с установкой относительного времени устаревания в
# 6 секунд
#
puts "set data with exptime into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	$keys.each do |key, num|
		value = "set value '#{num}'"

		s.write("set #{key} 0 7 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "set data with exptime into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что данные автоматически удалены через 6 секунд !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
sleep 6
checking

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
