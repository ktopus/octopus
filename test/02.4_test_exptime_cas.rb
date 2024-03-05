#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы функции cas со временем устаревания даннных !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Добавляем данные без времени устаревания
#
puts "add data with no exptime into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	$keys.each do |key, num|
		value = "add value '#{num}'"

		s.write("add #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "add data with no exptime into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Заменяем данные на данные со временем устаревания
#
puts "set data with cas (v=1) and exptime in memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	$keys.each do |key, num|
		value = "cas v=1 value '#{num}'"

		s.write("cas #{key} 0 7 #{value.length} 1\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "set data with cas (v=1) and exptime in memcached #{P06_MEMCACHED_PORT} done"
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
