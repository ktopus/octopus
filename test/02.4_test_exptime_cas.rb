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
	(KEY_MIN..KEY_MAX).each do |key|
		value = "add value '#{key}'"

		s.write("add key_#{key} 0 0 #{value.length}\r\n")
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
	(KEY_MIN..KEY_MAX).each do |key|
		value = "cas v=1 value '#{key}'"

		s.write("cas key_#{key} 0 6 #{value.length} 1\r\n")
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
puts '! Проверяем, что данные автоматически удалены через 5 секунд !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
sleep 5
checking

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
