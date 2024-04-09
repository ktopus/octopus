#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы функции get !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts "add data into memcached #{P06_MEMCACHED_PORT} ..."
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
puts "add data into memcached #{P06_MEMCACHED_PORT} done"
sleep 4
checking

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу команды GET (в функции checking используется GETS,  !'
puts '! поэтому GET надо проверить отдельно для полного покрытия функционала !'
puts '! тестами)                                                             !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "getting data with get from memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		skeys = $keys.keys.join(' ')

		s.write("get #{skeys}\r\n")
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "getting data with get from memcached #{instance} done"
end

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
