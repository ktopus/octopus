#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы функции flush_all !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
sleep 3
checking

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Удаляем данные всех шардов через один инстанс !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
(0..3).each do |sid|
	puts "flush all data of shard #{sid} at memcached #{P01_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P01_MEMCACHED_PORT) do |s|
		s.write("flush_all #{sid}\r\n")
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "flush all data of shard #{sid} at memcached #{P01_MEMCACHED_PORT} done"
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что данные полностью удалены !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Задержка по времени в режиме RAFT нужна, так как между подтверждением
# данных на лидере и их применением на фолловере в случае отсутствия новых
# данных проходит по умолчанию nop_submit_delay (0.2) секунды
#
sleep 0.5
checking

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что работоспособность системы не нарушена !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
sleep 3
checking

#
# Удаляем все данные
#
puts "delete data from memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	$keys.each_key do |key|
		s.write("delete #{key}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "delete data from memcached #{P05_MEMCACHED_PORT} done"
sleep 3
checking

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
