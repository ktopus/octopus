#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка нормальной работы всех команд. Установку времени !'
puts '! устаревания данных не используем                          !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Добавляем данные
#
# Все изменения делаем по очереди через все инстансы по кругу начиная с
# последнего
#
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

#
# Ждём, чтобы гарантировать срабатывание перебалансировки данных
#
sleep 3

#
# Проверяем распределение и наличие данных
#
checking

#
# Заменяем данные
#
puts "replace data in memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	$keys.each do |key, num|
		value = "replace value '#{num}'"

		s.write("replace #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "replace data in memcached #{P05_MEMCACHED_PORT} done"
sleep 3
checking

#
# Добавляем данные после значения
#
puts "append data in memcached #{P04_MEMCACHED_PORT} ..."
TCPSocket.open(0, P04_MEMCACHED_PORT) do |s|
	$keys.each_key do |key|
		value = " append"

		s.write("append #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "appending data in memcached #{P04_MEMCACHED_PORT} done"
sleep 3
checking

#
# Добавляем данные перед значением
#
puts "prepend data in memcached #{P03_MEMCACHED_PORT} ..."
TCPSocket.open(0, P03_MEMCACHED_PORT) do |s|
	$keys.each_key do |key|
		value = "prepend "

		s.write("prepend #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "prepend data in memcached #{P03_MEMCACHED_PORT} done"
sleep 3
checking

#
# Заменяем текстовые данные на цифровые значения с помощью команды cas. Версия
# должна быть равна версии, которая установлена после предыдущей команды, то
# есть 4
#
puts "replace data with cas (v=4) in memcached #{P02_MEMCACHED_PORT} ..."
TCPSocket.open(0, P02_MEMCACHED_PORT) do |s|
	$keys.each do |key, num|
		value = "#{num}"

		s.write("cas #{key} 0 0 #{value.length} 4\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "replace data with cas (v=4) in memcached #{P02_MEMCACHED_PORT} done"
sleep 3
checking

#
# Увеличиваем все значения
#
puts "increment data in memcached #{P01_MEMCACHED_PORT} ..."
TCPSocket.open(0, P01_MEMCACHED_PORT) do |s|
	$keys.each_key do |key|
		s.write("incr #{key} 15\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "increment data in memcached #{P01_MEMCACHED_PORT} done"
sleep 3
checking

#
# Уменьшаем все значения
#
puts "decrement data in memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	$keys.each_key do |key|
		s.write("decr #{key} 20\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "decrement data in memcached #{P06_MEMCACHED_PORT} done"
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
