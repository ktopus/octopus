#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

#
# Диапазон значений ключей
#
KEY_MIN = 1
KEY_MAX = 10

#
# Функция проверки распределения и наличия данных
#
def checking
	#
	# Конструируем список ключей
	#
	keys = ""
	(KEY_MIN..KEY_MAX).each do |key|
		keys = "#{keys} key_#{key}"
	end

	#
	# Проверяем распределение данных по инстансам/шардам
	#
	# Здесь запросы не проксируются и видна картина распределения данных
	# именно в разрезе инстанс/шард
	#
	(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
		(0..3).each do |sid|
			puts "checking local data on #{instance}/#{sid} ..."
			TCPSocket.open(0, instance) do |s|
				s.write("getsid #{sid} #{keys}\r\n")
				s.write("quit\r\n")
				s.flush

				puts(s.read)
			end
			puts "checking local data on #{instance}/#{sid} done"
		end
	end

	#
	# Проверяем, что данные доступны в полном объёме со всех инстансов
	#
	(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
		puts "getting data from memcached #{instance} ..."
		TCPSocket.open(0, instance) do |s|
			s.write("gets #{keys}\r\n")
			s.write("quit\r\n")
			s.flush

			puts(s.read)
		end
		puts "getting data from memcached #{instance} done"
	end
end

#
# Добавляем данные через последний инстанс, на котором нет ни одного
# лидера, чтобы проверить, как работает полное проксирование запросов
# в режиме leader_only
#
puts "adding data into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		value = "value '#{key}'"

		s.write("add key_#{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "adding data into memcached #{P06_MEMCACHED_PORT} done"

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
puts "replacing data into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		value = "replaced value '#{key}'"

		s.write("replace key_#{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "replacing data into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Добавляем данные после значения
#
puts "appending data into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		value = " appended"

		s.write("append key_#{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "appending data into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Добавляем данные перед значением
#
puts "prepending data into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		value = "prepended "

		s.write("prepend key_#{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "prepending data into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Заменяем текстовые данные на цифровые значения
#
puts "setting data into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		value = "#{key}"

		s.write("set key_#{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "setting data into memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Увеличиваем все значения
#
puts "incrementing data in memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		s.write("incr key_#{key} 15\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "incrementing data in memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Уменьшаем все значения
#
puts "decrementing data in memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		s.write("decr key_#{key} 20\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "decrementing data in memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Удаляем все данные
#
puts "deleting data from memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |key|
		s.write("delete key_#{key}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "deleting data from memcached #{P06_MEMCACHED_PORT} done"
sleep 3
checking

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
