#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

$pingkey   = "remote_store_ping_fake_key"
$pingvalue = "\x00"

##
# Функция проверки распределения данных по шардам и их наличия в мемкэше
#
def checking07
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
				s.write("getsid #{sid} #{$pingkey}\r\n")
				s.write("quit\r\n")
				s.flush

				puts(s.read)
			end
			puts "checking local data on #{instance}/#{sid} done"
		end
	end

	#
	# Проверяем, что данные доступны в полном объёме на всех инстансах
	#
	# Используем gets, чтобы видеть и проверять ещё и версию данных
	#
	(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
		puts "getting data from memcached #{instance} ..."
		TCPSocket.open(0, instance) do |s|
			s.write("gets #{$pingkey}\r\n")
			s.write("quit\r\n")
			s.flush

			puts(s.read)
		end
		puts "getting data from memcached #{instance} done"
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка работы функции set со временем устаревания даннных !'
puts '! и бинарными данными в качестве значения для go-pinger       !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Добавляем данные с установкой относительного времени устаревания в
# 12 секунд
#
puts "set data with exptime into memcached #{P06_MEMCACHED_PORT} ..."
TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
	s.write("set #{$pingkey} 0 12 #{$pingvalue.length}\r\n")
	s.write("#{$pingvalue}\r\n")

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "set data with exptime into memcached #{P06_MEMCACHED_PORT} done"
sleep 4
checking07

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем, что данные автоматически удалены !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
sleep 12
checking07

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
