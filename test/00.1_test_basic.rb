#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0)
require '00_test_basic'

#
# Диапазон значений ключей
#
KEY_MIN = 1
KEY_MAX = 10

#
# Проверяем распределение и содержание данных
#
def checking
	#
	# Проверяем размещение данных по инстансам и шардам
	#
	(P01_MEMCACHED_PORT..P05_MEMCACHED_PORT).each do |instance|
		(0..3).each do |sid|
			puts "checking local shard data of #{instance}/#{sid} ..."
			TCPSocket.open(0, instance) do |s|
				(KEY_MIN..KEY_MAX).each do |i|
					key = i.to_s
					s.write("getsid #{sid} #{key}\r\n")
				end

				s.write("quit\r\n")
				s.flush

				puts(s.read)
			end
			puts "checking local shard data of #{instance}/#{sid} done"
		end
	end

	#
	# Проверяем, что данные доступны со всех инстансов
	#
	(P01_MEMCACHED_PORT..P05_MEMCACHED_PORT).each do |instance|
		puts "getting data from memcached #{instance} ..."
		TCPSocket.open(0, instance) do |s|
			(KEY_MIN..KEY_MAX).each do |i|
				key = i.to_s
				s.write("get #{key}\r\n")
			end

			s.write("quit\r\n")
			s.flush

			puts(s.read)
		end
		puts "getting data from memcached #{instance} done"
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем создание шардов и работу команд мемкеша на распределённой !'
puts '! конфигурации                                                        !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Выводим состояние шардов на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"
shard_info_show 0, P04_ADMIN_PORT, 0, "p04"
shard_info_show 0, P04_ADMIN_PORT, 0, "p05"
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"
shard_info_show 0, P04_ADMIN_PORT, 1, "p04"
shard_info_show 0, P04_ADMIN_PORT, 1, "p05"
shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"
shard_info_show 0, P04_ADMIN_PORT, 2, "p04"
shard_info_show 0, P04_ADMIN_PORT, 2, "p05"
shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"
shard_info_show 0, P04_ADMIN_PORT, 3, "p04"
shard_info_show 0, P04_ADMIN_PORT, 3, "p05"

#
# Подключаемся к первому инстансу
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
	# текущего, мастером которого является данный инстанс
	#
	create_shard 0, :RAFT, "Memcached", "p02", "p03"

	#
	# Ждём, чтобы гарантировать, что информация о создании шарда разошлась
	# по инстансам
	#
	sleep 1

	#
	# А теперь переключаем его в режим RAFT
	#
	set_mode 0, :RAFT

	#
	# Снова ждём, пока до всех доедет, чтобы гарантировать определённую
	# статистику
	#
	sleep 1
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"
shard_info_show 0, P04_ADMIN_PORT, 0, "p04"
shard_info_show 0, P05_ADMIN_PORT, 0, "p05"

#
# Подключаемся ко второму инстансу
#
$p02.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p02"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
	# текущего, мастером которого является данный инстанс
	#
	create_shard 1, :RAFT, "Memcached", "p03", "p04"

	#
	# Ждём, чтобы гарантировать, что информация о создании шарда разошлась
	# по инстансам
	#
	sleep 1

	#
	# А теперь переключаем его в режим RAFT
	#
	set_mode 1, :RAFT

	#
	# Снова ждём, пока до всех доедет, чтобы гарантировать определённую
	# статистику
	#
	sleep 1
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"
shard_info_show 0, P04_ADMIN_PORT, 1, "p04"
shard_info_show 0, P05_ADMIN_PORT, 1, "p05"

#
# Подключаемся к третьему инстансу
#
$p03.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
	# текущего, мастером которого является данный инстанс
	#
	create_shard 2, :RAFT, "Memcached", "p04", "p05"

	#
	# Ждём, чтобы гарантировать, что информация о создании шарда разошлась
	# по инстансам
	#
	sleep 1

	#
	# А теперь переключаем его в режим RAFT
	#
	set_mode 2, :RAFT

	#
	# Снова ждём, пока до всех доедет, чтобы гарантировать определённую
	# статистику
	#
	sleep 1
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 2, "p01"
shard_info_show 0, P02_ADMIN_PORT, 2, "p02"
shard_info_show 0, P03_ADMIN_PORT, 2, "p03"
shard_info_show 0, P04_ADMIN_PORT, 2, "p04"
shard_info_show 0, P05_ADMIN_PORT, 2, "p05"

#
# Подключаемся к четвёртому инстансу
#
$p04.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p04"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём шард мемкэша, размещённый на трёх нстансах, начиная с
	# текущего, мастером которого является данный инстанс
	#
	create_shard 3, :RAFT, "Memcached", "p05", "p01"

	#
	# Ждём, чтобы гарантировать, что информация о создании шарда разошлась
	# по инстансам
	#
	sleep 1

	#
	# А теперь переключаем его в режим RAFT
	#
	set_mode 3, :RAFT

	#
	# Снова ждём, пока до всех доедет, чтобы гарантировать определённую
	# статистику
	#
	sleep 1
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 3, "p01"
shard_info_show 0, P02_ADMIN_PORT, 3, "p02"
shard_info_show 0, P03_ADMIN_PORT, 3, "p03"
shard_info_show 0, P04_ADMIN_PORT, 3, "p04"
shard_info_show 0, P05_ADMIN_PORT, 3, "p05"

#
# Добавляем данные через последний инстанс, чтобы проверить,
# как работает проксирование
#
puts "adding data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "#{key} = value for '#{key}'"

		s.write("add #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "adding data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Заменяем данные через последний инстанс, чтобы проверить,
# как работает проксирование
#
puts "replacing data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "#{key} = value for '#{key}' replaced"

		s.write("replace #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "replacing data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Добавляем данные через последний инстанс, чтобы проверить,
# как работает проксирование
#
puts "appending data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = " appended"

		s.write("append #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "appending data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Добавляем данные через последний инстанс, чтобы проверить,
# как работает проксирование
#
puts "prepending data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "prepended "

		s.write("prepend #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "prepending data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Заменяем данные через последний инстанс, чтобы проверить,
# как работает проксирование
#
puts "setting data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "#{key}"

		s.write("set #{key} 0 0 #{value.length}\r\n")
		s.write("#{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "setting data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Добавляем значения для данных через последний инстанс, чтобы
# проверить, как работает проксирование
#
puts "incrementing data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "15"

		s.write("incr #{key} #{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "incrementing data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Уменьшаем значения для данных через последний инстанс, чтобы
# проверить, как работает проксирование
#
puts "decrementing data into memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s
		value = "20"

		s.write("decr #{key} #{value}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "decrementing data into memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Удаляем данные через последний инстанс, чтобы проверить, как
# работает проксирование
#
puts "deleting data from memcached #{P05_MEMCACHED_PORT} ..."
TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
	(KEY_MIN..KEY_MAX).each do |i|
		key   = i.to_s

		s.write("delete #{key}\r\n")
	end

	s.write("quit\r\n")
	s.flush

	puts(s.read)
end
puts "deleting data from memcached #{P05_MEMCACHED_PORT} done"

#
# Ждём, чтобы гарантировать, что сработала функция балансировки
#
sleep 2

#
# Проверяем данные
#
checking

#
# Останавливаем инстансы и проверяем ошибки
#
$p01.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! P01 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

$p02.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! P02 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

$p03.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! P03 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

$p04.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! P04 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end

$p05.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! P05 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint
end
