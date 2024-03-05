#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка реакции на неправильное задание команд. Установку !'
puts '! времени устаревания данных не используем                   !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Пытаемся заменить во всех инстансах данные которых нет. Нужно убедиться,
# что все инстансы работают одинаково
#
# Задержку вообще не делаем, так как данные меняться не должны
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to replace non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "replace value #{instance} '#{key}'"

			s.write("replace key_#{key} 0 0 #{value.length}\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to replace non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся установить время устаревания данных во всех инстансах для данных
# которых нет. Нужно убедиться, что все инстансы работают одинаково
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to touch non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("touch key_#{key} 6\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to touch non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся добавить данные после значения во всех инстансах ко всем данным
# которых нет
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to append to non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = " append"

			s.write("append key_#{key} 0 0 #{value.length}\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to append to non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся добавить данные до значения во всех инстансах ко всем данным
# которых нет
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to prepend to non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "prepend "

			s.write("prepend key_#{key} 0 0 #{value.length}\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to prepend to non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся увеличить значение во всех инстансах для данных которых нет
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to increase non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("incr key_#{key} 15\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to increase non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся уменьшить значение во всех инстансах для данных которых нет
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to decrease non existent data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("decr key_#{key} 20\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to decrease non existent data in memcached #{instance} done"
end
checking

#
# Пытаемся добавить в инстансы данные с помощью команды cas с номером
# версии 1
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to add data with cas (v=1) into memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "cas v=1 value #{instance} '#{key}'"

			s.write("cas key_#{key} 0 0 #{value.length} 1\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to add data with cas (v=1) into memcached #{instance} done"
end
checking

#
# Пытаемся добавить в инстансы данные с помощью команды cas с номером
# версии 0
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to add data with cas (v=0) into memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "cas v=0 value #{instance} '#{key}'"

			s.write("cas key_#{key} 0 0 #{value.length} 0\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to add data with cas (v=0) into memcached #{instance} done"
end
checking

#
# Пытаемся добавить в инстансы данные с помощью команды add. При этом
# данные должны добавиться только через первый инстанс, поэтому задержку
# делаем только после всех изменений
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to add data into memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "add value #{instance} '#{key}'"

			s.write("add key_#{key} 0 0 #{value.length}\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to add data into memcached #{instance} done"
end
sleep 3
checking

#
# Пытаемся заменить в инстансах данные с помощью команды cas с номером
# версии 2. Эта версия больше, чем версия имеющихся в кэше данных
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to replace data with cas (v=2) in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "cas v=2 value #{instance} '#{key}'"

			s.write("cas key_#{key} 0 0 #{value.length} 2\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to replace data with cas (v=2) in memcached #{instance} done"
end
checking

#
# Пытаемся заменить в инстансах данные с помощью команды cas с номером
# версии 0. Эта версия меньше, чем версия имеющихся в кэше данных
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to replace data with cas (v=0) in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "cas v=0 value #{instance} '#{key}'"

			s.write("cas key_#{key} 0 0 #{value.length} 0\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to replace data with cas (v=0) in memcached #{instance} done"
end
checking

#
# Пытаемся заменить в инстансах данные с помощью команды cas с номером
# версии 1. Замена должна пройти только для первого инстанса, поэтому
# задержка нужна только после всех изменений
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to replace data with cas (v=1) in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "cas v=1 value #{instance} '#{key}'"

			s.write("cas key_#{key} 0 0 #{value.length} 1\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to replace data with cas (v=1) in memcached #{instance} done"
end
sleep 3
checking

#
# Пытаемся увеличить значение во всех инстансах для данных которые не являются
# цифровыми
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to increase not numeric data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("incr key_#{key} 15\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to increase not mumeric data in memcached #{instance} done"
end
checking

#
# Пытаемся уменьшить значение во всех инстансах для данных которые не являются
# цифровыми
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to decrease not numeric data in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("decr key_#{key} 20\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to decrease not numeric data in memcached #{instance} done"
end
checking

#
# Заменяем в инстансах данные с помощью команды set. Замена должна пройти
# на всех инстансах
#
# Задержку для перебалансировки и проверку данных делаем после каждого
# цикла обновления данных
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "replace data with set in memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			value = "set value #{instance} '#{key}'"

			s.write("set key_#{key} 0 0 #{value.length}\r\n")
			s.write("#{value}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "replace data with set in memcached #{instance} done"
	sleep 3
	checking
end

#
# Пытаемся удалить данные во всех инстансах. При этом удаление должно
# пройти только в первом инстансе, поэтому задержку делаем только после
# всех изменений
#
(P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do |instance|
	puts "try to delete data from memcached #{instance} ..."
	TCPSocket.open(0, instance) do |s|
		(KEY_MIN..KEY_MAX).each do |key|
			s.write("delete key_#{key}\r\n")
		end

		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "try to delete data from memcached #{instance} done"
end
sleep 3
checking

#
# Останавливаем инстансы и проверяем ошибки в логах
#
stop_all
