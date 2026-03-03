#!/usr/bin/ruby
# coding: utf-8

require 'run_env'
require 'octopus-log'

##
# Порты для административных запросов
#
P01_ADMIN_PORT = 23015
P02_ADMIN_PORT = 23025
P03_ADMIN_PORT = 23035
P04_ADMIN_PORT = 23045
P05_ADMIN_PORT = 23055
P06_ADMIN_PORT = 23065

##
# Должны следовать подряд, чтобы можно было по ним делать цикл
# (P01_MEMCACHED_PORT..P06_MEMCACHED_PORT).each do ... end
#
# Подразумевается, что в тестах будут запущены все мемкэши
#
P01_MEMCACHED_PORT = 11211
P02_MEMCACHED_PORT = 11212
P03_MEMCACHED_PORT = 11213
P04_MEMCACHED_PORT = 11214
P05_MEMCACHED_PORT = 11215
P06_MEMCACHED_PORT = 11216

##
# Базовый класс для определения конфигурации инстансов
#
class RunEnvMemcached < RunEnv
	def config(hostname, memcport)
		cfg = super(hostname)

		#
		# Записываем onlineconf конфигурацию мемкэша
		#
		File.open("memcached.oconf", "w") do |io|
			io.write <<~EOD
				#
				# Запускаем memcached
				#
				enabled true

				#
				# Включаем подробную диагностику ошибок разбора
				#
				parse_adv true

				#
				# Включаем ускоренный обход кэша функцией балансировки
				# (полный обход за 1 секунду)
				#
				balancer_full_sweep 1.0

				#
				# Увеличенный таймаут соединения с клиентами
				#
				client_timeout 30.0

				#
				# Конфигурируем мемкэш
				#
				services memc_test01
				memc_test01.addr #{memcport}
				memc_test01.hashing 1
				memc_test01.sharding 0
				memc_test01.onmaster true
				memc_test01.leader_only true
				memc_test01.query_all false
				memc_test01.master 0
				memc_test01.storages 1 2 3
			EOD
		end

		#
		# Описание конфигурации кластера одинаково на всех инстансах
		#
		# Если тест не требует, то не обязательно запускать все
		# инстансы, достаточно запустить один. Однако в любом случае
		# должен быть задан hostname иначе инстанс не запустится,
		# так как без этого не будет работать управление шардами
		#
		cfg << <<~EOD
			nop_submit_delay = 0.2
			hostname = "#{hostname}"
			peer = [
				{ name = "p01" addr = "127.0.0.1:23013" secondary_port = 23014 feeder_port = 23016 },
				{ name = "p02" addr = "127.0.0.1:23023" secondary_port = 23024 feeder_port = 23026 },
				{ name = "p03" addr = "127.0.0.1:23033" secondary_port = 23034 feeder_port = 23036 },
				{ name = "p04" addr = "127.0.0.1:23043" secondary_port = 23044 feeder_port = 23046 },
				{ name = "p05" addr = "127.0.0.1:23053" secondary_port = 23054 feeder_port = 23056 },
				{ name = "p06" addr = "127.0.0.1:23063" secondary_port = 23064 feeder_port = 23066 }]

			#
			# Подключаем конфигурацию мемкэша
			#
			onlineconf_additional = [
				{ namespace = "memcached" file = "memcached.oconf" }
			]
		EOD

		cfg
	end
end

#
# Диапазон значений ключей
#
# Пока диапазон небольшой, чтобы можно было анализировать результаты визуально,
# однако достаточный, чтобы видеть распределение данных на все четыре шарда
#
KEY_MIN = 1
KEY_MAX = 10

#
# Конструируем список ключей. Этот список будет использоваться везде, где
# надо добавить или проверить данные. Позволяет отвязаться от конкретных
# констант
#
$keys = {}
(KEY_MIN..KEY_MAX).each do |num|
	$keys["key_#{num}"] = num
end

##
# Функция проверки распределения данных по шардам и их наличия в мемкэше
#
def checking
	#
	# Список ключей в виде строки, разделённых пробелами
	#
	skeys = $keys.keys.join(' ')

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
				s.write("getsid #{sid} #{skeys}\r\n")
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
			s.write("gets #{skeys}\r\n")
			s.write("quit\r\n")
			s.flush

			puts(s.read)
		end
		puts "getting data from memcached #{instance} done"
	end
end

##
# Выводим состояние шардов на всех мемкэшах
#
def show_info_all(sids)
	sids.each do |sid|
		shard_info_show 0, P01_ADMIN_PORT, sid, "p01"
		shard_info_show 0, P02_ADMIN_PORT, sid, "p02"
		shard_info_show 0, P03_ADMIN_PORT, sid, "p03"
		shard_info_show 0, P04_ADMIN_PORT, sid, "p04"
		shard_info_show 0, P05_ADMIN_PORT, sid, "p05"
		shard_info_show 0, P06_ADMIN_PORT, sid, "p06"
	end
end

##
# Базовая проверка функционала, используется в нескольких местах для
# проверки разных конфигураций
#
# В качестве параметра @a _noreply может быть задана либо пустая строка,
# либо ключевое слово "noreply"
#
def test_basic(_noreply = "")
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

			s.write("add #{key} 0 0 #{value.length} #{_noreply}\r\n")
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
	sleep 4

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

			s.write("replace #{key} 0 0 #{value.length} #{_noreply}\r\n")
			s.write("#{value}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "replace data in memcached #{P05_MEMCACHED_PORT} done"
	sleep 4
	checking

	#
	# Добавляем данные после значения
	#
	puts "append data in memcached #{P04_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P04_MEMCACHED_PORT) do |s|
		$keys.each_key do |key|
			value = " append"

			s.write("append #{key} 0 0 #{value.length} #{_noreply}\r\n")
			s.write("#{value}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "appending data in memcached #{P04_MEMCACHED_PORT} done"
	sleep 4
	checking

	#
	# Добавляем данные перед значением
	#
	puts "prepend data in memcached #{P03_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P03_MEMCACHED_PORT) do |s|
		$keys.each_key do |key|
			value = "prepend "

			s.write("prepend #{key} 0 0 #{value.length} #{_noreply}\r\n")
			s.write("#{value}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "prepend data in memcached #{P03_MEMCACHED_PORT} done"
	sleep 4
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

			s.write("cas #{key} 0 0 #{value.length} 4 #{_noreply}\r\n")
			s.write("#{value}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "replace data with cas (v=4) in memcached #{P02_MEMCACHED_PORT} done"
	sleep 4
	checking

	#
	# Увеличиваем все значения
	#
	puts "increment data in memcached #{P01_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P01_MEMCACHED_PORT) do |s|
		$keys.each_key do |key|
			s.write("incr #{key} 15 #{_noreply}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "increment data in memcached #{P01_MEMCACHED_PORT} done"
	sleep 4
	checking

	#
	# Уменьшаем все значения
	#
	puts "decrement data in memcached #{P06_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P06_MEMCACHED_PORT) do |s|
		$keys.each_key do |key|
			s.write("decr #{key} 20 #{_noreply}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "decrement data in memcached #{P06_MEMCACHED_PORT} done"
	sleep 4
	checking

	#
	# Удаляем все данные
	#
	puts "delete data from memcached #{P05_MEMCACHED_PORT} ..."
	TCPSocket.open(0, P05_MEMCACHED_PORT) do |s|
		$keys.each_key do |key|
			s.write("delete #{key} #{_noreply}\r\n")
		end
		s.write("quit\r\n")
		s.flush

		puts(s.read)
	end
	puts "delete data from memcached #{P05_MEMCACHED_PORT} done"
	sleep 4
	checking
end
