#!/usr/bin/ruby
# encoding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

P01_ADMIN_PORT = 23015
P02_ADMIN_PORT = 23025
P03_ADMIN_PORT = 23035

RUN_TEST_THREADS = 30
RUN_TEST_OPS     = 1000

##
# Меняем тип индекса на целое число и добавляем определение lua-функций
# для приращения и выборки счётчика по ключу
#
class Env < RunEnvBox
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "run.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером
	#
	file "run.lua" do
		File.write "run.lua", <<~EOD
			local box = require ("box")
			local exp = require ("box.expire")

			--
			-- Добавляем функции в глобальный пакет
			--
			user_proc = user_proc or {}

			--
			-- Функция увеличения счётчика на единицу, которая возвращает его
			-- новое значение
			--
			-- Все счётчики находятся в таблице 0, каждый счётчик состоит из
			-- строкового поля name и значения счётчика
			--
			user_proc.update_count = box.wrap (function (_u, _name)
				return 0, _u:update (0, _name, {2, "add", 1})
			end)

			--
			-- Функция получения значения счётчика (запускаем её и в режиме
			-- RO и в режиме RW)
			--
			user_proc.select_count = box.wrap (function (_u, _name)
				return 0, _u:select (0, 0, _name)
			end)

			--
			-- Дополнительно параллельно запускаем приращение счётчика через
			-- две нити expire, чтобы проверить работу транзакций в LUA-коде
			--
			-- Нумерация полей записи идёт с 1 как и любой таблицы в LUA
			--
			exp.start ({
				name = "counter1",
				space = 0,
				index = 0,
				batch_size = 1,
				expires_per_second = 1,
				filter = function (_t, _ctx)
					return true
				end,
				action = function (_t, _ctx)
					_ctx.space:update_noret (_t[1], {2, "add", 1})
				end
			})

			exp.start ({
				name = "counter2",
				space = 0,
				index = 0,
				batch_size = 1,
				expires_per_second = 1,
				filter = function (_t, _ctx)
					return true
				end,
				action = function (_t, _ctx)
					_ctx.space:update_noret (_t[1], {2, "add", 1})
				end
			})
		EOD
	end

	def config(object_space, hostname)
		#
		# Уровень лога снижаем до обычного, чтобы не генерировать простыни,
		# так как операций очень много
		#
		# Гарантируем включение ACID режима работы транзакций и чуть
		# увеличиваем время генерации подтверждающего NOP, чтобы
		# при переключении режима конфигурация успела доехать до
		# всех фолловеров
		#
		super(object_space, hostname) + <<~EOD
			#log_level = 4
			txn_submit_mode = 1
			nop_submit_delay = 1.0
		EOD
	end
end

##
# Определяем первый инстанс для тестирования
#
class P01Env < Env
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p01"

		super
	end

	def config
		super(true, "p01")
	end
end

##
# Определяем второй инстанс для тестирования
#
class P02Env < Env
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p02"

		#
		# Определяем смещение для портов, чтобы инстансы не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 10

		super
	end

	def config
		super(true, "p02")
	end
end

##
# Определяем третий инстанс для тестирования
#
class P03Env < Env
	def initialize
		#
		# Определяем суффикс каталога запуска инстанса, чтобы он не пересекался
		# с другими инстансами
		#
		@test_root_suffix = "_p03"

		#
		# Определяем смещение для портов, чтобы два инстанса не конфликтовали
		# между собой за порты при запуске на одной машине
		#
		@port_offset = 20

		super
	end

	def config
		super(true, "p03")
	end
end

##
# Функция тестирования, которая запускает потоки, конкурирующие за одну
# и ту же запись (плюс ещё конкуренция от внутренних LUA-функций)
#
def run_test
	#
	# Запускаем параллельные потоки, который обновляют вставленную запись
	#
	threads = {}
	(1..RUN_TEST_THREADS).each do |i|
		threads[i] = Thread.new do
			#
			# Открываем соединение с сервером в зависимости от индекса потока
			#
			c = $p[i%3].connect

			#
			# Заданное число раз
			#
			(1..RUN_TEST_OPS).each {
				#
				# Обновляем счётчик (результат игнорируем)
				#
				c.lua_nolog('user_proc.update_count', 'count')

				#
				# Делаем выборку значения ключа с помощью LUA-функции, которая
				# не ожидает завершения всех предыдущих транзакций но при этом
				# возвращает результат, закоммиченный на момент вызова (результат
				# игнорируем)
				#
				c.lua_ro_nolog('user_proc.select_count', 'count')

				#
				# Делаем выборку значения ключа с помощью LUA-функции, которая
				# ожидает завершения всех предыдущих транзакций (результат
				# игнорируем)
				#
				c.lua_nolog('user_proc.select_count', 'count')
			}
		end
	end

	#
	# Ожидаем завершения всех потоков. Если все нормально без ошибок, то это
	# и есть результат прохождения теста
	#
	(1..RUN_TEST_THREADS).each do |i|
		threads[i].join
	end

	#
	# Ждём, пока все изменения доедут до копий (в режиме POR при массированных
	# модификациях реплики могу сильно отстать от лидера)
	#
	wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 0
	wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 0
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем создание и запуск трёх инстансов кластера !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
#
# Создаём список инстансов
#
$p = [P01Env.new, P02Env.new, P03Env.new]

#
# Запускаем первый инстанс и проверяем, что он запущен
#
$p[0].start
$p[0].connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Запускаем второй инстанс и проверяем, что он запущен
#
$p[1].start
$p[1].connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p02"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

#
# Запускаем третий инстанс и проверяем, что он запущен
#
$p[2].start
$p[2].connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p03"

	#
	# Проверяем наличие соединения с сервером
	#
	ping
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Создаём шард на инстансе p01, переключаем его в RAFT и добавляем счётчик !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
$p[0].connect_eval do
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём нулевой шард на всех инстансах с таблицей для тестирования
	#
	create_shard 0, "p02", "p03"

	#
	# Ждём, пока шард доедет до копий
	#
	wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 0
	wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 0

	#
	# Вставляем в шард единственную запись со счетчиком, чтобы все потоки
	# конкурировали за доступ к ней
	#
	insert ["count", 0]
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу submit_mode в режиме POR при большом количестве !'
puts '! конкурентных потоков                                             !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
run_test

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Переключаем шард в режим RAFT !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
$p[0].connect_eval do
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Переключаем шард в режим RAFT
	#
	set_mode 0, :RAFT

	#
	# Ждём, пока конфигурация доедет до копий
	#
	wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 0
	wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 0
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 0, "p01"
shard_info_show 0, P02_ADMIN_PORT, 0, "p02"
shard_info_show 0, P03_ADMIN_PORT, 0, "p03"

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу submit_mode в режиме RAFT при большом количестве !'
puts '! конкурентных потоков                                              !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
run_test

#
# Останавливаем работу серверов
#
$p[0].env_eval do
	stop
	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p01 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end

$p[1].env_eval do
	stop
	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p02 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end

$p[2].env_eval do
	stop
	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p03 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint false, false, true
end
