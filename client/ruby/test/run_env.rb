##
# @file
# @brief Определяем методы для запуска окружения для выполнения тестов
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#
require 'erb'
require 'pathname'
require 'yaml'

require 'tinyrake'
require 'octopus'

##
# Доопределяем для класса Pathname оператор добавления нового
# элемента
#
class Pathname
	def <<(arg)
		Pathname.new(self.to_s + arg)
	end
end

#
# Корневой каталог запуска тестов
#
Root = (Pathname.new($0).dirname + '..').realpath

#
# Если опции не определены, то формируем пустой список опций
#
$options ||= {}

##
# Определяем метод вывода в лог
#
def log(*args)
	print *args
end

##
# Выполнить заданный блок кода с выводом в лог в случае возникновения
# исключения в нём
#
def log_if_raise(&block)
	yield

rescue => e
	err = "Failed with: #{e}\n" #FIXME: e.inspect
	err.gsub!('../','')
	err += e.backtrace.reject{|l| l =~ /runtest\.rb/}.join("\n") if $options[:backtrace]
	log err # + "\n"
end

##
# Мультипликатор для времени ожидания
#
# Данный мультипликатор можно менять, чтобы увеличивать или уменьшать все
# ожидания при выполнении теста.
#
$timefactor = 5

##
# Выполнять заданный блок кода, пока не истечёт заданное время или код
# не вернёт положительный результат. Если положительного результата нет
# заданное время, то будет выброшено исключение с заданным текстом
#
def wait_for(reason = "deadline", deadline=5)
	deadline *= $timefactor
	deadline = Time.now + deadline
	while deadline > Time.now do
		begin
			result = yield
			return result if result
		rescue
			#
			# Ошибки выполнения блока пропускаем
			#
		end

		sleep 0.5
	end

	raise reason if reason
end

##
# Получить PID процесса записи журнала на диск
#
def wlog_writer(addr, adm_port)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in brief"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		return info['info']['wlog_writer']
	end
end

##
# Вывод состояния шарда и роли заданного инстанса для заданного шарда
#
# Желательно без необходимости не включать сюда данные, которые могут
# меняться со временем (committed.ssn или подобные), так как они могут
# меняться при изменении задержек в тесте или при параллельной загрузке
# тестировочной машины, что приводит к необоснованным фейлам тестов
#
def shard_info_show(addr, adm_port, shard, instance)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)

		#
		# Если появилась информация по шардам
		#
		found = false
		if info['info']['shards']
			#
			# Проходим по всему списку шардов
			#
			info['info']['shards'].each do |x|
				#
				# Если шард с заданным номером найдет, то выводим по нему
				# информацию
				#
				if x['shard'] == shard
					found = true
					puts "#{instance}['info']['mode'] = #{info['info']['mode']}"
					if x['module']
						puts "#{instance}['info']['shards'][#{shard}]['module'] = #{x['module']}"
					end
					puts "#{instance}['info']['shards'][#{shard}]['state'] = #{x['state']}"
					if x['role']
						puts "#{instance}['info']['shards'][#{shard}]['mode'] = #{x['mode']}"
						puts "#{instance}['info']['shards'][#{shard}]['role'] = #{x['role']}"
						puts "#{instance}['info']['shards'][#{shard}]['term'] = #{x['term']}"
						puts "#{instance}['info']['shards'][#{shard}]['sterm'] = #{x['sterm']}"
						puts "#{instance}['info']['shards'][#{shard}]['peers'] = #{x['peers']}"
					end
					if x['proxy_to']
						puts "#{instance}['info']['shards'][#{shard}]['proxy'] = #{x['proxy']}"
						puts "#{instance}['info']['shards'][#{shard}]['proxy_to'] = #{x['proxy_to']}"
					end
					puts
				end
			end
		end

		#
		# Если заданный шард не найден
		#
		if not found
			puts "#{instance} has no shard:#{shard}"
		end
	end
end

##
# Получить значение committed.ssn для заданного инстанса и шарда
#
def shard_committed_ssn(addr, adm_port, shard)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		if info['info']['shards']
			info['info']['shards'].each do |x|
				if x['shard'] == shard
					if x['state'] == 'VALID'
						return x['committed']['ssn']
					else
						return 0
					end
				end
			end
		end

		return 0
	end
end

##
# Получить значение роли для заданного шарда для заданного инстанса
#
def shard_role(addr, adm_port, shard)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		if info['info']['shards']
			info['info']['shards'].each do |x|
				if x['shard'] == shard
					if x['state'] == 'VALID'
						return x['role']
					else
						return ''
					end
				end
			end
		end

		return ''
	end
end

##
# Получить значение режима для заданного шарда для заданного инстанса
#
def shard_mode(addr, adm_port, shard)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		if info['info']['shards']
			info['info']['shards'].each do |x|
				if x['shard'] == shard
					if x['state'] == 'VALID'
						return x['mode']
					else
						return ''
					end
				end
			end
		end

		return ''
	end
end

##
# Получить значение статуса выполнения длительной операции для заданного
# инстанса
#
def shard_opstate(addr, adm_port, shard)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		if info['info']['shards']
			info['info']['shards'].each do |x|
				if x['shard'] == shard
					if x['state'] == 'VALID'
						return x['opstate']
					else
						return -1
					end
				end
			end
		end

		return -1
	end
end

##
# Получить значение rank
#
def shard_show_rank(addr, adm_port, shard, instance)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "sh in #{shard}"
		s.puts "quit"
		s.flush

		info = YAML.load(s.read)
		puts "#{instance}['rank'] = #{info['info']['rank']}"
		if info['info']['shards']
			info['info']['shards'].each do |x|
				if x['shard'] == shard
					puts "#{instance}['info']['shards'][#{shard}]['rank'] = #{x['rank']}"
				end
			end
		end
	end
end

##
# Подождать, пока копия saddr:sadm_port синхронизируется с мастером
# maddr:madm_port по шарду номер sid
#
def wait_for_sync(maddr, madm_port, saddr, sadm_port, sid)
	master_committed_ssn = shard_committed_ssn(maddr, madm_port, sid)
	wait_for "slave committed_ssn >= #{master_committed_ssn}" do
		if master_committed_ssn > 0
			shard_committed_ssn(saddr, sadm_port, sid) >= master_committed_ssn
		end
	end
end

##
# Ожидание завершения длительной операции
#
def wait_for_opstate(addr, adm_port, shard, value)
	wait_for "long operation done" do
		opstate = shard_opstate(addr, adm_port, shard)
		if opstate == value
			opstate
		end
	end
end

##
# Перезагрузить конфигурацию на инстансе
#
def reload_config(addr, adm_port, instance)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "reload conf"
		s.puts "quit"
		s.flush

		puts "#{instance} configuration reload"
		puts s.read
		puts
	end
end

##
# Вывести статистику
#
def show_stats(addr, adm_port, instance)
	TCPSocket.open(addr, adm_port) do |s|
		s.puts "show stat"
		s.puts "quit"
		s.flush

		puts "#{instance} show stat"
		puts s.read
		puts
	end
end

##
# Определяем класс, реализующий управление окружением для тестирования
#
# Каждое окружение соответствует одному процессу octopus с собственной
# конфигурацией, рабочим каталогом. Каждое окружение позволяет выполнять
# команды в рамках соединения с данным сервером, а так же его запуск и
# остановку.
#
class RunEnv < TinyRakeEmbed
	include Process
	include FileTest
	include FileUtils

	##
	# Доступ к pid'у процесса сервера octopus
	#
	attr_reader :pid
	attr_reader :hostname

	ConfigFile = "octopus.cfg"
	PidFile    = "octopus.pid"
	LogFile    = "octopus.log"
	Binary     = Root + "../../octopus"

	##
	# Конструктор окружения
	#
	def initialize
		#
		# Параметры запуска сервера по умолчанию
		#
		@primary_port         ||= 23013
		@secondary_port       ||= 23014
		@admin_port           ||= 23015
		@wal_feeder_bind_port ||= 23016

		#
		# Определяем дополнительный суффикс для каталога запуска сервера
		# если он не задан. Предполагается, что данная переменная будет
		# определяться в классах, наследниках данного, для формирования
		# отдельных окружений при необходимости параллельного запуска
		# нескольких серверов
		#
		@test_root_suffix ||= ''

		#
		# Путь к корневому каталогу в стандартном формате. Так же как и
		# суффикс может быть задан в классе наследнике и тогда именно он
		# будет использоваться как корневой каталог запуска сервера
		#
		@test_root ||= test_root

		#
		# Если задана коррекция портов, то выполняем её
		#
		if @port_offset then
			@primary_port         += @port_offset
			@secondary_port       += @port_offset
			@admin_port           += @port_offset
			@wal_feeder_bind_port += @port_offset
		end

		#
		# Полная очистка каталога запуска сервера
		#
		rm_rf   @test_root
		mkdir_p @test_root

		#
		# Проверяем наличие каталога
		#
		@test_root = @test_root.realpath

		#
		# Регистрируем принудительную остановку сервера при завершении
		# программы
		#
		at_exit do self.stop end

		#
		# Конструктор базового класса
		#
		super
	end

	##
	# Каталог для запуска сервера
	#
	def test_root
		Pathname.new("test/var#@test_root_suffix")
	end

	##
	# Соединение с сервером
	#
	def connect_string
		"0:#{@primary_port}"
	end

	##
	# Определение конфигурации инстанса для тестирования
	#
	# Конфигурацию определяем в коде, а не в виде отдельных файлов для того,
	# чтобы:
	#    * все тесты полностью определялись только своим исходным кодом
	#    * обеспечить возможность добавлять нужные параметры для каждого теста
	#    * было проще каждый раз заново формировать среду выполнения теста
	#
	# Если необходимо добавить какие-то параметры конфигурации то следует
	# переопределить данный метод и добавить к формируемой им строке нужные
	# данные
	#
	def config(hostname = "p01")
		#
		# Запоминаем чтобы упростить инициализации имени соединения
		#
		@hostname ||= hostname

		cfg = ""

		#
		# Базовые параметры конфигурации
		#
		cfg << <<~EOD
			pid_file = "#{PidFile}"
			slab_alloc_arena = 0.1
			log_level = 7
			log_no_volatile = 1
			log_io_octopus_version = 0
			primary_port = #@primary_port
			secondary_port = #@secondary_port
			admin_port = #@admin_port
			wal_feeder_bind_port = #@wal_feeder_bind_port
			iproto_ptype = 1
			wal_feeder_spawn = 1
			wal_fsync_delay = 0
			nop_hb_delay = 5
			rows_per_wal = 5000
			coredump = 0.1
			seed = "0b"
		EOD

		#
		# Если не задан запуск под valgrind, то выводим лог сервера в файл
		#
		cfg << <<~EOD if not $options[:valgrind]
			logger = "exec cat - >> octopus.log"
		EOD

		#
		# Выводим разделитель, чтобы отличить базовую конфигурацию от
		# конфигурации, специфической для теста
		#
		cfg << <<~EOD
			#
			# Custom test configuration
			#
		EOD

		cfg
	end

	##
	# Переход в каталог запуска сервера и выполнение заданного блока
	#
	def cd(&block)
		FileUtils.cd @test_root, &block
	end

	##
	# Сохраняем в конфигурационном файле сформированную вызовом метода config
	# конфигурацию
	#
	file ConfigFile do
		File.open(ConfigFile, "w+") do |io|
			io.write config
		end
	end

	##
	# Задача начальной настройки окружения запуска сервера. Выполняется если
	# отсутствует конфигурационный файл
	#
	task :setup => ConfigFile do
		ln_s Binary, "octopus"
		ln_s Root + "../../.gdbinit", ".gdbinit"
		ln_s Root + "../../.gdb_history", ".gdb_history"

		#
		# Если не задан пропуск начальной инициализации журнала, то выполняем
		# её
		#
		if not @skip_init and not readable? "00000000000000000001.snap"
			waitpid(octopus ['--init-storage'], :out => "/dev/null", :err => "/dev/null")
		end

		#
		# Если сформировался файл лога инициализации, то сохраняем его в
		# отдельном файле для упрощения последующего анализа
		#
		if readable? LogFile
			mv LogFile, LogFile + ".init"
		end
	end

	##
	# Запустить дебаггер с заданным core-файлом и набором команд
	#
	def gdb_if_core
		return unless $stdin.tty? && $stdout.tty?

		#
		# Если после запуска сервера остался core-файл
		#
		if FileTest.readable? "core"
			STDERR.puts "\nLast 20 lines from log\n-------\n"
			system *%w[tail -n20 octopus.log]

			STDERR.puts "\n-------\n"
			STDERR.puts "\n\nCore found. starting gdb."
			#
			# Запускаем gdb в отдельном процессе с автоматическим запуском
			# набора команд из .gdbinit с записью вывода в .gdbhistory
			#
			system *%w[gdb --quiet octopus core]
		end
	end

	##
	# Запуск сервера octopus в сформированном окружении
	#
	def octopus(args, param = {})
		pid = fork
		if pid
			return pid
		end

		#
		# Устанавливаем группу запуска сервера
		#
		Process.setpgid($$, 0)
		#
		# Команда запуска сервера
		#
		argv = ['./octopus', '-c', ConfigFile, *args]

		#
		# Если задан запуск под valgrind
		#
		if $options[:valgrind]
			#
			# При запуске под valgrind увеличиваем время ожидания
			#
			$timefactor = 40

			#
			# В начало строки запуска добавляем вызов программы valgrind с
			# параметрами
			#
			argv.unshift('valgrind', '-q',
							"--trace-children=yes",
							"--suppressions=#{Root + '../../scripts/valgrind.supp'}",
							"--suppressions=#{Root + '../../third_party/luajit/src/lj.supp'}")
		end

		#
		# Запускаем сервер
		#
		exec *argv, param
	end

	##
	# Ротирование логов для того, чтобы каждый запуск сервера в прежнем
	# окружении выполнялся с записью лога в новый файл для упрощения
	# анализа результатов запуска
	#
	def rotate_logs
		#
		# Вычисляем свободный номер для переименования логов в возрастающем
		# порядке
		#
		i = 0
		while readable? "#{LogFile}.#{i}" do
			i += 1
		end

		#
		# Перименовываем имеющийся лог файл под новым номером
		#
		mv LogFile, "#{LogFile}.#{i}" if readable? LogFile
	end

	##
	# Запуск сервера
	#
	def start
		#
		# Переходим в каталог запуска сервера и выполняем заданный набор
		# команд
		#
		cd do
			#
			# Если необходимо, то выполняем начальную настройку каталога
			# запуска сервера
			#
			invoke :start
			#
			# Если необходимо, то переименовываем последний лог запуска
			# сервера
			#
			rotate_logs

			#
			# Запускаем сервер
			#
			pid = octopus []

			#
			# Дожидаемся запуска сервера
			#
			begin
				#
				# Ждём появления в логе заданной фразы
				#
				wait_for "server start" do
					#
					# Проверяем, что сервер всё ещё работает
					#
					return if waitpid pid, WNOHANG

					#
					# Проверяем переход инстанса в рабочий режим
					#
					File.read(LogFile).match(/global initialization done/)
				end

				#
				# Запоминаем идентификатор процесса сервера
				#
				@pid = pid

			#
			# При ошибке пытаемся запустить дебаггер
			#
			rescue
				gdb_if_core
				raise
			end
		end
	end

	##
	# Можно использовать как start, так и start_server
	#
	alias :start_server :start

	##
	# Остановка сервера
	#
	def stop
		#
		# Если сервер не запущен, то ничего не делаем
		#
		return unless @pid

		#
		# Если сервер ещё работает
		#
		if not waitpid @pid, WNOHANG
			#
			# Отправляем серверу сигнал о завершении
			#
			kill("INT", @pid)

			#
			# Переходим в каталог запуска сервера
			#
			cd do
				#
				# Ждём, пока не пропадёт pid-файл сервера, что означает, что
				# сервер корректно остановился
				#
				wait_for nil do
					not readable? PidFile
				end

				#
				# Если pid-файл ещё доступен, то считаем, что сервер ещё не
				# остановился. Пытаемся его просто прибить
				#
				if readable? PidFile
					STDERR.puts "killing hang server pid #@pid"
					kill("KILL", @pid)
				end
			end

			waitpid @pid
		else
			STDERR.puts "server prematurely exit"
		end

		#
		# Сбрасываем pid запущенного сервера
		#
		@pid = nil
		#
		# Запускаем дебаггер если обнаружен core-файл
		#
		cd do
			gdb_if_core
		end

		if $?.signaled? and $?.termsig != Signal.list['INT'] then
			raise "#{File.basename Binary} exited on uncaught signal #{$?.termsig}"
		end
	end

	##
	# Можно использовать как stop так и stop_server
	#
	alias :stop_server :stop

	##
	# Перезапуск сервера
	#
	def restart
		stop
		start
	end

	##
	# Сброс снапшота с ожиданием его создания
	#
	def snapshot
		raise "no server running" unless @pid

		snapcount = Dir.glob("*.snap").count
		Process.kill('USR1', @pid)
		wait_for "wait for snapshot" do
			Dir.glob("*.snap").count > snapcount
		end
	end

	##
	# Задача :start заключается в выполнении задачи :setup
	#
	task :start => [:setup]
	##
	# Задача :stop выполняется всегда
	#
	task :stop

	##
	# Выполнить соединение с запущенным сервером
	#
	def connect(*args)
		wait_for "connect to server" do
			Octopus.new connect_string, *args
		end
	end

	##
	# Выполнить заданный блок в контексте уже ранее инициализированного
	# окружения
	#
	def env_eval(&block)
		cd do
			return self.instance_exec self, &block
		end
	end

	##
	# Выполнить заданный блок в контексте заново инициализированного
	# окружения. Данное окружение передаётся в блок в качестве параметра
	#
	def self.env_eval(&block)
		raise unless block_given?

		#
		# Инициализируем новое окружение
		#
		env = new
		#
		# Запускаем выполнение блока в контексте нового окружения
		#
		env.instance_eval do
			cd do
				begin
					return instance_exec env, &block
				ensure
					stop
				end
			end
		end
	end

	##
	# Выполнить заданный блок в контексте установленного с сервером
	# соединения
	#
	def connect_eval(&block)
		raise unless block_given?

		#
		# Если сервер ещё не запущен, то запускаем его
		#
		start unless @pid
		#
		# Выполняем соединение с ним и запускаем выполнение блока в
		# контексте выполненного соединения
		#
		cd do
			return connect.instance_exec self, &block
		end
	end

	##
	# Выполнить заданный блок в контексте установленного с сервером
	# соединения с полной предварительной переинициализацией окружения
	# запуска сервера. Данное окружение передаётся в блок в качестве
	# параметра
	#
	def self.connect_eval(&block)
		raise unless block_given?

		env = new
		env.instance_eval do
			begin
				start
				cd do
					return connect.instance_exec env, &block
				end
			ensure
				stop
			end
		end
	end

	##
	# Вывести текущее состояние каталога запуска сервера
	#
	def footprint0(snaps = true, xlogs = true, pids = true)
		#
		# Выводим отсортированный список файлов снапшотов
		#
		if snaps
			puts 'List of snaps'
			puts '============='
			puts Dir.glob("*.snap*").sort + ["\n"]
		end
		#
		# Выводим отсортированный список файлов журналов
		#
		if xlogs
			puts 'List of xlogs'
			puts '============='
			puts Dir.glob("*.xlog*").sort + ["\n"]
		end
		#
		# Выводим отсортированный список pid-файлов
		#
		if pids
			puts 'List of pids'
			puts '============'
			puts Dir.glob("*.pid*").sort + ["\n"]
		end
	end

	##
	# Вывести ошибки из лога
	#
	def footprint1
		#
		# Выводим ошибки из лога сервера, если они есть с приведением их
		# к максимально независимому от времени запуска виду
		#
		# Ошибки вида connection refused исключаем, так как они постоянно
		# возникают при остановке сервисов в многоинстансных конфигурациях
		#
		puts 'Errors in octopus.log'
		puts '====================='
		puts `grep '[EF]>' octopus.log | grep -v 'Connection refused' | grep -v 'Connection reset by peer' | sed 's/^[^ ]\\+ [^ ]\\+ [0-9]\\+/---/;s/\\([^ ]\\+\\) \\([_.0-9a-zA-Z]\\+\\):[0-9]\\+ /\\1 \\2:--- /' | sed 's/peer:[^ ]\\+/peer:---/' | sed 's/\\([A-Za-z0-9_\\/.-]\\+\\.\\(m\\|c\\|h\\|cc\\)\\)\\[[0-9]\\+\\]/\\1[...]/g'`
		puts
	end

	##
	# Вывести полное текущее состояние каталога запуска сервера
	#
	def footprint(snaps = true, xlogs = true, pids = true)
		#
		# Выводим состояние каталога
		#
		footprint0(snaps, xlogs, pids)

		#
		# Выводим ошибки из лога
		#
		footprint1
	end
end
