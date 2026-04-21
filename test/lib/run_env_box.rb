##
# @file
# @brief Определяем методы для запуска окружения для выполнения тестов
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#
require 'run_env'
require 'silverbox-log'

##
# Определяем класс, реализующий управление окружением для тестирования
#
# Каждое окружение соответствует одному процессу octopus с собственной
# конфигурацией, рабочим каталогом. Каждое окружение позволяет выполнять
# команды в рамках соединения с данным сервером, а так же его запуск и
# остановку.
#
class RunEnvBox < RunEnv
	##
	# Определение конфигурации инстанса для тестирования
	#
	def config(object_space = true, hostname = "p01")
		cfg = super(hostname)

		#
		# Разрешаем запускать LUA-процедуры в отдельных LUA-thread
		#
		cfg << <<~EOD
			box_lua_exec_use_thread = 1
		EOD

		#
		# Описание конфигурации кластера одинаково на всех инстансах
		#
		# Если тест не требует, то не обязательно запускать все
		# инстансы, достаточно запустить один. Однако в любом случае
		# должен быть задан hostname иначе инстанс не запустится,
		# так как без этого не будет работать управление шардами
		#
		cfg << <<~EOD
			hostname = "#{hostname}"
			peer = [
			{ name = "p01" addr = "127.0.0.1:23013" secondary_port = 23014 feeder_port = 23016 },
			{ name = "p02" addr = "127.0.0.1:23023" secondary_port = 23024 feeder_port = 23026 },
			{ name = "p03" addr = "127.0.0.1:23033" secondary_port = 23034 feeder_port = 23036 }]
		EOD

		#
		# Конфигурация нулевой таблицы нулевого шарда для упрощения
		# тестирования базового функционала
		#
		cfg << <<~EOD  if object_space
			object_space[0].enabled = 1
			object_space[0].index[0].type   = "HASH"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type    = "STR"
		EOD

		#
		# Выводим разделитель, чтобы отличить базовую конфигурацию от
		# конфигурации, специфической для теста
		#
		cfg << <<~EOD
			#
			# Custom box test configuration
			#
		EOD

		cfg
	end

	##
	# Выполнить соединение с запущенным сервером
	#
	def connect(*args)
		wait_for "connect to server" do
			SilverBox.new connect_string, *args
		end
	end
end
