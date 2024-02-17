#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Определяем в конфигурации собственный набор тестовых таблиц без использования
# определений таблиц в базовой конфигурации
#
class Env < RunEnv
	def config
		super(false) + <<~EOD
			object_space[0].enabled = 1
			#
			# Первичным ключем является первое поле
			#
			object_space[0].index[0].type   = "TREE"
			object_space[0].index[0].unique = 1
			object_space[0].index[0].key_field[0].fieldno = 0
			object_space[0].index[0].key_field[0].type    = "STR"
			#
			# Второй индекс построен по второму полю
			#
			object_space[0].index[1].type   = "TREE"
			object_space[0].index[1].unique = 0
			object_space[0].index[1].key_field[0].fieldno = 1
			object_space[0].index[1].key_field[0].type    = "STR"
			#
			# Второй индекс построен по третьему полю
			#
			object_space[0].index[2].type   = "TREE"
			object_space[0].index[2].unique = 0
			object_space[0].index[2].key_field[0].fieldno = 2
			object_space[0].index[2].key_field[0].type    = "STR"
			#
			# Третий индекс построен по третьему и второму полю
			#
			object_space[0].index[3].type   = "TREE"
			object_space[0].index[3].unique = 0
			object_space[0].index[3].key_field[0].fieldno = 2
			object_space[0].index[3].key_field[0].type    = "STR"
			object_space[0].index[3].key_field[1].fieldno = 1
			object_space[0].index[3].key_field[1].type    = "STR"
			#
			# Четвертый индекс построен по второму и третьему полю
			#
			object_space[0].index[4].type   = "TREE"
			object_space[0].index[4].unique = 0
			object_space[0].index[4].key_field[0].fieldno = 1
			object_space[0].index[4].key_field[0].type    = "STR"
			object_space[0].index[4].key_field[1].fieldno = 2
			object_space[0].index[4].key_field[1].type    = "STR"
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу неуникальных индексов !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
Env.env_eval do
	#
	# Подключаемся к серверу
	#
	connect_eval do
		#
		# Проверяем наличие соединения с сервером
		#
		ping

		#
		# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
		# будут созданы все таблицы, определённые в конфигурационном файле
		#
		create_shard 0

		#
		# Вставляем три записи с полностью эквивалентными вторым и третьим полями
		#
		3.times {|i| insert [i.to_s, 'x', 'y'] }

		#
		# Проверяем, что все записи вставлены
		#
		select '0', '1', '2'
		#
		# Проверяем, что по индексу 1 можно выбрать только записи со значением 'x'
		#
		select  'x',  :index => 1
		select  'y',  :index => 1
		#
		# Проверяем, что по индексу 2 можно выбрать только записи со значением 'y'
		#
		select  'x',  :index => 2
		select  'y',  :index => 2

		#
		# Проверяем порядок следования полей в индексе 3
		#
		select ['x'], :index => 3
		select ['y'], :index => 3
		select ['x', 'y'], :index => 3
		select ['y', 'x'], :index => 3

		#
		# Проверяем порядок следования полей в индексе 4
		#
		select ['x'], :index => 4
		select ['y'], :index => 4
		select ['x', 'y'], :index => 4
		select ['y', 'x'], :index => 4
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint
end
