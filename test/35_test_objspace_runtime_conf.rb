#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env'
require 'silverbox-log'

##
# Отключаем определение таблиц в конфигурационном файле
#
class Env < RunEnv
	def config
		super(false)
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверка динамического создания таблиц и индексов !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Создаём шард (0). Поскольку таблиц в конфигурации не задано, то
		# шард создаётся пустым
		#
		create_shard 0

		#
		# Создаём таблицу (0) в шарде (0)
		#
		create_object_space 0, :index => { :type => :HASH, :unique => 1, :field_0 => { :type => :STRING, :index => 0 } }

		#
		# Вставляем две записи в таблицу (0) шарда (0)
		#
		insert ['foo0']
		insert ['bar0']

		#
		# Выбираем записи из таблицы (0) шарда (0)
		#
		# Выборку всегда делаем по всему списку ключей, чтобы гарантировать,
		# что записи правильно распределены по таблицам и шардам
		#
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1'

		#
		# Проверяем, что выборка по индексу (1) не работает
		#
		log_if_raise{ select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :index => 1}

		#
		# Создаём индекс (1) в шарде (0)
		#
		create_index 1, :object_space => 0, :type => :FASTTREE, :unique => 1, :field_0 => { :type => :STRING, :index => 0 , :sort_order => :DESC }
		#
		# И проверяем выборку данных по вновь созданному индексу
		#
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :index => 1

		#
		# Вставляем тестовую запись в таблицу (0) шарда (0)
		#
		insert ['baz0']

		#
		# Проверяем выборку по обоим индексам таблицы (0) шарда (0)
		#
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1'
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :index => 1
	end

	#
	# Подключаемся к серверу
	#
	connect_eval do
		#
		# Проверяем наличие соединения с сервером
		#
		ping

		#
		# Делаем аналогичные проверки для шарда 1, но только вставляем
		# другие записи, чтобы проверить, что шарды не пересекаются
		#
		create_shard 1

		create_object_space 0, :shard => 1, :index => { :type => :HASH, :unique => 1, :field_0 => { :type => :STRING, :index => 0 } }

		insert ['foo1'], :shard => 1
		insert ['bar1'], :shard => 1
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1

		log_if_raise{ select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1, :index => 1 }
		create_index 1, :shard => 1, :object_space => 0, :type => :FASTTREE, :unique => 1, :field_0 => { :type => :STRING, :index => 0 , :sort_order => :DESC }
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1, :index => 1

		insert ['baz1'], :shard => 1
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1, :index => 1
	end

	#
	# Перезапускаем сервер
	#
	restart

	#
	# Подключаемся к серверу
	#
	connect_eval do
		#
		# Проверяем наличие соединения с сервером
		#
		ping

		#
		# Проверяем выборку записей из таблицы (0) шарда (0) по обоим индексам
		#
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1'
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :index => 1

		#
		# Проверяем выборку записей из таблицы (0) шарда (1) по обоим индексам
		#
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1
		select 'foo0', 'bar0', 'baz0', 'foo1', 'bar1', 'baz1', :shard => 1, :index => 1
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
