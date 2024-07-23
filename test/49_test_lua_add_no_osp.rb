#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Создаём lua-функцию, которая вставляет запись в таблицу
#
class Env < RunEnvBox
	#
	# Добавляем к инициализации окружения создание файла lua
	#
	task :setup => "box_init.lua"

	#
	# Файл lua, который будет автоматически загружаться сервером
	#
	file "box_init.lua" do
		File.write "box_init.lua", <<~EOD
			local box = require 'box'

			user_proc.add = box.wrap(function (shard, n, key, value)
				local r = shard:object_space(n):add({key, value})
				return 0, {r}
			end)
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем реакцию на повторное обращение к таблице после её удаления !'
puts '! из lua-функции                                                       !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
Env.env_eval do
	connect_eval do
		#
		# Проверяем, что сервер запущен
		#
		ping

		#
		# Создаём нулевой шард. При создании нулевого шарда в нём автоматически
		# будут созданы все таблицы, определённые в конфигурационном файле
		#
		create_shard 0

		#
		# Вызываем lua-функцию, добавляющую запись в таблицу, чтобы она
		# закэшировалась в глобальном кэше
		#
		lua 'user_proc.add', '0', 'foo1', 'bar1'

		#
		# Проверяем наличие записей
		#
		select 'foo1', 'foo2', 'foo3'

		#
		# Удаляем таблицу
		#
		drop_object_space 0

		#
		# Снова пытаемся вызвать lua для уже удалённой таблицы
		#
		log_if_raise { lua 'user_proc.add', '0', 'foo2', 'bar2' }

		#
		# Проверяем наличие записей
		#
		log_if_raise { select 'foo1', 'foo2', 'foo3' }

		#
		# Снова создаём таблицу (0)
		#
		create_object_space 0, :index => { :type => :HASH, :unique => 1, :field_0 => { :type => :STRING, :index => 0 } }

		#
		# Вызываем lua-функцию, добавляющую запись в таблицу, чтобы она
		# закэшировалась в глобальном кэше
		#
		lua 'user_proc.add', '0', 'foo3', 'bar3'

		#
		# Проверяем наличие записей
		#
		select 'foo1', 'foo2', 'foo3'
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
