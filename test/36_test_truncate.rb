#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Увеличиваем время генерации NOP, чтобы он не мешался
#
class Env < RunEnvBox
	def config
		super(true) + <<~EOD
			nop_hb_delay = 60
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем работу команды truncate !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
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
		# Вставляем пять записей
		#
		keys = []
		5.times  do |i|
			foo = "foo#{i}"
			insert [foo]
			keys << foo
		end

		#
		# Проверяем, что записи вставлены
		#
		select *keys

		#
		# Три раза выполняем truncate (несколько раз, чтобы проверить, что
		# команда корректно выполняется и для пустой и для непустой таблицы)
		#
		truncate
		truncate
		truncate

		#
		# Проверяем, что записей нет
		#
		select *keys
	end

	#
	# Останавливаем работу сервера
	#
	stop

	#
	# Проверяем наличие команды truncate в журнале
	#
	puts `./octopus --cat 00000000000000000002.xlog | grep -i truncate | sed 's/tm:[^ ]* //'`
	puts

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint
end
