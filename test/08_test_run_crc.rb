#!/usr/bin/ruby
# coding: utf-8
#
# FIXME: не проходит при сборке с --enable-sanitize из-за проблем запуска с
#        --cat и утечек памяти
#

$: << File.dirname($0) + '/lib'
require 'run_env_box'

##
# Уменьшаем время генерации контрольных сумм, чтобы тест не работал слишком
# долго и практически отключаем генерацию NOP HB, чтобы они не мешались
#
class BoxEnv < RunEnvBox
	def config
		super + <<~EOD
			run_crc_delay = 1.0
			nop_hb_delay  = 3600
		EOD
	end
end

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем генерацию записей run_crc !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
BoxEnv.env_eval do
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
		# Вставляем 33 записи
		#
		33.times do |i|
			insert [i, i + 1, i + 2]
		end

		#
		# Ждём чтобы в журнале появилась запись о контрольной сумме
		#
		wait_for "run_crc in xlog" do
			open('|./octopus --module box --cat 00000000000000000002.xlog 2>/dev/null').each_line.grep(/tag:xlog\/run_crc/).length > 0
		end
	end

	#
	# Останавливаем инстанс и анализируем его окружение
	#
	stop

	#
	# Проверяем наличие записей о контрольных суммах в журнале
	#
	puts 'check run_crc in xlog'
	puts '====================='
	puts `./octopus --cat 00000000000000000002.xlog 2>/dev/null | sed 's/tm:[^ ]* //' | grep 'tag:xlog/run_crc'`
	puts

	#
	# Выводим состояние каталога запуска сервера
	#
	footprint
end
