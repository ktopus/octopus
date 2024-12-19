#!/usr/bin/ruby
#
# Управляющий файл для запуска тестов
#
require 'fileutils'
require 'erb'
require 'stringio'
require 'timeout'

$:.push('test/lib')
require 'options'

#
# Доопределяем метод записи в файл для класса File
#
class File
	def self.save(filename, contents)
		f = File.new(filename, 'w+')
		f.write(contents)

	ensure
		f.close if f
	end
end

#
# Общий список тестов в каталоге
#
tests = Dir.glob("test/*_test_*.rb")

#
# Если задано опция отбора тестов, то отбираем из списка только подходящие
# под заданный шаблон
#
if $options[:match]
	tests = tests.select {|filename| $options[:match].match(filename) }
end

#
# Если тестов нет, то завершаем работу скрипта
#
if tests.length == 0
	puts "No tests were selected"
	exit
end

#
# Сортируем список тестов, чтобы они всегда выполнялись в одном и том же
# порядке
#
tests.sort!

#
# Если задан вывод на консоль, то просто запускаем заданный набор тестов
#
if $options[:stdout] then
	tests.each do |filename|
		print "running #{filename.sub(%r{.*test/},'')}..."
		puts "\n"
		system(filename)
	end

	exit
end

#
# Если вывод на консоль не задан то выполняем запуск тестов с проверкой
# повторяемости результатов
#
tests.each do |filename|
	print "running #{filename.sub(%r{.*test/},'')}..."

	#
	# Запускаем тест и сохраняем его вывод в переменной
	#
	test_output = `#{filename}`

	#
	# Отрезаем от имени файла расширение .rb
	#
	filename.sub!(/\.rb$/, '')
	#
	# Имя файла, в котором должен содержаться референсный вывод
	#
	out = filename + '.out'
	#
	# Если такой файл существует
	#
	if FileTest.readable?(out)
		#
		# Если текущий результат запуска файла не совпадает с референсным
		#
		if File.read(out) != test_output
			#
			# Если задана опция принудительного признания результатов текущего
			# запуска корректными
			#
			if $options[:force_ok]
				puts "ok"
			else
				puts "error"
			end

			#
			# Имя файла, в котором будет сохранён текущий вывод теста
			#
			rej = filename + '.rej'
			#
			# Сохраняем результат работы теста в файле
			#
			File.save(rej, test_output)
			#
			# Если задан вывод различий результата работы теста с референсным
			# результатом
			#
			puts `diff -u #{out} #{rej}` if $options[:diff]
			#
			# Если задана опция принудительного признания результатов текущего
			# запуска корректными, то сохраняем текущий результат запуска
			# теста в референсный файл
			#
			File.save(out, test_output) if $options[:force_ok]

			#
			# Выходим с ошибкой
			#
			exit 1
		#
		# Если текущий вывод теста полностью совпадает с референсным, то
		# выводим ok
		#
		else
			puts "ok"
		end
	#
	# Если референсного файла не существует, то выводим new как результат
	# прогона теста, сохраняем результат в качестве референсного и выводим
	# его на консоль в формате diff
	#
	else
		puts "new"
		File.save(out, test_output)
		puts `diff -u /dev/null #{out}` if $options[:diff]
	end
end
