##
# @file
# @brief Реализация протокола iproto для языка Ruby
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#
require 'socket'
require 'log4r'

include Socket::Constants

IPROTO_PING = 0xff00

##
# Объявляем исключение, в которое будут обёртываться ошибки протокола IProto
#
class IProtoError < RuntimeError
end

#
# Если класс String не определяет метод bytesize, то доопределяем его
#
if not String.instance_methods.member?("bytesize") then
	class String
		def bytesize
			self.size
		end
	end
end

##
# Соединение с сервером, работающим по протоколу IProto и определение
# базовых операций
#
class IProto
	##
	# Глобальный счётчик для синхронизации запросов с ответами для всех
	# объектов класса
	#
	@@sync = 0

	##
	# Конструктор объекта соединения
	#
	def initialize(server, param = {})
		#
		# Если в качестве сервера передано число, то считаем, что задан
		# порт для локального соединения
		#
		if server.is_a? Numeric
			host, port = 0, server
		#
		# Иначе считаем что задан хост и порт, разделённые двоеточием
		#
		else
			host, port = server.split(/:/)
		end

		#
		# Определяем параметры соединения в виде массива
		#
		@end_point = [host, port.to_i]

		#
		# Настраиваем логгер (он может быть только либо типа :log4r либо
		# :stderr)
		#
		if param[:logger] == :log4r
			logger            = Log4r::Logger.new 'iproto'
			logger.level      = Log4r::DEBUG
			logger.outputters = Log4r::Outputter.stderr

			param[:logger]    = logger
		elsif param[:logger] and param[:logger] != :stderr
			raise "Unknown logger: #{param[:logger]}"
		end

		#
		# Если не задано, то устанавливаем признак автоматического
		# восстановления связи при обрыве
		#
		param[:reconnect] = true unless param.has_key?(:reconnect)

		#
		# Преобразуем установленные параметры в соответствующие значения
		# переменных
		#
		# FIXME: нафига так неочевидно делать, не проще ли устанавливать
		#        переменные объекта явно
		#
		[:logger, :reconnect].each do |p|
			instance_variable_set "@#{p}", param[p] if param.has_key? p
		end

		#
		# Запускаем установку соединения
		#
		reconnect
	end

	##
	# Объявляем доступ к переменной соединению только на чтение
	#
	attr_reader :sock

	##
	# Вывод в логгер результата выполнения заданного блока в виде
	# строки
	#
	def debug
		str = "#{@end_point} => " + yield.to_s

		if @logger == :stderr
			STDERR.puts str
		elsif @logger
			@logger.debug str
		end
	end

	##
	# Преобразование заданной последовательности байт в шестнадцатиричный
	# дамп
	#
	def hexdump(string)
		return "nil" if string == nil

		string.unpack('C*').map{ |c| "%02x" % c }.join(' ')
	end

	##
	# Вычисление значения счётчика синхронизации
	#
	def next_sync
		@@sync += 1

		if @@sync > 0xffffffff
			@@sync = 0
		end

		@@sync
	end

	##
	# Выполнение соединения с сервером
	#
	def reconnect
		@sock = TCPSocket.new(*@end_point)
		@sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, true)
	end

	##
	# Закрытие соединения с сервером
	#
	def close
		@sock.close unless @sock.closed
	end

	##
	# Отправка заданного сообщения серверу с ожиданием ответа и его обработкой
	#
	# Сообщение должно представлять собой хэш со следующими полями:
	#     * :code - 4-байтное целое младшие 2 байта которого определяют
	#       код iproto-запроса, а старшие 2 байта - номер шарда, к которому
	#       выполняется запрос;
	#     * :raw - если данное поле определено, то оно представляет собой
	#       заранее упакованные данные запроса;
	#     * :data - если поле :raw не задано, то данное поле представляет
	#       собой неупакованный массив данных;
	#     * :pack - если данное поле задано, то оно представляет собой формат
	#       упаковки данных из поля :data. Если данное поле не задано, то поле
	#       :data упаковывается как набор 32-х разрядных беззнаковых целых.
	#
	def send(message)
		begin
			#
			# Если соединение не установлено, то устанавливаем его
			#
			reconnect if @sock.closed? and @reconnect

			#
			# Код синхронизации для сообщения
			#
			sync = self.next_sync

			#
			# Формируем данные сообщения
			#
			payload = message[:raw] || message[:data].pack(message[:pack] || 'L*')

			#
			# Формируем заголовок сообщения из трёх 32-х разрядных полей:
			#     * :code - в котором упакован 16-ти битный код запроса и
			#       16-ти битный номер шарда;
			#     * размер данных сообщения;
			#     * код синхронизации.
			#
			buf = [message[:code], payload.bytesize, sync].pack('L3')
			#
			# Выводим заголовок в лог
			#
			debug { "send hdr #{buf.unpack('L*').map{ |c| "%010i" % c }.join(' ')}" }

			#
			# Добавляем к заголовку данные
			#
			buf << payload
			#
			# Выводим данные в лог в виде шестнадцатеричного дампа
			#
			debug { "send bdy #{hexdump(payload)}" }

			#
			# Отправляем запрос на сервер
			#
			@sock.write(buf)

			#
			# Читаем заголовок ответа (2 байта кода сообщения + 2 байта номера
			# шарда + 4 байта размера данных ответа + 4 байта кода синхронизации
			# = 12 байт)
			#
			header = @sock.read(12)
			#
			# Если заголовок прочитать не удалось, то выбрасываем исключение
			#
			raise IProtoError, "can't read header" unless header && header.length == 12

			#
			# Распаковываем заголовок в массив 32-битных целых
			#
			header = header.unpack('L3')
			#
			# Выводим заголовок в лог
			#
			debug { "recv hdr #{header.map{ |c| "%010i" % c }.join(' ')}" }

			#
			# Если код синхронизации запроса и ответа не совпали, то это ошибка
			#
			raise IProtoError, "response.sync:#{header[2]} != message.sync:#{sync}" if header[2] != sync

			#
			# Если код ответа не совпал с кодом запроса, то это ошибка
			#
			raise IProtoError, "response.code:#{header[0]} != message.code:#{message[:code]}" if header[0] != message[:code]

			#
			# Читаем данные, размер которых задан в ответе
			#
			data = @sock.read(header[1])
			#
			# Выводим их в виде шестнадцатиричного дампа
			#
			debug { "recv bdy #{hexdump(data)}" }

			#
			# Если размер фактически прочитанных данные не равен размеру, заданному
			# в заголовке ответа, то это ошибка
			#
			raise IProtoError, "can't read body" unless data && data.length == header[1]

			#
			# Возвращаем данные ответа как результат работы метода
			#
			data

		#
		# При любой ошибке закрываем соединение и пробрасываем исключение
		# выше по стеку
		#
		rescue Exception => ex
			@sock.close
			raise ex
		end
	end

	##
	# Отправка сообщения серверу с ожиданием ответа и его обработкой
	#
	def msg(message)
		begin
			#
			# Отправляем сообщение и получаем ответ от сервера
			#
			reply = send message

			#
			# Выполняем предобработку ответа с учётом исходного сообщения
			#
			result = pre_process_reply message, reply

		#
		# При возникновении ошибки
		#
		rescue IProtoError => ex
			#
			# Если это код перенаправления соединения на другой сервер, то
			# выполняем пересоединение к заданному серверу и повторно выполняем
			# запрос
			#
			if ex.to_s =~ /code: 0x4102, message: '([\d.]+):(\d+)/
				@end_point = [$1, $2]
				reconnect
				retry
			#
			# Во всех остальных случаях пробрасываем исключение дальше по стеку
			#
			else
				raise ex
			end
		end

		#
		# Если при вызове метода был задан блок обработки, то передаём результат
		# ему и возвращаем результат обработки ответа блоком
		#
		return yield(result) if block_given?
		#
		# Иначе просто возвращаем результат
		#
		result
	end

	##
	# Проверка наличия соединения с сервером
	#
	# В случае если соединение есть и нормально работает, то возвращаем
	# константу :pong иначе будет выброшено исключение.
	#
	def ping
		send :code => IPROTO_PING, :raw => ''
		:pong
	end

	##
	# Предобработка ответа
	#
	# По умолчанию если для исходного сообщения был задан формат распаковки
	# ответа в поле :unpack, то распаковываем ответ в соответствии с ним, иначе
	# ничего не трогаем и возвращаем данные как есть.
	#
	# Наследники класса могут доопределять данный метод, чтобы реализовывать
	# кастомные обработки ответов.
	#
	def pre_process_reply(message, data)
		if message[:unpack]
			data.unpack(message[:unpack])
		else
			data
		end
	end
end

##
# Класс iproto-соединений с ответами в виде: {код ответа, содержание}
#
# При этом если код ответа отличен от нуля, то это означает, что сервер вернул
# ошибку и содержанием ответа является сообщение об ошибке.
#
class IProtoWithRetCode < IProto
	##
	# Доопределяем метод предобработки ответа
	#
	def pre_process_reply(message, reply)
		#
		# Если ответ не содержит кода ответа, то это ошибка
		#
		raise IProtoError, "too small response" if reply.nil? or reply.bytesize < 4

		#
		# Первые 4 байта ответа - это 32-х рязрядный код, отрезаем его от ответа!
		#
		ret_code = reply.slice!(0, 4).unpack('L')[0]

		#
		# Если код ответа не OK, то преобразуем ответ в исключение
		#
		raise IProtoError, "{code: #{'0x%x' % ret_code}, message: '#{reply}'}" if ret_code != 0

		#
		# Если код ответа OK, то запускаем стандартную процедуру обработки
		# ответа
		#
		super message, reply
	end
end
