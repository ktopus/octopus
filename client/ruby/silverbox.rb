##
# @file
# @brief Реализация запросов к серверу Octopus с модулем Box
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#
$:.push('../../client/ruby')
require 'iproto'
require 'octopus'

##
# Для того, чтобы отличить 32-х разрядные целые от 64-х разрядных реализован
# данный враппер. Принято следующее соглашение - если число представлено как
# Integer, то оно упаковывается как 32-х разрядное целое, а если как данный
# тип (Quad), то оно упаковывается как 64-х разрядное целое
#
# FIXME: есть ли лучший способ решения данной задачи?
#
class Quad
	def initialize(i)
		@__value = i
	end

	def to_i
		@__value
	end
end

##
# Функция для упрощения преобразования типа Integer в тип Quad
#
def q(i)
	Quad.new(i)
end

##
# Класс, реализующий запросы к модулю Box
#
class SilverBox < Octopus
	##
	# Флаг возврата записей в результате
	#
	BOX_RETURN_TUPLE = 0x01

	##
	# Версия описания индекса
	#
	BOX_INDEX_VERSION = 0x10

	##
	# Коды запросов для операций над данными
	#
	BOX_OP_INSERT              = 13
	BOX_OP_SELECT              = 17
	BOX_OP_UPDATE_FIELDS       = 19
	BOX_OP_DELETE_1_3          = 20
	BOX_OP_EXEC_LUA            = 22
	BOX_OP_EXEC_LUA_RO         = 23
	BOX_OP_CREATE_OBJECT_SPACE = 240
	BOX_OP_CREATE_INDEX        = 241
	BOX_OP_DROP_OBJECT_SPACE   = 242
	BOX_OP_DROP_INDEX          = 243
	BOX_OP_TRUNCATE            = 244

	##
	# Конструктор класса
	#
	def initialize(host = '0:33013', param = {})
		@object_space = param[:object_space] || 0

		super(host, param)
	end

	##
	# Создать шард с модулем Box в качестве объекта состояния
	#
	def create_shard(shard, *peers)
		super(shard, :RAFT, "Box", *peers)
	end

	##
	# Таблица по умолчанию для выполнения запросов к данным
	#
	attr_accessor :object_space

	##
	# Вернуть заданное значение, упакованное для передачи в запросе в виде
	# строки байт
	#
	def pack_field(value)
		case value
			when Quad
				[8, value.to_i].pack('wQ')
			when Integer
				[4, value].pack('wL')
			when String
				fail "string too long" if value.bytesize > (1024*1024)
				[value.bytesize, value].pack('wa*')
			else
				fail "unsupported field class #{value.class}"
		end
	end

	##
	# Вернуть ключ или набор ключей, упакованный для передачи в запросе в
	# виде строки байт
	#
	def pack_key(key)
		if key.is_a? Array
			result = ""
			result << [key.length].pack("L")
			key.each do |subkey|
				result << pack_field(subkey)
			end
			result
		else
			[1].pack("L") + pack_field(key)
		end
	end

	##
	# Упрощённая реализация perl'ового pack("w/a*")
	#
	def pack(values, pattern)
		raw = []
		pattern.split(/\s+/).each do |fmt|
			fail "not enough values given" unless values[0]

			case fmt
				when 'l', 'L', 'a*', 'C'
					raw << [values.shift].pack(fmt)
				when /^(L|w)\/$/
					raw << [values[0].length].pack($1)
				when 'field'
					raw << pack_field(values.shift)
				when 'field*'
					values.shift.each {|x| raw << pack_field(x) }
				when 'key'
					raw << pack_key(values.shift)
				when 'key*'
					values.shift.each { |x| raw << pack_key(x) }
				else
					fail "unknown pack format: '#{fmt}'"
			end
		end
		raw.join ''
	end

	##
	# Распаковать поле из последовательности байт с удалением его из исходной
	# последовательности
	#
	# FIXME: есть ли лучший способ эмулировать perl'овый unpack("w/a") ?
	#
	def unpack_field!(data)
		#
		# Извлекаем размер поля данных, упакованный в формате BER
		#
		fsize = data.unpack('w')[0]
		#
		# Удаляем из массива данных извлечённый размер (повторная упаковка
		# нужна, чтобы вычислить размер удаляемого блока данных)
		#
		data.slice!(0 .. [fsize].pack('w').bytesize - 1)
		#
		# Удаляем из данных извлечённое поле и возвращаем его значение
		#
		if fsize > 0
			return data.slice!(0 .. fsize - 1)
		else
			return ''
		end
	end

	##
	# Распаковать запись из последовательности байт в массив значений с
	# удалением её из последовательности байт
	#
	def unpack_tuple!(data)
		tuple = []
		byte_size, cardinality = data.slice!(0 .. 7).unpack("LL")
		tuple_data = data.slice!(0 .. byte_size - 1)
		cardinality.times do
			tuple << unpack_field!(tuple_data)
		end
		tuple
	end

	##
	# Распаковать ответ в список записей
	#
	def unpack_reply!(reply, param)
		#
		# Число записей, затронутых запросом (возвращается в виде 32-х битного
		# числа)
		#
		tuples_affected = reply.slice!(0 .. 3).unpack('L')[0]

		#
		# Если это ответ, который возвращает записи (например на запрос select)
		# и задана их распаковка, то извлекаем их в массив записей и возвращаем
		# его
		#
		if tuples_affected && param[:return_tuple]
			tuples = []
			tuples_affected.times do
				tuples << unpack_tuple!(reply)
			end
			tuples
		#
		# Иначе если это ответа, возвращающий записи, но распаковка не задана,
		# то просто печатаем число записей в ответе
		#
		elsif tuples_affected
			tuples_affected
		#
		# Иначе просто печатаем, что записей в ответе нет
		#
		else
			:none
		end
	end

	#
	# Скрываем от использования часть методов
	#
	private :pack_field, :pack_key, :pack
	private :unpack_field!, :unpack_tuple!, :unpack_reply!

	##
	# Вставить запись в таблицу
	#
	def insert(tuple, param = {})
		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Набор флагов запроса
		#
		flags = 0
		#
		# Если задан возврат вставленных записей как результата операции, то
		# устанавливаем соответствующий флаг запроса
		#
		flags |= BOX_RETURN_TUPLE if param[:return_tuple]

		#
		# Если исходная запись является целым числом, то преобразуем его в
		# массив
		#
		tuple = [tuple] if tuple.is_a?(Integer)

		#
		# Упаковываем данные запроса
		#
		raw = pack([object_space, flags, tuple], 'L L L/ field*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_INSERT, :shard => shard, :raw => raw

		#
		# Распаковываем и возвращаем ответ
		#
		unpack_reply!(reply, param)
	end

	##
	# Удалить запись из таблицы по значению ключа
	#
	def delete(key, param = {})
		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = pack([object_space, key], 'L key')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_DELETE_1_3, :shard => shard, :raw => raw

		#
		# Распаковываем и возвращаем число удалённых записей
		#
		reply.unpack('L')[0]
	end

	##
	# Запросить записи с заданным набором ключей
	#
	def select(*keys)
		#
		# Если последним аргументом функции является хэш, то это список
		# параметров запроса
		#
		param = keys[-1].is_a?(Hash) ? keys.pop : {}
		#
		# Если после удаления из списка аргументов параметров запроса не
		# осталось ни одного ключа, то ничего не делаем
		#
		return [] if keys.length == 0

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0
		#
		# Если смещение не задано
		#
		offset = param[:offset] || 0
		#
		# Если ограничение на число записей не задано, то задаём максимально
		# возможное
		#
		limit = param[:limit] || 4294967295
		#
		# Если не задан используемый индекс, то используем первичный ключ
		#
		index = param[:index] || 0

		#
		# Упаковываем данные запроса
		#
		raw = pack([object_space, index, offset, limit, keys], 'L L L L L/ key*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_SELECT, :shard => shard, :raw => raw

		#
		# Распаковываем присланные записи в массив
		#
		unpack_reply!(reply, :return_tuple => true)
	end

	##
	# Выполнить заданный набор операций по обновлению полей записей
	#
	def update_fields(key, *ops)
		#
		# Если последним аргументом является хэш, то это список параметров
		# запроса
		#
		param = ops[-1].is_a?(Hash) ? ops.pop : {}

		#
		# Если после удаления из списка аргументов параметров запроса не
		# осталось ни одной операции, то ничего не делаем
		#
		return [] if ops.length == 0

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Набор флагов запроса
		#
		flags = 0
		#
		# Если задан возврат вставленных записей как результата операции, то
		# устанавливаем соответствующий флаг запроса
		#
		flags |= BOX_RETURN_TUPLE if param[:return_tuple]

		#
		# Ассоциативный массив для преобразования типа операции из символьной
		# константы в код операции
		#
		ar = {
				:set    => 0,
				:add    => 1,
				:and    => 2,
				:xor    => 3,
				:or     => 4,
				:splice => 5,
				:delete => 6,
				:insert => 7
		}

		#
		# Упаковываем заданный набор операций во внутреннее представление
		#
		ops.map! do |op|
			#
			# Каждая операция в списке должна быть массивом из трёх полей:
			#     0 - индекс поля записи к которому применяется операция;
			#     1 - код операции
			#     2..4 - дополнительные данные операции (например для операции
			#         :set будет задан только элемент массива с индексом 2 и это
			#         будет новое значение заданного поля)
			#
			fail "op must be Array" unless op.is_a? Array

			#
			# В зависимости от типа операции
			#
			case op[1]
				when :set, :add, :and, :or, :xor
					op = [op[0], ar[op[1]], pack_field(op[2])].pack("LCa*")

				when :splice
					op = [op[0], ar[op[1]], pack_field([4, op[2], 4, op[3], pack_field(op[4])].pack("wLwLa*"))].pack("LCa*")

				when :delete
					op = [op[0], ar[op[1]], pack_field("")].pack("LCa*")

				when :insert
					op = [op[0], ar[op[1]], pack_field(op[2])].pack("LCa*")

				else
					fail "unsupported op: '#{op[1]}'"
			end
		end

		#
		# Упаковываем данные запроса
		#
		raw = pack([object_space, flags, key, ops.length, ops.join('')], 'L L key L a*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_UPDATE_FIELDS, :shard => shard, :raw => raw

		#
		# Распаковываем ответ в зависимости от заданных параметров
		#
		unpack_reply!(reply, param)
	end

	##
	# Выполнить заданную функцию LUA на сервере
	#
	def lua(func_name, *args)
		#
		# Если последним аргументом является хэш, то это список параметров
		# запроса
		#
		param = args[-1].is_a?(Hash) ? args.pop : {}
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0
		#
		# Должна ли функция возвращать записи (по умолчанию --- да)
		#
		return_tuple = if param.has_key?(:return_tuple) then param[:return_tuple] else true end

		#
		# Упаковываем данные запроса
		#
		raw = pack([0, func_name, args], 'L field L/ field*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_EXEC_LUA, :shard => shard, :raw => raw

		#
		# Распаковываем ответ, который должен представлять собой набор записей
		# в любом случае
		#
		unpack_reply!(reply, :return_tuple => return_tuple)
	end

	##
	# Выполнить заданную функцию LUA в режиме RO на сервере
	#
	def lua_ro(func_name, *args)
		#
		# Если последним аргументом является хэш, то это список параметров
		# запроса
		#
		param = args[-1].is_a?(Hash) ? args.pop : {}
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0
		#
		# Должна ли функция возвращать записи (по умолчанию --- да)
		#
		return_tuple = if param.has_key?(:return_tuple) then param[:return_tuple] else true end

		#
		# Упаковываем данные запроса
		#
		raw = pack([0, func_name, args], 'L field L/ field*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_EXEC_LUA_RO, :shard => shard, :raw => raw

		#
		# Распаковываем ответ, который должен представлять собой набор записей
		# в любом случае
		#
		unpack_reply!(reply, :return_tuple => return_tuple)
	end

	##
	# Упаковка конфигурации индекса в последовательность байт
	#
	def pack_index_conf(conf)
		#
		# Выбираем из конфигурации описания полей индекса, упорядочиваем их
		# по возрастанию индекса поля и преобразуем их в массив описания полей
		#
		field_descr = []
		conf.select {|key| key.match /^field_\d+$/}.sort.each do |key, field|
			field_descr <<
				case field[:index]
					when 0..255 then field[:index]
					else fail "invalid field :index (#{key})"
				end

			field_descr <<
				case field[:sort_order]
					when nil, :ASC then 1
					when :DESC then -1
					else fail "invalid field :sort_order (#{key})"
				end

			field_descr <<
				case field[:type]
					when :UNUM16 then 1
					when :SNUM16 then 2
					when :UNUM32 then 3
					when :SNUM32 then 4
					when :UNUM64 then 5
					when :SNUM64 then 6
					when :STRING then 7
					when :UNUM8 then 8
					when :SNUM8 then 9
					else fail "invalid field :type (#{key})"
				end
		end

		cardinalty = field_descr.length/3
		fail "cardinality invalid" if cardinalty < 1 or cardinalty > 8

		descr = [BOX_INDEX_VERSION, cardinalty]
		descr <<
			case conf[:type]
				when nil, :HASH then 0
				when :NUMHASH then 1
				when :SPTREE then 2
				when :FASTTREE then 3
				when :COMPACTTREE then 4
				when :POSTREE then 5
				when :PHASH then 6
				else fail ":type invalid"
			end
		descr <<
			case conf[:unique]
				when 0, false, nil then 0
				when 1, true then 1
				else fail ":unique invalid"
			end

		descr += field_descr
	end

	##
	# Создать таблицу с заданной конфигурацией
	#
	def create_object_space(n, conf)
		#
		# Конфигурация таблицы должна содержать описание первичного индекса
		#
		fail ":index missing" unless conf[:index]

		#
		# Количество полей таблицы
		#
		cardinalty = conf[:cardinalty] || 0

		#
		# Набор флагов запроса
		#
		flags = 0
		flags |= 1 unless conf[:no_snap]
		flags |= 2 unless conf[:no_wal]

		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = conf[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = [n, flags, cardinalty, *pack_index_conf(conf[:index])].pack("LLC*")

		#
		# Отправляем запрос на сервер и дожидаемся ответа, который игнорируем
		#
		msg :code => BOX_OP_CREATE_OBJECT_SPACE, :shard => shard, :raw => raw

		#
		# Если в процессе выполнения запроса не возникло исключений, то
		# команда выполнена успешно
		#
		:success
	end

	##
	# Создать дополнительный индекс для заданной таблицы
	#
	def create_index(i, index_conf)
		#
		# Набор флагов запроса
		#
		flags = 0

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = index_conf[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = index_conf[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = [object_space, flags, i, *pack_index_conf(index_conf)].pack("LLCC*")

		#
		# Отправляем запрос на сервер и дожидаемся ответа, который игнорируем
		#
		msg :code => BOX_OP_CREATE_INDEX, :shard => shard, :raw => raw

		#
		# Если в процессе выполнения запроса не возникло исключений, то
		# команда выполнена успешно
		#
		:success
	end

	##
	# Удалить заданную таблицу
	#
	def drop_object_space(n, param = {})
		#
		# Набор флагов запроса
		#
		flags = 0

		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = [n, flags].pack("LL")

		#
		# Отправляем запрос на сервер и дожидаемся ответа, который игнорируем
		#
		msg :code => BOX_OP_DROP_OBJECT_SPACE, :shard => shard, :raw => raw

		#
		# Если в процессе выполнения запроса не возникло исключений, то
		# команда выполнена успешно
		#
		:success
	end

	##
	# Удалить заданный индекс
	#
	def drop_index(i, param = {})
		#
		# Набор флагов запроса
		#
		flags = 0

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = [object_space, flags, i].pack("LLC")

		#
		# Отправляем запрос на сервер и дожидаемся ответа, который игнорируем
		#
		msg :code => BOX_OP_DROP_INDEX, :shard => shard, :raw => raw

		#
		# Если в процессе выполнения запроса не возникло исключений, то
		# команда выполнена успешно
		#
		:success
	end

	##
	# Удалить все данные из заданной таблицы
	#
	def truncate(param = {})
		#
		# Набор флагов запроса
		#
		flags = 0

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Упаковываем данные запроса
		#
		raw = [object_space, flags].pack("LL")

		#
		# Отправляем запрос на сервер и дожидаемся ответа, который игнорируем
		#
		msg :code => BOX_OP_TRUNCATE, :shard => shard, :raw => raw

		#
		# Если в процессе выполнения запроса не возникло исключений, то
		# команда выполнена успешно
		#
		:success
	end

	##
	# Получить список всех первичных ключей заданной таблицы
	#
	def pks(*args)
		#
		# Если последним аргументом является хэш, то это список параметров
		# запроса
		#
		param = args[-1].is_a?(Hash) ? args.pop : {}

		#
		# Если таблица не задана, то используем таблицу по умолчанию
		#
		object_space = param[:object_space] || @object_space
		#
		# Если шард не задан, то используем нулевой шард
		#
		shard = param[:shard] || 0

		#
		# Имя LUA-процедуры, которая выполняет сбор всех первичных ключей
		# для заданной таблицы
		#
		func_name = 'user_proc.get_all_pkeys'

		#
		# Добавляем в начало списка аргументов функции номер таблицы в виде
		# строки
		#
		args.unshift object_space.to_s

		#
		# Упаковываем данные запроса
		#
		raw = pack([0, func_name, args], 'L field L/ field*')

		#
		# Отправляем запрос на сервер и дожидаемся ответа
		#
		reply = msg :code => BOX_OP_EXEC_LUA_RO, :shard => shard, :raw => raw

		#
		# Извлекаем из ответа число ключей
		#
		count = reply.slice!(0 .. 3).unpack('L')[0]

		#
		# Распаковываем ключи из ответа в массив (или массив массивов если
		# число полей ключа больше 1)
		#
		pks = []
		count.times do
			#
			# Извлекаем из ответа размер области данных и число полей
			#
			bsize, cardinality = reply.slice!(0 .. 7).unpack ("LL")
			#
			# Извлекаем данные ключа
			#
			kdata = reply.slice!(0 .. bsize - 1)

			#
			# Если ключ состоит только из одного поля то его и помещаем
			# в результат
			#
			if cardinality == 1 then
				pks << unpack_field!(kdata)
			#
			# Иначе собираем все поля ключа в массив и уже его помещаем
			# в результат
			#
			else
				key = []
				cardinality.times do
					key << unpack_field!(kdata)
				end
				pks << key
			end
		end

		#
		# Возвращаем список ключей как результат работы метода
		#
		pks
	end
end
