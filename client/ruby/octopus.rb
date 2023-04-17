##
# @file
# @brief Реализация запросов управления шардами к серверу Octopus
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#
require 'iproto'

##
# Класс общего управления шардами octopus
#
class Octopus < IProtoWithRetCode
	##
	# Коды запросов управления шардами
	#
	MSG_SHARD_ALTER       = 0xff02
	MSG_SHARD_RT          = 0xff04
	MSG_SHARD_CREATE      = 0xff05
	MSG_SHARD_ALTER_FORCE = 0xff07

	##
	# Версия субпротокола управления шардами
	#
	SHARD_CTL_VERSION = 2

	##
	# Субкоманды управления шардами
	#
	SHARD_CMD_CREATE_SHARD     = 0
	SHARD_CMD_DELETE_SHARD     = 1
	SHARD_CMD_ADD_PEER         = 3
	SHARD_CMD_REMOVE_PEER      = 4
	SHARD_CMD_SET_LEADER       = 5
	SHARD_CMD_CHANGE_MODE      = 6
	SHARD_CMD_SET_LEADER_FORCE = 7
	SHARD_CMD_RESET            = 8

	##
	# Доопределяем метод отправки сообщений для упаковки в него номера шарда,
	# если он задан
	#
	def msg(message)
		#
		# Если задан номер шарда, то доупаковываем его в код сообщения
		#
		message[:code] |= message[:shard] << 16 if message[:shard]

		#
		# Отправляем сообщение и обрабатываем ответ
		#
		super(message)
	end

	##
	# Создать заданный шард заданного типа, с использованием соответствующего
	# модуля и списком дополнительных инстансов, на которых он будет размещён
	#
	# В качестве типа шарда сейчас может быть задана только константа :RAFT.
	# Данная константа не означает создание шарда с синхронизацией в режиме
	# RAFT, а тип реализации (в настоящий момент существует ровно одна реализация
	# - RAFT, которая поддерживает режимы синхронизации и POR и RAFT). Изначально
	# шард всегда создаётся с начальным режимом синхронизации POR. Если нужна
	# синхронизация RAFT, то после создания шард должен быть переведён в неё
	# отдельной командой set_mode.
	#
	# В списке peers задаётся список дополнительных инстансов шарда. Лидером
	# шарда всегда будет инстанс, который выполнил команду создания шарда.
	#
	def create_shard(shard, type, modname, *peers)
		#
		# Тип реалиации шарда
		#
		type = {:RAFT => 0}[type]

		#
		# Начинаем упаковку сообщения
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_CREATE_SHARD, type].pack('CCC')

		#
		# Упаковываем имя модуля
		#
		raw << [modname.bytesize + 1, modname, 0].pack('Ca*C')

		#
		# Упаковываем список инстансов
		#
		raw << [peers.length].pack("C")
		for i in 0...peers.length
			raw << [peers[i].bytesize + 1, peers[i], 0].pack('Ca*C')
		end

		#
		# Отправляем запрос о создании шарда на сервер
		#
		msg :code => MSG_SHARD_CREATE, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Удалить заданный шард
	#
	# Перед удалением из шарда должны быть удалены все инстансы кроме лидера
	#
	def delete_shard(shard)
		#
		# Упаковываем сообщение
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_DELETE_SHARD].pack("CC")

		#
		# Отправляем запрос об удалении шарда на сервер
		#
		msg :code => MSG_SHARD_ALTER, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Добавить заданный инстанс к списку инстансов шарда
	#
	def add_peer(shard, peer)
		#
		# Начинаем упаковку сообщения
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_ADD_PEER].pack("CC")

		#
		# Упаковываем имя инстанса
		#
		raw << [peer.bytesize + 1, peer, 0].pack("Ca*C")

		#
		# Отправляем запрос о добавлении инстанса к шарду на сервер
		#
		msg :code => MSG_SHARD_ALTER, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Удалить заданный инстанс из списка инстансов шарда
	#
	def remove_peer(shard, peer)
		#
		# Начинаем упаковку сообщения
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_REMOVE_PEER].pack("CC")

		#
		# Упаковываем имя инстанса
		#
		raw << [peer.bytesize + 1, peer, 0].pack("Ca*C")

		#
		# Отправляем запрос об удалении инстанса к шарду на сервер
		#
		msg :code => MSG_SHARD_ALTER, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Сменить лидера шарда
	#
	def set_leader(shard, peer)
		#
		# Начинаем упаковку сообщения
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_SET_LEADER].pack("CC")

		#
		# Упаковываем имя инстанса
		#
		raw << [peer.bytesize + 1, peer, 0].pack("Ca*C")

		#
		# Отправляем запрос о смене лидера к шарду на сервер
		#
		msg :code => MSG_SHARD_ALTER, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Сменить режим синхронизации шарда
	#
	# В качестве режима может быть задана константа :POR или :RAFT.
	#
	def set_mode(shard, mode)
		#
		# Режим синхронизации шарда
		#
		mode = {:POR => 0, :RAFT => 1}[mode]

		#
		# Упаковываем сообщение
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_CHANGE_MODE, mode].pack("CCC")

		#
		# Отправляем запрос о смене режима синхронизации к шарду на сервер
		#
		msg :code => MSG_SHARD_ALTER, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Принудительно назначить инстанс, к которому выполнен запрос, лидером
	# шарда
	#
	# Данная команда будет успешно выполнена только в случае, если лидер на
	# данном инстансе более не виден.
	#
	def set_leader_force(shard)
		#
		# Упаковываем сообщение
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_SET_LEADER_FORCE].pack("CC")

		#
		# Отправляем запрос о принудительной смене лидера шарда на сервер
		#
		msg :code => MSG_SHARD_ALTER_FORCE, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Принудительно удалить шард с инстанса, к которому выполнен запрос
	#
	# Выполнение данного запроса приведёт к удалению шарда на инстансе, к
	# которому выполнен запрос и повторной его загрузке с лидера.
	#
	def reset_shard(shard)
		#
		# Упаковываем сообщение
		#
		raw = [SHARD_CTL_VERSION, SHARD_CMD_RESET].pack("CC")

		#
		# Отправляем запрос о принудительном удалении шарда на сервер
		#
		msg :code => MSG_SHARD_ALTER_FORCE, :shard => shard, :raw => raw

		#
		# Если запрос успешен, то возвращаем константу :success, иначе в
		# процессе отправки запроса и обработки ответа будет выброшено
		# исключение
		#
		:success
	end

	##
	# Получить список адресов лидеров, известных на данном инстансе
	#
	def shard_rt
		msg :code => MSG_SHARD_RT, :raw => ""
	end
end
