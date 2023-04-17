##
# @file
# @brief Логирование вызовов методов SilverBox
# @author Yuriy Vostrikov
# @author Sergey N. Yatskevich <syatdkevich@gmail.com>
#
# @copyright Mail.RU
#

#
# Подключаем оригинальный модуль SilverBox
#
$: << File.dirname($0) + '/../client/ruby'
require 'silverbox'

##
# Переопределяем заданный список методов класса так, чтобы их вызовы
# выводились в лог
#
class SilverBox
	##
	# Список методов класса
	#
	LOG_OVERRIDE = %w{
		ping
		insert
		delete
		select
		update_fields
		lua
		pks
		object_space=
		create_index
		create_object_space
		drop_object_space
		drop_index truncate
		create_shard
		delete_shard
		add_peer
		remove_peer
		set_leader
		set_mode
		set_leader_force
		reset_shard
		shard_rt}

	#
	# Для каждого метода из списка
	#
	LOG_OVERRIDE.map(&:to_sym).each do |name|
		#
		# Добавляем суффикс _nolog к имени исходного метода класса
		#
		orig_name = "#{name}_nolog".to_sym
		alias_method orig_name, name

		#
		# Определяем новый метод с исходным именем, который будет выводить
		# в лог параметры запуска метода, запускать оригинальный метод и
		# выводим результат его выполнения
		#
		define_method name, ->(*args, &block) do
			log "# #{@connect_name or "box"}.#{name}(#{args.map{|arg| arg.inspect}.join(', ')})\n"
			value = self.__send__(orig_name, *args, &block)
			log "#{value.inspect}\n\n"
			value
		end
	end

	##
	# Даём возможность поменять имя соединения, которое будет выводиться
	# в лог
	#
	attr_writer :connect_name
end
