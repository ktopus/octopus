#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0) + '/lib'
require 'test_ushard_common'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем вычисление rank в разных режимах !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

#
# Подключаемся к первому серверу
#
$p01.connect_eval do
	#
	# Задаём имя соединения, чтобы сделать более читаемым лог
	#
	@connect_name = "p01"

	#
	# Проверяем наличие соединения с сервером
	#
	ping

	#
	# Создаём первый шард на всех инстансах
	#
	create_shard 1, "p02", "p03"

	#
	# Ждём, пока шард доедет до копий
	#
	wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 1
	wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 1

	#
	# Переключаем шард в режим RAFT
	#
	set_mode 1, :RAFT

	#
	# И сразу создаём в данном шарде таблицу (0). Здесь заодно проверяем
	# бесшовность смены режима POR->RAFT
	#
	create_object_space 0, :shard => 1, :index => DEFIDX

	#
	# Вставляем запись в таблицу
	#
	insert [1, "one"], :shard => 1
end

#
# Ждём синхронизации данных на инстансах. Несмотря на режим RAFT это необходимо,
# так как применение записи к инстансам делается не сразу как запись появится в
# их журналах, а когда придёт подтверждающая запись (в данном случае nop)
#
wait_for_sync 0, P01_ADMIN_PORT, 0, P02_ADMIN_PORT, 1
wait_for_sync 0, P01_ADMIN_PORT, 0, P03_ADMIN_PORT, 1

#
# Проверяем, что запись вставлена и появилась на всех инстансах
#
$p01.connect_eval do
	@connect_name = "p01"
	select 1, 2, 3, :shard => 1
end
$p02.connect_eval do
	@connect_name = "p02"
	select 1, 2, 3, :shard => 1
end
$p03.connect_eval do
	@connect_name = "p03"
	select 1, 2, 3, :shard => 1
end

#
# Выводим состояние шарда на инстансах
#
shard_info_show 0, P01_ADMIN_PORT, 1, "p01"
shard_info_show 0, P02_ADMIN_PORT, 1, "p02"
shard_info_show 0, P03_ADMIN_PORT, 1, "p03"

#
# Выводим rank шарда на инстансах
#
shard_show_rank 0, P01_ADMIN_PORT, 1, "p01"
shard_show_rank 0, P02_ADMIN_PORT, 1, "p02"
shard_show_rank 0, P03_ADMIN_PORT, 1, "p03"

#
# Останавливаем лидер шарда
#
$p01.env_eval do
	stop
end

#
# Ждём секунду до быстрых превыборов
#
sleep 1

#
# Теперь надо дождаться, когда один из фолловеров станет лидером
#
new_leader = wait_for "wait for a leader election" do
	puts 'check for a leader election'

	p02_role = shard_role 0, P02_ADMIN_PORT, 1
	p03_role = shard_role 0, P03_ADMIN_PORT, 1

	if p02_role == 'LEADER'
		$p02
	elsif p03_role == 'LEADER'
		$p03
	end
end

#
# Проверяем, что новый лидер даже в отсутствии одного инстанса нормально
# принимает новые записи
#
new_leader.connect_eval do
	@connect_name = "new_leader"
	insert [2, "two"], :shard => 1
end

#
# Ждём синхронизации фолловера с лидером
#
if new_leader == $p02
	wait_for_sync 0, P02_ADMIN_PORT, 0, P03_ADMIN_PORT, 1
else
	wait_for_sync 0, P03_ADMIN_PORT, 0, P02_ADMIN_PORT, 1
end

#
# Проверяем наличие записей
#
$p02.connect_eval do
	@connect_name = "p02"
	select 1, 2, 3, :shard => 1
end
$p03.connect_eval do
	@connect_name = "p03"
	select 1, 2, 3, :shard => 1
end

#
# Выводим rank шарда на инстансах
#
shard_show_rank 0, P02_ADMIN_PORT, 1, "p02"
shard_show_rank 0, P03_ADMIN_PORT, 1, "p03"

#
# Стартуем остановленный инстанс
#
# Обратите внимание, что после старта от нового лидера будут приходить
# запросы включая prevote и vote. Это связано с тем, что буфер достаточно
# велик, чтобы сохранить их все на новом лидере и отправить их старому
# как только он станет доступен. В этом нет ничего страшного, ответы на
# эти запросы новый лидер проигнорирует, а старый подстроится под нового
# включая всю историю запросов
#
$p01.env_eval do
	start
end

#
# Теперь надо дождаться, когда запущенный инстанс синхронизируется с
# новым лидером
#
if new_leader == $p02
	wait_for_sync 0, P02_ADMIN_PORT, 0, P01_ADMIN_PORT, 1
else
	wait_for_sync 0, P03_ADMIN_PORT, 0, P01_ADMIN_PORT, 1
end

#
# Проверяем, что все инстансы имеют все данные
#
$p01.connect_eval do
	@connect_name = "p01"
	select 1, 2, 3, :shard => 1
end
$p02.connect_eval do
	@connect_name = "p02"
	select 1, 2, 3, :shard => 1
end
$p03.connect_eval do
	@connect_name = "p03"
	select 1, 2, 3, :shard => 1
end

#
# Теперь вставляем новую запись, чтобы проверить, что инстансы полноценно
# работают
#
new_leader.connect_eval do
	@connect_name = "new_leader"
	insert [3, "three"], :shard => 1
end

#
# Ждём синхронизации
#
if new_leader == $p02
	wait_for_sync 0, P02_ADMIN_PORT, 0, P01_ADMIN_PORT, 1
	wait_for_sync 0, P02_ADMIN_PORT, 0, P03_ADMIN_PORT, 1
else
	wait_for_sync 0, P03_ADMIN_PORT, 0, P01_ADMIN_PORT, 1
	wait_for_sync 0, P03_ADMIN_PORT, 0, P02_ADMIN_PORT, 1
end

#
# Проверяем наличие записей на всех инстансах
#
$p01.connect_eval do
	@connect_name = "p01"
	select 1, 2, 3, :shard => 1
end
$p02.connect_eval do
	@connect_name = "p02"
	select 1, 2, 3, :shard => 1
end
$p03.connect_eval do
	@connect_name = "p03"
	select 1, 2, 3, :shard => 1
end

#
# Выводим rank шарда на инстансах
#
shard_show_rank 0, P01_ADMIN_PORT, 1, "p01"
shard_show_rank 0, P02_ADMIN_PORT, 1, "p02"
shard_show_rank 0, P03_ADMIN_PORT, 1, "p03"

#
# Переводим шард обратно в режим POR, чтобы в логе не было лишних ошибок
# при остановке инстансов
#
new_leader.connect.set_mode 1, :POR

#
# Ждём до рассылки UDP сообщений
#
sleep 10

#
# Выводим rank шарда на инстансах
#
shard_show_rank 0, P01_ADMIN_PORT, 1, "p01"
shard_show_rank 0, P02_ADMIN_PORT, 1, "p02"
shard_show_rank 0, P03_ADMIN_PORT, 1, "p03"

#
# Ждём переключения режима
#
wait_for "mode -> POR" do
	(shard_mode(0, P01_ADMIN_PORT, 1) == 'POR') &&
	(shard_mode(0, P02_ADMIN_PORT, 1) == 'POR') &&
	(shard_mode(0, P03_ADMIN_PORT, 1) == 'POR')
end

#
# Останавливаем инстансы
#
stop_all
