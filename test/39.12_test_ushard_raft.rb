#!/usr/bin/ruby
# coding: utf-8

$: << File.dirname($0)
require '39_test_ushard'

puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'
puts '! Проверяем перевыборы в режиме RAFT при пропадании лидера и его !'
puts '! повторный запуск и подсоединение в режиме фолловера.           !'
puts '!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'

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
# Останавливаем лидер шарда
#
$p01.env_eval do
	stop
end

#
# Теперь надо дождаться, когда один из фолловеров станет лидером
#
new_leader = wait_for "wait for leader election", 10 do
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
# Стартуем остановленный инстанс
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
# Останавливаем третий инстанс и анализируем его окружение
#
# Здесь анализируем только файлы каталога, так как в логах по любому будут
# ошибки пропажи соединения
#
$p03.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p03 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint0 true, false, true
end

#
# Останавливаем второй инстанс и анализируем его окружение
#
$p02.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p02 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint0 true, false, true
end

#
# Останавливаем первый инстанс и анализируем его окружение
#
$p01.env_eval do
	stop

	puts '!!!!!!!!!!!!!!!!!!!'
	puts '! p01 environment !'
	puts '!!!!!!!!!!!!!!!!!!!'
	footprint0 true, false, true
end
