## Исправление ошибки с assert (от Андрея)

Первая это корка, но она вроде выпадает если неправильно запускать - я забыл, что нужно
отложить снапшот после первой работы shards_translate на старых данных. и когда пытался
подцепить к нему реплику, реплика крашилась при попытке скачать данные шарда с новым
номером. короче вот куски логов (я два раза ловил, пока не понял в чем дело).

1777408217.200 929008 114/notify/receiver [primary] I> shard[1]/stub => shard_create
1777408217.200 929008 114/notify/receiver [primary] I> -[Raft run:]: shard:1 run from peer:box0
1777408217.200 929008 114/notify/receiver [primary] I> -[Raft run:]: shard:1 start 1 wlog queue workers
1777408217.200 929008 114/notify/receiver [primary] I> rpool_set: connect shard:1 to box0
1777408217.201 929008 116/rpool/hot_standby [primary] I> reader_remote_connect: connect to 127.0.0.1:12003
octopus4: name:box1 as:primary mods:feeder,box pri:12100 feed:12103 adm:12104: src/log_io_raft.m:7143: -[Raft recover:row:source:]: Assertion `raft_is_inited (self)' failed.

1777407563.977 896026 114/notify/receiver [primary] I> shard[1]/stub => shard_create
1777407563.977 896026 114/notify/receiver [primary] I> -[Raft run:]: shard:1 run from peer:box0
1777407563.977 896026 114/notify/receiver [primary] I> -[Raft run:]: shard:1 start 1 wlog queue workers
1777407563.977 896026 114/notify/receiver [primary] I> rpool_set: connect shard:1 to box0
1777407563.977 896026 116/rpool/hot_standby [primary] I> reader_remote_connect: connect to 127.0.0.1:12003
1777407578.576 896026 114/notify/receiver [primary] I> rcvr_udp_notify_cb: shard:1 skip notify due non valid local shard state
1777407581.129 896028 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000000000002.xlog'
1777407581.131 896028 1/wlog_run I> Maximizing RLIMIT_CORE
1777407593.576 896026 114/notify/receiver [primary] I> rcvr_udp_notify_cb: shard:1 skip notify due non valid local shard state
octopus4: name:box1 as:primary mods:feeder,box pri:12100 feed:12103 adm:12104: src/log_io_raft.m:7143: -[Raft recover:row:source:]: Assertion `raft_is_inited (self)' failed.

#7  0x000063face1a43d7 in -[Raft recover:row:source:] (self=0x63faea0b9bc0, _cmd=<optimized out>, _row=0x776282b5a038, _source=0x63faea0c1790)
    at src/log_io_raft.m:7143
#8  0x000063face18fe82 in slocker_process_row (_sid=1, _row=0x776282b5a038, _source=0x63faea0c1790) at src/log_io_slocker.m:101
#9  0x000063face1900a5 in slocker_worker (_ap=<optimized out>) at src/log_io_slocker.m:202


Ошибка возникает из-за того, что feeder не поддерживает трансляцию шардов. Из-за
этого возникает ситуация, когда реплика закачивает данные шарда без начального
состояния. В этом случае возникает assert. Переделано в остановку загрузки с
сообщением в лог. При обработке UDP уведомлений неинициализированный шард
обрабатывается так же как невалидный (сообщения игнорируются).

Передано Андрею для проверки. Обнаружена проблема: после завершения загрузки по
ошибке и сброса журнала на лидере со сбросом шарда на фолловере следующая загрузка
начинается не с нового снапшота, а с предыдущего. Это приводит к повторной ошибке.

Ошибка локализована и исправлена с помощью deepseek-v4-pro. Передано для тестирования
Андрею. Андрей подтвердит корректность исправления.
