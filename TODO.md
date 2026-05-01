## Исправление ошибки с падением журнала (от Андрея)

Вторая проблема более интересная с моей точки зрения, больше похоже на какой-то
баг. Короче, если брать свежий инстанс, который только заинитили, и сразу на
него добавлять реплику - то все хорошо, он скачивает реплику и работает нормально.
Но если подождать 30 сек (nop delay) и дождаться появления первого файла журнала
с нопом, то после этого если добавить на него реплику, он крашится во время
скачивания шарда с лидера.

1777410672.330 1052131 1/wlog_run I> spawner: wlog_run spawned
1777410672.384 1052114 1/sched [primary] I> Maximizing RLIMIT_CORE
1777410702.409 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000000000002.xlog'
1777410702.410 1052131 1/wlog_run I> Maximizing RLIMIT_CORE
1777410732.643 1052114 114/notify/receiver [primary] I> shard[2]/stub => shard_create
1777410732.643 1052114 114/notify/receiver [primary] I> -[Raft run:]: shard:2 run from peer:box3
1777410732.643 1052114 114/notify/receiver [primary] I> -[Raft run:]: shard:2 start 1 wlog queue workers
1777410732.643 1052114 114/notify/receiver [primary] I> rpool_set: connect shard:2 to box3
1777410732.643 1052114 117/rpool/hot_standby [primary] I> reader_remote_connect: connect to 127.0.0.1:13103
1777410732.653 1052114 118/slocker/worker [primary] I> CREATE shard:2 object_space:93 0:GenHash i:0 min_tuple_cardinality:1 cardinality:1 type:HASH unique:1 notnull:0 field0:{index:0 type:UNUM32 sort:ASC} done
1777410733.796 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000000500016.xlog'
1777410734.946 1052114 117/rpool/hot_standby [primary] I> 1.0M rows loaded
1777410734.951 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000001000019.xlog'
1777410736.045 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000001500108.xlog'
1777410737.504 1052114 117/rpool/hot_standby [primary] I> 2.0M rows loaded
1777410737.515 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000002000145.xlog'
1777410739.116 1052131 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000002500148.xlog'
1777410739.660 1052114 114/notify/receiver [primary] I> rcvr_udp_notify_cb: shard:2 skip notify due non valid local shard state
1777410740.802 1052114 117/rpool/hot_standby [primary] I> 3.0M rows loaded
1777410740.804 1052114 1/sched [primary] W> net_io_send: connection closed by peer: [zero addr]
1777410740.804 1052114 1/sched log_io_wlog.m:1604 [primary] F> -[WLog close]: write to WLOG failed: Resource temporarily unavailable

Блин, неправда, оказывается если не ждать nop тоже может так свалиться.

1777411586.370 1097474 0/spawner I> ev_loop initialized using 'epoll' backend, libev version is 4.33
1777411586.370 1097474 1/wlog_run I> spawner: wlog_run spawned
1777411586.428 1097472 1/sched [primary] I> Maximizing RLIMIT_CORE
1777411594.693 1097472 114/notify/receiver [primary] I> shard[2]/stub => shard_create
1777411594.693 1097472 114/notify/receiver [primary] I> -[Raft run:]: shard:2 run from peer:box3
1777411594.693 1097472 114/notify/receiver [primary] I> -[Raft run:]: shard:2 start 1 wlog queue workers
1777411594.693 1097472 114/notify/receiver [primary] I> rpool_set: connect shard:2 to box3
1777411594.694 1097472 116/rpool/hot_standby [primary] I> reader_remote_connect: connect to 127.0.0.1:13103
1777411594.700 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000000000002.xlog'
1777411594.701 1097474 1/wlog_run I> Maximizing RLIMIT_CORE
1777411594.706 1097472 117/slocker/worker [primary] I> CREATE shard:2 object_space:93 0:GenHash i:0 min_tuple_cardinality:1 cardinality:1 type:HASH unique:1 notnull:0 field0:{index:0 type:UNUM32 sort:ASC} done
1777411595.122 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000000500106.xlog'
1777411595.563 1097472 116/rpool/hot_standby [primary] I> 1.0M rows loaded
1777411595.590 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000001000177.xlog'
1777411596.163 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000001500302.xlog'
1777411596.626 1097472 116/rpool/hot_standby [primary] I> 2.0M rows loaded
1777411596.650 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000002000373.xlog'
1777411597.014 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000002500444.xlog'
1777411597.370 1097472 116/rpool/hot_standby [primary] I> 3.0M rows loaded
1777411597.400 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000003000587.xlog'
1777411598.083 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000003500658.xlog'
1777411598.547 1097472 116/rpool/hot_standby [primary] I> 4.0M rows loaded
1777411598.573 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000004000729.xlog'
1777411599.084 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000004500800.xlog'
1777411599.611 1097472 116/rpool/hot_standby [primary] I> 5.0M rows loaded
1777411599.614 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000005000802.xlog'
1777411600.117 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000005500951.xlog'
1777411600.823 1097472 116/rpool/hot_standby [primary] I> 6.0M rows loaded
1777411600.838 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000006001017.xlog'
1777411601.807 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000006501088.xlog'
1777411602.293 1097472 116/rpool/hot_standby [primary] I> 7.0M rows loaded
1777411602.322 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000007001159.xlog'
1777411602.856 1097474 1/wlog_run I> _wlog_confirm: create xlog: 'xlogs/00000000000007501230.xlog'
1777411603.357 1097472 1/sched [primary] W> net_io_send: connection closed by peer: [zero addr]
1777411603.368 1097472 1/sched log_io_wlog.m:1604 [primary] F> -[WLog close]: write to WLOG failed: Resource temporarily unavailable

И потом после рестарта шард не докачивается, остается инвалидным.

1777411617.391 1099028 104/rcvr/run [startup] I> rcvr_run: global initialization ...
1777411617.391 1099028 107/net_service_iproto_sharded/13000/acceptor [startup] I> bound to TCP/0.0.0.0:13000
1777411617.391 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal restart:with:wstate:]: reading from 'snaps/00000000000000000001.snap'
1777411617.392 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000000000002.xlog'
1777411617.392 1099028 104/rcvr/run [startup] I> shard[2]/stub => shard_create
1777411617.392 1099028 104/rcvr/run [startup] I> CREATE shard:2 object_space:93 0:GenHash i:0 min_tuple_cardinality:1 cardinality:1 type:HASH unique:1 notnull:0 field0:{index:0 type:UNUM32 sort:ASC} done
1777411617.449 1099028 1/sched [startup] I> Maximizing RLIMIT_CORE
1777411617.599 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000000500106.xlog'
1777411617.827 1099028 104/rcvr/run [startup] I> 1.0M rows loaded
1777411617.828 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000001000177.xlog'
1777411618.028 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000001500302.xlog'
1777411618.351 1099028 104/rcvr/run [startup] I> 2.0M rows loaded
1777411618.352 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000002000373.xlog'
1777411618.562 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000002500444.xlog'
1777411618.775 1099028 104/rcvr/run [startup] I> 3.0M rows loaded
1777411618.776 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000003000587.xlog'
1777411619.197 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000003500658.xlog'
1777411619.448 1099028 104/rcvr/run [startup] I> 4.0M rows loaded
1777411619.450 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000004000729.xlog'
1777411619.692 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000004500800.xlog'
1777411619.915 1099028 104/rcvr/run [startup] I> 5.0M rows loaded
1777411619.916 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000005000802.xlog'
1777411620.137 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000005500951.xlog'
1777411620.361 1099028 104/rcvr/run [startup] I> 6.0M rows loaded
1777411620.362 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000006001017.xlog'
1777411620.992 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000006501088.xlog'
1777411621.202 1099028 104/rcvr/run [startup] I> 7.0M rows loaded
1777411621.203 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000007001159.xlog'
1777411621.430 1099028 104/rcvr/run [startup] I> -[WLogReaderLocal recv:]: reading from 'xlogs/00000000000007501230.xlog'
1777411621.622 1099028 104/rcvr/run [startup] I> rcvr_run: reader lsn:7947196
1777411621.622 1099028 109/feeder/acceptor [standby/local] I> bound to TCP/0.0.0.0:13003
1777411621.622 1099028 104/rcvr/run [standby/local] I> rcvr_run: global initialization done
1777411621.622 1099028 104/rcvr/run [standby/local] I> wait4primary_pid: pid file 'octopus.pid' exclusive lock acquired
1777411621.622 1099028 104/rcvr/run [standby/local] I> rcvr_dirs_lock: xlog dir 'xlogs' exclusive lock acquired
1777411621.622 1099028 104/rcvr/run [standby/local] I> rcvr_dirs_lock: snap dir 'snaps' exclusive lock acquired
1777411621.623 1099028 104/rcvr/run [startup] I> rcvr_run_wlog: run WLOG writer with lsn:7947196
1777411621.623 1099028 104/rcvr/run [primary] I> rcvr_run: now I am a primary process
1777411621.623 1099028 104/rcvr/run [primary] I> -[Raft run:]: shard:2 run from peer:self
1777411621.623 1099028 104/rcvr/run [primary] I> -[Raft run:]: shard:2 start 1 wlog queue workers
1777411621.623 1099028 104/rcvr/run [primary] I> shard[2]/(state:INVALID, peers=[UNKNOWN,box3]) => stopped due invalid state

P.S. snc - похоже что крашится процесс сохранения записей на диск.

## Объединение всех README в один
