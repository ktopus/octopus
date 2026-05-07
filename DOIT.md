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

Передано Андрею для проверки.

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

Для поиска проблемы привлечён claude-deepseek-reasoner. Запрос:
Аварийно без сообщений в лог завершается функция _wlog_run. Найди
возможную проблему.

### Запрос и ответ (используем deepseek-reasoner)

Я предполагаю, что reasoner в названии показывает, что данная модель предназначена
в первую очередь для доказательных рассуждений и анализа. Дополнительно критическую
и доказательную стороны модели я пытаюсь усилить правилами в ~/.claude/CLAUDE.md.
Сессия используется одна на проект, но с постоянной чисткой контекста между
отдельными шагами работы.

❯ Аварийно без сообщений в лог завершается функция _wlog_run. Найди возможную проблему

● Explore(Find _wlog_run definition)
  ⎿  Done (4 tool uses · 19.5k tokens · 27s)
  (ctrl+o to expand)

  Read 1 file (ctrl+o to expand)

● Explore(Search BATCH_SIZE and _Pack)
  ⎿  Done (18 tool uses · 26.9k tokens · 1m 3s)
  (ctrl+o to expand)

  Searched for 4 patterns, read 2 files (ctrl+o to expand)

● Let me examine _wlog_pack_parse — it writes into the struct _Pack which is allocated on the stack and may contain garbage.

  Searched for 2 patterns, read 1 file (ctrl+o to expand)

● Bash(git log --oneline -20)
  ⎿  b1f61b19 Немного поправил комментарий
     5b3c0be3 Исправил описание решения
     b6ba4e86 Попытка исправления №1
     … +17 lines (ctrl+o to expand)

  Read 1 file (ctrl+o to expand)

● Bash(git diff origin/master -- src/log_io_wlog.m 2>/dev/null | head -200)
  ⎿  diff --git a/src/log_io_wlog.m b/src/log_io_wlog.m
     new file mode 100644
     index 00000000..60cbe2f4
     … +54 lines (ctrl+o to expand)

  Searched for 1 pattern, read 1 file (ctrl+o to expand)

● Let me verify the fiber stack size hypothesis — this is critical.

  Searched for 2 patterns (ctrl+o to expand)

● Critical finding — let me verify the exact fiber stack size.

  Read 1 file (ctrl+o to expand)

● This is the key. Let me now confirm the calling context of spawn_child for _wlog_run.

  Searched for 1 pattern, read 2 files (ctrl+o to expand)

● Let me check if spawn_child switches to the main stack before forking.

  Read 1 file (ctrl+o to expand)

● I see spawn_child uses a spawner process (template process). Let me understand the full fork chain.

  Searched for 2 patterns, read 1 file (ctrl+o to expand)

● After thorough analysis, here's what I found:

  Основная проблема — "тихий" crash без say_* сообщений

  Функция не имеет ни одного безусловного say_info/say_debug при старте — все say_* вызовы в ней условны (срабатывают только
  при DEBUG или при ошибках). Первый безусловный вызов в лог — это say_error на строке 902 либо say_sysinfo на строке
  782/792.

  Между входом в функцию и первой потенциальной точкой логирования находятся assert'ы, которые при срабатывании дают SIGABRT
  без единого сообщения в say-лог:

  1. assert(lsn > 0) на строке 812 — срабатывает внутри цикла сразу после получения данных, до любых say_*. Если wstate->lsn
  == 0 — процесс падает молча.
  2. assert на ordering тэгов (строка 884):
  assert ((j == 0) || ((pack->rows[j - 1]->tag&TAG_TYPE_MASK) != TAG_TYPE_SYS) || ...);
  2. Если данные от родителя нарушают порядок тэгов (SYS-запись не в конце) — SIGABRT, никакого say_error.
  3. assert(_row) внутри _wlog_is_sys (строка 557) — если pack->rows[j] оказался NULL (некорректные данные из буфера,
  vbuf_read_bytes не смог прочитать), крах без лога.

  Потенциальная проблема: размножение стека

  На строке 801:
  struct _Pack packs[BATCH_SIZE]; // BATCH_SIZE = 1024

  struct _Pack ≈ 72 байта. Итого ~72 КБ на стеке. Хотя процесс форкается от шаблон-процесса (стек 8МБ), это всё равно
  аномально большой стековый объект для системы, где в обычных файберах используется 32 КБ стека (src/coro.m:44). Если в
  будущем spawn_child будет вызываться из файбера, это гарантированный stack overflow без единого сообщения.

  Дополнительно: потенциальный buffer overflow

  В _wlog_commit_row (строка 576-578):
  scn = _wlog_wstate(_wlog)->scn + _row->shard_id;
  // ...
  case wlog_scn|TAG_TYPE_SYS:
      *scn = _row->scn; // запись за границы массива scn[MAX_SHARDS] при shard_id >= MAX_SHARDS

  Отсутствует проверка shard_id < MAX_SHARDS. Если приходит запись с shard_id >= MAX_SHARDS (и не SHARD_ID_UNDEFINED),
  происходит запись за границы массива wstate->scn[]. Это может привести к повреждению кучи и отсроченному SIGSEGV в любой
  точке _wlog_run (например, в _wlog_xlog при обращении к m_xlog, если тот был повреждён).

  Резюме

  Наиболее вероятная причина — срабатывание одного из assert'ов строго до первого say_*, либо data race/corruption,
  приводящая к SIGSEGV внутри вызываемых функций (xlog_prealloc, xlog_append_row, xlog_confirm). Для диагностики стоит
  добавить безусловный say_info при входе в цикл обработки (после строки 729).

❯ при срабатывании assert в лог выводится вывод самого assert так как stderr перенаправляется в лог в функции инициализации
   say_logger_init. Но такого вывода в логе нет.

● Explore(Find say_logger_init and stderr redirect)
  ⎿  Done (0 tool uses · 0 tokens · 0s)
  (ctrl+o to expand)

  Searched for 3 patterns, read 1 file (ctrl+o to expand)

● Давай разберёмся. Посмотрю код say_logger_init и как перехватывается stderr.

  Searched for 6 patterns, read 2 files (ctrl+o to expand)

● Bash(git log --oneline -20)
  ⎿  b1f61b19 Немного поправил комментарий
     5b3c0be3 Исправил описание решения
     b6ba4e86 Попытка исправления №1
     … +17 lines (ctrl+o to expand)

  Searched for 6 patterns (ctrl+o to expand)

● Bash(git diff master --name-only)
  ⎿  DOIT.md
     Makefile.in
     README
     … +115 lines (ctrl+o to expand)

● Bash(git diff master -- src/say.m 2>/dev/null | head -80)
  ⎿  diff --git a/src/say.m b/src/say.m
     index 6958bd2a..b57bcf95 100644
     --- a/src/say.m
     … +54 lines (ctrl+o to expand)

● Давайте проанализирую проблему. Посмотрю как работает перехват stderr и сам assert.

  Searched for 9 patterns, read 4 files (ctrl+o to expand)

● Let me look for custom assert handling in the project.

  Searched for 2 patterns, read 1 file (ctrl+o to expand)

● Теперь понимаю задачу. У меня есть анализ. Давайте подведу итог.

  Почему assert не попадает в лог

  Проблема: say_logger_init (src/say.m:182-184) перенаправляет stderr (fd 2) в пайп логера:
  stderrfd = dup(STDERR_FILENO);
  dup2(pipefd[1], STDERR_FILENO);
  dup2(pipefd[1], STDOUT_FILENO);

  C assert() пишет через fprintf(stderr, ...) → write(2, ...) → pipe → логер. Но в логе вывода assert нет.

  Коренная причина в том, что assert использует stderr (fd 2), который делит одно file description с sayfd после dup2. При
  logger_nonblock = 1 возникает ситуация:

  1. say_logger_init:197-201 — если logger_nonblock включён, ioctl(sayfd, FIONBIO, &one) устанавливает O_NONBLOCK на file
  description пайпа
  2. Поскольку fd 2 — dup2 от того же pipefd[1], он разделяет то же file description с O_NONBLOCK
  3. vsay() для ERROR/FATAL временно отключает nonblock (vsay:273-274):
  if (level <= ERROR)
      ioctl(sayfd, FIONBIO, &zero);
  4. Assert не проходит через vsay — он пишет напрямую в fprintf(stderr, ...) → write(2, ...), и если пайп заполнен, write
  возвращает EAGAIN без повторной попытки. Данные теряются.

  Даже при logger_nonblock = 0 есть вторая проблема: логер (/bin/sh -c <cmd>) может буферизовать вывод блоками (4KB). После
  abort() процесс умирает, пайп рвётся, логер выходит, но его stdio-буфер может не успеть сброситься на диск.

  Предлагаемое исправление — переопределить __assert_fail, чтобы вывод assert шёл через vsay(FATAL, ...), а не через сырой
  stderr:

  Read 1 file (ctrl+o to expand)

● Вот анализ и предлагаемое исправление.

  Почему assert не попадает в лог

  Есть две причины, и обе связаны с тем, что assert использует сырой fprintf(stderr, ...), а не vsay():

  1. Nonblock-режим пайпа (если включён).
  В say_logger_init:197-201 при logger_nonblock = 1 ioctl(sayfd, FIONBIO, &one) взводит O_NONBLOCK на file description
  пайпа. fd 2 (stderr) — dup2 от того же пайпа, поэтому он тоже nonblock.

  vsay() для ERROR/FATAL временно снимает nonblock перед write (say.m:273-274), но assert не проходит через vsay. Его
  fprintf(stderr, ...) → write(2, ...) может вернуть EAGAIN при заполненном пайпе, и данные assert'а молча теряются.

  2. abort() убивает процесс до того, как логер сбросит буфер.
  Даже если данные дошли до логера через пайп, логер (/bin/sh -c <cmd>) может буферизовать stdout блоками (4KB при
  перенаправлении в файл). После SIGABRT пайп рвётся, логер выходит, но его stdio-буфер может не успеть сброситься на диск.
  В отличие от vpanic, который вызывает fflush(NULL) перед _exit(), abort() такого гарантированного сброса не даёт.

  Исправление

  Нужно переопределить __assert_fail из glibc, чтобы assert логировался через vsay(FATAL, ...):

● Update(src/say.m)
  ⎿  User rejected update to src/say.m
      151    }
      152  }
      153
      154 +void __attribute__((noreturn))
      155 +__assert_fail(const char *assertion, const char *file, unsigned int line, const char *function)
      156 +{
      157 +  vsay(FATAL, file, line, NULL,
      158 +       "Assertion failed: %s, function %s", assertion, function);
      159 +  abort();
      160 +}
      161 +
      162  void
      163  say_logger_init(int nonblock)
      164  {

Моё замечание: идея хорошая, функция __assert_fail добавлена, но реализована через _panic, чтобы дополнительно
печатать стек в точке падения. И это даже работает.

❯ Анализ неверен, в новой версии glibc вывод делается напрямую в файловый дескриптор через writev. Проверь сам в
  /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git

● Проверю реализацию __assert_fail в свежей glibc.

  Searched for 5 patterns, read 4 files (ctrl+o to expand)

● Вы правы, спасибо за указание. В этой версии glibc __assert_fail — алиас на __libc_assert_fail, который внутри
  __libc_message_impl использует прямой writev(STDERR_FILENO, ...):

  // sysdeps/posix/libc_fatal.c:46
  __libc_message_impl (const char *vma_name, const char *fmt, ...)
  {
      int fd = STDERR_FILENO;  // fd = 2
      ...
      WRITEV_FOR_FATAL (fd, iov, iovcnt, total);  // __writev(2, ...)
      ...
      abort ();
  }

  Никакого fprintf(stderr, ...), writev идёт напрямую в fd 2. Моё предположение про буферизацию FILE* stderr было неверным
  для этой glibc.

  Теперь верный анализ: после say_logger_init fd 2 — это dup2(pipefd[1], STDERR_FILENO), то есть pipe. writev(2, ...) пишет
  прямо в pipe. Данные должны доходить до логера. Если assert не виден в логе — значит writev(2, ...) не записал данные либо
   pipe неисправен.

  Две причины, почему writev может не записать:

  1. SIGPIPE. Если read-end пайпа закрыт (логер упал), writev генерирует SIGPIPE. В коде octopus SIGPIPE не обрабатывается
  (default action — terminate). Процесс убивается SIGPIPE до вызова abort(), сообщение assert не выводится.
  2. EAGAIN при nonblock. Если logger_nonblock = 1, writev может вернуть EAGAIN при полном пайпе. TEMP_FAILURE_RETRY
  повторяет только при EINTR, не при EAGAIN. Данные теряются, но процесс продолжает работу и abort() срабатывает.

  Исправление. Нужно переопределить __libc_assert_fail, чтобы выводить сообщение через vsay(FATAL, ...) до вызова abort().
  Это обойдёт и SIGPIPE, и nonblock/EAGAIN, т.к. vsay для FATAL принудительно переключает pipe в blocking mode. Проверим,
  как именно writev_for_fatal реализован, и заодно посмотрим на assert_set_state:

  Searched for 2 patterns (ctrl+o to expand)

● Теперь ясно. __libc_message_impl использует прямой writev(STDERR_FILENO, ...) без буферизации:

  // sysdeps/posix/libc_fatal.c:111
  WRITEV_FOR_FATAL (fd, iov, iovcnt, total);  // TEMP_FAILURE_RETRY(__writev(2, ...))

  После say_logger_init fd 2 — это pipe (dup2 от pipefd[1]). Writev пишет напрямую в pipe. Данные ДОЛЖНЫ доходить до логера.
   Проблема не в stderr-буферизации (моего предыдущего ошибочного анализа), а в том, что writev(2, ...) может не отработать.

  Две причины, почему writev не записывает данные:

  1. SIGPIPE. Если read-end пайпа закрыт (логер упал), __writev генерирует SIGPIPE. SIGPIPE не обрабатывается в octopus (нет
   sigaction/signal для SIGPIPE). Default action — terminate. Процесс убит SIGPIPE до вызова abort(), сообщение assert не
  выведено.
  2. EAGAIN при nonblock. Если logger_nonblock = 1, pipe — nonblocking. При полном пайпе __writev возвращает EAGAIN.
  TEMP_FAILURE_RETRY (libc_fatal.c:36) повторяет только при EINTR, не при EAGAIN. Данные assert потеряны, процесс продолжает
   работу и abort() срабатывает — но без сообщения в логе.

  Исправление корректное: переопределить __assert_fail, чтобы выводить сообщение через vsay(FATAL, ...), которая для
  FATAL-уровня принудительно переключает pipe в blocking mode (say.m:273-274) перед write:

  if (level <= ERROR)
      ioctl(sayfd, FIONBIO, &zero);

  Это гарантирует доставку данных через pipe, независимо от SIGPIPE или EAGAIN:

  Searched for 1 pattern (ctrl+o to expand)

● Вот правильный исправленный анализ и решение.

  Корректный анализ

  В этой версии glibc __assert_fail → __libc_assert_fail → __libc_message_impl → __writev(STDERR_FILENO, ...) напрямую в fd
  2, без какого-либо fprintf.

  После say_logger_init fd 2 — это pipe (через dup2). Данные пишутся напрямую в pipe. Проблема не в FILE*-буферизации (я был
   неправ).

  Writev теряет данные по двум причинам:

  1. SIGPIPE. Если read-end пайпа закрыт (логер упал), __writev генерирует SIGPIPE. В octopus нет обработчика SIGPIPE —
  default action terminate. Процесс убит SIGPIPE раньше, чем abort(), сообщение assert не выведено.
  2. EAGAIN при nonblock. Если logger_nonblock = 1, pipe в nonblock-режиме. При полном пайпе __writev возвращает EAGAIN.
  TEMP_FAILURE_RETRY (sysdeps/posix/libc_fatal.c:36) повторяет только EINTR, не EAGAIN. Сообщение потеряно, но процесс
  доживает до abort().

  Правильное исправление

  То же самое: переопределить __assert_fail, чтобы вывод шёл через vsay(FATAL, ...). Для FATAL-уровня vsay принудительно
  переключает pipe в blocking mode перед write:

  // say.m:273-274
  if (level <= ERROR)
      ioctl(sayfd, FIONBIO, &zero);  // blocking mode — гарантированная запись

  Код переопределения (уже предлагал):

  void __attribute__((noreturn))
  __assert_fail(const char *assertion, const char *file,
                unsigned int line, const char *function)
  {
      vsay(FATAL, file, line, NULL,
           "Assertion failed: %s, function %s", assertion, function);
      abort();
  }

  vsay запишет через sayfd (тот же pipe, но в blocking-режиме) + дополнительно в stderrfd (оригинальный stderr, строка
  280-281), дублируя сообщение в терминал. Затем abort() — процесс завершается, но сообщение уже в логе.

❯ Проанализируй возможный вариант почему нет записи в лог при assert: процесс _wlog_run падает на assert, но одновременно
  он закрывает pipe для получения/возврата данных из родительского процесса; при этом родительский процесс получает сигнал
  о завершении процесса записи в журнал (_wlog_run) и сам завершается после закрытия соединения в [Wlog close] на
  panic_syserror; это завершает и дочерний процесс логирования данных на диск и сообщение от _wlog_run не успевает
  сохраниться в файле.

● Отличный сценарий. Давайте верифицируем его по коду.

  Searched for 4 patterns, read 1 file (ctrl+o to expand)

● Ключевая находка — _wlog_run игнорирует SIGPIPE:

  Read 1 file (ctrl+o to expand)

● Теперь полная картина ясна. Подтверждаю — сценарий верный.

  Read 2 files (ctrl+o to expand)

● Сценарий полностью подтверждается кодом. Вот точная цепочка:

  _wlog_run (log_io_wlog.m:658)           основной процесс octopus
    │ pipe (fd 2 → logger)                  │ pipe (fd 2 → logger)
    │ SIGPIPE = SIG_IGN (l.714)             │ sayfd, stderrfd
    │                                       │
  assert(lsn > 0) (l.814)                   │
    │                                       │
    ▼                                       │
  __libc_message_impl                       │
    ├─ writev(STDERR_FILENO, ──→ pipe)      │
    └─ abort() → SIGABRT                    │
         │                                  │
         ▼                                  │
    _wlog_run killed                        │
    все fd закрыты                          │
    (включая сокет с родителем)             │
         │                                  │
         │ ошибка сокета                    │
         ├─────────────────────────────────►│
         │                                  ▼
         │                          [WLog close] (l.1604-1619)
         │                            panic_syserror → vpanic
         │                              ├─ vsay(FATAL, ...) → write(sayfd, pipe)
         │                              ├─ fflush(NULL)
         │                              └─ _exit(127)
         │                                  │
         │                                  ▼
         │                           все fd закрыты
         │                           (fd 1,2,sayfd → pipe)
         │                                  │
         ▼                                  ▼
    процесс-шаблон                     (spawner)
    узнаёт о смерти родителя            ←─ fsock (parent gone)
    say_info("parent gone") → write(sayfd, pipe)
    _exit → последний write-end pipe закрыт
         │
         ▼
    логер ← EOF на read-end
    └─ читает остаток буфера pipe
    └─ exit → сброс stdio-буфера

  Две точки потери данных assert:

  1. writev(2, ...) — л.2 в __libc_message_impl.
    - _wlog_run игнорирует SIGPIPE (l.714), поэтому writev не убивает процесс, а возвращает EPIPE
    - Если read-end уже закрыт (логер упал) → writev = EPIPE, данные assert не записаны
    - Если logger_nonblock=1 и pipe полон → writev = EAGAIN, данные assert не записаны
    - TEMP_FAILURE_RETRY повторяет только EINTR, не EPIPE/EAGAIN
    - Возврат writev_for_fatal не проверяется → abort() всё равно срабатывает
  2. Гонка закрытия pipe (шаги 6→9).
    - writev отработал, данные в буфере pipe
    - _exit(127) в основном процессе закрывает write-end pipe (fd 1,2,sayfd)
    - Процесс-шаблон тоже скоро умрёт, закрыв последний write-end
    - Логер получает EOF → exit → сброс stdio-буфера
    - Window: если планировщик вытеснил логер между read() данных и fsync()/exit() — assert на диске нет

  Единственное надёжное исправление: заменить стандартный assert на vsay(FATAL, ...). vsay для FATAL:
  - Принудительно отключает nonblock перед write (say.m:273-274: ioctl(sayfd, FIONBIO, &zero))
  - Пишет в stderrfd (оригинальный stderr/терминал) — дублирует сообщение независимо от pipe (say.m:280-281):

  if (sayfd != STDERR_FILENO && (level <= dup_to_stderr || level <= FATAL)) {
      r = write(stderrfd, buf, p);
  }

  То есть assert будет и в логе (через pipe), и в терминале (через stderrfd). Ни SIGPIPE, ни EAGAIN, ни гонка закрытия pipe
  не смогут потерять сообщение.

Текущий код с кастомным __assert_fail передан Андрею для тестирования.

❯ С какой версии glibc __assert заменён на __assert_fail?

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --oneline --all -- assert/assert.c |
      head -20)
  ⎿  66f3e9219d Update copyright dates with scripts/update-copyrights
     c1016b727a assert: Refactor assert/assert_perror
     df4e1f4a50 Fix underallocation of abort_msg_s struct (CVE-2025-0395)
     … +17 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --oneline --all --
      assert/__assert_fail.c | head -20)
  ⎿  (No output)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --oneline --all -- assert/ | head
      -30)
  ⎿  660c52dc21 test-assert-c++-variadic.cc: Disable assert_works for GCC 14.2 and 14.1
     ea37298b65 assert: Support assert as variadic macro for C++26 [PR27276]
     66f3e9219d Update copyright dates with scripts/update-copyrights
     … +23 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git show --stat 9001cb1102 | head -20)
  ⎿  commit 9001cb1102cddba54f0e84e147dfbb0356067356
     Author: Florian Weimer <fweimer@redhat.com>
     Date:   Wed Aug 3 11:41:53 2022 +0200
     … +17 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --oneline --all --oneline 581c785bf3
      -5)
  ⎿  d6a8c9d62f misc: fix lint-makefiles failures
     07122a9d8d riscv: Add RVV strlen for both multiarch and non-multiarch builds
     55873e86e1 support: Improve tst-support_descriptors compatibility with containers
     … +2 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git show 9001cb1102 -- stat | head -5; echo
      "---"; git -C /home/snc/Workplace/01-Busines…)
  ⎿  ---
     2.41.9000
     glibc-2.37
     … +3 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git tag --contains 9001cb1102 | sort -V |
      head -20)
  ⎿  2.41.9000
     glibc-2.37
     glibc-2.37.9000
     … +12 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git show 3fb895ac88 --stat | head -5; echo
      "---"; git -C /home/snc/Workplace/01-Business…)
  ⎿  commit 3fb895ac88e99201573352b1abc18db4340ecede
     Author: DJ Delorie <dj@redhat.com>
     Date:   Sat Dec 21 23:12:41 2024 -0500
     … +8 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --oneline 581c785bf3^..581c785bf3
      2>/dev/null; git -C /home/snc/Workplace/01-Bus…)
  ⎿  581c785bf3 Update copyright dates with scripts/update-copyrights
     2.41.9000
     glibc-2.35
     … +3 lines (ctrl+o to expand)

  Searched for 1 pattern, read 1 file (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --all --oneline -- assert/assert.c |
      head -20)
  ⎿  66f3e9219d Update copyright dates with scripts/update-copyrights
     c1016b727a assert: Refactor assert/assert_perror
     df4e1f4a50 Fix underallocation of abort_msg_s struct (CVE-2025-0395)
     … +17 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git show c1016b727a --stat | head -10; echo
      "==="; git -C /home/snc/Workplace/01-Busines…)
  ⎿  commit c1016b727ad0955a9c72806d6cfb4596264b6c1e
     Author: Adhemerval Zanella <adhemerval.zanella@linaro.org>
     Date:   Thu Aug 21 08:48:13 2025 -0300
     … +10 lines (ctrl+o to expand)

● Bash(git -C /home/snc/Workplace/01-Business/01-SWDev/SpectrumSoft/exts/glibc.git log --format="%H %ai %s" --all --
      assert/assert.c | head -15)
  ⎿  66f3e9219d8f86b977d9be04ad469b5d72af0da2 2026-01-01 09:32:02 -0800 Update copyright dates with scripts/update-copy
     rights
     c1016b727ad0955a9c72806d6cfb4596264b6c1e 2025-08-21 08:48:13 -0300 assert: Refactor assert/assert_perror
     … +19 lines (ctrl+o to expand)

● Полная хронология изменений assert.c в этой glibc:

  ┌────────────┬─────────┬───────────┬─────────────────────────────────────────────────────────────────────────────────┐
  │   Коммит   │  Дата   │  Версия   │                                      Суть                                       │
  ├────────────┼─────────┼───────────┼─────────────────────────────────────────────────────────────────────────────────┤
  │ 9001cb1102 │ Aug     │ glibc     │ __libc_assert_fail — внутренний assert glibc переведён на writev(STDERR_FILENO, │
  │            │ 2022    │ 2.37      │  ...)                                                                           │
  ├────────────┼─────────┼───────────┼─────────────────────────────────────────────────────────────────────────────────┤
  │ 3fb895ac88 │ Dec     │ glibc     │ Публичный __assert_fail переведён на __writev(STDERR_FILENO, ...)               │
  │            │ 2024    │ 2.41      │                                                                                 │
  ├────────────┼─────────┼───────────┼─────────────────────────────────────────────────────────────────────────────────┤
  │ c1016b727a │ Aug     │ glibc     │ Рефакторинг: __assert_fail теперь вызывает __libc_assert()                      │
  │            │ 2025    │ 2.43      │                                                                                 │
  └────────────┴─────────┴───────────┴─────────────────────────────────────────────────────────────────────────────────┘

  До glibc 2.41 (Dec 2024): __assert_fail использовал __fxprintf(stderr, ...) → через FILE* stderr с буферизацией. Мой
  первоначальный анализ был бы отчасти верен для этой версии — но не для текущей.

  С glibc 2.41: writev(STDERR_FILENO, ...) напрямую в fd 2, без FILE*.

  Про __assert (старый C89, int __line) vs __assert_fail (C99, unsigned int __line + const char *function): __assert_fail
  появился в glibc 2.5 (2006), старый __assert до сих пор объявлен в assert.h:106 для обратной совместимости, но в assert.c
  его реализации уже нет.

### Повторный анализ но уже с deepseek-v4-pro и немного переформулированной задачей

Были выявлены потенциальные падения без лога при проблемах передачи данных от
родительского процесса к дочернему и SIGSEGV при использовании некоторых переменных.
Замечания логичные и они исправлены. Код передан Андрею на тестирование. Текущие
задачи закрываю, если надо, то переоткрою.
