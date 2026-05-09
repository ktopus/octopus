## Падение на тестах Андрея

В тесте создаются 20 шардов с 2 репликами и рафтом, чуть чуть наливаются данные,
а потом у всех шардов переключают лидера на реплику. так вот на одном инстансе
случился затуп диска, вылез too long IPROTO_SHARDS_BLOCK_OP:65442 0.684 sec,
а другой инстанс в ответ на это сначала свалился в фолловера, а затем и в корку.

box16033: in log: 1778151518.239 13955 169/rcvr/nop_hb/worker [primary] W> raft_log_entry_approve: shard:15 can't got enought votes for ssn:60 but keep it in internal log for later use
box16033: Error in log: 1778151518.239 13955 169/rcvr/nop_hb/worker log_io_raft.m:4731 [primary] E> raft_submit: shard:15 can't submit record, fallback into follower role
box16033: Error in log: 1778151518.439 13955 264/raft/watch log_io_raft.m:2666 [primary] F> Assertion failed: ((&le->waiters)->tqh_first == ((void *)0)) && ((le->flags&(1 << 3)) != 0), function raft_as_candidate

(gdb) bt
#0  0x00007fe016bce207 in raise () from /lib64/libc.so.6
#1  0x00007fe016bcf8f8 in abort () from /lib64/libc.so.6
#2  0x000000000047e132 in vpanic (status=status@entry=1, file=file@entry=0x55a341 "src/log_io_raft.m", line=line@entry=2666,
    error=error@entry=0x0,
    backtrace=0x8bf420 <g_backtrace_buf> "        - { fn: 0x492e80, pc: 0x492ea2, sym: 'tnt_backtrace+34' }\r\n        - { fn: 0x47e140, pc: 0x47e1c9, sym: '_panic+137' }\r\n        - { fn: 0x47e3e0, pc: 0x47e3fe, sym: '__assert_fail+30' }\r\n     "..., format=format@entry=0x5783d0 "Assertion failed: %s, function %s", ap=0x7fe01605ce68) at src/say.m:379
#3  0x000000000047e1ea in _panic (file=file@entry=0x55a341 "src/log_io_raft.m", line=line@entry=2666,
    format=format@entry=0x5783d0 "Assertion failed: %s, function %s") at src/say.m:392
#4  0x000000000047e3fe in __assert_fail (
    _assertion=_assertion@entry=0x55b330 "((&le->waiters)->tqh_first == ((void *)0)) && ((le->flags&(1 << 3)) != 0)",
    _file=_file@entry=0x55a341 "src/log_io_raft.m", _line=_line@entry=2666,
    _function=_function@entry=0x55d3a0 <__PRETTY_FUNCTION__.12561> "raft_as_candidate") at src/say.m:421
#5  0x000000000043e548 in raft_as_candidate (_self=_self@entry=0x2a30860, _term=3) at src/log_io_raft.m:2666
#6  0x000000000044282e in raft_watch (_ap=<optimized out>) at src/log_io_raft.m:5362
#7  0x0000000000478631 in fiber_loop (_self=0x2a27f40) at src/fiber.m:987
#8  0x0000000000417995 in coro_init () at third_party/libcoro/coro.c

Источник проблемы - быстрые перевыборы после сбоя на лидере. Реализовано
исправление. Передано для тестирования Андрею.

Решение переработано. После переработки решения проверка через AI показала, что
есть как относительно простые проблемы, так и потенциально более сложные.

Все найденные проблемы устранены. Передаётся Андрею для тестирования.
