obj += third_party/crc32.o
obj += third_party/daemon.o
obj += third_party/libcoro/coro.o
obj += third_party/proctitle.o
obj += third_party/gopt/gopt.o

XCPPFLAGS += -DCORO_$(CORO_IMPL)
ifneq ($(NVALGRIND),1)
	XCPPFLAGS += -DCORO_USE_VALGRIND=1
endif

no-extra-warns += third_party/libcoro/coro.o
