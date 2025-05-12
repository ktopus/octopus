include $(VPATH)/src/index/Makefile

obj += src/objc.o
obj += src/coro.o
obj += src/fiber.o

obj += src/palloc.o
obj += src/pickle.o
obj += src/salloc.o
obj += src/say.o
obj += src/stat.o
obj += src/sysstat.o

obj += src/graphite.o

obj += src/octopus_ev.o
obj += src/tbuf.o
obj += src/util.o
obj += src/assoc.o
obj += src/octopus.o
obj += src/errcode.o

obj += src/iproto.o
obj += src/iproto_mbox.o
obj += src/net_buf.o
obj += src/net.o
obj += src/net_io.o
obj += src/net_egress.o
obj += src/net_egress_iproto.o
obj += src/net_service.o
obj += src/net_service_iproto.o
obj += src/net_service_iproto_sharded.o

obj-log-io += src/log_io.o
obj-log-io += src/log_io_xfile.o
obj-log-io += src/log_io_xlog.o
obj-log-io += src/log_io_wlog.o
obj-log-io += src/log_io_reader.o
obj-log-io += src/log_io_executor.o
obj-log-io += src/log_io_run_crc.o
obj-log-io += src/log_io_slocker.o
obj-log-io += src/log_io_recovery.o
obj-log-io += src/log_io_notify.o
obj-log-io += src/log_io_rpool.o
obj-log-io += src/log_io_raft.o

ifeq (1,$(HAVE_RAGEL))
	dist-clean += src/admin.m
	dist += src/admin.m
endif

$(obj): XCFLAGS += -DOCTOPUS

src/octopus.o: octopus_version.h

# no warns at all: it complains even with -Wall
no-extra-warns += src/octopus_ev.o
src/octopus_ev.o: XCFLAGS := -U_FORTIFY_SOURCE -Wno-all

ifneq ($(findstring src/log_io_recovery.o,$(obj)),)
  obj += src/spawn_child.o
  src/octopus.o: XCFLAGS += -DOCT_RECOVERY=1
  src/net_egress_iproto.o: XCFLAGS += -DOCT_RECOVERY=1
endif

ifneq ($(findstring src/spawn_child.o,$(obj)),)
  src/octopus.o: XCFLAGS += -DOCT_SPAWNER=1
endif

ifneq ($(findstring src/onlineconf.o,$(obj)),)
  obj += third_party/ckv/ckv.o
endif

ifneq ($(findstring src/index/base.o,$(obj)),)
  src/net_service_iproto_sharded.o: XCFLAGS += -DOCT_INDEX=1
endif

ifneq ($(findstring src/net_service.o,$(obj)),)
  src/net_service.o: XCFLAGS += -DNET_SERVICE_DISABLE_PREPROCESS_STAT=1
#  src/net_service.o: XCFLAGS += -DNET_SERVICE_DISABLE_POSTPROCESS_STAT=1
endif

ifneq ($(findstring src/net_service_iproto.o,$(obj)),)
  src/net_service_iproto.o: XCFLAGS += -DNET_SERVICE_IPROTO_DISABLE_PREPROCESS_STAT=1
#  src/net_service_iproto.o: XCFLAGS += -DNET_SERVICE_IPROTO_DISABLE_POSTPROCESS_STAT=1
endif

ifneq ($(findstring src/net_service_iproto_sharded.o,$(obj)),)
  src/net_service_iproto_sharded.o: XCFLAGS += -DNET_SERVICE_IPROTO_SHARDED_DISABLE_PREPROCESS_STAT=1
#  src/net_service_iproto_sharded.o: XCFLAGS += -DNET_SERVICE_IPROTO_SHARDED_DISABLE_POSTPROCESS_STAT=1
endif

ifneq (,$(TRACE))
	obj += src/trace.o
	$(TRACE): XCFLAGS += -finstrument-functions
	XLDFLAGS += -Wl,-Map=octopus.map
endif

ifneq (,$(GRAPHITE_ADDR))
  src/graphite.o: XCFLAGS += -DGRAPHITE_ADDR=$(GRAPHITE_ADDR)
endif
