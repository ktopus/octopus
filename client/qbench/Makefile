OBDIR=client/qbench

qbenchobj += $(OBDIR)/qbench.o
dep += $(call depend,$(qbenchobj))

$(qbenchobj): CFLAGS += -pthread $(CFLAGS_WARNS)
$(qbenchobj): Makefile $(sub-Makefile)

qbench_all: $(OBDIR)/qbench
$(OBDIR)/qbench: $(qbenchobj)
	$(E) "CXX	$@"
	$(Q)$(CXX) -pthread $(LDFLAGS) $^ $(LIBS) -o $@

ifeq ($(shell uname -s), Linux)
$(OBDIR)/qbench: LDFLAGS += -lrt
endif

clean: clean_qbench
clean_qbench:
	$(E) "CLEAN	client/qbench"
	$(Q)rm -f $(qbenchobj)
	$(Q)rm -f $(OBDIR)/qbench
