QBDIR=client/qbench

qbenchobj += $(QBDIR)/qbench.o
dep += $(call depend,$(qbenchobj))

$(qbenchobj): CFLAGS += -pthread $(CFLAGS_WARNS)
$(qbenchobj): Makefile $(sub-Makefile)

qbench_all: $(QBDIR)/qbench
$(QBDIR)/qbench: $(qbenchobj)
	$(E) "CXX	$@"
	$(Q)$(CXX) -pthread $(LDFLAGS) $^ $(LIBS) -o $@

ifeq ($(shell uname -s), Linux)
$(QBDIR)/qbench: LDFLAGS += -lrt
endif

clean: clean_qbench
clean_qbench:
	$(E) "CLEAN	client/qbench"
	$(Q)rm -f $(qbenchobj)
	$(Q)rm -f $(QBDIR)/qbench
