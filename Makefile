obj += src/iproto.o
obj += mod/stranslate/stranslate.o

cfg_tmpl += cfg/iproto.cfg_tmpl

mod/stranslate/stranslate.o: mod/stranslate/stranslate_version.h
