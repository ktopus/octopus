#include <stat.h>
#include <cfg/octopus.h>

//
// Если собрана поддержка настройки размера страницы slab-аллокатора
//
#if CFG_slab_alloc_slab_power
#define SALLOC_PAGE_SIZE ((size_t)1 << cfg.slab_alloc_slab_power)
#endif

#include <third_party/salloc/salloc.c>
