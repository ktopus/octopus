#include <stat.h>
#include <cfg/octopus.h>

//
// Если собрана поддержка настройки размера страницы slab-аллокатора
//
#if CFG_slab_alloc_slab_power
#define SALLOC_PAGE_SIZE ((size_t)1 << cfg.slab_alloc_slab_power)
#endif

#include <third_party/salloc/salloc.c>

static int g_salloc_stat_report_base = -1;

static void
salloc_stat_report_do (const char* _name, int _len, double _value)
{
	assert (g_salloc_stat_report_base >= 0);

	stat_report_gauge (g_salloc_stat_report_base, _name, _len, _value);
}

void
salloc_stat_report_cb (int _base, void* _data _unused_)
{
	g_salloc_stat_report_base	= _base;
	salloc_stat_report (salloc_stat_report_do);
	g_salloc_stat_report_base = -1;
}
