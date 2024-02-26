#include <stat.h>

size_t CFG_SLAB_SIZE = 1 << 22;
#define SLAB_SIZE CFG_SLAB_SIZE
#include <third_party/salloc/salloc.c>

static int g_slab_stat_report_base = -1;

static void
slab_stat_report_do (const char* _name, int _len, double _value)
{
	stat_report_gauge (g_slab_stat_report_base, _name, _len, _value);
}

void
slab_stat_report_cb (int _base, void* _data _unused_)
{
	g_slab_stat_report_base	= _base;
	slab_stat_report (slab_stat_report_do);
	g_slab_stat_report_base = -1;
}
