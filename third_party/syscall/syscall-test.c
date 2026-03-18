#define _GNU_SOURCE
#include <stdint.h>
#include <stdio.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <x86intrin.h>

int
main()
{
	const int ITERS = 100000;
	uint32_t cpuid;
	struct timespec ts;

	//
	// "Прогреваем" одновременно версии syscall и libc
	//
	for (int i = 0; i < 10000; ++i)
	{
		syscall (SYS_clock_gettime, CLOCK_REALTIME, &ts);
		clock_gettime (CLOCK_REALTIME, &ts);
	}

	//
	// Тест 1: напрямую через интерфейс syscall
	//
	_mm_lfence ();
	uint64_t start1 = __rdtsc ();
	long sink1 = 0;
	for (int i = 0; i < ITERS; ++i)
	{
		long ret = syscall(SYS_clock_gettime, CLOCK_REALTIME, &ts);
		sink1 += ret + ts.tv_sec + ts.tv_nsec; // используем результаты для предотвращения оптимизации
	}
	uint64_t end1 = __rdtscp (&cpuid);
	_mm_lfence ();

	//
	// Тест 2: libc clock_gettime
	//
	_mm_lfence ();
	uint64_t start2 = __rdtsc ();
	long sink2 = 0;
	for (int i = 0; i < ITERS; ++i)
	{
		int ret = clock_gettime (CLOCK_REALTIME, &ts);
		sink2 += ret + ts.tv_sec + ts.tv_nsec; // используем результаты для предотвращения оптимизации
	}
	uint64_t end2 = __rdtscp (&cpuid);
	_mm_lfence ();

	//
	// Предотвращаем удаление "мёртвого" кода
	//
	if ((sink1 == 42) || (sink2 == 42))
		fprintf (stderr, "x\n");

	double cycles_per_syscall = (double)(end1 - start1) / ITERS;
	double cycles_per_libc = (double)(end2 - start2) / ITERS;

	printf ("Direct syscall cycles per call ~ %.1f\n", cycles_per_syscall);
	printf ("Libc wrapper cycles per call ~ %.1f\n", cycles_per_libc);
	printf ("Difference ~ %.1f cycles (%.1f%% %s)\n",
			cycles_per_libc - cycles_per_syscall,
			100.0 * (cycles_per_libc - cycles_per_syscall) / cycles_per_syscall,
			cycles_per_libc > cycles_per_syscall ? "slower" : "faster");

	return 0;
}
