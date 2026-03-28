/**
 * @file
 * @brief Реализация пулов памяти с подсчётом ссылок
 * @author Roman Tokarev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#define malloc xmalloc
#define PALLOC_CHUNK_TTL 2048
#include <third_party/palloc/palloc.c>

struct palloc_pool*
palloc_pool_ref_create (struct palloc_config _cfg)
{
	assert (!_cfg.ctx);

	//
	// Счётчик ссылок инициализируем в единицу
	//
	_cfg.ctx = (void*)(uintptr_t)1;

	//
	// Создаём пул памяти как обычно
	//
	return palloc_create_pool (_cfg);
}

void
palloc_pool_ref_retain (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	palloc_ctx (_pool, (void*)(rc + 1));
}

void
palloc_pool_ref_release (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	if (rc == 1)
		palloc_destroy_pool (_pool);
	else
		palloc_ctx (_pool, (void*)(rc - 1));
}
