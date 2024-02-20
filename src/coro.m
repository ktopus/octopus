/**
 * @file
 * @brief Надстройка над libcoro для упрощения её использования
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <string.h>
#include <assert.h>
#include <third_party/libcoro/coro.h>

#import <coro.h>

/**
 * @brief Счётчик переключений контекста
 */
#ifdef THREADS
__thread
#endif
static int g_coro_switch_cnt;

struct octopus_coro*
octopus_coro_create (struct octopus_coro* _ctx, void (*_f) (void *), void *_data)
{
	assert (_ctx != NULL);
	memset (_ctx, 0, sizeof (*_ctx));

	//
	// Создаём стек с размером, соответствующим предыдущей реализации
	//
	// Предыдущая реализация распределяет 64*PAGESIZE байт для стека. Размер
	// страницы на моём компьютере равен 4096. Итого 64*4096 = 256 Kбайт.
	// Для того, чтобы получить тоже самое с использованием функции создания
	// стека из libcore нужно задать в качестве размера 256*1024/sizeof (void*)
	//
	// По умолчанию coro_stack_alloc распределяет стек размером от 1 до 2 Мбайт,
	// что при большом количестве нитей получается многовато
	//
	if (!coro_stack_alloc (&_ctx->stack, 256*1024/sizeof (void*)))
		return NULL;

	//
	// Инициализируем контекст
	//
	coro_create (&_ctx->ctx, _f, _data, _ctx->stack.sptr, _ctx->stack.ssze);
	return _ctx;
}

void
octopus_coro_destroy (struct octopus_coro* _coro)
{
	coro_stack_free (&_coro->stack);
}

void
oc_coro_transfer (coro_context* _from, coro_context* _to)
{
	//
	// Нельзя переключать поток в самого себя, это приведёт к падению
	// программы
	//
	assert (_from && _to && (_from != _to));

	//
	// Счётчик переключения контекстов. Не обращаем внимание на переполнение,
	// так как его конкретное значение не важно и он нужен только для обнаружения
	// переключения между нитями там, где этого быть не должно (для примера
	// смотри index.lua)
	//
	g_coro_switch_cnt = (int)((unsigned)g_coro_switch_cnt + 1);

	//
	// Реальное переключение контекста
	//
	coro_transfer (_from, _to);
}

int
fiber_switch_cnt ()
{
	return g_coro_switch_cnt;
}
