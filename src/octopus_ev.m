/**
 * @file
 * @brief Подсистема управления событиями, реализованая на базе libev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <coro.h>
#include <fiber.h>

#include <octopus_ev.h>
#include <third_party/libev/ev.c>

#ifdef FIBER_EV_DEBUG
#define EV_CB_LOG(_p, _to, _arg) fiber_ev_cb ((_p), (_to), (_arg))
#else
#define EV_CB_LOG(_p, _to, _arg) (void)0
#endif

void
octopus_ev_cb_invoke (void* _w, int _revents)
{
	assert (fiber == sched);
	assert (_w);

	((ev_watcher*)_w)->cb_revents = _revents;
	if (((ev_watcher*)_w)->coro)
	{
		assert (!((Fiber*)((ev_watcher*)_w)->cb)->caller);
		assert (!fiber_is_zombie ((Fiber*)((ev_watcher*)_w)->cb));

		fiber         = (Fiber*)((ev_watcher*)_w)->cb;
		fiber->caller = sched;
		fiber->coro.w = _w;
		EV_CB_LOG (((ev_watcher*)_w)->cb_src, fiber, _w);
		oc_coro_transfer (&sched->coro.ctx, &fiber->coro.ctx);
	}
	else
	{
		((ev_watcher*)_w)->cb ((ev_watcher*)_w, ((ev_watcher*)_w)->cb_revents);
	}

	//
	// ВНИМАНИЕ!!! в процессе работы обработчика события @a _w может быть очищен
	//             и удалён. Поэтому после возврата управления обратно @a _w
	//             использовать больше нельзя, так как он может указывать в
	//             область памяти, которая больше не имеет к нему никакого
	//             отношения!
	//
}
