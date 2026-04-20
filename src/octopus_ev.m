/**
 * @file
 * @brief Подсистема управления событиями, реализованая на базе libev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <sys/time.h>

#include <coro.h>
#include <fiber.h>
#include <say.h>
#include <stat.h>

#include <octopus_ev.h>

/**
 * @brief Список констант для сбора статистики по обработке событий
 */
#define OCTOPUS_EV_STAT(_)        \
	_(QEV_PROCESS_TIME       , 0) \
	_(QEV_PROCESS_INVOKED    , 1) \
	_(QEV_PROCESS_INVOKE_TIME, 2)

/**
 * @brief Определяем константы для статических переменных
 */
enum octopus_ev_stat ENUM_INITIALIZER (OCTOPUS_EV_STAT);

/**
 * @brief Определение имён переменных
 */
static const char* const g_octopus_ev_statnames[] = ENUM_STR_INITIALIZER (OCTOPUS_EV_STAT);

/**
 * @brief Идентификатор блока переменных
 */
static int g_octopus_ev_statbase = -1;

/**
 * @brief Счётчик событий, обработанных в одном цикле
 */
static int g_octopus_ev_invoked = -1;

#ifdef FIBER_EV_DEBUG
#define EV_CB_LOG(_p, _to, _arg) fiber_ev_cb ((_p), (_to), (_arg))
#else
#define EV_CB_LOG(_p, _to, _arg) (void)0
#endif

/**
 * @brief Специализированная функция обработки всех собранных за цикл событий
 */
static void
octopus_ev_invoke_pending ()
{
	//
	// Сбрасываем счётчик событий
	//
	g_octopus_ev_invoked = 0;

	//
	// Засекаем время начала обработки очереди событий после её сбора. То есть
	// это не время одного цикла ev_run, а время обработки собранной очереди
	// событий в одном цикле ev_run
	//
#if CFG_warn_loop_time
	ev_tstamp a = 0.0;
	if (cfg.warn_loop_time > BACKEND_MINTIME)
		a = ev_time ();
#endif

	//
	// Вызываем стандартный обработчик собранной очереди событий
	//
	ev_invoke_pending ();

	//
	// Засекаем время чистого выполнения цикла обработки событий
	//
#if CFG_warn_loop_time
	ev_tstamp b = 0.0;
	if (a > 0.0)
		b = ev_time ();
#endif

	//
	// Чистим память нити обработчика событий (sched) после завершения
	// очередного цикла
	//
	assert (fiber == sched);
	fiber_gc ();

#if CFG_warn_loop_time
	if (a > 0.0)
	{
		//
		// Засекаем время завершения обработки очереди событий
		//
		ev_tstamp c = ev_time ();

		//
		// Полное время обработки очереди событий
		//
		double dtime = c - a;
		if (dtime > cfg.warn_loop_time)
			say_warn ("%s: too long loop:%.3f invoke:%.3f gc:%.3f invoked:%d",
					  __func__, dtime, b - a, c - b, g_octopus_ev_invoked);

		//
		// Статистика, дающая приблизительное представление о времени, затраченном
		// на обработку очереди событий в микросекундах. Не очень точная
		// величина из-за того, что в разных циклах может обрабатываться самый
		// разный набор событий, однако интересная для общего контроля особенно
		// по максимальному значению за период
		//
		// Пришлось выбирать микросекунды, так как это время часто так мало, что
		// даже миллисекунды (как в остальных частях программы) слишком крупная
		// величина. Менять же остальные части программы не хочется, так как уже
		// много кто это использует (в статистике, например)
		//
		stat_aggregate_static (g_octopus_ev_statbase, QEV_PROCESS_TIME, 1000000.0*dtime);
		//
		// Статистика, дающая приблизительное представление о числе событий,
		// обрабатываемых за один цикл
		//
		stat_aggregate_static (g_octopus_ev_statbase, QEV_PROCESS_INVOKED, g_octopus_ev_invoked);
	}
#endif
}

/**
 * @brief panic является макросом, поэтому определяем функцию
 */
static void
octopus_ev_panic (const char* _msg)
{
	panic ("%s: %s", __func__, _msg);
}

void
octopus_ev_init ()
{
	unsigned int backends = ev_embeddable_backends ()&ev_recommended_backends ();
	if (!backends)
		octopus_ev_panic ("can't select any ev_loop backend");

	ev_set_syserr_cb (octopus_ev_panic);
	ev_default_loop (backends|EVFLAG_SIGNALFD);

	const char* evb = NULL;
	switch (ev_backend ())
	{
		case EVBACKEND_SELECT  : evb = "select"   ; break;
		case EVBACKEND_POLL    : evb = "poll"     ; break;
		case EVBACKEND_EPOLL   : evb = "epoll"    ; break;
		case EVBACKEND_KQUEUE  : evb = "kqueue"   ; break;
		case EVBACKEND_DEVPOLL : evb = "dev/poll" ; break;
		case EVBACKEND_PORT    : evb = "port"     ; break;
		case EVBACKEND_LINUXAIO: evb = "linux/aio"; break;
		case EVBACKEND_IOURING : evb = "io/uring" ; break;
		default:                 evb = "unknown"  ; break;
	}

	//
	// Устанавливаем враппер для запуска обработчика событий с дополнительным
	// функционалом
	//
	ev_set_invoke_pending_cb (octopus_ev_invoke_pending);

	//
	// Регистрируем блок переменных для сбора статистики
	//
	g_octopus_ev_statbase = stat_register_static ("octopus", g_octopus_ev_statnames, nelem (g_octopus_ev_statnames));

	say_info ("ev_loop initialized using '%s' backend, libev version is %d.%d",
			  evb, ev_version_major (), ev_version_minor ());
}

void
octopus_ev_cb_invoke (void* _w, int _revents)
{
	assert (fiber == sched);
	assert (_w);

	ev_watcher* w = _w;
	w->cb_revents = _revents;

	//
	// Подсчитываем число обработанных событий
	//
	++g_octopus_ev_invoked;

	//
	// Чтобы ускорить проверку отключения засечки времени обработки события
	// запоминаем место его инициализации. Заодно это гарантирует что даже
	// при удалении события при обработке мы сможем вывести эту строчку в
	// лог при необходимости (все эти строки являются константными и никогда
	// не удаляются)
	//
#if CFG_warn_ev_time
	const char* cb_src = w->cb_src;
	const char* fb_src = fiber->name;

	//
	// Засекаем время начала обработки события
	//
	// На linux начиная с ядра 2.6 вызовы clock_gettime и gettimeofday,
	// которые использует ev_time, реализованы через vdso, то есть по
	// затратам аналогичны простым вызовам функций без переключения
	// в контекст ядра. Так что в принципе использование здесь замера
	// времени выполнения не должно критически повлиять на скорость
	// работы программы
	//
	ev_tstamp a = 0.0;
	if (cfg.warn_ev_time > BACKEND_MINTIME)
		a = ev_time ();
#endif

	//
	// Если данное событие ассоциировано с fiber
	//
	if (w->coro)
	{
		//
		// Нить, ожидающая данное событие
		//
		Fiber* f = (void*)w->cb;

		//
		// Из-за неправильного освобождения ресурсов при завершении
		// LUA-процедуры могут образовываться эвенторы, который связаны
		// с zombie (например для socket.lua:sbox). Это ошибка разработчика
		// LUA. Однако чтобы эта ошибка не уносила за собой весь инстанс
		// здесь проверяем мягко и только сообщаем об ошибке
		//
		// Как только эта переменная LUA будет освобождена сборщиком мусора
		// всё опять заработает корректно и эти сообщения пропадут
		//
		// Благодаря тому, что у нас fibers сразу не удаляются, в только переводятся
		// в режим zombie сама проверка здесь нормально отработает и программа
		// не упадёт
		//
		if (fiber_is_zombie (f))
		{
			say_error ("%s: there is an event, that associated with zombie fiber. "
					   "Probable there is a bug at %s", __func__, w->cb_src);
			return;
		}

		//
		// Если для события задана эпоха, то проверяем и её
		//
		if (w->epoch && (f->epoch != w->epoch))
		{
			say_error ("%s: there is an event, that associated with fiber '%s' in other epoch. "
					   "Probable there is a bug at %s", __func__, f->name, w->cb_src);
			return;
		}

		//
		// Нити, для которой установлен флаг CANCELLED события не посылаются
		//
		if (fiber_is_cancelled (f))
		{
			say_error ("%s: there is an event, that associated with cancelled fiber '%s'. "
					   "Probable there is a bug at %s", __func__, f->name, w->cb_src);
			return;
		}

		//
		// На критическом участке работы нити обработка событий запрещена
		// даже если установлен флаг игнорирования CRITICAL
		//
		if (fiber_flags (f)&FIBER_FLAGS_CRITICAL)
		{
			say_error ("%s: there is an event, that associated with fiber '%s' in critical phase. "
					   "Probably there is a bug at %s", __func__, f->name, w->cb_src);
			return;
		}

		//
		// Передаём управление заданной нити с ожиданием возврата
		//
		EV_CB_LOG (w->cb_src, f, _w);
		fiber_resume (f, _w);

		//
		// Запоминаем имя нити здесь, так как в процессе выполнения обработки
		// она могла быть завершена и связанное с ней имя могло быть удалено
		// из памяти. В этом случае она получит имя "зомби"-нити. Сами зомби
		// будут удаляться в отдельном обработчике, так что здесь можно считать,
		// что полученное имя гарантировано валидно
		//
#if CFG_warn_ev_time
		fb_src = f->name;
#endif
	}
	else
	{
		w->cb (w, w->cb_revents);
	}

	//
	// ВНИМАНИЕ!!! в процессе работы обработчика события @a _w может быть очищен
	//             и удалён. Поэтому после возврата управления обратно @a _w
	//             использовать больше нельзя, так как он может указывать в
	//             область памяти, которая больше не имеет к нему никакого
	//             отношения!
	//

	//
	// Засекаем время завершения обработки события
	//
	// Стоит иметь в виду, что здесь будут показаны fiber и обработчик, после
	// запуска которых была обнаружена проблема. На конкретное место проблемы
	// это не укажет и его придётся искать дополнительно ориентируясь на
	// участок кода, который работал от момента получения управления и до
	// момента его обратной передачи
	//
	// Статистику по времени работы одного обработчика я решил не копить, так
	// как обработчики очень разные и это будет "средняя температура по больнице"
	// которую непонятно как анализировать. Если будут выходы за границы то
	// будет конкретная информация куда смотреть. Так что данный функционал
	// имеет смысл включать только если общий график QEV_PROCESS_TIME показывает
	// какие-то проблемы. При нормальной работе данный функциона выключать не
	// имеет смысла. Впрочем он и не помешает если будет включён
	//
#if CFG_warn_ev_time
	if (a > 0.0)
	{
		ev_tstamp dtime = ev_time () - a;
		if (dtime > cfg.warn_ev_time)
			say_warn ("%s: too long event processing [%s(%s)]:%.3f",
					  __func__, cb_src, fb_src, dtime);
		stat_aggregate_static (g_octopus_ev_statbase, QEV_PROCESS_INVOKE_TIME, 1000000.0*dtime);
	}
#endif
}

#define EV_H <octopus_ev.h>
#include <third_party/libev/ev.c>

register_source ()
