/**
 * @file
 * @brief Подсистема управления событиями, реализованая на базе libev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * Надстройка над libev. От libev отличается тем, что в качестве реакции на
 * событие может быть не только вызвана заданная функция, но и выполнено
 * переключение на заданную нить (Fiber). За выбор в качестве реакции на
 * событие между вызовом функции и переключением на нить отвечает параметр
 * @a ev::core, который должен устанавливать разработчик при настройке события.
 *
 * Например для вызова функции по истечении одной секунды можно использовать
 * следующий код:
 * @code
 * void timeout_cb (ev_watcher* _w, inr _revents)
 * {
 *     say_info ("timer %p elapsed", _w);
 *     ev_timer_stop ((struct ev_timer*)_w);
 * }
 *
 * ...
 *
 * ev_timer timeout = { .coro = 0 };
 * ev_timer_init  (&timeout, timeout_cb, 1.0, 0);
 * ev_timer_start (&timeout);
 * @endcode
 *
 * а для переключения через одну секунду обратно на текущую нить следующий
 * код (используется глобальный указатель @a fiber):
 * @code
 * ev_timer timeout = { .coro = 1 };
 * ev_timer_init  (&timeout, (void*)fiber, 1.0, 0);
 * ev_timer_start (&timeout);
 *
 * void* w = yield ();
 * assert (w == &timeout);
 *
 * say_info ("timer %p elapsed", w);
 * ev_timer_stop (&timeout);
 * @endcode
 *
 * Во втором случае нить будет остановлена на вызове yield до тех пор, пока не
 * сработает таймер (или переключение на заданную нить не произойдёт по каким-то
 * другим причинам, что отсекается проверкой того, что вернула функция yield).
 *
 * Для того, чтобы в нити, которая получит управление, можно было обработать
 * параметр @a _revents данный параметр передаётся через поле @a ev::cb_revents.
 * Данный параметр устанавливается и при вызове функции просто для общности.
 *
 * Для отладки дополнительно определено поле @a ev::cb_src, которое заполняется
 * автоматически в месте инициализации события и может быть использовано для
 * трассировки потока событий.
 *
 * Данная надстройка требует, чтобы libev был доступен в виде исходного кода
 * и собирался вместе с приложением (libev.c будет включён при компиляции в
 * octopus_ev.m вместе со всеми бэкендами).
 *
 * @copyright Mail.RU
 */
#ifndef OCTOPUS_EV_H
#define OCTOPUS_EV_H

//
// Отключаем работу libev с несколькими циклами обработки событий одновременно.
// В рамках octopus эта возможность не используется
//
#define EV_MULTIPLICITY 0

//
// Если собирается однопоточная версия octopus, то так же отключаем многопоточные
// возможности libev, так как, по заверениям авторов, это ускоряет её работу
//
#ifndef THREADS
#define EV_NO_THREADS 1
#endif

/**
 * @brief Конфигурация libev
 *
 * libev.c собирается как часть octopus_ev.m, поэтому конфигурируется в составе
 * общего configure.ac, а не с помощью configure.ac от libev.
 *
 * Файл libev/libev.m4 должен быть включён в состав configure.ac. При обновлении
 * libev необходимо запустить скрипт autoheader, чтобы обновить config.h.in в
 * соответствии с изменённым libev/libev.m4.
 */
#define EV_CONFIG_H "include/config.h"

/**
 * @name Макросы для автоматического заполнения поля ev::cb_scr
 */
/** @{*/
#define EV_STRINGIFY2(x) #x
#define EV_STRINGIFY(x) EV_STRINGIFY2(x)
/** @*/

/**
 * @brief Добавляем в обработчики событий дополнительные поля помимо
 *        стандартного поля @a ev::data
 */
#define EV_COMMON void* data; char coro; int cb_revents; const char* cb_src;

/**
 * @brief Определяем собственный вариант установки обратного вызова для события
 *        для автоматического заполнения информации о месте, где событие было
 *        инициализировано
 */
#define ev_set_cb(ev, cb_)                                                        \
	(                                                                             \
		(ev_cb_ (ev) = (cb_)),                                                    \
		(memmove (&((ev_watcher*)(ev))->cb, &ev_cb_ (ev), sizeof (ev_cb_ (ev)))), \
		((ev)->cb_src = __FILE__ ":" EV_STRINGIFY(__LINE__))                      \
	)

/**
 * @brief Передача управления обработчику событий для libev
 *
 * @param[in] _w указатель на ev_watcher, для которого должна быть выполнена
 *               передача управления. Объявлена как void* поскольку реальное
 *               объявление типа будет выполнено только после включения
 *               ev.h, но до этого должен быть определён макрос EV_CB_INVOKE
 * @param[in] _revents дополнительная информация о событии
 */
void octopus_ev_cb_invoke (void* _w, int _revents);

/**
 * @brief Определяем передачу управления обработчику событий для libev
 */
#define EV_CB_INVOKE(_watcher, _revents) octopus_ev_cb_invoke ((_watcher), (_revents))

//
// Включаем основной заголовочный файл libev
//
#include "third_party/libev/ev.h"

#endif
