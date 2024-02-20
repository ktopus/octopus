/**
 * @file
 * @brief Подсистема управления событиями, реализованая на базе libev
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * Надстройка над libev. От libev отличается тем, что управление может
 * передаваться не только через обратные вызовы, но и через переключение
 * на заданные нити. За выбор того или иного варианта отвечает параметр
 * @a ev::core, который должен устанавливать разработчик при настройке
 * события.
 *
 * Для того, чтобы в нити, которая получит управление, можно было обработать
 * параметр @a _revents данный параметр передаётся через поле @a ev::cb_revents.
 * Данный параметр устанавливается и при передаче управления через обратный
 * вызов просто для общности.
 *
 * @copyright Mail.RU
 */
#ifndef OCTOPUS_EV_H
#define OCTOPUS_EV_H

#define EV_MULTIPLICITY 0
#ifndef THREADS
#define EV_NO_THREADS 1
#endif

#define EV_CONFIG_H "include/config.h"

#define EV_STRINGIFY2(x) #x
#define EV_STRINGIFY(x) EV_STRINGIFY2(x)

/**
 * @brief Добавляем в обработчики событий дополнительные поля помимо
 *        стандартного поля @a data
 */
#define EV_COMMON void* data; char coro; int cb_revents; const char* cb_src;

/**
 * @brief Установка обратного вызова для события
 *
 * Дополнительно устанавливаем место настройки события для отладки.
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

#include "third_party/libev/ev.h"

#endif
