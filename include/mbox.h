/**
 * @brief Шаблон упорядоченной очереди сообщений
 *
 * @author Teodor Sigaev
 * @author Yuriy Vostrikov
 *
 * Очередь сообщений гарантирует объединение поступающих сообщений в очередь
 * и их обработку в порядке поступления. При этом обрабатывать сообщения может
 * не одна нить, а множество, которые извлекают сообщения из очереди.
 *
 * Это более развёрнутый механизм обмена сообщениями, когда fiber_wake уже не
 * хватает.
 */
#ifndef __MBOX_H
#define __MBOX_H

#include <third_party/queue.h>

#include <octopus_ev.h>
#include <util.h>
#include <fiber.h>

/**
 * @brief Регистратор обработчика сообщений
 */
struct mbox_consumer
{
	/**
	 * @brief Поле для связывания обработчиков в список
	 *
	 * Порядок запуска обработчиков при поступлении сообщений считается
	 * несущественным, поэтому используется LIST.
	 *
	 * Однако учитывается, что обработчик может быть прерван внешним по
	 * отношению к mbox синхронным сообщением или сигналом, поэтому для
	 * простоты удаления его из списка используется двусвязный а не односвязный
	 * список.
	 */
	LIST_ENTRY(mbox_consumer) link;

	/**
	 * @brief Дескриптор обработчика
	 */
	struct Fiber* fiber;

	/**
	 * @brief КОличество сообщений в очереди при достижении которого
	 *        будет запущен данных обработчик
	 */
	int msg_count;
};

/**
 * @brief Объявление типа очереди сообщений заданного типа
 */
#define MBOX(__name, __type)                    \
	struct __name                               \
	{                                           \
		LIST_HEAD  (, mbox_consumer) consumers; \
		TAILQ_HEAD (, __type)        mqueue;    \
		int msg_count;                          \
	}

/**
 * @brief Инициализатор очереди сообщений при объявлении переменной
 */
#define MBOX_INITIALIZER(__name)                     \
	{                                                \
		LIST_HEAD_INITIALIZER  ((__name).consumers), \
		TAILQ_HEAD_INITIALIZER ((__name).mqueue),    \
		0                                            \
	}

/**
 * @brief Инициализатор очереди сообщений для ранее объявленной переменной
 */
#define mbox_init(__mbox)                  \
	({                                     \
		LIST_INIT  (&(__mbox)->consumers); \
		TAILQ_INIT (&(__mbox)->mqueue);    \
		(__mbox)->msg_count = 0;           \
	})

/**
 * @brief Количество сообщений в очереди
 */
#define mbox_count(__mbox) ((__mbox)->msg_count)

/**
 * @brief Поместить сообщение в очередь с асинхронным уведомлением исполнителей
 *
 * Здесь предполагается, что сообщение имеет поле __link, предназначенное для
 * связи сообщений в список.
 *
 * Конкретный исполнитель будет уведомлен о поступлении сообщения в очередь
 * только если число сообщений в очереди достигнет заданное для исполнителя
 * ограничение.
 */
#define mbox_put(__mbox, __msg, __link)                         \
	({                                                          \
		TAILQ_INSERT_TAIL (&(__mbox)->mqueue, (__msg), __link); \
		++(__mbox)->msg_count;                                  \
		struct mbox_consumer* c;                                \
		LIST_FOREACH(c, &(__mbox)->consumers, link)             \
		{                                                       \
			if ((__mbox)->msg_count >= c->msg_count)            \
				fiber_wake (c->fiber, (__msg));                 \
		}                                                       \
	})

/**
 * @brief Тип сообщений для заданной очереди
 */
#define mbox_msgtype(__mbox) typeof ((__mbox)->mqueue.tqh_first)

/**
 * @brief Удалить заданное сообщение из очереди
 */
#define mbox_remove(__mbox, __msg, __link)                      \
	({                                                          \
		TAILQ_REMOVE (&(__mbox)->mqueue, (__msg), __link);      \
		memset (&(__msg)->__link, 0, sizeof ((__msg)->__link)); \
		--(__mbox)->msg_count;                                  \
	})

/**
 * @brief Полная очистка очереди сообщений
 */
#define mbox_clear(__mbox, __link)                               \
	({                                                           \
		mbox_msgtype(__mbox) msg, tmp;                           \
		TAILQ_FOREACH_SAFE (msg, &(__mbox)->mqueue, __link, tmp) \
			mbox_remove ((__mbox), msg, __link);                 \
	})

/**
 * @brief Получить первое сообщение в очереди без его удаления из очереди
 */
#define mbox_peek(__mbox) TAILQ_FIRST (&(__mbox)->mqueue);

/**
 * @brief Извлечь первое сообщение из очереди с удалением
 */
#define mbox_get(__mbox, __link) \
	({ \
		mbox_msgtype(__mbox) msg = TAILQ_FIRST (&(__mbox)->mqueue);	\
		if (msg)                                                    \
			mbox_remove ((__mbox), msg, __link);                    \
		msg;                                                        \
	})

/**
 * @brief Ждать прихода заданного количества сообщений на mbox, таймаута
 *        или прерывания с помощью fiber_resume/wake (..., NULL)
 *
 * @return 1 - если было получено заданное количество сообщений (будет
 *             возвращено в том числе и при задании __count == 0),
 *         0 - если ожидание завершилось по таймауту
 *        -1 - если ожидание было прервано NULL-сообщением.
 */
#define mbox_timedwait(__mbox, __count, __timeout)                                \
({                                                                                \
	typeof (__mbox) _0_mbox = (__mbox);                                           \
	ev_tstamp _0_timeout = (__timeout);                                           \
	int _0_count = (__count);                                                     \
	struct mbox_consumer _0_consumer = { .fiber = fiber, .msg_count = _0_count }; \
	ev_timer _0_w = { .coro = 1 };                                                \
	if (_0_timeout > 0)                                                           \
	{                                                                             \
		ev_timer_init (&_0_w, (void*)fiber, _0_timeout, 0);                       \
		ev_timer_start (&_0_w);                                                   \
	}                                                                             \
	mbox_msgtype (_0_mbox) _0_msg = TAILQ_FIRST (&_0_mbox->mqueue);               \
	LIST_INSERT_HEAD (&_0_mbox->consumers, &_0_consumer, link);                   \
	while (_0_mbox->msg_count < _0_count)                                         \
	{                                                                             \
		_0_msg = fiber_yield ();                                                  \
		if (_0_msg == (void*)&_0_w) /* timeout */                                 \
			break;                                                                \
		if (!_0_msg) /* fiber_resume/wake (..., NULL) */                          \
			break;                                                                \
	}                                                                             \
	LIST_REMOVE (&_0_consumer, link);                                             \
	ev_timer_stop (&_0_w);                                                        \
	fiber_wake_cancel (fiber);                                                    \
	((_0_msg || (_0_count == 0)) ? ((_0_msg != (void*)&_0_w) ? 1 : 0) : -1);      \
})

/**
 * @brief Ждать прихода одного ответа на mbox или прерывания с помощью
 *        fiber_resume/wake (..., NULL)
 */
#define mbox_wait(__mbox) mbox_timedwait (__mbox, 1, 0)

/**
 * @brief Сообщение для нетипизированных указателей
 */
struct msg_void_ptr
{
	TAILQ_ENTRY(msg_void_ptr) link;

	void* ptr;
};

/**
 * @brief Очередь нетипизированных указателей
 */
MBOX(mbox_void_ptr, msg_void_ptr);

#endif
