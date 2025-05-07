/**
 * @brief Коллектор ответов на запросы
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <say.h>

#include <iproto_mbox.h>

void
iproto_mbox_reset (struct iproto_mbox* _mbox)
{
	assert (_mbox);
	assert (LIST_EMPTY (&_mbox->consumers));

	//
	// Помечаем все отправленные запросы, ожидающие ответов как
	// ORPHAN и отключаем их от коллектора
	//
	iproto_future_orphans (&_mbox->waiting);

	//
	// Очищаем список полученных запросов
	//
	struct iproto_future* future;
	struct iproto_future* t;
	TAILQ_FOREACH_SAFE (future, &_mbox->mqueue, link, t)
	{
		mbox_remove (_mbox, future, link);
		iproto_future_free (future);
	}

	//
	// Сбрасываем число отправленных запросов
	//
	_mbox->sent = 0;
}

void
iproto_mbox_put (struct iproto_mbox* _mbox, struct iproto_future* _f)
{
	assert (_mbox);
	assert (_f);
	assert (!_f->link.tqe_prev);

	mbox_put (_mbox, _f, link);
}

struct iproto*
iproto_mbox_peek (struct iproto_mbox* _mbox)
{
	assert (_mbox);

	struct iproto_future* future = mbox_peek (_mbox);
	return future ? future->msg : NULL;
}

struct iproto*
iproto_mbox_get (struct iproto_mbox *_mbox)
{
	assert (_mbox);
	assert (_mbox->sent >= 0);
	assert (_mbox->sent >= mbox_count (_mbox));

	struct iproto* msg = NULL;
	struct iproto_future* future = mbox_get (_mbox, link);
	if (future)
	{
		msg = future->msg;
		iproto_future_free (future);

		assert (_mbox->sent > 0);
		--_mbox->sent;
	}

	return msg;
}


/**
 * @brief Ждать прихода заданного количества сообщений на mbox, таймаута
 *        или прерывания с помощью fiber_resume/wake (..., NULL)
 *
 * @return 1 - если было получено заданное количество сообщений (будет
 *             возвращено в том числе и при задании __count == 0),
 *         0 - если ожидание завершилось по таймауту и
 *        -1 - если ожидание было прервано.
 */
#define mbox_timedwait_new(__mbox, __count, __timeout)                            \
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

int
iproto_mbox_wait (struct iproto_mbox* _mbox, int _count, double _timeout)
{
	assert (_mbox);

	if ((_count <= 0) || (_count > _mbox->sent))
		_count = _mbox->sent;

	return mbox_timedwait_new (_mbox, _count, _timeout);
}

register_source ()
