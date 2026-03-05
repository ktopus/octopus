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
	assert (_mbox == _f->mbox);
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

int
iproto_mbox_wait (struct iproto_mbox* _mbox, int _count, double _timeout)
{
	assert (_mbox);

	if ((_count <= 0) || (_count > _mbox->sent))
		_count = _mbox->sent;

	return mbox_timedwait (_mbox, _count, _timeout);
}

register_source ()
