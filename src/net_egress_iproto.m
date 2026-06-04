/**
 * @brief Исходящее соединение для протокола TCP/iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <cfg/octopus.h>
#include <assoc.h>
#include <say.h>

#include <iproto.h>
#include <net.h>
#include <net_egress_iproto.h>

#include <log_io_recovery.h>

#define STAT(_)                        \
	_(IPROTO_EGRESS_OP_TIME       , 0) \
	_(IPROTO_EGRESS_OP_MBOX_TIME  , 1) \
	_(IPROTO_EGRESS_OP_PROXY_TIME , 2) \
	_(IPROTO_EGRESS_OP_ORPHAN_TIME, 3)

enum net_service_iproto_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

/**
 * @brief Общий список всех установленных исходящих соединений
 *
 * Исходящих соединений как правило немного, поэтому не заморачиваемся
 * и организуем их в обычный список, только двусвязный для ускорения
 * вставки/удаления. Поиск соединения по адресу выполняем линейным
 * проходом.
 */
static LIST_HEAD(net_egress_iproto_list, net_egress_iproto)
	g_net_egress_iproto_list = LIST_HEAD_INITIALIZER (g_net_egress_iproto_list);

/**
 * @brief Ассоциативный массив идентификаторов запросов и их
 *        дескрипторов
 *
 * Список сделан глобальным, так как не хочется тянуть в отдельном
 * соединении свой список.
 */
static struct mh_u32_t* g_sync2future = NULL;

/**
 * @brief Сгенерировать уникальный в пределах инстанса идентификатор
 *        запроса
 *
 * То, что счётчик когда нибудь переполнится и начнёт считать опять с
 * нуля не страшно, так как время жизни запроса гораздо меньше чем
 * время оборачиваемости счётчика. Тем не менее такую особенность надо
 * иметь в виду и не предполагать, что идентификаторы запросов всегда
 * только увеличиваются. То есть их можно сравнивать только на равно/
 * не равно.
 */
static u32
net_egress_iproto_sync_next ()
{
	//
	// 0 зарезервирован под неопределённое значение идентификатора
	//
	static u32 g_iproto_sync = 1;

	//
	// На всякий случай проверяем по хэшу идентификаторов, но скорее
	// всего из-за короткого времени жизни запросов это никогда не
	// понадобится
	//
	do
		++g_iproto_sync;
	while ((g_iproto_sync == 0) || mh_u32_exist (g_sync2future, g_iproto_sync));

	return g_iproto_sync;
}

@implementation net_egress_iproto
/**
 * @brief Диспетчеризация полученных сообщений
 */
static void
net_egress_iproto_resolve (net_egress_iproto* _self, struct iproto* _msg)
{
	assert (_self);
	assert (_msg);

	//
	// Сообщения с установленным битом трансляции шарда игнорируем. Это
	// внутренний флаг и он не должен передаваться по сети
	//
	if (_msg->shard_id_translated)
	{
		say_warn ("%s: reply with translate bit set from peer:%s op:0x%x sync:%u",
				  __func__, net_io_peer (_self), _msg->msg_code, _msg->sync);
		return;
	}

	//
	// Ищем в списке дескриптор запроса, соответствующий сообщению
	//
	u32 k = mh_u32_get (g_sync2future, _msg->sync);

	//
	// Если дескриптор найден
	//
	struct iproto_future* future = NULL;
	if (k != mh_end (g_sync2future))
	{
		//
		// Найденный дескриптор
		//
		future = mh_u32_value (g_sync2future, k);

		//
		// Если запрос отправлялся не по данному соединению (мало ли кто
		// по ошибке или намеренно пытается подменить ответ не на свой
		// запрос), то такой ответ игнорируем
		//
		if (future->to != _self)
		{
			say_error ("%s: unexpected reply from peer:%s, sync:%"PRIu32" is "
					   "expected to come from peer:%s", __func__,
					   net_io_peer (_self), _msg->sync, net_io_peer (future->to));
			return;
		}

		//
		// Удаляем дескриптор из глобального списка (освобождая значение sync)
		//
		mh_u32_del (g_sync2future, k);

		//
		// ... и списка отправленных по соединению
		//
		TAILQ_REMOVE (&_self->m_sended, future, link);
		bzero (&future->link, sizeof (future->link));
	}

	//
	// Если дескриптора запроса для данного сообщения уже нет или
	// никогда и не было
	//
	if (!future)
	{
		say_warn ("%s: martian reply from peer:%s op:0x%x sync:%u", __func__,
				  net_io_peer (_self), _msg->msg_code, _msg->sync);
		return;
	}

	//
	// Если для соединения установлен признак проверки кода ответа
	//
	if (_self->m_check_retcode)
	{
		struct iproto_retcode* reply = (struct iproto_retcode*)_msg;

		//
		// Если в ответе достаточно места для размещения кода ответа,
		// то проверяем его и выводим сообщение из ответа (считается,
		// что если retcode не OK, то к нему привязан текст с расшифровкой
		// ошибки)
		//
		if (reply->data_len >= sizeof (reply->ret_code))
		{
			if (reply->ret_code != ERR_CODE_OK)
				say_warn ("%s: error from peer:%s op:0x%x sync:%u 0x%x %.*s", __func__,
						  net_io_peer (_self), reply->msg_code, reply->sync, reply->ret_code,
						  (int)(reply->data_len - sizeof (reply->ret_code)), reply->data);
		}
		//
		// Иначе сообщаем от отсутствии retcode в ответе
		//
		else
		{
			say_warn ("%s: no retcode received from peer:%s op:0x%x sync:%u 0x%x %.*s",
					  __func__, net_io_peer (_self), reply->msg_code, reply->sync,
					  reply->ret_code, (int)(reply->data_len - sizeof (reply->ret_code)),
					  reply->data);
		}
	}

	//
	// Длительность ожидания ответа
	//
	ev_tstamp dtime = ev_now () - future->tstamp;

	//
	// Общая статистика об ответах на iproto-запросы
	//
	stat_aggregate_static (g_statbase, IPROTO_EGRESS_OP_TIME, 1000.0*dtime);

	//
	// Предупреждения о превышении времени ожидания ответа на запрос
	//
#if CFG_warn_egress_time
	if (dtime > cfg.warn_egress_time)
		say_warn ("too long IPROTO_EGRESS_OP:%i %.3f sec", _msg->msg_code, dtime);
#endif

	//
	// Диспетчеризация ответа в зависимости от типа дескриптора
	//
	switch (future->type)
	{
		//
		// Данный ответ ожидается на коллекторе сообщений
		//
		case IPROTO_FUTURE_MBOX:
			assert (future->mbox);

			//
			// Статистика по ответам на внутренние запросы
			//
			stat_aggregate_static (g_statbase, IPROTO_EGRESS_OP_MBOX_TIME, 1000.0*dtime);

			//
			// Удаляем запрос из списка ожидания коллектора сообщений
			//
			LIST_REMOVE (future, link_waiting);
			bzero (&future->link_waiting, sizeof (future->link_waiting));

			//
			// Копируем ответ в пул памяти коллектора. Здесь мы отдаём ответ
			// ровно в том виде, что получили ничего в нём не меняем
			//
			future->msg = iproto_copy (_msg, future->mbox->pool);

			//
			// Перемещаем дескриптор в коллектор и уведомляем его клиентов.
			// Далее за него отвечает уже коллектор
			//
			iproto_mbox_put (future->mbox, future);
			break;

		//
		// Данный ответ должен быть перенаправлен на входящее соединение
		//
		case IPROTO_FUTURE_INGRESS:
			assert (future->from);

			//
			// Статистика по ответам на проксированые запросы
			//
			stat_aggregate_static (g_statbase, IPROTO_EGRESS_OP_PROXY_TIME, 1000.0*dtime);

			//
			// Удаляем запрос из списка ожидания входящего соединения
			//
			LIST_REMOVE (future, link_waiting);
			bzero (&future->link_waiting, sizeof (future->link_waiting));

			//
			// Перенаправление ответа делаем только для незакрытых соединений
			//
			// Это чисто на всякий случай, так как такого никогда не может
			// случиться поскольку при закрытии соединения запрос будет
			// переведён в состояние IPROTO_FUTURE_ORPHAN и будет выдано
			// предупреждение orphan reply from peer
			//
			if (!net_io_is_closed (future->from))
			{
				//
				// Копируем ответ в буфер входящего соединения для отправки клиенту
				//
				struct iproto* msg = net_wbuf_add_dup (net_io_wbuf (future->from),
													   _msg, iproto_size (_msg));

				//
				// Подменяем обратно код синхронизации ответа так как это уже
				// наш ответ на исходный запрос, а не ответ сервиса на наш
				// запрос
				//
				msg->sync = future->req.sync;
				//
				// Если для исходного запроса была выполнена трансляция
				// шарда, то делаем её обратно
				//
				// Пересылка сообщения всегда делается без бита трансляции,
				// так что сбрасывать его не нужно. То, что шард оттранслирован
				// известно только по биту трансляции запроса и этот бит всегда
				// остаётся делом только данного инстанса
				//
				if (future->req.shard_id_translated)
					msg->shard_id = iproto_shard_from (msg->shard_id,
													   net_io_wbuf (future->from)->ctx);

				//
				// Запускаем отправку сообщения клиенту
				//
				net_io_start (future->from, EV_WRITE);
			}
			else
			{
				say_warn ("reply for closed connection received from "
						  "peer:%s op:0x%x sync:%u, drop it", net_io_peer (_self),
						  _msg->msg_code, _msg->sync);
			}

			//
			// Удаляем дескриптор, он больше не нужен
			//
			iproto_future_free (future);
			break;

		//
		// Данный ответ никто не ждёт либо уже либо изначально. В
		// любом случае удаляем дескриптор. Обращаться к полям
		// future:from или future:{mbox, msg} нельзя, так как они
		// уже недействительны
		//
		case IPROTO_FUTURE_ORPHAN:
			//
			// Статистика по ответам на запросы, которые никто не ждёт
			//
			stat_aggregate_static (g_statbase, IPROTO_EGRESS_OP_ORPHAN_TIME, 1000.0*dtime);

			//
			// Предупреждаем об ответе, который пришёл когда его уже не ждут
			//
			say_warn ("orphan reply from peer:%s op:0x%x sync:%u",
					  net_io_peer (_self), _msg->msg_code, _msg->sync);
		case IPROTO_FUTURE_BLACKHOLE:
			iproto_future_free (future);
			break;
	}
}

/**
 * @brief Создать новый дескриптор запроса и привязать его к данному
 *        соединению
 *
 * Созданный дескриптор имеет тип IPROTO_FUTURE_BLACKHOLE.
 */
static struct iproto_future*
net_egress_iproto_future_add (net_egress_iproto* _self, const struct iproto* _msg,
							  u32 _sync)
{
	assert (_self);
	assert (_msg);
	assert (_sync > 0);

	//
	// Распределяем и заполняем дескриптор
	//
	struct iproto_future* future = iproto_future_new ();
	future->to     = _self;
	future->sync   = _sync;
	future->tstamp = ev_now ();
	future->req    = *_msg;

	//
	// Помещаем дескриптор в глобальный кэш для быстрого поиска при
	// обработке ответа
	//
	mh_u32_put (g_sync2future, _sync, future, NULL);

	//
	// Добавляем дескриптор в конец (!!!) очереди сообщений, ожидающих
	// ответа. Таким образом у нас получается, что очередь упорядочена
	// по неубыванию времени отправки (tstamp), что позволяет очень
	// быстро чистить её от устаревших сообщений
	//
	TAILQ_INSERT_TAIL (&_self->m_sended, future, link);
	return future;
}

/**
 * @brief Привязать запрос к заданному соединению и коллектору
 *        сообщений
 */
static void
net_egress_iproto_future_mbox (net_egress_iproto* _self, struct iproto_mbox* _mbox,
							   const struct iproto* _msg, u32 _sync)
{
	assert (_self);
	assert (_msg);
	assert (_sync > 0);

	//
	// Распределяем и заполняем дескриптор
	//
	struct iproto_future* future = net_egress_iproto_future_add (_self, _msg, _sync);
	//
	// Если ответ ожидается на коллекторе сообщений
	//
	if (_mbox)
	{
		LIST_INSERT_HEAD (&_mbox->waiting, future, link_waiting);
		++_mbox->sent;

		future->type = IPROTO_FUTURE_MBOX;
		future->mbox = _mbox;
	}
}

/**
 * @brief Привязать запрос к заданному и входящему соединениям
 */
static void
net_egress_iproto_future_from (net_egress_iproto* _self, net_ingress_iproto* _from,
							   const struct iproto* _msg, u32 _sync)
{
	assert (_self);
	assert (_msg);
	assert (_sync > 0);

	//
	// Распределяем и заполняем дескриптор
	//
	struct iproto_future* future = net_egress_iproto_future_add (_self, _msg, _sync);
	//
	// Если ответ нужно перенаправить на входящее соединение
	//
	if (_from)
	{
		future->type = IPROTO_FUTURE_INGRESS;
		future->from = _from;
		net_ingress_iproto_future (future->from, future);
	}
}

/**
 * @brief Уведомление клиента об ошибке выполнения запроса
 */
static void
net_egress_iproto_future_err (net_egress_iproto* _self, struct iproto_future* _future)
{
	assert (_self);
	assert (_future);

	//
	// Текст сообщения об ошибке
	//
	static char g_error_msg[] = "bad connection or server timeout";
	//
	// Буфер под сообщение об ошибке
	//
	static char g_buf[sizeof (struct iproto_retcode) + sizeof (g_error_msg)];
	//
	// Заголовок сообщения об ошибке
	//
	static struct iproto_retcode* g_error = NULL;
	if (!g_error)
	{
		//
		// Параметры, которые инициализируются один раз при первом
		// вызове и больше не меняются при последующих вызовах
		//
		g_error = (struct iproto_retcode*)g_buf;
		g_error->data_len            = sizeof (g_error->ret_code) + sizeof (g_error_msg);
		g_error->shard_id_translated = 0;
		g_error->ret_code            = ERR_CODE_BAD_CONNECTION;
		memcpy (g_error->data, g_error_msg, sizeof (g_error_msg));
	}

	//
	// Настраиваем сообщение об ошибке под конкретный запрос
	//
	g_error->msg_code = _future->req.msg_code;
	g_error->shard_id = _future->req.shard_id;
	g_error->sync     = _future->sync;

	//
	// Отправляем сгенерированное сообщение об ошибке как ответ
	// на запрос
	//
	// Здесь ошибка будет скопирована в буфер для отправки клиенту и
	// проблем с повторным использованием статического буфера g_buf
	// при следующем вызове не возникнет из-за того, что octopus пока
	// принципиально однопоточен
	//
	net_egress_iproto_resolve (_self, (struct iproto*)g_error);
}

/**
 * @brief Очистить очередь запросов данного соединения по таймауту
 *
 * Чистятся только future. Если запрос не был ранее отправлен другому инстансу
 * (нет связи) то соответствующие данные в буфере остаются. При превышении
 * размера выходного буфера он будет полностью очищен, так что при отсутствии
 * связи копиться бесконечно запросы не будут. Если связь восстановится то
 * отправлены будут все запросы, в том числе и те, для которых были удалены
 * future. Ответы на эти запросы, соответственно, будут проигнорированы.
 */
static void
net_egress_iproto_future_cleanup (net_egress_iproto* _self, ev_tstamp _timeout)
{
	assert (_self);

	//
	// Проходим по всему списку запросов, которые ожидают ответы на
	// данном соединении
	//
	// Если период устаревания не задан, то будут удалены все запросы вне
	// зависимости от времени их отправки и статуса
	//
	struct iproto_future* future;
	struct iproto_future* t;
	TAILQ_FOREACH_SAFE (future, &_self->m_sended, link, t)
	{
		//
		// Если задан период устаревания и он больше чем время ожидания
		// очередного ответа, то завершаем цикл. Больше проверять ничего
		// не надо, время ожидания остальных запросов гарантировано меньше
		// таймаута
		//
		if ((_timeout > 0.0) && ((ev_now () - future->tstamp) < _timeout))
			break;

		//
		// Иначе отправляем в ответ на исходный запрос сообщение об
		// ошибке соединения
		//
		net_egress_iproto_future_err (_self, future);
	}

	//
	// Если таймаут равен или меньше нуля, то очередь отправленных
	// сообщений должна быть пуста
	//
	assert ((_timeout > 0.0) || TAILQ_EMPTY (&_self->m_sended));
}

/**
 *@brief Функция отправки сообщения через заданное соединение
 */
static uint32_t
net_egress_iproto_send0 (net_egress_iproto* _self, u16 _wrap, const struct iproto* _msg,
						 const struct iovec* _iov, int _iovcnt)
{
	assert (_self);
	assert (_msg);

	//
	// Чистим устаревшие запросы, считаем, что на них ответов уже не
	// дождаться. В принципе можно оставить только очистку по времени
	// и не чистить каждый раз при отправке, но и так тоже хорошо,
	// чистка это очень быстро
	//
	net_egress_iproto_future_cleanup (_self, cfg.reply_timeout);

	//
	// Выходной буфер соединения
	//
	struct net_wbuf* wbuf = net_io_wbuf (_self);

	//
	// Если превышено ограничение на размер данных в выходном буфере,
	// то дочищаем все запросы, чистим буфер и закрываем соединение
	//
	// Ничего другого сделать здесь не получится, так как не понятно
	// в каком состоянии находится связь, что уже отправлено, а что
	// ещё нет. Но запросы в любом случае получат ответы хотя бы в
	// виде сообщений об ошибках
	//
	if (wbuf->bytes > cfg.output_high_watermark)
	{
		say_error ("%s: cleanup wbuf and requests queue due output high "
				   "watermark overflow %d(%d)", __func__, wbuf->bytes,
				   cfg.output_high_watermark);

		net_egress_iproto_reset (_self);
		[_self close];
	}

	//
	// Если задано оборачивание отправляемого сообщения в сообщение с
	// дополнительным кодом, то формируем для него в буфере заголовок
	//
	// Здесь именно shard_id, а не shard_id_full, так как между инстансами
	// никогда не пересылаются запросы с установленным битом трансляции
	// шарда
	//
	struct iproto* wrap = NULL;
	if (_wrap > 0)
		wrap = iproto_msg (wbuf, _wrap, _msg->shard_id, 0);

	//
	// Копируем в буфер исходное сообщение тоже без бита трансляции
	//
	struct iproto* msg = iproto_msg (wbuf, _msg->msg_code, _msg->shard_id, 0);
	if (_msg->data_len > 0)
		net_wbuf_add_dup (wbuf, _msg->data, _msg->data_len);

	//
	// Задаём код синхронизации для сообщения
	//
	msg->sync = net_egress_iproto_sync_next ();
	if (wrap)
		wrap->sync = msg->sync;

	//
	// Копируем в буфер дополнительные данные
	//
	for (int i = 0; _iov && (i < _iovcnt); ++i)
	{
		if (_iov[i].iov_base && (_iov[i].iov_len > 0))
			net_wbuf_add_dup (wbuf, _iov[i].iov_base, _iov[i].iov_len);
	}

	//
	// Корректируем размеры сообщений
	//
	if (wrap)
		iproto_fixup (wbuf, wrap);
	iproto_fixup (wbuf, msg);

	//
	// Запускаем отправку сообщения
	//
	net_io_start (_self, EV_WRITE);
	return msg->sync;
}

/**
 * @brief Периодическая очистка устаревших запросов
 */
static void
net_egress_iproto_cleanup (ev_timer* _ev, int _revents _unused_)
{
	struct net_egress_iproto* self = container_of (_ev, net_egress_iproto, m_cleanup_ev);

	net_egress_iproto_future_cleanup (self, cfg.reply_timeout);
}

-(id)
init_with_addr:(const struct sockaddr_in*)_addr
{
	assert (_addr);

	[super init_with_addr:_addr];
	net_io_set (self, net_egress_iproto_received, NULL);

	ev_timer_init  (&m_cleanup_ev, net_egress_iproto_cleanup, 0, 1/*раз в секунду*/);
	ev_timer_start (&m_cleanup_ev);
	TAILQ_INIT (&m_sended);

	LIST_INSERT_HEAD (&g_net_egress_iproto_list, self, m_link);
	return self;
}

-(id)
free
{
	ev_timer_stop (&m_cleanup_ev);
	net_egress_iproto_future_cleanup (self, 0);

	LIST_REMOVE (self, m_link);
	bzero (&m_link, sizeof (m_link));
	return [super free];
}

bool
net_egress_iproto_received (net_io* _io, ssize_t _bytes _unused_)
{
	assert (_io);

	net_egress_iproto* self = (net_egress_iproto*)_io;

	//
	// При приходе данных разбираем все полностью полученные сообщения
	// в соответствии с отправленными через данное соединение запросами
	//
	while (iproto_peek (net_io_rbuf (self)))
	{
		//
		// Размер входящего сообщения
		//
		int sz = iproto_size (iproto_peek (net_io_rbuf (self)));

		//
		// Если в ответе пришло непонятно что, то сбрасываем все данные в
		// буферах и закрываем соединение, придётся начинать всё заново
		//
		if (sz < 0)
		{
			say_error ("%s: cleanup wbuf, rbuf and requests queue due wrong "
					   "response from peer %s, connection is closed", __func__,
					   net_io_peer (self));

			net_egress_iproto_future_cleanup (self, 0);
			net_wbuf_reset (net_io_wbuf (self));
			vbuf_reset     (net_io_rbuf (self));
			return false;
		}

		//
		// Если размер входящего сообщения превышает лимит, то сбрасываем
		// всё, закрываем соединение и пытаемся начать заново
		//
		if (sz > cfg.iproto_size_limit)
		{
			say_error ("%s: cleanup wbuf, rbuf and requests queue due iproto "
					   "response from peer %s exceed size limit %d(%d), connection "
					   "is closed", __func__, net_io_peer (self), sz,
					   cfg.iproto_size_limit);

			net_egress_iproto_future_cleanup (self, 0);
			net_wbuf_reset (net_io_wbuf (self));
			vbuf_reset     (net_io_rbuf (self));
			return false;
		}

		//
		// Извлекаем сообщение из буфера и отправляем на обработку
		//
		net_egress_iproto_resolve (self, iproto_get (net_io_rbuf (self)));
	}

	return true;
}

void
net_egress_iproto_reset (net_egress_iproto* _eg)
{
	assert (_eg);

	net_egress_iproto_future_cleanup (_eg, 0);
	net_wbuf_reset (net_io_wbuf (_eg));
}

void
net_egress_iproto_retcode (net_egress_iproto* _eg, bool _retcode)
{
	assert (_eg);

	_eg->m_check_retcode = _retcode;
}

uint32_t
net_egress_iproto_send_mbox (net_egress_iproto* _to, struct iproto_mbox* _mbox,
							 const struct iproto* _msg, const struct iovec* _iov,
							 int _iovcnt)
{
	assert (_to);
	assert (_msg);

	uint32_t sync = net_egress_iproto_send0 (_to, 0, _msg, _iov, _iovcnt);
	if (sync > 0)
		net_egress_iproto_future_mbox (_to, _mbox, _msg, sync);

	return sync;
}

uint32_t
net_egress_iproto_send_from (net_egress_iproto* _to, net_ingress_iproto* _from,
							 const struct stat_name* _name _unused_, u32 _wrap,
							 const struct iproto* _msg, const struct iovec* _iov,
							 int _iovcnt)
{
	assert (_to);
	assert (_msg);

	uint32_t sync = net_egress_iproto_send0 (_to, _wrap, _msg, _iov, _iovcnt);
	if (sync > 0)
		net_egress_iproto_future_from (_to, _from, _msg, sync);

#if OCT_RECOVERY
	if ((sync > 0) && _name)
		rcvr_proxy_stat (_msg->shard_id, _name, iproto_size (_msg) + ((_wrap > 0) ? sizeof (struct iproto) : 0));
#endif

	return sync;
}

struct iproto*
net_egress_iproto_send (net_egress_iproto* _to, const struct iproto* _msg,
						const struct iovec* _iov, int _iovcnt)
{
	assert (_to);
	assert (_msg);

	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);

	struct iproto* reply = NULL;
	if (net_egress_iproto_send_mbox (_to, &mbox, _msg, _iov, _iovcnt))
	{
		if (iproto_mbox_wait (&mbox, 0, 0) > 0)
			reply = iproto_mbox_get (&mbox);
	}

	iproto_mbox_reset (&mbox);
	return reply;
}

int
net_egress_iproto_broadcast (struct iproto_mbox* _mbox, const struct iproto* _msg,
							 const struct iovec* _iov, int _iovcnt)
{
	assert (_msg);

	int count = 0;
	net_egress_iproto* eg;
	LIST_FOREACH (eg, &g_net_egress_iproto_list, m_link)
	{
		if (net_egress_iproto_send_mbox (eg, _mbox, _msg, _iov, _iovcnt))
			++count;
	}

	return count;
}

int
net_egress_iproto_broadcast2 (net_egress_iproto* _egs[], int _egsize,
							  struct iproto_mbox* _mbox, const struct iproto* _msg,
							  const struct iovec* _iov, int _iovcnt)
{
	assert (_egs);
	assert (_msg);

	int count = 0;
	for (int i = 0; i < _egsize; ++i)
	{
		if (_egs[i] && net_egress_iproto_send_mbox (_egs[i], _mbox, _msg, _iov, _iovcnt))
			++count;
	}

	return count;
}

net_egress_iproto*
net_egress_iproto_connect (const struct sockaddr_in* _addr)
{
	assert (_addr);

	net_egress_iproto* eg;
	LIST_FOREACH (eg, &g_net_egress_iproto_list, m_link)
	{
		if (memcmp (net_egress_addr (eg), _addr, sizeof (*_addr)) == 0)
			return [eg retain];
	}

	return [[net_egress_iproto alloc] init_with_addr:_addr];
}
@end

void
net_egress_iproto_pinger (va_list _ap)
{
	static struct iproto g_ping = { .msg_code = MSG_PING };

	//
	// Период рассылки
	//
	ev_tstamp delay = va_arg (_ap, ev_tstamp);
	if (delay < 1.0)
		delay = 1.0;
	if (delay > 60.0)
		delay = 60.0;

	struct iproto_mbox mbox = IPROTO_MBOX_INITIALIZER (mbox, fiber->pool);
	for (;;)
	{
		//
		// Рассылка раз в заданный период
		//
		if (fiber_sleep (delay) < 0)
			break;

		//
		// Засекаем время начала рассылки
		//
		ev_tstamp sent = ev_now ();

		//
		// Рассылаем ping сообщение по всему списку исходящих соединений
		//
		net_egress_iproto_broadcast (&mbox, &g_ping, NULL, 0);

		//
		// Ждём прихода ответов на все отправленные запросы или прерывания
		// нити (поскольку таймаут не задан). Ждать бесконечно здесь не будем,
		// так как это гарантируется подсистемой отправки запросов и приёма
		// ответов. Тот или иной ответ будет получен за конечное время
		//
		if (iproto_mbox_wait (&mbox, 0, 0) < 0)
			break;

		//
		// Проверяем все полученные ответы
		//
		// В случае если истёк внутренний таймаут на ожидание ответа, то
		// вернётся сообщение об ошибке. Поэтому анализируем ответы
		//
		int quorum = 0;
		{
			while (mbox_count (&mbox) > 0)
			{
				struct iproto_retcode* reply = (struct iproto_retcode*)iproto_mbox_get (&mbox);
				if ((reply->data_len == sizeof (reply->ret_code)) && (reply->ret_code == ERR_CODE_OK))
				{
					++quorum;
				}
				else
				{
					if (reply->data_len < sizeof (reply->ret_code))
						say_error ("ping reply with wrong retcode size");
					else
						say_error ("ping error reply: %"PRIu32" [%.*s]", reply->ret_code,
								   (int)(reply->data_len - 1), reply->data);
				}
			}
		}

		say_info ("ping q/c:%i:%i %.4f", quorum, mbox.sent, ev_now () - sent);
		iproto_mbox_reset (&mbox);
		fiber_gc ();
	}
	iproto_mbox_reset (&mbox);
}

/**
 * @brief Инициализация модуля
 *
 * Используем динамическую инициализацию, чтобы не распределять кэш тогда,
 * когда это не нужно.
 */
static void
net_egress_iproto_module_init (void)
{
	g_sync2future = mh_u32_init (xrealloc);

	g_statbase = stat_register_static ("stat", g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend[] = {"iproto", "net/io", NULL};
static struct tnt_module g_net_egress_iproto_module =
{
	.name   = "net/egress/iproto",
	.depend = g_module_depend,
	.init   = net_egress_iproto_module_init,
};

register_module (g_net_egress_iproto_module)
register_source ()
