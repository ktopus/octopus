/**
 * @brief Сервис шардированных сообщений для протокола TCP/iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <stat.h>
#include <say.h>
#include <index.h>

#include <log_io_raft.h>
#include <log_io_recovery.h>

#include <net.h>
#include <net_egress_iproto.h>
#include <net_service_iproto_sharded.h>

#define STAT(_)                        \
	_(IPROTO_SHARDS_STREAM_OP_TIME, 0) \
	_(IPROTO_SHARDS_BLOCK_OP_TIME , 1) \
	_(IPROTO_SHARDS_TRANSLATE     , 2) \
	_(IPROTO_SHARDS_MSGSIZE       , 3)

enum net_service_iproto_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

/**
 * @brief Код ошибки для разных классов чтобы уменьшить количество
 *        вариантов @catch
 */
static int
exc_rc (Error* _e)
{
	if ([_e isKindOf:[IProtoError class]])
		return [(id)_e code];
#if OCT_INDEX
	if ([_e isKindOf:[IndexError class]])
		return ERR_CODE_ILLEGAL_PARAMS;
#endif
	return ERR_CODE_UNKNOWN_ERROR;
}

@implementation net_ingress_iproto_sharded
-(id)
init_with_fd:(int)_fd service:(net_service_iproto_sharded*)_s
		ctx:(const struct iproto_shard_translate_t*)_ctx
{
	[super init_with_fd:_fd service:_s];

	iproto_shards_translate_retain (net_io_wbuf (self)->ctx = _ctx);
	return self;
}

-(id)
init_with_io:(net_io*)_io service:(net_service_iproto_sharded*)_s
		ctx:(const struct iproto_shard_translate_t*)_ctx
{
	[super init_with_io:_io service:_s];

	iproto_shards_translate_retain (net_io_wbuf (self)->ctx = _ctx);
	return self;
}

-(id)
free
{
	iproto_shards_translate_release (net_io_wbuf (self)->ctx);
	return [super free];
}
@end

#define NET_SERVICE_IPROTO_SHARDED_PING      \
	(NET_SERVICE_IPROTO_NONBLOCK            |\
	 NET_SERVICE_IPROTO_SHARDED_LOCAL       |\
	 NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE)

@implementation net_service_iproto_sharded
/**
 * @brief Надо ли сообщение перенаправлять на другой инстанс
 *
 * Не смотря на то, что кажется, что данная логика дублирует логику
 * rcvr_leader_check на самом деле это не так. Здесь речь идёт не о том,
 * надо ли или нет закрывать соединение с лидером по истечении какого-то
 * времени если он не прислал подтверждение, а о том нужно или нет его в
 * принципе использовать для перенаправления запроса клиента.
 *
 * Здесь принимаем решение, что если информация от предыдущего лидера
 * слишком сильно устарела, то нам не нужно ждать появления лидера
 * вообще и лучше всё же попробовать обработать запрос локально. А
 * вот если ещё не сильно устарела, а связи с лидером нет, то необходимо
 * подождать, вдруг соединение появится.
 *
 * Однако совсем прозрачно для клиентов решить задачу не получается.
 * Есть проблемы:
 *     * часть сообщений, которые в настоящий момент обрабатываются
 *       лидером, по любому будет отклонена при потере им лидерства.
 *       Это определяется кодом log_io_raft, в котором при переходе в
 *       режим фолловера клиентам выдаётся отказ в выполнении запросов.
 *       И никак данный факт на уровне диспетчеризации сообщений не
 *       решается;
 *     * ранее проксированые на лидер сообщения, которые ждали в очереди
 *       на обработку, при потере им лидерства не будут перенаправлены
 *       далее, а будут отклонены. С одной стороны это не очень хорошо,
 *       а с другой --- гарантирует нас от появления цепочек пересылки
 *       сообщения.
 *
 * В общем получается, что всё же основной задачей проксирования является
 * перенаправление сообщений к лидеру при стабильной работе.
 */
static bool
net_service_iproto_sharded_need_route (const struct net_service_iproto_d* _d,
									   const struct iproto* _msg)
{
	assert (_d && !(_d->flags&NET_SERVICE_IPROTO_SHARDED_LOCAL));
	assert (_msg);

	//
	// Сообщение можно перенаправить только в случае, если инстанс является
	// основным процессом
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return false;

	//
	// Частота рассылки UDP-сообщений (нужно поддерживать в синхронизации
	// с rcvr_udp_notify)
	//
	double udp_delay = cfg.nop_hb_delay/2;
	if (udp_delay < 0.5)
		udp_delay = 0.5;

	//
	// Если истёкло время актуальности данных о соединении с лидером,
	// то сообщение придётся обрабатывать локально в любом случае вне
	// зависимости от флагов обработчика запроса и состояния шарда
	//
	// Ставим данную проверку до следующей, так как она гораздо быстрее
	//
	// Обратите внимание (см. rcvr_leader_check и rcvr_route_info), что
	// проксирование сообщений мы прекращаем раньше, чем закрываем соединение
	// с лидером в случае его потери. Однако при приходе от лидера сообщения
	// о том, что он перестал быть лидером (MSG_PING_NL) мы закрываем
	// соединение с обновлением времени актуальности информации о лидерстве.
	// Поскольку в этом случае перевыборы стартуют немедленно, то есть смысл
	// притормозить выполнение запроса и подождать пока появится новый лидер
	//
	if (rcvr_leader_alive (_msg->shard_id) < (ev_now () - 2*udp_delay))
		return false;

	//
	// Если данный шард может быть изменён/прочитан, то маршрутизация
	// не требуется
	//
	// FIXME: прибито к Raft реализации шарда. Благо у нас пока других
	//        реализаций нет
	//
	return !((_d->flags&NET_SERVICE_IPROTO_SHARDED_ONLEADER) ?
				raft_is_writeable (rcvr_shard (_msg->shard_id)) :
				raft_is_readable  (rcvr_shard (_msg->shard_id)));
}

/**
 * @brief Ожидание маршрута для передачи сообщения
 *
 * Может вызываться только из функции postprocess, которая запускается
 * в отдельном исполнителе. В результате работы данной функции не
 * обязательно сообщение нужно будет перенаправлять на другой инстанс.
 * Может оказаться так, что в итоге его можно обработать локально.
 *
 * Если возвращает nil, значит сообщение нужно обрабатывать локально,
 * иначе возвращается соединение с лидером, которому можно перенаправить
 * сообщение. В случае невозможности дождаться лидера или прерывания
 * работы исполнителя выбрасывается исключение.
 */
static net_egress_iproto*
net_service_iproto_sharded_wait4route (enum PortType _ptype, net_io* _io,
									   const struct net_service_iproto_d* _d,
									   const struct iproto* _msg)
{
	assert (fiber != sched);
	assert (_io);
	assert (_d && !(_d->flags&NET_SERVICE_IPROTO_SHARDED_LOCAL));
	assert (_msg);

	//
	// Ждём минимум 4*nop_submit_delay. Данная задержка должна быть больше,
	// чем максимальная задержка рассылки конфигурации в raft_as_leader
	// (сейчас 2*nop_submit_delay). Так же она должна быть на 2*nop_submit_delay
	// больше чем задержка в передаче лидерства
	//
	// Данная задержка нужна в основном для бесшовной смены лидера по команде
	// администратора, а не для ожидания завершения автоматической смены лидера
	// в результате перевыборов для шардов в режиме RAFT, которая может
	// выполняться очень долго. Поэтому делать её слишком большой нет смысла.
	// Однако она должна быть достаточной, чтобы лидер успел переехать
	//
	ev_tstamp deadline = ev_now () + 4*cfg.nop_submit_delay;

	//
	// Постоянно повторяем полную проверку, поскольку может оказаться,
	// что через какое-то время сообщение и не надо никуда перенаправлять
	//
	for (;;)
	{
		//
		// Сообщение можно обработать локально
		//
		if (!net_service_iproto_sharded_need_route (_d, _msg))
			break;

		//
		// Если соединение-инициатор запроса закрыто, то можно ничего
		// не ждать и не перенаправлять так как результат уже никому
		// не интересен
		//
		if (net_io_is_closed (_io))
			break;

		//
		// Есть связь с лидером, можно пересылать сообщение
		//
		net_egress_iproto* to = rcvr_leader_egress (_msg->shard_id, _ptype);
		if (to)
			return to;

		//
		// Локально сообщение не обработать и лидера нет. Придётся
		// немного подождать и можно снова посмотреть
		//
		if (fiber_sleep (cfg.nop_submit_delay/4) < 0)
			iproto_raise (ERR_CODE_LEADER_UNKNOW, "no route, cancelled");

		//
		// Истекло время ожидания
		//
		if (deadline < ev_now ())
			iproto_raise (ERR_CODE_LEADER_UNKNOW, "no route, timeout");
	}

	return nil;
}

/**
 * @brief Препроцессор
 */
static u16
net_service_iproto_sharded_preprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);

	net_service_iproto_sharded* self = (net_service_iproto_sharded*)_s;

	//
	// Проверяем валидность сообщения в начале входного буфера. Если
	// сообщение невалидно, то закрываем соединение
	//
	if (!net_service_iproto_msg_is_valid (_io))
	{
		[_io close];
		return 0;
	}

	//
	// Входной буфер соединения
	//
	struct vbuf* rbuf = net_io_rbuf (_io);
	//
	// Выходной буфер соединения
	//
	struct net_wbuf* wbuf = net_io_wbuf (_io);

	//
	// Первое сообщение в буфере
	//
	// Если полного сообщения нет, то убираем соединение из очереди
	// обработки и идём на ожидание данных от клиента
	//
	struct iproto* msg0 = iproto_peek (rbuf);
	if (!msg0)
		return 0;

	//
	// Если сообщение было переслано другим инстансом, то
	// распаковываем его
	//
	struct iproto* msg = msg0;
	if ((msg->msg_code == MSG_IPROXY) && (msg->data_len >= sizeof (struct iproto)))
		++msg;

	//
	// Ищем обработчик для исходного сообщения
	//
	const struct net_service_iproto_d* d = net_service_iproto_find (self, msg->msg_code);
	if (d)
	{
		//
		// Если это прямое а не пересланное сообщение
		//
		if (msg == msg0)
		{
			//
			// Если обработчик сообщения допускает трансляцию идентификатора
			// шарда и трансляция задана, то транслируем идентификатор шарда.
			// Это автоматически приведёт к обратной трансляции идентификатора
			// шарда в ответе на любом из последующих этапов
			//
			// Это нужно и для локально обрабатываемых сообщение (и NONBLOCK
			// и нет) и для пересылаемых (они уйдут уже с новым идентификатором
			// шарда, но вот пересылаемые ответы будут оттранслированы обратно)
			//
			// Меняем заголовок сообщения прямо в буфере! Так оно и пойдёт
			// дальше по этапам
			//
			if (!(d->flags&NET_SERVICE_IPROTO_SHARDED_NOTRANSLATE) &&
				(msg->shard_id != iproto_shard_to (msg->shard_id, wbuf->ctx)))
			{
				msg->shard_id_translated = 1;
				msg->shard_id            = iproto_shard_to (msg->shard_id, wbuf->ctx);

				stat_sum_static (g_statbase, IPROTO_SHARDS_TRANSLATE, 1);
			}
		}

		//
		// Если для обработчика сообщения не установлен флаг только локальной
		// его обработки (то есть сообщение можно перенаправить)
		//
		if (!(d->flags&NET_SERVICE_IPROTO_SHARDED_LOCAL))
		{
			//
			// Если сообщение нужно перенаправить на другой инстанс
			//
			if (net_service_iproto_sharded_need_route (d, msg))
			{
				//
				// Если это перенаправленный запрос, то сразу обламываем
				// клиента, так как обнаружена цепочка пересылок
				//
				if (msg != msg0)
				{
					vbuf_ltrim (rbuf, sizeof (*msg0));
					iproto_error (wbuf, iproto_get (rbuf), ERR_CODE_LEADER_UNKNOW,
									"iproto message route loop");

					//
					// Если в буфере остался заголовок следующего сообщения,
					// то его нужно проверить
					//
					return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
								NET_SERVICE_PROCESS_AGAIN : 0;
				}

				//
				// Иначе если есть соединение с лидером, то пересылаем
				// сообщение ему
				//
				net_egress_iproto* to = rcvr_leader_egress (msg->shard_id, self->m_ptype);
				if (to)
				{
					msg = iproto_get (rbuf);
					if (!net_egress_iproto_send_from (to, (net_ingress_iproto*)_io, d->name,
													  MSG_IPROXY, msg, NULL, 0))
					{
						iproto_error (wbuf, msg, ERR_CODE_LEADER_UNKNOW,
										"can't route iproto message");
					}

					//
					// Если в буфере остался заголовок следующего сообщения,
					// то его нужно проверить
					//
					return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
								NET_SERVICE_PROCESS_AGAIN : 0;
				}

				//
				// Связи с лидером нет но может ещё появится или можно
				// будет обработать сообщение локально, поэтому
				// отправляем сообщение на постпроцессинг, где можно
				// подождать появления лидера или изменения условий.
				// Препроцессор ждать не должен!
				//
				u16 f = NET_SERVICE_POSTPROCESS;
				//
				// Если в буфере находится заголовок следующего сообщения, то
				// его нужно проверить
				//
				if (vbuf_len (rbuf) >= (iproto_size (msg) + (int)sizeof (struct iproto)))
					f |= NET_SERVICE_PROCESS_AGAIN;

				return f;
			}
		}

		//
		// Если это пересланное сообщение, то выбрасываем из буфера
		// заголовок прокси сообщения, он в любом случае больше не
		// понадобится
		//
		if (msg != msg0)
			vbuf_ltrim (rbuf, sizeof (*msg0));

		//
		// Последующая обработка ничем не отличается от процедуры в
		// родительском классе, но её приходится дублировать здесь,
		// так как возможно была выполнена трансляция шарда да и
		// функция родительского класса не доступна. Ну и многие
		// вещи уже сделаны и нет смысла их повторять
		//
		if (d->flags&NET_SERVICE_IPROTO_NONBLOCK)
		{
#if CFG_warn_ev_time
			ev_tstamp a = 0.0;
			if (cfg.warn_ev_time > BACKEND_MINTIME)
				a = ev_time ();
#endif

			//
			// Забираем запрос из буфера
			//
			msg = iproto_get (rbuf);
			//
			// Статистика по размеру запросов
			//
			stat_aggregate_static (g_statbase, IPROTO_SHARDS_MSGSIZE, iproto_size (msg));

			//
			// Запускаем обработку сообщения с маркировкой и обрезкой при
			// ошибках
			//
			struct net_wbuf_mark mark;
			net_wbuf_mark (wbuf, &mark);
			@try
			{
				d->cb (wbuf, msg, d->data);
			}
			@catch (Error* e)
			{
				net_wbuf_cut (wbuf, &mark);

				char at[256];
				at[sizeof (at) - 1] = '\0';
				if ([e file])
					snprintf (at, sizeof (at) - 1, " at:%s[%d]", [e file], [e line]);

				say_error ("%s/%s: shard:%"PRIu16" peer:%s code:0x%"PRIx32" reason:%s%s%s%s",
						   [[self class] name], "preprocess", msg->shard_id_full,
						   net_io_peer (_io), exc_rc (e), [e reason], at,
						   [e backtrace] ? " backtrace:\n" : "",
						   [e backtrace] ? [e backtrace] : "");
				iproto_error (wbuf, msg, exc_rc (e), [e reason]);
				[e release];
			}
			@catch (...)
			{
				net_wbuf_cut (wbuf, &mark);

				say_error ("%s/%s: peer:%s unknown exception", [[self class] name],
						   "preprocess", net_io_peer (_io));
				iproto_error (wbuf, msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
			}

#if CFG_warn_ev_time
			if (a > 0.0)
			{
				ev_tstamp dtime = ev_time () - a;
				if (dtime > cfg.warn_cb_time)
					say_warn ("too long IPROTO_SHARDS_STREAM_OP:%i %.3f sec", msg->msg_code, dtime);
				stat_aggregate_static (g_statbase, IPROTO_SHARDS_STREAM_OP_TIME, 1000.0*dtime);
			}
#endif

			return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
						NET_SERVICE_PROCESS_AGAIN : 0;
		}

		//
		// Иначе передаём обработку запроса исполнителю
		//
		u16 f = NET_SERVICE_POSTPROCESS;
		if (vbuf_len (rbuf) >= (iproto_size (msg) + (int)sizeof (struct iproto)))
			f |= NET_SERVICE_PROCESS_AGAIN;
		return f;
	}

	//
	// Если обработчик отсутствует, то сообщаем об ошибке и удаляем сообщение
	// из буфера
	//
	net_service_iproto_unknown (wbuf, iproto_get (rbuf));
	return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
				NET_SERVICE_PROCESS_AGAIN : 0;
}

/**
 * @brief Построцессор
 */
static void
net_service_iproto_sharded_postprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);

	net_service_iproto_sharded* self = (net_service_iproto_sharded*)_s;

	//
	// Входной буфер соединения
	//
	struct vbuf* rbuf = net_io_rbuf (_io);
	//
	// Выходной буфер соединения
	//
	struct net_wbuf* wbuf = net_io_wbuf (_io);

	//
	// Извлекаем сообщение из буфера и кладём себе в память нити
	//
	// Здесь уже нет никаких прокси заголовков. Их по любому убрал
	// препроцессор. Он же выполнил трансляцию шарда, если надо
	//
	struct iproto* msg = iproto_copy (iproto_get (rbuf), NULL);
	assert (msg);

	//
	// Ищем обработчик для сообщения. Здесь он обязательно должен быть,
	// так как его отсуствие было проверено на этапе препроцессинга
	//
	const struct net_service_iproto_d* d = net_service_iproto_find (self, msg->msg_code);
	assert (d);

	//
	// Возможно исполнителю передали сообщение, которое нужно было
	// переслать, но не было лидера. Попробуем подождать и переслать
	// сообщение или выполнить локально, если пересылка не потребуется
	//
	// Функция wait4route гарантирует, что если сообщение больше не
	// требует пересылки или лидер доступен, то никакой задержки не
	// будет. Если в процессе ожидания исходное соединение было закрыто,
	// то ничего дальше обрабатывать не нужно, просто выходим
	//
	// Эта часть кода не зависит от шарда, поэтому выполняется вне
	// его блокировки!
	//
	if (!(d->flags&NET_SERVICE_IPROTO_SHARDED_LOCAL))
	{
		@try
		{
			net_egress_iproto* to = net_service_iproto_sharded_wait4route (self->m_ptype, _io, d, msg);
			if (to)
			{
				if (!net_egress_iproto_send_from (to, (net_ingress_iproto*)_io, d->name,
												  MSG_IPROXY, msg, NULL, 0))
				{
					iproto_raise (ERR_CODE_LEADER_UNKNOW, "can't route iproto message");
				}
				return;
			}

			if (net_io_is_closed (_io))
			{
				say_warn ("%s: the initial connection is closed, no request "
						  "processing is needed", __func__);
				return;
			}
		}
		@catch (Error* e)
		{
			char at[256];
			at[sizeof (at) - 1] = '\0';
			if ([e file])
				snprintf (at, sizeof (at) - 1, " at:%s[%d]", [e file], [e line]);

			say_error ("%s/%s: shard:%"PRIu16" peer:%s code:0x%"PRIx32" reason:%s%s%s%s",
					   [[self class] name], "postprocess", msg->shard_id_full,
					   net_io_peer (_io), exc_rc (e), [e reason], at,
					   [e backtrace] ? " backtrace:\n" : "",
					   [e backtrace] ? [e backtrace] : "");
			iproto_error (wbuf, msg, exc_rc (e), [e reason]);
			[e release];
			return;
		}
		@catch (...)
		{
			say_error ("%s/%s: peer:%s unknown exception", [[self class] name],
					   "postprocess", net_io_peer (_io));
			iproto_error (wbuf, msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
			return;
		}
	}

	//
	// Пересылать ничего не понадобилось, обрабатываем сообщение локально
	//
	// Синхронизируемся с другими нитями, которые работают с данным
	// шардом в зависимости от флагов обработчика либо в исключительном
	// режиме, либо в режиме разделения
	//
	struct rwlock* lock = rcvr_lock (msg->shard_id);
	if (d->flags&NET_SERVICE_IPROTO_SHARDED_WLOCK)
		wlock (lock);
	else
		rlock (lock);

	//
	// Засекаем время начала обработки
	//
#if CFG_warn_cb_time
	ev_tstamp a = 0.0;
	if (cfg.warn_cb_time > BACKEND_MINTIME)
		a = ev_time ();
#endif

	//
	// Статистика по размеру запросов. Статистику данного вида регистрирует
	// тот, кто обрабатывает запрос. Эта статистика нам нужна для того, чтобы
	// максимально точно настроить буферизацию, поэтому нам не важно был
	// ли в итоге запрос обработан или нет
	//
	stat_aggregate_static (g_statbase, IPROTO_SHARDS_MSGSIZE, iproto_size (msg));

	//
	// Запускаем обработку сообщения с выводом результата во временный
	// буфер но с контекстом исходного буфера для персональной трансляции
	// шардов
	//
	struct net_wbuf twb;
	net_wbuf_init (&twb);
	twb.ctx = wbuf->ctx;
	@try
	{
		//
		// Локальный шард может находиться на этапе реконфигурации,
		// поэтому нужно подождать пока реконфигурация завершится
		//
		// Если ничего ждать не требуется, то данная функция просто
		// вернёт true. То, что ожидания не требуется не значит, что
		// запрос может быть выполнен
		//
		if (!rcvr_wait4alter (msg->shard_id, d->flags&NET_SERVICE_IPROTO_SHARDED_WLOCK))
		{
			say_warn ("%s: waiting of shard:%"PRIu16" availability timeout or cancell",
						__func__, msg->shard_id);

			//
			// Если завершения реконфигурации не дождались или нас
			// прервали, то в любом случае отказываем клиенту в
			// обработке сообщения
			//
			iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "shard:%"PRIu16" is not available",
								msg->shard_id);
		}

		//
		// Наконец-то запускаем локальную обработку сообщения
		//
		d->cb (&twb, msg, d->data);

		//
		// Если ошибок нет, то перемещаем результат в буфер соединения
		// для отправки клиенту
		//
		net_wbuf_concat (wbuf, &twb);
	}
	@catch (Error* e)
	{
		char at[256];
		bzero (at, sizeof (at));
		if ([e file])
			snprintf (at, sizeof (at) - 1, " at:%s[%d]", [e file], [e line]);

		say_error ("%s/%s: shard:%"PRIu16" peer:%s code:0x%"PRIx32" reason:%s%s%s%s",
				   [[self class] name], "postprocess", msg->shard_id_full,
				   net_io_peer (_io), exc_rc (e), [e reason], at,
				   [e backtrace] ? " backtrace:\n" : "",
				   [e backtrace] ? [e backtrace] : "");
		iproto_error (wbuf, msg, exc_rc (e), [e reason]);
		[e release];
	}
	@catch (...)
	{
		say_error ("%s/%s: peer:%s unknown exception", [[self class] name],
				   "postprocess", net_io_peer (_io));
		iproto_error (wbuf, msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
	}
	net_wbuf_destroy (&twb);

#if CFG_warn_cb_time
	if (a > 0.0)
	{
		//
		// Засекаем время завершения обработки
		//
		ev_tstamp dtime = ev_time () - a;
		//
		// Если общее время обработки сообщения превысило верхний предел,
		// заданный в конфигурации, то выводим предупреждение в лог
		//
		if (dtime > cfg.warn_cb_time)
			say_warn ("too long IPROTO_SHARDS_BLOCK_OP:%i %.3f sec", msg->msg_code, dtime);
		//
		// И выводим статистику
		//
		stat_aggregate_static (g_statbase, IPROTO_SHARDS_BLOCK_OP_TIME, 1000.0*dtime);
	}
#endif

	//
	// Освобождаем блокировку шарда
	//
	if (d->flags&NET_SERVICE_IPROTO_SHARDED_WLOCK)
		wunlock (lock);
	else
		runlock (lock);
}

-(id)
init_with_addr:(const char*)_addr clients:(int)_climit workers:(int)_wlimit ptype:(enum PortType)_ptype
{
	[super init_with_addr:_addr clients:_climit workers:_wlimit];
	net_service_set (self, net_service_iproto_sharded_preprocess,
						   net_service_iproto_sharded_postprocess);
	//
	// По умолчанию доступна только команда эха
	//
	net_service_iproto_register (self, MSG_PING, net_service_iproto_ping,
								 NET_SERVICE_IPROTO_SHARDED_PING);

	m_ptype = _ptype;

	return self;
}

-(net_io*)
accept_with_fd:(int)_fd
{
	assert (_fd >= 0);

	if ((m_climit > 0) && (m_climit <= m_ccount))
	{
		say_warn ("%s: clients limit %d exceeded", __func__, m_climit);
		close (_fd);
		return NULL;
	}

	return [[net_ingress_iproto_sharded alloc] init_with_fd:_fd service:self ctx:NULL];
}

-(net_io*)
accept_with_io:(net_io*)_io
{
	assert (_io);

	if ((m_climit > 0) && (m_climit <= m_ccount))
		say_warn ("%s: clients limit %d exceeded (accept anyway)", __func__, m_climit);

	return [[net_ingress_iproto_sharded alloc] init_with_io:_io service:self ctx:NULL];
}

-(net_io*)
accept_with_fd:(int)_fd ctx:(const struct iproto_shard_translate_t*)_ctx
{
	assert (_fd >= 0);

	return [[net_ingress_iproto_sharded alloc] init_with_fd:_fd service:self ctx:_ctx];
}
@end

//
// Модуль зависит от других динамических модулей, поэтому инициализация
// динамическая
//
static void
net_service_iproto_sharded_module_init (void)
{
	g_statbase = stat_register_static ("stat", g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend[] = {"net/service/iproto", NULL};
static struct tnt_module g_net_service_iproto_sharded_module =
{
	.name   = "net/service/iproto/sharded",
	.depend = g_module_depend,
	.init   = net_service_iproto_sharded_module_init,
};

register_module (g_net_service_iproto_sharded_module)
register_source ()
