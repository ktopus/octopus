/**
 * @brief Сервис сообщений для протокола TCP/iproto
 *
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#include <stat.h>
#include <say.h>

#include <log_io.h>
#include <net.h>
#include <net_service_iproto.h>

#define STAT(_)                  \
	_(IPROTO_STREAM_OP_TIME , 0) \
	_(IPROTO_BLOCK_OP_TIME  , 1) \
	_(IPROTO_CONNECTED      , 2) \
	_(IPROTO_CONNECTED_LOCAL, 3) \
	_(IPROTO_DISCONNECTED   , 4) \
	_(IPROTO_WRITTEN        , 5) \
	_(IPROTO_READ           , 6) \
	_(IPROTO_CLIENTS        , 7) \
	_(IPROTO_MSGSIZE        , 8)

enum net_service_iproto_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

static int g_net_ingress_iproto_cnt = 0;
static void
net_service_iproto_stat (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, IPROTO_CLIENTS, g_net_ingress_iproto_cnt);
}

@implementation net_ingress_iproto
/**
 * @brief Отключение клиента от всех дескрипторов сообщений
 */
static void
net_ingress_iproto_close (net_ingress_iproto* _self)
{
	assert (_self);

	iproto_future_orphans (&_self->m_waiting);
}

-(id)
init_with_fd:(int)_fd service:(net_service_iproto*)_s
{
	++g_net_ingress_iproto_cnt;
	stat_sum_static (g_statbase, IPROTO_CONNECTED, 1);

	[super init_with_fd:_fd service:_s];
	net_io_set (self, net_ingress_iproto_received, net_ingress_iproto_sended);

	LIST_INIT (&m_waiting);
	return self;
}

-(id)
init_with_io:(net_io*)_io service:(net_service_iproto*)_s
{
	++g_net_ingress_iproto_cnt;
	stat_sum_static (g_statbase, IPROTO_CONNECTED_LOCAL, 1);

	[super init_with_io:_io service:_s];
	net_io_set (self, net_ingress_iproto_received, net_ingress_iproto_sended);

	LIST_INIT (&m_waiting);
	return self;
}

-(id)
free
{
	stat_sum_static (g_statbase, IPROTO_DISCONNECTED, 1);
	--g_net_ingress_iproto_cnt;

	net_ingress_iproto_close (self);
	return [super free];
}

-(void)
close
{
	[super close];

	net_ingress_iproto_close (self);
}

bool
net_ingress_iproto_received (net_io* _io, ssize_t _r)
{
	assert (_io);

	if (!net_ingress_received (_io, _r))
		return false;

	stat_sum_static (g_statbase, IPROTO_READ, _r);

	//
	// Буфер ввода
	//
	struct vbuf* rbuf = net_io_rbuf (_io);

	//
	// Если не успеваем выгребать запросы для обработки, то тормозим
	// приём данных от клиента, но только если в буфере есть хотя бы
	// один полный запрос, иначе можно полностью заблокировать работу
	// соединения в случае если лимит на запрос iproto_size_limit
	// больше чем input_high_watermark. Сообщения слишком большого
	// размера или с ошибками будут отфильтрованы далее на этапе
	// обработки сообщений
	//
	if ((vbuf_len (rbuf) > cfg.input_high_watermark) && iproto_peek (rbuf))
	{
		say_warn ("%s: input buffer overflow %i (%i), temporarely stop "
				  "receiving data from %s", __func__, vbuf_len (rbuf),
				  cfg.input_high_watermark, net_io_peer (_io));
		net_io_stop (_io, EV_READ);
	}

	return true;
}

bool
net_ingress_iproto_sended (net_io* _io, ssize_t _r)
{
	assert (_io);

	if (!net_ingress_sended (_io, _r))
		return false;

	stat_sum_static (g_statbase, IPROTO_WRITTEN, _r);

	//
	// Буфера вывода/вывода
	//
	struct vbuf*     rbuf = net_io_rbuf (_io);
	struct net_wbuf* wbuf = net_io_wbuf (_io);

	//
	// Если не успеваем отправлять данные клиенту, то приостанавливаем
	// приём данных от него
	//
	if (wbuf->bytes > cfg.output_high_watermark)
	{
		//
		// Выводим сообщение в лог только если до этого приём данных был
		// запущен, чтобы не забивать лог бессмысленными сообщениями
		// о возобовлении того, что и так не работает
		//
		if (net_io_state (_io)&EV_READ)
			say_warn ("%s: output buffer overflow %d(%d), temporarely stop "
					  "receiving data from %s", __func__, wbuf->bytes,
					  cfg.output_high_watermark, net_io_peer (_io));
		net_io_stop (_io, EV_READ);
	}

	//
	// Как только объём входных и выходных данных снизился до безопасного
	// размера снова запускаем приём данных
	//
	if (((vbuf_len (rbuf) < cfg.input_low_watermark) || !iproto_peek (rbuf)) && (wbuf->bytes < cfg.output_low_watermark))
	{
		//
		// Выводим сообщение в лог только если до этого приём данных был
		// приостановлен, чтобы не забивать лог бессмысленными сообщениями
		// о возобовлении того, что и так работает
		//
		if (!(net_io_state (_io)&EV_READ))
			say_info ("%s: start receiving data from %s", __func__, net_io_peer (_io));
		net_io_start (_io, EV_READ);
	}

	return true;
}

void
net_ingress_iproto_future (net_ingress_iproto* _self, struct iproto_future* _f)
{
	assert (_self);
	assert (_f);
	assert (!_f->link_waiting.le_prev);

	LIST_INSERT_HEAD (&_self->m_waiting, _f, link_waiting);
}
@end

/**
 * @brief Размер таблицы обработчиков по умолчанию
 */
#define NET_SERVICE_IPROTO_DEFAULT_CAPA 0x100

@implementation net_service_iproto
/**
 * @brief Очистить заданный обработчик
 */
static void
net_service_iproto_d_clear (struct net_service_iproto_d* _d)
{
	assert (_d);

	//
	// Вызов cb как деструктор
	//
	if ((_d->msg_code != 0) && _d->cb && _d->data)
		_d->cb (NULL, NULL, _d->data);
	free ((void*)_d->name);

	bzero (_d, sizeof (*_d));
}

/**
 * @brief Создать таблицу обработчиков
 */
static void
net_service_iproto_d_alloc (net_service_iproto* _self, int _capa)
{
	assert (_self);
	assert (!_self->m_d);
	assert (_capa > 1);

	_self->m_d = xcalloc (_capa, sizeof (struct net_service_iproto_d));
	_self->m_d_size = 0;
	_self->m_d_mask = _capa - 1;
}

/**
 * @brief Добавить в таблицу обработчиков обработчик с заданным кодом
 */
static void
net_service_iproto_d_set (net_service_iproto* _self, struct net_service_iproto_d* _d)
{
	assert (_self);
	assert (_d);
	assert (_d->cb);
	assert ((_d->msg_code == -1) || (_d->msg_code > 0));

	//
	// Регистрация обработчика по умолчанию
	//
	if (_d->msg_code < 0)
	{
		net_service_iproto_d_clear (&_self->m_default);
		_self->m_default = *_d;
		return;
	}

	//
	// Если таблицы ещё нет, то создаём пустую
	//
	if (!_self->m_d)
		net_service_iproto_d_alloc (_self, NET_SERVICE_IPROTO_DEFAULT_CAPA);

	//
	// Увеличение размера таблицы обработчиков при необходимости
	//
	if (_self->m_d_size > (_self->m_d_mask/3))
	{
		//
		// Запоминаем старую таблицу обработчиков и её параметры
		//
		struct net_service_iproto_d* d = _self->m_d;
		int d_capa = _self->m_d_mask + 1;
		_self->m_d = NULL;

		//
		// Распределяем память под новую таблицу
		//
		net_service_iproto_d_alloc (_self, d_capa*2);

		//
		// Переносим все имеющиеся обработчики в новую таблицу с
		// помощью *_d_set, так как они будут распределены в новые
		// слоты из-за изменения размеров таблицы
		//
		for (int i = 0; i < d_capa; ++i)
		{
			if (d[i].msg_code > 0)
				net_service_iproto_d_set (_self, &d[i]);
		}

		//
		// Удаляем старую таблицу
		//
		// Здесь вызов "деструкторов" не нужен, так как мы просто
		// переносим все обработчики в другое место
		//
		free (d);
	}

	//
	// Поиск позиции для замены/добавления обработчика
	//
	int pos = _d->msg_code&_self->m_d_mask;
	int dlt = (_d->msg_code%_self->m_d_mask)|1;
	while ((_self->m_d[pos].msg_code != _d->msg_code) && (_self->m_d[pos].msg_code != 0))
		pos = (pos + dlt)&_self->m_d_mask;

	//
	// Если это обработчик сообщений с новым кодом
	//
	if (_self->m_d[pos].msg_code == 0)
		++_self->m_d_size;
	//
	// Иначе зачищаем предыдущий обработчик
	//
	else
		net_service_iproto_d_clear (&_self->m_d[pos]);

	//
	// Заносим в таблицу новый обработчик
	//
	_self->m_d[pos] = *_d;
}

/**
 * @brief Препроцессор
 */
static u16
net_service_iproto_preprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);

	net_service_iproto* self = (net_service_iproto*)_s;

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
	// Первое сообщение в буфере
	//
	// Если полного сообщения нет, то убираем соединение из очереди
	// обработки и идём на ожидание данных от клиента
	//
	struct iproto* msg = iproto_peek (rbuf);
	if (!msg)
		return 0;

	//
	// Ищем обработчик для сообщения
	//
	const struct net_service_iproto_d* d = net_service_iproto_find (self, msg->msg_code);
	if (d)
	{
		//
		// Если данное сообщение гарантировано обрабатывается без ожидания
		// каких-либо событий в процессе обработки
		//
		if (d->flags&NET_SERVICE_IPROTO_NONBLOCK)
		{
			//
			// Засекаем время начала обработки
			//
#if CFG_warn_ev_time
			ev_tstamp a = 0.0;
			if (cfg.warn_ev_time > BACKEND_MINTIME)
				a = ev_time ();
#endif

			//
			// Извлекаем сообщение из буфера
			//
			msg = iproto_get (rbuf);
			//
			// Статистика по размеру запросов
			//
			stat_aggregate_static (g_statbase, IPROTO_MSGSIZE, iproto_size (msg));

			//
			// Запускаем обработку сообщения с маркировкой и обрезкой при
			// ошибках
			//
			struct net_wbuf_mark mark;
			net_wbuf_mark (net_io_wbuf (_io), &mark);
			@try
			{
				d->cb (net_io_wbuf (_io), msg, d->data);
			}
			@catch (IProtoError* e)
			{
				net_wbuf_cut (net_io_wbuf (_io), &mark);

				say_error ("%s: [%d] %s", __func__, [e code], [e reason]);
				iproto_error (net_io_wbuf (_io), msg, [e code], [e reason]);
				[e release];
			}
			@catch (Error* e)
			{
				net_wbuf_cut (net_io_wbuf (_io), &mark);

				say_error ("%s: %s", __func__, [e reason]);
				iproto_error (net_io_wbuf (_io), msg, ERR_CODE_UNKNOWN_ERROR, [e reason]);
				[e release];
			}
			@catch (...)
			{
				net_wbuf_cut (net_io_wbuf (_io), &mark);

				say_error ("%s: unknown exception", __func__);
				iproto_error (net_io_wbuf (_io), msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
			}

#ifdef CFG_warn_ev_time
			if (a > 0)
			{
				//
				// Засекаем время завершения обработки
				//
				ev_tstamp dtime = ev_time () - a;

				//
				// Если время работы обработчика превышает верхний предел, заданный в
				// конфигурации, то выводим предупреждение в лог
				//
				if (dtime > cfg.warn_cb_time)
					say_warn ("too long IPROTO_STREAM_OP:%i %.3f sec", msg->msg_code, dtime);

				//
				// Выводим статистику
				//
				stat_aggregate_static (g_statbase, IPROTO_STREAM_OP_TIME, 1000.0*dtime);
			}
#endif

			//
			// Если в буфере остался заголовок следующего сообщения, то его
			// нужно проверить
			//
			return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
						NET_SERVICE_PROCESS_AGAIN : 0;
		}

		//
		// Иначе передаём обработку исполнителю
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
	net_service_iproto_unknown (net_io_wbuf (_io), iproto_get (rbuf));
	return (vbuf_len (rbuf) >= (int)sizeof (struct iproto)) ?
				NET_SERVICE_PROCESS_AGAIN : 0;
}

/**
 * @brief Построцессор
 */
static void
net_service_iproto_postprocess (net_service* _s, net_io* _io)
{
	assert (_s);
	assert (_io);

	net_service_iproto* self = (net_service_iproto*)_s;

	//
	// Извлекаем сообщение из буфера и кладём себе в память нити
	//
	struct iproto* msg = iproto_copy (iproto_get (net_io_rbuf (_io)), NULL);
	assert (msg);
	//
	// Статистика по размеру запросов
	//
	stat_aggregate_static (g_statbase, IPROTO_MSGSIZE, iproto_size (msg));

	//
	// Ищем обработчик для сообщения. Здесь он обязательно должен быть, так
	// как его отсуствие было проверено на этапе препроцессинга
	//
	const struct net_service_iproto_d* d = net_service_iproto_find (self, msg->msg_code);
	assert (d);

	//
	// Засекаем время начала обработки
	//
#if CFG_warn_cb_time
	ev_tstamp a = ev_time ();
	if (cfg.warn_cb_time > BACKEND_MINTIME)
		a = ev_time ();
#endif

	//
	// Запускаем обработку сообщения с выводом результата во временный
	// буфер. Здесь нас уже никакие флаги обработчика не волнуют
	//
	struct net_wbuf wbuf;
	net_wbuf_init (&wbuf);
	@try
	{
		//
		// Обработка сообщения
		//
		d->cb (&wbuf, msg, d->data);

		//
		// Если ошибок нет, то перемещаем результат в буфер соединения
		// для отправки клиенту
		//
		net_wbuf_concat (net_io_wbuf (_io), &wbuf);
	}
	@catch (IProtoError* e)
	{
		say_error ("%s: [%d] %s", __func__, [e code], [e reason]);
		iproto_error (net_io_wbuf (_io), msg, [e code], [e reason]);
		[e release];
	}
	@catch (Error* e)
	{
		say_error ("%s: %s", __func__, [e reason]);
		iproto_error (net_io_wbuf (_io), msg, ERR_CODE_UNKNOWN_ERROR, [e reason]);
		[e release];
	}
	@catch (...)
	{
		say_error ("%s: unknown exception", __func__);
		iproto_error (net_io_wbuf (_io), msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
	}
	net_wbuf_destroy (&wbuf);

#if CFG_warn_cb_time
	if (a > 0.0)
	{
		//
		// Засекаем время завершения обработки
		//
		ev_tstamp dtime = ev_time () - a;
		//
		// Если время работы обработчика превышает верхний предел, заданный в
		// конфигурации, то выводим предупреждение в лог
		//
		if (dtime > cfg.warn_cb_time)
			say_warn ("too long IPROTO_BLOCK_OP:%i %.3f sec", msg->msg_code, dtime);
		//
		// ... и выводим статистику
		//
		stat_aggregate_static (g_statbase, IPROTO_BLOCK_OP_TIME, 1000.0*dtime);
	}
#endif
}

-(id)
init_with_addr:(const char*)_addr clients:(int)_climit workers:(int)_wlimit
{
	[super init_with_addr:_addr clients:_climit workers:_wlimit];
	net_service_set (self, net_service_iproto_preprocess, net_service_iproto_postprocess);

	//
	// По умолчанию никакие обработчики не устанавливаются и
	// на любую команду будет выдаваться сообщение об ошибке
	//
	return self;
}

-(id)
free
{
	net_service_iproto_clear (self);
	return [super free];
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

	return [[net_ingress_iproto alloc] init_with_fd:_fd service:self];
}

-(net_io*)
accept_with_io:(net_io*)_io
{
	assert (_io);

	if ((m_climit > 0) && (m_climit <= m_ccount))
		say_warn ("%s: clients limit %d exceeded (accept anyway)", __func__, m_climit);

	return [[net_ingress_iproto alloc] init_with_io:_io service:self];
}

const struct net_service_iproto_d*
net_service_iproto_find (net_service_iproto* _self, int _msg_code)
{
	assert (_self);

	//
	// Если код больше нуля и есть зарегистрированные обработчики
	//
	if ((_msg_code > 0) && _self->m_d && (_self->m_d_size > 0))
	{
		int pos = _msg_code&_self->m_d_mask;

		//
		// Если в заданной позиции находится обработчик сообщений с заданым
		// кодом то его и возвращаем
		//
		if (_self->m_d[pos].msg_code == _msg_code)
			return &_self->m_d[pos];

		//
		// Иначе если в заданной позиции находится обработчик сообщений с
		// другим кодом
		//
		if (_self->m_d[pos].msg_code != 0)
		{
			//
			// Пытаемся найти нужный обработчки или выйти на пустую позицию
			//
			int dlt = (_msg_code%_self->m_d_mask)|1;
			do
			{
				pos = (pos + dlt)&_self->m_d_mask;
				if (_self->m_d[pos].msg_code == _msg_code)
					return &_self->m_d[pos];
			}
			while (_self->m_d[pos].msg_code != 0);
		}
	}

	//
	// Если ничего не нашли, то возвращаем либо обработчик кодов по
	// умолчанию либо если он не задан то NULL
	//
	return (_self->m_default.msg_code != 0) ? &_self->m_default : NULL;
}

void
net_service_iproto_clear (net_service_iproto* _self)
{
	assert (_self);

	//
	// Чистим таблицу обработчиков с вызовом их как "деструкторов"
	//
	if (_self->m_d)
	{
		int d_capa = _self->m_d_mask + 1;
		for (int i = 0; i < d_capa; ++i)
			net_service_iproto_d_clear (&_self->m_d[i]);

		free (_self->m_d);
		_self->m_d = NULL;
	}
	_self->m_d_size = 0;
	_self->m_d_mask = 0;

	//
	// Чистим обработчик по умолчанию с вызовом "деструктора"
	//
	net_service_iproto_d_clear (&_self->m_default);
}

void
net_service_iproto_register_full (net_service_iproto* _self, int _msg_code, const char* _name,
								  net_service_iproto_cb _cb, void* _data, u16 _flags)
{
	struct net_service_iproto_d d;
	d.name     = _name ? stat_name_alloc (0, _name, strlen (_name)) : NULL;
	d.msg_code = _msg_code;
	d.cb       = _cb;
	d.data     = _data;
	d.flags    = _flags;

	net_service_iproto_d_set (_self, &d);
}

void
net_service_iproto_register (net_service_iproto* _self, int _msg_code, net_service_iproto_cb _cb,
							 int _flags)
{
	net_service_iproto_register_full (_self, _msg_code, NULL, _cb, NULL, _flags);
}
@end

bool
net_service_iproto_msg_is_valid (net_io* _io)
{
	//
	// Входной буфер
	//
	struct vbuf* rbuf = net_io_rbuf (_io);

	//
	// Если во входном буфере содержится заголовок сообщения, то
	// проверяем его валидность. Таким образом защищаемся от клиентов,
	// которые шлют какой-то мусор
	//
	if (vbuf_len (rbuf) >= (int)sizeof (struct iproto))
	{
		struct iproto* head = rbuf->ptr;
		int sz = iproto_size (head);

		//
		// Если размер входящего сообщения слишком велик, то закрываем
		// соединение
		//
		if (sz < 0)
		{
			say_error ("%s: incoming message exceed max size limit, close "
					   "connection from %s", __func__, net_io_peer (_io));
			return false;
		}

		//
		// Если размер присылаемого сообщения больше чем ограничение
		// на размер входного буфера, то закрываем соединение
		//
		if (sz > cfg.iproto_size_limit)
		{
			say_error ("%s: incoming message exceed size limit %d (%d), "
					   "close connection from %s", __func__, sz,
					   cfg.iproto_size_limit, net_io_peer (_io));
			return false;
		}

		//
		// Если для входящего сообщения установлен бит трансляции
		// шарда то закрываем соединение
		//
		if (head->shard_id_translated)
		{
			say_warn ("%s: incoming message has shard translated bit set, "
					  "close connection from %s", __func__, net_io_peer (_io));
			return false;
		}

		//
		// Если для входящего сообщения задан шард, выходящий за пределы
		// возможных, то закрываем соединение
		//
		if (head->shard_id >= MAX_SHARDS)
		{
			say_warn ("%s: incoming message exceeded shard limit %"PRIu16
					  " (%d), close connection from %s", __func__, head->shard_id,
					  MAX_SHARDS, net_io_peer (_io));
			return false;
		}
	}

	return true;
}

void
net_service_iproto_unknown (struct net_wbuf* _wbuf, const struct iproto* _msg)
{
	say_warn ("%s: unknown iproto command 0x%x", __func__, _msg->msg_code);
	iproto_error_fmt (_wbuf, _msg, ERR_CODE_UNSUPPORTED_COMMAND,
					  "unknown iproto command 0x%x", _msg->msg_code);
}

void
net_service_iproto_ping (struct net_wbuf* _wbuf, const struct iproto* _msg, void* _data _unused_)
{
	net_wbuf_add_dup (_wbuf, _msg, iproto_size (_msg));
}

//
// Модуль зависит от других динамических модулей, поэтому инициализация
// динамическая
//
static void
net_service_iproto_module_init (void)
{
	g_statbase = stat_register_any ("stat", net_service_iproto_stat, NULL,
									g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend[] = {"net/service", NULL};
static struct tnt_module g_net_service_iproto_module =
{
	.name   = "net/service/iproto",
	.depend = g_module_depend,
	.init   = net_service_iproto_module_init,
};

register_module (g_net_service_iproto_module)
register_source ()
