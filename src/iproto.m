/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */
#include <config.h>

#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/tcp.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>

#import <objc.h>
#import <util.h>
#import <palloc.h>
#import <fiber.h>
#import <tbuf.h>
#import <say.h>
#import <assoc.h>
#import <index.h>
#import <stat.h>

#import <cfg/defs.h>

#import <log_io.h>
#import <log_io_recovery.h>

#import <iproto.h>

#define STAT(_)                     \
	_(IPROTO_WORKER_STARVATION, 0 ) \
	_(IPROTO_PROXER_STARVATION, 1 ) \
	_(IPROTO_STREAM_OP        , 2 ) \
	_(IPROTO_STREAM_OP_TIME   , 3 ) \
	_(IPROTO_BLOCK_OP         , 4 ) \
	_(IPROTO_BLOCK_OP_TIME    , 5 ) \
	_(IPROTO_CONNECTED        , 6 ) \
	_(IPROTO_DISCONNECTED     , 7 ) \
	_(IPROTO_WRITTEN          , 8 ) \
	_(IPROTO_READ             , 9 ) \
	_(IPROTO_CLIENTS          , 10) \
	_(IPROTO_SHARDS_TRANSLATE , 11)

enum iproto_stat ENUM_INITIALIZER(STAT);
static const char* const g_stat_ops[] = ENUM_STR_INITIALIZER(STAT);
static int g_statbase = -1;

struct worker_arg
{
	struct iproto_handler *ih;
	struct iproto *r;
	struct iproto_ingress_svc *io;
};

static int
exc_rc(Error *e)
{
	if ([e isKindOf:[IProtoError class]])
		return [(id)e code];
#if OCT_INDEX
	if ([e isKindOf:[IndexError class]])
		return ERR_CODE_ILLEGAL_PARAMS;
#endif
	return ERR_CODE_UNKNOWN_ERROR;
}

/**
 * @brief Вывод ошибки в сообщении для клиента
 */
static int
error (struct iproto_ingress_svc* _io, struct iproto* _msg, u32 _rc, const char* _err)
{
	struct iproto_handler* ih = service_find_code (_io->service, _msg->msg_code);
	if ((ih->flags&IPROTO_DROP_ERROR) == 0)
		iproto_error (&_io->wbuf, _msg, _rc, _err);
	return 1;
}

struct iproto*
iproto_rbuf_req (struct netmsg_io* _io)
{
	int len = tbuf_len (&_io->rbuf);
	if (len < sizeof (struct iproto))
		return NULL;

	struct iproto* msg = _io->rbuf.ptr;
	if (len < (sizeof (*msg) + msg->data_len))
		return NULL;

	return msg;
}

/**
 * @brief Дождаться распространения конфигурации на необходимое количество
 *        инстансов
 */
static bool
iproto_wait4alter (u16 _sid, int _flags)
{
	//
	// Ждём минимум 3*nop_submit_delay. Данная задержка должна быть больше,
	// чем максимальная задержка рассылки конфигурации в raft_as_leader
	//
	ev_tstamp deadline = ev_now () + 3*cfg.nop_submit_delay;

	//
	// Если шард не существует, то и ждать нечего. Разрешаем выполнение
	// команды (важно для команд создания шарда либо при его удалении).
	// Проверять надо каждый раз перед другими проверками, так как шард
	// мог быть удалён в период ожидания
	//
	id<Shard> shard = rcvr_shard (_sid);
	while (shard)
	{
		//
		// Если последней закоммиченной командой не является команда изменения
		// конфигурации, то ничего ждать не нужно, чтобы не нарушился механизм
		// распараллеливание выполнения запросов. Иначе получится, что на каждую
		// команду мы будем ждать генерацию подтверждающего NOP
		//
		// Сначала проверяем данное условие, так как оно будет выполняться намного
		// чаще, чем остальные и соответственно всё будет работать немного быстрее
		//
		if ([shard committed:NULL] != (shard_alter|TAG_TYPE_XLOG))
			break;

		//
		// Если данный инстанс не является лидером шарда, то дожидаться нечего
		//
		if ([shard role] != SHARD_ROLE_LEADER)
			break;

		//
		// Если шард доступен (YES) или находится в неопределённом состоянии
		// (UNDEFINED), то ничего не ждём
		//
		// Проверять дополнительно на режим POR/RAFT нет смысла, так как такая
		// проверка полностью перекрывается проверкой availability
		//
		if ([shard availability] != SHARD_AVAILABILITY_NO)
			break;

		//
		// Проверяем, что время ожидания вышло
		//
		if (deadline < ev_now ())
			return false;

		//
		// Ждём либо до истечения таймаута, либо в течении четверти периода
		// генерации подтверждающего NOP. В принципе можно проверять и ещё
		// чаще, но особого смысла в этом нет, только жечь процессорное время.
		// Можно проверять и реже (но не реже чем раз в nop_submit_delay),
		// однако это увеличивает среднюю задержку в выполнении запроса клиента
		//
		// Перед fiber_sleep необходимо разблокировать шард, чтобы дать работать
		// нитям, которые параллельно захватывают шард. Если этого не делать, то в
		// случае если до записи подтверждающего nop вклинится запрос с блокировкой
		// на запись, то все нити подвиснут до истечения таймаута на подтверждение
		// конфигурации
		//
		struct rwlock* lock = rcvr_lock (_sid);
		if (_flags&IPROTO_WLOCK)
			wunlock (lock);
		else
			runlock (lock);

		//
		// Никаких других событий кроме завершения таймаута здесь не ожидаем и
		// ждём за один шаг не больше четверти от nop_submit_delay, чтобы
		// периодически проверять условие завершения ожидания, так как состояние
		// шарда должно измениться быстрее, чем истечёт весь таймаут
		//
		int r = fiber_sleep (cfg.nop_submit_delay/4);
		assert (r == 0);
		(void)r;

		//
		// Снова блокируем шард
		//
		if (_flags&IPROTO_WLOCK)
			wlock (lock);
		else
			rlock (lock);
	}

	return true;
}

void
iproto_worker (va_list _ap)
{
	struct iproto_service* service = va_arg (_ap, struct iproto_service*);

	//
	// Placeholder для хранения текущих аргументов обработчика
	//
	struct worker_arg warg;
	for (;;)
	{
		//
		// Добавляем себя в список свободных обработчиков для обслуживания
		// запросов
		//
		fiber_winsert (&service->workers, fiber);

		//
		// Повисаем на ожидании передачи нам управления с заданными
		// аргументами от нити приёма запросов от клиентов
		//
		// Надо быть очень аккуратным при реализации хэндлеров запросов,
		// чтобы все созданные в них эвенторы были остановлены и нить была
		// удалена из очереди ожидающих получения управления (wake) иначе
		// здесь мы можем получить управление с неверным аргументом, что
		// приведёт к крэшу программы. В идеале было бы придумать какой-то
		// способ контроля передаваемого аргумента, чтобы ловить такие
		// ситуации
		//
		struct worker_arg* w = fiber_yield ();
		if (fiber_is_cancelled (fiber))
			break;
		assert (w && w->ih && w->r && w->io);

		//
		// Удаляем себя из списка обработчиков сервиса
		//
		fiber_wremove (&service->workers, fiber);

		//
		// Копируем себе аргументы локально на стек, так как после возврата
		// управления вызывающая процедура удалит свою копию данных о запросе
		//
		size_t req_size = sizeof (struct iproto) + w->r->data_len;
		warg.ih = w->ih;
		warg.r  = memcpy (palloc (fiber->pool, req_size), w->r, req_size);
		warg.io = w->io;

		//
		// Захватываем себе ввод/вывод, чтобы его не удалили пока запрос не
		// обработан
		//
		netmsg_io_retain (warg.io);

		//
		// Синхронизируемся с другими нитями, которые работают с данным
		// шардом в зависимости от флагов обработчика либо в исключительном
		// режиме, либо в режиме разделения доступа
		//
		// Здесь данный воркер на ожидании блокировки прерван быть не может,
		// поэтому исключение при захвате не обрабатываем
		//
		struct rwlock* lock = rcvr_lock (warg.r->shard_id);
		if (warg.ih->flags&IPROTO_WLOCK)
			wlock (lock);
		else
			rlock (lock);

#if CFG_warn_cb_time
		//
		// Обновляем текущее время цикла обработки событий
		//
		ev_now_update ();

		//
		// Засекаем время начала работы обработчика запроса
		//
		ev_tstamp start = ev_now ();
#endif

		struct netmsg_wbuf wbuf;
		netmsg_wbuf_init (&wbuf);
		@try
		{
			//
			// Если не установлен флаг IPROTO_NOSHARD, то необходимо гарантировать,
			// что шард полностью сконфигурирован
			//
			if ((warg.ih->flags&IPROTO_NOSHARD) == 0)
			{
				if (!iproto_wait4alter (warg.r->shard_id, warg.ih->flags))
				{
					say_warn ("%s: waiting of shard:%"PRIu16" availability timeout",
								__func__, warg.r->shard_id);

					//
					// ... и в любом случае отказываем клиенту в обработке
					//
					iproto_raise_fmt (ERR_CODE_LEADER_UNKNOW, "shard:%"PRIu16" is not available",
										warg.r->shard_id);
				}
			}

			//
			// Запускаем обработку запроса
			//
			warg.ih->cb (&wbuf, warg.r);
			//
			// В случае успеха переносим сформированный ответ в выходной
			// буфер для отправки клиенту
			//
			netmsg_wbuf_concat (&warg.io->wbuf, &wbuf);
		}
		@catch (Error* e)
		{
			char at[256];
			bzero (at, sizeof (at));
			if ([e file])
				snprintf (at, sizeof (at) - 1, " at:%s[%d]", [e file], [e line]);

			say_error ("%s: peer:%s code:0x%"PRIx32" reason:%s%s%s%s", __func__,
					   net_fd_name (warg.io->fd), exc_rc (e), [e reason], at,
					   [e backtrace] ? " backtrace:\n" : "",
					   [e backtrace] ? [e backtrace] : "");

			//
			// Пишем в выходной буфер сообщение об ошибке для передачи клиенту
			//
			iproto_error (&warg.io->wbuf, warg.r, exc_rc (e), [e reason]);
			[e release];
		}
		@catch (...)
		{
			say_warn ("%s: peer:%s unknown exception", __func__, net_fd_name (warg.io->fd));
			iproto_error (&warg.io->wbuf, warg.r, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
		}
		@finally
		{
			netmsg_wbuf_destroy (&wbuf);
		}

#if CFG_warn_cb_time
		//
		// Обновляем текущее время цикла обработки событий
		//
		ev_now_update ();

		//
		// Время обработки блокируемого запроса в секундах
		//
		ev_tstamp bop_time = ev_now () - start;

		//
		// Выводим статистику по времени обработки запроса в миллисекундах
		//
		stat_aggregate_static (g_statbase, IPROTO_BLOCK_OP_TIME, 1000.0*bop_time);

		//
		// Если время работы обработчика превышает верхний предел, заданный в
		// конфигурации, то выводим предупреждение в лог
		//
		if (bop_time > cfg.warn_cb_time)
			say_warn ("too long IPROTO_BLOCK_OP:%i %.3f sec", warg.r->msg_code, bop_time);
#endif

		//
		// Освобождаем блокировку
		//
		if (warg.ih->flags&IPROTO_WLOCK)
			wunlock (lock);
		else
			runlock (lock);

		//
		// Освобождаем захваченную ссылку на ввод/вывод
		//
		netmsg_io_release (warg.io);

		//
		// Чистим память нити обработки запроса
		//
		fiber_gc ();
	}
}

static void
err (struct netmsg_wbuf* _wbuf __attribute__((unused)), struct iproto* _r)
{
	iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown iproto command 0x%x", _r->msg_code);
}

static void
iproto_ping (struct netmsg_wbuf* _wbuf, struct iproto* _r)
{
	netmsg_wbuf_add_iov_dup (_wbuf, _r, sizeof (*_r));
}

@implementation iproto_ingress
- (id)
init_with_fd:(int)_fd
{
	netmsg_io_init(self, _fd);
	ev_io_start(&in);
	return self;
}

- (void)
packet_ready:(struct iproto *)msg
{
	(void)msg;
}

- (void)
data_ready
{
	struct iproto *msg;
	while ((msg = iproto_rbuf_req(self)))
	{
		[self packet_ready:msg];
		netmsg_rbuf_ltrim (&self->rbuf, sizeof(*msg) + msg->data_len);
	}
}

- (void)
close
{
	iproto_future_collect_orphans(&waiting);
	[super close];
}
@end

static int g_ingress_cnt = 0;

static void
report_ingress_cnt (int _base, void* _data _unused_)
{
	stat_gauge_static (_base, IPROTO_CLIENTS, g_ingress_cnt);
}

@implementation iproto_ingress_svc
-(void)
data_ready
{
	//
	// Только помещаем себя в очередь обработку входящих запросов если
	// уже там не находимся. Реальная обработка запросов будет запущена
	// в service_processrq
	//
	if (!processing_link.tqe_prev)
		TAILQ_INSERT_TAIL (&service->processing, self, processing_link);
}

-(void)
close
{
	--g_ingress_cnt;
	stat_sum_static (g_statbase, IPROTO_DISCONNECTED, 1);

	//
	// Удаляем клиента из всех очередей и списков сервиса
	//
	if (processing_link.tqe_prev)
	{
		TAILQ_REMOVE (&service->processing, self, processing_link);
		processing_link.tqe_prev = NULL;
	}
	LIST_REMOVE (self, client_link);

	[super close];
	netmsg_io_release (self);
}

/**
 * @brief Добавляем вывод статистики для чтения
 */
static void
iproto_service_svc_read_cb (ev_io* _ev, int _events)
{
	ssize_t r = netmsg_io_read_for_cb (_ev, _events);
	if (r > 0)
		stat_sum_static (g_statbase, IPROTO_READ, r);
}

/**
 * @brief Добавляем вывод статистики для отправки данных
 */
static void
iproto_service_svc_write_cb (ev_io* _ev, int _events)
{
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, out);
	netmsg_io_retain (io);

	ssize_t r = netmsg_io_write_for_cb (_ev, _events);
	if (r > 0)
		stat_sum_static (g_statbase, IPROTO_WRITTEN, r);

	netmsg_io_release (io);
}

- (id)
init:(int)_fd pool:(struct palloc_pool*)_pool
{
	(void)_fd;
	(void)_pool;

	panic ("%s: don't call me", __func__);
	return self;
}

- (void)
init:(int)_fd service:(struct iproto_service*)_service
{
	++g_ingress_cnt;
	stat_sum_static (g_statbase, IPROTO_CONNECTED, 1);

	//
	// Подключаемся к сервису
	//
	service = _service;
	LIST_INSERT_HEAD (&service->clients, self, client_link);

	//
	// Настраиваем ввод/вывод, но не включаем его. За диспетчеризацию
	// ввода/вывода для клиентов отвечает сервис
	//
	self->flags |= NETMSG_IO_SHARED_POOL;
	netmsg_io_init (self, _fd);
	ev_init (&self->in, iproto_service_svc_read_cb);
	ev_init (&self->out, iproto_service_svc_write_cb);
}
@end

static void
service_accept_client (int _fd, void* _data)
{
	assert (_data);

	struct iproto_service* service = _data;
	[[iproto_ingress_svc alloc] init:_fd service:service];
}

static inline void
service_alloc_handlers(struct iproto_service *s, int capa)
{
	int i;
	s->ih_size = 0;
	s->ih = xcalloc(capa, sizeof(struct iproto_handler));
	s->ih_mask = capa - 1;
	for(i = 0; i < capa; i++) {
		s->ih[i].code = -1;
	}
}

static void service_processrq (ev_prepare* _ev);
static void service_prepareio (ev_prepare* _ev);

void
iproto_service (struct iproto_service* _service, const char* _addr)
{
	assert (_service);
	assert (_addr);

	//
	// Базовые параметры сервиса
	//
	char* name = xmalloc (strlen ("iproto:") + strlen (_addr) + 1);
	sprintf (name, "iproto:%s", _addr);
	_service->name  = name;
	_service->batch = 32;
	_service->addr  = strdup(_addr);

	//
	// Инициализация обработчиков запросов по умолчанию
	//
	service_alloc_handlers  (_service, SERVICE_DEFAULT_CAPA);
	service_register_iproto (_service, -1, err, IPROTO_NONBLOCK|IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);
	service_register_iproto (_service, MSG_PING, iproto_ping, IPROTO_NONBLOCK|IPROTO_LOCAL|IPROTO_NO_SHARDS_TRANSLATE);

	//
	// Запускаем приём входящих соединений
	//
	_service->acceptor = fiber_create ("iproto/acceptor", tcp_server, _addr,
										service_accept_client, _service->on_bind,
									   _service);
	if (!_service->acceptor)
		panic ("%s: unable to start iproto_service '%s'", __func__, _addr);

	//
	// Запускаем диспетчеризацию очереди ввода/вывода для клиентов
	//
	ev_prepare_init  (&_service->prepareio, (void*)service_prepareio);
	ev_prepare_start (&_service->prepareio);

	//
	// Запускаем диспетчеризацию очереди обработки запросов для клиентов
	//
	TAILQ_INIT (&_service->processing);
	ev_prepare_init  (&_service->processrq, (void*)service_processrq);
	ev_prepare_start (&_service->processrq);
}

void
service_set_handler(struct iproto_service *s, struct iproto_handler h)
{
	if (h.code == -1) {
		free(s->ih);
		service_alloc_handlers(s, SERVICE_DEFAULT_CAPA);
		s->default_handler = h;
		return;
	}
	if (s->ih_size > s->ih_mask / 3) {
		struct iproto_handler *old_ih = s->ih;
		int i, old_n = s->ih_mask + 1;
		service_alloc_handlers(s, old_n * 2);
		for(i = 0; i < old_n; i++) {
			if (old_ih[i].code != -1) {
				service_set_handler(s, old_ih[i]);
			}
		}
		free(old_ih);
	}
	int pos = h.code & s->ih_mask;
	int dlt = (h.code % s->ih_mask) | 1;
	while(s->ih[pos].code != h.code && s->ih[pos].code != -1)
		pos = (pos + dlt) & s->ih_mask;
	if (s->ih[pos].code != h.code)
		s->ih_size++;
	s->ih[pos] = h;
}

void
service_register_iproto_full (struct iproto_service* _s, u32 _cmd, const char* _name, iproto_cb _cb, int _flags)
{
	//
	// IPROTO_NO_SHARDS_TRANSLATE может быть установлен только вместе с IPROTO_LOCAL
	//
	assert (((_flags&IPROTO_NO_SHARDS_TRANSLATE) && (_flags&IPROTO_LOCAL)) || !(_flags&IPROTO_NO_SHARDS_TRANSLATE));
	//
	// Если обработчик локальный, то ему имя не задаётся, а если нелокальный, то
	// задаётся обязательно
	//
	assert (((_flags&IPROTO_LOCAL) && !_name) || (!(_flags&IPROTO_LOCAL) && _name));

	struct iproto_handler h;
	h.cb    = _cb;
	h.flags = _flags;
	h.code  = _cmd;
	h.name  = _name ? stat_name_alloc (0, _name, strlen (_name), NULL) : NULL;
	service_set_handler (_s, h);
}

void
service_register_iproto (struct iproto_service* _s, u32 _cmd, iproto_cb _cb, int _flags)
{
	service_register_iproto_full (_s, _cmd, NULL, _cb, _flags);
}

/**
 * @brief Диспетчеризация ввода/вывода для клиента
 */
static void
client_prepareio (struct iproto_ingress_svc* _io)
{
	//
	// За проверку того, что соединение с клиентом активно и закрытие
	// неактивного соединения отвечают netmsg_io_read_for_cb и
	// netmsg_io_write_for_cb, поэтому соединения с клиентами
	// по любому не зависнут
	//

	//
	// Если не успеваем выгребать запросы для обработки, то тормозим приём
	// данных от клиента. Как только запросы будут обработаны приём данных
	// снова будет запущен. Наличие полного входящего запроса нужно проверять
	// обязательно иначе очередь входящих запросов может быть полностью
	// заблокирована запросом, превышающим cfg.input_low_watermark
	//
	// Так то должно быть input_high_watermark, но так сложилось исторически
	// и проще не править в коде, чем на всех инсталляциях править конфиги
	//
	if (ev_is_active (&_io->in) && iproto_rbuf_req (_io) && (tbuf_len (&_io->rbuf) > cfg.input_low_watermark))
	{
		say_warn ("%s: input buffer overflow %i (%i), temporarily stop "
				  "receiving data from '%s'", __func__, tbuf_len (&_io->rbuf),
				  cfg.input_low_watermark, net_fd_name (_io->fd));
		ev_io_stop (&_io->in);
	}

	//
	// При снижении размеров буферов до приемлемых размеров снова запускаем
	// приём данных от клиента
	//
	if ((tbuf_len (&_io->rbuf) < cfg.input_low_watermark) && (_io->wbuf.bytes < cfg.output_low_watermark))
	{
		if (!ev_is_active (&_io->in))
		{
			say_info ("%s: start receiving data for '%s'", __func__, net_fd_name (_io->fd));
			ev_io_start (&_io->in);
		}
	}

	//
	// Если есть данные для отправки, то запускаем отправку данных клиенту
	//
	// Раньше здесь была и непосредственная отправка данных, но она не сильно
	// ускоряет работу, зато мест где надо контролировать корректность кода
	// увеличивается. Я решил, что лучше чуть проще, чем чуть быстрее
	//
	if (_io->wbuf.bytes > 0)
	{
		//
		// Если данных для отправки клиенту слишком много, то останавливаем
		// приём данных от клиента. Как только разгребём выходной буфер приём
		// возобновится
		//
		if (ev_is_active (&_io->in) && (_io->wbuf.bytes > cfg.output_high_watermark))
		{
			say_warn ("%s: output buffer overflow %zu (%i), temporarily stop "
					  "receiving data from '%s'", __func__, _io->wbuf.bytes,
					  cfg.output_high_watermark, net_fd_name (_io->fd));
			ev_io_stop (&_io->in);
		}

		//
		// Запускаем отправку данных по готовности сокета
		//
		// Остановка отправки данных будет сделана в netmsg_io_write_for_cb
		// как только все данные будут отправлены
		//
		ev_io_start (&_io->out);
	}
}

/**
 * @brief Выполнить один цикл диспетчеризации ввода/вывода для клиентов
 */
static void
service_prepareio (ev_prepare* _ev)
{
	struct iproto_service* service = container_of (_ev, struct iproto_service, prepareio);

	//
	// В процессе соединение с клиентом может быть закрыто и он
	// удалён из списка клиентов сервиса, поэтому используем SAFE
	// вариант обхода списка
	//
	struct iproto_ingress_svc* c;
	struct iproto_ingress_svc* t;
	LIST_FOREACH_SAFE (c, &service->clients, client_link, t)
		client_prepareio (c);
}

/**
 * @brief Выполнить запрос локально либо в нити обработки запроса, либо в
 *        отдельной нити-"обработчике"
 */
static int
iproto_local (struct iproto_ingress_svc* _io, struct iproto* _msg, struct iproto_handler* _ih)
{
	//
	// Если обработчик не передаёт управление другим нитям, то запускаем
	// его простым вызовом, так быстрее
	//
	if (_ih->flags&IPROTO_NONBLOCK)
	{
		stat_sum_static (g_statbase, IPROTO_STREAM_OP, 1);

#if CFG_warn_cb_time
		//
		// Обновляем текущее время цикла обработки событий
		//
		ev_now_update ();

		//
		// Засекаем время начала работы обработчика запроса
		//
		ev_tstamp start = ev_now ();
#endif

		//
		// Временный буфер для сборки ответа на запрос
		//
		struct netmsg_wbuf wbuf;
		netmsg_wbuf_init (&wbuf);
		@try
		{
			//
			// Вызываем обработчик
			//
			_ih->cb (&wbuf, _msg);
			//
			// В случае успеха переносим сформированный ответ в выходной
			// буфер для отправки клиенту
			//
			netmsg_wbuf_concat (&_io->wbuf, &wbuf);
		}
		@catch (Error* e)
		{
			char at[256];
			bzero (at, sizeof (at));
			if ([e file])
				snprintf (at, sizeof (at) - 1, " at:%s[%d]", [e file], [e line]);

			say_error ("%s: peer:%s code:0x%"PRIx32" reason:%s%s%s%s", __func__,
					   net_fd_name (_io->fd), exc_rc (e), [e reason], at,
					   [e backtrace] ? " backtrace:\n" : "",
					   [e backtrace] ? [e backtrace] : "");
			iproto_error (&_io->wbuf, _msg, exc_rc (e), [e reason]);
			[e release];
		}
		@catch (...)
		{
			say_error ("%s: peer:%s unknown exception", __func__, net_fd_name (_io->fd));
			iproto_error (&_io->wbuf, _msg, ERR_CODE_UNKNOWN_ERROR, "unknown exception");
		}
		@finally
		{
			netmsg_wbuf_destroy (&wbuf);
		}

#if CFG_warn_cb_time
		//
		// Обновляем текущее время цикла обработки событий
		//
		ev_now_update ();

		//
		// Время обработки неблокируемого запроса в секундах
		//
		ev_tstamp sop_time = ev_now () - start;

		//
		// Выводим статистику по времени обработки запроса в миллисекундах
		//
		stat_aggregate_static (g_statbase, IPROTO_STREAM_OP_TIME, 1000.0*sop_time);

		//
		// Если время работы превышает верхний предел, заданный в конфигурации,
		// то выводим предупреждение в лог
		//
		if (sop_time > cfg.warn_cb_time)
			say_warn ("too long IPROTO_STREAM_OP:%i %.3f sec", _msg->msg_code, sop_time);
#endif
	}
	//
	// Иначе передаём запрос исполнителю
	//
	else
	{
		//
		// Берём первого исполнителя
		//
		struct Fiber* w = SLIST_FIRST (&_io->service->workers);
		//
		// Если исполнителей нет, то указываем, что запрос должен быть обработан
		// позже
		//
		if (!w)
		{
			stat_sum_static (g_statbase, IPROTO_WORKER_STARVATION, 1);
			return 0;
		}

		//
		// Передаём запрос исполнителю. Поскольку исполнитель скопирует
		// переданные параметры себе, то распределяем их на стеке
		//
		stat_sum_static (g_statbase, IPROTO_BLOCK_OP, 1);
		struct worker_arg wargs = {_ih, _msg, _io};
		assert (wargs.ih && wargs.r && wargs.io);
		fiber_resume (w, &wargs);
	}

	return 1;
}

/**
 * @brief Счётчик запросов, которые ждут появления лидера
 *
 * Поскольку ситуация, когда нужно подождать появления лидера не должна быть
 * частой, то специально такие нити не запускаем (как воркеры). Они создаются
 * по мере необходимости, однако ограничиваем их количество сверху, чтобы не
 * получить в моменте кучу нитей и нехватку ресурсов из-за того, что пропал
 * лидер.
 */
static int g_iproto_proxers = 0;

/**
 * @brief Надо ли данный запрос перенаправлять на другой инстанс
 *
 * Не смотря на то, что кажется, что данная логика дублирует логику
 * rcvr_upd_notify_check на самом деле это не так. Здесь речь идёт
 * не о том, надо ли или нет закрывать соединение с лидером по истечении
 * какого-то времени если он не прислал подтверждение, а о том нужно или
 * нет его в принципе использовать для перенаправления запроса клиента.
 *
 * Здесь принимаем решение, что если информация от предыдущего лидера
 * слишком сильно устарела, то нам не нужно ждать появления лидера
 * вообще и лучше всё же попробовать обработать запрос локально. А
 * вот если ещё не сильно устарела, а связи с лидером нет, то необходимо
 * подождать, вдруг соединение появится.
 *
 * Однако совсем прозрачно для клиентов решить задачу не получается.
 * Есть проблемы:
 *     * часть запросов, которые в настоящий момент обрабатываются
 *       лидером, по любому будет отклонена при потере им лидерства.
 *       Это определяется кодом log_io_raft, в котором при переходе в
 *       режим фолловера клиентам выдаётся отказ в выполнении запросов.
 *       И никак данный факт на уровне диспетчеризации запросов не
 *       решается;
 *     * ранее проксированые на лидер запросы, которые ждали в очереди
 *       на обработку, при потере им лидерства не будут перенаправлены
 *       далее, а будут отклонены. С одной стороны это не очень хорошо,
 *       а с другой --- гарантирует нас от появления цепочек запросов.
 *
 * В общем получается, что всё же основной задачей проксирования является
 * перенаправление запросов к лидеру при стабильной работе. А с этим
 * вполне справляется функция classify с поддержкой принятия решения
 * со стороны данной функции и код ожидания появления лидера не очень
 * и нужен.
 *
 * Данный код ожидания решает по сути только одну подзадачу. Если запрос
 * пришёл непосредственно к лидеру и находился в очереди, то при потере
 * лидерства клиента данный инстанс не отфутболит, а немного подождёт,
 * вдруг появится новый лидер. В частности при принудительной передаче
 * лидерства это сработает вполне хорошо, так как там запрос на передачу
 * лидерства блокирует шард в иключительном режиме, что гарантирует
 * клиентов от обрубания запросов при выполнении. Так что клиенты будут
 * здесь задержаны пока не появится новый лидер и перенаправлены на него.
 * Возможно это даже наиболее частый сценарий работы, хотя и требует со
 * стороны клиентов определённой дисциплины в работе --- работа только
 * через лидер.
 *
 * Так же данный код не сильно поможет при запуске автоматической процедуры
 * перевыборов при сбое, так как эта процедура намного длительнее, чем
 * максимальное время ожидания появления лидера.
 */
static bool
iproto_need_route (struct iproto_handler* _ih, struct iproto* _msg)
{
	assert (_ih && ((_ih->flags&IPROTO_LOCAL) == 0));
	assert (_msg);

	//
	// Запрос может быть перенаправлен только в случае, если инстанс является
	// основным процессом
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return false;

	//
	// Частота рассылки UDP-сообщений (нужно поддерживать в синхронизации
	// с rcvr_udp_notify и rcvr_udp_notify_check)
	//
	double udp_delay = cfg.nop_hb_delay/2;
	if (udp_delay < 0.5)
		udp_delay = 0.5;

	//
	// Если истёкло время актуальности данных о соединении с лидером, то
	// запрос придётся обрабатывать локально в любом случае вне зависимости
	// от флагов обработчика запроса и состояния шарда
	//
	if (rcvr_proxy_alive (_msg->shard_id) < (ev_now () - 2*udp_delay))
		return false;

	//
	// Перенаправить запрос необходимо в случаях если данный инстанс не входит
	// в число инстансов, на которых размещён шард или этот шард ещё или уже не
	// может обрабатывать запросы или запрос в принципе может быть выполнен
	// только на лидере, которым данный инстанс не является.
	//
	id<Shard> shard = rcvr_shard (_msg->shard_id);
	return
		(!shard || ![shard executor] || ([[shard executor] state] != SHARD_STATE_VALID_D) ||
		 ((_ih->flags&IPROTO_ON_LEADER) && ([shard role] != SHARD_ROLE_LEADER)));
}

/**
 * @brief Нить ожидания лидера для передачи запроса
 *
 * В результате работы данной нити не обязательно запрос будет перенаправлен
 * на другой инстанс. Может оказаться так, что в итоге лидером окажется именно
 * этот инстанс и тогда запрос выполнится локально.
 *
 * Схема обработки запроса через данную нить не является панацеей от отклонения
 * запросов модификации данных при смене лидера и клиент должен быть к этому
 * готов. Такой вариант только уменьшает количество таких отклонений. Например
 * при большом потоке запросов на изменение данных часть запросов может придти
 * после запроса на смену лидера, но до того, как он начнёт выполняться и они
 * будут переданы в воркеры до того, как запрос на смену лидера переведёт
 * заданный шард на данном инстансе в режим фолловера. Это приведёт к тому, что
 * после выполнения запроса на смену лидера все эти запросы будут отклонены с
 * ошибкой "шард/транзакция в режиме только-чтение". Все запросы, пришедшие
 * после того, как для заданного шарда инстанс перешёл в режим фолловера будут
 * задержаны в данной нити до того как будет определён новый лидер или истечёт
 * таймаут.
 */
static void
iproto_wait4proxy (va_list _ap)
{
	struct iproto_ingress_svc* io  = va_arg (_ap, struct iproto_ingress_svc*);
	struct iproto*             msg = va_arg (_ap, struct iproto*);
	struct iproto_handler*     ih  = va_arg (_ap, struct iproto_handler*);

	//
	// Когда запрос передаётся для обработки в данную нить он убирается
	// из буфера входных запросов, поэтому перед возвратом управления его
	// надо скопировать в пул памяти данной нити, чтобы он не пропал, пока
	// будем ждать появления лидера
	//
	{
		size_t msize = sizeof (struct iproto) + msg->data_len;
		msg = memcpy (palloc (fiber->pool, msize), msg, msize);
	}

	//
	// Ждём минимум 3*nop_submit_delay. Данная задержка должна быть
	// больше, чем максимальная задержка рассылки конфигурации в
	// raft_as_leader
	//
	// Данная задержка нужна в основном для бесшовной смены лидера
	// по команде администратора, а не для ожидания завершения
	// автоматической смены лидера в результате перевыборов для
	// шардов в режиме RAFT, которая может выполняться очень долго.
	// Поэтому делать её слишком большой нет смысла. Однако она
	// должна быть достаточной, чтобы лидер успел переехать
	//
	ev_tstamp ded = ev_now () + 3*cfg.nop_submit_delay;

	//
	// Очередная нить ожидания лидера запущена
	//
	assert (g_iproto_proxers >= 0);
	++g_iproto_proxers;

	//
	// Захватываем себе ввод/вывод, чтобы его не удалили пока запрос
	// не обработан
	//
	netmsg_io_retain (io);

	//
	// Постоянно повторяем полную проверку, поскольку лидером мог
	// стать и данный инстанс, тогда сообщение надо обработать
	// локально
	//
	for (;;)
	{
		//
		// Поскольку данная нить запускается только если надо дождаться лидера,
		// то сразу идём на ожидание. Проверки будем выполнять потом
		//
		if (fiber_sleep (cfg.nop_submit_delay/4) < 0)
		{
			iproto_error (&io->wbuf, msg, ERR_CODE_LEADER_UNKNOW, "no leader, cancelled");
			break;
		}

		//
		// Если запрос нужно обработать локально
		//
		if (!iproto_need_route (ih, msg))
		{
			//
			// Запускаем локальную обработку запроса. Если не хватает воркеров,
			// то сообщаем клиенту об ошибке. Если запустился процесс обработки
			// запроса, то уже он должен запустить отправку сообщения клиенту
			//
			if (!iproto_local (io, msg, ih))
				iproto_error (&io->wbuf, msg, ERR_CODE_LEADER_UNKNOW, "no leader, all local workers are busy");
			break;
		}

		//
		// Если появилась связь с лидером
		//
		if (rcvr_proxy (msg->shard_id))
		{
			if (!iproto_proxy_send (rcvr_proxy (msg->shard_id), io, ih->name, MSG_IPROXY, msg, NULL, 0))
				iproto_error (&io->wbuf, msg, ERR_CODE_LEADER_UNKNOW, "no leader, can't send message to leader");
			break;
		}

		//
		// Истекло время ожидания лидера
		//
		if (ded < ev_now ())
		{
			iproto_error (&io->wbuf, msg, ERR_CODE_LEADER_UNKNOW, "no leader, timeout");
			break;
		}
	}

	//
	// Освобождаем захваченную ссылку на ввод/вывод
	//
	netmsg_io_release (io);

	//
	// Нить ожидания появления лидера завершилась
	//
	--g_iproto_proxers;
	assert (g_iproto_proxers >= 0);
}

/**
 * @brief Диспетчер @a iproto запроса для клиента
 *
 * Отсутствие шарда не повод отказывать здесь в обработке запроса. Можно
 * или нет выполнить запрос в таких условиях решает код, реализующий
 * обработку запроса. Здесь шард используется только для принятия решений
 * по маршрутизации запроса.
 */
static int
iproto_classify (struct iproto_ingress_svc* _io, struct iproto* _msg)
{
	@try
	{
		//
		// Если команда была прислана другим инстансом octopus, то
		// распаковываем присланную команду
		//
		struct iproto* msg = _msg;
		if (msg->msg_code == MSG_IPROXY)
			++msg;

		//
		// Проверяем корректность идентификатора шарда
		//
		if (msg->shard_id >= MAX_SHARDS)
			return error (_io, msg, ERR_CODE_ILLEGAL_PARAMS, "shard_id must be in range [0, 4095]");

		//
		// Проверяем, чтобы для запросов не был установлен признак трансляции
		// шарда. Все запросы извне не должны влиять на решение транслировать
		// или не транслировать идентификатор шарда в запросе и ответе. Это
		// внутреннее дело конкретного инстанса octopus, к которому пришёл
		// запрос
		//
		if (_msg->shard_id_translated || msg->shard_id_translated)
		{
			if ((msg != _msg) && _msg->shard_id_translated)
				say_error ("%s: got wrapped request with shard_id_translated bit set (%"PRIu16")", __func__,
						   _msg->shard_id_full);
			if (msg->shard_id_translated)
				say_error ("%s: got request with shard_id_translated bit set (%"PRIu16")", __func__,
						   msg->shard_id_full);

			return error (_io, msg, ERR_CODE_ILLEGAL_PARAMS, "shard_id_translated bit can't be set");
		}

		//
		// Ищем обработчик команды
		//
		struct iproto_handler* ih = service_find_code (_io->service, msg->msg_code);

		//
		// Если это прямой а не запроксированный запрос
		//
		if (msg == _msg)
		{
			//
			// Если обработчик запроса допускает трансляцию идентификатора
			// шарда и трансляция задана, то транслируем идентификатор шарда
			// в запросе. Это автоматически приведёт к обратной трансляции
			// идентификатора шарда в ответе
			//
			if (((ih->flags&IPROTO_NO_SHARDS_TRANSLATE) == 0) &&
				(msg->shard_id != rcvr_shard_to (msg->shard_id)))
			{
				msg->shard_id_translated = 1;
				msg->shard_id            = rcvr_shard_to (msg->shard_id);

				stat_sum_static (g_statbase, IPROTO_SHARDS_TRANSLATE, 1);
			}
		}

		//
		// Проверяем идентификатор шарда
		//
		if (msg->shard_id >= MAX_SHARDS)
			return error (_io, msg, ERR_CODE_ILLEGAL_PARAMS, "no such shard");

		//
		// Если для обработчика запроса не установлен флаг только локальной
		// его обработки (то есть запрос можно перенаправить)
		//
		if ((ih->flags&IPROTO_LOCAL) == 0)
		{
			//
			// Если запрос нужно перенаправить на другой инстанс
			//
			if (iproto_need_route (ih, msg))
			{
				//
				// Если это прямой а не перенаправленный на нас запрос
				//
				if (msg == _msg)
				{
					//
					// Если соединения с лидером нет, то надо запустить
					// отдельную нить, которая попробует его дождаться и
					// всё же выполнить запрос
					//
					if (!rcvr_proxy (msg->shard_id))
					{
						//
						// Если уже слишком много проксеров запущено, то
						// данный запрос оставляем в очереди
						//
						if (g_iproto_proxers > cfg.wal_writer_inbox_size)
						{
							stat_sum_static (g_statbase, IPROTO_PROXER_STARVATION, 1);
							return 0;
						}

						//
						// Иначе запускаем нить ожидания лидера и сообщаем,
						// что данный запрос отправлен на обработку
						//
						fiber_create ("iproto/proxer", iproto_wait4proxy, _io, msg, ih);
						return 1;
					}

					//
					// Если соединение с лидером есть, то проксируем запрос
					// напрямую
					//
					return !!iproto_proxy_send (rcvr_proxy (msg->shard_id), _io, ih->name, MSG_IPROXY, msg, NULL, 0);
				}
				//
				// Если запрос был проксирован с другого инстанса, то отдаём
				// клиенту ошибку
				//
				else
				{
					return error (_io, msg, ERR_CODE_LEADER_UNKNOW, "no leader, route loop");
				}
			}
		}

		//
		// Запускаем локальную обработку запроса
		//
		return iproto_local (_io, msg, ih);
	}
	@catch (Error* e)
	{
		return error (_io, _msg, ERR_CODE_UNKNOWN_ERROR, [e reason]);
	}

	return 0;
}

/**
 * @brief Запустить обработку входящих запросов для клиента
 */
static void
client_processrq (struct iproto_service* _service, struct iproto_ingress_svc* _io)
{
	netmsg_io_retain (_io);

	//
	// Максимальное количество запросов для обработки за один раз
	//
	int batch = _service->batch;

	//
	// Обработка запросов, накопленных во входящем буфере, пока они не
	// закончатся или не будет превышен лимит
	//
	struct iproto* msg;
	while ((msg = iproto_rbuf_req (_io)) && (batch > 0))
	{
		//
		// Запускаем обработку запроса, если не хватает обработчиков, то
		// прерываем цикл. Попробуем обработать этот запрос позже
		//
		if (iproto_classify (_io, msg) == 0)
			break;

		//
		// Выбрасываем запрос из буфера ввода
		//
		netmsg_rbuf_ltrim (&_io->rbuf, sizeof (*msg) + msg->data_len);
		--batch;
	}

	//
	// Если в буфере не осталось полного запроса или соединение
	// с клиентом было закрыто в процессе обработки запросов
	//
	if (!iproto_rbuf_req (_io) || (_io->fd < 0))
	{
		//
		// Удаляем данного клиента из очереди на обработку входящих запросов,
		// чтобы его зря не дёргали. Пока дополнительные данные от клиента
		// не получены обработка запросов не имеет смысла
		//
		TAILQ_REMOVE (&_service->processing, _io, processing_link);
		_io->processing_link.tqe_prev = NULL;
	}

	//
	// Иначе если в очереди остался хотя бы один необработанный
	// запрос, то перемещаем данного клиента в конец очереди на
	// обработку запросов (превышен лимит на обработку запросов
	// в пачке)
	//
	else
	{
		TAILQ_REMOVE (&_service->processing, _io, processing_link);
		TAILQ_INSERT_TAIL (&_service->processing, _io, processing_link);
	}

	netmsg_io_release (_io);
}

/**
 * @brief Выполнить один цикл диспетчеризации очереди обработки входящих
 *        запросов для клиентов
 */
static void
service_processrq (ev_prepare* _ev)
{
	struct iproto_service* service = container_of (_ev, struct iproto_service, processrq);

	struct iproto_ingress_svc* c;
	struct iproto_ingress_svc* tmp;
	do
	{
		//
		// Маркер конца очереди
		//
		struct iproto_ingress_svc* last = TAILQ_LAST (&service->processing, ingress_tailq);

		//
		// Делаем один проход по всей очереди входящих соединений, которые
		// получили полные запросы от клиентов и ожидают запуска их обработки
		//
		TAILQ_FOREACH_SAFE (c, &service->processing, processing_link, tmp)
		{
			//
			// Запускаем обработку очередного блока входящих запросов для
			// клиента
			//
			client_processrq (service, c);

			//
			// В процессе обработки клиент может быть снова поставлен в очередь
			// на обработку запросов, поэтому чтобы не зациклиться проверяем
			// маркер конца очереди
			//
			if (c == last)
				break;
		}
	}
	while (!SLIST_EMPTY (&service->workers) && !TAILQ_EMPTY (&service->processing));

	//
	// Чистим память
	//
	fiber_gc ();
}

/**
 * @brief Обратная трансляция идентификатора шарда в ответе
 */
static void
iproto_reply_shard_translate (struct iproto_retcode* _reply)
{
	if (_reply->shard_id_translated)
	{
		_reply->shard_id = rcvr_shard_from (_reply->shard_id);

		//
		// Флаг трансляции сбрасываем только в случае, если идентификатор
		// шарда находится в заданном диапазоне. Иначе считаем, что нам
		// пришёл мусор и ничего не трогаем
		//
		// Такой подход позволяет корректно обрабатывать мусор вместо
		// идентификатора шарда в запросах
		//
		if (_reply->shard_id < MAX_SHARDS)
			_reply->shard_id_translated = 0;
	}
}

struct iproto_retcode*
iproto_reply (struct netmsg_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	struct iproto_retcode* reply = netmsg_wbuf_add_alloc (_wbuf, sizeof (*reply));
	reply->msg_code      = _req->msg_code;
	reply->shard_id_full = _req->shard_id_full;
	reply->data_len      = _wbuf->bytes;
	reply->sync          = _req->sync;
	reply->ret_code      = _rcode;

	return reply;
}

struct iproto_retcode*
iproto_reply_small (struct netmsg_wbuf* _wbuf, const struct iproto* _req, u32 _rcode)
{
	struct iproto_retcode* reply = netmsg_wbuf_add_alloc (_wbuf, sizeof (*reply));
	reply->msg_code      = _req->msg_code;
	reply->shard_id_full = _req->shard_id_full;
	reply->data_len      = sizeof (_rcode);
	reply->sync          = _req->sync;
	reply->ret_code      = _rcode;

	iproto_reply_shard_translate (reply);
	return reply;
}

void
iproto_reply_fixup (struct netmsg_wbuf* _wbuf, struct iproto_retcode* _reply)
{
	iproto_reply_shard_translate (_reply);

	_reply->data_len = _wbuf->bytes - _reply->data_len + sizeof (_reply->ret_code);
}

struct iproto_retcode*
iproto_error (struct netmsg_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _msg)
{
	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, _rcode);
	if (_msg && (strlen (_msg) > 0))
		netmsg_wbuf_add_iov_dup (_wbuf, _msg, strlen (_msg));
	iproto_reply_fixup (_wbuf, reply);
	return reply;
}

struct iproto_retcode*
iproto_error_fmt (struct netmsg_wbuf* _wbuf, const struct iproto* _req, u32 _rcode, const char* _fmt, ...)
{
	static char msg[512];

	va_list ap;
	va_start (ap, _fmt);
	vsnprintf (msg, sizeof(msg), _fmt, ap);
	va_end (ap);

	return iproto_error (_wbuf, _req, _rcode, msg);
}

void
iproto_service_info (struct tbuf* _out, struct iproto_service* _service)
{
	tbuf_printf (_out, "%s:" CRLF, _service->name);
	struct iproto_ingress_svc* c;
	LIST_FOREACH (c, &_service->clients, client_link)
	{
		struct netmsg_io* io = c;
		tbuf_printf (_out, "  - peer: %s" CRLF, net_fd_name (io->fd));
		tbuf_printf (_out, "    fd: %i" CRLF, io->fd);
		tbuf_printf (_out, "    state: %s%s" CRLF, ev_is_active (&io->in) ? "in" : "", ev_is_active (&io->out) ? "out" : "");
		tbuf_printf (_out, "    rbuf: %i" CRLF, tbuf_len(&io->rbuf));
		tbuf_printf (_out, "    pending_bytes: %zi" CRLF, io->wbuf.bytes);

		//
		// FIXME: реализовать вывод в net_buf.*
		//
		// if (!TAILQ_EMPTY (&io->wbuf.q))
		// 	tbuf_printf (_out, "    out_messages:" CRLF);

		// struct netmsg* m;
		// TAILQ_FOREACH (m, &io->wbuf.q, link)
		// 	tbuf_printf (_out, "      - { count: %i }" CRLF, m->count);
	}
}

@implementation IProtoError
- (IProtoError *)
init_code:(u32)code_
     line:(unsigned)line_
     file:(const char *)file_
{
	[self init_line:line_ file:file_];
	code = code_;
	return self;
}

- (u32)
code
{
	return code;
}
@end

#if CFG_primary_addr
static int
iproto_check_config (struct octopus_cfg* _cfg)
{
	extern void out_warning (int, const char*, ...);

	if (!_cfg->primary_addr && (_cfg->primary_port == 0))
	{
		out_warning (0, "'primary_addr' must be defined");
		return -1;
	}

#if CFG_primary_port && CFG_secondary_port
	if (_cfg->primary_addr && (!strchr (_cfg->primary_addr, ':') && !strchr (_cfg->primary_addr, '/') && !_cfg->primary_port))
	{
		out_warning (0, "Option 'primary_port' is not set");
		return -1;
	}

	if (net_fixup_addr (&_cfg->primary_addr, _cfg->primary_port) < 0)
		out_warning (0, "Option 'primary_addr' is overridden by 'primary_port'");

	if (net_fixup_addr (&_cfg->secondary_addr, _cfg->secondary_port) < 0)
		out_warning (0, "Option 'secondary_addr' is overridden by 'secondary_port'");
#endif
	return 0;
}

static void
iproto_init (void)
{
	//
	// Старший бит нужен для работы механизма трансляции шардов
	//
	assert (MAX_SHARDS < 0x7FFF);
	assert (sizeof (struct iproto) == 12);

	g_statbase = stat_register_any ("stat", report_ingress_cnt, NULL, g_stat_ops, nelem (g_stat_ops));
}

static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_iproto_module =
{
	.depend_on    = g_module_depend_on,
	.init         = iproto_init,
	.check_config = iproto_check_config
};

register_module (g_iproto_module)
#endif

register_source ()
