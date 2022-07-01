/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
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

#include <sys/resource.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <unistd.h>
#include <sysexits.h>
#include <sched.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <pickle.h>
#import <tbuf.h>
#import <net_io.h>
#import <assoc.h>

#import <cfg/defs.h>

#import <log_io.h>
#import <log_io_shard.h>
#import <log_io_por.h>
#import <log_io_raft.h>

static struct iproto_service *recovery_service = NULL;
i64 fold_scn = 0;

static void recovery_iproto_ignore (void);
static void recovery_iproto (void);

size_t
sopsz (void* _sop)
{
	return sizeof (struct shard_op) + ((struct shard_op*)_sop)->aux_len;
}

bool
our_shard (const struct shard_op* _sop)
{
	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strncmp (_sop->peer[i], cfg.hostname, sizeof (_sop->peer[i])) == 0)
			return true;
	}

	return false;
}

bool
master_of_sop (const struct shard_op* _sop, const char* _name)
{
	return (strncmp (_sop->peer[0], _name, sizeof (_sop->peer[0])) == 0);
}

struct octopus_cfg_peer *
cfg_peer_by_name (const char* _name)
{
	for (struct octopus_cfg_peer **c = cfg.peer; *c; ++c)
	{
		if (strcmp (_name, (*c)->name) == 0)
			return *c;
	}

	return NULL;
}

const struct sockaddr_in *
peer_addr (const char* _name, enum port_type _port_type)
{
	static struct sockaddr_in sin;

	struct octopus_cfg_peer* c = cfg_peer_by_name (_name);
	if (c)
	{
		if (atosin (c->addr, &sin) == 0)
		{
			if ((_port_type == PORT_REPLICATION) && (c->replication_port > 0))
				sin.sin_port = htons (c->replication_port);

			return &sin;
		}
	}

	return NULL;
}

void
update_route (int _sid, Shard<Shard>* _shard, const char* _master)
{
	//
	// Сообщение "пустышка". Нужно только для того, чтобы использовать
	// очередь в качестве сигнального объекта
	//
	static struct msg_void_ptr dummy_msg;

	//
	// Шард, маршрут которого обновляется
	//
	struct shard_route* route = &shard_rt[_sid];

	//
	// Переинициализируем шард
	//
	// FIXME: надо ли здесь управлять счётчиком ссылок, чтобы если что
	//        ненужный шард был удалён
	//
	route->shard = _shard;

	//
	// Новое соединение с мастером по умолчанию отсутствует
	//
	struct iproto_egress* new_proxy = NULL;

	//
	// Если задано имя мастера. При этом если в качестве мастера
	// назначается текущий инстанс, то считаем такую попытку
	// сбросом мастера в NULL. То есть назначить мастером самого
	// себя нельзя
	//
	if (_master && (!cfg.hostname || (strcmp (cfg.hostname, _master) != 0)))
	{
		//
		// Определяем адрес мастера для данного шарда
		//
		// Адрес определяется только если задано имя мастера и оно не является
		// специальным именем: <dummy_addr>
		//
		const struct sockaddr_in* addr = NULL;
		if (strcmp (_master, "<dummy_addr>") != 0)
		{
			addr = peer_addr (_master, PORT_PRIMARY);
			if (!addr)
			{
				say_error ("Unknown peer '%s', ignoring shard %i route update", _master, _sid);
				return;
			}
		}

		//
		// Если в качестве мастера не был задан <dummy_addr>
		//
		if (addr)
		{
			//
			// Инициализируем статический контекст для управления памятью. Он
			// должен существовать всё время, пока существуют соединения, так
			// что его нельзя распределять на стеке
			//
			static struct netmsg_pool_ctx* ctx = NULL;
			if (!ctx)
			{
				ctx = malloc (sizeof (struct netmsg_pool_ctx));
				netmsg_pool_ctx_init (ctx, "proxy_pool", 64*1024);
			}

			//
			// Настраиваем маршрутизацию команд на мастер (существование соединения
			// с заданныим адресом будет проверено, так что заботиться об этом здесь
			// не надо)
			//
			// Поскольку при проверке идентичности соединения используется контекст,
			// то гарантируется, что все соединения с мастерами не будут пересекаться
			// с соединениями, созданными в других контекстах
			//
			new_proxy = iproto_remote_add_peer (NULL, addr, ctx);
		}
		//
		// Если в качестве мастера был задан <dummy_addr>, то устанавливаем
		// адрес мастера в специальное значение, которое означает, что репликация
		// настраивается по данным конфигурационного файла и перенаправления команд
		// на мастер не нужно
		//
		else
		{
			assert (_shard->dummy);
			new_proxy = (void*)0x1; // FIXME: dummy struct?
		}
	}

	//
	// Уменьшаем число ссылок на старое соединение с мастером если оно
	// есть
	//
	// Это надо сделать в любом случае, так как если новое соединение
	// не совпадает со старым, то число ссылок на него необходимо
	// уменьшить, а если совпадает, то в iproto_remote_add_peer их
	// число будет увеличено и их надо уменьшить до предыдущего значения.
	//
	// NULL в новом соединение обрабатывается аналогично
	//
	if (route->proxy && (route->proxy != (void*)0x1))
		iproto_remote_stop_reconnect (route->proxy);

	//
	// Запоминаем новое соединение. Совпадает оно или нет со старым
	// можно не проверять, так как в случае совпадения произойдёт
	// простое переприсваивание
	//
	route->proxy = new_proxy;

	//
	// Если данный шард не сконфигурирован или находится в процессе
	// загрузки, то ничего больше не делаем
	//
	if (!_shard || [_shard is_loading])
		return;

	//
	// Если данный инстанс является мастером шарда
	//
	if ([_shard master])
	{
		shard_log ("route update, force notify", _sid);

		//
		// Если сигнал об обновлении конфигурации ещё не отправлялся, то
		// отправляем его, чтобы инстанс немедленно разослал информацию
		// о её изменении. Поскольку мы отправляем одно и то же статическое
		// сообщение, то необходимо проверять, что оно ещё не отправлено,
		// чтобы не разрушить список
		//
		if (mbox_count (&recovery->rt_notify_mbox) == 0)
			mbox_put (&recovery->rt_notify_mbox, &dummy_msg, link);
	}
}

/**
 * @brief Процедура периодической рассылки сообщений о конфигурации шардов
 *        данного инстанса octopus по всем инстансам кластера
 *
 * FIXME: присутствует некоторая путаница между peer в конфигурации octopus
 *        и peer для шардов. На самом деле peer в конфигурации - это инстанс
 *        octopus, а peer шарда - это инстанс, на котором размещена копия
 *        его данных. peer'ы шарда - это всегда подмножество peer'ов из
 *        конфигурации. Так вот рассылка UDP сообщений всегда выполняется
 *        по всем peer'ам из конфигурации octopus.
 */
static void
route_notify (va_list _ap __attribute__ ((unused)))
{
	//
	// Сокет для рассылки UDP-сообщений
	//
	int sock = socket (AF_INET, SOCK_DGRAM, 0);
	if (sock == -1)
	{
		say_syserror ("socket");
		return;
	}

	//
	// Копируем имя хоста из блока памяти динамически определяемого
	// размера в блок памяти фиксированного размера (требование
	// протокола)
	//
	// Копируем имя хоста один раз в начале процедуры, так как данный
	// параметр не может меняться в процессе работы программы
	//
	char hostname[16];
	strncpy (hostname, cfg.hostname, sizeof (hostname));

	//
	// Подсчитываем общее число пиров в кластере (себя не считаем) для
	// распределения блока памяти нужного размера
	//
	// Список пиров в конфигурации обозначен как "только-чтение" и не может
	// меняться в процессе работы программы. Поэтому загружаем его один
	// раз при старте процедуры
	//
	int peer_count = 0;
	for (struct octopus_cfg_peer** p = cfg.peer; *p; ++p)
	{
		if (strncmp ((*p)->name, hostname, sizeof (hostname)) != 0)
			++peer_count;
	}

	//
	// Распределяем на стеке память под адреса пиров
	//
	struct sockaddr_in peers[peer_count];

	//
	// Инициализируем адреса с подсчётом их количества (количество адресов
	// может быть меньше количества пиров из конфигурации за счёт ошибок в
	// написании адреса)
	//
	peer_count = 0;
	for (struct octopus_cfg_peer** p = cfg.peer; *p; ++p)
	{
		//
		// Себе сообщения не рассылаем
		//
		if (strncmp ((*p)->name, hostname, sizeof (hostname)) == 0)
			continue;

		//
		// Адрес пира (возвращается адрес статической переменной, так что
		// освобождение памяти не требуется). Некорректные адреса пропускаем
		//
		const struct sockaddr_in* addr = peer_addr ((*p)->name, PORT_PRIMARY);
		if (!addr || (addr->sin_family == AF_UNSPEC))
		{
			say_error ("bad peer addr %s", (*p)->name);
			continue;
		}

		//
		// Добавляем корректный адрес в массив адресов
		//
		peers[peer_count++] = *addr;
	}

	//
	// Начинаем периодическую рассылку сообщений о конфигурации шардов данного
	// инстанса на другие инстансы
	//
	for (;;)
	{
		//
		// Ждём либо сигнала о необходимости разослать изменённую конфигурацию
		// шардов либо истечения заданного периода времени. Поскольку конкретное
		// содержание сообщения в очереди нас не интересует, то сразу зачищаем
		// очередь от всех сообщений
		//
		mbox_timedwait (&recovery->rt_notify_mbox, 1, 1);
		mbox_clear (&recovery->rt_notify_mbox);

		//
		// Если журнала для записи команд нет, то ничего не рассылаем
		//
		if (!recovery->writer)
			continue;

		//
		// Рассылаем по всем пирам текущую конфигурацию шардов
		//
		for (int i = 0; i < nelem (shard_rt); ++i)
		{
			//
			// Пропускаем неинициализированные или заблокированные шарды
			//
			if (!shard_rt[i].shard || !shard_rt[i].shard->executor || shard_rt[i].lock.locked)
				continue;

			//
			// Шард, для которого рассылается конфигурация
			//
			Shard<Shard>* shard = shard_rt[i].shard;

			//
			// Только мастер рассылает сообщения о конфигурации
			//
			if (![shard master])
				continue;

			//
			// Текущий счётчик журнала для шарда
			//
			i64 scn = [shard scn];

			//
			// Копируем конфирурацию шарда на стек, так как в параллельных
			// нитях может быть снова вызвана [shard snapshot_header]
			//
			struct shard_op* psop = [shard snapshot_header];
			u8 bsop[sopsz (psop)];
			struct shard_op* sop = (struct shard_op*)memcpy (bsop, psop, sopsz (psop));;

			//
			// Заголовок IProto-сообщения
			//
			struct iproto header = {.msg_code = MSG_SHARD,
									.shard_id = [shard id],
									.data_len = sizeof (hostname) + sizeof (scn) + sopsz (sop)};

			//
			// Список блоков памяти, из которых будет собираться сообщение
			//
			struct iovec iov[] = {{&header, sizeof (header)},
								  {hostname, sizeof (hostname)},
								  {&scn, sizeof (scn)},
								  {&sop, sopsz (sop)}};

			//
			// Сообщение для отправки пирам
			//
			struct msghdr msg = {.msg_namelen = sizeof (struct sockaddr_in), .msg_iov = iov, .msg_iovlen = nelem (iov)};

			//
			// Рассылаем сообщение о конфигурации шарда по всем пирам
			// кроме себя
			//
			for (int j = 0; j < peer_count; ++j)
			{
				msg.msg_name = &peers[j];
				if (sendmsg (sock, &msg, 0) < 0)
					say_syserror ("sendmsg");
			}
		}
	}
}

/**
 * @brief Интервал проверки таблицы маршрутизации и время, в течении
 *        которого мастера должны подтверждать свою доступность
 *        (секунды)
 *
 * Нужно учитывать, что период отправки одного UDP-сообщения мастером
 * составляет одну секунду. И надо учитывать, что UDP-сообщения могут
 * теряться, так что устанавливать период в одну секунду не стоит.
 */
#define ALIVE_INTERVAL 5.0

/**
 * @brief Проверить таблицу маршрутизации
 */
static void
route_check (va_list _va)
{
	(void)_va;

	//
	// Инициализируем таймер, по которому будем запускать проверку
	// таблицы маршрутизации запросов
	//
	ev_periodic timer = { .coro = 1 };
	ev_periodic_init (&timer, (void*)fiber, 0, ALIVE_INTERVAL, 0);

	for (;;)
	{
		//
		// Ждём заданное время
		//
		ev_periodic_start (&timer);
		ev_periodic* s = yield ();
		assert (s == &timer);
		ev_periodic_stop (&timer);

		//
		// Проходим по всем шардам
		//
		for (int i = 0; i < nelem (shard_rt); ++i)
		{
			//
			// Пропускаем шарды, для которых не настроен мастер
			//
			if (!shard_rt[i].proxy || (shard_rt[i].proxy == (void*)0x1))
				continue;

			//
			// Если сообщений от мастера давно не приходило (пока больше
			// 5ти секунд), то считаем, что мастер больше не доступен и
			// переводим реплику в состояние "только-чтение"
			//
			// FIXME: надо ли здесь останавливать репликацию?
			//
			if ((ev_now () - shard_rt[i].proxy_alive) > ALIVE_INTERVAL)
				update_route (i, shard_rt[i].shard, NULL);
		}
	}
}

/**
 * @brief Вывод сообщения об ошибке в заданный буфер и лог
 *
 * Процедура, в которой используется данный макрос должна определять
 * переменные _wbuf и _req
 */
#define sop_err(_w, _r, ...) \
	{ \
		struct netmsg_head* w = (_w); \
		if (w) \
		{ \
			const struct iproto* r = (_r); \
			iproto_error_fmt (w, r, ERR_CODE_ILLEGAL_PARAMS, __VA_ARGS__); \
		} \
		say_error (__VA_ARGS__); \
	}

/**
 * @brief Загрузка конфигурации шарда из заданного блока памяти с
 *        проверкой её корректности
 */
static struct shard_op*
validate_sop (struct netmsg_head* _wbuf, const struct iproto* _req, void* _data, int _len)
{
	//
	// Проверяем локальную конфигурацию
	//
	if (!cfg.hostname || !cfg.peer || !cfg.peer[0])
	{
		sop_err (_wbuf, _req, "sop: cfg.hostname or cfg.peer unconfigured");
		return NULL;
	}

	//
	// Данные должны содержать как минимум shard_op структуру
	//
	if (_len < sizeof (struct shard_op))
	{
		sop_err (_wbuf, _req, "sop: packet len is too small");
		return NULL;
	}

	//
	// Данные должны содержать полную структуру shard_op
	//
	if (_len < sopsz (_data))
	{
		sop_err (_wbuf, _req, "sop: packet len is too small");
		return NULL;
	}

	struct shard_op* sop = _data;

	//
	// Проверяем версию
	//
	if (sop->ver != 0)
	{
		sop_err (_wbuf, _req, "sop: bad version");
		return NULL;
	}

	//
	// Проверяем наличие модуля, заданного в конфигурации шарда
	//
	if (!objc_lookUpClass (sop->mod_name))
	{
		sop_err (_wbuf, _req, "bad mod name '%s'", sop->mod_name);
		return NULL;
	}

	//
	// Если для шарда не задан мастер
	//
	if (strnlen (sop->peer[0], sizeof (sop->peer[0])) == 0)
	{
		sop_err (_wbuf, _req, "sop: empty master");
		return NULL;
	}

	//
	// Проверяем пиры шарда
	//
	for (int i = 0; i < nelem (sop->peer); ++i)
	{
		//
		// Длина имени пира
		//
		size_t peer_len = strnlen (sop->peer[i], sizeof (sop->peer[i]));

		//
		// Имя пира должно завершаться символом '\0'
		//
		if (peer_len == sizeof (sop->peer[i]))
		{
			sop_err (_wbuf, _req, "sop: bad peer");
			return NULL;
		}

		//
		// Если имя пира не задано, то пропускаем его
		//
		if (peer_len == 0)
			continue;

		//
		// Если имя пира не может быть преобразовано в адрес
		//
		if (!cfg_peer_by_name (sop->peer[i]))
		{
			sop_err (_wbuf, _req, "sop: unknown peer '%s'", sop->peer[i]);
			return NULL;
		}

		//
		// Проверяем список пиров на дубликаты
		//
		for (int j = 0; j < i; ++j)
		{
			if (strncmp (sop->peer[i], sop->peer[j], sizeof (sop->peer[i])) == 0)
			{
				sop_err (_wbuf, _req, "sop: duplicate peer '%s'", sop->peer[i]);
				return NULL;
			}
		}
	}

	//
	// Проверяем параметры "частичного" шарда
	//
	if (sop->type == SHARD_TYPE_PART)
	{
		//
		// "Частичный" шард может размещаться только на реплике
		//
		if (strncmp (sop->peer[0], cfg.hostname, sizeof (sop->peer[0])) == 0)
		{
			sop_err (_wbuf, _req, "sop: partial shard, bad master");
			return NULL;
		}

		//
		// Данный инстанс octopus обязательно должен быть вторым
		// пиром
		//
		if (strncmp (sop->peer[1], cfg.hostname, sizeof (sop->peer[1])) != 0)
		{
			sop_err (_wbuf, _req, "sop: partial shard, bad replica");
			return NULL;
		}

		//
		// Все остальные пиры данного шарда должны быть пустыми
		//
		for (int i = 2; i < nelem (sop->peer); ++i)
		{
			if (strnlen (sop->peer[i], sizeof (sop->peer[i])) != 0)
			{
				sop_err (_wbuf, _req, "sop: partial shard, bad replica");
				return NULL;
			}
		}
	}

	//
	// Проверяем корректность типа шарда
	//
	if ((sop->type != SHARD_TYPE_RAFT) && (sop->type != SHARD_TYPE_POR) && (sop->type != SHARD_TYPE_PART))
	{
		sop_err (_wbuf, _req, "sop: invalid shard type %i", sop->type);
		return NULL;
	}

	return sop;
}

/**
 * @brief Сохранить снапшот
 *
 * Данная функция работает в синхронном режиме для того, чтобы гарантировать
 * неизменность состояния шардов во время сохранения состояния. Реализации
 * модулей, которые обеспечивают управление состояниями шардов и собственно
 * сохраняют это состояние в снапшотах могут реализовывать временные засыпания
 * процесса сохранения, чтобы дать возможность поработать с диском другим
 * процессам, но должны это делать с помощью синхронных блокировок, а не
 * fiber_sleep. Если требуется сохранить снапшот во время работы octopus
 * для обслуживания клиентов, которая не должна блокироваться следует
 * запускать эту процедуру в форке, который гарантирует неизменность состояния
 * шардов в процессе сохранения данных.
 */
static int
snap_write ()
{
	say_debug ("%s: lsn:%"PRIi64, __func__, [recovery lsn]);
	if ([recovery lsn] < 0)
		return -1;

	//
	// Общее число записей в снапшоте
	//
	u32 total_rows = 0;

	//
	// Снапшот запущен для сохранения в совместимом режиме
	//
	bool legacy_mode = 0;

	//
	// Формируем таблицу состояний шардов для сохранения в заголовке
	// снапшота. Изначально все значения инициализируются в 0
	//
	i64 scns[MAX_SHARD] = {0};
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		id<Shard> shard = [recovery shard:i];
		if (!shard)
			continue;

		//
		// Запоминаем @a scn состояния шарда
		//
		scns[i] = [shard scn];

		//
		// Число записей в шарде
		//
		total_rows += [[shard executor] snapshot_estimate];

		//
		// Вычисляем режим совместимости
		//
		if ((i == 0) && [shard is_dummy])
		{
			legacy_mode = 1;
			break;
		}
	}

	//
	// Открываем файл для сохранения снапшота с сохранением
	// заголовка
	//
	XLog* snap = xdir_open_for_write (g_snap_dir, [recovery lsn], scns);
	if (!snap)
	{
		say_syserror ("can't open snap for writing");
		return -1;
	}

	//
	// Пока снапшот сохраняется его имя файла представляет собой
	// <lsn>.snap.inprogress. После сохранения снапшота файл будет
	// переименован в <lsn>.snap. Учитываем это при выводе сообщения
	// в лог
	//
	{
		const char* snapname = xlog_filename (snap);
		char* snapsfx = strrchr (snapname, '.');
		say_info ("saving snapshot into %*.s'", (int)(snapsfx - snapname), snapname);
	}

	//i64 snap_scn = -1;

	//
	// В режиме совместимости только нулевой шард содержит данные
	//
	if (legacy_mode)
	{
		say_info ("legacy snapshot without multi-sharding");

		struct tbuf snap_ini = TBUF (NULL, 0, fiber->pool);

		//
		// Пишем общее количество записей dummy-шарда
		//
		tbuf_append (&snap_ini, &total_rows, sizeof (total_rows));

		//
		// Пишем контрольную сумму dummy-шарда
		//
		u32 run_crc_log = [[recovery shard:0] run_crc_log];
		tbuf_append (&snap_ini, &run_crc_log, sizeof (run_crc_log));

		//
		// Пишем заглушку для совместимости
		//
		u32 run_crc_mod = 0;
		tbuf_append (&snap_ini, &run_crc_mod, sizeof (run_crc_mod));

		//
		// Начальный @a scn снапшота
		//
		i64 snap_scn = ([recovery lsn] == 1) ? 1 : [[recovery shard:0] scn];
		assert (snap_scn > 0);

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, snap_scn, snap_initial|TAG_SYS, tbuf_len (&snap_ini), snap_ini.ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		//
		// Запускаем сохранение состояния dummy-шарда в снапшот
		//
		if ([[[recovery shard:0] executor] snapshot_write_rows:snap] < 0)
			return -1;

		//
		// Пишем финальную запись снапшота
		//
		const char end[] = "END";
		if (xlog_append_data (snap, snap_scn, snap_final|TAG_SYS, strlen (end), end) == NULL)
		{
			say_error ("unable write final row");
			return -1;
		}
	}
	//
	// В режиме мульти-шардинга сохраняем данные всех непустых шардов
	//
	else
	{
		struct tbuf snap_ini = TBUF (NULL, 0, fiber->pool);

		//
		// Пишем версию снапшота
		//
		u8 ver = 0;
		tbuf_append (&snap_ini, &ver, sizeof (ver));

		//
		// Пишем общее количество записей для всех шардов
		//
		tbuf_append (&snap_ini, &total_rows, sizeof (total_rows));

		//
		// Пишем флаги (FIXME: для совместимости с чем?)
		//
		u32 flags = 0;
		tbuf_append (&snap_ini, &flags, sizeof (flags));

		//
		// Пишем начальную запись снапшота
		//
		if (xlog_append_data (snap, -1, snap_initial|TAG_SYS, tbuf_len (&snap_ini), snap_ini.ptr) == NULL)
		{
			say_error ("unable write initial row");
			return -1;
		}

		//
		// Для всех шардов
		//
		for (int i = 0; i < MAX_SHARD; ++i)
		{
			//
			// Шард, данные которого будем сохранять
			//
			id<Shard> shard = [recovery shard:i];
			if (!shard)
				continue;

			//
			// Пишем заголовок шарда. Здесь будет сохранена его конфигурация
			// в виде команды shard_create с текущей конфигурацией шарда и
			// @a scn
			//
			if ([shard snapshot_write_header:snap] == NULL)
			{
				say_error ("unable write initial row");
				return -1;
			}

			//
			// Сохраняем состояние шарда в виде набора записей, соответствующих
			// текущему закоммиченному состоянию, соответствующего @a scn шарда
			//
			if ([[shard executor] snapshot_write_rows:snap] < 0)
				return -1;

			//
			// Пишем закрывающую запись шарда
			//
			char dummy[2] = {0};
			if (xlog_append_shard_data (snap, [shard id], [shard scn], shard_final|TAG_SYS, sizeof (dummy), dummy) == NULL)
				return -1;
		}

		//
		// Пишем финальную запись снапшота
		//
		const char end[] = "END";
		if (xlog_append_data (snap, -1, snap_final|TAG_SYS, strlen (end), end) == NULL)
		{
			say_error ("unable write final row");
			return -1;
		}
	}

	//
	// [XLog close] won't rename empty .inprogress, trick it
	//
	// FIXME: вроде сейчас это уже не так, надо проверить
	//
	//if (xlog_rows (snap) == 0)
	//	xlog_append_successful (snap, 1);

	//
	// Пишем метку конца снапшота
	//
	if (xlog_write_eof_mark (snap) == -1)
	{
		say_syserror ("snap close failed");
		return -1;
	}

	//
	// Фиксируем данные снапшота на диске
	//
	if (xlog_flush (snap) == -1)
	{
		say_syserror ("snap flush failed");
		return -1;
	}

	//
	// Переименовываем файл в <lsn>.snap
	//
	if (xlog_inprogress_rename (snap) == -1)
	{
		say_syserror ("snap inprogress rename failed");
		return -1;
	}

	//
	// Закрываем и удаляем снапшот
	//
	xlog_free (snap);

	fiber_gc ();
	say_info ("done");
	return 0;
}

static void pending_snapshot (ev_timer* _w, int _events __attribute__((unused)));

@implementation Recovery
-(id)
init
{
	[super init];

	mbox_init (&run_crc_mbox);
	mbox_init (&rt_notify_mbox);

	reader = [[XLogReader alloc] init_recovery:self];

	ev_init (&snapshot_timer, pending_snapshot);
	return self;
}

-(i64)
lsn
{
	//
	// Начальный снапшот
	//
	if (unlikely (initial_snap))
		return 1;

	//
	// Шард находится в режиме сохранения данных в локальный журнал
	//
	if (writer)
		return [writer lsn];

	//
	// Шард находится в режиме чтения данных
	//
	if (reader)
		return [reader lsn];

	return -1;
}

-(i64)
scn:(unsigned)_id
{
	assert (_id < nelem (shard_rt));

	return [shard_rt[_id].shard scn];
}

-(id<XLogWriter>)
writer
{
	return writer;
}

-(id<Shard>)
shard:(unsigned)_id
{
	return shard_rt[_id].shard;
}

-(Shard<Shard>*)
shard_alloc:(char)_type
{
	switch (_type)
	{
		case SHARD_TYPE_RAFT:
			return [Raft alloc];

		case SHARD_TYPE_POR:
		case SHARD_TYPE_PART:
			return [POR alloc];

		default:
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad shard type");
	}
}

-(Shard<Shard>*)
shard_create:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop
{
	assert (_sop->ver == 0);
	assert (shard_rt[_shard_id].shard == nil);

	Shard<Shard>* shard = [self shard_alloc:_sop->type];
	[shard init_id:_shard_id scn:_scn sop:_sop];
	[shard set_executor:[[objc_lookUpClass (_sop->mod_name) alloc] init]];

	update_route (shard->id, shard, NULL);

	shard_log ("shard_create", shard->id);
	return shard;
}

-(Shard<Shard>*)
shard_create_dummy:(const struct row_v12*)_row
{
	i64 scn = 1;
	u32 row_count = 0;
	u32 run_crc = 0;

	if (_row)
	{
		scn = _row->scn;
		if (_row->len > (sizeof(u32)*2))
		{
			//
			// При загрузке из снапшота v11 записи не имеют row_count и row_crc
			//
			struct tbuf buf = TBUF (_row->data, _row->len, NULL);
			row_count = read_u32 (&buf);
			run_crc = read_u32 (&buf);
		}
	}

	struct shard_op op = { .ver = 0, .type = SHARD_TYPE_POR, .row_count = row_count, .run_crc_log = run_crc };
	strncpy (op.mod_name, [default_exec_class name], sizeof (op.mod_name));

	struct feeder_param feeder;
	enum feeder_cfg_e fid_err = feeder_param_fill_from_cfg (&feeder, NULL);

	bool is_master = !fid_err && (feeder.addr.sin_family == AF_UNSPEC);

	Shard<Shard>* shard = [self shard_alloc:op.type];
	shard->dummy = true;
	[shard init_id:0 scn:scn sop:&op];
	[shard set_executor:[[default_exec_class alloc] init]];

	update_route (shard->id, shard, is_master ? NULL : "<dummy_addr>");

	shard_log ("shard_create_dummy", shard->id);
	return shard;
}

-(void)
shard_alter_type:(Shard<Shard>**)_shard sop:(struct shard_op*)_sop
{
	Shard* old_shard = *_shard;
	Shard* new_shard = [self shard_alloc:_sop->type];

	[new_shard init_id:old_shard->id scn:old_shard->scn sop:_sop];
	new_shard->loading = old_shard->loading;
	[new_shard set_executor:old_shard->executor];

	*_shard = new_shard;
	[*_shard alter:_sop];

	old_shard->executor = nil;
	[old_shard release];
}

-(void)
shard_op_create:(int)_shard_id sop:(struct shard_op*)_sop
{
	//
	// Создаём шард заданного типа и конфигурации
	//
	Shard<Shard>* shard = [self shard_create:_shard_id scn:1 sop:_sop];
	assert (shard_rt[shard->id].shard == shard);

	//
	// Записываем в журнал конфигурацию шарда с тэгом создания нового шарда
	//
	int count = [shard submit:_sop len:sizeof (*_sop) tag:shard_create|TAG_SYS];

	//
	// Если записать в журнал информацию о создании шарда не удалось,
	// то отменяем создание шарда и уведомляем пользователя
	//
	if (count != 1)
	{
		[shard release];

		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
	}

	//
	// Фиксируем создание шарда
	//
	// Для "частичной" реплики здесь будет запущена загрузка данных с мастера
	// с последующим сбросом снапшота (через adjust_route в remote_hot_standby)
	//
	[shard wal_final_row];
}

-(void)
shard_op_alter_peer:(Shard<Shard>*)_shard sop:(struct shard_op*)_sop
{
	//
	// Пишем новую конфигурацию шарда в журнал
	//
	if ([_shard submit:_sop len:sizeof (*_sop) tag:shard_alter|TAG_SYS] != 1)
		iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

	//
	// Реальное изменение конфигурации шарда делает сам шард
	//
	[_shard alter:_sop];
}

-(void)
shard_op_alter_type:(Shard<Shard>*)_shard type:(char)_type
{
	struct shard_op sop = *[_shard snapshot_header];
	sop.type = _type;
	if ([_shard submit:&sop len:sizeof (sop) tag:shard_alter|TAG_SYS] != 1)
		iproto_raise(ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

	[self shard_alter_type:&_shard sop:&sop];
	shard_log ("shard_alter_type", _shard->id);
}

-(void)
recover_row:(struct row_v12*)_r
{
	static int state = -1;

	assert (_r->shard_id < nelem (shard_rt));

	//
	// Шард, к которому будет применяться данная запись
	//
	Shard<Shard>* shard;
	if (shard_rt[0].shard && shard_rt[0].shard->dummy)
		shard = shard_rt[0].shard;
	else
		shard = shard_rt[_r->shard_id].shard;

	int save_ushard = fiber->ushard;

	//
	// Если на данной машине существует шард, к которому относится команда
	//
	if (shard)
	{
		//
		// Проверяем корректность применения команды к шарду
		//
		if ((_r->scn <= shard->scn) && shard->snap_loaded && !shard->dummy)
		{
			say_debug ("%s: skip SHARD:%d LSN:%"PRIi64" SCN:%"PRIi64" tag:%s", __func__, _r->shard_id, _r->lsn, _r->scn, xlog_tag_to_a (_r->tag));
			return;
		}

		//
		// Устанавливаем текущим шардом для потока изменяемый шард
		//
		fiber->ushard = shard->id;
	}

	@try
	{
		say_debug ("%s: SHARD:%d LSN:%"PRIi64" SCN:%"PRIi64" tag:%s", __func__, _r->shard_id, _r->lsn, _r->scn, xlog_tag_to_a (_r->tag));
		if (_r->len > 0)
			say_debug3 ("	%s", tbuf_to_hex (&TBUF (_r->data, _r->len, fiber->pool)));

		int tag = _r->tag&TAG_MASK;
		switch (tag)
		{
			case snap_initial:
				//
				// Если шардирование не включено
				//
				if (_r->scn != -1)
					shard = [self shard_create_dummy:_r];

				state = snap_initial;
				break;

			case snap_final:
				if ([self shard:0] && [[self shard:0] is_dummy])
					[[self shard:0] recover_row:_r];

				state = snap_final;
				return;

			case wal_final:
				assert (false);

			case shard_create:
				if (cfg.hostname == NULL)
					panic ("cfg.hostname is missing");

				assert (shard == nil);
				{
					struct shard_op* sop = (struct shard_op*)_r->data;
					if (our_shard (sop) || remote_loading)
					{
						//
						// Создаём шард с заданными параметрами
						//
						shard = [self shard_create:_r->shard_id scn:_r->scn sop:sop];

						//
						// Если это частичная реплика, то устанавливаем для неё
						// начальный SCN для загрузки данных с мастера
						//
						if (sop->type == SHARD_TYPE_PART)
							[(POR*)shard set_remote_scn:_r];

						//
						// Если команда создания шарда загружена из журнала, а не снапшота,
						// то устанавливаем для шарда признак, что снапшот уже загружен
						//
						if (state == snap_final)
							shard->snap_loaded = true;
					}
					else
					{
						say_error ("shard %i will be ignored", _r->shard_id);
					}
				}
				return;

			case shard_alter:
				if (cfg.hostname == NULL)
					panic ("cfg.hostname is missing");

				//
				// Если есть что альтерить
				//
				// Здесь отрабатываем только изменение типа шарда, остальные варианты команды
				// alter (изменение списка пиров) будет выполнена непосредственно шардом
				//
				if (shard)
				{
					struct shard_op* sop = (struct shard_op*)_r->data;
					if (our_shard (sop))
					{
						struct shard_op old = *[shard snapshot_header];
						if (sop->type != old.type)
							[self shard_alter_type:&shard sop:sop];
					}
				}
				break;

			default:
				break;
		}

		//
		// Если здесь шарда нет, то сообщаем о проблеме
		//
		if (!shard && (tag != snap_initial))
			say_warn ("shard %d is not exist for row with LSN:%"PRIi64" SCN:%"PRIi64" tag:%s [%s]",
					  _r->shard_id, _r->lsn, _r->scn, xlog_tag_to_a (_r->tag),
					  tbuf_to_hex (&TBUF (_r->data, _r->len, fiber->pool)));

		//
		// Применяем запись непосредственно к шарду
		//
		if (shard)
			[shard recover_row:_r];

		if (unlikely (fold_scn))
		{
			if ((_r->scn == fold_scn) && ((_r->tag&~TAG_MASK) == TAG_WAL))
			{
				if (shard && [(id)[shard executor] respondsTo:@selector (snapshot_fold)])
					exit ([(id)[shard executor] snapshot_fold]);
				exit (snap_write ());
			}
		}
	}
	@catch (Error* e)
	{
		say_error ("Recovery: %s at %s:%i\n%s", e->reason, e->file, e->line, e->backtrace);

		struct tbuf* out = tbuf_alloc (fiber->pool);
		[[shard executor] print:_r into:out];

		say_error ("Failed row: %.*s\n", tbuf_len (out), (char*)out->ptr);
		@throw;
	}
	@finally
	{
		//
		// В любом случае восстанавливаем текущий шард
		//
		fiber->ushard = save_ushard;
	}

	say_debug2 ("%s: => recovery LSN:%"PRIi64, __func__, [self lsn]);
}

-(i64)
load_from_local
{
	if (fold_scn)
	{
		//
		// select snapshot before desired scn
		//
		XLog* snap = xdir_find_with_scn (g_snap_dir, fold_scn, 0);
		[reader load_full:snap];

		say_error ("unable to find record with SCN:%"PRIi64, fold_scn);
		exit (EX_OSFILE);
	}

	i64 local_lsn = [reader load_full:nil];
	title (NULL);

	return local_lsn;
}

-(int)
load_from_remote
{
	int count = 0;
	struct feeder_param feeder;
	XLogRemoteReader* remote_reader = [[XLogRemoteReader alloc] init_recovery:self];

	remote_loading = true;

	//
	// Если в конфиге заданы параметры соединения с мастером, то
	// загружаем данные с него
	//
	if ((cfg.wal_feeder_addr != NULL) && (*cfg.wal_feeder_addr != 0))
	{
		enum feeder_cfg_e fid_err = feeder_param_fill_from_cfg (&feeder, NULL);
		assert (!fid_err && feeder.addr.sin_family != AF_UNSPEC);
		count = [remote_reader load_from_remote:&feeder];
	}
	else
	{
		//
		// Проходим по всем инстансам кластера
		//
		for (struct octopus_cfg_peer** p = cfg.peer; cfg.peer && *p; ++p)
		{
			//
			// Пропускаем себя
			//
			if (strcmp((*p)->name, cfg.hostname) == 0)
				continue;

			//
			// Запускаем загрузку данных с фильтром по шарду с каждого
			// инстанса кластера
			//
			// FIXME: почему не делается попытка определить мастера
			//        данного шарда для загрузки данных только с него?
			//
			// FIXME: почему не делается попытки грузить данные только для
			//        тех шардов, которые находятся на данном инстансе.
			//        По сути получается, что мы грузим данные всего кластера
			//        вместо того, чтобы загрузить только нужную часть. В
			//        итоге для включения инстанса в кластер требуется, чтобы
			//        на нём было достаточно оперативки для полного объёма
			//        данных в кластере
			//
			//        Скорее всего дело в том, что пока не загрузишь все
			//        данные не поймёшь, какие данные будут в итоге относится
			//        к данному кластеру. Это можно было бы решить предварительным
			//        опросом инстансов кластера, чтобы определить текущую
			//        его конфигурацию
			//
			feeder = (struct feeder_param)
			{
				.ver = 2,
				.addr = *peer_addr ((*p)->name, PORT_REPLICATION),
				.filter = {.type = FILTER_TYPE_C, .name = "shard"}
			};
			count += [remote_reader load_from_remote:&feeder];
		}
	}

	remote_loading = false;

	[remote_reader free];
	return count;
}

void
wal_lock (va_list ap __attribute__((unused)))
{
	while (xdir_lock (g_wal_dir) != 0)
		fiber_sleep (1);

	[recovery enable_local_writes];
}

-(void)
simple:(struct iproto_service*)service
{
	recovery_service = service;
	recovery_iproto_ignore ();

	//
	// Загружаем локальные данные
	//
	i64 local_lsn = [self load_from_local];

	//
	// Если локальных данных нет
	//
	if (local_lsn == 0)
	{
		//
		// Загружаем параметры репликации из конфига
		//
		struct feeder_param feeder;
		enum feeder_cfg_e fid_err = feeder_param_fill_from_cfg (&feeder, NULL);

		//
		// Если репликация не настроена, то завершаем работу программы
		//
		if ((fid_err || (feeder.addr.sin_family == AF_UNSPEC)) && ((cfg.peer == NULL) || (*cfg.peer == NULL)))
		{
			say_error ("unable to find initial snapshot");
			say_info ("don't you forget to initialize storage with --init-storage switch?");
			exit (EX_USAGE);
		}
	}

	//
	// Если задана подгрузка данных с диска
	//
	if (cfg.local_hot_standby)
	{
		[reader hot_standby];

		for (int i = 0; i < MAX_SHARD; i++)
			[[self shard:i] wal_final_row];

		fiber_create ("wal_lock", wal_lock, self);
	}
	//
	// Иначе запускаем подгрузку данных с мастера/мастеров
	//
	else
	{
		[self enable_local_writes];
	}
}

/**
 * @brief Проверка эквивалентности директорий
 */
static int
same_dir (XLogDir* _a, XLogDir* _b)
{
	struct stat sta;
	struct stat stb;

	if ((xdir_stat (_a, &sta) == 0) && (xdir_stat (_b, &stb) == 0))
		return sta.st_ino == stb.st_ino;
	else
		return strcmp (xdir_dirname (_a), xdir_dirname (_b)) == 0;
}

-(void)
lock
{
	//
	// Проверяем, что директория локальных данных не захвачена каким-либо
	// другим инстансом
	//
	if (xdir_lock (g_wal_dir) < 0)
		panic_syserror ("Can't lock wal_dir:%s", xdir_dirname (g_wal_dir));
	say_info ("WAL dir '%s' exclusive lock acquired", xdir_dirname (g_wal_dir));

	//
	// Если директории снапшотов и журналов не совпадают, то захватываем
	// обе директории
	//
	if (!same_dir (g_wal_dir, g_snap_dir))
	{
		if (xdir_lock (g_snap_dir) < 0)
			panic_syserror ("Can't lock snap_dir:%s", xdir_dirname (g_snap_dir));
		say_info ("SNAP dir '%s' exclusive lock acquired", xdir_dirname (g_snap_dir));
	}
	else
	{
		say_info ("SNAP dir '%s' equal to WAL dir '%s'. No additional lock required", xdir_dirname (g_snap_dir), xdir_dirname (g_wal_dir));
	}
}

-(void)
enable_local_writes
{
	//
	// Захватываем директории для чтения/записи локальных данных
	//
	[self lock];

	//
	// Закрываем движок чтения локальных журналов запоминая LSN последней
	// прочитанной записи, после старта программы и начальной загрузки
	// данных с диска он больше не нужен
	//
	i64 reader_lsn = [reader recover_finalize];
	[reader free];
	reader = nil;

	//
	// LSN с которой будут записываться последующие данные в журнал равен
	// LSN последней прочитанной записи (то есть продолжаем запись с того
	// места, где её закончили в прошлый раз)
	//
	i64 writer_lsn = reader_lsn;

	//
	// Если никаких данных из локальных журналов загружено не было
	//
	if (reader_lsn == 0)
	{
		//
		// Грузим все данные в память данного инстанса (запись в локальные
		// журналы при этом не выполняется)
		//
		int count = [self load_from_remote];
		//
		// Если не пришло даже начальной записи, то завершаем работу инстанса
		//
		if (count < 1)
		{
			say_error ("unable to pull initial snapshot");
			exit (1);
		}

		//
		// Если не включено микрошардирование и задана синхронизация SCN с LSN,
		// то устанавливаем начальный LSN для записи по SCN загруженного шарда
		//
		if ([self shard:0] && [[self shard:0] is_dummy])
		{
			assert ([[self shard:0] scn] > 0);
			if (cfg.sync_scn_with_lsn)
				writer_lsn = [[self shard:0] scn];
		}
		//
		// Для случая микрошардирования LSN не может быть синхронизирован с SCN
		// (поскольку SCN ведётся по каждому шарду отдельно, а LSN для них всех
		// общий), поэтому начинаем LSN всегда с единицы
		//
		else
		{
			writer_lsn = 1;
		}
	}

	//
	// Включаем запись данных в локальные журналы начиная с последней
	// загруженной из локальных данных записи
	//
	[self configure_wal_writer:writer_lsn];

	//
	// Для шардов, которые расположены на данном инстансе, настраиваем
	// маршрутизацию и включаем подгрузку новых данных с мастеров. Все
	// остальные шарды удаляем из памяти, чтобы они не мешались
	//
	// Это необходимо и при начальной загрузке данных с мастеров при
	// старте пустого сервера, так как обработка загружаемых записей
	// выполняется через Recovery, который не поддерживает wal_final_row,
	// а следовательно не вызывает wal_final_row для шардов
	//
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		Shard* shard = [self shard:i];
		if (shard)
		{
			if ([shard our_shard])
				[shard enable_local_writes];
			else
				[shard release];
		}
	}

	//
	// Если это первый запуск инстанса, то сбрасываем загруженные данные
	// на диск, чтобы сформировать начальный снапшот инстанса
	//
	if (reader_lsn == 0)
	{
		say_info ("Saving initial snapshot with LSN:%"PRIi64, writer_lsn);

		//
		// Запускаем немедленный сброс снапшота в "параллельном" потоке, а не
		// запрашиваем отложенное сохранение снапшота через request_snapshot,
		// чтобы максимально быстро сохранить начальное состояние инстанса
		//
		// Поскольку это сохранение первого снапшота то никаких конфликтов
		// имён файлов здесь быть не должно
		//
		fiber_create ("snapshot/initial", fork_and_snapshot);
	}

	recovery_iproto ();
}

/**
 * @brief Поток, выполняющий сброс по сигналу накопленных в run_crc_log
 *        контрольных сумм шардов в журнал
 */
static void
run_crc_writer (va_list _ap)
{
	ev_tstamp submit_tstamp = ev_now ();
	ev_tstamp delay = va_arg (_ap, ev_tstamp);

	for (;;)
	{
		//
		// Ждём, когда для какого-нибудь из шардов, для которых мастером является
		// данный инстанс, не будет запрошен сброс в журнал накопленной контрольной
		// суммы
		//
		mbox_wait (&recovery->run_crc_mbox);
		mbox_clear (&recovery->run_crc_mbox);

		//
		// Контрольная сумма сбрасывается не чаще заданного в конфигурации
		// периода времени
		//
		if ((ev_now () - submit_tstamp) < delay)
			continue;

		@try
		{
			//
			// Сбрасываем контрольные суммы для всех шардов, для которых
			// данный инстанс является мастером
			//
			for (int i = 0; i < MAX_SHARD; ++i)
			{
				id<Shard> shard = [recovery shard:i];
				if (shard && ![shard is_loading] && ![shard is_replica])
				{
					//
					// Пытаемся выполнить запись контрольной суммы в журнал
					//
					while ([shard submit_run_crc] < 0)
						fiber_sleep (0.1);
				}
			}
		}
		@catch (Error* e)
		{
			say_warn ("run_crc submit failed, [%s reason:\"%s\"] at %s:%d", [[e class] name], e->reason, e->file, e->line);
			[e release];
		}

		//
		// Запоминаем новое время сброса контрольных сумм
		//
		submit_tstamp = ev_now ();
		fiber_gc ();
	}
}

/**
 * @brief Процедура периодической записи в журнал "пустых" команд
 *        для поддержки связи с репликами в случае отсутствия потока
 *        данных
 *
 * Данный механизм в принципе дублирует механизм рассылки NOP в Feeder
 * (один из этих механизмов можно отключить, одновременно оба они не
 * нужны). Однако если механизм Feeder решает только задачу поддержки
 * в рабочем состоянии соединения с репликами (чтобы избежать закрытия
 * соединения по таймауту), то данный механизм помимо решения такой же
 * задачи решает ещё и задачу гарантии сброса снапшотов в инстансах за
 * счёт принудительного увеличения LSN всех связанных с шардом инстансов
 * (иначе при отсутствии активности шарда ожидание сброса снапшота может
 * продлиться неопределённо долго).
 *
 * В обоих случаях нет смысла писать в журнал команды NOP если поток данных
 * и так достаточен, поэтому пишем их только для шардов, которые неактивны
 * в течении заданного времени. Активность шарда проверяем по изменению его
 * SCN.
 */
static void
nop_hb_writer (va_list _ap)
{
	//
	// Период проверки потока данных и рассылки команд NOP
	//
	ev_tstamp delay = va_arg (_ap, ev_tstamp);

	//
	// Данные команды NOP. Сейчас никак не используются, однако на будущее
	// резервируем два байта
	//
	char body[2] = {0};

	//
	// Инициализируем текущие значения SCN шардов
	//
	i64 scns[MAX_SHARD];
	for (int i = 0; i < MAX_SHARD; ++i)
	{
		id<Shard> shard = [recovery shard:i];
		scns[i] = (shard && ![shard is_loading]) ? [shard scn] : 0;
	}

	for (;;)
	{
		//
		// Ждём заданное время
		//
		fiber_sleep (delay);

		//
		// Для всех шардов
		//
		for (int i = 0; i < MAX_SHARD; ++i)
		{
			id<Shard> shard = [recovery shard:i];

			//
			// Если на данном инстансе есть шард и он не находится в режиме
			// загрузки данных
			//
			if (shard && ![shard is_loading])
			{
				//
				// Если SCN шарда на мастере не изменился за заданное время,
				// то пишем в журнал пустую команду
				//
				// В случае невозможности сохранить команду в шарде здесь
				// просто не будут выполнены никакие изменения, попробуем
				// позже
				//
				if ((scns[i] == [shard scn]) && [shard master])
					[shard submit:body len:sizeof (body) tag:nop|TAG_SYS];

				//
				// Обновляем SCN (поскольку NOP тоже может поменять SCN шарда, то
				// нельзя до предыдущей проверки сохранить scn и затем использовать
				// его здесь)
				//
				scns[i] = [shard scn];
			}
		}
	}
}

-(void)
configure_wal_writer:(i64)_lsn
{
	if (fold_scn)
		return;

	//
	// Если запись в локальные журналы заблокирована то создаём
	// специальную заглушку, которая просто подсчитывает число
	// "сохранённых" записей
	//
	if (cfg.wal_writer_inbox_size == 0)
	{
		writer = xlog_writer_dummy (_lsn);
	}
	//
	// Иначе создаём полноценный журнал и запускаем нити периодического
	// сброса в него служебных записей по шардам
	//
	else
	{
		//
		// Создаём объект для записи данных в локальные журналы
		//
		writer = xlog_writer_xlog (_lsn, self);

		//
		// Если задан режим сверки контрольных сумм, то создаём
		// поток сброса накопленной контрольной суммы для шардов
		// в журнал
		//
		if (cfg.run_crc_delay > 0)
			fiber_create ("run_crc", run_crc_writer, cfg.run_crc_delay);

		//
		// Если задан режим поддержки связи с репликами, то включаем
		// поток периодического сброса NOP-команд в журнал
		//
		if (cfg.nop_hb_delay > 0)
			fiber_create ("nop_hb", nop_hb_writer, cfg.nop_hb_delay);
	}
}

-(int)
write_initial_state
{
	initial_snap = true;
	return snap_write ();
}

-(void)
request_snapshot
{
	//
	// Задержка срабатывания снапшота в секундах
	//
	static ev_tstamp delay = 0.0;
	if (delay == 0.0)
		delay = getenv ("OCTOPUS_TEST") ? 0.1 : 15.0;

	ev_timer_stop (&snapshot_timer);
	ev_timer_set (&snapshot_timer, delay, 0.0);
	ev_timer_start (&snapshot_timer);
}

-(int)
fork_and_snapshot
{
	pid_t p;
	int status;
	i64 lsn;

	assert (fiber != sched);

	if ([self lsn] <= 0)
	{
		say_error ("can't save snapshot: LSN is unknown");
		return -1;
	}

	wlock (&snapshot_lock);
	lsn = [self lsn];
	p = oct_fork ();
	wunlock (&snapshot_lock);
	switch (p)
	{
		case -1:
			say_syserror ("fork");
			return -1;

		case 0: /* child, the dumper */
			current_module = NULL;
			fiber->name = "dumper";
			title ("(%" PRIu32 ")", getppid ());
			fiber_destroy_all ();
			palloc_unmap_unused ();
			close_all_xcpt (3, stderrfd, sayfd, xdir_fd (g_snap_dir));

			int fd = open ("/proc/self/oom_score_adj", O_WRONLY);
			if (fd)
			{
				if (write (fd, "900\n", 4) != 4)
					say_error ("can't write into /proc/self/oom_score_adj");
				close (fd);
			}

			//
			// Разрешаем процессу дампера работать только на заданном списке
			// процессоров
			//
			if (cfg.snapper_sched_affinity != NULL)
			{
				long nproc = sysconf (_SC_NPROCESSORS_ONLN);

				cpu_set_t mask;
				CPU_ZERO (&mask);
				for (int i = 0; (cfg.snapper_sched_affinity[i] != '\0') && (i < nproc); ++i)
				{
					if (cfg.snapper_sched_affinity[i] != '0')
						CPU_SET (i, &mask);
				}

				if (sched_setaffinity (0, sizeof (mask), &mask) == -1)
					say_error ("can't set snapper sched affinity with %s", cfg.snapper_sched_affinity);

				say_info ("current snapper sched cpu = %d", sched_getcpu ());
			}

			//
			// Настраиваем приоритет работы дампера
			//
			if (cfg.snapper_proc_priority)
			{
				id_t pid  = getpid ();
				int  res;

				res = setpriority (PRIO_PROCESS, pid, cfg.snapper_proc_priority);
				if ((res == -1) && errno)
					say_error ("failed to set priority (%d), reason: '%s'", cfg.snapper_proc_priority, strerror (errno));
				else
					say_info ("set snapper process priority to %d", cfg.snapper_proc_priority);
			}

			//
			// Выполняем сброс снапшота на диск
			//
			int r = snap_write ();

#ifdef COVERAGE
			__gcov_flush ();
#endif
			_exit (r != 0 ? errno : 0);

		default: /* parent, wait for child */
			snapshot_running = true;
			status = wait_for_child (p);
			snapshot_running = false;
			if (status == 0)
				last_snapshot_lsn = lsn;
			return status;
	}
}

-(const char*)
status
{
	Shard<Shard>* shard = [self shard:0];
	if (shard && shard->dummy) // legacy mode
		return [shard status];
	return cfg.hostname;
}

-(void)
shard_info:(struct tbuf*)buf
{
	for (int i = 0; i < nelem(shard_rt); i++) {
		const struct shard_route *rt = shard_rt + i;
		if (rt->shard || rt->proxy) {
			tbuf_printf(buf, "%i: {", i);
			route_info(rt, buf);
			tbuf_printf(buf, "}\r\n");
		}
	}
}
@end

void
fork_and_snapshot (va_list _ap __attribute__((unused)))
{
	if ([recovery fork_and_snapshot] != 0)
		[recovery request_snapshot];
}

static void
pending_snapshot (ev_timer* _w, int _events __attribute__((unused)))
{
	//
	// Если снапшот уже сохраняется или с предыдущего снапшота не было сделано
	// ни одной записи в журнал или с начального снапшота не было сделано ни
	// одной записи в журнал, то откладываем сохранение снапшота на одну
	// секунду
	//
	// Фактически мы здесь ждём пока завершится сохранение предыдущего снапшота
	// и сменится LSN для записи нового, чтобы не получилось конфликта по именам
	// файлов снапшотов
	//
	// FIXME: это на самом деле не есть хорошо, так как мы откладываем сохранение
	//        в том числе и очень важных снапшотов, например для шардов, которые
	//        были загружены без записи данных в журналы. Можно было бы реализовать
	//        другую схему, когда при конфликте имён снапшотов к имени добавлялся
	//        бы порядковый номер снапшота с данным LSN. Пока я это реализовывать
	//        не стал, так как текущая схема работает и всех устраивает, а делать
	//        что-то новое без реальной необходимости не хочется. Поэтому просто
	//        оставлю вариант решения здесь в виде комментария
	//
	if (recovery->snapshot_running || ([recovery lsn] == recovery->last_snapshot_lsn) || ([recovery lsn] == 1))
	{
		ev_timer_set (_w, 1.0, 0.0);
		ev_timer_start (_w);
		return;
	}

	//
	// Иначе запускаем создание снапшота в "параллельном" потоке
	//
	fiber_create ("snapshot/deadline", fork_and_snapshot);
}

/**
 * @brief Индекс пира в данной конфигурации шарда
 */
static int
peer_idx (const struct shard_op* _sop, const char* _peer)
{
	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strncmp (_sop->peer[i], _peer, sizeof (_sop->peer[i])) == 0)
			return i;
	}

	return -1;
}

/**
 * @name Команды управления шардом
 */
/** @{*/
/**
 * @brief Создать новый шард с заданным списком реплик и текущим
 *        инстансом в качестве мастера
 */
#define SHARD_CMD_CREATE_SHARD 0
/**
 * @brief Удалить шард
 *
 * Предварительно от шарда должны быть отключены все реплики
 */
#define SHARD_CMD_DELETE_SHARD 1
/**
 * @brief Преобразовать DUMMY-шард в обычный шард
 */
#define SHARD_CMD_UPGRADE_DUMMY_SHARD 2
/**
 * @brief Подключить реплику к шарду
 */
#define SHARD_CMD_ADD_PEER 3
/**
 * @brief Отключить реплику от шарда
 */
#define SHARD_CMD_REMOVE_PEER 4
/**
 * @brief Задать новый мастер шарда из списка его пиров
 *
 * Работает и для мастера и для реплик, однако для мастера приводит
 * к записи соответствующей команды в журнал и перенастройке конфигурации,
 * а для реплики - только к перенастройке конфигурации. Ожидается, что
 * реплика после перенастройки загрузит команду смены конфигурации с
 * мастера и тогда уже запишет её в свой журнал.
 */
#define SHARD_CMD_SET_MASTER 5
/**
 * @brief Изменить тип шарда
 */
#define SHARD_CMD_CHANGE_SHARD_TYPE 6
/**
 * @brief Удалить шард из памяти и заново перезагрузить его с
 *        мастера по приходу UDP-пакета от мастера
 */
#define SHARD_CMD_RESET 7
/**
 * @brief Принудительно назначить реплику в качестве мастера
 *
 * Данная команда работает только если мастер недоступен. При
 * этом данная команда назначает в качестве мастера текущий
 * инстанс. Никаких других изменений конфигурации не выполняется,
 * поэтому удалять недоступый мастер нужно командой REMOVE_PEER.
 * После выполнения данной команды на репликах шарда необходимо
 * выполнить команду RESET.
 */
#define SHARD_CMD_FORCE_MASTER 8
/** @}*/

/**
 * @brief Управление шардами через протокол IProto
 */
static void
iproto_shard_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	//
	// Инициализируем буфер для чтения данных запроса
	//
	struct tbuf data = TBUF (_req->data, _req->data_len, NULL);

	//
	// Идентификатор шарда
	//
	int shard_id = _req->shard_id;
	if (shard_id > nelem (shard_rt))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard_id too big");

	//
	// Версия протокола
	//
	int version = read_u8 (&data);
	if (version != 1)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad version");

	//
	// Субкоманда управления шардами
	//
	int cmd = read_u8 (&data);

	//
	// Шард, к которому будет применена команда
	//
	struct shard_route* route = &shard_rt[shard_id];

	//
	// Обработка команды создания шарда
	//
	if (cmd == SHARD_CMD_CREATE_SHARD)
	{
		//
		// Пока есть dummy-шард новые шарды создать нельзя
		//
		// То есть нельзя смешивать две схемы развёртывания кластера: со
		// статической настройкой схемы данных и репликации из конфигурации
		// и динамической настройкой
		//
		if (shard_rt[0].shard && shard_rt[0].shard->dummy)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create shards while dummy shard exists");

		//
		// Повторно создать уже существующий шард нельзя
		//
		// Если одновременно дать команду на создание одного и того же шарда
		// двум инстансам, то кластер встанет раком. Однако данная проблема
		// вроде бы решается командами управления шардами, так что бороться
		// с данной проблемой не будем, слишком сложно
		//
		if (route->shard)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard already exists");

		//
		// Формируем конфигурацию шарда по данным пользователя
		//
		struct shard_op sop;
		memset (&sop, 0, sizeof (sop));
		sop.ver  = 0;
		sop.type = read_u8 (&data);
		strncpy (sop.mod_name, [recovery->default_exec_class name], sizeof (sop.mod_name));

		//
		// Для шарда, который существует в кластере, но не находится на
		// данном инстансе можно создать только частичную реплику
		//
		if (route->proxy && (sop.type != SHARD_TYPE_PART))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard already exists, you can create only partial replica for it");

		//
		// Частичную реплику можно создать только для шарда, который уже
		// есть где-то в кластере
		//
		if (!route->proxy && (sop.type == SHARD_TYPE_PART))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard is not exists, can't create partial replica");

		//
		// В зависимости от типа создаваемого шарда формируем список пиров
		//
		switch (sop.type)
		{
			case SHARD_TYPE_POR:
				//
				// Мастером для шарда будет инстанс octopus'а, на котором
				// запущена данная команда
				//
				strncpy (sop.peer[0], cfg.hostname, sizeof (sop.peer[0]));
				//
				// Репликами будут первые четыре инстанса, заданных в параметрах
				// команды
				//
				for (int i = 1; i < nelem (sop.peer); ++i)
					strncpy (sop.peer[i], read_bytes (&data, sizeof (sop.peer[i])), sizeof (sop.peer[i]));
				break;

			case SHARD_TYPE_RAFT:
				//
				// Мастером для шарда будет инстанс octopus'а, на котором
				// запущена данная команда
				//
				strncpy (sop.peer[0], cfg.hostname, sizeof (sop.peer[0]));
				//
				// Репликами будут первые два заданные в параметрах команды
				// создания шарда инстанса
				//
				for (int i = 1; i < 3; ++i)
					strncpy (sop.peer[i], read_bytes (&data, sizeof (sop.peer[i])), sizeof (sop.peer[i]));
				break;

			case SHARD_TYPE_PART:
				//
				// Мастером для шарда будет первый заданный в параметрах создания
				// хоста инстанс
				//
				strncpy (sop.peer[0], read_bytes (&data, sizeof (sop.peer[0])), sizeof (sop.peer[0]));
				//
				// Репликой будет инстанс octopus'а, на котором запущена данная
				// команда
				//
				strncpy (sop.peer[1], cfg.hostname, sizeof (sop.peer[1]));
				break;

			default:
				iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad shard type %i", sop.type);
				break;
		}

		//
		// Проверяем корректность заданных в конфигурации шарда пиров
		//
		for (int i = 0; i < nelem (sop.peer); ++i)
		{
			if (*sop.peer[i] && !peer_addr (sop.peer[i], PORT_PRIMARY))
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");
		}

		//
		// Если сформированная конфигурация шарда валидна
		//
		if (!validate_sop (_wbuf, _req, &sop, sizeof (sop)))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "wrong shard configuration");

		//
		// ... то запускаем собственно создание шарда
		//
		[recovery shard_op_create:shard_id sop:&sop];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Шард, для которого пришла команда
	//
	Shard<Shard>* shard = route->shard;
	if (!shard)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no such shard on this instance");

	//
	// Если шард находится в состоянии загрузки, то никакие команды
	// для него выполнить нельзя, надо дождаться загрузки
	//
	if (shard->loading)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard is in loading state, please wait");

	//
	// Команда преобразования DUMMY-шарда в обычный
	//
	if (cmd == SHARD_CMD_UPGRADE_DUMMY_SHARD)
	{
		if (!shard->dummy)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "not dummy");
		if (!cfg.hostname)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "hostname is not configured");

		//
		// Преобразуем шард
		//
		shard->dummy = false;
		//
		// Мастером шарда становится инстанс, на котором выполнили команду
		//
		strncpy (shard->peer[0], cfg.hostname, sizeof (shard->peer[0]));
		//
		// DUMMY шард всегда является шард типа POR. После преобразования он
		// не имеет реплик, так что ему их надо добавлять отдельно
		//

		//
		// Запрашиваем сброс снапшота
		//
		// Если здесь была запрошена запись нового снапшота сразу после ранее
		// сохранённого снапшота, то запись будет отложена до тех пор, пока в
		// журнале не появится первая команда с новым LSN. После этого снапшот
		// будет сохранён. Это связано с тем, что снапшоты нумеруются по текущему
		// LSN и попытка сохранить два снапшота подряд приведёт к конфликту по
		// именам файлов (оно будет одним и тем же)
		//
		[recovery request_snapshot];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Текущая конфигурация шарда
	//
	// Копируем на стек, чтобы гарантировать, что данные не будут переписаны
	// очередным вызовом [shard snapshot_header]
	//
	struct shard_op sop = *[shard snapshot_header];

	//
	// Обработка команды смены мастера
	//
	if (cmd == SHARD_CMD_SET_MASTER)
	{
		//
		// Имя пира, который становится мастером
		//
		char* peer = read_bytes (&data, 16);

		//
		// Команда смены мастера доступна только для шардов типа POR/PART
		//
		if ((sop.type != SHARD_TYPE_POR) && (sop.type != SHARD_TYPE_PART))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "set master supported only for POR/PART shards");

		//
		// Проверяем, что мастер задан корректно
		//
		if (*peer && !peer_addr (peer, PORT_PRIMARY))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

		//
		// Ищем индекс пира в конфигурации
		//
		int i = peer_idx (&sop, peer);

		//
		// Если пир уже является мастером
		//
		if (i == 0)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is master allready");

		//
		// Смена мастера на частичном шарде означает переключение на
		// новый мастер для скачивания данных
		//
		if (sop.type == SHARD_TYPE_PART)
		{
			//
			// Сменить мастер для частичной реплики можно только на реплике
			//
			if ([shard master])
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "master of partial shard may be set only on replica");

			//
			// Мастер должен переключиться на новый инстанс (то есть нельзя
			// сделать саму реплику мастером, она так и должна остаться
			// репликой)
			//
			if (i != -1)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "replica can't be set as master in PART replica");

			//
			// Задаём новый мастер
			//
			strncpy (sop.peer[0], peer, sizeof (sop.peer[0]));

			//
			// Записываем в журнал и устанавливаем новую конфигурацию
			//
			[recovery shard_op_alter_peer:shard sop:&sop];
		}
		//
		// Для типа POR
		//
		else
		{
			//
			// Если пир не найден (поменять мастер можно только на инстанс,
			// на котором содержится полная реплика данных, то есть только
			// на один из тех пиров, которые уже находятся в конфигурации
			// шарда)
			//
			if (i == -1)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "shard has no such peer");

			//
			// Устанавливаем пир в качестве нового мастера
			//
			{
				char tmp[sizeof (sop.peer[0])];
				strncpy (tmp, sop.peer[0], sizeof (tmp));
				strncpy (sop.peer[0], sop.peer[i], sizeof (sop.peer[0]));
				strncpy (sop.peer[i], tmp, sizeof (tmp));
			}

			//
			// Для мастера записываем в журнал и устанавливаем новую конфигурацию
			//
			// Это режим обычной смены мастера
			//
			if ([shard master])
				[recovery shard_op_alter_peer:shard sop:&sop];
			//
			// Для реплики только устанавливаем новую конфигурацию без записи в журнал.
			// Ожидаем, что новая конфигурация будет повторно прочитана с нового мастер
			// и тогда она и будет записана в журнал
			//
			// Это режим принудительной смены мастера, состоящий из последовательности
			// команд FORCE_MASTER для реплики, которая становится мастером и SET_MASTER
			// для реплик, которые остаются репликами, но перенастраиваются на новый
			// мастер без сброса данных из памяти (при большом объёме данных это будет
			// быстрее, чем последовательность команд FORCE_MASTER/RESET)
			//
			// Однако этот вариант сработает некорректно, если данная реплика имеет больше
			// данных, чем новый мастер. В этом случае часть команд с мастера будет
			// проигнорирована при загрузке и всё это приведёт к ошибке расчёта накопленной
			// CRC-32 сумме и придётся использовать команду RESET, чтобы принудительно
			// привести данные реплики в соответствие с данными нового мастера, так как
			// локальные журналы будут непоправимо испорчены
			//
			// FIXME: надо запретить здесь делать данную реплику мастером, только перенастроить
			//        её на новый мастер. Иначе получается фигня - реплика становится мастером,
			//        но без записи в журнал
			//
			else
				[shard alter:&sop];
		}

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Обработка команды сброса и перезагрузки шарда
	//
	if (cmd == SHARD_CMD_RESET)
	{
		say_debug3 ("reset shard %d", shard->id);

		//
		// Принудительно перезагрузить шард можно только на реплике
		//
		if ([shard master])
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't reset shard on master");

		//
		// Частичную реплику сбросить нельзя, так как её сброс приведёт к тому,
		// что она будет просто потеряна, так как она не входит в список пиров
		// шарда и, следовательно, по приходу UDP-сообщения от мастера не
		// перезагружается
		//
		if (sop.type == SHARD_TYPE_PART)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't reset partial shard replica");

		//
		// Удаляем шард из памяти (здесь будет сброшен и маршрут). Ожидаем,
		// что после прихода UDP сообщения от мастера шард будет перезагружен
		// с него так же, как это делается при создании нового шарда
		//
		// При этом шард будет загружен вместе со всеми данными и сразу же
		// будет сохранён полный снапшот
		//
		[shard release];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Обработка команды принудительной установки мастера шарда
	//
	// В качестве мастера устанавливается текущий инстанс
	//
	if (cmd == SHARD_CMD_FORCE_MASTER)
	{
		say_debug3 ("force master of shard %d", shard->id);

		//
		// Команда принудительной смены мастера доступна только для шардов
		// типа POR
		//
		if (sop.type != SHARD_TYPE_POR)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "force set master supported only for POR shards");

		//
		// Если мастер доступен, то принудительно переназначить мастер на
		// реплику нельзя, надо использовать команду SET_MASTER
		//
		if (route->proxy && (route->proxy != (void*)0x1))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't force shard master due master avaliability, use set_master cmd on master");

		//
		// Ищем свой индекс в конфигурации
		//
		int i = peer_idx (&sop, cfg.hostname);

		//
		// Если не нашли
		//
		if (i == -1)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "instance is not in shard cfg");

		//
		// Если нашли, но он и так является мастером
		//
		if (i == 0)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "this instance is master allready");

		//
		// Свапим найденный пир и мастер (0-й пир)
		//
		{
			char tmp[sizeof (sop.peer[0])];
			strncpy (tmp, sop.peer[0], sizeof (tmp));
			strncpy (sop.peer[0], sop.peer[i], sizeof (sop.peer[0]));
			strncpy (sop.peer[i], tmp, sizeof (sop.peer[i]));
		}

		//
		// Здесь нельзя использовать [recovery shard_op_alter_peer:shard sop:&sop],
		// так как там сначала делается попытка записать операцию в журнал, а уже
		// затем - смена конфигурации шарда. При записи в журнал операция останавливается,
		// так как писать в журнал может только мастер. Так что здесь приходится сначала
		// устанавливать новую конфигурацию, чтобы данный инстанс стал мастером, а уже
		// затем писать данные в журнал
		//
		{
			//
			// Запоминаем текущую конфигурацию шарда
			//
			struct shard_op psop = *[shard snapshot_header];

			//
			// Меняем конфигурацию шарда на новую
			//
			[shard alter:&sop];

			//
			// Пишем новую конфигурацию шарда в журнал
			//
			if ([shard submit:&sop len:sizeof (sop) tag:shard_alter|TAG_SYS] != 1)
			{
				//
				// Если запись не удалась, то восстанавливаем предыдущую конфигурацию
				//
				[shard alter:&psop];

				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
			}
		}

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Обработка команды удаления шарда
	//
	if (cmd == SHARD_CMD_DELETE_SHARD)
	{
		say_debug3 ("delete shard %d", shard->id);

		//
		// FIXME: проблемы с командой DELETE при удалении шардов типа POR и PAXOS
		//
		// В процессе реализации команды выяснилось, что новый шард всегда создаётся
		// с SCN, равным 1 (в том числе и на репликах при приходе UDP-сообщения). Это
		// приводит к тому, что реплика после создания шарда при переходе в режим
		// прослушивания начинает вычитывать журналы начиная с SCN, равным 2. При
		// последовательности команд - create(SCN = 1), delete (alter с пустым списком
		// пиров, SCN = 2), create (SCN = 1) после второй команды create из журнала
		// вычитывается команда delete от предыдущей версии шарда и новый шард удаляется.
		// После этого с мастера опять приходит UDP-сообщение и всё повторяется по новой.
		// Это происходит потому, что шард идентифицируется его индексом в массиве шардов,
		// и, следовательно, новый шард получается продолжением шарда с тем же индексом.
		// В качестве решения можно было бы перейти к дополнительной идентификации шардов
		// с помощью UUID, генерируемого каждый раз заново для каждой команды создания
		// шарда (дополнительной, чтобы не переделывать клиентскую часть, там оставить
		// идентификацию только по id, а UUID использовать внутри octopus для разделения
		// данных разных шардов с одним и тем же id при загрузке из журналов), однако это
		// требует изменения формата записей в журнале. В общем пока в качестве наилучшего
		// варианта приняли невозможность удаления шарда типа POR/PAXOS после первого
		// создания
		//
		if (sop.type != SHARD_TYPE_PART)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "DELETE command for POR and PAXOS shards is not supported"
												   " (you can clean shard space and reuse it instead)");

		//
		// Команда может быть выполнена только на реплике
		//
		// В сочетании с предыдущей проверкой гарантируется, что реплика только
		// одна и она совпадает с данным хостом
		//
		if (![shard is_replica])
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "is not a replica");

		//
		// Для PART-шардов ситуация иная. Каждый PART-шард создаётся независимо
		// от всех остальных и, поскольку всегда является репликой, при создании
		// читает данные с мастера типа POR или PAXOS. Поскольку шарды типа POR
		// и PAXOS на текущий момент не удаляются, то никаких коллизий при загрузке
		// данных начиная с SCN=1 не возникает. Поэтому PART-шарды можно безопасно
		// удалять с инстанса. Это по сути близко к команде RESET для реплик,
		// только без автоматического пересоздания шарда
		//
		// Убираем все пиры из конфигурации
		//
		memset (sop.peer, 0, sizeof (sop.peer));
		//
		// Фиксируем новую конфигурацию (здесь будет сделана запись в журнал,
		// вызвана adjust_route и, поскольку данный инстанс больше не входит
		// в список пиров - update_route (shard->id, nil, NULL))
		//
		[recovery shard_op_alter_peer:shard sop:&sop];
		//
		// Удаляем шард из памяти (в shard_op_alter_peer это не делается)
		//
		[shard release];

		//
		// Запрашиваем сброс снапшота, чтобы данный шард не поднимался снова
		// при перезапуске инстанса, это может сэкономить много времени
		//
		// Поскольку ранее была сделана запись в журнал, то здесь снапшот
		// гарантировано сохранится сразу же
		//
		[recovery request_snapshot];

		iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Раньше здесь был код, который перенаправлял команды управления шардом на
	// мастер. Однако с учётом того, что сейчас при, например, смене мастера
	// соединение с ним может быть закрыто раньше, чем будет перенаправлен клиенту
	// ответ от него (и, следовательно, клиент получит в качестве ответа ошибку:
	// "proxy connection failed"), я от этого отказался. Теперь все команды
	// управления шардом могут быть выполнены только на мастере, кроме команд
	// которые выполняются специальным образом выше по коду
	//

	//
	// Все остальные команды могут быть выполнены только на мастере
	//
	if (![shard master])
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "not master");

	//
	// Изменить тип шарда
	//
	if (cmd == SHARD_CMD_CHANGE_SHARD_TYPE)
	{
		//
		// Новый тип шарда
		//
		char type = read_u8 (&data);
		(void)type;

		//
		// Смена типов POR <-> RAFT, POR <-> PAXOS, POR <-> RAFT и RAFT <-> PAXOS
		// в принципе не возможна, так используется принципиально разный набор
		// типов записей в журналах
		//
		// PART<->PAXOS, PART<->POR и PART<->RAFT не поддерживаются
		//
		// Как корректно реализовать преобразование POR->PART я так и не придумал,
		// каждый раз получается лажа:
		//     * данная команда всегда выполняется на мастере и, если не менять порядок
		//       пиров в конфигурации, после преобразования POR->PART данный инстанс, став
		//       частичной репликой, останется для неё же мастером (что не имеет никакого
		//       смысла) и перевести его в реплику с использованием существующих команд
		//       будет невозможно, либо для этого надо придумывать дополнительные команды.
		//       При этом вторая реплика, получив данную команду при репликации нормально
		//       отработает (так оно было реализовано в предыдущей версии упроавления
		//       шардами);
		//
		//     * если поменять здесь порядок пиров так, чтобы данный мастер стал репликой,
		//       то уже наоборот - на этом инстансе всё будет нормально, но приход такой
		//       команды на предыдущую реплику уже её превратит в тыкву;
		//
		//     * к тому же мне не понятен сам смысл такого преобразования с сохранением
		//       данных, поскольку частичная реплика принципиально должна содержать
		//       отфильтрованные/преобразованные данные с мастера (с помощью настаиваемой
		//       функции partial). На мой взгляд если надо перенести шард на другие
		//       инстансы, а на этом сделать частичную реплику проще перенести мастер
		//       на другой инстанс, затем удалить этот инстанс из конфигурации шарда и
		//       потом сделать на нём частичную реплику с стандартной загрузкой корректно
		//       отфильтрованных и преобразованных данных с мастера. Это гарантирует
		//       полностью консистентный набор данных на всех инстансах кластера.
		//
		// В итоге я заблокировал вообще все преобразования типов
		//
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "type change is not supported");

		//
		// Перенастраиваем маршруты и пишем новую конфигурацию в журнал
		//
		//[recovery shard_op_alter_type:shard type:type];
		//
		//iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
		return;
	}

	//
	// Обрабатываем оставшиеся команды управления шардом
	//
	switch (cmd)
	{
		case SHARD_CMD_ADD_PEER:
		{
			char* peer = read_bytes (&data, 16);

			//
			// Добавить пир в частичную реплику нельзя
			//
			if (sop.type == SHARD_TYPE_PART)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "you can't add peer into partial replica");

			//
			// Проверяем корректность задания пира
			//
			if (!peer_addr (peer, PORT_PRIMARY))
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown peer");

			//
			// Ищем заданный пир в конфигурации шарда
			//
			int i = peer_idx (&sop, peer);

			//
			// Если такой пир уже есть в конфигурации
			//
			if (i >= 0)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is in shard cfg allready");

			//
			// Ищем первый свободный слот в конфигурации
			//
			int j = peer_idx (&sop, "\0");

			//
			// Если свободных слотов нет
			//
			// FIXME: PAXOS шарды могут иметь только 3 инстанса, как учесть при этом
			//        сохранив возможность перенастраивать шард
			//
			if (j == -1)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many peers for shard");

			//
			// Заносим заданный пир в конфигурацию и запускаем её применение
			//
			strncpy (sop.peer[j], peer, sizeof (sop.peer[j]));
			[recovery shard_op_alter_peer:shard sop:&sop];
			break;
		}

		case SHARD_CMD_REMOVE_PEER:
		{
			char* peer = read_bytes (&data, 16);

			//
			// Удалить пир из частичной реплики нельзя
			//
			if (sop.type == SHARD_TYPE_PART)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "you can't remove peer from partial replica");

			//
			// Ищем заданный пир в конфигурации шарда
			//
			int i = peer_idx (&sop, peer);

			//
			// Если такого пира нет в конфигурации
			//
			if (i < 0)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "peer is not in shard cfg");

			//
			// Если удаляемый пир является мастером, то такую команду блокируем
			//
			if (i == 0)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't remove master of shard");

			//
			// Удаляем пир из списка конфигурации
			//
			// FIXME: PAXOS шарды могут иметь только 3 инстанса, как учесть при этом
			//        сохранив возможность перенастраивать шард
			//
			for (; i < nelem (sop.peer) - 1; ++i)
				memcpy (sop.peer[i], sop.peer[i + 1], sizeof (sop.peer[i]));
			memset (sop.peer[nelem (sop.peer) - 1], 0, sizeof (sop.peer[nelem (sop.peer) - 1]));

			//
			// Перенастраиваем маршруты и записываем конфигурацию в журнал
			//
			[recovery shard_op_alter_peer:shard sop:&sop];
			break;
		}

		default:
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown cmd");
	}

	iproto_reply_small (_wbuf, _req, ERR_CODE_OK);
}

/**
 * @brief Отдать в ответ текущую конфигурацию шардов
 */
static void
iproto_shard_rt_cb (struct netmsg_head* _wbuf, struct iproto* _req)
{
	static struct sockaddr_in none = { .sin_family = AF_UNSPEC };

	struct iproto_retcode* reply = iproto_reply (_wbuf, _req, 0);

	char version = 0x01;
	net_add_iov_dup (_wbuf, &version, sizeof (version));
	for (int i = 0; i < nelem (shard_rt); ++i)
	{
		struct shard_route* e = &shard_rt[i];
		if ((e->shard == nil) && (e->proxy == NULL))
			net_add_iov_dup (_wbuf, &none, sizeof (none));
		else if (e->proxy)
			net_add_iov_dup (_wbuf, &e->proxy->ts.daddr, sizeof (e->proxy->ts.daddr));
		else
			net_add_iov_dup (_wbuf, peer_addr (e->shard->peer[0], PORT_PRIMARY), sizeof (struct sockaddr_in));
	};

	iproto_reply_fixup (_wbuf, reply);
}

/**
 * @brief Загрузить данные шарда на данный инстанс octopus'а
 */
static void
iproto_shard_load_aux (va_list _ap)
{
	say_debug3 ("%s", __func__);

	//
	// Идентификатор загружаемого шарда
	//
	int shard_id = va_arg (_ap, int);
	//
	// Указатель на конфигурацию шарда, пришедшую по сети
	//
	struct shard_op* received_sop = va_arg (_ap, struct shard_op*);

	//
	// Проверяем не мы ли являемся мастером с точки зрения инстанса,
	// который прислал сообщение, и если да, то ничего не делаем,
	// данные шарда должны подтянуться с диска
	//
	// Это сделано на случай, если UDP-сообщение от другого инстанса
	// (реплики) придёт раньше, чем поднимутся локальные данные (например
	// при перезапуске мастера. Один раз у меня такое произошло, правда
	// потом повторить так и не смог). Правда сейчас только мастер
	// рассылает UDP-сообщения, реплики шарда просто молчат, однако
	// эту проверку я на всякий случай удалять не стал
	//
	if (master_of_sop (received_sop, cfg.hostname))
		return;

	//
	// Из всей конфигурации шарда нам нужны только версия, тип, имя
	// модуля и список пиров. Все остальные поля отражают состояние
	// шарда на мастере и могут не соответствовать текущему состоянию
	// шарда на данном инстансе (здесь в нём попросту ещё нет данных)
	//
	struct shard_op sop;
	memset (&sop, 0, sizeof (sop));
	sop.ver  = received_sop->ver;
	sop.type = received_sop->type;
	memcpy (sop.mod_name, received_sop->mod_name, sizeof (sop.mod_name));
	memcpy (sop.peer, received_sop->peer, sizeof (sop.peer));

	//
	// Реплицируемый шард
	//
	struct shard_route* route = &shard_rt[shard_id];
	assert (route->shard == nil);

	@try
	{
		//
		// Блокируем операции с шардом на данном инстансе на время
		// начальной загрузки данных
		//
		wlock (&route->lock);

		//
		// Создаём шард. Присвоение route->shard и route->master будет
		// выполнено в процесcе его создания при вызове update_route
		//
		Shard<Shard>* shard = [recovery shard_create:shard_id scn:-1 sop:&sop];
		assert (shard_rt[shard->id].shard == shard);

		//
		// Загружаем данные для шарда с мастера
		//
		// По завершении отдачи самого свежего снапшота feeder мастера передаст
		// все журналы, в которых есть более поздние записи чем данные снапшота,
		// и, в самом конце, передаст wal_final, который будет обработан в
		// XLogRemoteReader::recover_row_stream и запустит Shard::wal_final_row,
		// в которой будет выполнена финальная настройка шарда (или шард будет
		// удалён, если в итоге его конфигурация не соответствует данному инстансу),
		// поэтому никаких специальных донастроек после загрузки делать не надо
		//
		if ([shard load_from_remote] < 0)
		{
			//
			// При ошибке загрузки данных
			//
			say_error ("can't load shard %d from master [%s]", shard_id, sop.peer[0]);

			//
			// Удаляем шард, попытка его создания будет повторена при
			// получении новой UDP-команды с мастера
			//
			[shard release];
		}
		else
		{
			//
			// При успешной загрузке данных
			//
			say_info ("done load shard %d from master [%s] with SCN:%"PRIi64, shard_id, sop.peer[0], [shard scn]);

			//
			// Если шард успешно загружен, то запрашиваем сохранение локального
			// снапшота
			//
			// Если здесь была запрошена запись нового снапшота сразу после ранее
			// сохранённого снапшота, то запись будет отложена до тех пор, пока в
			// журнале не появится первая команда с новым LSN. После этого снапшот
			// будет сохранён. Это связано с тем, что снапшоты нумеруются по текущему
			// LSN и попытка сохранить два снапшота подряд приведёт к конфликту по
			// именам файлов (оно будет одним и тем же)
			//
			[recovery request_snapshot];
		}
	}
	//
	// При любом результате репликации разблокируем шард
	//
	@finally
	{
		wunlock (&route->lock);
	}
}

/**
 * @brief Обработчик входящих UDP-сообщений о конфигурации шардов
 *
 * UDP-сообщения используются только для настройки маршрутизации команд для
 * тех шардов, которые не размещаются на данном инстансе и для начальной
 * загрузки данных на инстанс при создании шарда (или при добавлении реплики),
 * так как пока инстанс не подключён к шарду никакие журналы для шарда не
 * реплицируются.
 *
 * Команды изменения конфигурации шардов приезжают на инстанс в процессе
 * репликации журналов и UDP-сообщения используются только для контроля.
 */
static void
iproto_shard_udpcb (const char* _buf, ssize_t _len, void* _p __attribute__ ((unused)))
{
	//
	// UDP-сообщение представляет собой сообщение в формате IProto
	//
	struct iproto* req = (void*)_buf;

	//
	// Проверяем корректность размера сообщения
	//
	if ((_len < sizeof (struct iproto)) || ((sizeof (*req) + req->data_len) != _len))
		return;
	if (req->data_len != (/*hostname*/16 + /*scn*/sizeof (i64) + /*sop*/sizeof (struct shard_op)))
		return;

	//
	// Идентификатор шарда, для которого пришло сообщение
	//
	int shard_id = req->shard_id;

	//
	// Шард, к которому относится сообщение
	//
	struct shard_route* route = &shard_rt[shard_id];

	//
	// Имя инстанса octopus, который прислал сообщение
	//
	const char* peer_name = (const char*)req->data;

	//
	// Проверяем корректность присланной конфигурации шарда
	//
	struct shard_op* sop = validate_sop (NULL, NULL, req->data + 16 + sizeof (i64), req->data_len - 16 - sizeof (i64));
	if (sop == NULL)
		return;

	//
	// Если данный шард находится в состоянии загрузки данных с удалённой машины,
	// то присланную конфигурацию не анализируем. Проанализируем её после загрузки
	// данных, когда она будет прислана ещё раз
	//
	if (route->lock.locked)
	{
		say_debug ("ignore route update, shard %i loading", shard_id);
		return;
	}

	//
	// Если на данном инстансе данный шард не сконфигурирован
	//
	if (!route->shard)
	{
		//
		// Проверяем, что сообщение пришло от мастера по присланной
		// конфигурации и устанавливаем время получения сообщения
		// от мастера
		//
		if (master_of_sop (sop, peer_name))
			route->proxy_alive = ev_now ();

		//
		// Если шард не размещается на данном octopus, то просто обновляем
		// соединение с мастером для перенаправления команд
		//
		if (!our_shard (sop))
			update_route (shard_id, route->shard, sop->peer[0]);
		//
		// Иначе, если шарда нет, но он должен находиться на данном инстансе,
		// то запускаем процедуру репликации шарда на данный octopus
		//
		else
			fiber_create ("load shard", iproto_shard_load_aux, shard_id, sop);

		return;
	}

	//
	// Если шард находится на данном инстансе, то обрабатываем получение
	// сообщения от мастера шарда (проверку выполняем по внутренней, а не
	// присланной конфигурации)
	//
	// Здесь проверка пройдёт одинаково как для POR/PAXOS шардов, так
	// и для PART шарда (хотя конфигурации у них различные). Но это то,
	// что нам и надо, так как PART шард должен быть настроен на мастера
	// так же, как и обычная реплика
	//
	if ([route->shard master_of_shard:peer_name])
	{
		//
		// Устанавливаем время получения сообщения от мастера
		//
		route->proxy_alive = ev_now ();

		//
		// Если источник сообщения тоже считает, что является мастером
		// (конфигурации согласованы), то обновляем маршрут до мастера
		//
		// Это корректно работает и для частичных реплик, хотя в остальном
		// конфигурации различаются
		//
		// FIXME: возможно следует проверять, что присланный scn больше или
		//        равен локальному scn шарда, чтобы не настраиваться на
		//        мастер с устаревшими данными (для POR/PAXOS шардов)
		//
		if (master_of_sop (sop, peer_name))
			update_route (shard_id, route->shard, peer_name);
		//
		// Если конфигурации не согласованы, то сбрасываем мастер (переводим
		// реплику в состояние "только-чтение")
		//
		else
			update_route (shard_id, route->shard, NULL);
	}

	//
	// Если шард сконфигурирован, но при этом мы не входим в список инстансов,
	// на которых он должен размещаться
	//
	if (!our_shard (sop))
	{
		//
		// Для частичных реплик данное сообщение выводить не надо, так как они
		// по определению не входят в присланную мастером шарда конфигурацию и
		// имеют собственную независимо управляемую конфигурацию
		//
		struct shard_op local_sop = *[route->shard snapshot_header];
		if (local_sop.type != SHARD_TYPE_PART)
			say_warn ("route update from %s: shard %i master %s, ignoring delete request", peer_name, shard_id, sop->peer[0]);

		return;
	}

	//
	// Если шард сконфигурирован, но конфигурации различаются по мастерам,
	// то выводим предупреждение об этом. Когда придёт соответствующее
	// изменение конфигурации через журнал это предупреждение пропадёт
	//
	// FIXME: может здесь надо проверять всю конфигурацию?
	//
	if (![route->shard master_of_shard:sop->peer[0]])
	{
		say_warn ("route update from %s: shard %i master %s, ignoring alter request", peer_name, shard_id, sop->peer[0]);
		return;
	}
}

void
set_recovery_service (struct iproto_service *service)
{
	assert (recovery_service == NULL);
	recovery_service = service;
}

static void
recovery_iproto (void)
{
	if (recovery_service == NULL)
		return;

	if (cfg.peer && *cfg.peer && cfg.hostname)
	{
		//
		// Запускаем сервис обработки входящих UDP сообщений от других инстансов octopus
		//
		fiber_create ("route_recv", udp_server, recovery_service->addr, iproto_shard_udpcb, NULL, NULL);
		//
		// Запускаем процедуру периодической рассылки UDP сообщений другим инстансам octopus
		//
		fiber_create ("route_notify", route_notify);
		//
		// Запускаем процедуру периодической проверки доступности мастеров
		//
		fiber_create ("route_check", route_check);

		//
		// Регистрируем процедуру команд управления кластером
		//
		service_register_iproto (recovery_service, MSG_SHARD, iproto_shard_cb, IPROTO_LOCAL|IPROTO_WLOCK);
		//
		// Регистрируем процедуру ответа на запрос о текущей конфигурации кластера
		//
		service_register_iproto (recovery_service, MSG_SHARD_RT, iproto_shard_rt_cb, IPROTO_LOCAL);
		//
		// Запускаем дополнительные сервисы для работы RAFT-шардов
		//
		raft_services (recovery_service);
	}
}

static void
iproto_ignore (struct netmsg_head*  _h __attribute__((unused)), struct iproto* _r __attribute__((unused)))
{}

static void
recovery_iproto_ignore ()
{
	if (recovery_service == NULL)
		return;

	if (cfg.peer && *cfg.peer && cfg.hostname && cfg_peer_by_name(cfg.hostname))
	{
		service_register_iproto (recovery_service, MSG_SHARD, iproto_ignore, IPROTO_LOCAL|IPROTO_NONBLOCK);
		service_register_iproto (recovery_service, MSG_SHARD_RT, iproto_ignore, IPROTO_LOCAL|IPROTO_NONBLOCK);

		raft_services_ignore (recovery_service);
	}
	else
	{
		say_info ("usharding disabled (cfg.peer of cfg.hostname is bad or missing)");
	}
}

register_source();
