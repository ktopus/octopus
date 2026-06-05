/**
 * @file
 * @brief Модуль реализации индивидуальной трансляции шардов
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <ctype.h>
#include <stdlib.h>

#include <say.h>
#include <net.h>
#include <net_service_iproto_sharded.h>

#include <log_io_recovery.h>
#include <onlineconf.h>

#include "stranslate_version.h"

/**
 * @brief Наименование модуля
 */
static const char g_STRANSLATE_NAME[] = "stranslate";

/**
 * @brief Приём соединений от клиентов с индивидуальной трансляцией шардов
 */
struct stranslate_t
{
	/**
	 * @brief Нить приёма входящих соединений
	 */
	Fiber* acceptor;

	/**
	 * @brief Имя данной нити
	 *
	 * Нужна отдельная переменная для имени нити, так как сама нить
	 * хранит только указатель на имя.
	 */
	char* name;

	/**
	 * @brief Код очереди для подключения клиентов
	 */
	enum PortType ptype;

	/**
	 * @brief Таблица трансляции шардов для заданного адреса
	 */
	struct iproto_shard_translate_t* translate;
};

/**
 * @brief Список трансляторов
 */
static struct stranslate_t* g_stranslators = NULL;

/**
 * @brief Количество трансляторов в списке
 */
static u16 g_stranslator_count = 0;

/**
 * @brief Очистить текущий список трансляторов
 */
static void
stranslate_free ()
{
	for (u16 n = 0; g_stranslators && (n < g_stranslator_count); ++n)
	{
		//
		// Сообщаем в лог об остановке транслятора
		//
		say_info ("%s: stop %s", __func__, g_stranslators[n].name ?: "unnamed");

		//
		// Останавливаем приём входящих соединений
		//
		if (g_stranslators[n].acceptor)
			fiber_cancel (g_stranslators[n].acceptor);
		//
		// Удаляем сгенерированное имя
		//
		free (g_stranslators[n].name);
		//
		// Освобождаем таблицу трансляции
		//
		iproto_shards_translate_release (g_stranslators[n].translate);
	}

	//
	// Очищаем массив
	//
	free (g_stranslators);
	g_stranslators      = NULL;
	g_stranslator_count = 0;
}

/**
 * @brief Приём входящего соединения и перенаправление его на общий сервис
 *        обслуживания шардированных iproto-запросов с заданием индивидуальной
 *        таблицы трансляции шардов
 */
static void
stranslate_accept (int _fd, void* _data)
{
	assert (_data);

	struct stranslate_t* sdata = _data;

	net_service_iproto_sharded* s = nil;
	switch (sdata->ptype)
	{
		case PORT_TERTIARY:
			if ((s = rcvr_tertiary ()))
				break;

		case PORT_SECONDARY:
			if ((s = rcvr_secondary ()))
				break;

		default:
			s = rcvr_primary ();
			break;
	}

	if (s)
	{
		[s accept_with_fd:_fd ctx:sdata->translate];
	}
	else
	{
		say_error ("%s: can't serve client, close connection", __func__);
		close (_fd);
	}
}

/**
 * @brief Функция перезагрузки конфигурации с предварительной проверкой
 */
static void
stranslate_config_reload (const char* _name)
{
	assert (_name);

	struct ckv_str r;

	//
	// Если изменилась нужная конфигурация (нас будут вызывать при изменении
	// любой динамической конфигурации и мы сами отбираем нужную)
	//
	if (strcasecmp (_name, g_STRANSLATE_NAME) == 0)
	{
		//
		// Запуск трансляторов возможен только для основного процесса, чтобы
		// startup и standby/* режимы не засирали логи и не перехватывали
		// сокеты)
		//
		if (rcvr_mode () != RCVR_MODE_PRIMARY)
		{
			stranslate_free ();
			return;
		}

		say_info ("%s(%s): ...", __func__, _name);

		//
		// Проверяем разрешение на запуск
		//
		bool enabled = onlineconf_is_loaded (_name) && onlineconf_getb (_name, "enabled", false);
		if (!enabled)
		{
			say_info ("%s: %s is blocked, wait until unblock ...", __func__, _name);
			stranslate_free ();
			say_info ("%s(%s): done", __func__, _name);
			return;
		}

		//
		// Строка наименований трансляторов
		//
		if (!onlineconf_get (_name, "services", &r))
		{
			say_error ("%s: no %s.services is defined, break reloading",
					   __func__, _name);
			return;
		}

		//
		// Разбираем строку наименований трансляторов на список
		//
		struct vbuf names;
		vbuf_rwpool (&names, fiber->pool);
		int names_n = vbuf_parsenames (&names, r.str, r.len, 16);
		if (names_n < 0)
		{
			say_error ("%s: can't parse %s.services, break reloading",
					   __func__, _name);
			return;
		}
		if (names_n == 0)
		{
			say_error ("%s: no names in %s.services found, break reloading. "
					   "To disable stranslate set %s.enabled to false or remove "
					   "stranslate configuration from onlineconf_additional",
					   __func__, _name, _name);
			return;
		}

		//
		// Проверяем уникальность наименований. Проверка более жёсткая чем
		// можно было бы сделать, но я решил, что лучше игнорировать разницу
		// в регистре имён при проверке на дубликаты чтобы было меньше проблем
		// при конфигурировании
		//
		{
			const u8* inext = names.ptr;
			for (int i = 0; i < (names_n - 1); ++i)
			{
				const u8* jnext = inext + 1 + *inext;
				for (int j = i + 1; j < names_n; ++j)
				{
					if ((*inext == *jnext) && (strncasecmp ((char*)(inext + 1), (char*)(jnext + 1), *inext) == 0))
					{
						say_error ("%s: duplicates found in %s.services '%.*s', break reloading",
								   __func__, _name, *jnext, (char*)(jnext + 1));
						return;
					}

					jnext = jnext + 1 + *jnext;
				}

				inext = inext + 1 +*inext;
			}
		}

		//
		// Буфер для генерации имён параметров конфигурации
		//
		struct vbuf keyname;
		vbuf_rwpool (&keyname, fiber->pool);
		//
		// Буфер для адреса
		//
		struct vbuf addr;
		vbuf_rwpool (&addr, fiber->pool);
		//
		// Буфер для формирования списка исходных шардов
		//
		struct vbuf from;
		vbuf_rwpool (&from, fiber->pool);
		//
		// Буфер для формирования списка целевых шардов
		//
		struct vbuf to;
		vbuf_rwpool (&to, fiber->pool);
		//
		// Первым проходом проверяем конфигурацию трансляторов. Если
		// конфигурация имеет ошибки, то ничего не рестартуем
		//
		{
			//
			// Массив для проверки уникальности адресов: два транслятора
			// не могут использовать один и тот же адрес (порт)
			//
			struct sockaddr* addrs = palloc (fiber->pool, names_n*sizeof (struct sockaddr));

			const u8* next = names.ptr;
			for (int n = 0; n < names_n; ++n)
			{
				//
				// Наименование транслятора и его длина
				//
				int namelen = *next;
				const char* name = (const char*)(next + 1);

				//
				// Получаем адрес транслятора
				//
				if (!onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.addr", namelen, name), &r))
				{
					say_error ("%s: no %s.%s is defined, break reloading", __func__, _name,
							   (char*)keyname.ptr);
					return;
				}
				//
				// Проверяем адрес
				//
				if (atosaddr (VBUF_PRINTF (&addr, "%.*s", r.len, r.str), &addrs[n]) < 0)
				{
					say_error ("%s: invalid address '%s' in %s.%s, break reloading", __func__,
							   (char*)addr.ptr, _name, (char*)keyname.ptr);
					return;
				}
				//
				// Проверяем уникальность адреса: два транслятора не могут
				// использовать один и тот же порт
				//
				for (int i = 0; i < n; ++i)
				{
					if (memcmp (&addrs[i], &addrs[n], sizeof (struct sockaddr)) == 0)
					{
						say_error ("%s: duplicate address '%s' in %s.%.*s, break reloading",
								   __func__, (char*)addr.ptr, _name, namelen, name);
						return;
					}
				}

				//
				// Проверяем код очереди для клиентов
				//
				{
					int ptype = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.ptype", namelen, name), 0);
					if ((ptype != PORT_PRIMARY) && (ptype != PORT_SECONDARY) && (ptype != PORT_TERTIARY))
					{
						say_error ("%s: invalid %s.%s value %i, break reloading. "
								   " You can't translate requests with no valid port type",
								   __func__, _name, (char*)keyname.ptr, ptype);
						return;
					}

					//
					// Предупреждаем о проблемной, но рабочей конфигурации
					//
					switch (ptype)
					{
						case PORT_TERTIARY:
							if (rcvr_tertiary ())
								break;

							say_warn ("%s: tertiary port is not usable, use fallback (secondary or primary)",
									  __func__);
						case PORT_SECONDARY:
							if (rcvr_secondary ())
								break;

							say_warn ("%s: secondary port is not usable, use fallback (primary)", __func__);
						default:
							if (rcvr_primary ())
								break;

							say_warn ("%s: primary port is not usable, no translations available", __func__);
 					}
				}

				//
				// Список исходных шардов для трансляции
				//
				if (!onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.from", namelen, name), &r))
				{
					say_error ("%s: no %s.%s is defined , break reloading",
							   __func__, _name, (char*)keyname.ptr);
					return;
				}
				//
				// Разбираем список исходных шардов
				//
				int from_n = 0;
				vbuf_reset (&from);
				from_n = vbuf_parseshards (&from, r.str, r.len, MAX_SHARDS);
				if (from_n < 0)
				{
					say_error ("%s: can't parse %s.%s, break reloading",
							   __func__, _name, (char*)keyname.ptr);
					return;
				}

				//
				// Исходные шарды обязательно должны быть заданы
				//
				if (from_n == 0)
				{
					say_error ("%s: no shards in %s.%s found, break reloading",
							   __func__, _name, (char*)keyname.ptr);
					return;
				}

				//
				// Проверяем список исходных шардов и целевые шарды
				//
				for (int f = 0; f < from_n; ++f)
				{
					//
					// Проверяем дубликаты исходных шардов. Я не представляю зачем
					// нужно было бы их задавать, так что это скорее всего опечатки
					//
					for (int f1 = f + 1; f1 < from_n; ++f1)
					{
						if (((const u16*)from.ptr)[f] == ((const u16*)from.ptr)[f1])
						{
							say_error ("%s: duplicated %"PRIu16" %s.%s found, break reloading",
									   __func__, ((const u16*)from.ptr)[f], _name, (char*)keyname.ptr);
							return;
						}
					}

					//
					// Список целевых шардов
					//
					int to_n = 0;
					vbuf_reset (&to);
					if (onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.%"PRIu16,
															namelen, name, ((const u16*)from.ptr)[f]),
										&r))
					{
						//
						// Разбираем список целевых шардов
						//
						to_n = vbuf_parseshards (&to, r.str, r.len, MAX_SHARDS);
						if (to_n < 0)
						{
							say_error ("%s: can't parse %s.%s.%"PRIu16", break reloading",
									   __func__, _name, (char*)keyname.ptr, ((const u16*)from.ptr)[f]);
							return;
						}
					}

					//
					// Целевой шард должен быть задан и может быть только один
					//
					if (to_n != 1)
					{
						say_error ("%s: no shards or more than one shard in %s.%s.%"PRIu16
								   " found, break reloading", __func__, _name, (char*)keyname.ptr,
								   ((const u16*)from.ptr)[f]);
						return;
					}
				}

				//
				// Переходим к следующему транслятору
				//
				next = (const u8*)(name + namelen);
			}
		}

		//
		// Конфигурация проверена, можно очищать предыдущие и создавать новые
		// трансляторы
		//
		stranslate_free ();

		//
		// Распределяем и инициализируем память под новую таблицу трансляторов
		//
		g_stranslator_count = names_n;
		g_stranslators = xcalloc (g_stranslator_count, sizeof (struct stranslate_t));

		//
		// Буфер для генерации имён трансляторов
		//
		struct vbuf nameb;
		vbuf_rwpool (&nameb, fiber->pool);
		vbuf_ensure (&nameb, 1024);

		//
		// Снова проходим по конфигурации. Двойной проход по конфигурации
		// проще, чем откатывать всё назад при ошибке в ней
		//
		{
			const u8* next = names.ptr;
			for (int n = 0; n < names_n; ++n)
			{
				//
				// Наименование транслятора и его длина
				//
				int namelen = *next;
				const char* name = (const char*)(next + 1);

				//
				// Создаём таблицу трансляции
				//
				g_stranslators[n].translate = iproto_shards_translate_new ();

				//
				// Получаем адрес транслятора
				//
				onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.addr", namelen, name), &r);
				VBUF_PRINTF (&addr, "%.*s", r.len, r.str);

				//
				// Назначаем код очереди для клиентов
				//
				g_stranslators[n].ptype = onlineconf_geti (_name, VBUF_PRINTF (&keyname, "%.*s.ptype", namelen, name), 0);

				//
				// Список исходных шардов
				//
				int from_n = 0;
				vbuf_reset (&from);
				onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.from", namelen, name), &r);
				from_n = vbuf_parseshards (&from, r.str, r.len, MAX_SHARDS);

				//
				// Заполняем таблицу трансляции
				//
				for (int f = 0; f < from_n; ++f)
				{
					//
					// Список целевых шардов
					//
					vbuf_reset (&to);
					onlineconf_get (_name, VBUF_PRINTF (&keyname, "%.*s.%"PRIu16,
															namelen, name, ((const u16*)from.ptr)[f]),
									&r);
					vbuf_parseshards (&to, r.str, r.len, MAX_SHARDS);

					//
					// Запоминаем трансляцию для исходного шарда в таблице
					//
					g_stranslators[n].translate[((const u16*)from.ptr)[f]].to = *(const u16*)to.ptr;
					g_stranslators[n].translate[*(const u16*)to.ptr].from     = ((const u16*)from.ptr)[f];
				}

				//
				// Создаём индивидуальное имя для нити для удобства просмотра
				// логов и списка запущенных нитей
				//
				vbuf_reset (&nameb);
				vbuf_printf (&nameb, "stranslate/%.*s(%s)", namelen, name, (char*)addr.ptr);
				g_stranslators[n].name = xstrdup (nameb.ptr);
				say_info ("%s(%s): run %s", __func__, _name, g_stranslators[n].name);

				//
				// Запускаем нить приёма входящих соединений
				//
				g_stranslators[n].acceptor = fiber_create (g_stranslators[n].name, tcp_acceptor, (char*)addr.ptr,
															stranslate_accept, &g_stranslators[n]);
				//
				// Невозможно запустить нить приёма входящих соединений. Это
				// нефатальная ошибка, так что просто сообщаем о ней в лог,
				// но не завершаем работу программы
				//
				if (!g_stranslators[n].acceptor)
					say_error ("%s: can't start acceptor %s", __func__, g_stranslators[n].name);

				//
				// Переходим к следующему транслятору
				//
				next = (const u8*)(name + namelen);
			}
		}

		say_info ("%s(%s): done", __func__, _name);
	}
}

/**
 * @brief Запуск модуля
 */
static void
stranslate_init ()
{
	onlineconf_register (stranslate_config_reload);
}

/**
 * @brief Перезапуск модуля
 *
 * Перезапускаем все трансляторы из конфигурации.
 */
static void
stranslate_restart ()
{
	stranslate_config_reload (g_STRANSLATE_NAME);
}

//
// Гарантируем инициализацию модуля Recovery до данного модуля
//
// Здесь нужен именно модуль Recovery, так как именно в процессе его
// инициализации поднимается сервис на первичном порту, который мы и
// будем использовать непосредственно для маршрутизации iproto
// запросов
//
static const char* g_module_depend[] = {"onlineconf", "recovery", NULL};
static struct tnt_module g_stranslate_module =
{
	.name          = g_STRANSLATE_NAME,
	.version       = stranslate_version_string,
	.depend        = g_module_depend,
	.init          = stranslate_init,
	.restart       = stranslate_restart
};

register_module (g_stranslate_module)
register_source ()
