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

#include "stranslate_version.h"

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
	 */
	char* name;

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
	if (g_stranslators && (g_stranslator_count > 0))
	{
		for (u16 i = 0; i < g_stranslator_count; ++i)
		{
			//
			// Останавливаем приём входящих соединений
			//
			if (g_stranslators[i].acceptor)
				fiber_cancel (g_stranslators[i].acceptor);
			//
			// Удаляем сгенерированное имя
			//
			free (g_stranslators[i].name);
			//
			// Освобождаем таблицу трансляции
			//
			iproto_shards_translate_release (g_stranslators[i].translate);
		}

		//
		// Очищаем массив
		//
		free (g_stranslators);
		g_stranslators      = NULL;
		g_stranslator_count = 0;
	}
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

	if (rcvr_primary ())
		say_warn ("%s: primary service is not run", __func__);

	[rcvr_primary () accept_with_fd:_fd ctx:((struct stranslate_t*)_data)->translate];
}

/**
 * @brief Проверка корректности задания таблиц трансляции в конфигурации
 */
static int
stranslate_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	//
	// Для всех заданных таблиц трансляции
	//
	for (struct octopus_cfg_stranslate** s = _new->stranslate; s && *s; ++s)
	{
		if (!CNF_STRUCT_DEFINED (*s))
			continue;

		//
		// Проверяем адрес
		//
		{
			struct sockaddr_in addr = {0};
			if (atosin ((*s)->addr, &addr) < 0)
			{
				say_error ("%s: you must define valid IP address of stranslate '%s'", __func__,
						   (*s)->addr ?: "NULL");
				++errors;
				continue;
			}
		}

		//
		// Проверяем корректность таблицы трансляции шардов
		//
		for (struct octopus_cfg_stranslate_shards_translate** st = (*s)->shards_translate; st && *st; ++st)
		{
			if (!CNF_STRUCT_DEFINED (*st))
				continue;

			i32 sid_from = (*st)->from;
			i32 sid_to   = (*st)->to;

			if ((sid_from < 0) || (sid_from >= MAX_SHARDS))
			{
				say_error ("%s: addr '%s' shards_translate from:%i, it is out of range [0, %i]",
						   __func__, (*s)->addr ?: "NULL", sid_from, MAX_SHARDS - 1);
				++errors;
				continue;
			}

			if ((sid_to < 0) || (sid_to >= MAX_SHARDS))
			{
				say_error ("%s: addr '%s' shards_translate to:%i, it is out of range [0, %i]",
						   __func__, (*s)->addr ?: "NULL", sid_from, MAX_SHARDS - 1);
				++errors;
				continue;
			}

			//
			// Проверяем, что нет повторных вхождений идентификаторов шардов
			//
			for (struct octopus_cfg_stranslate_shards_translate** stt = st + 1; stt && *stt; ++stt)
			{
				if (!CNF_STRUCT_DEFINED (*stt))
					continue;

				if (sid_from == (*stt)->from)
				{
					say_error ("%s: addr '%s' shards_translate from shard:%i is duplicated",
							   __func__, (*s)->addr ?: "NULL", sid_from);
					++errors;
					break;
				}

				if (sid_to == (*stt)->to)
				{
					say_error ("%s: addr '%s' shards_translate to shard:%i is duplicated",
							   __func__, (*s)->addr ?: "NULL", sid_to);
					++errors;
					break;
				}
			}
		}
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Функция перезапуска акцепторов входящих соединений в привязке к
 *        таблицам трансляции
 */
static void
stranslate_config_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new)
{
	//
	// Останавливаем текущие нити приёма входящих соединений
	//
	stranslate_free ();

	//
	// Запуск подсистемы возможен только для основного процесса, чтобы startup
	// и standby/* режимы не засирали логи и не перехватывали сокет получения
	// сообщений у primary)
	//
	if (rcvr_mode () != RCVR_MODE_PRIMARY)
		return;

	//
	// Подсчитываем общее число конфигураций
	//
	g_stranslator_count = 0;
	for (struct octopus_cfg_stranslate** s = _new->stranslate; s && *s; ++s)
	{
		if (CNF_STRUCT_DEFINED (*s))
			++g_stranslator_count;
	}

	//
	// Если определена хоть одна конфигурация
	//
	if (g_stranslator_count > 0)
	{
		//
		// Буфер для генерации имён
		//
		struct tbuf name = TBUF (NULL, 0, fiber->pool);
		tbuf_ensure (&name, 1024);

		//
		// Распределяем память
		//
		g_stranslators = xmalloc (sizeof (struct stranslate_t)*g_stranslator_count);

		//
		// Для всех заданных таблиц трансляции
		//
		int i = 0;
		for (struct octopus_cfg_stranslate** s = _new->stranslate; s && *s; ++i, ++s)
		{
			if (!CNF_STRUCT_DEFINED (*s))
				continue;

			//
			// Создаём таблицу трансляции
			//
			g_stranslators[i].translate = iproto_shards_translate_new ();

			//
			// Заполняем таблицу трансляции
			//
			for (struct octopus_cfg_stranslate_shards_translate** st = (*s)->shards_translate; st && *st; ++st)
			{
				if (!CNF_STRUCT_DEFINED (*st))
					continue;

				g_stranslators[i].translate[(*st)->from].to   = (*st)->to;
				g_stranslators[i].translate[(*st)->to  ].from = (*st)->from;
			}

			//
			// Создаём индивидуальное имя для нити для удобства просмотра
			// логов и списка запущенных нитей
			//
			tbuf_reset (&name);
			tbuf_printf (&name, "stranslate/%s", (*s)->addr);
			g_stranslators[i].name = xstrdup (name.ptr);

			//
			// Запускаем нить приёма соединений
			//
			g_stranslators[i].acceptor = fiber_create (g_stranslators[i].name, tcp_acceptor, (*s)->addr,
														stranslate_accept, &g_stranslators[i]);
			if (!g_stranslators[i].acceptor)
				say_error ("%s: can't start acceptor %s", __func__, g_stranslators[i].name);
		}
	}
}

/**
 * @brief Инициализация модуля
 */
static void
stranslate_restart ()
{
	stranslate_config_reload (NULL, &cfg);
}

//
// Гарантируем инициализацию модуля Recovery до данного модуля
//
// Здесь нужен именно модуль Recovery, так как именно в процессе его
// инициализации поднимается сервис на первичном порту, который мы и
// будем использовать непосредственно для маршрутизации iproto
// запросов
//
static const char* g_module_depend[] = {"recovery", NULL};
static struct tnt_module g_stranslate_module =
{
	.name          = "stranslate",
	.version       = stranslate_version_string,
	.depend        = g_module_depend,
	.init          = stranslate_restart,
	.restart       = stranslate_restart,
	.check_config  = stranslate_config_check,
	.reload_config = stranslate_config_reload
};

register_module (g_stranslate_module)
register_source ()
