/**
 * @file
 * @brief Базовый файл управления шардами
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/file.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <pickle.h>
#import <tbuf.h>

#import <log_io.h>
#import <log_io_recovery.h>

/**
 * @brief Отсортированный массив имён из конфигурации для трансляции имён
 *        в идентификатор и обратно
 */
static const char** g_cfg_peers = NULL;

/**
 * @brief Количество элементов в отсортированном массиве g_cfg_peers
 */
static size_t g_cfg_peers_count = 0;

/**
 * @brief Контрольная сумма, вычисленная по отсортированному списку имён
 *        конфигурации
 *
 * Вместе с известным их количеством хоть какая-то гарантия эквивалентности
 * конфигураций.
 */
static u32 g_cfg_peers_crc = 0;

@implementation Unknown
-(id)
init
{
	m_rc = 1;
}

-(id)
retain
{
	++m_rc;

	return self;
}

-(id)
release
{
	if (--m_rc == 0)
		return [self free];

	return self;
}
@end

/**
 * @brief Сравнение двух указателей на имена для сортировки с использованием
 *        qsort и поиска с использованием bsearch
 */
static int
cmp_name (const void* _a, const void* _b)
{
	const char* a = *(const char**)_a;
	const char* b = *(const char**)_b;

	if (a == b)
		return 0;

	return strcmp (a, b);
}

/**
 * @brief Инициализация глобальных переменных для преобразования имён
 *        инстансов
 */
static void
cfg_peers_init ()
{
	//
	// Если внутренние переменные ещё не инициализированы
	//
	// Список инстансов в конфигурации обозначен как "только-чтение" и не может
	// меняться в процессе работы программы. Поэтому загружаем его один раз при
	// первом вызове
	//
	if (!g_cfg_peers)
	{
		//
		// FIXME: нужно определиться с режимами работы octopus и понять,
		//        насколько необходимо такое жёсткое ограничение
		//
		if (!cfg.hostname || !cfg.peer || !cfg.peer[0])
			panic ("cfg.hostname and cfg.peer must be defined");

		//
		// Подсчитываем общее число инстансов в кластере для распределения блока
		// памяти нужного размера
		//
		g_cfg_peers_count = 0;
		for (struct octopus_cfg_peer** p = cfg.peer; p && *p; ++p)
		{
			++g_cfg_peers_count;

			//
			// Поскольку в качестве идентификатора мы используем 8-ми битное беззнаковое
			// целое и при этом 0 зарезервирован под невалидное значение, то ограничиваем
			// количество инстансов в конфигурации 254-мя. Пока этого достаточно. Будет
			// необходимо - придётся увеличивать
			//
			if (g_cfg_peers_count >= UINT8_MAX)
				panic ("cfg.peer must be less than %d", UINT8_MAX);
		}

		//
		// Распределяем нужный объем памяти под указатели на имена
		//
		g_cfg_peers = xcalloc (g_cfg_peers_count, sizeof (const char*));

		//
		// Заполняем массив указателями на имена инстансов. Сами имена не
		// копируем, так как они будут существовать всё время работы программы
		// в самой конфигурации
		//
		for (size_t i = 0; i < g_cfg_peers_count; ++i)
		{
			//
			// Поскольку мы будем хранить длину имени в 8-ми битном беззнаковом
			// целом, то ограничиваем длину 254 символами, не думаю, что кому-то
			// этого не хватит
			//
			if (strlen (cfg.peer[i]->name) >= UINT8_MAX)
				panic ("size of cfg.peer.name '%s' must be less than %d", cfg.peer[i]->name, UINT8_MAX);

			g_cfg_peers[i] = cfg.peer[i]->name;
		}

		//
		// Сортируем созданный массив. Сам принцип сортировки не важен, главное,
		// чтобы он был един на всех инстансах
		//
		qsort (g_cfg_peers, g_cfg_peers_count, sizeof (const char*), cmp_name);

		//
		// Рассчитываем контрольную сумму конфигурации. Это нужно делать строго
		// после сортировки, так как итоговая контрольная сумма будет зависеть
		// от порядка следования имён
		//
		g_cfg_peers_crc = 0;
		for (size_t i = 0; i < g_cfg_peers_count; ++i)
			g_cfg_peers_crc = crc32c (g_cfg_peers_crc, (void*)g_cfg_peers[i], strlen (g_cfg_peers[i]) + 1);
	}
}

u32
cfg_peers_crc ()
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением
	// к ним
	//
	cfg_peers_init ();

	//
	// Возвращаем контрольную сумму конфигурации инстансов
	//
	return g_cfg_peers_crc;
}

u8
cfg_peer_id (const char* _name)
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением
	// к ним
	//
	cfg_peers_init ();

	//
	// Неавалидное имя преобразуем в невалидный указатель
	//
	if (!_name || (_name[0] == '\0'))
		return 0;

	//
	// Ищем в массиве заданное имя
	//
	const char** name = bsearch (_name, g_cfg_peers, g_cfg_peers_count, sizeof (const char*), cmp_name);
	if (!name)
		return 0;

	//
	// Возвращаем идентификатор инстанса равный индексу имени инстанса в массиве
	// плюс единица. Пользуемся тем, что bsearch возвращает указатель на указатель
	// на имя в массиве, а не просто указатель на имя
	//
	return (u8)((name - g_cfg_peers)/sizeof (const char*)) + 1;
}

const char*
cfg_peer_name (u8 _id)
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением
	// к ним
	//
	cfg_peers_init ();

	//
	// Проверяем значение идентификатора
	//
	if ((_id == 0) || (_id > g_cfg_peers_count))
		return NULL;

	//
	// Возвращаем имя из массива по заданному индексу
	//
	return g_cfg_peers[_id - 1];
}

struct octopus_cfg_peer*
cfg_peer_by_name (const char* _name)
{
	for (struct octopus_cfg_peer** c = cfg.peer; *c; ++c)
	{
		if (strcmp (_name, (*c)->name) == 0)
			return *c;
	}

	return NULL;
}

/**
 * @brief Преобразование тэга в строковое представление
 */
const char*
xlog_tag_to_a (u16 _tag, char* _buf)
{
	static char buf[32];

	//
	// Разделяем тип тэга и тэг
	//
	u16 tag      = _tag&TAG_MASK;
	u16 tag_type = _tag&TAG_TYPE_MASK;

	//
	// Буфер для форматирования тэга
	//
	char* obuf = _buf ? _buf : buf;

	//
	// Если это пустой тэг (таким тэгом могут метиться всякие
	// служебные сообщения)
	//
	if (tag == 0)
		return strncpy (obuf, "nil", 4);

	char* p = obuf;

	//
	// Декодируем тип тэга
	//
	switch (tag_type)
	{
		case TAG_SNAP:
			p += sprintf (p, "snap/");
			break;

		case TAG_WLOG:
			p += sprintf (p, "wlog/");
			break;

		case TAG_SYS:
			p += sprintf (p, "sys/");
			break;

		default:
			p += sprintf (p, "%i/", tag_type >> TAG_SIZE);
			break;
	}

	//
	// Декодируем сам тэг
	//
	switch (tag)
	{
		case snap_initial:
			strcat (p, "snap_initial");
			break;

		case snap_data:
			strcat (p, "snap_data");
			break;

		case wlog_data:
			strcat (p, "wlog_data");
			break;

		case snap_final:
			strcat (p, "snap_final");
			break;

		case wlog_cut:
			strcat (p, "wlog_cut");
			break;

		case run_crc:
			strcat (p, "run_crc");
			break;

		case nop:
			strcat (p, "nop");
			break;

		case shard_state:
			strcat (p, "shard_state");
			break;

		case shard_vote:
			strcat (p, "shard_vote");
			break;

		case wlog_scn:
			strcat (p, "wlog_scn");
			break;

		case shard_create:
			strcat (p, "shard_create");
			break;

		case shard_alter:
			strcat (p, "shard_alter");
			break;

		case shard_final:
			strcat (p, "shard_final");
			break;

		case tlv:
			strcat (p, "tlv");
			break;

		default:
			if (tag < user_tag)
				sprintf (p, "nousr%i", tag);
			else
				sprintf (p, "usr%i", tag >> 5);
			break;
	}

	return buf;
}

struct row_v14*
control_row (u16 _sid, u16 _tag, u32 _len, const void *_data, palloc_pool *_pool)
{
	assert (_tag&TAG_TYPE_MASK = TGA_SYS);

	struct row_v14* r = p0alloc (_pool, sizeof (struct row_v14) + _len);

	r->shard_id = _sid;
	r->tag      = _tag;
	r->tm       = ev_now ();
	r->len      = _len;
	if (_len > 0)
		memcpy (r->data, _data, _len);

	r->data_crc   = crc32c (0, r->data, _len);
	r->head_crc = crc32c (0, (unsigned char*)r + sizeof (r->head_crc), sizeof (*r) - sizeof (r->head_crc));

	return r;
}

size_t
sop_size (void* _sop)
{
	return sizeof (struct shard_op) + ((struct shard_op*)_sop)->data_len;
}

struct shard_op*
sop_allocate (u8 _mode, u64 _prev_term, u64 _scn, u64 _term, u32 _run_crc,
			  u32 _peers_crc, const char* _module, u8 _peers_count, const u8* _peers,
			  struct palloc_pool* _pool)
{
	assert ((_peers_crc == 0) || (_peers_crc == cfg_peers_crc ()));
	assert (strlen (_module) < 0xFF);

	//
	// Размер имени модуля
	//
	u8 module_len = strlen (_module) + 1;

	//
	// Начальное значение размера блока данных переменной длины
	//
	u32 data_len = 1/*размер длины имени модуля*/ + module_len + 1/*размер длины списка инстансов*/;

	//
	// Список имён инстансов. Заполняется если контрольная сумма равна 0
	//
	const char* peers[_peers_count] = {NULL};

	//
	// Довычисляем размер блока данных переменной длины в зависимости от
	// значения контрольной суммы
	//
	if (_peers_crc == 0)
	{
		for (u8 i = 0; i < _peers_count; ++i)
		{
			//
			// Заполняем список имён
			//
			peers[i] = cfg_peer_name (_peers[i]);

			//
			// Довычисляем размер
			//
			data_len += 1/*размер длины имени инстанса*/ + strlen (peers[i]) + 1/*'\0'*/;
		}
	}
	else
	{
		data_len += _peers_count;
	}

	//
	// Распределяем необходимый объём памяти
	//
	struct shard_op* sop = p0alloc (_pool, sizeof (struct shard_op) + data_len);

	//
	// Заполняем заголовок
	//
	sop->ver       = 1;
	sop->mode      = _mode;
	sop->prev_term = _prev_term;
	sop->scn       = _scn;
	sop->term      = _term;
	sop->run_crc   = _run_crc;
	sop->peers_crc = _peers_crc;
	sop->data_len  = data_len;

	//
	// Заполняем имя модуля
	//
	sop->data[0] = module_len;
	memcpy (sop->data + 1, _module, module_len);

	//
	// Заполняем число инстансов в конфигурации шарда
	//
	u8* peers_count = sop->data + 1 + sop->data[0];
	*peers_count = _peers_count;

	//
	// Заполняем список идентификаторов/имён в зависимости от значения
	// контрольной суммы
	//
	if (_peers_crc == 0)
	{
		//
		// Заполняем список имён
		//
		u8* peer = peers_count + 1;
		for (u8 i = 0; i < _peers_count; ++i)
		{
			//
			// Запоминаем длину имени. Здесь ничего не проверяем, так как длина
			// имени проверяется при загрузке конфигурации инстанса
			//
			*peer = strlen (peers[i]) + 1;
			//
			// Копируем имя вместе с завершающим '\0'
			//
			memcpy (peer + 1, peers[i], *peer);
			//
			// Переходим к следующему имени в списке
			//
			peer += (1 + *peer);
		}
	}
	else
	{
		//
		// Заполняем список идентификаторов
		//
		memcpy (peers_count + 1, _peers, _peers_count);
	}

	assert (sop_validate (sop_size (sop), sop));
	return sop;
}

struct shard_op*
sop_dup (const struct shard_op* _sop, u32 _peers_crc, struct palloc_pool* _pool)
{
	//
	// Исходная конфигурация либо должна быть либо со списком имён, либо
	// построена на базе текущей конфигурации инстанса
	//
	assert ((_sop->peers_crc == 0) || (_sop->peers_crc == cfg_peers_crc ()));
	//
	// Заданная контрольная сумма конфигурации инстанса должна быть либо
	// 0, либо равна контрольной сумме текущей конфигурации инстанса
	//
	assert ((_peers_crc == 0) || (_peers_crc == cfg_peers_crc ()));
	//
	// Исходная конфирурация должна быть валидной, но без проверки
	// идентификаторов
	//
	assert (sop_validate (sop_size (_sop), _sop));

	//
	// Самый простой случай совпадения контрольных сумм
	//
	if (_sop->peers_crc == _peers_crc)
	{
		size_t sz = sop_size (_sop);

		struct shard_op* sop = p0alloc (_pool, sz);
		memcpy (sop, _sop, sz);

		return sop;
	}

	//
	// Тоже простой случай ретрансляции конфигурации из списка идентификаторов
	// в список имён
	//
	if ((_sop->peers_crc != 0) && (peers_crc == 0))
		return sop_allocate (_sop->mode, _sop->prev_term, _sop->scn, _sop->term, _sop->run_crc, peers_crc,
							 /*имя модуля*/_sop->data + 1,
							 /*длина списка инстансов*/_sop->data[1 + _sop->data[0]],
							 /*список идентификаторов*/_sop->data + 1 + _sop->data[0] + 1,
							 _pool);

	//
	// Самый сложный случай преобразования из списка имён в список
	// идентификаторов
	//
	assert ((_sop->peers_crc == 0) && (_peers_crc != 0));

	//
	// Список идентификаторов
	//
	u8 peers[_sop->data[1 + _sop->data[0]]] = {0};

	//
	// Заполняем список идентификаторов
	//
	u8* peer = _sop->data + 1 + _sop->data[0] + 1;
	for (u8 i = 0; i < _sop->data[1 + _sop->data[0]]; ++i)
	{
		peers[i] = cfg_peer_id (peer + 1);
		assert (peers[i] != 0);

		peer += (1 + *peer);
	}

	return sop_allocate (_sop->mode, _sop->prev_term, _sop->scn, _sop->term, _sop->run_crc, peers_crc,
						 /*имя модуля*/_sop->data + 1,
						 /*длина списка инстансов*/_sop->data[1 + _sop->data[0]],
						 /*список идентификаторов*/peers,
						 _pool);
}

struct shard_op*
sop_validate (u32 _len, void* _data)
{
	//
	// Проверяем локальную конфигурацию
	//
	if (!cfg.hostname || !cfg.peer || !cfg.peer[0])
	{
		say_error ("sop: cfg.hostname or cfg.peer unconfigured");
		return NULL;
	}

	//
	// Данные должны содержать как минимум shard_op структуру
	//
	if (_len < sizeof (struct shard_op))
	{
		say_error ("sop: packet len is too small");
		return NULL;
	}

	//
	// Общий размер конфигурации
	//
	ssize_t sz = sop_size (_data);

	//
	// Данные должны содержать полную конфигурацию
	//
	if (_len < sz)
	{
		say_error ("sop: packet len is too small");
		return NULL;
	}

	//
	// Получаем указатель на структуру
	//
	struct shard_op* sop = _data;

	//
	// Проверяем версию
	//
	if (sop->ver != 1)
	{
		sop_err (_wbuf, _req, "sop: bad version");
		return NULL;
	}

	//
	// Проверяем тип синхронизации
	//
	if ((sop->mode != SHARD_MODE_POR) && (sop->mode != SHARD_MODE_RAFT))
	{
		sop_err (_wbuf, _req, "sop: bad replication mode %"PRIu8, sop->mode);
		return NULL;
	}

	//
	// Проверяем валидность контрольных сумм конфигураций инстансов
	//
	if ((sop->peers_crc == 0) || (sop->peers_crc != cfg_peers_crc ()))
	{
		sop_err (_wbuf, _req, "sop: mismatch cfg.peer crc");
		return NULL;
	}

	//
	// Проверяем согласованность размеров в блоке данных переменной длины в
	// зависимости от контрольной суммы конфигурации
	//
	if (sop->peers_crc == 0)
	{
		u32 data_len = 1/*размер длины имени модуля*/ +
					   2/*минимум два символа на имя модуля {<значащий символ>, '\0'}*/ +
					   1/*размер длины списка инстансов, на которых расположен шард*/ +
					   3/*хотя бы одно имя инстанса {<длина имени>, <значащий символ>, '\0'}*/;
		if (sop->data_len < data_len)
		{
			sop_err (_wbuf, _req, "sop: data len must be greater than %"PRIu16, data_len);
			return NULL;
		}

		data_len = 1/*размер длины имени модуля*/ +
				   sop->data[0]/*реальная длина имени модуля*/ +
				   1/*размер длины списка инстансов, на которых расположен шард*/ +
				   3/*хотя бы одно имя инстанса {<длина имени>, <значащий символ>, '\0'}*/;
		if (sop->data_len < data_len)
		{
			sop_err (_wbuf, _req, "sop: bad module name len");
			return NULL;
		}

		//
		// Реальный размер без учёта списка имён
		//
		data_len = 1/*размер длины имени модуля*/ +
				   sop->data[0]/*реальная длина имени модуля*/ +
				   1/*размер длины списка инстансов, на которых расположен шард*/;

		//
		// Число инстансов, на которых размещён шард
		//
		u8* peers_count = sop->data + 1 + sop->data[0];

		//
		// Таблица идентификаторов (для контроля дубликатов)
		//
		u8 peers[peers_count] = {0};

		//
		// Проверяем все имена из списка
		//
		u8* peer = peers_count + 1;
		for (u8 i = 0; i < *peers_count; ++i)
		{
			//
			// Общая длина с учётом данного имени
			//
			data_len += (1 + *peer);

			//
			// Проверяем, что есть место
			//
			if (sop->data_len < data_len)
			{
				sop_err (_wbuf, _req, "sop: bad peer name len");
				return NULL;
			}

			//
			// Проверяем завершение имени '\0'
			//
			if (peer[*peer] != '\0')
			{
				sop_err (_wbuf, _req, "sop: bad peer name termination");
				return NULL;
			}

			//
			// Проверяем корректность имени
			//
			if (*peer != (strlen (peer + 1) + 1))
			{
				sop_err (_wbuf, _req, "sop: bad peer name");
				return NULL;
			}

			//
			// Транслируем имя в идентификатор
			//
			peers[i] = cfg_peer_id (peer + 1);
			if (!peers[i])
			{
				sop_err (_wbuf, _req, "sop: unknown peer %s", (peer + 1));
				return NULL;
			}

			//
			// Проверяем дубликаты
			//
			for (u8 j = 0; j < i; ++j)
			{
				//
				// Дубликаты проверяем только для валидных идентификаторов
				//
				if (peers[i] && peers[j] && (peers[i] == peers[j]))
				{
					sop_err (_wbuf, _req, "sop: duplicate peer '%s'", (peer + 1));
					return NULL;
				}
			}

			//
			// Переходим к следующему имени в списке
			//
			peer += (1 + *peer);
		}

		//
		// Проверяем совпадение длин
		//
		if (sop->data_len != data_len)
		{
			sop_err (_wbuf, _req, "sop: length mismatch %"PRIu32" != %"PRIu32, sop->data_len, data_len);
			return NULL;
		}
	}
	else
	{
		u32 data_len = 1/*размер длины имени модуля*/ +
					   2/*минимум два символа на имя модуля {<значащий символ>, '\0'}*/ +
					   1/*размер длины списка инстансов, на которых расположен шард*/ +
					   1/*хотя бы одни идентификатор инстанса*/;
		if (sop->data_len < data_len)
		{
			sop_err (_wbuf, _req, "sop: data len must be greater than %"PRIu16, data_len);
			return NULL;
		}

		data_len = 1/*размер длины имени модуля*/ +
				   sop->data[0]/*реальная длина имени модуля*/ +
				   1/*размер длины списка инстансов, на которых расположен шард*/ +
				   1/*хотя бы один идентификатор инстанса*/;
		if (sop->data_len < data_len)
		{
			sop_err (_wbuf, _req, "sop: bad module name len");
			return NULL;
		}

		data_len = 1/*размер размера имени модуля*/ +
				   sop->data[0]/*реальный размер имени модуля*/ +
				   1/*размер длины списка инстансов, на которых расположен шард*/ +
				   sop->data[1 + sop->data[0]]/*реальная длина списка инстансов*/;
		if (sop->data_len != data_len)
		{
			sop_err (_wbuf, _req, "sop: bad peers count");
			return NULL;
		}

		//
		// Число идентификаторов имён инстансов, на которых размещён шард
		//
		// Само число не проверяем, оно проверено ранее
		//
		u8* peers_count = sop->data + 1 + sop->data[0];

		//
		// Начало списка идентификаторов
		//
		u8* peers = peers_count + 1;

		//
		// Проверяем идентификаторы в списке
		//
		for (u8 i = 0; i < *peers_count; ++i)
		{
			//
			// Преобразуем идентификатор в имя (здесь автоматически будет
			// проверена и валидность идентификатора)
			//
			const char* pname = cfg_peer_name (peers[i]);

			//
			// Проверяем возможность преобразования идентфикатора в имя
			//
			if (!pname)
			{
				sop_err (_wbuf, _req, "sop: unknown peer with id:%"PRIu8, peers[i]);
				return NULL;
			}

			//
			// Проверяем дубликаты
			//
			for (u8 j = 0; j < i; ++j)
			{
				if (peers[i] == peers[j])
				{
					sop_err (_wbuf, _req, "sop: duplicate peer '%s'", pname);
					return NULL;
				}
			}
		}
	}

	//
	// Проверяем корректное завершение имени модуля
	//
	if (sop->data[sop->data[0]] != '\0')
	{
		sop_err (_wbuf, _req, "sop: bad module name termination");
		return NULL;
	}
	//
	// Проверяем корректность задания размера имени
	//
	if (sop->data[0] != (strlen ((const char*)(sop->data + 1)) + 1))
	{
		sop_err (_wbuf, _req, "sop: bad module name len");
		return NULL;
	}

	//
	// Проверяем наличие модуля, заданного в конфигурации шарда
	//
	if (!module ((const char*)(sop->data + 1)))
	{
		sop_err (_wbuf, _req, "sop: bad module name '%s'", (sop->data + 1));
		return NULL;
	}

	return sop;
}

int
sop_peer_idx (const struct shard_op* _sop, u8 _peer)
{
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	//
	// Число идентификаторов имён инстансов, на которых размещён
	// шард
	//
	u8* peers_count = _sop->data + _sop->data[0] + 1;

	//
	// Начало списка идентификаторов
	//
	u8* peers = peers_count + 1;

	//
	// Ищем заданный идентификатор в списке
	//
	for (u8 i = 0; i < *peers_count; ++i)
	{
		if (peers[i] == _peer)
			return (int)i;
	}

	return -1;
}

void
sop_swap_peers (struct shard_op* _sop, int _i, int _j)
{
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));
	assert ((_i > -1) && (_j > -1));

	if (_i != _j)
	{
		//
		// Число идентификаторов имён инстансов, на которых размещён
		// шард
		//
		u8* peers_count = _sop->data + 1 + _sop->data[0];
		assert (((u8)_i < *peers_count) && ((u8)_j < *peers_count));

		//
		// Начало списка идентификаторов
		//
		u8* peers = peers_count + 1;

		//
		// Свапим идентификаторы в списке
		//
		u8 tmp = peers[_i];
		peers[_i] = peers[_j];
		peers[_j] = tmp;
	}
}

bool
sop_our_shard (const struct shard_op* _sop)
{
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	return sop_peer_idx (_sop, cfg_peer_id (cfg.hostname)) != -1;
}

u8
sop_leader (const struct shard_op* _sop)
{
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	//
	// Число идентификаторов имён инстансов, на которых размещён шард
	//
	u8* peers_count = _sop->data + _sop->data[0] + 1;

	//
	// Начало списка идентификаторов
	//
	u8* peers = peers_count + 1;

	//
	// Возвращаем первый идентификатор в списке инстансов
	//
	return peers[0];
}

/**
 * @brief Вывод данных записи в виде шестнадцатеричного дампа
 */
static void
hexdump (struct tbuf* _out, u16, struct tbuf* _row_data)
{
	tbuf_printf (_out, "[%s]", buf_to_hex (_row_data->ptr, tbuf_len (_row_data), NULL));
}

void
print_row (struct tbuf* _out, const struct row_v14* _row, void (*_handler) (struct tbuf*, u16, struct tbuf*))
{
	//
	// Нужна ли печать заголовка
	//
	// Инициализируем один раз при первом вызове
	//
	static int print_header = -1;
	if (print_header < 0)
	{
		if (getenv ("OCTOPUS_CAT_ROW_HEADER"))
			print_header = atoi (getenv ("OCTOPUS_CAT_ROW_HEADER"));
		else
			print_header = 1;
	}

	//
	// Если не задана функция вывода блока данных записи, то выводим её в виде
	// блока памяти в шестнадцатиричном виде
	//
	if (!_handler)
		_handler = hexdump;

	//
	// Разделяем тип тэга и тэг
	//
	u16 tag      = _row->tag&TAG_MASK;
	u16 tag_type = _row->tag&TAG_TYPE_MASK;

	//
	// Буфер для разбора блока данных
	//
	struct tbuf row_data = TBUF (_row->data, _row->len, NULL);

	//
	// Если тип записи - TAG_WLOG и это не @a shard_vote, то в начале блока
	// данных записи содержатся дополнительные поля @a (u64)prev_term и
	// @a (u64)term
	//
	// Вне зависимости от того, печатается заголовок или нет их надо убрать
	// из блока данных
	//
	u64 prev_term = 0;
	u64 term      = 0;
	if ((tag_type == TAG_WLOG) && (tag != shard_vote))
	{
		prev_term = read_u64 (&row_data);
		term      = read_u64 (&row_data);
	}

	//
	// Если задан вывод заголовка
	//
	if (print_header == 1)
	{
		tbuf_append_lit (_out, "lsn:");
		tbuf_putul      (_out, _row->lsn);

		tbuf_append_lit (_out, " scn:");
		tbuf_putul      (_out, _row->scn);

		tbuf_append_lit (_out, " ssn:");
		tbuf_putul      (_out, _row->ssn);

		tbuf_append_lit (_out, " shard:");
		if (_row->shard_id == SHARD_ID_UNDEFINED)
			tbuf_append_lit (_out, "UNDEFINED");
		else
			tbuf_putu (_out, _row->shard_id);

		//
		// Поля @a prev_term и @ term относим к заголовку
		//
		if ((tag_type == TAG_WLOG) && (tag != shard_vote))
		{
			tbuf_append_lit (_out, " prev_term:");
			tbuf_putul      (_out, prev_term);

			tbuf_append_lit (_out, " term:");
			tbuf_putul      (_out, term);
		}

		tbuf_append_lit (_out, " tm:");
		tbuf_putl       (_out, _row->tm);
		tbuf_putc       (_out, '.');
		tbuf_putl       (_out, (long)((_row->tm - (long)_row->tm)*1000));

		tbuf_append_lit (_out, " tag:");
		tbuf_append_lit (_out, xlog_tag_to_a (_row->tag, NULL));

		tbuf_putc (_out, ' ');
	}

	//
	// Управляющие записи в журналах встречаться не должны!!! Но всё же печатаем
	// их для порядка, вдруг где-то ошибка и они встретятся
	//
	if (tag_type == TAG_SYS)
	{
		tbuf_append_lit (_out, "aux:");
		hexdump (_out, row->tag, &row_data);
		return;
	}

	//
	// Выводим содержимое записи в системном журнале в зависимости
	// от тэга
	//
	switch (tag)
	{
		//
		// FIXME: проверить и поправить
		//
		case snap_initial:
			if (tbuf_len (&row_data) == sizeof (u32)*3)
			{
				u32 count = read_u32 (&row_data);
				u32 log   = read_u32 (&row_data);
				u32 mod   = read_u32 (&row_data);

				tbuf_printf (_out, "count:%u run_crc_log:0x%08x run_crc_mod:0x%08x", count, log, mod);
			}
			else if (_row->scn == -1)
			{
				u8  ver   = read_u8  (&row_data);
				u32 count = read_u32 (&row_data);
				u32 flags = read_u32 (&row_data);

				tbuf_printf (_out, "ver:%i count:%u flags:0x%08x", ver, count, flags);
			}
			else
			{
				tbuf_printf (_out, "unknow format");
			}

			break;

		//
		// FIXME: реализация
		//
		case snap_final:
			break;

		case run_crc:
		{
			if (tbuf_len (&row_data) == (sizeof (u64) + 2*sizeof (u32)))
			{
				u64 ssn = read_u64 (&row_data);
				u32 log = read_u32 (&row_data);
				(void)read_u32 (&row_data); /* игнорируем run_crc_mod */

				tbuf_printf (_out, "ssn:%"PRIu64" run_crc:0x%08"PRIx32, ssn, log);
			}
			else
			{
				tbuf_append_lit (_out, "ssn:!!!INVALID!!! run_crc:!!!INVALID!!!");
			}
			break;
		}

		case shard_alter:
		case shard_create:
		{
			struct shard_op* sop = sop_validate (tbuf_len (&row_data), row_data.ptr);
			if (!sop)
			{
				tbuf_append_lit (_out, "sop:!!!INVALID!!!");
			}
			else
			{
				//
				// Пропускаем конфигурацию шарда в буфере
				//
				read_bytes (&row_data, sop_size (sop));

				//
				// Общие параметры конфигурации
				//
				tbuf_printf (_out, "sop:%"PRIu8, sop->ver);
				switch (sop->mode)
				{
					case SHARD_MODE_POR:
						tbuf_printf (_out, " mode:POR");
						break;

					case SHARD_MODE_RAFT:
						tbuf_printf (_out, " mode:RAFT");
						break;

					default:
						tbuf_printf (_out, " mode:UNKNOWN(%"PRIu8")", sop->mode);
						break;
				}
				tbuf_printf (_out, " scn:%"PRIu64, sop->scn);
				tbuf_printf (_out, " prev_term:%"PRIu64, sop->prev_term);
				tbuf_printf (_out, " term:%"PRIu64, sop->term);
				tbuf_printf (_out, " run_crc:0x%08"PRIx32, sop->run_crc);
				tbuf_printf (_out, " peers_crc:0x%08"PRIx32"%s", sop->peers_crc, ((sop->peers_crc > 0) ? " (!!!INVALID!!!)" : ""));

				//
				// Данные конфигурации переменной длины
				//
				struct tbuf sop_data = TBUF (sop->data, sop->data_len, NULL);

				//
				// Модуль
				//
				tbuf_printf (_out, " module:%s", read_bytes (&sop_data, read_u8 (&b)));

				//
				// Список инстансов
				//
				u8 peers_count = read_u8 (&b);
				for (u8 i = 0; i < peers_count; ++i)
				{
					const char* peer = (sop->peers_crc > 0) ? cfg_peer_name (read_u8 (&b)) : read_bytes (&b, read_u8 (&b));

					if (i == 0)
						tbuf_printf (_out, " lead:%s", peer ? peer : "!!!INVALID!!!");
					else
						tbuf_printf (_out, " foll:%s", peer ? peer : "!!!INVALID!!!");
				}
			}

			break;
		}

		case shard_final:
		case nop:
			break;

		case shard_vote:
		{
			u64 term   = read_u64 (&row_data);
			char* peer = read_bytes (&row_data, read_u8 (&row_data));
			char* vote = read_bytes (&row_data, read_u8 (&row_data));

			tbuf_printf (_out, "term:%"PRIu64", peer:%s, vote:%s", term, peer, vote);
			break;
		}

		//
		// Тэги snap_data, wlog_data, tlv и tag >= user_tag обрабатываются здесь,
		// так как только реализация знает, что там находится
		//
		default:
			_handler (_out, _row->tag, &row_data);
			break;
	}

	//
	// Выводим дополнительные данные, если остались
	//
	if (tbuf_len (&row_data) > 0)
	{
		tbuf_append_lit (_out, " aux:");
		hexdump (_out, _row->tag, &row_data);
	}
}

int
read_log (const char* _filename, void (*_handler)(struct tbuf* _out, u16 _tag, struct tbuf* _row))
{
	//
	// Открываем заданный журнал для чтения
	//
	XLog* log = xlog_open_for_read (_filename, NULL, NULL);
	if (!log)
	{
		say_syserror ("unable to open filename `%s'", _filename);
		return -1;
	}

	//
	// Регистрируем точку, начиная с которой удалим всю распределённую память
	// при завершении функции
	//
	palloc_register_cut_point (fiber->pool);

	//
	// Читаем все данные файла журнала
	//
	int row_count = 0;
	const struct row_v14* row = NULL;
	while ((row = xlog_fetch_row (log)))
	{
		//
		// Печатаем строку в заданный буфер
		//
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		print_row (&out, row, _handler);

		//
		// Если есть что выводить
		//
		if (tbuf_len (&out) > 0)
		{
			//
			// Закрываем прерыдущую строку переводом строки
			//
			write_i8 (&out, '\n');

			//
			// Пишем строку на стандартный вывод
			//
			fwrite (out.ptr, 1, tbuf_len (&out), stdout);
		}

		//
		// Каждые 1024 строки сбрасываем накопленную память и заново
		// регистрируем точку отсечки
		//
		if (row_count++ > 1024)
		{
			palloc_cutoff (fiber->pool);
			palloc_register_cut_point (fiber->pool);
			row_count = 0;
		}
	}

	//
	// Освобождаем накопленную память
	//
	palloc_cutoff (fiber->pool);

	//
	// Если не удалось найти маркер конца файла журнала, то сообщаем,
	// что файл был закрыт некорректно
	//
	if (!xlog_eof (log))
	{
		say_error ("binary log `%s' wasn't correctly closed", _filename);
		return -1;
	}

	return 0;
}

/**
 * @brief Адрес, на котором ожидает запроса данный инстанс
 */
const struct sockaddr_in*
feeder_bind_addr ()
{
	static struct sockaddr_in feeder;
	memset (&feeder, 0, sizeof (feeder));

	if (cfg.wal_feeder_bind_addr && (*cfg.wal_feeder_bind_addr != '\0'))
	{
		if (atosin (cfg.wal_feeder_bind_addr, &feeder) != 0)
			panic ("%s: can't parse cfg.wal_feeder_bind_addr '%s'", __func__, cfg.wal_feeder_bind_addr);
	}

	//
	// Если задан порт для feeder'а инстанса, то он переопределяет тот,
	// который задан для wal_feeder_bind_addr
	//
	if (cfg.wal_feeder_bind_port > 0)
	{
		if (cfg.wal_feeder_bind_port > UINT16_MAX)
			panic ("%s: cfg.wal_feeder_bind_port must be less or equal %"PRIu16, __func__, UINT16_MAX);

		//
		// Если wal_feeder_bind_addr не задан, то биндимся на любой адрес
		//
		if (feeder.sin_family == AF_UNSPEC)
		{
			feeder.sin_family      = AF_INET;
			feeder.sin_addr.s_addr = INADDR_ANY;
		}

		feeder.sin_port = htons (cfg.wal_feeder_bind_port);
	}

	return (feeder.sin_family != AF_UNSPEC) ? &feeder : NULL;
}

const struct sockaddr_in*
peer_addr (const char* _name, enum port_type _ptype)
{
	static struct sockaddr_in sin;

	//
	// Специальное имя для соединения с feeder'ом другого инстанса в режиме
	// remote hot sandby
	//
	if (strcmp (_name, "[[cfg.wal_feeder_addr]]") == 0)
	{
		assert (_ptype == PORT_WAL_FEEDER);

		//
		// Адрес не обязательно должен быть задан, в этом случае данный инстанс
		// будет запускаться в нормальном режиме с мультишардингом
		//
		if (!cfg.wal_feeder_addr || (*cfg.wal_feeder_addr == '\0'))
			return NULL;

		//
		// Преобразуем адрес
		//
		if (atosin (cfg.wal_feeder_addr, &sin) != 0)
			panic ("%s: can't parse cfg.wal_feeder_addr '%s'", __func__, cfg.wal_feeder_addr);

		//
		// Должен быть задан конкретный порт и адрес
		//
		if ((sin.sin_addr.s_addr == INADDR_ANY) && (sin.sin_port == 0))
			panic ("%s: cfg.wal_feeder_addr '%s' must define address in full form", __func__, cfg.wal_feeder_addr);

		return &sin;
	}

	//
	// Ищем конфигурацию заданного инстанса
	//
	struct octopus_cfg_peer* c = cfg_peer_by_name (_name);
	if (c)
	{
		//
		// Если не удалось преобразовать строковое представление в адрес
		//
		if (atosin (c->addr, &sin) != 0)
			panic ("%s: can't parse peer primary address '%s'", c->addr);

		//
		// Если задано соединение с feeder'ом
		//
		if (_ptype == PORT_WAL_FEEDER)
		{
			//
			// Если порт feeder'а для конкретного инстанса явно задан в конфигурации
			//
			if (c->wal_feeder_port > 0)
			{
				//
				// Проверяем, что он не совпадает с портом для выполнения
				// iproto-запросов
				//
				in_port_t wal_feeder_port = htons (c->wal_feeder_port);
				if (sin.sin_port == wal_feeder_port)
					panic ("%s: can't connect to feeder on iproto port %"PRIi32, __func__, c->wal_feeder_port);

				//
				// Подменяем порт
				//
				sin.sin_port = wal_feeder_port;
				return &sin;
			}

			//
			// Адрес, на котором забинден наш собственный feeder
			//
			const struct sockaddr_in* wal_feeder = feeder_bind_addr ();
			//
			// Если он не отключён, то пытаемся подменить порт, с которым будем соединяться
			// сами
			//
			if (wal_feeder)
			{
				sin.sin_port = feeder_port;
				return &sin;
			}

			panic ("%s: configuration must define feeder address of other instance any way", __func__);
		}

		//
		// Здесь должен быть задан конкретный порт и адрес
		//
		assert ((sin.sin_family != AF_UNSPEC) && (sin.sin_addr.s_addr != INADDR_ANY) && (sin.sin_port > 0));
		return &sin;
	}

	return NULL;
}

struct iproto_egress*
remote_add_peer_primary (const struct sockaddr_in* _daddr)
{
	//
	// Инициализируем статический контекст для управления памятью. Он
	// должен существовать всё время, пока существуют соединения, так
	// что его нельзя распределять на стеке
	//
	static struct netmsg_pool_ctx ctx = {};
	if (!ctx.pool)
		netmsg_pool_ctx_init (&ctx, "log_io_pool_ctx", 64*1024);

	//
	// Настраиваем маршрутизацию команд на мастер (существование соединения
	// с заданным адресом будет проверено, так что заботиться об этом здесь
	// не надо)
	//
	// Поскольку при проверке идентичности соединения используется контекст,
	// то гарантируется, что все соединения с мастерами не будут пересекаться
	// с соединениями, созданными в других контекстах
	//
	return iproto_remote_add_peer (NULL, _daddr, &ctx);
}

register_source ()
