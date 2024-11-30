/**
 * @file
 * @brief Базовый модуль управления шардами
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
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
#include <sysexits.h>

#include <third_party/crc32.h>

#include <util.h>
#include <fiber.h>
#include <palloc.h>
#include <say.h>
#include <tbuf.h>
#include <pickle.h>
#include <iproto.h>
#include <octopus.h>

#include <log_io_reader.h>
#include <log_io_recovery.h>

#include "log_io.h"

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

/**
 * @brief Идентификатор cfg.hostname
 */
static u8 g_hostname_id = 0;

/**
 * @name Определение констант состояния в виде переменных
 */
/** @{*/
const i8 SHARD_STATE_VALID = SHARD_STATE_VALID_D;
const i8 SHARD_STATE_INITIAL = SHARD_STATE_INITIAL_D;
const i8 SHARD_STATE_INVALID = SHARD_STATE_INVALID_D;
const i8 SHARD_STATE_INVALID_RUN_CRC = SHARD_STATE_INVALID_RUN_CRC_D;
const i8 SHARD_STATE_INVALID_WLOG_MISMATCH = SHARD_STATE_INVALID_WLOG_MISMATCH_D;
const i8 SHARD_STATE_LOCAL_SNAP = SHARD_STATE_LOCAL_SNAP_D;
const i8 SHARD_STATE_LOCAL_XLOG = SHARD_STATE_LOCAL_XLOG_D;
const i8 SHARD_STATE_REMOTE_SNAP = SHARD_STATE_REMOTE_SNAP_D;
const i8 SHARD_STATE_REMOTE_XLOG = SHARD_STATE_REMOTE_XLOG_D;
/** @}*/

@implementation Unknown
-(id)
init
{
	[super init];

	m_rc = 1;

	return self;
}

-(int)
refs
{
	assert (m_rc > 0);
	return m_rc;
}

-(id)
retain
{
	assert (m_rc > 0);

	++m_rc;

	return self;
}

-(id)
release
{
	assert (m_rc > 0);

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

	//
	// Специальный случай само-сравнения имени
	//
	if (a == b)
		return 0;

	return strcmp (a, b);
}

/**
 * @brief Преобразование имени в идентификатор без вызова функции инициализации
 */
static u8
_cfg_peer_id (const char* _name)
{
	//
	// Если не выполнена инициализация, то всегда возвращаем невалидный
	// идентификатор
	//
	if (!g_cfg_peers)
		return 0;

	//
	// Невалидное имя преобразуем в невалидный идентификатор
	//
	if (!_name || (*_name == '\0'))
		return 0;

	//
	// Ищем в массиве заданное имя. Если не нашли, то возвращаем невалидный
	// идентификатор
	//
	const char** name = bsearch (&_name, g_cfg_peers, g_cfg_peers_count, sizeof (const char*), cmp_name);
	if (!name)
		return 0;

	//
	// Возвращаем идентификатор инстанса равный индексу имени инстанса в массиве
	// плюс единица. Пользуемся тем, что bsearch возвращает указатель на указатель
	// на имя в массиве, а не просто указатель на имя
	//
	return (u8)(name - g_cfg_peers) + 1;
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
	// Валидность параметров конфигурации проверяется в log_io_recovery.m:rcvr_config_check,
	// здесь на всякий случай оставляем только assert'ы, чтобы гарантировать, что
	// программа не будет сегфолтиться в непонятных местах
	//
	if (!g_cfg_peers)
	{
		assert (cfg.hostname && cfg.peer && *cfg.peer);

		//
		// Подсчитываем общее число инстансов в кластере для распределения
		// блока памяти нужного размера
		//
		g_cfg_peers_count = 0;
		for (struct octopus_cfg_peer** p = cfg.peer; p && *p; ++p)
			++g_cfg_peers_count;
		assert (g_cfg_peers_count <= UINT8_MAX);

		//
		// Распределяем нужный объем памяти под указатели на имена
		//
		g_cfg_peers = xcalloc (g_cfg_peers_count, sizeof (const char*));

		//
		// Заполняем массив указателями на имена инстансов. Сами имена не
		// копируем, так как они размещены в самой конфигурации
		//
		for (size_t i = 0; i < g_cfg_peers_count; ++i)
		{
			assert (cfg.peer[i]->name && *cfg.peer[i]->name && (strlen (cfg.peer[i]->name) < UINT8_MAX));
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

	//
	// Конвертируем cfg.hostname в идентификатор только в случае нормальной
	// инициализации, чтобы не попасть в бесконечную рекурсию
	//
	if ((g_hostname_id == 0) && g_cfg_peers)
	{
		g_hostname_id = _cfg_peer_id (cfg.hostname);
		assert (g_hostname_id != 0);
	}
}

void
cfg_peers_reset ()
{
	if (g_cfg_peers)
	{
		free (g_cfg_peers);

		g_cfg_peers       = NULL;
		g_cfg_peers_count = 0;
		g_cfg_peers_crc   = 0;
		g_hostname_id     = 0;
	}
}

u32
cfg_peers_crc ()
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением к ним
	//
	cfg_peers_init ();

	//
	// Возвращаем контрольную сумму конфигурации инстансов
	//
	return g_cfg_peers_crc;
}

u8
cfg_peers_count ()
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением к ним
	//
	cfg_peers_init ();

	//
	// Возвращаем число инстансов в конфигурации (по совместительству -
	// максимальное значение идентификатора)
	//
	return (u8)g_cfg_peers_count;
}

u8
cfg_peer_id (const char* _name)
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением к ним
	//
	cfg_peers_init ();

	//
	// Реальное преобразование имени в идентификатор
	//
	return _cfg_peer_id (_name);
}

u8
cfg_hostname_id ()
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением к ним
	//
	cfg_peers_init ();

	return g_hostname_id;
}

const char*
cfg_peer_name (u8 _id)
{
	//
	// Гарантируем инициализацию внутренних переменных перед обращением к ним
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

const struct octopus_cfg_peer*
cfg_peer_by_name_of_cfg (const struct octopus_cfg* _cfg, const char* _name)
{
	assert (_cfg);
	assert (_name);

	for (struct octopus_cfg_peer** c = _cfg->peer; c && *c; ++c)
	{
		if (strcmp (_name, (*c)->name) == 0)
			return *c;
	}

	return NULL;
}

const struct octopus_cfg_peer*
cfg_peer_by_name (const char* _name)
{
	return cfg_peer_by_name_of_cfg (&cfg, _name);
}

const char*
xlog_tag_to_a (u16 _tag, char* _buf)
{
	static char buf[32];

	//
	// Буфер для форматирования тэга
	//
	char* obuf = _buf ? _buf : buf;

	//
	// Если тэг не определён
	//
	if (_tag == 0)
		return strncpy (obuf, "UN", 4);

	//
	// Разделяем тип тэга и тэг
	//
	u16 tag      = _tag&TAG_MASK;
	u16 tag_type = _tag&TAG_TYPE_MASK;

	//
	// Декодируем тип тэга
	//
	char* p = obuf;
	switch (tag_type)
	{
		case TAG_TYPE_SNAP:
			p += sprintf (p, "snap/");
			break;

		case TAG_TYPE_XLOG:
			p += sprintf (p, "xlog/");
			break;

		case TAG_TYPE_SYS:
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

		case xlog_data:
			strcat (p, "xlog_data");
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

		case shard_commit:
			strcat (p, "shard_commit");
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

		case wlog_scn:
			strcat (p, "wlog_scn");
			break;

		default:
			if (tag < user_tag)
				sprintf (p, "nousr%i", tag);
			else
				sprintf (p, "usr%i", tag >> 5);
			break;
	}

	return obuf;
}

bool
shard_state_invalid (i8 _state)
{
	//
	// Для удобства добавления состояний делаем в виде switch/case
	//
	switch (_state)
	{
		case SHARD_STATE_INVALID_D:
		case SHARD_STATE_INVALID_RUN_CRC_D:
		case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
			return true;

		default:
			break;
	}

	return false;
}

bool
shard_state_loading (i8 _state)
{
	//
	// Для удобства добавления состояний делаем в виде switch/case
	//
	switch (_state)
	{
		case SHARD_STATE_INITIAL_D:
		case SHARD_STATE_LOCAL_SNAP_D:
		case SHARD_STATE_LOCAL_XLOG_D:
		case SHARD_STATE_REMOTE_SNAP_D:
		case SHARD_STATE_REMOTE_XLOG_D:
			return true;

		default:
			break;
	}

	return false;
}

struct row_v14*
row_dup (const struct row_v14* _row, struct palloc_pool* _pool)
{
	assert (_row);
	assert (_pool);

	struct row_v14* row = palloc (_pool, sizeof (*_row) + _row->len);
	memcpy (row, _row, sizeof (*_row) + _row->len);
	return row;
}

struct row_v14*
control_row (u16 _sid, u16 _tag, u32 _len, const void* _data, struct palloc_pool* _pool)
{
	assert ((_tag&TAG_TYPE_MASK) == TAG_TYPE_SYS);
	assert (_pool);

	struct row_v14* r = p0alloc (_pool, sizeof (struct row_v14) + _len);

	r->shard_id = _sid;
	r->tag      = _tag;
	r->tm       = ev_now ();
	r->len      = _len;
	if (_len > 0)
		memcpy (r->data, _data, _len);

	r->data_crc = crc32c (0, r->data, _len);
	r->head_crc = crc32c (0, (unsigned char*)r + sizeof (r->head_crc), sizeof (*r) - sizeof (r->head_crc));

	return r;
}

size_t
sop_size (const void* _sop)
{
	return sizeof (struct ShardOp) + ((struct ShardOp*)_sop)->data_len;
}

struct ShardOp*
sop_alloc (u8 _type, u8 _mode, u64 _prev_term, u64 _scn, u64 _term, u64 _sterm,
		   u32 _run_crc, u32 _peers_crc, const char* _module, u8 _peers_count,
		   const u8* _peers, struct palloc_pool* _pool)
{
	assert ((_peers_crc == 0) || (_peers_crc == cfg_peers_crc ()));
	assert ((strlen (_module) > 0) && (strlen (_module) < 0xFF));
	assert (_pool);

	//
	// Размер имени модуля
	//
	u8 module_len = (u8)(strlen (_module) + 1);

	//
	// Начальное значение размера блока данных переменной длины
	//
	u32 data_len = 1/*размер длины имени модуля*/ + module_len + 1/*размер длины списка инстансов*/;

	//
	// Список имён инстансов. Заполняется если контрольная сумма равна 0
	// и _peers_count > 0
	//
	const char* peers[_peers_count];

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
			data_len += 1/*размер длины имени инстанса*/ + (u8)strlen (peers[i]) + 1/*'\0'*/;
		}
	}
	else
	{
		data_len += _peers_count;
	}

	//
	// Распределяем необходимый объём памяти
	//
	struct ShardOp* sop = p0alloc (_pool, sizeof (struct ShardOp) + data_len);

	//
	// Заполняем заголовок
	//
	sop->ver       = 1;
	sop->type      = _type;
	sop->mode      = _mode;
	sop->prev_term = _prev_term;
	sop->scn       = _scn;
	sop->term      = _term;
	sop->sterm     = _sterm;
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
	if (_peers_count > 0)
	{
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
				*peer = (u8)strlen (peers[i]) + 1;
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
	}

	assert (sop_validate (sop_size (sop), sop));
	return sop;
}

struct ShardOp*
sop_dup (const struct ShardOp* _sop, u32 _peers_crc, struct palloc_pool* _pool)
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

		struct ShardOp* sop = p0alloc (_pool, sz);
		memcpy (sop, _sop, sz);

		return sop;
	}

	//
	// Тоже простой случай ретрансляции конфигурации из списка идентификаторов
	// в список имён
	//
	if ((_sop->peers_crc != 0) && (_peers_crc == 0))
		return sop_alloc (_sop->type, _sop->mode, _sop->prev_term, _sop->scn,
						  _sop->term, _sop->sterm, _sop->run_crc, _peers_crc,
						  /*имя модуля*/sop_module (_sop),
						  /*длина списка инстансов*/sop_peers_count (_sop),
						  /*список идентификаторов инстансов*/sop_peers (_sop),
						  _pool);

	//
	// Самый сложный случай преобразования из списка имён в список
	// идентификаторов
	//
	assert ((_sop->peers_crc == 0) && (_peers_crc != 0));

	//
	// Список идентификаторов
	//
	u8 peers[sop_peers_count (_sop)];

	//
	// Заполняем список идентификаторов, если они есть
	//
	if (sop_peers_count (_sop) > 0)
	{
		const u8* peer = sop_peers (_sop);
		for (u8 i = 0; i < sop_peers_count (_sop); ++i)
		{
			peers[i] = cfg_peer_id ((const char*)(1 + peer));
			assert (peers[i] != 0);

			peer += (1 + *peer);
		}
	}

	return sop_alloc (_sop->type, _sop->mode, _sop->prev_term, _sop->scn,
					  _sop->term, _sop->sterm, _sop->run_crc, _peers_crc,
					  /*имя модуля*/sop_module (_sop),
					  /*длина списка инстансов*/sop_peers_count (_sop),
					  /*новый список идентификаторов инстансов*/peers,
					  _pool);
}

struct ShardOp*
sop_validate (u32 _len, const void* _data)
{
	struct ShardOp* sop = NULL;
	@try
	{
		struct tbuf sop_data = TBUF (_data, _len, NULL);

		//
		// Читаем заголовок конфигурации
		//
		sop = read_bytes (&sop_data, sizeof (struct ShardOp));

		//
		// Валидируем размер дополнительных данных
		//
		if (sop->data_len != tbuf_len (&sop_data))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "expected data len:%"PRIu32", got data len:%i", sop->data_len, tbuf_len (&sop_data));

		//
		// Проверяем версию
		//
		if (sop->ver != 1)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad sop version:%"PRIu8, sop->ver);

		//
		// Проверяем тип шарда
		//
		if (sop->type != 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad shard type:%"PRIu8, sop->type);

		//
		// Проверяем тип синхронизации
		//
		if ((sop->mode != SHARD_MODE_POR) && (sop->mode != SHARD_MODE_RAFT))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad replication mode:%"PRIu8, sop->mode);

		//
		// Проверяем выборные периоды
		//
		if (sop->term < sop->prev_term)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "term(%"PRIu64") less than prev_term(%"PRIu64")", sop->term, sop->prev_term);
		if (sop->term == 0)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "term(%"PRIu64") is undefined", sop->term);
		if (sop->sterm < sop->term)
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "sterm(%"PRIu64") less than term(%"PRIu64")", sop->sterm, sop->term);

		//
		// Проверяем валидность контрольных сумм конфигураций инстансов
		//
		if ((sop->peers_crc != 0) && (sop->peers_crc != cfg_peers_crc ()))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "mismatch instance configuration, got:%"PRIu32", expect:%"PRIu32,
							  sop->peers_crc, cfg_peers_crc ());

		//
		// Проверяем имя модуля
		//
		{
			if (!read_cstring_u8 (&sop_data))
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "empty module name");
		}

		//
		// Количество инстансов в конфигурации
		//
		u8 peers_count = read_u8 (&sop_data);
		//
		// Проверяем инстансы
		//
		for (u8 i = 0; i < peers_count; ++i)
		{
			if (sop->peers_crc == 0)
			{
				//
				// Здесь проверяем только корректность сохранения имени инстанса в самой
				// конфигурации, но не его валидность в пределах текущей конфигурации
				// инстанса, так как конфигурация может быть устаревшей, но тем не менее
				// валидной
				//
				if (!read_cstring_u8 (&sop_data))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "empty peer name");
			}
			else
			{
				//
				// А вот если конфигурация задана во внутреннем формате, то она обязана
				// соответствовать текущей конфигурации инстанса
				//
				u8 peer = read_u8 (&sop_data);
				if (!cfg_peer_name (peer))
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "wrong peer id:%"PRIu8, peer);
			}
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s: sop invalid with reason[%"PRIu32": %s]: '%s'", __func__, e->code, errcode_desc (e->code), [e reason]);
		[e release];
		return NULL;
	}
	@catch (Error* e)
	{
		say_error ("%s: sop invalid with reason: '%s'", __func__, [e reason]);
		[e release];
		return NULL;
	}
	@catch (...)
	{
		say_error ("%s: %s", __func__, "unknown error");
		return NULL;
	}

	return sop;
}

u8
sop_module_sz (const struct ShardOp* _sop)
{
	assert (_sop);

	return *_sop->data;
}

const char*
sop_module (const struct ShardOp* _sop)
{
	assert (_sop);

	return (const char*)(_sop->data + 1);
}

u8
sop_peers_count (const struct ShardOp* _sop)
{
	assert (_sop);

	return *((const u8*)(_sop->data + 1 + _sop->data[0]));
}

const u8*
sop_peers (const struct ShardOp* _sop)
{
	assert (_sop);

	return (const u8*)(_sop->data + 1 + _sop->data[0] + 1);
}

size_t
sop_peers_size (const struct ShardOp* _sop)
{
	return (void*)_sop + sop_size (_sop) - (void*)sop_peers (_sop);
}

int
sop_peer_idx (const struct ShardOp* _sop, u8 _peer)
{
	assert (_sop);
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	//
	// Число идентификаторов имён инстансов, на которых размещён
	// шард
	//
	const u8 peers_count = sop_peers_count (_sop);

	//
	// Начало списка идентификаторов
	//
	const u8* peers = sop_peers (_sop);

	//
	// Ищем заданный идентификатор в списке
	//
	for (u8 i = 0; i < peers_count; ++i)
	{
		if (peers[i] == _peer)
			return (int)i;
	}

	return -1;
}

u8
sop_peer (const struct ShardOp* _sop, int _idx)
{
	assert (_sop);
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	//
	// Возвращаем первый идентификатор в списке инстансов, если
	// число инстансов больше нуля
	//
	if ((sop_peers_count (_sop) > 0) && (_idx >= 0) && (_idx < sop_peers_count (_sop)))
		return sop_peers (_sop)[_idx];

	return 0;
}

void
sop_swap_peers (struct ShardOp* _sop, int _i, int _j)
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
sop_is_local_by_peers (u8 _count, const u8* _peers)
{
	for (u8 i = 0; i < _count; ++i)
	{
		if (_peers[i] == cfg_hostname_id ())
			return true;
	}

	return false;
}

bool
sop_is_local (const struct ShardOp* _sop)
{
	assert (_sop);
	assert ((_sop->peers_crc != 0) && (_sop->peers_crc == cfg_peers_crc ()));

	return sop_is_local_by_peers (sop_peers_count (_sop), sop_peers (_sop));
}

void
write_cstring_u8 (struct tbuf* _b, const char* _s)
{
	int slen = _s ? (strlen (_s) + 1) : 0;
	if ((slen + 1) > UINT8_MAX)
		raise_fmt ("can't pack string '%s' len into u16", _s);

	write_u8 (_b, slen);
	if (slen > 0)
		tbuf_append (_b, _s, slen);
}

const char*
read_cstring_u8 (struct tbuf* _b)
{
	u8 slen = read_u8 (_b);
	if (slen == 0)
		return NULL;

	const char* s = read_bytes (_b, slen);
	if (s[slen - 1] != '\0')
		raise_fmt ("string '%.*s' is not '\\0' terminated", (int)slen, s);

	return s;
}

void
write_cstring_u16 (struct tbuf* _b, const char* _s)
{
	int slen = _s ? (strlen (_s) + 1) : 0;
	if ((slen + 1) > UINT16_MAX)
		raise_fmt ("can't pack string '%s' len into u16", _s);

	write_u16 (_b, slen);
	if (slen > 0)
		tbuf_append (_b, _s, slen);
}

const char*
read_cstring_u16 (struct tbuf* _b)
{
	u16 slen = read_u16 (_b);
	if (slen == 0)
		return NULL;

	const char* s = read_bytes (_b, slen);
	if (s[slen - 1] != '\0')
		raise_fmt ("string '%.*s' is not '\\0' terminated", (int)slen, s);

	return s;
}

const char*
shard_mode_a (u8 _mode)
{
	return (_mode == SHARD_MODE_RAFT) ? "RAFT" : "POR";
}

const char*
shard_role_a (u8 _role)
{
	if (_role == SHARD_ROLE_LEADER)
		return "LEADER";
	if (_role == SHARD_ROLE_CANDIDATE)
		return "CANDIDATE";
	return "FOLLOWER";
}

const char*
shard_state_a (i8 _state)
{
	if (_state == SHARD_STATE_VALID_D)
		return "VALID";
	if (_state == SHARD_STATE_INITIAL_D)
		return "INITIAL";
	if (_state == SHARD_STATE_LOCAL_SNAP_D)
		return "LOADING LOCAL SNAP";
	if (_state == SHARD_STATE_LOCAL_XLOG_D)
		return "LOADING LOCAL XLOG";
	if (_state == SHARD_STATE_REMOTE_SNAP_D)
		return "LOADING REMOTE SNAP";
	if (_state == SHARD_STATE_REMOTE_XLOG_D)
		return "LOADING REMOTE XLOG";
	if (_state == SHARD_STATE_INVALID_RUN_CRC_D)
		return "INVALID (RUN CRC)";
	if (_state == SHARD_STATE_INVALID_WLOG_MISMATCH_D)
		return "INVALID (WLOG MISMATCH)";
	if (_state == SHARD_STATE_INVALID_D)
		return "INVALID";
	return "UNKNOWN";
}

const char*
shard_availability_a (int _available)
{
	if (_available == SHARD_AVAILABILITY_YES)
		return "YES";

	if (_available == SHARD_AVAILABILITY_NO)
		return "NO";

	return "UNDEFINED";
}

/**
 * @brief Вывод данных записи в виде шестнадцатеричного дампа
 */
static void
hexdump (struct tbuf* _out, u16 _tag _unused_, struct tbuf* _data)
{
	int       len  = tbuf_len (_data);
	const u8* data = read_bytes (_data, len);

	tbuf_printf (_out, "[%s]", buf_to_hex (len, data, NULL));
}

/**
 * @brief Вывести значение заданного поля в десятичном формате
 */
static void
print_row_f32d (struct tbuf* _out, const char* _name, u32 _value)
{
	assert (_out);
	assert (_name);

	tbuf_append_lit (_out, _name);
	tbuf_printf (_out, "%d"PRIu32, _value);
}

/**
 * @brief Вывести значение заданного поля в шестнадцитиричном формате
 */
static void
print_row_f32x (struct tbuf* _out, const char* _name, u32 _value)
{
	assert (_out);
	assert (_name);

	tbuf_append_lit (_out, _name);
	tbuf_printf (_out, "0x%08"PRIx32, _value);
}

/**
 * @brief Вывести значение заданного поля
 */
static void
print_row_f64d (struct tbuf* _out, const char* _name, u64 _value)
{
	assert (_out);
	assert (_name);

	tbuf_append_lit (_out, _name);
	if (_value == 0)
		tbuf_append_lit (_out, "UN");
	else
		tbuf_putul (_out, _value);
}

void
print_row (struct tbuf* _out, const struct row_v14* _row,
		   const struct tnt_module** _module,
		   const struct tnt_module* _default_module)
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
	// Отделяем тип тэга
	//
	u16 tag_type = _row->tag&TAG_TYPE_MASK;

	//
	// Буфер для разбора блока данных
	//
	struct tbuf row_data = TBUF (_row->data, _row->len, NULL);

	//
	// Читаем из начала блока дополнительные поля @a (u64)prev_term и
	// @a (u64)term. Вне зависимости от того, печатается заголовок или
	// нет их надо убрать из блока данных
	//
	u64 prev_term = 0;
	u64 term      = 0;
	//
	// Поля @a prev_term и @a term могут содержаться только в записях журнала
	//
	if (tag_type == TAG_TYPE_XLOG)
	{
		switch (_row->tag)
		{
			//
			// Записи, которые не содержат @a prev_term и @a term даже если
			// сохранены в журнале
			//
			case shard_create|TAG_TYPE_XLOG:
			case shard_final|TAG_TYPE_XLOG:
			case snap_data|TAG_TYPE_XLOG:
			case shard_vote|TAG_TYPE_XLOG:
			case shard_commit|TAG_TYPE_XLOG:
				break;

			default:
				if (_row->shard_id != SHARD_ID_UNDEFINED)
				{
					prev_term = read_u64 (&row_data);
					term      = read_u64 (&row_data);
				}
				break;
		}
	}

	//
	// Если задан вывод заголовка
	//
	if (print_header == 1)
	{
		print_row_f32x (_out, "hcrc:", _row->head_crc);
		print_row_f32x (_out, " dcrc:", _row->data_crc);
		print_row_f64d (_out, " lsn:", _row->lsn);

		tbuf_append_lit (_out, " shard:");
		if (_row->shard_id == SHARD_ID_UNDEFINED)
			tbuf_append_lit (_out, "UN");
		else
			tbuf_putu (_out, _row->shard_id);

		print_row_f64d (_out, " scn:", _row->scn);
		print_row_f64d (_out, " ssn:", _row->ssn);
		print_row_f64d (_out, " prev_term:", prev_term);
		print_row_f64d (_out, " term:", term);

		tbuf_append_lit (_out, " tm:");
		tbuf_putl       (_out, _row->tm);
		tbuf_putc       (_out, '.');
		tbuf_putl       (_out, (long)((_row->tm - (long)_row->tm)*1000));

		tbuf_append_lit (_out, " tag:");
		tbuf_append_lit (_out, xlog_tag_to_a (_row->tag, NULL));

		print_row_f32d (_out, " len:", _row->len);

		tbuf_putc (_out, ' ');
	}

	//
	// Управляющие записи в журналах встречаться не должны!!! Но всё же печатаем
	// их для порядка, вдруг где-то ошибка и они встретятся
	//
	if (tag_type == TAG_TYPE_SYS)
	{
		tbuf_append_lit (_out, "aux:");
		hexdump (_out, _row->tag, &row_data);
		return;
	}

	//
	// Выводим содержимое записи в журнале в зависимости от тэга
	//
	switch (_row->tag)
	{
		case snap_initial|TAG_TYPE_SNAP:
			if (tbuf_len (&row_data) == sizeof (u8))
				tbuf_printf (_out, "ver:%"PRIu8, read_u8 (&row_data));
			else
				tbuf_printf (_out, "unknow format");

			break;

		case run_crc|TAG_TYPE_XLOG:
			if (tbuf_len (&row_data) == (sizeof (u64) + 2*sizeof (u32)))
			{
				u64 ssn = read_u64 (&row_data);
				u32 log = read_u32 (&row_data);
				u32 mod = read_u32 (&row_data);

				tbuf_printf (_out, "ssn:%"PRIu64" run_crc:0x%08"PRIx32" run_crc_mod:0x%08"PRIx32, ssn, log, mod);
			}
			else
			{
				tbuf_append_lit (_out, "ssn:!!!INVALID!!! run_crc:!!!INVALID!!!");
			}
			break;

		case shard_create|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_XLOG:
		case shard_alter|TAG_TYPE_XLOG:
		{
			struct ShardOp* sop = sop_validate (tbuf_len (&row_data), row_data.ptr);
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
				tbuf_printf (_out, "ver:%"PRIu8" type:%"PRIu8, sop->ver, sop->type);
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

				print_row_f64d (_out, " scn:", sop->scn);
				print_row_f64d (_out, " prev_term:", sop->prev_term);
				print_row_f64d (_out, " term:", sop->term);
				print_row_f64d (_out, " sterm:", sop->sterm);
				tbuf_printf (_out, " run_crc:0x%08"PRIx32, sop->run_crc);

				assert (sop->peers_crc == 0);
				tbuf_printf (_out, " peers_crc:0x%08"PRIx32, sop->peers_crc);

				//
				// Данные конфигурации переменной длины
				//
				struct tbuf sop_data = TBUF (sop->data, sop->data_len, NULL);

				//
				// Модуль
				//
				const char* module_name = read_cstring_u8 (&sop_data);
				tbuf_printf (_out, " module:%s", module_name);
				if (_module)
					*_module = module (module_name);

				//
				// Список инстансов
				//
				u8 peers_count = read_u8 (&sop_data);
				tbuf_append_lit (_out, " peers:[");
				for (u8 i = 0; i < peers_count; ++i)
				{
					const char* peer = read_cstring_u8 (&sop_data);
					if (i != 0)
						tbuf_append_lit (_out, ", ");
					tbuf_printf (_out, "'%s'", peer ? peer : "!!!INVALID!!!");
				}
				tbuf_append_lit (_out, "]");
			}

			break;
		}

		case snap_data|TAG_TYPE_XLOG:
			tbuf_append_lit (_out, "[");
			if (_module && *_module && (*_module)->print_row)
				(*_module)->print_row (_out, read_u16 (&row_data), &row_data);
			else if (_default_module && _default_module->print_row)
				_default_module->print_row (_out, read_u16 (&row_data), &row_data);
			else
				hexdump (_out, _row->tag, &row_data);
			tbuf_append_lit (_out, "]");
			break;

		case shard_vote|TAG_TYPE_XLOG:
		{
			//
			// При передаче параметров через ... порядок из вычисления не
			// определён, поэтому сначала загружаем данные из буфера, а уже
			// затем передаём их в printf
			//
			u64         term = read_u64 (&row_data);
			const char* vote = read_cstring_u8 (&row_data);
			tbuf_printf (_out, "term:%"PRIu64", vote:%s", term, vote);
			break;
		}

		case shard_commit|TAG_TYPE_XLOG:
		{
			u64 ssn = read_u64 (&row_data);
			tbuf_printf (_out, "ssn:%"PRIu64, ssn);
			break;
		}

		case snap_final|TAG_TYPE_SNAP:
		case shard_final|TAG_TYPE_SNAP:
		case shard_final|TAG_TYPE_XLOG:
		case nop|TAG_TYPE_XLOG:
			hexdump (_out, _row->tag, &row_data);
			break;

		//
		// Тэги snap_data|TAG_TYPE_SNAP, wlog_data, tlv и tag >= user_tag
		// обрабатываются здесь, так как только модуль знает, что там находится
		//
		default:
			if (_module && *_module && (*_module)->print_row)
				(*_module)->print_row (_out, _row->tag, &row_data);
			else if (_default_module && _default_module->print_row)
				_default_module->print_row (_out, _row->tag, &row_data);
			else
				hexdump (_out, _row->tag, &row_data);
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
read_log (const char* _filename, u16 _sid, const struct tnt_module* _default_module)
{
	//
	// Заголовок файла
	//
	struct wlog_state* wstate = palloc (fiber->pool, sizeof (*wstate));

	//
	// Список модулей для обработки записей шардов
	//
	const struct tnt_module** modules = p0alloc (fiber->pool, sizeof (struct tnt_module*)*MAX_SHARDS);

	//
	// Открываем заданный журнал для чтения просто по имени в синхронном
	// режиме и без ограничений на скорость обмена данными с диском
	//
	XLog* log = xlog_open_for_read (NULL, XLOG_MODE_SYNC, 0, _filename, wstate);
	if (!log)
	{
		say_syserror ("%s: unable open file:'%s'", __func__, _filename);
		return -1;
	}

	//
	// Выводим заголовок
	//
	fprintf (stdout, "HEADER BEGIN (lsn:%"PRIu64")\n", xlog_lsn (log));
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if ((wstate->scn[i] > 0) && ((_sid == SHARD_ID_UNDEFINED) || (i == _sid)))
			fprintf (stdout, "shard:%"PRIu16" scn:%"PRIu64"\n", i, wstate->scn[i]);
	}
	fprintf (stdout, "HEADER END\n\n");

	//
	// Регистрируем точку, начиная с которой удалим всю распределённую память
	// при завершении функции
	//
	palloc_register_cut_point (fiber->pool);

	//
	// Читаем все данные файла журнала
	//
	@try
	{
		int row_count = 0;
		const struct row_v14* row = NULL;
		while ((row = xlog_fetch_row (log)))
		{
			//
			// Фильтруем записи по шарду, если задано
			//
			if ((_sid == SHARD_ID_UNDEFINED) || (row->shard_id == _sid))
			{
				//
				// Печатаем строку в заданный буфер
				//
				struct tbuf out = TBUF (NULL, 0, fiber->pool);
				print_row (&out, row, &modules[row->shard_id], _default_module);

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
			}

			//
			// Каждые 1024 строки сбрасываем накопленную память и заново
			// регистрируем точку отсечки
			//
			if (++row_count > 1024)
			{
				palloc_cutoff (fiber->pool);
				palloc_register_cut_point (fiber->pool);
				row_count = 0;
			}
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s[%"PRIu16":%s]: %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];
	}
	@catch (Error* e)
	{
		say_warn ("%s:%s", __func__, e->reason);
		[e release];
	}
	@catch (...)
	{
		say_warn ("%s:%s", __func__, "unknown error");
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
		say_error ("%s: binary log '%s' wasn't correctly closed", __func__, _filename);
		return -1;
	}

	xlog_free (log);
	return 0;
}

/**
 * @brief Класс для печати записей из журнала на стандартный выход начиная
 *        от ближайшего снапшота и до заданной записи журнала
 */
@interface WLogPrint : Unknown<RecoverRow>
	{
		/**
		 * @brief @a lsn журнала, до которого читаются записи (включительно)
		 */
		u64 m_lsn;

		/**
		 * @brief Список модулей шардов
		 */
		const struct tnt_module* m_modules[MAX_SHARDS];
	}

	/**
	 * @brief Инициализация объекта печати журнала
	 */
	-(WLogPrint*) init_with_lsn:(u64)_lsn;

	/**
	 * @name Реализация методов протокола RecoveryRow
	 */
	/** @{*/
	-(const struct row_v14*) recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source;
	/** @}*/
@end

@implementation WLogPrint
-(WLogPrint*)
init_with_lsn:(u64)_lsn
{
	[super init];

	m_lsn = _lsn;
	memset (m_modules, 0, sizeof (m_modules));

	return self;
}

-(const struct row_v14*)
recover_row:(const struct row_v14*)_row source:(id<WLogReaderState>)_source
{
	(void)_source;

	//
	// При выходе за заданное ограничение при чтении журнала останавливаем
	// загрузку
	//
	if ((m_lsn < _row->lsn) && ((_row->tag&TAG_TYPE_MASK) == TAG_TYPE_XLOG))
		return NULL;

	//
	// Выводим запись в стандартный вывод
	//
	struct tbuf buf = TBUF (NULL, 0, fiber->pool);
	print_row (&buf, _row, &m_modules[_row->shard_id], NULL);
	puts (buf.ptr);

	return _row;
}
@end

int
read_log_to_lsn (u64 _lsn, u16 _sid)
{
	struct wlog_state wstate;
	memset (&wstate, 0, sizeof (wstate));
	if (_sid < MAX_SHARDS)
	{
		memset (wstate.scn, UINT8_MAX, sizeof (wstate.scn));
		wstate.scn[_sid] = 0;
	}
	WLogReaderLocal* reader = [[WLogReaderLocal alloc] init];
	[reader restart_with_wstate:&wstate];

	WLogPrint* printer = [[WLogPrint alloc] init_with_lsn:_lsn];
	[reader load:printer timeout:0];
	if ([reader state] == 0)
		say_info ("%s: lsn:%"PRIu64" not reached", __func__, _lsn);
	else if (([reader state]&WLOG_READER_STATE_ABORT) != 0)
		say_info ("%s: lsn:%"PRIu64" reached", __func__, _lsn);
	else
		say_error ("%s: unable to load records up to lsn:%"PRIu64, __func__, _lsn);

	[printer release];
	[reader release];
	return 0;
}

const struct sockaddr_in*
feeder_bind_addr (const struct octopus_cfg* _cfg, struct sockaddr_in* _buf)
{
	//
	// Локальный буфер
	//
	static struct sockaddr_in feeder;

	//
	// Куда будем распаковывать адрес - локально или в заданый буфер
	//
	struct sockaddr_in* buf = _buf ? _buf : &feeder;

	if (_cfg->wal_feeder_bind_addr && (*_cfg->wal_feeder_bind_addr != '\0'))
	{
		if (atosin (cfg.wal_feeder_bind_addr, buf) < 0)
		{
			say_error ("%s: can't parse cfg.wal_feeder_bind_addr '%s'",
						__func__, _cfg->wal_feeder_bind_addr);

			return NULL;
		}
	}

	return (buf->sin_family != AF_UNSPEC) ? buf : NULL;
}

const struct sockaddr_in*
wal_feeder_addr (const struct octopus_cfg* _cfg, struct sockaddr_in* _buf)
{
	//
	// Локальный буфер
	//
	static struct sockaddr_in sin;

	//
	// Куда будем распаковывать адрес - локально или в заданый буфер
	//
	struct sockaddr_in* buf = _buf ? _buf : &sin;

	//
	// Адрес не обязательно должен быть задан, в этом случае данный инстанс
	// будет запускаться в нормальном режиме с мультишардингом
	//
	if (!_cfg->wal_feeder_addr || (*_cfg->wal_feeder_addr == '\0'))
		return NULL;

	//
	// Преобразуем адрес
	//
	if (atosin (_cfg->wal_feeder_addr, buf) < 0)
	{
		say_error ("%s: can't parse _cfg->wal_feeder_addr '%s'", __func__,
				   _cfg->wal_feeder_addr);

		return NULL;
	}

	//
	// Должен быть задан конкретный порт и адрес
	//
	if ((buf->sin_addr.s_addr == INADDR_ANY) && (_buf->sin_port == 0))
	{
		say_error ("%s: _cfg->wal_feeder_addr '%s' must define address in full form",
				   __func__, _cfg->wal_feeder_addr);

		return NULL;
	}

	return buf;
}

const struct sockaddr_in*
peer_addr_of_cfg (const struct octopus_cfg* _cfg, const char* _name, enum PortType _ptype)
{
	static struct sockaddr_in sin;

	//
	// Если имя не задано, то и адреса нет
	//
	if (!_name)
		return NULL;

	//
	// Специальное имя для соединения с feeder'ом другого инстанса в режиме
	// remote hot sandby
	//
	if (strcmp (_name, "[[cfg.wal_feeder_addr]]") == 0)
	{
		assert (_ptype == PORT_FEEDER);
		return wal_feeder_addr (_cfg, &sin);
	}

	//
	// Ищем конфигурацию заданного инстанса
	//
	const struct octopus_cfg_peer* c = cfg_peer_by_name_of_cfg (_cfg, _name);
	if (c)
	{
		//
		// Если не удалось преобразовать строковое представление в адрес
		//
		if (atosin (c->addr, &sin) < 0)
		{
			say_error ("%s: can't parse address '%s' of '%s'", __func__, c->addr, _name);
			return NULL;
		}

		//
		// Если задано соединение с feeder'ом
		//
		if (_ptype == PORT_FEEDER)
		{
			//
			// Если порт feeder'а для конкретного инстанса явно задан в конфигурации
			//
			if (c->feeder_port > 0)
			{
				//
				// Проверяем, что он не совпадает с портом для выполнения
				// iproto-запросов
				//
				in_port_t feeder_port = htons ((u16)c->feeder_port);
				if (sin.sin_port == feeder_port)
				{
					say_error ("%s: FEEDER port can't be equal to PRIMARY port of '%s'",
							   __func__, _name);
					return NULL;
				}

				//
				// Подменяем порт
				//
				sin.sin_port = feeder_port;
				return &sin;
			}

			//
			// Иначе используем адрес, на котором забинден наш собственный feeder
			//
			const struct sockaddr_in* feeder = feeder_bind_addr (_cfg, NULL);
			//
			// Если он определён, то используем его в качестве порта соединения
			//
			if (feeder)
			{
				sin.sin_port = feeder->sin_port;
				return &sin;
			}

			return NULL;
		}

		//
		// Здесь должен быть задан конкретный порт и адрес
		//
		if ((sin.sin_family != AF_UNSPEC) && (sin.sin_addr.s_addr != INADDR_ANY) && (sin.sin_port > 0))
			return &sin;
	}

	return NULL;
}

const struct sockaddr_in*
peer_addr (const char* _name, enum PortType _ptype)
{
	return peer_addr_of_cfg (&cfg, _name, _ptype);
}

bool
peer_addr_eq (const struct sockaddr_in* _addr, u8 _peer, enum PortType _ptype)
{
	assert (_addr);
	assert (_peer > 0);

	const struct sockaddr_in* new_addr = peer_addr (cfg_peer_name (_peer), _ptype);

	return new_addr && (memcmp (_addr, new_addr, sizeof (*_addr)) == 0);
}

struct iproto_egress*
remote_add_peer_primary (const struct sockaddr_in* _daddr)
{
	//
	// Если адрес не задан, то и подключаться не к чему
	//
	if (!_daddr)
		return NULL;

	//
	// Инициализируем статический контекст для управления памятью. Он
	// должен существовать всё время, пока существуют соединения, так
	// что его нельзя распределять на стеке
	//
	static struct netmsg_pool_ctx ctx = { .pool = NULL };
	if (!ctx.pool)
		netmsg_pool_ctx_init (&ctx, "log_io_pool_ctx", 64*1024);

	//
	// Удаляем пул памяти и аллоцируем новый, если лимит исчерпан. Это
	// безопасно, так как для пула просто делается unref и распределяется
	// новый, в котором будет аллоцироваться новая память. Старая будет
	// почищена, когда все все ссылки на него будет удалены
	//
	// FIXME: не самое лучшее место, так как если долго нет реконнектов,
	//        то и память чиститься не будет. А при нормальной работе
	//        отсутствие реконнектов это обычная ситуация
	//
	netmsg_pool_ctx_gc (&ctx);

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
