/**
 * @file
 * @brief Реализация протокола <XLogReader> для локальной и удалённой загрузки
 *        снапшотов и журналов
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <netinet/in.h>
#include <netinet/tcp.h>

#include <third_party/crc32.h>

#include <util.h>
#include <palloc.h>
#include <say.h>
#include <pickle.h>
#include <iproto.h>

#include "log_io_reader.h"

@implementation XLogReader
/**
 * @brief Функция трека загружаемых записей
 */
static void
reader_set (XLogReader* _self, u64 _lsn, u64 _scn, u64 _ssn, u16 _tag, u16 _sid)
{
	assert (_self);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	_self->m_lsn = _lsn;
	_self->m_ssn = _ssn;
	_self->m_tag = _tag;

	//
	// Для того, чтобы можно было использовать данный массив и для трека
	// записей и для фильтрации блокируем "откаты" @a scn в данном массиве
	//
	if ((_sid < MAX_SHARDS) && (_self->m_scns[_sid] < _scn))
		_self->m_scns[_sid] = _scn;
}

/**
 * @brief Задание параметров фильтрации записей
 */
static void
reader_fp_set (XLogReader* _self, u64 _lsn, u64 _ssn, u16 _sid)
{
	assert (_self);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	_self->m_fp_lsn = _lsn;
	_self->m_fp_ssn = _ssn;
	_self->m_fp_sid = _sid;
}

static inline u64
reader_lsn (XLogReader* _self)
{
	assert (_self);

	return _self->m_lsn;
}

static inline u64
reader_scn (XLogReader* _self, u16 _sid)
{
	assert (_self);
	assert (_sid < MAX_SHARDS);

	return _self->m_scns[_sid];
}

static inline u64
reader_ssn (XLogReader* _self)
{
	assert (_self);

	return _self->m_ssn;
}

static inline u16
reader_tag (XLogReader* _self)
{
	assert (_self);

	return _self->m_tag;
}

static inline u64
reader_fp_lsn (XLogReader* _self)
{
	assert (_self);

	return _self->m_fp_lsn;
}

static inline u64
reader_fp_ssn (XLogReader* _self)
{
	assert (_self);

	return _self->m_fp_ssn;
}

static inline u16
reader_fp_sid (XLogReader* _self)
{
	assert (_self);

	return _self->m_fp_sid;
}

/**
 * @brief Текущий список @a scn шардов
 */
static inline u64*
reader_scns (XLogReader* _self)
{
	assert (_self);

	return _self->m_scns;
}

/**
 * @brief Скопировать текущие значения @a scn шардов в заданный массив
 */
static inline void
reader_scns_copy (XLogReader* _self, u64* _scns)
{
	assert (_self);
	assert (_scns);

	memcpy (_scns, _self->m_scns, sizeof (_self->m_scns));
}

/**
 * @brief Текущее состояние загрузчика
 */
static inline u16
reader_state (XLogReader* _self)
{
	assert (_self);

	return _self->m_state;
}

/**
 * @brief Установить новое состояние загрузчика
 */
static inline u16
reader_state_set (XLogReader* _self, u16 _state)
{
	assert (_self);

	u16 state = _self->m_state;
	_self->m_state = _state;
	return state;
}

/**
 * @brief Добавить заданный набор флагов к состоянию загрузчика
 */
static inline u16
reader_state_add (XLogReader* _self, u16 _add)
{
	assert (_self);

	u16 state = _self->m_state;
	_self->m_state |= _add;
	return state;
}

/**
 * @brief Начало загрузки данных
 */
static void
reader_load_begin (XLogReader* _self)
{
	assert (_self);

	//
	// Захватываем ссылку на загрузчик
	//
	[_self retain];

	//
	// Сбрасываем все ранее установленные флаги, каждая загрузка
	// начинается с "чистого листа"
	//
	reader_state_set (_self, 0);

	//
	// Вызываем специфичную для загрузчика настройку начала чтения
	// данных
	//
	[_self load_begin];
}

/**
 * @brief Завершение загрузки данных
 *
 * После вызова данной функции @a _self должен считаться невалидным и
 * к нему не должно быть обращений.
 */
static void
reader_load_done (XLogReader* _self)
{
	assert (_self);

	//
	// Вызываем специфичную для загрузчика очистку ресурсов, захваченных
	// при чтении данных
	//
	[_self load_done];

	//
	// Освобождаем ранее захваченную ссылку на загрузчик
	//
	[_self release];
}

/**
 * @brief Универсальная реализация функции local/remote load:timeout:
 *
 * @return @a lsn последней загруженной и обработанной записи. Если ошибка,
 *         таймаут или нас явно прервали, то 0
 *
 * Данная функция может применяться к одному и тому же @a _reader любое число
 * раз, так как @a _reader помнит своё состояние.
 */
static bool
reader_load (XLogReader* _self, id<RecoverRow> _recovr, ev_tstamp _timeout)
{
	assert (_self);
	assert (_recovr);
	assert (_timeout >= 0);

	//
	// Если при инициализации/работе загрузчика возникла неустранимая ошибка, то
	// ничего не делаем, просто выходим
	//
	if (reader_state (_self)&XLOG_READER_STATE_FAIL)
	{
		say_error ("%s: %s reader is not ready (state:%"PRIu16")", __func__,
				   ([_self source] == SHARD_ROW_LOCAL) ? "local" : "remote", reader_state (_self));
		return false;
	}

	//
	// Счётчик обработанных записей для периодического сброса использованной
	// памяти, чтобы она полностью не забивалась, так как данных может быть
	// очень много
	//
	int row_count = 0;

	//
	// Начинаем загрузку данных
	//
	reader_load_begin (_self);

	//
	// Пока не получена запись с тэгом wlog_cut|TAG_SYS
	//
	const struct row_v14* row = NULL;
	while (!row || (row->tag != (wlog_cut|TAG_SYS)))
	{
		//
		// Каждый раз проверяем статус, так как он мог измениться в процессе
		// загрузки и обработки записей
		//
		if (reader_state (_self) != 0)
		{
			reader_load_done (_self);
			return false;
		}

		//
		// Загружаем очередную порцию данных пока нас не прервут явно или по
		// таймауту (если он задан). Если нас прервали, то мы должны выйти
		//
		// Если _timeout равен 0, то прерывания по таймауту не будет, будем
		// ждать, пока нас явно не прервут или не получим данные
		//
		if ([_self recv:_timeout] == 0)
		{
			reader_load_done (_self);
			return false;
		}

		//
		// Для всех загруженных в буфер данных пока всё в порядке
		//
		// Сначала получаем запись, а уже затем проверяем статус, так как статус
		// может поменяться в процессе получения записи
		//
		while ((row = [_self fetch]) && (reader_state (_self) == 0))
		{
			//
			// Если пришло сообщение, что записей пока больше нет, то прерываем
			// загрузку. На обработку в @a _recovr эту запись не отправляем, так
			// как это может привести к финализации состояния шарда
			//
			// Трэчить записи TAG_SYS не нужно, они идут помимо счётчиков
			//
			// @warning Сам XLogReader при загрузке не рассылает сообщения
			//          wlog_cut|TAG_SYS подключённому к нему @a _recovery, а просто
			//          завершает загрузку с возвратом true или false, что даёт
			//          возможность тому, кто запустил загрузку, отличить ошибку
			//          загрузки от завершения по wlog_cut|TAG_SYS и реализовать
			//          собственную стратегию рассылки управляющих сообщений
			//
			if (row->tag == (wlog_cut|TAG_SYS))
				break;

			//
			// Если пришёл keepalive, то его просто пропускаем. Трэчить записи
			// TAG_SYS не нужно, они идут помимо счётчиков
			//
			// FIXME: здесь возникает проблема, если данных нет, но периодически
			//        приходят nop|TAG_SYS (например от feeder'а), то ожидание
			//        новых данных никогда не завершиться, так как recv всегда
			//        будет завершаться с ненулевым результатом по получению
			//        nop|TAG_SYS и переходить к ожиданию снова и снова
			//
			if (row->tag == (nop|TAG_SYS))
				continue;

			//
			// Тип тэга
			//
			u16 tag_type = row->tag&TAG_TYPE_MASK;

			//
			// Для неуправляющих записей фильтруем записи по разным критериям и
			// обеспечиваем трек загрузки
			//
			// По идее всё это должен сделать XLogReaderLocal. XLogReaderRemote
			// должен уже получить "чистые" данные. Однако поскольку этот код
			// для них общий, то и алгоритм получается общий, для XLogReaderRemote
			// он не должен мешать
			//
			// Здесь должны остаться только записи из снапшота/журнала
			//
			assert (tag_type != TAG_SYS);
			{
				//
				// Запоминаем параметры последней загруженной записи. Это нужно
				// сделать до фильтрации и обработки, так как нам нужен трек
				// загрузки всех записей снапшота/журнала без учёта фильтра и
				// результата обработки, чтобы корректно переключаться между
				// снапшотом и файлами журнала
				//
				// @a scn здесь не поменяется, если он был больше или равен @a scn
				// записи, а если поменяется, то нам это и нужно, чтобы корректно
				// переключиться со снапшота на журнал, так что меняем смело
				//
				reader_set (_self, row->lsn, row->scn, row->ssn, row->tag, row->shard_id);

				//
				// Для журнала фильтруем записи по заданному @a lsn, чтобы
				// промотать журнал до нужной записи не передавая записи не
				// подходящие записи на обработку. Поскольку трек записей по
				// @a lsn отделён от фильтра, то даже в случае фильтрации записей
				// переключение между файлами журнала будет работать корректно
				//
				// Для снапшота этот код использовать нельзя, так как там у всех
				// записей @a lsn равны и этот код выкинет все записи снапшота,
				// кроме первой
				//
				// Записей с row->lsn == 0 в снапшоте и журнале быть не должно,
				// так что если фильтр сброшен, то он будет пропускать все записи
				//
				if ((tag_type == TAG_WLOG) && (row->lsn <= reader_fp_lsn (_self)))
					continue;

				//
				// Фильтруем записи шарда по @a scn
				//
				// Поскольку при переключении со снапшота на файл журнала может
				// произойти откат @a scn, то мы такие записи должны пропустить.
				// То же самое по записям снапшота, если задан их пропуск по
				// @a scn
				//
				if ((row->shard_id != SHARD_ID_UNDEFINED) && (row->scn < reader_scn (_self, row->shard_id)))
					continue;

				//
				// Для снапшота дополнительно фильтруем по @ ssn, так как @a lsn
				// у них одинаков, а @a ssn монотонно увеличивается, то это так
				// же отсечёт ровно нужные нам записи
				//
				// Записей с @a row->ssn == 0 быть не должно, так что если фильтр
				// сброшен, то он будет пропускать все записи
				//
				if ((tag_type == TAG_SNAP) && (row->ssn <= reader_fp_ssn (_self)))
					continue;
			}

			//
			// Если это запись nop|TAG_WLOG не относящаяся ни к одному шарду, то
			// её молча пропускаем
			//
			if ((row->tag == (nop|TAG_WLOG)) && (row->shard_id == SHARD_ID_UNDEFINED))
				continue;

			//
			// Передаём запись для обработки с фильтрацией по шарду и проверкой
			// результата
			//
			// Если при обработке записи возникнет ошибка, то сообщение о ней
			// должен вывести сам обработчик, так как здесь не известно, в чём
			// она заключается и ошибка ли это вообще
			//
			// Фильтрация по шарду понадобится, когда с помощью этого загрузчика
			// будет грузить локальные данные feeder для отдачи клиенту. Ему
			// можно будет просто поставить данный фильтр и не заморачиваться
			// с фильтрацией самому
			//
			// @note Это одно из мест, где удобно, что неопределённый шард у нас
			//       не совпадает с нулевым. Не надо дополнительно проверять тэги
			//
			if ((row->shard_id == SHARD_ID_UNDEFINED) ||
					(reader_fp_sid (_self) == SHARD_ID_UNDEFINED) ||
					(row->shard_id == reader_fp_sid (_self)))
			{
				if (![_recovr recover_row:row source:_self])
				{
					reader_state_add (_self, XLOG_READER_STATE_ABORT);
					reader_load_done (_self);
					return false;
				}
			}

			//
			// Каждые 1k реальных записей чистим использованную память
			//
			// Чистим именно с помощью fiber_gc, так как она позволяет регистрировать
			// специальные обработчики памяти, которые переносят данные из пула,
			// память в котором будет полностью сброшена - в новый пул. Это позволяет
			// "выживать" буферам загрузки данных, которые не полностью обработаны.
			//
			if ((++row_count%1024) == 0)
				fiber_gc ();

			//
			// Каждые 1M записей выводим в лог информацию о загрузке
			//
			// FIXME: Поскольку мы сейчас не записываем в начало снапшота общее
			//        количество записей, то процентовку не выводим
			//
			if ((row_count%(1*1024*1024)) == 0)
				say_info ("%.1fM rows recovered", (double)row_count/(1*1024*1024));
		}
	}

	//
	// Завершился очередной блок данных
	//
	reader_load_done (_self);
	return true;
}

-(XLogReader*)
init
{
	[super init];

	m_lsn = 0;
	m_ssn = 0;
	m_tag = TAG_INVALID;

	memset (m_scns, 0, sizeof (m_scns));

	m_fp_lsn = 0;
	m_fp_ssn = 0;
	m_fp_sid = SHARD_ID_UNDEFINED;

	m_state = 0;

	return self;
}

-(id)
free
{
	return [super free];
}

-(void)
load_begin
{}

-(void)
load_done
{}

-(size_t)
recv:(ev_tstamp)_timeout
{
	(void)_timeout;

	panic ("must be reimplemented in subclass");
	return 0;
}

-(const struct row_v14*)
fetch
{
	panic ("must be reimplemented in subclass");
	return NULL;
}

-(int)
source
{
	panic ("must be reimplemented in subclass");
	return -1;
}

-(u16)
state
{
	return reader_state (self);
}

-(u16)
stateAdd:(u16)_f
{
	return reader_state_add (self, _f);
}

-(u64)
wstate:(struct wlog_state*)_wstate
{
	if (!_wstate)
		return reader_lsn (self);

	_wstate->lsn = reader_lsn (self);
	reader_scns_copy (self, _wstate->scns);
	return _wstate->lsn;
}

-(bool)
load:(id<RecoverRow>)_recovr timeout:(ev_tstamp)_timeout
{
	return reader_load (self, _recovr, _timeout);
}
@end

@implementation XLogReaderLocal
/**
 * @brief Закрыть @a m_xlog и сбросить соответствующую переменную
 */
static inline void
reader_local_xlog_close (XLogReaderLocal* _self)
{
	assert (_self);

	xlog_free (_self->m_xlog);
	_self->m_xlog = nil;
}

/**
 * @brief Проверка на "дырки" в последовательности записей в локальном
 *        снапшоте/журнале
 */
static inline void
reader_local_gap (XLogReaderLocal* _self, struct row_v14* _row)
{
	if (_row && cfg.panic_on_lsn_gap)
	{
		u16 tag_type = _row->tag&TAG_TYPE_MASK;
		u64 lsn      = reader_lsn (_self);

		if (lsn > 0)
		{
			if (tag_type == TAG_WLOG)
			{
				//
				// Проверяем @a lsn только для последовательности записей в журнале.
				// При переходе со снапшота на журнал @a lsn может иметь "откат"
				//
				if (((reader_tag (_self)&TAG_TYPE_MASK) == TAG_WLOG) && (_row->lsn > (lsn + 1)))
					panic ("%s: wlog gap in lsn found %"PRIu64" -> %"PRIu64, __func__, lsn, _row->lsn);
			}

			if (tag_type == TAG_SNAP)
			{
				//
				// Проверку делаем только для последовательности записей в снапшоте
				//
				if ((reader_tag (_self)&TAG_TYPE_MASK) == TAG_SNAP)
				{
					if (_row->lsn != reader_lsn (_self))
						panic ("%s: snap gap in lsn found %"PRIu64" -> %"PRIu64, __func__, lsn, _row->lsn);

					u64 ssn = reader_ssn (_self);
					if ((ssn > 0) && (_row->ssn > (ssn + 1)))
						panic ("%s: snap gap in ssn found %"PRIu64" -> %"PRIu64, __func__, ssn, _row->ssn);
				}
			}
		}
	}
}

/**
 * @brief Размер закэшированных данных
 */
static inline size_t
reader_local_cache_size (XLogReaderLocal* _self)
{
	assert (_self);

	return _self->m_row_cache ? sizeof (*_self->m_row_cache) + _self->m_row_cache->len : 0;
}

/**
 * @brief Обратный вызов при появлении данных в файле
 *
 * Просто настраивает асинхронную передачу управления заданной нити и выходит.
 */
static void
reader_local_xlog_follow_cb (ev_stat* _stat, int _revents _unused_)
{
	assert (_stat && _stat->data);

	fiber_wake ((Fiber*)_stat->data, _stat);
}

-(XLogReaderLocal*)
init_snap_with_lsn:(u64)_lsn shard:(u16)_sid ssn:(u64)_ssn
{
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));
	assert (((_lsn == 0) && (_ssn == 0)) || (_lsn > 0));

	[super init];

	m_xlog         = nil;
	m_row_cache    = NULL;
	m_wlog_cut_lsn = 0;

	//
	// Если задана загрузка начиная с наиболее свежего снапшота
	// то находим его @a _lsn
	//
	if (_lsn == 0)
		_lsn = xdir_greatest_lsn (g_snap_dir);

	//
	// Если снапшота нет, то ничего не открываем
	//
	if (_lsn == 0)
	{
		reader_state_add (self, XLOG_READER_STATE_FAIL);
		return self;
	}

	//
	// Если задана загрузка определённого снапшота с определённой позиции, то
	// просто его открываем. Фильтровать будет reader_load
	//
	// При загрузке данных всегда учитываем ограничения на скорость обмена
	// данными с диском
	//
	m_xlog = xdir_open_for_read (g_snap_dir, cfg.xlog_io_rate_limit, _lsn, NULL);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_SNAP));
	assert (!m_xlog || (xlog_lsn (m_xlog) <= _lsn));

	//
	// Если начальный файл открыть не удалось, то загрузчик работать не может
	//
	if (!m_xlog)
	{
		say_error ("%s: can't open snap with lsn:%"PRIu64, __func__, _lsn);
		reader_state_add (self, XLOG_READER_STATE_FAIL);
		return self;
	}

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи c
	// указанием, что грузим данные начиная со снапшота (TAG_INVALID)
	//
	reader_set (self, _lsn, 0, 0, TAG_INVALID, SHARD_ID_UNDEFINED);

	//
	// Задаём фильтр только по @a _ssn и @a _sid, так как в случае загрузки
	// снапшота нам нужны все данные
	//
	reader_fp_set (self, 0, _ssn, _sid);

	return self;
}

-(XLogReaderLocal*)
init_snap_with_lsn:(u64)_lsn shard:(u16)_sid
{
	if (_lsn > 0)
		_lsn = xdir_find_with_lsn (g_snap_dir, _lsn);

	return [self init_snap_with_lsn:_lsn shard:_sid ssn:0];
}

-(XLogReaderLocal*)
init_wlog_with_lsn:(u64)_lsn shard:(u16)_sid
{
	assert (_lsn > 0);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	[super init];

	m_xlog         = nil;
	m_row_cache    = NULL;
	m_wlog_cut_lsn = 0;

	//
	// Открываем файл журнала который может содержать запись с @a lsn на
	// единицу больше заданного (то есть следующую за заданной запись)
	//
	// Здесь файла журнала может не быть (например мы стартуем только с
	// файла снапшота и файлов журнала ещё нет)
	//
	// При загрузке данных всегда учитываем ограничения на скорость обмена
	// данными с диском
	//
	m_xlog = xdir_open_for_read (g_wlog_dir, cfg.xlog_io_rate_limit, xdir_find_with_lsn (g_wlog_dir, _lsn + 1), NULL);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_WLOG));

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, _lsn, 0, 0, TAG_WLOG, SHARD_ID_UNDEFINED);

	//
	// Задаём дополнительный фильтр только по @a _lsn и по @a _sid, так как нам
	// на самом деле могут оказаться нужны записи не с самого начала файла журнала
	//
	reader_fp_set (self, _lsn, 0, _sid);

	return self;
}

-(XLogReaderLocal*)
init_wlog_with_scn:(u64)_scn shard:(u16)_sid
{
	assert (_scn > 0);
	assert (_sid < MAX_SHARDS);

	[super init];

	m_xlog         = nil;
	m_row_cache    = NULL;
	m_wlog_cut_lsn = 0;

	//
	// Открываем файл журнала, начиная с которого в журнале могут содержаться
	// записи, переводящие заданный шард из заданного состояния в другие
	// состояния
	//
	// При загрузке данных всегда учитываем ограничения на скорость обмена
	// данными с диском
	//
	m_xlog = xdir_find_with_scn (g_wlog_dir, cfg.xlog_io_rate_limit, _sid, _scn, 0);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_WLOG));

	//
	// Если начальный файл открыть не удалось, то загрузчик работать не может
	// так как грузить нечего
	//
	if (!m_xlog)
	{
		say_error ("%s: can't open xlog with scn:%"PRIu64, __func__, _scn);
		reader_state_add (self, XLOG_READER_STATE_FAIL);
		return self;
	}

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, xlog_lsn (m_xlog) - 1, _scn, 0, TAG_WLOG, _sid);

	//
	// Задаём дополнительный фильтр только по @a _sid, всё остальное сделает
	// задание @a _scn в предыдущем вызове
	//
	reader_fp_set (self, 0, 0, _sid);

	return self;
}

-(XLogReaderLocal*)
init_wlog_with_scns:(u64*)_scns
{
	assert (_scns);

	[super init];

	m_xlog         = nil;
	m_row_cache    = NULL;
	m_wlog_cut_lsn = 0;

	//
	// Открываем файл журнала, начиная с которого в журнале могут содержаться
	// записи, переводящие шарды из заданных состояний в другие состояния
	//
	// При загрузке данных всегда учитываем ограничения на скорость обмена
	// данными с диском
	//
	m_xlog = xdir_find_with_scns (g_wlog_dir, cfg.xlog_io_rate_limit, _scns, 0);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_WLOG));

	//
	// Если начальный файл журнала открыть не удалось, то загрузчик работать
	// не может так как грузить нечего
	//
	if (!m_xlog)
	{
		say_error ("%s: can't open xlog with given scns", __func__);
		reader_state_add (self, XLOG_READER_STATE_FAIL);
		return self;
	}

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, xlog_lsn (m_xlog) - 1, 0, 0, TAG_WLOG, SHARD_ID_UNDEFINED);
	//
	// Устанавливаем начальные значения @a scn для всех шардов
	//
	memcpy (reader_scns (self), _scns, sizeof (u64)*MAX_SHARDS);

	return self;
}

-(id)
free
{
	reader_local_xlog_close (self);

	return [super free];
}

-(size_t)
recv:(ev_tstamp)_timeout
{
	//
	// Паниковать в данном методе нельзя, так как feeder, который будет
	// использовать для чтения локальных данных этот класс, должен отправить
	// что-то вразумительное клиенту, а не просто свалиться
	//

	//
	// Если у нас открыт файл снапшота/журнала и ранее прочитанные данные
	// полностью забраны на обработку, то пытаемся загрузить новую запись
	//
	if (m_xlog && !m_row_cache)
		m_row_cache = xlog_fetch_row (m_xlog);

	//
	// Если есть запись в кэше, то сообщаем, что её можно забрать для обработки
	//
	if (m_row_cache)
	{
		//
		// Каждые 1024 записи указываем ОС, что начальный участок файла больше
		// не нужен и его можно выбросить из памяти
		//
		if (cfg.xlog_fadvise_dont_need && (xlog_rows (m_xlog)%1024 == 0))
			xlog_fadvise_dont_need (m_xlog);

		return reader_local_cache_size (self);
	}

	//
	// При чтении записи из файла журнала нас могли прервать на ожидании
	// при ограничении скорости ввода/вывода и тогда xlog_fetch_row так
	// же вернёт NULL, поэтому проверяем, что нить не прервана
	//
	if (fiber_is_cancelled (fiber))
	{
		reader_state_add (self, XLOG_READER_STATE_ABORT);
		return 0;
	}

	//
	// @a lsn снапшота/журнала. Для снапшота здесь - всегда 0, так как сначала
	// будем проверять полное отсутствие файлов журнала
	//
	u64 xlsn = 0;
	if (m_xlog && (xlog_filetype (m_xlog) == TAG_WLOG))
		xlsn = xlog_lsn (m_xlog);

	//
	// Максимальный @a lsn журнала в каталоге. Может быть равен 0, если ни
	// одного журнала нет
	//
	// Ресканировать каталог надо каждый раз, так как пока обрабатывали запись
	// из последнего журнала он мог перестать быть последним, а если из снапшота,
	// то мог появиться журнал
	//
	// Это достаточно эффективно, так как ресканирование идёт один раз на один
	// файл, а не на каждую запись
	//
	u64 glsn = xdir_greatest_lsn (g_wlog_dir);

	//
	// Проверяем, что закончились записи в последнем файле журнала, или в
	// снапшоте и файлов журналов вообще нет
	//
	// Если мы читали записи из снапшота и есть хоть один файл журнала, то
	// данная проверка даст false и мы перейдём к отдельной обработке отсутствия
	// записей в файле снапшота при наличии файлов журнала без рассылки
	// wlog_cut|TAG_SYS
	//
	// Поскольку к завершению записей в файле снапшота при отсутствии файлов
	// журнала и завершению записей в последнем файле журнала привязана генерация
	// сообщения wlog_cut|TAG_SYS, то эта проверка должна идти первой
	//
	if (m_xlog && (xlsn == glsn))
	{
		//
		// Если мы дошли до маркера конца файла, то это значит, что в данном
		// файле больше не будет записей и его можно закрывать
		//
		if (xlog_eof (m_xlog))
			reader_local_xlog_close (self);

		//
		// Если мы читали файл снапшота и запись прочитать не удалось, но это
		// ещё не весь файл снапшота, то мы обнаружили сбой в файле снапшота
		//
		// Без записи маркера конца файла и фиксации данных на диске мы не
		// убираем расширение .inprogress из имени файла снапшота и такой файл
		// при сканировании не виден и не может быть открыт, так что если файл
		// снапшота открыт, то он должен быть целым
		//
		// @see rcvr_snapshot_write
		//
		if (m_xlog && (xlog_filetype (m_xlog) == TAG_SNAP))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__, xlog_filename (m_xlog));
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Если мы ещё не отправляли wlog_cut|TAG_SYS для последней прочитанной
		// позиции журнала, то отправляем его
		//
		// Здесь получится, что если файлов журнала нет и мы закончили чтение
		// снапшота, то отправляем данное сообщение, чтобы указать, что и журнал
		// тоже закончился вместе со снапшотом
		//
		if (m_wlog_cut_lsn < reader_lsn (self))
		{
			m_wlog_cut_lsn = reader_lsn (self);
			m_row_cache    = control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool);

			return reader_local_cache_size (self);
		}
	}

	//
	// Если закончились записи в файле снапшота и при этом есть файлы журнала
	//
	if (m_xlog && (xlog_filetype (m_xlog) == TAG_SNAP))
	{
		//
		// Если записей в файле больше нет, но мы не дошли до маркера конца файла,
		// то это значит, что файл снапшота порушен
		//
		if (!xlog_eof (m_xlog))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__, xlog_filename (m_xlog));
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Всё нормально, закрываем файл снапшота
		//
		reader_local_xlog_close (self);

		//
		// Открываем первый файл журнала, начиная с которого мы можем получить
		// все записи журнала начиная от текущих состояний шардов (выставленных
		// при загрузке снапшота). Фильтровать записи с ненужными нам @a scn
		// будет reader_load. При этом если задан фильтр по шарду, то используем
		// функцию xdir_find_with_scn, которая будет искать файл журнала только
		// для заданного шарда. Если фильтр по шарду не задан, то используем
		// xdir_find_with_scns, которая будет искать файл журнала для всех шардов
		//
		// Если файл открыть не удалось, то мы обнаружили "разрыв" в журнале. То
		// есть были удалёны все файлы журнала, которые бы позволили перевести
		// шард/шарды из текущих состояний, загруженных из снапшота, в следующие
		// и при этом сохранились файлы журнала, которые содержат записи,
		// применимые к следующим состояниям шардов
		//
		// Разрыв между файлами журнала будет обнаруживаться и обрабатываться
		// далее
		//
		m_xlog = nil;
		if (reader_fp_sid (self) != SHARD_ID_UNDEFINED)
		{
			u64 scn = reader_scn (self, reader_fp_sid (self));

			//
			// Если @a scn шарда отличен от нуля, то ищем файл журнала начиная
			// от следующей за снапшотом записи
			//
			if (scn > 0)
				m_xlog = xdir_find_with_scn (g_wlog_dir, cfg.xlog_io_rate_limit, reader_fp_sid (self),
											 scn, reader_lsn (self) + 1);
			//
			// Иначе ищем файл журнала начиная с конца журнала
			//
			else
				m_xlog = xdir_find_with_scn (g_wlog_dir, cfg.xlog_io_rate_limit, reader_fp_sid (self),
											 scn, 0);
		}
		else
		{
			//
			// Проверяем, загружены ли из снапшота шарды с @a scn отличным от
			// нуля
			//
			u16 i = 0;
			for (; i < MAX_SHARDS; ++i)
			{
				if (reader_scns (self)[i] > 0)
					break;
			}

			//
			// Если из снапшота загружены шарды с @a scn отличным от нуля, то
			// ищем файл журнала начиная от следующей за снапшотом записи
			//
			if (i < MAX_SHARDS)
				m_xlog = xdir_find_with_scns (g_wlog_dir, cfg.xlog_io_rate_limit,
											  reader_scns (self), reader_lsn (self) + 1);
			//
			// Иначе ищем файл журнала начиная с конца журнала
			//
			else
				m_xlog = xdir_find_with_scns (g_wlog_dir, cfg.xlog_io_rate_limit,
											  reader_scns (self), 0);
		}

		if (!m_xlog)
		{
			say_error ("%s: xlog containing required scns not found", __func__);
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Хотя бы одна запись в файле журнала должна быть, так как он
		// создаётся (убирается расширение .inprogress) только когда в него
		// сохранена первая запись с @a lsn файла журнала и данные зафиксированы
		// на диске
		//
		// Поскольку открыт новый файл, то на него не действуют ограничения
		// на ввод/вывод и проверять прерывание нити не нужно. Это может
		// быть только ошибка
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			say_error ("%s: unrecoverable error in xlog '%s' found. No rows in xlog file", __func__, xlog_filename (m_xlog));
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Здесь мы гарантировано получим запись, которая имеет меньший или
		// равный @a lsn, чем уже прочитанный снапшот, однако эту ситуацию
		// контролирует reader_load, поэтому здесь ничего не делаем
		//
		// Теоретически может получиться ситуация, когда @a lsn снапшота
		// оказался равен @a lsn последней записи в последнем файле журнала.
		// Тогда загрузчик промотает журнал до конца и отправит сообщение
		// wlog_cut|TAG_SYS. Для клиента всё будет выглядеть так, что
		// файлов журнала вообще нет, что совершенно логично. Значит он
		// будет ждать появления новых записей
		//
		return reader_local_cache_size (self);
	}

	//
	// Закончились записи в файле журнала, который не является последним
	//
	// Случай с последним файлом журнала мы обработали ранее и здесь уже
	// делать с ним нечего, только пропустить далее на ожидание появления
	// в нём новых записей)
	//
	if (m_xlog && (xlsn < glsn))
	{
		//
		// Снапшота здесь быть не может, так как он либо будет закрыт ранее
		// и произойдёт переключение на журнал из которого будет загружена
		// первая запись либо процедура завершиться по ошибке
		//
		assert (xlog_filetype (m_xlog) == TAG_WLOG);

		//
		// Если записей нет, но файл не завершён, то это значит, что файл
		// журнала не был корректно закрыт. Однако мало ли, может это было
		// связано с выключением машины и дальше журнал корректно продолжится.
		// Поэтому здесь просто сообщаем об этом факте и пытаемся продолжить
		// чтение журнала, так как его непрерывность контролируется дальше
		// по LSN
		//
		if (!xlog_eof (m_xlog))
			say_warn ("%s: xlog file '%s' is not correctly closed", __func__, xlog_filename (m_xlog));

		//
		// Закрываем файл журнала
		//
		reader_local_xlog_close (self);

		//
		// Пытаемся переключиться на файл журнала, содержащего следующую запись
		//
		// Здесь именно xdir_open_for_read, так как журнал должен содержать
		// последовательность записей с монотонно возрастающим @a lsn
		//
		// Если переключиться не удалось, то это значит, что следующий файл
		// журнала удалён или ранее читаемый повреждён так, что некоторые
		// записи из него не читаются но сохранились более поздние. В этом
		// случае журнал порушен окончательно и бесповоротно
		//
		// Здесь всегда учитываем ограничения на скорость обмена данными с
		// диском
		//
		m_xlog = xdir_open_for_read (g_wlog_dir, cfg.xlog_io_rate_limit, reader_lsn (self) + 1, NULL);
		if (!m_xlog)
		{
			if (!cfg.log_no_volatile)
				say_error ("%s: xlog file with lsn %"PRIu64" is missed", __func__, reader_lsn (self) + 1);
			else
				say_error ("%s: xlog file with lsn --- is missed", __func__);
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Хотя бы одна запись в файле журнала должна быть, так как он создаётся
		// только когда в него сохранена запись с @a lsn, равным @a lsn файла
		// журнала
		//
		// Поскольку открыт новый файл, то на него не действуют ограничения
		// на ввод/вывод и проверять прерывание нити не нужно. Это может
		// быть только ошибка
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			say_error ("%s: unrecoverable error in xlog '%s' found. No rows in xlog file", __func__, xlog_filename (m_xlog));
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Обычная первая запись файла журнала, у которой @a lsn следует ровно
		// за @a lsn предыдущей записи. Это самый нормальный случай переключения
		// между файлами журнала
		//
		return reader_local_cache_size (self);
	}

	//
	// Суммарное время завершения ожидания появления новых записей включает
	// ожидание появления новых данных в открытом файле и нового файла, если
	// открытого файла нет или он был корректно закрыт в процессе ожидания
	//
	ev_tstamp deadline = ev_now () + _timeout;

	//
	// Здесь мы оказываемся, если прочитали все записи из файлов снапшота и
	// журнала, включая последний файл, и отправили wlog_cut|TAG_SYS, но при
	// этом последний файл журнала ещё не окончательно закрыт и нас попросили
	// прочитать ещё записи из него, когда они появятся
	//
	if (m_xlog)
	{
		assert (xlog_filetype (m_xlog) == TAG_WLOG);
		assert (xlog_lsn (m_xlog) == glsn);

		//
		// Пока не вышел заданный таймаут или он не был задан
		//
		while ((_timeout == 0) || (ev_now () < deadline))
		{
			//
			// Если задан таймаут, то настраиваемся на ожидание в течении
			// оставшегося времени
			//
			ev_timer timeout = { .coro = 1 };
			if (_timeout > 0)
			{
				ev_now_update ();
				ev_timer_init (&timeout, (void*)fiber, deadline - ev_now (), 0);
				ev_timer_start (&timeout);
			}

			//
			// Подключаемся к файлу для наблюдения за появлением новых данных
			//
			xlog_follow (m_xlog, reader_local_xlog_follow_cb, fiber);

			//
			// Повисаем на ожидании новых данных в файле или таймаута или
			// прерывания (что произойдёт первым)
			//
			void* w = yield ();

			//
			// Отключаемся от файла
			//
			xlog_follow (m_xlog, NULL, NULL);

			//
			// Отключаем асинхронную передачу управление на случай, если нам
			// передали управление когда уже поместили в очередь, но ещё до
			// срабатывания асинхронной передачи управления
			//
			fiber_wake_cancel (fiber);

			//
			// Если был задан таймаут, то в любом случае надо остановить
			// работу таймера
			//
			ev_timer_stop (&timeout);

			//
			// Если это таймаут или прерывание, то завершаемся
			//
			if (!w || (w == &timeout))
			{
				if (!w)
					reader_state_add (self, XLOG_READER_STATE_ABORT);
				else if (w == &timeout)
					reader_state_add (self, XLOG_READER_STATE_TIMEOUT);
				return 0;
			}

			//
			// Иначе появились новые данные. Но это не обязательно полная
			// запись, может пока сохранён только кусок или вообще сохранили
			// маркер конца файла
			//
			m_row_cache = xlog_fetch_row (m_xlog);
			if (m_row_cache)
				return reader_local_cache_size (self);

			//
			// Если вдруг оказалось, что вместо записи в файл был сохранён
			// маркер конца файла, то нам надо попытаться прочитать записи
			// из следующего файла или дождаться его появления за оставшееся
			// время (ситуации когда новый файл появился, но записи в нём
			// нет быть не может, так как это ошибка)
			//
			// Собственно всё это реализует следующий код, поэтому просто
			// закрываем текущий файл журнала и прерываем цикл
			//
			if (xlog_eof (m_xlog))
			{
				reader_local_xlog_close (self);
				break;
			}

			//
			// Иначе продолжаем следить за файлом на прежних условиях, может
			// в нём всё же появится полная запись или его закроют
			//
		}

		//
		// Если вышли по таймауту в цикле while, то файл закрыт не будет и
		// следующий код не отработает, а мы вернём 0. Если мы вышли по eof,
		// значит новой записи нет и файл закрыт, тогда включится следующий
		// код и мы подождём нового файла и записи в нём в оставшеся время
		//
	}

	//
	// Здесь мы оказываемся, если прочитали все записи из файлов снапшота и
	// журнала, включая последний файл, и отправили wlog_cut|TAG_SYS. При этом
	// последний файл журнала был закрыт, но нас попросили прочитать ещё записи
	// из журнала, когда они появятся
	//
	if (!m_xlog)
	{
		//
		// Запускаем ресканирование журнала на предмет появления нужного файла
		//
		for (;;)
		{
			//
			// Пытаемся открыть файл журнала для записи, следующей за последней
			// прочитанной
			//
			// Здесь это будет корректно даже если мы прочитали снапшот и теперь
			// ждём появления записей в журнале. Поскольку файлов журнала ещё ни
			// одного нет, то @a lsn следующей записи должен быть reader_lsn (self)
			// + 1 == @a lsn снапшота + 1, что автоматически приведёт к созданию
			// файла журнала с таким же начальным @a lsn
			//
			// Здесь всегда учитываем ограничения на скорость обмена данными
			// с диском
			//
			m_xlog = xdir_open_for_read (g_wlog_dir, cfg.xlog_io_rate_limit, reader_lsn (self) + 1, NULL);
			//
			// Если удалось, то читаем запись из него
			//
			if (m_xlog)
			{
				//
				// Если записи в нём нет, то это сбой файла журнала
				//
				m_row_cache = xlog_fetch_row (m_xlog);
				if (!m_row_cache)
				{
					say_error ("%s: unrecoverable error in xlog '%s' found. No rows in xlog file", __func__, xlog_filename (m_xlog));
					reader_state_add (self, XLOG_READER_STATE_FAIL);
					return 0;
				}

				return reader_local_cache_size (self);
			}

			//
			// Если время ожидания истекло, то завершаем сканирование
			//
			if ((_timeout > 0) && (deadline < ev_now ()))
			{
				reader_state_add (self, XLOG_READER_STATE_TIMEOUT);
				break;
			}

			//
			// Считаем, сколько нам ещё надо подождать чтобы по максимуму
			// использовать заданный таймаут (если он задан конечно)
			//
			ev_tstamp rescan_timeout = cfg.wal_dir_rescan_delay;
			if ((_timeout > 0) && (deadline < (ev_now () + cfg.wal_dir_rescan_delay)))
				rescan_timeout = deadline - ev_now ();

			//
			// Повисаем на ожидании истечения таймаута между ресканированиями
			// каталога файлов журнала. Если нас принудительно прервали с
			// помощью resume (..., NULL), то завершаемся
			//
			if (fiber_sleep (rescan_timeout) < 0)
			{
				reader_state_add (self, XLOG_READER_STATE_ABORT);
				return 0;
			}

			//
			// Иначе переходим к очередной попытке открыть файл журнала и проверке
			// таймаута
			//
		}
	}

	//
	// Если закончился таймаут, а данные так и не появились
	//
	return 0;
}

-(const struct row_v14*)
fetch
{
	//
	// Проверяем последовательности прочитанных записей
	//
	reader_local_gap (self, m_row_cache);

	//
	// Возвращаем то, что закэшировали в recv:
	//
	struct row_v14* row = m_row_cache;
	m_row_cache = NULL;
	return row;
}

-(int)
source
{
	return SHARD_ROW_LOCAL;
}
@end

/**
 * @brief Проверить, что заданный буфер содержит полную запись версии 12
 */
static bool
contains_full_row_v12 (struct tbuf* _b)
{
	return
		(tbuf_len (_b) >= sizeof (struct row_v12)) &&
		(tbuf_len (_b) >= (sizeof (struct row_v12) + _row_v12 (_b)->len));
}

/**
 * @brief Проверить, что заданный буфер содержит полный @iproto ответ
 */
static inline bool
contains_full_iproto_reply (struct tbuf* _b)
{
	return
		(tbuf_len (_b) >= (sizeof (struct iproto))) &&
		(tbuf_len (_b) >= (sizeof (struct iproto) + iproto (_b)->data_len));
}

/**
 * @brief Проверить, что заданый @a iproto ответ содержит полную запись
 *        версии 14
 */
static inline bool
contains_full_row_v14 (const struct iproto_retcode* _reply)
{
	return
		(_reply->ret_code == ERR_CODE_OK) &&
		(_reply->data_len >= (sizeof (*_reply) - sizeof (struct iproto) + sizeof (struct row_v14))) &&
		(_reply->data_len == (sizeof (*_reply) - sizeof (struct iproto) + sizeof (struct row_v14) +
							 ((struct row_v14*)_reply->data)->len));
}

/**
 * @brief Размер блока под имя фильтра
 */
#define REPLICATION_FILTER_NAME_LEN 32

/**
 * @name Типы фильтров
 */
/** @{*/
/**
 * @brief Фильтр не задан
 */
#define FILTER_TYPE_ID (0)
/**
 * @brief Фильтр реализован в виде LUA-процедуры и идентифицируется именем
 *        процедуры
 *
 * Не используется.
 */
#define FILTER_TYPE_LUA (1)
/**
 * @brief Фильтр реализован в виде C-процедуры и идентифицируется именем в
 *        таблице
 *
 * На текущий момент для версии протокола 2 используется только одно имя ---
 * shard.
 */
#define FILTER_TYPE_C (2)
/** @}*/

/**
 * @brief Вторая версия протокола установления связи
 */
struct replication_handshake_v2
{
	/**
	 * @brief Версия протокола (всегда 2)
	 */
	u32 ver;

	/**
	 * @brief @a lsn/scn для начала загрузки
	 *
	 * Если данное поле равно 0, то загрузка начнётся с наиболее свежего
	 * снапшота, если > 0 и если shard_id в аргументах фильтра равен -1,
	 * то загрузка начнётся с заданного @a lsn журнала, равному значению
	 * данного поля, если > 0 и shard_id > 0, то загрузка начнётся с @a scn
	 * для заданного шарда, равного значению данного поля.
	 */
	i64 scn;

	/**
	 * @brief Имя фильтра
	 *
	 * В настоящий момент используется только имя "shard" или пустое имя.
	 */
	char filter[REPLICATION_FILTER_NAME_LEN];

	/**
	 * @brief Тип фильтра
	 *
	 * Для загрузки начиная со снапшота используется тип фильтра FILTER_TYPE_ID,
	 * для загрузки начиная с @a scn шарда - тип фильтра FILTER_TYPE_C.
	 */
	u32 filter_type;

	/**
	 * @brief Размер параметров фильтра
	 */
	u32 filter_arglen;

	/**
	 * @brief Параметры фильтра в строковом представлении
	 */
	char filter_arg[];
} __attribute__((packed));

@implementation XLogReaderRemote
/**
 * @brief Отправить запрос
 */
static ssize_t
reader_remote_send (int _fd, struct iproto* _req, struct iovec* _iovec, int _n)
{
	//
	// Расчитываем и корректируем размер запроса
	//
	_req->data_len = 0;
	for (int i = 0; i < _n; ++i)
		_req->data_len += _iovec[i].iov_len;

	//
	// Резервируем буфер для конструирования полного запроса
	//
	char buf[sizeof (*_req) + _req->data_len];
	void* p = buf;

	//
	// Пишем полный запрос в буфер
	//
	memcpy (p, _req, sizeof (*_req));
	p += sizeof (*_req);
	for (int i = 0; i < _n; ++i)
	{
		memcpy (p, _iovec[i].iov_base, _iovec[i].iov_len);
		p += _iovec[i].iov_len;
	}

	//
	// Отправляем запрос с ожиданием отправки без блокировки процесса но с
	// блокировкой нити
	//
	return fiber_write (_fd, buf, sizeof (buf));
}

/**
 * @brief Закрыть соединение
 */
static int
reader_remote_close (XLogReaderRemote* _self)
{
	assert (_self);

	int fd = _self->m_fd;

	_self->m_fd = -1;
	_self->m_version = 0;
	tbuf_reset (&_self->m_rbuf);

	return (fd < 0) ? 0 : close (fd);
}

/**
 * @brief Загрузка начиная с наиболее свежего снапшота
 *
 * Теоретически можно было бы разрешить здесь запрашивать данные для всех
 * шардов и это бы нормально прокатило. Однако в дальнейшем возможен запрос
 * дозагрузки данных только для нулевого шарда, поэтому сразу блокируем
 * возможность запросить загрузку для всех шардов.
 */
static int
reader_remote_handshake_snap_lsn_v2 (XLogReaderRemote* _self)
{
	assert (_self);
	assert (reader_fp_sid (_self) < MAX_SHARDS);
	assert (reader_lsn (_self) == 0);
	assert (reader_ssn (_self) == 0);

	//
	// Настраиваем параметры запроса
	//
	struct replication_handshake_v2 h2;
	memset (&h2, 0, sizeof (h2));
	h2.ver         = 2;
	h2.filter_type = FILTER_TYPE_ID;

	//
	// Настраиваем запрос
	//
	struct iproto req = {MSG_REPLICA, {reader_fp_sid (_self)}, 0, 0};
	struct iovec data[] = { {&h2, sizeof (h2) } };

	//
	// Отправляем запрос
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_syserror ("%s: can't write initial handshake", __func__);

		reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	return _self->m_fd;
}

/**
 * @brief Загрузка журнала для шарда начиная с заданного @a scn
 *
 * Предыдущая версия octopus не поддерживает возможность запросить данные
 * для списка шардов, начиная с заданных @a scn.
 */
static int
reader_remote_handshake_wlog_scn_v2 (XLogReaderRemote* _self)
{
	assert (_self);
	assert (reader_fp_sid (_self) < MAX_SHARDS);

	//
	// Идентификатор шарда в строковом представлении, завершённый '\0'
	//
	char shard_id_s[8] = { '\0' };
	snprintf (shard_id_s, sizeof (shard_id_s) - 1, "%"PRIu16, reader_fp_sid (_self));

	//
	// Настраиваем параметры запроса
	//
	struct replication_handshake_v2 h2;
	memset (&h2, 0, sizeof (h2));
	h2.ver         = 2;
	h2.scn         = reader_scn (_self, reader_fp_sid (_self));
	h2.filter_type = FILTER_TYPE_C;
	strcpy (h2.filter, "shard");
	h2.filter_arglen = strlen (shard_id_s) + 1;

	//
	// Настраиваем запрос
	//
	struct iproto req = {MSG_REPLICA, {reader_fp_sid (_self)}, 0, 0};
	struct iovec data[] =
	{
		{&h2       , sizeof (h2)      },
		{shard_id_s, h2.filter_arglen }
	};

	//
	// Отправляем запрос
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_syserror ("%s: can't write initial handshake", __func__);

		reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	return _self->m_fd;
}

/**
 * @brief Загрузка начиная с заданного снапшота
 */
static int
reader_remote_handshake_snap_lsn_v3 (XLogReaderRemote* _self)
{
	assert (_self);

	//
	// Feeder, к которому будет выполнятся запрос
	//
	static const char feeder_name[]   = "snap_lsn";
	static const u8   feeder_name_len = sizeof (feeder_name);

	//
	// Формируем запрос по последней загруженной из снапшота записи с учётом
	// фильтра по шарду
	//
	// Если это первый запрос, то параметры будут нулевыми и загрузка начнётся
	// с самого свежего снапшота feeder'а, а если не первый, то не нулевыми и
	// загрузка начнётся с заданного снапшота с заданной позиции
	//
	u64 lsn = reader_lsn (_self);
	u64 ssn = reader_ssn (_self);
	struct iproto req = {MSG_REPLICA, {reader_fp_sid (_self)}, 0, 0};
	struct iovec data[] =
		{
			{&_self->m_ver          , sizeof (_self->m_ver)   },
			{(void*)&feeder_name_len, sizeof (feeder_name_len)},
			{(void*)feeder_name     , feeder_name_len         },
			{&lsn                   , sizeof (lsn)            },
			{&ssn                   , sizeof (ssn)            }
		};

	//
	// Отправляем запрос
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_syserror ("%s: can't write initial handshake", __func__);

		reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	return _self->m_fd;
}

/**
 * @brief Загрузка начиная с заданного @a lsn журнала
 */
static int
reader_remote_handshake_wlog_lsn_v3 (XLogReaderRemote* _self)
{
	assert (_self);

	//
	// Feeder, к которому будет выполнятся запрос
	//
	static const char feeder_name[]   = "wlog_lsn";
	static const u8   feeder_name_len = sizeof (feeder_name);

	//
	// Формируем запрос с учётом фильтра по шарду (здесь может быть задан
	// SHARD_ID_UNDEFINED) и заданного @a lsn
	//
	u64 lsn = reader_lsn (_self);
	struct iproto req = {MSG_REPLICA, {reader_fp_sid (_self)}, 0, 0};
	struct iovec data[] =
		{
			{&_self->m_ver          , sizeof (_self->m_ver)   },
			{(void*)&feeder_name_len, sizeof (feeder_name_len)},
			{(void*)feeder_name     , feeder_name_len         },
			{&lsn                   , sizeof (lsn)            }
		};

	//
	// Отправляем запрос
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_syserror ("%s: can't write initial handshake", __func__);

		reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	return _self->m_fd;
}

/**
 * @brief Загрузка журнала для шарда начиная с заданного @a scn
 */
static int
reader_remote_handshake_wlog_scn_v3 (XLogReaderRemote* _self)
{
	assert (_self);
	assert (reader_fp_sid (_self) < MAX_SHARDS);

	//
	// Feeder, к которому будет выполнятся запрос
	//
	static const char feeder_name[]   = "wlog_scn";
	static const u8   feeder_name_len = sizeof (feeder_name);

	//
	// Формируем запрос с учётом фильтра по шарду (здесь фильтр по шарду
	// обязательно задан иначе бессмысленно задание @a scn) и заданного
	// @a scn
	//
	u64 scn = reader_scn (_self, reader_fp_sid (_self));
	struct iproto req = {MSG_REPLICA, {reader_fp_sid (_self)}, 0, 0};
	struct iovec data[] =
		{
			{&_self->m_ver          , sizeof (_self->m_ver)   },
			{(void*)&feeder_name_len, sizeof (feeder_name_len)},
			{(void*)feeder_name     , feeder_name_len         },
			{&scn                   , sizeof (scn)            }
		};

	//
	// Отправляем запрос
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_syserror ("%s: can't write initial handshake", __func__);

		reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	return _self->m_fd;
}

/**
 * @brief Загрузка журнала для всех шардов начиная с заданных для них @a scn
 */
static int
reader_remote_handshake_wlog_scns_v3 (XLogReaderRemote* _self)
{
	assert (_self);
	assert (reader_fp_sid (_self) == SHARD_ID_UNDEFINED);

	//
	// Feeder, к которому будет выполнятся запрос
	//
	static const char feeder_name[]   = "wlog_scns";
	static const u8   feeder_name_len = sizeof (feeder_name);

	//
	// Считаем число шардов, для которых определён @a scn
	//
	u16 scount = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (reader_scns (_self)[i] > 0)
			++scount;
	}

	//
	// Если размер данных, требуемых для передачи массива @a scns меньше,
	// чем размер данных, требуемых для передачи массива пар {sid, scn}
	//
	if ((sizeof (u64)*MAX_SHARDS) < ((sizeof (u16) + sizeof (u64))*scount))
	{
		scount = MAX_SHARDS;

		//
		// Формируем запрос
		//
		struct iproto req = {MSG_REPLICA, {SHARD_ID_UNDEFINED}, 0, 0};
		struct iovec data[] =
			{
				{&_self->m_ver          , sizeof (_self->m_ver)   },
				{(void*)&feeder_name_len, sizeof (feeder_name_len)},
				{(void*)feeder_name     , feeder_name_len         },
				{&scount                , sizeof (scount)         },
				{reader_scns (_self)    , sizeof (u64)*scount     }
			};

		//
		// Отправляем запрос
		//
		if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
		{
			say_syserror ("%s: can't write initial handshake", __func__);

			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			reader_remote_close (_self);
			return -1;
		}
	}
	//
	// Если более компактным будет запрос в виде пар {sid, scn}
	//
	else
	{
		char buf[(sizeof (u16) + sizeof (u64))*scount];
		struct tbuf b = TBUF (buf, 0, NULL);
		b.free = sizeof (buf);
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (reader_scns (_self)[i] > 0)
			{
				write_u16 (&b, i);
				write_u64 (&b, reader_scns (_self)[i]);
			}
		}

		//
		// Формируем запрос
		//
		struct iproto req = {MSG_REPLICA, {SHARD_ID_UNDEFINED}, 0, 0};
		struct iovec data[] =
			{
				{&_self->m_ver          , sizeof (_self->m_ver)   },
				{(void*)&feeder_name_len, sizeof (feeder_name_len)},
				{(void*)feeder_name     , feeder_name_len         },
				{&scount                , sizeof (scount)         },
				{b.ptr                  , tbuf_len (&b)           }
			};

		//
		// Отправляем запрос
		//
		if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
		{
			say_syserror ("%s: can't write initial handshake", __func__);

			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			reader_remote_close (_self);
			return -1;
		}
	}

	return _self->m_fd;
}

/**
 * @brief Отправить запрос на начало загрузки данных
 */
static int
reader_remote_handshake (XLogReaderRemote* _self)
{
	assert (_self);

	//
	// Если загрузка данных начинается/продолжается со снапшота
	//
	if ((reader_tag (_self) == TAG_INVALID) || ((reader_tag (_self)&TAG_TYPE_MASK) == TAG_SNAP))
	{
		switch (_self->m_ver)
		{
			case 2:
				return reader_remote_handshake_snap_lsn_v2 (_self);

			case 3:
				return reader_remote_handshake_snap_lsn_v3 (_self);

			default:
				say_error ("%s: unknown handshake version:%"PRIu32, __func__, _self->m_ver);

				reader_state_add (_self, XLOG_READER_STATE_FAIL);
				return -1;
		}
	}
	//
	// Иначе если загрузка журнала начинается/продолжается с заданного @a lsn
	//
	else if (reader_lsn (_self) > 0)
	{
		assert ((reader_tag (_self)&TAG_TYPE_MASK) == TAG_WLOG);

		switch (_self->m_ver)
		{
			case 2:
				//
				// Поскольку для версии 2 мы всегда грузим данные для конкретного
				// шарда, то здесь нельзя использовать @a lsn, так как feeder
				// 12-ой версии не позволяет сочетать фильтр по шарду с @a lsn,
				// только с @a scn
				//
				return reader_remote_handshake_wlog_scn_v2 (_self);

			case 3:
				return reader_remote_handshake_wlog_lsn_v3 (_self);

			default:
				say_error ("%s: unknown handshake version:%"PRIu32, __func__, _self->m_ver);

				reader_state_add (_self, XLOG_READER_STATE_FAIL);
				return -1;
		}
	}
	//
	// Иначе считаем, что загрузка данных начинается с журнала с заданного/заданных @a scn/scns
	//
	else
	{
		assert ((reader_tag (_self)&TAG_TYPE_MASK) == TAG_WLOG);

		//
		// Если задан фильтр по шарду
		//
		if (reader_fp_sid (_self) != SHARD_ID_UNDEFINED)
		{
			switch (_self->m_ver)
			{
				case 2:
					return reader_remote_handshake_wlog_scn_v2 (_self);

				case 3:
					return reader_remote_handshake_wlog_scn_v3 (_self);

				default:
					say_error ("%s: unknown handshake version:%"PRIu32, __func__, _self->m_ver);

					reader_state_add (_self, XLOG_READER_STATE_FAIL);
					return -1;
			}
		}

		//
		// Если фильтр по шарду не задан
		//
		else
		{
			switch (_self->m_ver)
			{
				case 3:
					return reader_remote_handshake_wlog_scns_v3 (_self);

				default:
					say_error ("%s: unknown handshake version:%"PRIu32, __func__, _self->m_ver);

					reader_state_add (_self, XLOG_READER_STATE_FAIL);
					return -1;
			}
		}
	}

	return _self->m_fd;
}

/**
 * @brief Функция соединения с другим инстансом по протоколу feeder
 *
 * Если соединение уже есть, то оно и будет возвращено. Если нет, то соединение
 * будет устанавливаться в течении 5 секунд и будет отправлен начальный запрос.
 * Это время не входит в таймаут, который задан на recv, так как время установки
 * соединения может быть относительно большим.
 */
static int
reader_remote_connect (XLogReaderRemote* _self)
{
	assert (_self);

	//
	// Если соединение уже установлено, то его и возвращаем
	//
	if (_self->m_fd >= 0)
		return _self->m_fd;

	say_debug ("%s: connect to %s", __func__, sintoa (&_self->m_peer));

	//
	// Состояние соединения
	//
	struct tac_state s = {.daddr = _self->m_peer, .ev = {.fd = -1}};

	//
	// В данной переменной будем запоминать событие, которое вернёт yield для
	// передачи в повторный вызов tcp_async_connect, чтобы он мог определить
	// пришло ли событие изменения состояния сокета или таймаута
	//
	ev_watcher* w = NULL;

	//
	// Устанавливаем соединение
	//
	int state = tac_alien_event;
	do
	{
		state = tcp_async_connect (&s, w, NULL, 5/*timeout == 5 секунд*/);
		switch (state)
		{
			//
			// Ожидание установки соединения, таймаута или явного прерывания
			//
			case tac_wait:
				w = yield ();
				//
				// Прерывание работы загрузчика
				//
				if (!w)
				{
					abort_tcp_async_connect (&s);
					reader_state_add (_self, XLOG_READER_STATE_ABORT);
					return -1;
				}
				break;

			//
			// Соединение за заданное время установить не удалось или возникла
			// ошибка настройки параметров сокета
			//
			case tac_error:
				say_warn ("%s: can't connect, %s", __func__, strerror_o (errno));
				reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
				return -1;

			//
			// Нас разбудило не событие из tac_state (ev или timer). Считаем
			// это программной ошибкой и падаем
			//
			case tac_alien_event:
				panic ("%s: wrong tcp_async_connect event", __func__);
				return -1;

			//
			// Успешное соединение
			//
			default:
				break;
		}
	}
	while (state < 0);

	//
	// Настраиваем параметры соединения
	//
	{
		//
		// Настраиваем размер буфера для приёма данных
		//
		int param = 256*1024;
		if (setsockopt (state, SOL_SOCKET, SO_RCVBUF, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}

		//
		// Настраиваем сохранение соединения после обмена данными
		//
		param = 1;
		if (setsockopt (state, SOL_SOCKET, SO_KEEPALIVE, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}

#ifdef HAVE_TCP_KEEPIDLE
		param = 20;
		if (setsockopt (state, IPPROTO_TCP, TCP_KEEPIDLE, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}

		param = 3;
		if (setsockopt (state, IPPROTO_TCP, TCP_KEEPCNT, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, XLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}
#endif
	}

	//
	// Соединение успешно установлено
	//
	_self->m_fd = state;

	//
	// Отправляем начальный запрос и переходим к обработке ответов
	//
	return reader_remote_handshake (_self);
}

/**
 * @brief Общая функция инициализации
 */
static void
reader_remote_init (XLogReaderRemote* _self, const struct sockaddr_in* _peer, u32 _ver)
{
	assert (_self && _peer);

	_self->m_peer    = *_peer;
	_self->m_ver     = _ver;
	_self->m_fd      = -1;
	_self->m_version = 0;

	//
	// Инициализируем пул памяти и буфер для загрузки данных
	//
	struct palloc_config config = { .name = "XLogRemote/rbuf_pool" };
	_self->m_rbuf_pool = palloc_create_pool (config);
	_self->m_rbuf = TBUF (NULL, 0, _self->m_rbuf_pool);

	//
	// Регистрируем функцию, которая будет переносить невычитаные из буфера
	// данные в новое место при чистке пула
	//
	palloc_register_gc_root (_self->m_rbuf_pool, &_self->m_rbuf, tbuf_gc);
}

-(XLogReaderRemote*)
init_snap_with_lsn:(u64)_lsn shard:(u16)_sid ssn:(u64)_ssn peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	[super init];
	reader_remote_init (self, _peer, _ver);

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи c
	// указанием, что грузим данные начиная со снапшота (TAG_INVALID)
	//
	reader_set (self, _lsn, 0, _ssn, TAG_INVALID, _sid);

	//
	// Задаём фильтр только по @a _ssn и @a _sid
	//
	reader_fp_set (self, 0, _ssn, _sid);

	return self;
}

-(XLogReaderRemote*)
init_wlog_with_lsn:(u64)_lsn shard:(u16)_sid peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	assert (_lsn > 0);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	[super init];
	reader_remote_init (self, _peer, _ver);

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, _lsn, 0, 0, TAG_WLOG, _sid);

	//
	// Задаём дополнительный фильтр по @a _lsn и по @a _sid, чтобы гарантировать
	// получение только новых записей для заданного шарда
	//
	reader_fp_set (self, _lsn, 0, _sid);

	return self;
}

-(XLogReaderRemote*)
init_wlog_with_scn:(u64)_scn shard:(u16)_sid peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	assert (_scn > 0);
	assert (_sid < MAX_SHARDS);

	[super init];
	reader_remote_init (self, _peer, _ver);

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, 0, _scn, 0, TAG_WLOG, _sid);

	//
	// Задаём дополнительный фильтр только по @a _sid, всё остальное сделает
	// задание @a _scn в предыдущем вызове
	//
	reader_fp_set (self, 0, 0, _sid);

	return self;
}

-(XLogReaderRemote*)
init_wlog_with_scns:(u64*)_scns peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	assert (_scns);

	[super init];
	reader_remote_init (self, _peer, _ver);

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной записи перед
	// открытым файлом журнала c заданием, что грузим данные начиная с журнала
	// (TAG_WLOG)
	//
	reader_set (self, 0, 0, 0, TAG_WLOG, SHARD_ID_UNDEFINED);

	//
	// Задаём начальные @a scns шардов
	//
	memcpy (reader_scns (self), _scns, sizeof (u64)*MAX_SHARDS);

	return self;
}

-(id)
free
{
	//
	// Закрываем соединение, если открыто
	//
	reader_remote_close (self);

	//
	// Удаляем пул памяти, он больше не нужен
	//
	palloc_destroy_pool (m_rbuf_pool);

	return [super free];
}

/**
 * @brief Состояния загрузчика, при которых принудительно закрывается
 *        соединение
 */
#define CLOSE_ON_STATE \
	(XLOG_READER_STATE_FAIL| \
	 XLOG_READER_STATE_RETRY_LATER| \
	 XLOG_READER_STATE_TIMEOUT)

-(void)
load_done
{
	//
	// Если мы работали с 12 версией octopus и грузили снапшот и он не полностью
	// загрузился, то мы не сможем продолжить загрузку заново с последней записи
	// после пересоединения, поэтому выставлям флаг фатальной ошибки
	//
	if ((m_version < g_version_14) && ((reader_tag (self)&TAG_TYPE_MASK) == TAG_SNAP))
		reader_state_add (self, XLOG_READER_STATE_FAIL);

	//
	// При определённых состояниях принудительно закрываем соединение, чтобы
	// при попытке повторной загрузке попробовать его открыть заново
	//
	if (reader_state (self)&CLOSE_ON_STATE)
		reader_remote_close (self);

	//
	// Чистим память, чтобы она не висела мёртвым грузом. Непрочитанные из буфера
	// данные будут сохранены. Единственное послабление - это то, что чистка будет
	// выполнена только если общая память пула в два раза превысит место, необходимое
	// для закачки данных (@see XLogReaderRemote::recv:)
	//
	if (palloc_allocated (m_rbuf_pool) > 2*256*1024)
		palloc_gc (m_rbuf_pool);
}

-(size_t)
recv:(ev_tstamp)_timeout
{
	//
	// Проверяем, не содержит ли буфер полный ответ, так как мы могли остановить
	// предыдущую обработку данных по получению wlog_cut|TAG_SYS и у нас в буфере
	// ещё могли остаться ранее полученные, но ещё не обработанные данные. Так
	// что перед тем как повисать на ожидании новых данных надо обработать уже
	// имеющиеся
	//
	switch (m_version)
	{
		case 14:
			if (contains_full_iproto_reply (&m_rbuf))
				return (size_t)tbuf_len (&m_rbuf);
			break;

		case 12:
			if (contains_full_row_v12 (&m_rbuf))
				return (size_t)tbuf_len (&m_rbuf);
			break;

		case 0:
			if (contains_full_iproto_reply (&m_rbuf))
				return (size_t)tbuf_len (&m_rbuf);
			break;

		default:
			say_error ("%s: unsupported remote version of feeder:%"PRIu32, __func__, m_version);
			reader_state_add (self, XLOG_READER_STATE_FAIL);
			return 0;
	}

	//
	// Гарантируем наличие подключения
	//
	int fd = reader_remote_connect (self);
	if (fd < 0)
		return 0;

	//
	// Максимальное время ожидания
	//
	ev_tstamp deadline = ev_now () + _timeout;
	for (;;)
	{
		//
		// Перед каждым чтением гарантируем, что у нас в буфере есть 256 КБайт
		// свободного места для приёма новых данных (если места не будет, то
		// мы повиснем в бесконечном цикле, когда система нам говорит, что
		// данные для приёма есть, но отдать нам она их не может, так как у
		// нас нет для этого места)
		//
		// Память пула будем чистить только в load_done, а до тех пор будем
		// надеяться, что слишком сильно мы её не загадим, данные будут вычитываться
		// быстрее
		//
		tbuf_ensure (&m_rbuf, 256*1024);

		//
		// Загружаем данные (мы здесь не повиснем, так как сокет открыт в
		// неблокирующем режиме, а сразу получим ответ)
		//
		ssize_t r = tbuf_recv (&m_rbuf, fd);

		//
		// Если мы получили какие-то новые данные
		//
		if (r > 0)
			return (size_t)tbuf_len (&m_rbuf);

		//
		// Если это не запрос на повторение чтения позже, а какая-то ошибка
		//
		if ((errno != EAGAIN) && (errno != EWOULDBLOCK) && (errno != EINTR))
		{
			say_syswarn ("%s: can't read from socket", __func__);

			reader_state_add (self, XLOG_READER_STATE_RETRY_LATER);
			return 0;
		}

		//
		// Ждём прихода данных, явного прерывания или истечение оставшегося
		// времени от заданного таймаута. Инициализируем в -2, так отмечаем
		// прерывание ожидания из-за неизвестных событий
		//
		int w = -2;
		@try
		{
			w = fiber_io_ready (fd, EV_READ, (_timeout > 0) ? (deadline - ev_now ()) : 0);
		}
		@catch (id)
		{
			//
			// Ожидание прервано неизвестным событием. Нужное значение уже
			// установлено, ничего не делаем
			//
		}

		//
		// Развешиваем флаги в зависимости от результата ожидания
		//
		switch (w)
		{
			case 0:
				reader_state_add (self, XLOG_READER_STATE_TIMEOUT);
				return 0;

			case -1:
				reader_state_add (self, XLOG_READER_STATE_ABORT);
				return 0;

			case -2:
				reader_state_add (self, XLOG_READER_STATE_FAIL);
				return 0;

			default:
				break;
		}

		//
		// Иначе - пришли новые данные или на сокете возникла ошибка
		//
		assert (w > 0);
	}
}

-(const struct row_v14*)
fetch
{
	struct row_v14* row = NULL;

	@try
	{
		//
		// while используем потому, что не сразу можем вернуть запись в
		// самом начале работы. Сначала после соединения нужно отправить
		// параметры соединения, получить и обработать ответ а уже потом
		// придёт запись. После установки соединения и настройки уже будут
		// приходить только записи. while позволяет в одном fetch объединить
		// обработку ответа о версии и первой записи (если в буфере лежат
		// оба)
		//
		while (!row && (reader_state (self) == 0))
		{
			switch (m_version)
			{
				case 14:
				{
					//
					// Если полный ответ ещё не загружен в буфер переходим к
					// ожиданию дополнительных данных
					//
					if (!contains_full_iproto_reply (&m_rbuf))
						return NULL;

					//
					// Проверяем @a iproto заголовок
					//
					struct iproto_retcode* reply = read_bytes (&m_rbuf, sizeof (struct iproto_retcode));
					if (reply->ret_code != ERR_CODE_OK)
						iproto_raise (reply->ret_code, (const char*)reply->data);

					//
					// Проверяем корректность ответа
					//
					if ((reply->msg_code != MSG_REPLICA) || (reply->sync != 0))
						iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "wrong reply, msg_code:%"PRIu16" or sync:%"PRIu32,
										  reply->msg_code, reply->sync);

					//
					// Проверяем, что пришла запись
					//
					if (!contains_full_row_v14 (reply))
						iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "wrong reply size %"PRIu32, reply->data_len);

					//
					// Считаем CRC32 заголовка записи
					//
					u32 head_crc = crc32c (0, m_rbuf.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));
					//
					// ... и проверяем корректность заголовка
					//
					if (_row_v14 (&m_rbuf)->head_crc != head_crc)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "header crc32c mismatch");

					//
					// Считаем CRC32 данных записи
					//
					u32 data_crc = crc32c (0, _row_v14 (&m_rbuf)->data, _row_v14 (&m_rbuf)->len);
					//
					// ... и проверяем корректность данных
					//
					if (_row_v14 (&m_rbuf)->data_crc != data_crc)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "data crc32c mismatch");

					//
					// Читаем запись из буфера (здесь конвертировать ничего не надо)
					//
					row = read_bytes (&m_rbuf, sizeof (struct row_v14) + _row_v14 (&m_rbuf)->len);
					break;
				}

				case 12:
				{
					//
					// Если полная запись ещё не загружена в буфер, то переходим
					// к ожиданию дополнительных данных
					//
					if (!contains_full_row_v12 (&m_rbuf))
						return NULL;

					//
					// Считаем CRC32 заголовка
					//
					u32 head_crc = crc32c (0, m_rbuf.ptr + sizeof (u32), sizeof (struct row_v12) - sizeof (u32));
					//
					// ... и проверяем корректность заголовка
					//
					if (_row_v12 (&m_rbuf)->header_crc32c != head_crc)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "header crc32c mismatch");

					//
					// Считаем CRC32 данных записи
					//
					u32 data_crc = crc32c (0, _row_v12 (&m_rbuf)->data, _row_v12 (&m_rbuf)->len);
					//
					// ... и проверяем корректность данных
					//
					if (_row_v12 (&m_rbuf)->data_crc32c != data_crc)
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "data crc32c mismatch");

					//
					// Если это сгенерированная запись от feeder'а инстанса (не
					// из журнала)
					//
					if (_row_v12 (&m_rbuf)->lsn == 0)
					{
						assert ((_row_v12 (&m_rbuf)->tag == (nop|TAG_SYS)) || (_row_v12 (&m_rbuf)->tag == (wlog_cut|TAG_SYS)));

						//
						// Читаем запись из буфера
						//
						struct row_v12* row_v12 = read_bytes (&m_rbuf, sizeof (struct row_v12) + _row_v12 (&m_rbuf)->len);

						//
						// Генерируем аналогичную запись для версии 14
						//
						row = control_row (SHARD_ID_UNDEFINED, row_v12->tag, 0, NULL, fiber->pool);
						break;
					}

					//
					// Дальше идёт логика переключения загрузки снапшот/журнал,
					// так как для конвертации нам это необходимо знать заранее,
					// а тэги типов данных в предыдущих версиях octopus не
					// привязывались к их источнику, а означали немного другое
					//
					// Если была запрошена загрузка начиная со снапшота, то как
					// минимум первая запись должна быть из снапшота (snap_initial)
					//
					if (reader_tag (self) == TAG_INVALID)
						row = convert_row_v12_to_v14 (&m_rbuf, TAG_SNAP);
					//
					// Если предыдущей записью была snap_final, то новая запись
					// должна быть записью из журнала
					//
					else if (reader_tag (self) == (snap_final|TAG_SNAP))
						row = convert_row_v12_to_v14 (&m_rbuf, TAG_WLOG);
					//
					// В остальных случаях если предудущей записью была запись
					// из снапшота, то и это должна быть запись из снапшота, а
					// если из журнала - то и эта из журнала
					//
					else
						row = convert_row_v12_to_v14 (&m_rbuf, reader_tag (self)&TAG_TYPE_MASK);

					//
					// Коррекция @a ssn для записей снапшота
					//
					// В случае фильтрации по шарду будет работать так, как будто
					// в снапшоте сохранён только один шард
					//
					// При обрыве связь восстановлению уже не подлежит, её надо
					// начинать заново с повторной загрузкой данных. Это особенность
					// 12-ой версии и тут никуда не денешься
					//
					if ((row->tag&TAG_TYPE_MASK) == TAG_SNAP)
						row->ssn = reader_ssn (self) + 1;

					break;
				}

				case 0:
				{
					//
					// Если полный ответ ещё не загружен в буфер переходим к
					// ожиданию дополнительных данных
					//
					if (!contains_full_iproto_reply (&m_rbuf))
						return NULL;

					//
					// Проверяем @a iproto заголовок ответа
					//
					struct iproto_retcode* reply = read_bytes (&m_rbuf, sizeof (struct iproto_retcode));
					if (reply->ret_code != ERR_CODE_OK)
						iproto_raise (reply->ret_code, (const char*)reply->data);

					//
					// Проверяем корректность ответа
					//
					if ((reply->msg_code != MSG_REPLICA) || (reply->sync != 0))
						iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "wrong reply, msg_code:%"PRIu16" or sync:%"PRIu32,
										  reply->msg_code, reply->sync);

					//
					// Если это версия инстанса
					//
					if (reply->data_len == (sizeof (*reply) - sizeof (struct iproto) + sizeof (m_version)))
					{
						//
						// Читаем версию инстанса. Если нам версия неизвестна, то эта
						// ошибка будет обнаружена и обработана на следующей итерации
						// поэтому здесь не заморачиваемся
						//
						m_version = read_u32 (&m_rbuf);
					}
					//
					// Любые другие ответы просто пропускаем, так как могут приходить
					// "хвосты" от предыдущего запроса данных
					//
					else
					{
						say_debug ("%s: skip reply ..., wait for version", __func__);

						read_bytes (&m_rbuf, reply->data_len - (sizeof (*reply) - sizeof (struct iproto)));
					}

					break;
				}

				default:
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unsupported remote version of feeder:%"PRIu32, m_version);
					break;
			}
		}
	}
	@catch (IProtoError* e)
	{
		say_error ("%s[%"PRIu16":%s]: %s", __func__, e->code, errcode_desc (e->code), e->reason);
		[e release];

		reader_state_add (self, XLOG_READER_STATE_FAIL);
	}
	@catch (Error* e)
	{
		say_error ("%s:%s", __func__, e->reason);
		[e release];

		reader_state_add (self, XLOG_READER_STATE_FAIL);
	}
	@catch (id)
	{
		say_error ("%s:%s", __func__, "unknown error");

		reader_state_add (self, XLOG_READER_STATE_FAIL);
	}

	if (row)
	{
		say_debug3 ("%s: lsn:%"PRIu64" shard:%"PRIu16" scn:%"PRIu64" ssn:%"PRIu64" tag:%s", __func__,
					row->lsn, row->shard_id, row->scn, row->ssn, xlog_tag_to_a (row->tag, NULL));
	}

	return row;
}

-(int)
source
{
	return SHARD_ROW_REMOTE;
}
@end

register_source ()
