/**
 * @file
 * @brief Реализация протокола <WLogReader> для локальной и удалённой загрузки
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

@implementation WLogReader
static inline u64
reader_lsn (const WLogReader* _self)
{
	assert (_self);

	return _self->m_wstate.lsn;
}

/**
 * @brief Текущий @a scn заданного шарда
 */
static inline u64
reader_scn (const WLogReader* _self, u16 _sid)
{
	assert (_self);
	assert (_sid < MAX_SHARDS);

	return _self->m_wstate.scn[_sid];
}

/**
 * @brief Полный доступ к внутреннему состоянию загрузчика на чтение и на
 *        запись
 */
static inline const struct wlog_state*
reader_wstate_const (const WLogReader* _self)
{
	assert (_self);

	return &_self->m_wstate;
}

/**
 * @brief Полный доступ к внутреннему состоянию загрузчика на чтение и на
 *        запись
 */
static inline struct wlog_state*
reader_wstate (WLogReader* _self)
{
	assert (_self);

	return &_self->m_wstate;
}

/**
 * @brief Режимы сравнения scn шардов для перезапуска чтения журнала
 */
typedef enum WRCheck
{
	WRCHECK_LESS     = 0,
	WRCHECK_NOTEQUAL = 1
} WRCheck;

/**
 * @brief Нужно ли рестартовать чтение журнала для нового состояния шарда
 */
static inline bool
reader_restart_if_scn (const WLogReader* _self, u16 _sid, u64 _scn, WRCheck _c)
{
	assert (_self);
	assert (_sid < MAX_SHARDS);

	if (_c == WRCHECK_LESS)
		return _scn < reader_scn (_self, _sid);
	return _scn == reader_scn (_self, _sid);
}

/**
 * @brief Нужно ли перезапускать чтение журнала для нового состояния шардов
 */
static bool
reader_restart_if (const WLogReader* _self, const struct wlog_state* _wstate, WRCheck _c)
{
	assert (_self);
	assert (_wstate);

	//
	// Если текущее положение журнала не определено, то в любом случае надо
	// запуститься, чтобы начать его читать
	//
	if (_self->m_wstate.lsn == 0)
		return true;

	//
	// Иначе рестарт будет необходим только если один из шардов сдвинет
	// своё состояние назад до уже ранее прочитанной позиции
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (reader_restart_if_scn (_self, i, _wstate->scn[i], _c))
			return true;
	}

	//
	// Во всех остальных случаях можно продолжать читать журнал с
	// текущей позиции. Когда-нибудь дойдём и до заданной или (для
	// фильтра) этот шард вообще не нужен
	//
	return false;
}

/**
 * @brief Установить @a scn для заданного шарда с возвратом предыдущего
 *        значения
 *
 * Реализуем в виде отдельной функции, чтобы можно было вызывать без
 * виртуализации.
 */
static u64
reader_scn_set (WLogReader* _self, u16 _sid, u64 _scn)
{
	assert (_sid < MAX_SHARDS);

	u64 scn = reader_scn (_self, _sid);

	//
	// Пересчитываем кэш если установлено новое значение состояния
	// шарда и изменилась фильтрация (если просто изменилось значение,
	// то количество незафильтрованных шардов не поменялось)
	//
	if ((scn != _scn) && ((scn == UINT64_MAX) || (_scn == UINT64_MAX)))
		_self->m_scount_cache = UINT16_MAX;

	_self->m_wstate.scn[_sid] = _scn;
	return scn;
}

/**
 * @brief Общее число загружаемых шардов
 *
 * В идеале здесь бы тоже поставить const для @a _self, но
 * в Objective-C нет mutable переменных объекта как в C++.
 */
static u16
reader_scount (WLogReader* _self)
{
	assert (_self);

	if (_self->m_scount_cache > MAX_SHARDS)
	{
		_self->m_scount_cache = 0;
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (reader_scn (_self, i) < UINT64_MAX)
				++_self->m_scount_cache;
		}
	}

	return _self->m_scount_cache;
}

/**
 * @brief Общее число шардов с неопределённым состоянием
 */
static u16
reader_zcount (const WLogReader* _self)
{
	u16 zcount = 0;
	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		if (reader_scn (_self, i) == 0)
			++zcount;
	}

	return zcount;
}

/**
 * @brief Следующий идентификатор загружаемого шарда
 *
 * Для поиска первого идентификатора следует установить @a _sid равным
 * @a SHARD_ID_UNDEFINED. Для всех последующих --- значение последнего
 * из ранее найденных шардов.
 */
static u16
reader_nsid (const WLogReader* _self, u16 _sid)
{
	assert (_self);
	assert ((_sid == SHARD_ID_UNDEFINED) || (_sid < MAX_SHARDS));

	if (_sid < MAX_SHARDS)
		++_sid;
	else
		_sid = 0;

	for (u16 i = _sid; i < MAX_SHARDS; ++i)
	{
		if (reader_scn (_self, i) < UINT64_MAX)
			return i;
	}

	return SHARD_ID_UNDEFINED;
}

/**
 * @brief Текущее состояние загрузчика
 */
static inline u16
reader_state (const WLogReader* _self)
{
	assert (_self);

	return _self->m_state;
}

/**
 * @brief Установить новое состояние загрузчика с возвратом предыдущего
 */
static inline u16
reader_state_set (WLogReader* _self, u16 _state)
{
	assert (_self);

	u16 state = _self->m_state;
	_self->m_state = _state;
	return state;
}

/**
 * @brief Добавить заданный набор флагов к состоянию загрузчика с возвратом
 *        предыдущего
 */
static inline u16
reader_state_add (WLogReader* _self, u16 _add)
{
	assert (_self);

	u16 state = _self->m_state;
	_self->m_state |= _add;
	return state;
}

/**
 * @brief Проверка необходимости обработки записи и трек чтения журнала
 */
static bool
reader_process_if (WLogReader* _self, const struct row_v14* _row)
{
	assert (_self);
	assert (_row);

	bool process = true;

	u16 tag_type = (_row->tag&TAG_TYPE_MASK);
	if (tag_type != TAG_TYPE_SYS)
	{
		//
		// Запоминаем параметры последней загруженной записи
		//
		// @a scn здесь не поменяется, если он был больше или равен @a scn
		// записи
		//
		// А вот @a lsn здесь может откатиться назад при переключении между
		// снапшотом и журналом
		//
		// Но при этом фильтрацию по @a scn нужно делать до установки
		// параметров новой записи, так как этот фильтр завязан на сравнении
		// последнего достигнутого @a scn на предыдущих шагах до перехода
		// к новой записи
		//
		// Фильтруем записи шарда по @a scn если шард записи определён
		//
		if (_row->shard_id != SHARD_ID_UNDEFINED)
		{
			//
			// Для снапшота
			//
			if (tag_type == TAG_TYPE_SNAP)
			{
				//
				// Грузим данные для шардов либо с начальным нулевым @a scn,
				// либо с равным. Таким образом при перезагрузке снапшота
				// возможна повторная обработка ранее обработанных записей,
				// но код log_io_raft с этим должен справиться и обрабатывать
				// только новые для него записи
				//
				if ((reader_scn (_self, _row->shard_id) != 0) && (_row->scn != reader_scn (_self, _row->shard_id)))
					process = false;
			}
			//
			// Для лога
			//
			else
			{
				//
				// Для самоподтверждаемых записей
				//
				if (_row->scn == _row->ssn)
				{
					//
					// Фильтруем все записи до текущего @a scn включительно
					// исключая любые повторы
					//
					if (_row->scn <= reader_scn (_self, _row->shard_id))
						process = false;
				}
				//
				// Для несамоподтверждаемых записей
				//
				else
				{
					//
					// Повторно пропускаем записи с тем же @a scn фильтруя
					// только те, которые меньше. Код log_io_raft сам разберётся
					// в отсечке повторно пришедшего
					//
					if (_row->scn < reader_scn (_self, _row->shard_id))
						process = false;
				}
			}

			//
			// Состояние журнала по щардам меняем только в большую сторону
			//
			if (_self->m_wstate.scn[_row->shard_id] < _row->scn)
				_self->m_wstate.scn[_row->shard_id] = _row->scn;
		}

		//
		// @a lsn учитываем для всех записей журнала, так мы можем
		// прыгать по журналу вперёд/назад
		//
		_self->m_wstate.lsn = _row->lsn;
	}

	//
	// FIXME: трассировка команды shard_alter. Для удаления после отладки
	//
	if (_row->tag == (shard_alter|TAG_TYPE_XLOG))
	{
		if (process)
			say_info ("%s: shard:%"PRIu16" process '%s'", __func__, _row->shard_id, xlog_tag_to_a (_row->tag, NULL));
		else
			say_info ("%s: shard:%"PRIu16" filter out '%s'", __func__, _row->shard_id, xlog_tag_to_a (_row->tag, NULL));
	}

	return process;
}

/**
 * @brief Проверить не прервана ли нить загрузки и если да, то установить флаг
 *        XLOG_REARED_STATE_ABORT, а если нет, то установить заданный флаг
 */
static bool
reader_is_done (WLogReader* _self, u16 _state)
{
	assert (_self);

	bool is_done = fiber_is_cancelled (fiber);

	if (is_done)
		reader_state_add (_self, WLOG_READER_STATE_ABORT);
	else
		reader_state_add (_self, _state);

	return is_done;
}

/**
 * @brief Начало загрузки данных
 */
static void
reader_load_begin (WLogReader* _self)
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
	// Вызываем специфичную для загрузчика настройку перед началом
	// загрузки данных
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
reader_load_done (WLogReader* _self)
{
	assert (_self);

	//
	// Вызываем специфичную для загрузчика очистку использованных ресурсов
	//
	[_self load_done];

	//
	// Освобождаем ранее захваченную ссылку на загрузчик
	//
	[_self release];
}

/**
 * @brief Универсальная реализация функции load:timeout:
 *
 * @return true, если в процессе загрузки получена записи wlog_cut|TAG_SYS
 *         и false во всех остальных случаях (расшифровка делается с помощью
 *         анализа флагов состояния загрузчика)
 *
 * Данная функция может применяться к одному и тому же @a _reader любое число
 * раз, так как он помнит своё состояние.
 */
static bool
reader_load (WLogReader* _self, id<RecoverRow> _recovr, ev_tstamp _timeout)
{
	assert (_self);
	assert (_recovr);
	assert (_timeout >= 0);

	//
	// Если при инициализации/работе загрузчика возникла неустранимая
	// ошибка, то ничего не делаем, просто выходим
	//
	if (reader_state (_self)&WLOG_READER_STATE_FAIL)
	{
		say_error ("%s: %s reader is not ready (state:%"PRIu16")", __func__,
				   ([_self source] == SHARD_ROW_LOCAL) ? "local" : "remote",
				   reader_state (_self));
		return false;
	}

	//
	// Счётчик обработанных записей для периодического вывода информации
	//
	int row_count = 0;

	//
	// Время отправки на recovery очередной записи
	//
	ev_tstamp recovt = ev_now ();

	//
	// Начинаем загрузку данных
	//
	reader_load_begin (_self);

	//
	// Начинаем циклы загрузки/обработки записей
	//
	while (reader_scount (_self) > 0)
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
		// Пока загрузчик находится в рабочем состоянии
		//
		while ((reader_state (_self) == 0) && (reader_scount (_self) > 0))
		{
			//
			// Очередная запись
			//
			const struct row_v14* row = [_self fetch];

			//
			// Если записей больше нет, то можно чистить память или прерывать
			// работу или переходить к ожиданию следующих записей
			//
			if (!row)
			{
				i32 limit = cfg.long_op_batch_limit;
				if (limit < 1000)
					limit = 1000;
				if (((row_count + 1)%limit) == 0)
					fiber_gc ();

				//
				// Если не смогли за заданное время отправить на recovery
				// больше ни одной записи, то прерываемся по таймауту
				// отсутствия данных
				//
				if (_timeout > BACKEND_MINTIME)
				{
					if ((recovt + _timeout) < ev_now ())
					{
						reader_state_add (_self, WLOG_READER_STATE_NDTIMEOUT);
						reader_load_done (_self);
						return false;
					}
				}

				//
				// Загруженные записи закончились, переходим к загрузке
				// следующих
				//
				break;
			}

			//
			// Каждые 1M записей выводим в лог информацию о загрузке
			//
			if ((++row_count%(1*1024*1024)) == 0)
				say_info ("%.1fM rows loaded", (double)row_count/(1*1024*1024));

			//
			// Если пришло сообщение, что записей в журнале пока больше нет,
			// то прерываем загрузку. На обработку в @a _recovr эту запись
			// не отправляем. За это отвечает код, который вызвал данную
			// функцию
			//
			// @warning Сам WLogReader при загрузке не рассылает сообщения
			//          wlog_cut|TAG_SYS подключённому к нему @a _recovery, а просто
			//          завершает загрузку с возвратом true или false, что даёт
			//          возможность тому, кто запустил загрузку, отличить ошибку
			//          загрузки от завершения по wlog_cut|TAG_SYS и реализовать
			//          собственную стратегию рассылки управляющих сообщений
			//
			if (row->tag == (wlog_cut|TAG_TYPE_SYS))
			{
				//
				// FIXME: трассировка команды wlog_cut. Для удаления после отладки
				//
				say_info ("%s: shard:%"PRIu16" got '%s'", __func__, row->shard_id, xlog_tag_to_a (row->tag, NULL));

				reader_load_done (_self);
				return true;
			}

			//
			// Если пришёл keepalive, то его пропускаем. Он нужен только для
			// того, чтобы не вылететь по таймауту при ожидании данных от
			// фидера. А данных от фидера может не быть хотя бы из-за фильтрации
			// и данная запись позволяет различить две ситуации -- отсутствие
			// данных и потерю связи
			//
			if (row->tag == (nop|TAG_TYPE_SYS))
				continue;

			//
			// Трек чтения журнала и проверка на необходимость дальнейшей
			// обработки записи
			//
			if (!reader_process_if (_self, row))
				continue;

			//
			// nop|TAG_XLOG генерируется только для принудительного увеличения
			// @a lsn журнала, больше она ни для чего не нужна, пропускаем
			//
			if ((row->tag == (nop|TAG_TYPE_XLOG)) && (row->shard_id == SHARD_ID_UNDEFINED))
				continue;

			//
			// FIXME: трассировка команды shard_alter. Для удаления после отладки
			//
			if (row->tag == (shard_alter|TAG_TYPE_XLOG))
			{
				say_info ("%s: shard:%"PRIu16" got '%s'", __func__, row->shard_id, xlog_tag_to_a (row->tag, NULL));
			}

			//
			// Передаём запись для обработки с проверкой результата
			//
			if (![_recovr recover_row:row source:_self])
			{
				reader_state_add (_self, WLOG_READER_STATE_ABORT);
				reader_load_done (_self);
				return false;
			}

			//
			// Запись отправили на обработку, обновляем время
			//
			recovt = ev_now ();
		}
	}

	//
	// Если все шарды оказались зафильтрованы, то это эквивалентно
	// прерыванию загрузки
	//
	reader_state_add (_self, WLOG_READER_STATE_ABORT);
	reader_load_done (_self);
	return false;
}

-(WLogReader*)
init
{
	[super init];

	//
	// Изначально кэш не посчитан
	//
	m_scount_cache = UINT16_MAX;
	return self;
}

-(id)
free
{
	return [super free];
}

-(WLogReader*)
restart_with_wstate:(const struct wlog_state*) _wstate
{
	//
	// Если состояние не задано, то ничего не меняем
	//
	if (_wstate)
	{
		//
		// Здесь просто копируем новое состояние шардов
		//
		// lsn не копируем, его переключение и проверка это зона
		// ответственности классов, обеспечивающих чтение данных
		//
		memcpy (m_wstate.scn, _wstate->scn, sizeof (m_wstate.scn));

		//
		// Сбрасываем кэш, чтобы заново просчитать число загружаемых шардов
		//
		m_scount_cache = UINT16_MAX;
	}

	return self;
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

-(u8)
source
{
	panic ("must be reimplemented in subclass");
	return -1;
}

-(const struct wlog_state*)
wstate
{
	return 	&m_wstate;
}

-(u16)
scount
{
	return reader_scount (self);
}

-(u64)
set:(u16)_sid scn:(u64)_scn
{
	(void)_sid;
	(void)_scn;

	panic ("%s: can't be called", __func__);
	return 0;
}

-(u16)
state
{
	return reader_state (self);
}

-(bool)
load:(id<RecoverRow>)_recovr timeout:(ev_tstamp)_timeout
{
	return reader_load (self, _recovr, _timeout);
}
@end

@implementation WLogReaderLocal
/**
 * @brief Закрыть @a m_xlog и сбросить соответствующую переменную
 */
static inline void
reader_local_xlog_close (WLogReaderLocal* _self)
{
	assert (_self);

	xlog_free (_self->m_xlog);
	_self->m_xlog = nil;
}

/**
 * @brief Проверка на "дырки" в последовательности записей в локальном
 *        снапшоте/журнале
 */
static void
reader_local_gap (WLogReaderLocal* _self, struct row_v14* _row)
{
	if (cfg.panic_on_lsn_gap && _self->m_xlog && _row)
	{
		u16 tag_type = _row->tag&TAG_TYPE_MASK;
		if (tag_type != TAG_TYPE_SYS)
		{
			u64 lsn = reader_lsn (_self);

			//
			// Сначала проверяем журнал, так как таких записей в течении работы
			// программы больше
			//
			if (xlog_type (_self->m_xlog) == TAG_TYPE_XLOG)
			{
				//
				// Проверяем соответствие тэга файлу
				//
				if (tag_type != TAG_TYPE_XLOG)
					panic ("%s: incompatible row->tag:%s with type:%"PRIu16
						   " in file:%s", __func__, xlog_tag_to_a (_row->tag, NULL),
						   xlog_type (_self->m_xlog), xlog_filename (_self->m_xlog));

				//
				// Все записи в логе должны иметь lsn на единицу больше
				// предыдущего
				//
				if ((lsn + 1) != _row->lsn)
					panic ("%s: xlog gap in lsn found %"PRIu64"->%"PRIu64
						   " in file:%s", __func__, lsn, _row->lsn,
						   xlog_filename (_self->m_xlog));
			}
			else if (xlog_type (_self->m_xlog) == TAG_TYPE_SNAP)
			{
				//
				// Проверяем соответствие тэга файлу
				//
				if (tag_type != TAG_TYPE_SNAP)
					panic ("%s: incompatible row->tag:%s with filetype:%"PRIu16
						   " in file:%s", __func__, xlog_tag_to_a (_row->tag, NULL),
						   xlog_type (_self->m_xlog), xlog_filename (_self->m_xlog));

				//
				// Все записи в файле снапшота должны иметь один и тот же lsn
				//
				if (lsn != _row->lsn)
					panic ("%s: snap gap in lsn found %"PRIu64"->%"PRIu64
						   " in file:%s", __func__, lsn, _row->lsn,
						   xlog_filename (_self->m_xlog));
			}
		}
	}
}

/**
 * @brief Размер закэшированных данных
 */
static inline size_t
reader_local_cache_size (WLogReaderLocal* _self)
{
	assert (_self);

	return _self->m_row_cache ? sizeof (*_self->m_row_cache) + _self->m_row_cache->len : 0;
}

/**
 * @brief Обратный вызов при появлении данных в файле
 *
 * Просто настраивает асинхронную передачу управления заданной нити
 * и выходит.
 */
static inline void
reader_local_xlog_follow_cb (ev_stat* _stat, int _revents _unused_)
{
	assert (fiber == sched);
	assert (_stat && _stat->data);

	fiber_wake ((Fiber*)_stat->data, _stat);
}

-(WLogReaderLocal*)
init
{
	[super init];

	return self;
}

-(WLogReaderLocal*)
restart_with_wstate:(const struct wlog_state*)_wstate
{
	//
	// Проверяем необходимость перезапуска чтения журнала
	//
	// Для упрощения запуска чтения локального журнала при начальной
	// загрузке задание NULL считаем признаком принудительного
	// перезапуска чтения журнала с текущей позиции, которая при
	// создании объекта равна полностью неопределённому состоянию
	//
	// Поскольку у нас в журнал даже для шардов, в которые очень редко
	// что-то пишется не реже чем раз в nop_hb_delay секунды генерируется
	// автоматическая запись nop, то большого разхождения по времени
	// между сменами состояних шарда не будет. Поэтому можно оптимизировать
	// рестарт чтения журнала только состояниями, которые отматывают
	// позицию чтения назад. До позиции чтения вперёд постепенно дойдём
	// с текущей позиции, она не должна быть далеко впереди, а в случае
	// задания фильтра на шард она вообще не нужна
	//
	bool restart = !_wstate || reader_restart_if (self, _wstate, WRCHECK_LESS);

	//
	// В любом случае устанавливаем новое состояние. Даже если рестартовать
	// чтение журнала нет необходимости всё равно нужно задать новые состояния
	// шардов, возможно часть шардов отфильтровали или переставили на более
	// поздние позиции
	//
	[super restart_with_wstate:_wstate];

	//
	// Если нужно перезапустить чтение журнала
	//
	if (restart)
	{
		//
		// Если мы грузим снапшот, то необходимо откатить загрузку
		// в начало этого же снапшота. Изменять снапшот нельзя, так
		// как это нарушит загрузку шарда, который ещё не до конца
		// из него загрузился
		//
		if (m_xlog && (xlog_type (m_xlog) == TAG_TYPE_SNAP))
		{
			m_xlog = xlog_reopen_for_read (m_xlog, NULL);
			//
			// Если переоткрытие файла снапшота не удалось
			//
			if (!m_xlog)
			{
				say_error ("%s: can't reopen snapshot file", __func__);
				reader_state_add (self, WLOG_READER_STATE_FAIL);
			}
		}
		//
		// Если текущего файла нет или он является файлом лога
		//
		else
		{
			//
			// Закрываем текущий файл, если он открыт
			//
			reader_local_xlog_close (self);

			//
			// Если в новом состоянии журнала есть хоть один шард в неопределённом
			// состоянии, то необходимо начинать загрузку со снапшота с lsn не
			// более заданного. В log_io_raft шарды в уже загруженном состоянии
			// отфильтруют ненужные им данные снапшота, если они до них даже и
			// дойдут
			//
			if (reader_zcount (self) > 0)
			{
				m_xlog = xdir_find_with_wstate (g_snap_dir, XLOG_MODE_ASYNC, cfg.xlog_io_rate_limit,
												reader_wstate_const (self));
				//
				// Файла снапшота может не быть, если это запуск на пустом
				// журнале, поэтому уровень сообщения info, чтобы не пугать
				// админов
				//
				if (!m_xlog)
				{
					say_info ("%s: no snapshot file found for lsn:%"PRIu64,
							  __func__, reader_wstate_const (self)->lsn);
					reader_state_add (self, WLOG_READER_STATE_FAIL);
				}
			}
			//
			// Иначе если все из неотфильтрованных шардов имеют ненулевые
			// состояния, то грузимся с наиболее подходящего файла лога c
			// a lsn не более заданного
			//
			else if (reader_scount (self) > 0)
			{
				//
				// Файла лога может и не быть, если в журнале есть только
				// снапшоты. При этом менять lsn загрузчика не нужно, так
				// как новый файл лога должен начаться точно после lsn
				// снапшота
				//
				m_xlog = xdir_find_with_wstate (g_wlog_dir, XLOG_MODE_ASYNC, cfg.xlog_io_rate_limit,
												&m_wstate);
			}
			//
			// Если все шарды отфильтрованы, то никаких файлов не открываем,
			// reader_load для такого загрузчика не будет пытаться читать
			// записи, так что можно не дёргаться
			//
			else
			{
				reader_wstate (self)->lsn = 0;
			}
		}

		//
		// Устанавливаем текущий lsn по открытому файлу журнала
		//
		if (m_xlog)
			reader_wstate (self)->lsn = xlog_lsn (m_xlog);
	}

	reader_is_done (self, 0);
	return self;
}

-(id)
free
{
	reader_local_xlog_close (self);

	return [super free];
}

-(u64)
set:(u16)_sid scn:(u64)_scn
{
	//
	// Если установка данного _scn не приведёт к необходимости
	// рестарта загрузки журнала (то есть заданный _scn больше
	// либо равен текущему), то просто устанавливаем новый _scn
	//
	if (!reader_restart_if_scn (self, _sid, _scn, WRCHECK_LESS))
		return reader_scn_set (self, _sid, _scn);

	//
	// Получаем предыдущее значение scn, устанавливаем новое и
	// принудительно перезапускаем загрузку
	//
	u64 scn = reader_scn_set (self, _sid, _scn);
	[self restart_with_wstate:NULL];
	return scn;
}

//
// Паниковать в данном методе нельзя, так как фидер, который будет
// использовать для чтения локальных данных этот класс, в любом
// случае должен отправить что-то вразумительное клиенту, а не
// просто свалиться
//
-(size_t)
recv:(ev_tstamp)_timeout
{
	//
	// Если у нас открыт файл снапшота/лога и ранее прочитанные данные
	// полностью забраны на обработку, то пытаемся загрузить новую запись
	//
	if (m_xlog && !m_row_cache)
		m_row_cache = xlog_fetch_row (m_xlog);
	if (reader_is_done (self, 0))
		return 0;

	//
	// Если есть запись в кэше, то сообщаем, что её можно забрать для
	// обработки
	//
	if (m_row_cache)
		return reader_local_cache_size (self);

	//
	// Максимальный lsn файла лога. Может быть равен 0, если ни одного
	// файла лога в журнале нет
	//
	// Данное число нужно для того, чтобы обнаруживать "дырки" в журнале
	// и корректно обрабатывать случай, когда есть только снапшот
	//
	// Данное сканирование достаточно эффективно, так как список файлов
	// лога меняется относительно редко и перезагружается только один
	// раз на процесс для всех существующих в нём загрузчиков
	//
	u64 glsn = xdir_greatest_lsn (g_wlog_dir);

	//
	// lsn снапшота/лога. Для снапшота здесь - всегда 0 чтобы быть меньше
	// lsn любого файла лога, если они есть
	//
	// Из-за того, что реакция на изменение списка файлов в каталоге логов
	// может задержаться, а открытие новых файлов логов выполняется по
	// появлению файла с предопределённым именем, может получиться так,
	// что glsn окажется меньше xlsn. В этом случае считаем, что текущий
	// файл лога и есть файл лога с максимальным lsn
	//
	u64 xlsn = 0;
	if (m_xlog && (xlog_type (m_xlog) == TAG_TYPE_XLOG))
	{
		xlsn = xlog_lsn (m_xlog);
		if (glsn < xlsn)
			glsn = xlsn;
	}

	//
	// Проверяем, что закончились записи в последнем файле лога (или в
	// снапшоте и при этом файлов лога вообще нет)
	//
	// Если мы читали записи из снапшота и есть хоть один файл лога, то
	// данная проверка даст false и мы перейдём к отдельной обработке
	// отсутствия записей в файле снапшота при наличии файлов лога без
	// рассылки wlog_cut|TAG_SYS
	//
	// Поскольку к завершению записей в файле снапшота при отсутствии файлов
	// лога и завершению записей в последнем файле лога привязана генерация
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
		if (m_xlog && (xlog_type (m_xlog) == TAG_TYPE_SNAP))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__,
					   xlog_filename (m_xlog));
			reader_state_add (self, WLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Если мы ещё не отправляли wlog_cut|TAG_SYS для последней прочитанной
		// позиции журнала, то отправляем его
		//
		// Здесь получится, что если файлов лога нет и мы закончили чтение
		// снапшота, то отправляем данное сообщение, чтобы указать, что и
		// журнал тоже закончился вместе со снапшотом
		//
		if (m_wlog_cut_lsn < reader_lsn (self))
		{
			m_wlog_cut_lsn = reader_lsn (self);
			m_row_cache    = control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_TYPE_SYS,
										  0, NULL, fiber->pool);

			return reader_local_cache_size (self);
		}
	}

	//
	// Если закончились записи в файле снапшота и при этом есть файлы
	// лога (если файлов лога нет, то файл снапшота будет закрыт на
	// предыдущем шаге и сюда мы не попадём)
	//
	if (m_xlog && (xlog_type (m_xlog) == TAG_TYPE_SNAP))
	{
		//
		// Если записей в файле больше нет, но мы не дошли до маркера
		// конца файла, то это значит, что файл снапшота порушен
		//
		if (!xlog_eof (m_xlog))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__,
					   xlog_filename (m_xlog));
			reader_state_add (self, WLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Всё нормально, закрываем файл снапшота
		//
		reader_local_xlog_close (self);

		//
		// Теперь нужно попробовать открыть файл лога, начиная с которого
		// можно получить новые состояния шардов начиная от тех, на которых
		// закончилось чтение файла снапшота и с учётом lsn файла снапшота,
		// чтобы учесть состояние загруженных именно из него шардов
		//
		m_xlog = xdir_find_with_wstate (g_wlog_dir, XLOG_MODE_ASYNC, cfg.xlog_io_rate_limit,
										reader_wstate_const (self));

		//
		// Если файл лога открыть не удалось, то проверяем причину
		//
		if (!m_xlog)
		{
			if (!reader_is_done (self, WLOG_READER_STATE_FAIL))
				say_error ("%s: xlog containing required scns not found", __func__);
			return 0;
		}

		//
		// Хотя бы одна запись в файле лога должна быть, так как он
		// создаётся (убирается расширение .inprogress) только когда в
		// него сохранена первая запись и данные зафиксированы на диске
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			if (!reader_is_done (self, WLOG_READER_STATE_FAIL))
				say_error ("%s: unrecoverable error in xlog '%s' found. No valid "
						   "rows in xlog file", __func__, xlog_filename (m_xlog));
			return 0;
		}

		//
		// Сбрасываем текущий lsn в lsn, соответствующий открытому файлу
		// лога. Все записи должны соответствовать правилу, которое проверяет
		// reader_local_gap
		//
		reader_wstate (self)->lsn = xlog_lsn (m_xlog);

		//
		// Первая запись лога прочитана, отправляем её на обработку
		//
		// То, что здесь могут быть откаты и по lsn и по scn шардов не
		// страшно, эти записи будeт фильтровать reader_load и сами шарды
		//
		return reader_local_cache_size (self);
	}

	//
	// Закончились записи в файле лога, который не является последним
	//
	// Случай с последним файлом лога мы обработали ранее и здесь уже
	// делать с ним нечего, только пропустить далее на ожидание появления
	// в нём новых записей)
	//
	if (m_xlog && (xlsn < glsn))
	{
		//
		// Снапшота здесь быть не может, так как он либо будет закрыт ранее
		// и произойдёт переключение на файл лога из которого будет загружена
		// первая запись либо процедура завершится по ошибке
		//
		assert (xlog_type (m_xlog) == TAG_TYPE_XLOG);

		//
		// Поскольку запись файлов лога идёт в параллельном процессе между
		// тем, как мы прочитали список файлов логов и тем, когда мы дошли
		// сюда этот файл логов мог получить дополнительные записи или хотя
		// бы маркер конца файла. Что бы эти записи не потерять или корректно
		// выйти на маркер конца файла пытаемся прочитать ещё одну запись
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (reader_is_done (self, 0))
			return 0;
		if (m_row_cache)
			return reader_local_cache_size (self);

		//
		// Если записей нет, но файл всё ещё не завершён, то это значит,
		// что файл лога не был корректно закрыт. Однако мало ли, может
		// это было связано с выключением машины и дальше журнал корректно
		// продолжится. Поэтому здесь просто сообщаем об этом факте и
		// пытаемся продолжить чтение журнала, так как его непрерывность
		// контролируется дальше по LSN
		//
		if (!xlog_eof (m_xlog))
			say_warn ("%s: xlog file '%s' is not correctly closed", __func__,
					  xlog_filename (m_xlog));

		//
		// Закрываем файл лога
		//
		reader_local_xlog_close (self);

		//
		// Пытаемся переключиться на файл лога, содержащего следующую запись
		// за ранее прочитанной
		//
		// Здесь именно xdir_open_for_read, так как журнал должен содержать
		// последовательность записей с монотонно возрастающим lsn и здесь
		// мы заранее можем предсказать, какой должен быть файл
		//
		m_xlog = xdir_open_for_read (g_wlog_dir, XLOG_MODE_ASYNC, cfg.xlog_io_rate_limit,
									 reader_lsn (self), NULL);

		//
		// Если переключиться не удалось, то надо проверить причину
		//
		// Если нить не прервана, то это значит, что следующий файл лога
		// удалён или ранее читаемый повреждён так, что некоторые записи из
		// него не читаются но сохранились более поздние. В этом случае журнал
		// порушен окончательно и бесповоротно и нужно вмешательство админов
		// чтобы его привести в устраивающее их и читаемое состояние
		//
		if (!m_xlog)
		{
			if (!reader_is_done (self, WLOG_READER_STATE_FAIL))
			{
				if (!cfg.log_no_volatile)
					say_error ("%s: xlog file with lsn %"PRIu64" is missed",
							   __func__, reader_lsn (self) + 1);
				else
					say_error ("%s: xlog file with lsn --- is missed",
							   __func__);
			}
			return 0;
		}

		//
		// Хотя бы одна запись в файле лога должна быть, так как он создаётся
		// только когда в него сохранена запись с lsn, равным lsn файла лога
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			if (!reader_is_done (self, WLOG_READER_STATE_FAIL))
				say_error ("%s: unrecoverable error in xlog '%s' found. No valid "
						   "rows in xlog file", __func__, xlog_filename (m_xlog));
			return 0;
		}

		//
		// Обычная первая запись файла лога, у которой lsn следует ровно за lsn
		// предыдущей записи. Это самый нормальный случай переключения между
		// файлами лога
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
	// Здесь мы оказываемся, если прочитали все записи из журнала и отправили
	// wlog_cut|TAG_SYS, но при этом последний файл лога ещё не окончательно
	// закрыт и нас попросили прочитать ещё записи из него, когда они появятся
	//
	if (m_xlog)
	{
		assert (xlog_type (m_xlog) == TAG_TYPE_XLOG);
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
			// FIXME: здесь потенциально может быть ситуация, что пока мы
			//        висели на обновлении файла тот, кто в него писал, упал
			//        его подняли и он продолжил писать уже в новый файл.
			//        В этом случае мы здесь завершимся по таймауту так как
			//        новых данных в файле уже не появится никогда
			//
			void* w = yield ();

			//
			// Отключаемся от файла
			//
			xlog_follow (m_xlog, NULL, NULL);

			//
			// Отключаем асинхронную передачу управление на случай, если
			// нам передали управление по таймауту или прерыванию когда
			// уже поместили в очередь на асинхронную передачу управления,
			// но ещё до самой передачи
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
					reader_state_add (self, WLOG_READER_STATE_ABORT);
				else if (w == &timeout)
					reader_state_add (self, WLOG_READER_STATE_TIMEOUT);
				return 0;
			}

			//
			// Иначе появились новые данные. Но это не обязательно полная
			// запись, может пока сохранён только кусок или сохранили маркер
			// конца файла
			//
			m_row_cache = xlog_fetch_row (m_xlog);
			if (reader_is_done (self, 0))
				return 0;
			if (m_row_cache)
				return reader_local_cache_size (self);

			//
			// Если вдруг оказалось, что вместо записи в файл был сохранён
			// маркер конца файла, то нам надо попытаться прочитать записи
			// из следующего файла или дождаться его появления за оставшееся
			// время (ситуации когда новый файл появился, но записи в нём
			// нет быть не может)
			//
			// Собственно всё это реализует следующий код, поэтому просто
			// закрываем текущий файл лога и прерываем цикл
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
	// Здесь мы оказываемся, если прочитали все записи из журнала и отправили
	// wlog_cut|TAG_SYS. При этом последний файл журнала был закрыт, но нас
	// попросили прочитать ещё записи из журнала, когда они появятся
	//
	if (!m_xlog)
	{
		//
		// Если не был загружен снапшот, то дальше работать бесполезно, хотя
		// бы один снапшот должен быть
		//
		if (reader_lsn (self) == 0)
		{
			say_error ("%s: unrecoverable error. No snap file found", __func__);
			reader_state_add (self, WLOG_READER_STATE_FAIL);
			return 0;
		}

		//
		// Запускаем ресканирование журнала на предмет появления нужного
		// файла лога
		//
		for (;;)
		{
			//
			// Пытаемся открыть следующий файл лога
			//
			m_xlog = xdir_open_for_read (g_wlog_dir, XLOG_MODE_ASYNC, cfg.xlog_io_rate_limit,
										 reader_lsn (self), NULL);
			if (reader_is_done (self, 0))
				return 0;

			//
			// Если удалось, то читаем запись из него
			//
			if (m_xlog)
			{
				//
				// Если записи в нём нет, то это сбой журнала
				//
				m_row_cache = xlog_fetch_row (m_xlog);
				if (!m_row_cache)
				{
					if (!reader_is_done (self, WLOG_READER_STATE_FAIL))
						say_error ("%s: unrecoverable error in xlog '%s' found. "
								   "No valid rows in xlog file", __func__,
								   xlog_filename (m_xlog));
					return 0;
				}

				return reader_local_cache_size (self);
			}

			//
			// Если время ожидания истекло, то завершаем сканирование
			//
			if ((_timeout > 0) && (deadline < ev_now ()))
			{
				reader_state_add (self, WLOG_READER_STATE_TIMEOUT);
				break;
			}

			//
			// Считаем, сколько нам ещё надо подождать чтобы по максимуму
			// использовать заданный таймаут (если он задан конечно)
			//
			ev_tstamp rescan_timeout = cfg.wal_rescan_interval;
			if ((_timeout > 0) && (deadline < (ev_now () + cfg.wal_rescan_interval)))
				rescan_timeout = deadline - ev_now ();

			//
			// Повисаем на ожидании истечения таймаута между ресканированиями
			// каталога файлов лога. Если нас принудительно прервали, то
			// завершаемся
			//
			if (fiber_sleep (rescan_timeout) != 0)
			{
				reader_state_add (self, WLOG_READER_STATE_ABORT);
				return 0;
			}

			//
			// Иначе переходим к очередной попытке открыть файл лога и проверке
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
	// Проверяем последовательность прочитанных записей
	//
	reader_local_gap (self, m_row_cache);

	//
	// Берём то, что закэшировали в recv: и очищаем кэш
	//
	struct row_v14* row = m_row_cache;
	m_row_cache = NULL;
	return row;
}

-(u8)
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
 * @brief Размер блока под имя фильтра для версии 2
 */
#define REPLICATION_FILTER_NAME_LEN 32

/**
 * @name Типы фильтров для версии 2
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
 * @brief Фильтр реализован в виде C-процедуры и идентифицируется именем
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
	 * @brief @a lsn или @a scn для начала загрузки в зависимости
	 *        от фильтра
	 */
	i64 scn;

	/**
	 * @brief Имя фильтра
	 *
	 * В настоящий момент используется только имя "shard" или
	 * пустое имя.
	 */
	char filter[REPLICATION_FILTER_NAME_LEN];

	/**
	 * @brief Тип фильтра
	 *
	 * Для загрузки данных всех шардов используется тип фильтра
	 * FILTER_TYPE_ID с заданием @a scn для указания грузить ли
	 * снапшот (@a scn == 0) или начинать с определённого @a lsn
	 * лога (@a scn > 0).
	 *
	 * Для загрузки конкретного шарда - тип фильтра FILTER_TYPE_C
	 * и имя фильтра "shard". При этом в качестве @a scn задаётся
	 * @a scn шарда. Если он равен 0, то будет грузиться снапшот,
	 * если больше нуля, то загрузка начнётся с файла лога с
	 * максимальным @a lsn, который содержит данные шарда начиная
	 * с заданного @a scn.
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

@implementation WLogReaderRemote
/**
 * @brief Отправить запрос
 */
static ssize_t
reader_remote_send (int _fd, struct iproto* _req, const struct iovec* _iov, int _cnt)
{
	//
	// Расчитываем и корректируем размер запроса
	//
	_req->data_len = 0;
	for (int i = 0; i < _cnt; ++i)
		_req->data_len += _iov[i].iov_len;

	//
	// Конструируем полный вектор запроса
	//
	struct iovec iov[_cnt + 1];
	iov[0].iov_base = _req;
	iov[0].iov_len  = sizeof (*_req);
	memcpy (iov + 1, _iov, sizeof (*_iov)*_cnt);

	//
	// Отправляем запрос с ожиданием отправки без блокировки процесса
	// но с блокировкой нити
	//
	return fiber_writev (_fd, iov, nelem (iov), 0.0);
}

/**
 * @brief Закрыть соединение
 */
static int
reader_remote_close (WLogReaderRemote* _self)
{
	assert (_self);

	int fd = _self->m_fd;

	_self->m_fd         = -1;
	_self->m_handshaked = 0;
	_self->m_version    = 0;
	tbuf_reset (&_self->m_rbuf);

	return (fd < 0) ? 0 : close (fd);
}

/**
 * @brief Загрузка данных для протокола версии 2
 *
 * Грузить начиная со снапшота или из журнала определяется значением @a h2.scn,
 * если он равен 0, то загрузка всегда начинается со снапшота, если 1, то с
 * журнала. Как искать файл журнала если h2.scn не равен 0 определяется наличием
 * фильтра по шарду. Если фильтр задан, то поиск будет выполняться по @a scn
 * шарда, если нет, то @a h2.scn будет интерпретирован как @a lsn записи
 * журнала.
 */
static int
reader_remote_handshake_v2 (WLogReaderRemote* _self)
{
	assert (_self);

	//
	// Настраиваем заголовок запроса. Он для всех вариантов один и тот же
	//
	struct iproto req = {MSG_REPLICA, {0}, 0, 0};

	//
	// Если есть неотфильтрованные шарды
	//
	if (reader_scount (_self) > 0)
	{
		//
		// Идентификатор шарда в строковом представлении, завершённый '\0'
		//
		char s_sid[8] = {'\0'};

		//
		// Настраиваем базовые параметры запроса
		//
		// Сразу задаём указатели на все возможные данные, а уже в
		// зависимости от условий настраиваем отправлять их или нет
		//
		struct replication_handshake_v2 h2;
		memset (&h2, 0, sizeof (h2));
		h2.ver = 2;
		struct iovec data[] =
			{
				{&h2  , sizeof (h2)/*заголовок отправляем всегда*/},
				{s_sid, 0          /*по умолчанию не отправляем*/ }
			};

		//
		// Если число шардов, для которых нужно грузить данные равно одному,
		// то можно воспользоваться фильтром по шарду на сервере, чтобы не
		// гонять лишнее по сети. К сожалению для octopus3 так можно получить
		// данные только для одного шарда, ограничить данные по нескольким
		// нельзя. То есть либо всё и фильтруем локально либо один и фильтрует
		// отправитель
		//
		if (reader_scount (_self) == 1)
		{
			//
			// Шард, для которого нужно получить данные
			//
			u16 sid = reader_nsid (_self, SHARD_ID_UNDEFINED);

			//
			// Шард, для которого нужны данные, выводим в строковом виде
			//
			snprintf (s_sid, sizeof (s_sid) - 1, "%"PRIu16, sid);

			//
			// Донастраиваем параметры запроса. В зависимости от scn загрузка
			// начнётся либо со снапшота (scn == 0) или с лога (scn > 0)
			//
			h2.scn         = reader_scn (_self, sid);
			h2.filter_type = FILTER_TYPE_C;
			strncpy (h2.filter, "shard", sizeof (h2.filter) - 1);
			data[1].iov_len = h2.filter_arglen = strlen (s_sid) + 1;
		}
		//
		// Если число шардов, для которых нужно грузить данные больше одного,
		// то грузим все данные и фильтруем локально
		//
		else
		{
			h2.filter_type = FILTER_TYPE_ID;
			//
			// Здесь определение того грузимся ли со снапшота или из журнала
			// зависит от того, есть ли у нас шарды для загрузки из снапшота
			//
			// FIXME: может быть ситуация, что не дожидаясь завершения загрузки
			//        какого-то шарда или всех шардов из снапшота будет выдан
			//        запрос о перезапуске чтения. При этом если за это время
			//        в octopus3 был сброшен новый снапшот, то чтение начнётся
			//        с него и могут возникнуть проблемы из-за того, что
			//        недозагруженный шард в итоге не сможет корректно загрузиться
			//        из-за смешивания разных состояний (если между снапшотами
			//        на octopus3 оно изменилось, то это будет обнаружено кодом
			//        log_io_raft) или из-за того, что уже загруженные шарды
			//        обнаружат расхождение между своим состоянием и началом
			//        лога (если опять же состяние шарда на octopus3 изменилось
			//        между снапшотами, так как octopus3 после загрузки шарда
			//        с нового снапшота может переключиться на другой файл лога,
			//        нежели сделал бы это с предыдущего снапшота)
			//
			h2.scn = (reader_zcount (_self) > 0) ? 0 : reader_lsn (_self);
		}

		//
		// Для трека переключения со снапшота на журнал при загрузке данных
		// с octopus3 нам нужно определить, откуда мы грузимся в самом начале.
		// Так же настраиваем начальное значение m_snap_ssn для корректной
		// генерации ssn для записей из снапшота. К сожалению реально данный
		// финт ничего для octopus3 при загрузке снапшота не контролирует,
		// да собственно octopus3 и не позволяет проверить целостность
		// снапшота при загрузке
		//
		_self->m_tag_type = (h2.scn > 0) ? TAG_TYPE_XLOG : TAG_TYPE_SNAP;
		_self->m_prev_ssn = 0;

		//
		// Отправляем запрос
		//
		if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
		{
			say_debug ("%s: can't send handshake to:%s", __func__,
					   sintoa (&_self->m_peer));

			reader_is_done (_self, WLOG_READER_STATE_RETRY_LATER);
			reader_remote_close (_self);
			return -1;
		}
	}

	assert ("no shards, connection may be only closed" && false);
	return _self->m_fd;
}

/**
 * @brief Упаковка текущего состояния загрузчика в буфер в соответствии
 *        с протоколом "wlog"
 *
 * @return идентификатор шарда, для которого упакованы данные или
 *         @a SHARD_ID_UNDEFINED, если упакованы данные для более
 *         чем одного шарда
 */
static u16
reader_remote_encode_wstate (WLogReaderRemote* _self, struct tbuf* _out)
{
	//
	// Текущее состояние загрузчика
	//
	const struct wlog_state* wstate = reader_wstate_const (_self);

	//
	// Всегда пишем lsn, до которого добрался инстанс, присылающий данные
	// или 0, если ещё не было прислано ни одной записи
	//
	write_u64 (_out, wstate->lsn);

	//
	// Если scn всех шардов равны нулю, то можно отправить только lsn и
	// SHARD_ID_UNDEFINED в качестве идентификатора шарда, чтобы получить
	// данные по всем шардам инстанса
	//
	if (reader_zcount (_self) == MAX_SHARDS)
		return SHARD_ID_UNDEFINED;

	//
	// Подсчитываем число неотфильтрованных шардов
	//
	u16 scount = reader_scount (_self);

	//
	// Если все шарды отфильтрованы, кроме одного, то можно отправить только
	// его состояние и передать его идентификатор через заголовок запроса.
	// При этом если его состояние равно 0, то можно отправить только lsn
	// и идентификатот шарда в заголовке
	//
	if (scount == 1)
	{
		u16 sid = reader_nsid (_self, SHARD_ID_UNDEFINED);
		u64 scn = reader_scn (_self, sid);
		if (scn > 0)
			write_u64 (_out, scn);
		return sid;
	}

	//
	// В случае нескольких шардов, данные для которых нужно загрузить
	//
	if (scount > 1)
	{
		//
		// Если размер данных, требуемых для передачи всего массива scn меньше,
		// чем размер данных, требуемых для передачи массива пар {sid, scn},
		// то отправляем весь массив
		//
		if (sizeof (wstate->scn) <= (scount*(sizeof (u16) + sizeof (u64))))
		{
			tbuf_ensure (_out, sizeof (u16) + sizeof (wstate->scn));

			write_u16 (_out, MAX_SHARDS);
			tbuf_append (_out, wstate->scn, sizeof (wstate->scn));
		}
		//
		// Если более компактным будет отправить пары {sid, scn}
		//
		else
		{
			tbuf_ensure (_out, sizeof (u16) + scount*(sizeof (u16) + sizeof (u64)));

			write_u16 (_out, scount);
			for (u16 sid = reader_nsid (_self, SHARD_ID_UNDEFINED);
				 sid < SHARD_ID_UNDEFINED;
				 sid = reader_nsid (_self, sid))
			{
				write_u16 (_out, sid);
				write_u64 (_out, reader_scn (_self, sid));
			}
		}

		return SHARD_ID_UNDEFINED;
	}

	assert ("no shards, connection may be only closed" && false);
	return SHARD_ID_UNDEFINED;
}


/**
 * @brief Загрузка данных для протокола версии 3
 */
static int
reader_remote_handshake_v3 (WLogReaderRemote* _self)
{
	assert (_self);

	//
	// Статические параметры запроса
	//
	static const char feeder[] = "wlog";
	static const u8 feeder_len = sizeof (feeder);

	//
	// Упаковываем состояние загрузчика для запроса
	//
	struct tbuf wstate = TBUF (NULL, 0, fiber->pool);
	u16 sid = reader_remote_encode_wstate (_self, &wstate);

	//
	// Формируем запрос
	//
	struct iproto req = {MSG_REPLICA, {sid}, 0, 0};
	struct iovec data[] =
		{
			{&_self->m_ver     , sizeof (_self->m_ver)},
			{(void*)&feeder_len, sizeof (feeder_len)  },
			{(void*)feeder     , feeder_len           },
			{wstate.ptr        , tbuf_len (&wstate)   }
		};

	//
	// Отправляем запрос
	//
	// Размер запроса будет скорректирован в данной функции, поэтому
	// после вызова его можно использовать для проверки
	//
	if (reader_remote_send (_self->m_fd, &req, data, nelem (data)) != (sizeof (req) + req.data_len))
	{
		say_error ("%s: can't send handshake request to:%s for feeder:%s",
				   __func__, sintoa (&_self->m_peer), feeder);

		reader_is_done (_self, WLOG_READER_STATE_RETRY_LATER);
		reader_remote_close (_self);
		return -1;
	}

	//
	// При загрузке данных с octopus4 значение данных полей не существенно,
	// но для определённости картины всё же выставляем в TAG_INVALID и 0,
	// чтобы не заморачиваться. После загрузки первой же записи они будут
	// корректны
	//
	_self->m_tag_type = TAG_TYPE_INVALID;
	_self->m_prev_ssn = 0;
	return _self->m_fd;
}

/**
 * @brief Отправить запрос на начало загрузки данных
 */
static int
reader_remote_handshake (WLogReaderRemote* _self)
{
	assert (_self);
	assert (_self->m_fd >= 0);

	//
	// Если версия получаемых данных пока не определена
	// или сброшена, то надо выполнить запрос
	//
	if ((_self->m_version == 0) && (_self->m_handshaked == 0))
	{
		++_self->m_handshaked;

		//
		// В зависимости от версии протокола
		//
		switch (_self->m_ver)
		{
			case 2:
				return reader_remote_handshake_v2 (_self);

			case 3:
				return reader_remote_handshake_v3 (_self);

			default:
				say_error ("%s: unsupported handshake version:%"PRIu32,
						   __func__, _self->m_ver);
				reader_state_add (_self, WLOG_READER_STATE_FAIL);
				return -1;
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
reader_remote_connect (WLogReaderRemote* _self)
{
	assert (_self);

	//
	// Если соединение не установлено, то его нужно попытаться установить
	//
	if (_self->m_fd < 0)
	{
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
						reader_state_add (_self, WLOG_READER_STATE_ABORT);
						return -1;
					}
					break;

				//
				// Соединение за заданное время установить не удалось или возникла
				// ошибка настройки параметров сокета
				//
				case tac_error:
					say_warn ("%s: can't connect, %s", __func__, strerror_o (errno));
					reader_state_add (_self, WLOG_READER_STATE_RETRY_LATER);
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
		// Настраиваем размер буфера для приёма данных. В неблокирующий режим
		// соединение переведёт tcp_async_connect. Внимание!!! При задании
		// маленького буфера загрузка начинает дико тормозить. Явное задание
		// размера буфера осталось исторически, сейчас и с настройками сокета
		// по умолчанию всё быстро работает
		//
		int param = 256*1024;
		if (setsockopt (state, SOL_SOCKET, SO_RCVBUF, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, WLOG_READER_STATE_RETRY_LATER);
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
			reader_state_add (_self, WLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}

#ifdef HAVE_TCP_KEEPIDLE
		param = 20;
		if (setsockopt (state, IPPROTO_TCP, TCP_KEEPIDLE, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, WLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}

		param = 3;
		if (setsockopt (state, IPPROTO_TCP, TCP_KEEPCNT, &param, sizeof (param)) < 0)
		{
			say_syserror ("%s: setsockopt", __func__);
			reader_state_add (_self, WLOG_READER_STATE_RETRY_LATER);
			close (state);
			return -1;
		}
#endif

		//
		// Соединение успешно установлено
		//
		_self->m_fd = state;
	}

	//
	// Отправляем начальный запрос и переходим к обработке ответов
	//
	return reader_remote_handshake (_self);
}

-(WLogReaderRemote*)
init
{
	panic ("%s: call init_with_peer:var: instead", __func__);
	return self;
}

-(WLogReaderRemote*)
init_with_peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	assert (_peer);
	assert ((_ver == 2) || (_ver == 3));

	[super init];

	m_peer       = *_peer;
	m_ver        = _ver;
	m_fd         = -1;
	m_handshaked = 0;
	m_version    = 0;
	m_tag_type   = TAG_TYPE_INVALID;

	//
	// Инициализируем пул памяти и буфер для загрузки данных
	//
	struct palloc_config config = { .name = "XLogRemote/rbuf_pool" };
	m_rbuf_pool = palloc_create_pool (config);
	m_rbuf = TBUF (NULL, 0, m_rbuf_pool);

	//
	// Регистрируем функцию, которая будет переносить невычитаные
	// из буфера данные в новое место при чистке пула
	//
	palloc_register_gc_root (m_rbuf_pool, &m_rbuf, tbuf_gc);
	return self;
}

-(id)
free
{
	reader_remote_close (self);
	palloc_destroy_pool (m_rbuf_pool);
	return [super free];
}

-(WLogReaderRemote*)
restart_with_wstate:(const struct wlog_state*)_wstate
{
	assert (_wstate);

	//
	// Если необходимо перезапустить чтение журнала, то заставляем
	// загрузчик перезапросить журнал с учётом нового состояния без
	// переустановки соединения. Это сработает и если соединение ещё
	// не было установлено
	//
	// В отличии от загрузчика локального журнала здесь нужен перезапуск
	// при любом отличии scn от текущих, так как требуется, например,
	// перенести фильтр на сторону локального загрузчика, чтобы максимально
	// снизить объём пересылаемых по сети данных
	//
	if (reader_restart_if (self, _wstate, WRCHECK_NOTEQUAL))
	{
		//
		// При работе с 12-ой версией данных нельзя перенастроить загрузчик
		// на той стороне, поэтому каждый раз начинаем загрузку заново, но
		// с учётом состояния загрузчика
		//
		if (m_version == g_version_12)
			reader_remote_close (self);

		//
		// Для 14-ой версии данных просто перезапрашиваем данные с
		// новыми параметрами по тому же соединению
		//
		m_handshaked = 0;
		m_version    = 0;
	}

	//
	// Всегда устанавливаем новое состояние
	//
	[super restart_with_wstate:_wstate];
	reader_is_done (self, 0);
	return self;
}

/**
 * @brief Состояния загрузчика, при которых принудительно закрывается
 *        соединение
 */
#define CLOSE_ON_STATE \
	(WLOG_READER_STATE_FAIL| \
	 WLOG_READER_STATE_RETRY_LATER| \
	 WLOG_READER_STATE_TIMEOUT)

-(void)
load_done
{
	//
	// При определённых состояниях принудительно закрываем соединение,
	// чтобы при попытке повторной загрузке попробовать его открыть
	// заново
	//
	if (reader_state (self)&CLOSE_ON_STATE)
		reader_remote_close (self);

	//
	// В конце загрузки по любому чистим память
	//
	palloc_gc (m_rbuf_pool);
}

-(size_t)
recv:(ev_tstamp)_timeout
{
	//
	// Проверяем, не содержит ли буфер полный ответ, так как мы могли
	// остановить предыдущую обработку данных по получению wlog_cut|TAG_SYS
	// и у нас в буфере ещё могли остаться ранее полученные, но ещё не
	// обработанные данные. Так что перед тем как повисать на ожидании
	// новых данных надо обработать уже имеющиеся
	//
	// При ошибочной версии отправляемся на реконнект, может просто не
	// туда нас направили и после исправления и перезагрузки конфигурации
	// нормально соединимся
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
			say_error ("%s: unsupported feeder version:%"PRIu32,
					   __func__, m_version);
			reader_state_add (self, WLOG_READER_STATE_RETRY_LATER);
			return 0;
	}

	//
	// Гарантируем наличие подключения
	//
	int fd = reader_remote_connect (self);
	if (fd < 0)
		return 0;

	//
	// Ожидаем данные от фидера
	//
	ssize_t r = fiber_recv (fd, &m_rbuf, _timeout);

	//
	// Если возник таймаут ожидания
	//
	if (r == 0)
	{
		reader_state_add (self, WLOG_READER_STATE_TIMEOUT);
		return 0;
	}

	//
	// При ошибке или прерывании
	//
	if (r < 0)
	{
		reader_is_done (self, WLOG_READER_STATE_RETRY_LATER);
		return 0;
	}

	//
	// Если пул памяти слишком загадился (> 128 КБайт), то чистим его
	//
	if (palloc_allocated (m_rbuf_pool) > 128*1024)
		palloc_gc (m_rbuf_pool);

	//
	// Если мы получили какие-то новые данные, то их и возвращаем
	//
	return (size_t)tbuf_len (&m_rbuf);
}

-(const struct row_v14*)
fetch
{
	struct row_v14* row = NULL;
	@try
	{
		//
		// Пока не будет прочитана запись или цикл не будет явно прерван
		// возвратом или исключением
		//
		while (!row)
		{
			//
			// В зависимости от версии присылаемых данных
			//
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
					// Если это версия инстанса
					//
					// Здесь может приходить несколько версий подряд или в
					// перемешку с записями, если идёт массовое создание
					// шардов на одном инстансе сразу с заданием нескольких
					// инстансов, на которых шарды должны находиться
					//
					if (reply->data_len == (sizeof (*reply) - sizeof (struct iproto) + sizeof (m_version)))
					{
						//
						// Читаем версию инстанса. Если нам версия неизвестна, то эта
						// ошибка будет обнаружена и обработана на следующей итерации
						// поэтому здесь не заморачиваемся
						//
						m_version = read_u32 (&m_rbuf);
						break;
					}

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
						assert ((_row_v12 (&m_rbuf)->tag == (nop|TAG_TYPE_SYS)) || (_row_v12 (&m_rbuf)->tag == (wlog_cut|TAG_TYPE_SYS)));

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
					// Конвертируем запись в формат данных 14-ой версии
					//
					// Здесь row->scn будет равен row->ssn. Для журнала это норм,
					// в вот для снапшота нужно будет скорректировать
					//
					row = convert_row_v12_to_v14 (&m_rbuf, m_tag_type);

					//
					// Коррекция @a ssn для записей снапшота
					//
					// В случае фильтрации по шарду на стороне octopus3 будет
					// работать так, как будто в снапшоте сохранён только один
					// шард
					//
					if ((row->tag&TAG_TYPE_MASK) == TAG_TYPE_SNAP)
						row->ssn = m_prev_ssn + 1;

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
					// "хвосты" от предыдущего запроса
					//
					// "Хвост" не может придти частично. Оправляется всегда только
					// полный ответ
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

		//
		// Ошибка взаимодействия с сервером, возможно устранят, но нужно
		// будет переконнектиться
		//
		reader_state_add (self, WLOG_READER_STATE_RETRY_LATER);
	}
	@catch (Error* e)
	{
		say_error ("%s:%s", __func__, e->reason);
		[e release];

		reader_state_add (self, WLOG_READER_STATE_FAIL);
	}
	@catch (id)
	{
		say_error ("%s:%s", __func__, "unknown error");

		reader_state_add (self, WLOG_READER_STATE_FAIL);
	}

	if (row && will_say (DEBUG3))
	{
		say_debug3 ("%s: lsn:%"PRIu64" shard:%"PRIu16" scn:%"PRIu64" ssn:%"PRIu64" tag:%s", __func__,
					row->lsn, row->shard_id, row->scn, row->ssn, xlog_tag_to_a (row->tag, NULL));
	}

	//
	// FIXME: трассировка команд wlog_cut и shard_alter. Для удаления после отладки
	//
	if (row && ((row->tag == (wlog_cut|TAG_TYPE_SYS)) || (row->tag == (shard_alter|TAG_TYPE_XLOG))))
	{
		say_info ("%s: shard:%"PRIu16" got '%s'", __func__, row->shard_id, xlog_tag_to_a (row->tag, NULL));
	}

	//
	// Определяем положение загрузки исходя из итогового тэга записи.
	// Существенно только для загрузки данных из octopus3, но и при
	// загрузке из octopus4 не помешает
	//
	if (row)
	{
		m_tag_type = row->tag&TAG_TYPE_MASK;
		m_prev_ssn = row->ssn;
	}

	return row;
}

-(u8)
source
{
	return SHARD_ROW_REMOTE;
}

-(struct sockaddr_in*)
peer
{
	return &m_peer;
}

-(u64)
set:(u16)_sid scn:(u64)_scn
{
	say_info ("%s: shard:%"PRIu16" scn:%"PRIx64, __func__, _sid, _scn);

	//
	// Задаём scn для шарда
	//
	u64 scn = reader_scn_set (self, _sid, _scn);

	//
	// Если scn изменился (не важно в какую сторону), то нужно отправить
	// новые данные фидеру. Это необходимо как минимум для того, чтобы
	// другой инстанс учёт наши пожелания по загрузке, например установил
	// фильтр на данные
	//
	if (scn != _scn)
	{
		//
		// При работе с 12-ой версией данных нельзя перенастроить загрузчик
		// на той стороне, поэтому каждый раз начинаем загрузку заново, но
		// с учётом состояния загрузчика
		//
		if (m_version == g_version_12)
			reader_remote_close (self);

		//
		// Для 14-ой версии данных просто перезапрашиваем данные с
		// новыми параметрами по тому же соединению
		//
		m_handshaked = 0;
		m_version    = 0;
	}

	return scn;
}
@end

register_source ()
