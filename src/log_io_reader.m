/**
 * @file
 * @brief Реализация протокола <XLogReader> для локальной и удалённой загрузки
 *        снапшотов и журналов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <palloc.h>
#import <say.h>
#import <fiber.h>
#import <pickle.h>

#include <third_party/crc32.h>

#import <log_io_reader.h>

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
	// Для того, чтобы можно было использовать данный массив и для
	// трека записей и для фильтрации блокируем "откаты" @a snc
	// в данном массиве. Это то немногое, что одновременно работает и
	// как трек и как фильтр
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
 * @brief Начало загрузки данных
 */
static void
reader_load_begin (XLogReader* _self)
{
	assert (_self);

	[_self retain];
	[_self load_begin];

	_self->m_loading = true;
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

	_self->m_loading = false;

	[_self load_done];
	[_self release];
}

/**
 * @brief Обработать запись
 *
 * @return false, если обработку записей следует прекратить. В этом случае
 *         @a _self должен считаться невалидным и к нему не должно быть
 *         обращений. true, если обработку записей можно продолжать дальше.
 */
static bool
reader_recover_row (XLogReader* _self, id<RecoverRow> _recovr, const struct row_v14* _row)
{
	assert (_self);
	assert (_recovr);

	bool cont = ([_recovr recover_row:_row source:[_self source]] != NULL) && _self->m_loading;
	if (!cont)
		reader_load_done (_self);

	return cont;
}

/**
 * @brief Универсальная реализация функции local/remote load:timeout:
 *
 * @return @a lsn последней загруженной и обработанной записи. Если
 *         ошибка, таймаут или нас явно прервали, то 0
 *
 * Данная функция может применяться к одному и тому же @a _reader любое
 * число раз, так как @a _reader помнит своё состояние.
 */
static u64
reader_load (XLogReader* _self, id<RecoverRow> _recovr, ev_tstamp _timeout)
{
	assert (_self);
	assert (_recovr);
	assert (_timeout >= 0);

	//
	// Если @a lsn загрузчика не установлен, значит не удалось открыть
	// снапшот/журнал или не удалось соединиться с другим инстансом
	//
	if (reader_lsn (_self) == 0)
	{
		say_error ("%s: %s reader is not inited", __func__, ([_self source] == SHARD_ROW_LOCAL) ? "local" : "remote");
		return 0;
	}

	//
	// Счётчик обработанных записей для периодического сброса использованной
	// памяти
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
		// Принимаем данные, пока не будет получена хотя бы одна полная запись
		// или не будет полностью заполнен буфер для приёма данных или пока нас
		// не прервут явно или по таймауту (если он задан). Если нас прервали,
		// то мы должны выйти
		//
		// Если _timeout равен 0, то прерывания по таймауту не будет, будем
		// ждать, пока нас явно не прервут или не получим данные
		//
		if ([_self recv:_timeout] == 0)
		{
			reader_load_done (_self);
			return 0;
		}

		//
		// Для всех загруженных в буфер записей
		//
		while ((row = [_self fetch]))
		{
			//
			// Генерируем начальные записи снапшота для версий до 12-ой, если получена
			// любая запись из снапшота или журнала и при этом задана загрузка начиная
			// со снапшота (TAG_INVALID)
			//
			// Таким образом учитываем, что снапшот версий до 12-ой может быть пустым
			// и нам сразу придёт запись из журнала
			//
			// При этом так же учитываем, что блок данных журнала может оказаться более
			// новой версии чем блок данных снапшота. Поэтому ориентируемся не на версию
			// откуда взята пришедшая запись, а на версию предыдущего блока
			//
			if (([_self version:-1] < g_version_12) && (reader_tag (_self) == TAG_INVALID))
			{
				assert (reader_ssn (_self) == 0);

				//
				// Генерируем начальную запись снапшота. Генерируем её всегда, чтобы
				// правильно задать параметры "прочитанной" записи, так как по этим
				// данным будет вестись контроль и переключаться файлы
				//
				// FIXME: контрольные суммы!
				//
				char buf_init[sizeof (struct row_v14) + sizeof (u8)];
				struct row_v14* row_init = (struct row_v14*)buf_init;
				row_init->shard_id = SHARD_ID_UNDEFINED;
				row_init->lsn      = row->lsn;
				row_init->scn      = 0;
				row_init->ssn      = reader_ssn (_self) + 1;
				row_init->tm       = ev_now ();
				row_init->tag      = snap_initial|TAG_SNAP;
				row_init->len      = sizeof (u8);
				*row_init->data    = 1;

				//
				// Трэчим виртуальную запись ровно так же как обычную запись
				// снапшота/журнала
				//
				reader_set (_self, row_init->lsn, row_init->scn, row_init->ssn, row_init->tag, row_init->shard_id);

				//
				// Рассылка начальной записи снапшота, если она не фильтруется по
				// @a ssn. Фильтр по @a scn и @a sid здесь не имеет смысла, так
				// как начальная запись снапшота относится ко всем шардам
				//
				if (reader_fp_ssn (_self) < row_init->ssn)
				{
					if (!reader_recover_row (_self, _recovr, row_init))
						return 0;
				}

				//
				// При преобразовании данных до 12-ой версии учитываем то, что там
				// всегда только один лидер на один "виртуальный" шард. Исходя из этого
				// я предполагаю, что преобразование данных будет выполняться только на
				// данных лидера, а затем, после преобразования, к инстансу, загрузившему
				// такие данные и ставшему лидером шарда, будут подключаться другие
				// инстансы
				//
				// @note Здесь я не стал оптимизировать и не генерировать конфигурацию
				//       если данная запись будет отфильтрована, так как и так логика
				//       получается замороченной, а данный код всё равно будет исполняться
				//       очень редко
				//
				u8 peers[1] = { cfg_hostname_id () };

				//
				// Конфигурация шарда в независимом от конфигурации инстанса формате,
				// как и должна была загрузиться из файла. Выбор режима синхронизации
				// POR очевиден, так как только такой режим и поддерживается в версии
				// до 12-ой
				//
				struct shard_op* sop = sop_alloc (SHARD_MODE_POR, 0, 0, 0, 0, 0, (const u8*)module (NULL)->name, 1, peers, fiber->pool);

				//
				// Генерируем запись о создании шарда
				//
				// FIXME: контрольные суммы!
				//
				char buf_shard[sizeof (struct row_v14) + sop_size (sop)];
				struct row_v14* row_shard = (struct row_v14*)buf_shard;
				row_shard->shard_id = row->shard_id;
				row_shard->lsn      = row->lsn;
				row_shard->scn      = row->scn;
				row_shard->ssn      = reader_ssn (_self) + 1;
				row_shard->tm       = ev_now ();
				row_shard->tag      = shard_create|TAG_SNAP;
				row_shard->len      = sop_size (sop);
				memcpy (row_shard->data, sop, sop_size (sop));

				//
				// Трэчим виртуальную запись ровно так же как обычную запись
				// снапшота/журнала
				//
				reader_set (_self, row_shard->lsn, row_shard->scn, row_shard->ssn, row_shard->tag, row_shard->shard_id);

				//
				// Рассылка записи создания шарда, если она не фильтруется
				// по @a ssn, @a scn и @a sid
				//
				if ((reader_fp_ssn (_self) < row_shard->ssn) &&
						(reader_scn (_self, row_shard->shard_id) <= row_shard->scn) &&
						((reader_fp_sid (_self) == SHARD_ID_UNDEFINED) ||
						 (row_shard->shard_id == reader_fp_sid (_self))))
				{
					if (!reader_recover_row (_self, _recovr, row_shard))
						return 0;
				}
			}

			//
			// Генерируем финальные записи снапшота до 12-ой версии если тэг записей
			// поменялся с TAG_SNAP на что-то другое (TAG_WLOG или TAG_SYS). Причём
			// не важно, какой @a lsn у записей, он может быть меньше чем у снапшота
			// при открытии файла журнала, важно что в принципе произошло переключение
			// на журнал
			//
			// Поскольку мы ранее генерировали записи начала снапшота, то сейчас
			// reader_tag (_self) установлен в TAG_SNAP в любом случае, даже если
			// файл снапшота версии до 12-ой пустой и в таком случае мы сразу
			// сгенерируем нужные записи перед обработкой поступившей, замкнув
			// тем самым снапшот. При этом так же учитываем, то блок данных журнала
			// может оказаться более новой версии. Поэтому ориентируемся не на версию
			// блока данных, откуда взята пришедшая запись, а на версию предыдущего
			// блока
			//
			// Поскольку мы тречили @a ssn виртуальных записей на общих основаниях, то
			// здесь он установлен корректно и его можно использовать для генерации
			// @a ssn виртуальных финальных записей снапшота
			//
			if (([_self version:-1] < g_version_12) && ((reader_tag (_self)&TAG_TYPE_MASK) == TAG_SNAP) &&
					((row->tag&TAG_TYPE_MASK) != TAG_SNAP))
			{
				//
				// Генерируем запись о завершении шарда
				//
				// FIXME: контрольные суммы!
				//
				static const char nop[2] = {0};
				char buf_shard[sizeof (struct row_v14) + sizeof (nop)];
				struct row_v14* row_shard = (struct row_v14*)buf_shard;
				row_shard->shard_id = row->shard_id;
				row_shard->lsn      = row->lsn;
				row_shard->scn      = row->scn;
				row_shard->ssn      = reader_ssn (_self) + 1;
				row_shard->tm       = ev_now ();
				row_shard->tag      = shard_final|TAG_SNAP;
				row_shard->len      = sizeof (nop);
				memcpy (row_shard->data, nop, sizeof (nop));

				//
				// Трэчим виртуальную запись ровно так же как обычную запись
				// снапшота/журнала
				//
				reader_set (_self, row_shard->lsn, row_shard->scn, row_shard->ssn, row->tag, row_shard->shard_id);

				//
				// Рассылка записи создания шарда, если она не фильтруется
				// по @a ssn, @a scn и @a sid
				//
				if ((reader_fp_ssn (_self) < row_shard->ssn) &&
						(reader_scn (_self, row_shard->shard_id) <= row_shard->scn) &&
						((reader_fp_sid (_self) == SHARD_ID_UNDEFINED) ||
						 (row_shard->shard_id == reader_fp_sid (_self))))
				{
					if (!reader_recover_row (_self, _recovr, row_shard))
						return 0;
				}

				//
				// Генерируем запись о завершении снапшота
				//
				// FIXME: контрольные суммы!
				//
				static const char end[] = "END";
				char buf_final[sizeof (struct row_v14) + sizeof (end)];
				struct row_v14* row_final = (struct row_v14*)buf_final;
				row_final->shard_id = SHARD_ID_UNDEFINED;
				row_final->lsn      = row->lsn;
				row_final->scn      = 0;
				row_final->ssn      = reader_ssn (_self) + 1;
				row_final->tm       = ev_now ();
				row_final->tag      = snap_final|TAG_SNAP;
				row_final->len      = sizeof (end);
				memcpy (row_final->data, end, sizeof (end));

				//
				// Трэчим виртуальную запись ровно так же как обычную запись
				// снапшота/журнала
				//
				reader_set (_self, row_final->lsn, row_final->scn, row_final->ssn, row_final->tag, row_final->shard_id);

				//
				// Рассылка финальной записи снапшота, если она не фильтруется
				// по @a ssn. Фильтр по @a scn и @a sid здесь не имеет смысла,
				// так как финальная запись снапшота относится ко всем шардам
				//
				// Фильтрация финальной записи возможна, так как обрыв связи с
				// feeder'ом мог произойти сразу после получения данной записи
				// снапшота и клиент повторит запрос к фидеру со снапшота, так
				// как может трэчить только тип записи не контролируя, что он
				// получил финальную запись снапшота. Более того, он так и должен
				// делать, так как если он переключится на журнал и на инстансе,
				// с которого он забирает данные, есть только снапшот, но нет ни
				// одного файла журнала, то он повиснет на ожидании появления файлов
				// журнала вместо получения wlog_cut|TAG_SYS и завершения загрузки
				//
				if (reader_fp_ssn (_self) < row_final->ssn)
				{
					if (!reader_recover_row (_self, _recovr, row_final))
						return 0;
				}
			}

			//
			// Если пришло сообщение, что записей пока больше нет, то прерываем загрузку.
			// На обработку в @a _recovr эту запись не отправляем, так как это может
			// привести к финализации состояния шарда
			//
			// Трэчить записи TAG_SYS не нужно, они идут помимо счётчиков
			//
			// @warning Сам XLogReader при простой загрузке не рассылает сообщения
			//          wlog_cut|TAG_SYS подключённому к нему @a _recovery, а просто
			//          завершает загрузку с возвратом @a lsn последней прочитанной
			//          записи, что даёт тому, кто запустил загрузку, отличить ошибку
			//          загрузки от завершения по wlog_cut|TAG_SYS и реализовать
			//          собственную стратегию рассылки управляющих сообщений
			//
			if (row->tag == (wlog_cut|TAG_SYS))
				break;

			//
			// Если пришёл keepalive, то его просто пропускаем
			//
			// Трэчить записи TAG_SYS не нужно, они идут помимо счётчиков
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
			// По идее всё это должен сделать XLogReaderLocal. XLogReaderRemote должен
			// уже получить "чистые" данные. Однако поскольку этот код для них общий,
			// то и алгоритм получается общий, для XLogReaderRemote он не должен мешать
			//
			// Здесь должны остаться только записи из снапшота/журнала
			//
			assert (tag_type != TAG_SYS);
			{
				//
				// Запоминаем параметры последней загруженной записи. Это нужно сделать
				// до фильтрации и обработки, так как нам нужен трек загрузки всех
				// записей снапшота/журнала без учёта фильтра и результата обработки,
				// чтобы корректно переключаться между снапшотом и файлами журнала
				//
				// @a scn здесь не поменяется, если он был больше или равен @a scn записи,
				// а если поменяется, то нам это и нужно, чтобы корректно переключиться
				// со снапшота на журнал, так что меняем смело
				//
				reader_set (_self, row->lsn, row->scn, row->ssn, row->tag, row->shard_id);

				//
				// Для журнала фильтруем записи по заданному @a lsn, чтобы промотать журнал
				// до нужной записи не передавая текущую запись на обработку. Поскольку трек
				// записей по @a lsn отделён от фильтра, то даже в случае фильтрации записей
				// переключение между файлами журнала будет работать корректно
				//
				// Для снапшота этот код использовать нельзя, так как там у всех записей
				// @a lsn равны и этот код выкинет все записи снапшота, кроме первой
				//
				// Записей с row->lsn == 0 в снапшоте и журнале быть не должно, так что если
				// фильтр сброшен, то он будет пропускать все записи
				//
				if ((tag_type == TAG_WLOG) && (row->lsn <= reader_fp_lsn (_self)))
					continue;

				//
				// Фильтруем записи шарда по @a scn
				//
				// Поскольку файл журнала может содержать записи с более ранними @a scn,
				// то мы их должны пропустить. То же самое по записям снапшота, если
				// задан их пропуск по @a scn
				//
				if ((row->shard_id != SHARD_ID_UNDEFINED) && (row->scn < reader_scn (_self, row->shard_id)))
					continue;

				//
				// Для снапшота дополнительно фильтруем по @ ssn, так как @a lsn у них одинаков,
				// а @a ssn монотонно увеличивается, то это так же отсечёт ровно нужные нам записи
				//
				// Записей с @a row->ssn == 0 быть не должно, так что если фильтр сброшен, то
				// он будет пропускать все записи
				//
				if ((tag_type == TAG_SNAP) && (row->ssn <= reader_fp_ssn (_self)))
					continue;
			}

			//
			// Передаём запись для обработки с фильтрацией по шарду и проверкой ошибки
			//
			// Сообщение об ошибке должен вывести обработчик, так как здесь не известно,
			// в чём она заключается
			//
			// Фильтрация по шарду понадобится, когда с помощью этого загрузчика будет
			// грузить локальные данные feeder для отдачи клиенту. Ему можно будет
			// просто поставить данный фильтр и не заморачиваться с фильтрацией самому
			//
			// @note Это одно из мест, где удобно, что неопределённый шард у нас не
			//       совпадает с нулевым. Не надо дополнительно проверять тэги
			//
			if ((row->shard_id == SHARD_ID_UNDEFINED) || (reader_fp_sid (_self) == SHARD_ID_UNDEFINED) ||
					(row->shard_id == reader_fp_sid (_self)))
			{
				if (!reader_recover_row (_self, _recovr, row))
					return 0;
			}

			//
			// Каждые 512 реальных записей чистим использованную память
			//
			// Чистим именно с помощью fiber_gc, так как она позволяет регистрировать
			// специальные обработчики памяти, которые переносят данные из пула,
			// память в котором будет полностью сброшена - в новый пул. Это позволяет
			// "выживать" буферам загрузки данных, которые не полностью обработаны.
			//
			if ((++row_count&0x1ff) == 0x1ff)
				fiber_gc ();

			//
			// Каждые 1M записей выводим в лог информацию о загрузке
			//
			// FIXME: Поскольку мы сейчас не записываем в начало снапшота общее
			//        количество записей, то процентовку не выводим
			//
			if ((row_count&0x1ffff) == 0x1ffff)
				say_info ("%.1fM rows recovered", row_count/1000000.0);
		}
	}

	//
	// @a lsn последней загруженной записи
	//
	u64 lsn = reader_lsn (_self);
	reader_load_done (_self);
	return lsn;
}

/**
 * @brief Универсальная реализация нити local/remote hot_standby:timeout:
 */
static void
_reader_hot_standby (va_list _ap)
{
	//
	// Интерфейс загрузчика
	//
	XLogReader* reader = va_arg (_ap, XLogReader*);
	assert (reader);
	assert (!reader->m_hot_standby);

	//
	// Интерфейс обработчика записей
	//
	id<RecoverRow> recovr = va_arg (_ap, id<RecoverRow>);
	assert (recovr);

	//
	// Таймаут ожидания данных
	//
	ev_tstamp timeout = va_arg (_ap, ev_tstamp);
	assert (timeout >= 0.0);

	//
	// Захватываем свою ссылку на загрузчик
	//
	[reader retain];

	//
	// Фиксируем запуск нити
	//
	reader->m_hot_standby = fiber;

	//
	// Грузим данные с текущего лидера, пока не загрузим все, что у него есть
	//
	// FIXME: если мы грузимся с лидера, который находится под сильной
	//        нагрузкой и скорость сохранения записей на диск больше или равна
	//        скорости их загрузки, то не получится ли так, что мы никогда не
	//        завершим начальную загрузку данных с него, так как его feeder просто
	//        никогда не пришлёт нам wlog_cut? А значение это имеет, так как не
	//        завершив начальную загрузку шард никогда не перейдёт к нормальной
	//        работе. Может ввести какой-то лимит по времени или количеству
	//        записей после достижения которого шард в принудительном порядке
	//        будет переведён в нормальный режим работы?
	//
	for (;;)
	{
		//
		// Если в процессе загрузки записей нас прервали или возник таймаут
		// или ошибка обработки записей, то завершаем работу процедуры
		//
		if (reader_load (reader, recovr, timeout) == 0)
			break;

		//
		// Иначе мы получили wlog_cut|TAG_SYS
		//
		// В режиме hot standby это не прерывает нашу работу, но просто сообщаем
		// дальше, что очередной пакет записей закончился и снова переходим к ожиданию
		// и загрузке новых данных, если обработка предыдущего блока (вместе с
		// wlog_cut|TAG_SYS) не привела к отмене hot standby режима
		//
		// То есть с точки зрения @a _recovr весь поток записей будет представлять
		// собой непрерывный поток данных снапшота/журнала, изредко перемежаемый
		// управляющими записями wlog_cut|TAG_SYS
		//
		if (![recovr recover_row:control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool) source:[reader source]] || !reader->m_loading)
			break;

		//
		// Каждый цикл загрузки данных полностью подчищаем память нити
		// от мусора
		//
		fiber_gc ();
	}

	//
	// Фиксируем завершение нити
	//
	reader->m_hot_standby = nil;

	//
	// Освобождаем свою ссылку на загрузчик
	//
	[reader release];
}

/**
 * @brief Универсальная реализация функции local/remote hot_standby:timeout:
 */
static void
reader_hot_standby (XLogReader* _reader, id<RecoverRow> _recovr, ev_tstamp _timeout)
{
	assert (_reader);
	assert (_recovr);
	assert (_timeout >= 0.0);

	fiber_create ("reader/hot_standby", _reader_hot_standby, _reader, _recovr, _timeout);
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

	m_loading     = false;
	m_hot_standby = nil;

	return self;
}

-(id)
free
{
	assert (!m_loading);
	assert (!m_hot_standby);

	return [super free];
}

-(void)
load_begin
{}

-(void)
load_done
{}

-(u32)
version:(i8)_idx
{
	(void)_idx;

	panic ("must be reimplemented in subclass");
	return 0;
}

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

-(u64)
lsn
{
	return m_lsn;
}

-(int)
source
{
	panic ("must be reimplemented in subclass");
	return -1;
}

-(u64)
load:(id<RecoverRow>)_recovr timeout:(ev_tstamp)_timeout
{
	return reader_load (self, _recovr, _timeout);
}

-(bool)
is_hot_standby
{
	return m_hot_standby != nil;
}

-(void)
hot_standby:(id<RecoverRow>)_recovr timeout:(ev_tstamp)_timeout
{
	[self stop];

	reader_hot_standby (self, _recovr, _timeout);
}

-(void)
stop
{
	//
	// Сигнализируем, что загрузка данных должна быть безусловно
	// остановлена, что в функции reader_load, то в нити hot
	// standby
	//
	m_loading = false;

	//
	// Если запущена нить hot standby
	//
	if (m_hot_standby)
	{
		//
		// Если запрос на остановку был вызван из другой нити, нежели
		// сама нить hot standby, то запрашиваем снятие нити hot standby
		// с ожидания событий с запросом остановки обработки записей
		//
		if (m_hot_standby != fiber)
			resume (m_hot_standby, NULL);

		//
		// Если запрос на остановку был вызван из нити hot standby (при
		// обработке записи, то она будет остановлена на общих основаниях
		// с процедурой загрузки по m_loading == false)
		//
	}
}
@end

@implementation XLogReaderLocal
/**
 * @brief Обработать открытие очередного @a m_xlog
 *
 * Если файл не был открыт, то никаких изменений в версиях блоков данных
 * не происходит.
 */
static void
reader_local_xlog_opened (XLogReaderLocal* _self)
{
	assert (_self);

	if (_self->m_xlog)
	{
		//
		// Сдвигаем версию предыдущего блока данных
		//
		_self->m_version[0] = _self->m_version[1];

		//
		// Версия нового блока данных
		//
		_self->m_version[1] = xlog_version (_self->m_xlog);

		//
		// Если версия предыдущего блока данных не установлена,
		// то устанавливаем её в версию нового блока данных
		//
		if (_self->m_version[0] == 0)
			_self->m_version[0] = _self->m_version[1];
	}
}

/**
 * @brief Закрыть @a m_xlog и сбросить соответствующую переменную,
 *        плюс переключение версий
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
				if (((reader_tag (_self)&TAG_TYPE_MASK) == TAG_WLOG) && (_row->lsn != (lsn + 1)))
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
					if ((ssn > 0) && (_row->ssn != (ssn + 1)))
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
 * Просто передаёт управление заданной нити и выходит после её
 * завершения. По крайней мере так задумано :-).
 */
static void
reader_local_xlog_follow_cb (ev_stat* _stat, int)
{
	assert (_stat && _stat->data);

	resume ((Fiber*)_stat->data, _stat);
}

-(XLogReaderLocal*)
init_snap_with_lsn:(u64)_lsn shard:(u16)_sid ssn:(u64)_ssn
{
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));
	assert (((_lsn == 0) && (_ssn == 0)) || (_lsn > 0));

	[super init];

	m_xlog           = nil;
	m_row_cache      = NULL;
	m_wlog_cut_lsn   = 0;
	memset (m_version, 0, sizeof (m_version));

	//
	// Если задана загрузка начиная с наиболее свежего снапшота
	// то находим его @a _lsn
	//
	if (_lsn == 0)
		_lsn = xdir_greatest_lsn (g_snap_dir);

	//
	// Если задана загрузка определённого снапшота с определённой
	// позиции, то просто его открываем. Фильтровать будет reader_load
	//
	m_xlog = xdir_open_for_read (g_snap_dir, _lsn, NULL);
	reader_local_xlog_opened (self);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_SNAP));
	assert (!m_xlog || (xlog_lsn (m_xlog) == _lsn));

	//
	// @a lsn всех записей в снапшоте (то есть @a lsn "виртуальной"
	// записи будет таким же). Здесь нельзя вычитать единицу из
	// @a lsn, так как самый начальный снапшот имеет @a lsn == 1
	//
	u64 lsn = 0;
	if (m_xlog)
		lsn = xlog_lsn (m_xlog);

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной
	// записи c указанием, что грузим данные начиная со снапшота
	// (TAG_INVALID)
	//
	// Указание @a lsn здесь служит индикатором успешности открытия
	// файла снапшота и начинает последовательность @a lsn снапшота
	//
	reader_set (self, lsn, 0, 0, TAG_INVALID, SHARD_ID_UNDEFINED);

	//
	// Задаём фильтр только по @a _ssn и @a _sid, так как в случае
	// загрузки снапшота нам нужны все данные
	//
	reader_fp_set (self, 0, _ssn, _sid);

	return self;
}

-(XLogReaderLocal*)
init_wlog_with_lsn:(u64)_lsn shard:(u16)_sid
{
	assert (_lsn > 0);
	assert ((_sid < MAX_SHARDS) || (_sid == SHARD_ID_UNDEFINED));

	[super init];

	m_xlog           = nil;
	m_row_cache      = NULL;
	m_wlog_cut_lsn   = 0;
	memset (m_version, 0, sizeof (m_version));

	//
	// Открываем файл журнала который может содержать запись с @a lsn на
	// единицу больше заданного (то есть следующую за заданной запись).
	// Данный код даст ошибку только если журналов вообще нет и читать нечего
	//
	m_xlog = xdir_find_with_lsn (g_wlog_dir, _lsn + 1);
	reader_local_xlog_opened (self);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_WLOG));

	//
	// @lsn записи перед данным файлом журнала
	//
	u64 lsn = 0;
	if (m_xlog)
		lsn = xlog_lsn (m_xlog) - 1;

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной
	// записи перед открытым файлом журнала c заданием, что грузим
	// данные начиная с журнала (TAG_WLOG)
	//
	// Указание @a lsn здесь служит индикатором успешности открытия
	// файла журнала и начинает "отсчёт" @a lsn записей для правильного
	// переключения между журналами
	//
	reader_set (self, lsn, 0, 0, TAG_WLOG, SHARD_ID_UNDEFINED);

	//
	// Задаём дополнительный фильтр только по @a _lsn и по @a _sid,
	// так как нам на самом деле могут оказаться нужны записи не
	// с самого начала файла журнала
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

	m_xlog           = nil;
	m_row_cache      = NULL;
	m_wlog_cut_lsn   = 0;
	memset (m_version, 0, sizeof (m_version));

	//
	// Здесь небольшой "хак", чтобы оптимизировать использование
	// памяти и не использовать отдельный метод xdir_find_with_scn
	// для одного шарда, а пользоваться одним общим методом
	//
	u64* scns = reader_scns (self);
	scns[_sid] = _scn;

	//
	// Открываем файл журнала который может содержать запись с заданным
	// @a scn для шарда с заданным @a _sid. Данный код даст ошибку если
	// или мы не нашли ни одного файла журнала, который бы имел записи
	// с @a scn до заданного. То есть заданный шард с заданного состояния
	// на данном инстансе уже не восстановить :-(
	//
	m_xlog = xdir_find_with_scns (g_wlog_dir, scns);
	reader_local_xlog_opened (self);
	assert (!m_xlog || (xlog_filetype (m_xlog) == TAG_WLOG));

	//
	// @lsn записи перед данным файлом журнала
	//
	u64 lsn = 0;
	if (m_xlog)
		lsn = xlog_lsn (m_xlog) - 1;

	//
	// Устанавливаем параметры "виртуальной" последней прочитанной
	// записи перед открытым файлом журнала c заданием, что грузим
	// данные начиная с журнала (TAG_WLOG)
	//
	// Указание @a lsn здесь служит индикатором успешности открытия
	// файла журнала и начинает "отсчёт" @a lsn записей для правильного
	// переключения между журналами
	//
	// Из-за того, что ранее мы по сути уже установили @a scn шарда
	// для того, чтобы открыть нужный файл журнала повторная его
	// установка здесь уже не нужна, но и не помешает, всё равно надо
	// устанавливать @a lsn и @a _sid
	//
	reader_set (self, lsn, _scn, 0, TAG_WLOG, _sid);

	//
	// Задаём дополнительный фильтр только по @a _sid, всё остальное
	// сделает задание @a _scn в предыдущем вызове
	//
	reader_fp_set (self, 0, 0, _sid);

	return self;
}

-(id)
free
{
	reader_local_xlog_close (self);

	return [super free];
}

-(u32)
version:(i8)_idx
{
	assert ((_idx == -1) || (_idx == 0));

	return m_version[_idx + 1];
}

-(size_t)
recv:(ev_tstamp)_timeout
{
	//
	// Паниковать в данном методе нельзя, так как feeder, который будет
	// использовать для чтения локальных данных это класс, должен отправить
	// что-то вразумительное клиенту, а не просто свалиться
	//

	//
	// Если у нас открыт файл снапшота/журнала и ранее прочитанные данные
	// полностью забраны на обработку, то пытаемся загрузить новую запись
	//
	if (m_xlog && !m_row_cache)
		m_row_cache = xlog_fetch_row (m_xlog);

	//
	// Если есть запись в кэше, то сообщаем, что её можно забрать для
	// обработки
	//
	if (m_row_cache)
		return reader_local_cache_size (self);

	//
	// @a lsn снапшота/журнала. Для снапшота здесь - всегда 0, так как
	// сначала будем проверять полное отсутствие файлов журнала
	//
	u64 xlsn = 0;
	if (m_xlog && (xlog_filetype (m_xlog) == TAG_WLOG))
		xlsn = xlog_lsn (m_xlog);

	//
	// Максимальный @a lsn журнала в каталоге. Может быть равен 0, если
	// ни одного журнала нет
	//
	// Ресканировать каталог надо каждый раз, так как пока обрабатывали
	// запись из последнего журнала он мог перестать быть последним, а
	// если из снапшота, то мог появиться журнал
	//
	// Это достаточно эффективно, так как ресканирование идёт один раз
	// на один файл, а не на каждую запись
	//
	u64 glsn = xdir_greatest_lsn (g_wlog_dir);

	//
	// Проверяем, что закончились записи в последнем файле журнала, или
	// в снапшоте и файлов журналов вообще нет
	//
	// Если мы читали записи из снапшота и есть хоть один файл журнала,
	// то данная проверка даст false и мы перейдём к отдельной обработке
	// отсутствия записей в файле снапшота при наличии файлов журнала
	// без рассылки wlog_cut|TAG_SYS
	//
	// Поскольку к завершению записей в файле снапшота при отсутствии
	// файлов журнала и завершению записей в последнем файле журнала
	// привязана генерация сообщения wlog_cut|TAG_SYS, то эта проверка
	// должна идти первой
	//
	if (m_xlog && (xlsn == glsn))
	{
		//
		// Если мы дошли до маркера конца файла, то это значит, что в
		// данном файле больше не будет записей и его можно закрывать
		//
		if (xlog_eof (m_xlog))
			reader_local_xlog_close (self);

		//
		// Если мы читали файл снапшота и запись прочитать не удалось,
		// но это ещё не весь файл снапшота, то мы обнаружили сбой в
		// файле снапшота
		//
		// Без записи маркера конца файла и фиксации данных на диске мы
		// не убираем расширение .inprogress из имени файла снапшота и
		// такой файл при сканировании не виден и не может быть открыт,
		// так что если файл снапшота открыт, то он должен быть целым
		//
		// @see rcvr_snapshot_write
		//
		if (m_xlog && (xlog_filetype (m_xlog) == TAG_SNAP))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__, xlog_filename (m_xlog));
			return 0;
		}

		//
		// Если мы ещё не отправляли wlog_cut|TAG_SYS для последней
		// прочитанной позиции журнала, то отправляем его
		//
		// Здесь получится, что если файлов журнала нет и мы закончили
		// чтение снапшота, то отправляем данное сообщение, чтобы указать,
		// что и журнал тоже закончился вместе со снапшотом
		//
		if (m_wlog_cut_lsn < reader_lsn (self))
		{
			m_wlog_cut_lsn = reader_lsn (self);
			m_row_cache    = control_row (SHARD_ID_UNDEFINED, wlog_cut|TAG_SYS, 0, NULL, fiber->pool);

			return reader_local_cache_size (self);
		}
	}

	//
	// Если закончились записи в файле снапшота и при этом есть файлы
	// журнала
	//
	if (m_xlog && (xlog_filetype (m_xlog) == TAG_SNAP))
	{
		//
		// Если записей нет, но мы не дощли до маркера конца файла,
		// то это значит, что файл снапшота порушен
		//
		if (!xlog_eof (m_xlog))
		{
			say_error ("%s: unrecoverable snapshot '%s' error found", __func__, xlog_filename (m_xlog));
			return 0;
		}

		//
		// Всё нормально, закрываем файл снапшота
		//
		reader_local_xlog_close (self);

		//
		// Открываем первый файл журнала, начиная с которого мы можем
		// получить все записи журнала начиная от текущего состояния
		// шардов. Фильтровать записи с ненужными нам @a scn будет
		// reader_load
		//
		// Дело в том, что если в каталоге журналов есть файлы, то из-за
		// использования xdir_find_with_scns один из них откроется в любом
		// случае. Ошибка же заключается в том, что если таких файлов нет,
		// то мы обнаружили "разрыв" в журнале. То есть были удалёны все
		// файлы журнала, которые бы позволили перевести все шарды из
		// текущего состояния в следующее и при этом сохранились файлы
		// журнала, которые содержат записи, применимые к следующим
		// состояниям шардов
		//
		// Разрыв между файлами журнала будет обнаруживаться и обрабатываться
		// далее
		//
		m_xlog = xdir_find_with_scns (g_wlog_dir, reader_scns (self));
		reader_local_xlog_opened (self);
		if (!m_xlog)
		{
			say_error ("%s: xlog containing required scns not found", __func__);
			return 0;
		}

		//
		// Хотя бы одна запись в файле журнала должна быть, так как он
		// создаётся (убирается расширение .inprogress) только когда в него
		// сохранена первая запись с @a lsn файла журнала и данные зафиксированы
		// на диске
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			say_error ("%s: unrecoverable error in xlog '%s' found", __func__, xlog_filename (m_xlog));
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
		// Если записей нет, но файл не завершён, то это значит, что журнал
		// невосстановимо разрушен, так как только последний файл журнала
		// может не иметь маркера конца файла
		//
		if (!xlog_eof (m_xlog))
		{
			say_error ("%s: unrecoverable error in xlog '%s' found. File is not completed",
					   __func__, xlog_filename (m_xlog));
			return 0;
		}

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
		// Если переключиться не удалось, то это значит, что соответствующий
		// файл журнала удалён но сохранились более поздние. В этом случае
		// журнал порушен окончательно и бесповоротно
		//
		m_xlog = xdir_open_for_read (g_wlog_dir, reader_lsn (self) + 1, NULL);
		reader_local_xlog_opened (self);
		if (!m_xlog)
		{
			say_error ("%s: xlog with lsn %"PRIu64" is missed", __func__, reader_lsn (self) + 1);
			return 0;
		}

		//
		// Хотя бы одна запись в файле журнала должна быть, так как он
		// создаётся только когда в него сохранена запись с @a lsn,
		// равным @a lsn файла журнала
		//
		m_row_cache = xlog_fetch_row (m_xlog);
		if (!m_row_cache)
		{
			say_error ("%s: unrecoverable error in xlog '%s' found", __func__, xlog_filename (m_xlog));
			return 0;
		}

		//
		// Обычная первая запись файла журнала, у которой @a lsn следует
		// ровно за @a lsn предыдущей записи. Это самый нормальный случай
		// переключения между файлами журнала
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
			// Подключаемся к файлу для наблюдения за появлением новых данных
			//
			xlog_follow (m_xlog, reader_local_xlog_follow_cb, fiber);

			//
			// Если задан таймаут, то настраиваемся на ожидание в течении
			// оставшегося времени
			//
			ev_timer timeout = { .coro = 1 };
			if (_timeout > 0)
			{
				ev_timer_init (&timeout, (void*)fiber, deadline - ev_now (), 0);
				ev_timer_start (&timeout);
			}

			//
			// Повисаем на ожидании новых данных в файле или таймаута или
			// прерывания (что произойдёт первым)
			//
			void* w = yield ();

			//
			// Если был задан таймаут, то в любом случае надо остановить
			// работу таймера
			//
			if (_timeout > 0)
				ev_timer_stop (&timeout);

			//
			// Отключаемся от файла
			//
			xlog_follow (m_xlog, NULL, NULL);

			//
			// Если это таймаут или прерывание, то завершаемся
			//
			if (!w || (w == &timeout))
				return 0;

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
			// прерываем данный цикл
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
	// Здесь мы оказываемся, если прочитали все записи из файлов снапшота и журнала,
	// включая последний файл, и отправили wlog_cut|TAG_SYS. При этом последний файл
	// журнала был закрыт, но нас попросили прочитать ещё записи из журнала, когда
	// они появятся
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
			m_xlog = xdir_open_for_read (g_wlog_dir, reader_lsn (self) + 1, NULL);
			reader_local_xlog_opened (self);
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
					say_error ("%s: unrecoverable error in xlog '%s' found", __func__, xlog_filename (m_xlog));
					return 0;
				}

				return reader_local_cache_size (self);
			}

			//
			// Если время ожидания истекло, то завершаем сканирование
			//
			if ((_timeout > 0) && (ev_now () < deadline))
				break;

			//
			// Считаем, сколько нам ещё надо подождать чтобы по максимуму
			// использовать заданный таймаут (если он задан конечно)
			//
			ev_tstamp rescan_timeout = cfg.wal_dir_rescan_delay;
			if ((_timeout > 0) && (deadline < (ev_now () + cfg.wal_dir_rescan_delay)))
				rescan_timeout = deadline - ev_now ();

			//
			// Повисаем на ожидании истечения таймаута между ресканированиями
			// каталога файлов журнала
			//
			ev_timer step = { .coro = 1 };
			ev_timer_init (&step, (void*)fiber, rescan_timeout, 0);
			ev_timer_start (&step);
			void* w = yield ();
			ev_timer_stop (&step);

			//
			// Если нас принудительно прервали
			//
			if (!w)
				return 0;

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

///**
// * @brief Проверить, что заданный буфер содержит полную запись версии 11
// */
//static bool
//contains_full_row_v11 (const struct tbuf* _b)
//{
//	return (tbuf_len (_b) >= sizeof (struct row_v11)) && (tbuf_len (_b) >= (sizeof (struct row_v11) + _row_v11 (_b)->len));
//}

/**
 * @brief Проверить, что заданный буфер содержит полную запись версии 12
 */
static bool
contains_full_row_v12 (const struct tbuf* _b)
{
	return (tbuf_len (_b) >= sizeof (struct row_v12)) && (tbuf_len (_b) >= (sizeof (struct row_v12) + _row_v12 (_b)->len));
}

/**
 * @brief Проверить, что заданный буфер содержит полную запись версии 14
 */
static bool
contains_full_row_v14 (const struct tbuf* _b)
{
	return (tbuf_len (_b) >= sizeof (struct row_v14)) && (tbuf_len (_b) >= (sizeof (struct row_v14) + _row_v14 (_b)->len));
}

/**
 * @brief Обнаружена ошибка в потоке записей
 */
#define XLOG_READER_REMOTE_FAIL (1 << 0)

@implementation XLogReaderRemote
static int
reader_remote_close (XLogReaderRemote* _self)
{
	assert (_self);

	int fd = _self->m_fd;
	_self->m_fd = -1;

	return (fd < 0) ? 0 : close (fd);
}

-(XLogReaderRemote*)
init_snap_with_lsn:(u64)_lsn shard:(u16)_sid ssn:(u64)_ssn peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	(void)_lsn;
	(void)_sid;
	(void)_ssn;

	[super init];

	m_peer         = *_peer;
	m_fd           = -1;
	m_proto_ver    = _ver;
	m_state        = 0;
	m_wlog_cut_lsn = 0;

	//
	// FIXME: реализация
	//

	return self;
}

-(XLogReaderRemote*)
init_wlog_with_lsn:(u64)_lsn shard:(u16)_sid peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	(void)_lsn;
	(void)_sid;

	[super init];

	m_peer         = *_peer;
	m_fd           = -1;
	m_proto_ver    = _ver;
	m_state        = 0;
	m_wlog_cut_lsn = 0;

	//
	// FIXME: реализация
	//

	return self;
}

-(XLogReaderRemote*)
init_wlog_with_scn:(u64)_scn shard:(u16)_sid peer:(const struct sockaddr_in*)_peer ver:(u32)_ver
{
	(void)_scn;
	(void)_sid;

	[super init];

	m_peer         = *_peer;
	m_fd           = -1;
	m_proto_ver    = _ver;
	m_state        = 0;
	m_wlog_cut_lsn = 0;

	//
	// FIXME: реализация
	//

	return self;
}

-(id)
free
{
	reader_remote_close (self);

	return [super free];
}

-(void)
load_begin
{
	//
	// Инициализируем буфер приёма данных от другого инстанса
	//
	m_rbuf = TBUF (NULL, 0, fiber->pool);

	//
	// Регистрируем функцию, которая будет переносить невычитаные из буфера
	// данные в новый пул памяти при чистке памяти нити
	//
	palloc_register_gc_root (fiber->pool, &m_rbuf, tbuf_gc);
}

-(void)
load_done
{
	//
	// Если мы не выбрали весь буфер (например возникла ошибка), то чтобы
	// корректно начать читать данные с последней успешно прочитанной
	// позиции нам надо закрыть соединение с другим инстансом, чтобы
	// при следующем вызове load произошло пересоединение
	//
	if (tbuf_len (&m_rbuf) > 0)
		reader_remote_close (self);

	//
	// Убираем функцию копирования данных буфера в новый пул. После этого
	// при очистке памяти нити вся память буфера будет снесена полностью,
	// но нас это устраивает, так как в нём либо нет данных, либо соединение
	// было закрыто и в следующий раз будет открыто заново
	//
	palloc_unregister_gc_root (fiber->pool, &m_rbuf);
}

-(u32)
version:(i8)_idx
{
	(void)_idx;

	//
	// Здесь, в отличии от локальных данных, не может происходить
	// переключение версий при переключении файлов снапшота/журнала
	//
	// Версия жёстко определяется протоколом взаимодействия с другим
	// инстансом
	//
	// FIXME: из-за того, что версии до 12-ой не присылают wlog_cut|TAG_SYS
	//        при отсутствии локальных данных я так и не придумал, как
	//        корректно их генерировать на стороне клиента, а на них
	//        многое завязано. Поэтому до того, как я придумаю как решить
	//        эту проблему загрузка данных этих версий поддерживается
	//        только из локального источника
	//
	switch (m_proto_ver)
	{
		case 2:
			return g_version_12;

		case 3:
			return g_version_14;
	}

	panic ("%s: unsupported version of protocol %"PRIu32, __func__, m_proto_ver);
	return 0;
}

-(size_t)
recv:(ev_tstamp)_timeout
{
	(void)_timeout;

	//
	// Если установлена ошибка загрузки записей
	//
	if (m_state&XLOG_READER_REMOTE_FAIL)
		return 0;

	//
	// FIXME: реализация
	//

	return 0;
}

-(const struct row_v14*)
fetch
{
	struct row_v14* row = NULL;
	switch ([self version:0])
	{
		case 14:
		{
			//
			// Если полная запись ещё не загружена в буфер
			//
			if (!contains_full_row_v14 (&m_rbuf))
				break;

			//
			// Считаем CRC32 заголовка записи
			//
			u32 head_crc = crc32c (0, m_rbuf.ptr + sizeof (u32), sizeof (struct row_v12) - sizeof (u32));
			//
			// ... и проверяем корректность заголовка
			//
			if (_row_v14 (&m_rbuf)->head_crc != head_crc)
			{
				say_error ("header crc32c mismatch");
				m_state |= XLOG_READER_REMOTE_FAIL;
				break;
			}

			//
			// Считаем CRC32 данных записи
			//
			u32 data_crc = crc32c (0, _row_v14 (&m_rbuf)->data, _row_v14 (&m_rbuf)->len);
			//
			// ... и проверяем корректность данных
			//
			if (_row_v14 (&m_rbuf)->data_crc != data_crc)
			{
				say_error ("data crc32c mismatch");
				m_state |= XLOG_READER_REMOTE_FAIL;
				break;
			}

			//
			// Читаем запись из буфера
			//
			row = read_bytes (&m_rbuf, sizeof (struct row_v14) + _row_v14 (&m_rbuf)->len);
			break;
		}

		case 12:
		{
			//
			// Если полная запись ещё не загружена в буфер
			//
			if (!contains_full_row_v12 (&m_rbuf))
				break;

			//
			// Считаем CRC32 заголовка
			//
			u32 head_crc = crc32c (0, m_rbuf.ptr + sizeof (u32), sizeof (struct row_v12) - sizeof (u32));
			//
			// ... и проверяем корректность заголовка
			//
			if (_row_v12 (&m_rbuf)->header_crc32c != head_crc)
			{
				say_error ("header crc32c mismatch");
				m_state |= XLOG_READER_REMOTE_FAIL;
				break;
			}

			//
			// Считаем CRC32 данных записи
			//
			u32 data_crc = crc32c (0, _row_v12 (&m_rbuf)->data, _row_v12 (&m_rbuf)->len);
			//
			// ... и проверяем корректность данных
			//
			if (_row_v12 (&m_rbuf)->data_crc32c != data_crc)
			{
				say_error ("data crc32c mismatch");
				m_state |= XLOG_READER_REMOTE_FAIL;
				break;
			}

			//
			// Если это известная служебная запись от feeder'а инстанса
			//
			if ((_row_v12 (&m_rbuf)->tag == (nop|TAG_SYS)) || (_row_v12 (&m_rbuf)->tag == (wlog_cut|TAG_SYS)))
			{
				//
				// Выбрасываем запись из буфера
				//
				(void)read_bytes (&m_rbuf, sizeof (struct row_v12) + _row_v12 (&m_rbuf)->len);

				//
				// Генерируем аналогичную. Здесь нельзя вернуть NULL, так как
				// в буфере ещё могут оставаться необработанные записи и возврат
				// NULL переведёт загрузчик в режим ожидания новых записей без
				// обработки ранее полученных до конца
				//
				row = control_row (SHARD_ID_UNDEFINED, _row_v12 (&m_rbuf)->tag, 0, NULL, fiber->pool);
				break;
			}

			//
			// Если была запрошена загрузка начиная со снапшота, то как
			// минимум первая запись должна быть из снапшота (snap_initial)
			//
			if (reader_tag (self) == TAG_INVALID)
				row = convert_row_v12_to_v14 (&m_rbuf, TAG_SNAP);
			//
			// Если предыдущей записью была snap_final, то это должна быть
			// запись из журнала
			//
			else if (reader_tag (self) == (snap_final|TAG_SNAP))
				row = convert_row_v12_to_v14 (&m_rbuf, TAG_WLOG);
			//
			// В остальных случаях если предудущей записью была запись из снапшота,
			// то и это должна быть запись из снапшота, а если из журнала - то и
			// эта из журнала
			//
			else
				row = convert_row_v12_to_v14 (&m_rbuf, reader_tag (self)&TAG_TYPE_MASK);
			break;
		}

		default:
			panic ("unsupported remote version of feeder:%"PRIu32, m_proto_ver);
			break;
	}

	if (row)
	{
		say_debug ("%s: lsn:%"PRIu64" scn:%"PRIu64" ssn:%"PRIu64" tag:%s", __func__,
				   row->lsn, row->scn, row->ssn, xlog_tag_to_a (row->tag, NULL));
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
