/**
 * @file
 * @brief Реализация выполнения операций над структурой данных
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <stdint.h>

#import <pickle.h>
#import <say.h>

#import <log_io.h>
#import <log_io_recovery.h>

#import <mod/box/tuple_index.h>
#import <mod/box/meta_op.h>

/**
 * @brief Связать все индексы из массива в односвязный список для ускорения
 *        обхода
 */
static void
link_index (struct object_space* _osp)
{
	assert (_osp);

	Index* index = _osp->index[0];
	for (int i = 1; i < nelem (_osp->index); ++i)
	{
		Index* next = _osp->index[i];
		if (next)
		{
			index->next = next;
			index = next;
		}
	}

	index->next = nil;
}

/**
 * @brief Заполнение индекса @a _to по данным из индекса @a _from
 */
static void __attribute__((noinline))
create_index_fill (Index<BasicIndex>* _from, Index<BasicIndex>* _to, bool _unique, u32 _blimit)
{
	assert (_from);
	assert (_to);

	say_debug ("%s", __func__);

	//
	// С начала исходного индекса
	//
	[_from iterator_init];

	//
	// Добавляем все объекты из исходного индекса в итоговый с периодической
	// отдачей управления, если задано
	//
	for (u32 count = 0;; ++count)
	{
		//
		// Если задано асинхронное выполнение удаления, то каждые
		// _blimit записей отдаём управление
		//
		if ((_blimit > 0) && (count%_blimit == 0))
		{
			if (fiber_opdelay () < 0)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "create index operation cancelled");
		}

		//
		// Следующий объект для индексации. Если объектов больше нет, то
		// индексация закончена
		//
		struct tnt_object* obj = [_from iterator_next];
		if (!obj)
			break;

		//
		// Если объект должен быть включён в индекс
		//
		if (tuple_match (&_to->conf, obj))
		{
			//
			// Если индекс изначально помечен как уникальный, то ключи первичного
			// индекса к нему добавляться не будут и необходимо проверить, что
			// объект действительно не имеет дубликата в индексе. Если индекс
			// дополнен полями первичного индекса, то все объекты из первичного
			// индекса гарантировано не имеют дубликатов в рамках данного индекса
			//
			if (_unique && [_to find_obj:obj])
				iproto_raise (ERR_CODE_INDEX_VIOLATION, "duplicate values for unique index");

			//
			// Добавляем объект в индекс. Так как здесь индекс гарантировано не имеет
			// дубликатов данного объекта, то объект будет добавлен в индекс
			//
			[_to replace:obj];
		}
	}

	//
	// Индексация объектов закончена
	//
	say_debug ("%s done", __func__);
}

/**
 * @brief Заполнение индекса в параллельной нити построения индекса
 */
static void
create_index_fill_fb (va_list _ap)
{
	assert (cfg.long_op_batch_limit > 0);
	say_debug ("%s", __func__);

	//
	// Транзакция построения индекса
	//
	struct box_meta_txn* txn = va_arg (_ap, struct box_meta_txn*);
	assert (txn);
	assert (txn->box);
	assert (txn->object_space);
	assert (txn->object_space->index[0]);
	assert (txn->index);
	assert (txn->index != txn->object_space->index[0]);

	//
	// Признак необходимости проверки дубликатов индексируемых данных
	//
	int unique = va_arg (_ap, int);

	//
	// Изначальный запрос
	//
	struct iproto* req = va_arg (_ap, struct iproto*);
	//
	// Дублируем запрос в память нити, так как при переключении контекста
	// исходный запрос может быть удалён, а нам он понадобится, чтобы сделать
	// запись в журнал после успешной индексации. В начале запуска нити всегда
	// идёт переключение на неё, поэтому здесь можно безопасно работать с
	// указателем на память из пула другой нити
	//
	if (req)
	{
		struct iproto* r = palloc (fiber->pool, sizeof (struct iproto) + req->data_len);
		memcpy (r, req, sizeof (struct iproto) + req->data_len);

		req = r;
	}

	//
	// Индицируем запуск длительной операции без блокировки запросов на
	// выборку данных
	//
	txn->box->long_opstate = BOX_OPSTATE_LONG_OPERATION;

	@try
	{
		//
		// Первичный индекс таблицы
		//
		Index<BasicIndex>* pk = txn->object_space->index[0];
		assert (pk);

		//
		// Cтроим новый индекс с периодической передачей управления
		//
		create_index_fill (pk, txn->index, unique, cfg.long_op_batch_limit);

		//
		// Если индексация была вызвана запросом клиента, то записываем её данные
		// в журнал. Если индексация была вызвана применением к объекту состояния
		// данных из журнала, то конечно никаких записей делать не надо
		//
		if (req)
		{
			//
			// При успехе индексации записываем изменения в журнал
			//
			if (![[txn->box shard] submit:(req->msg_code<<5)|TAG_WLOG len:req->data_len data:req->data])
			{
				box_stat_collect (txn->box, SUBMIT_ERROR, 1);

				//
				// Сохранить запись в журнале не удалось
				//
				iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
			}
		}
	}
	@catch (Error* e)
	{
		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции,
		//        чтобы клиенты могли сообщить об этом
		//
		say_error ("%s: create index failed with error: '%s'", __func__, e->reason);
		[e release];

		//
		// В случае ошибок на этапе индексации откатываем транзакцию
		//
		box_meta_rollback (txn);
		return;
	}
	@catch (id)
	{
		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции,
		//        чтобы клиенты могли сообщить об этом
		//
		say_error ("%s: create index failed with error: 'UNKNOWN'", __func__);

		//
		// В случае ошибок на этапе индексации откатываем транзакцию
		//
		box_meta_rollback (txn);
		return;
	}

	@try
	{
		//
		// Подтверждаем выполнение команды. Возникающие здесь исключения
		// считаем фатальной ошибкой, так как они возникли уже после записи
		// информации о команде в журнал
		//
		box_meta_commit (txn);

		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции
		//        чтобы клиенты могли узнать об нём
		//
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception after WAL write: %s", e->reason);
	}
	@catch (id)
	{
		panic ("can't handle unknown exception after WAL write");
	}

	say_debug ("%s done", __func__);
}

/**
 * @brief Освобождение памяти для заданной таблицы
 *
 * Предполагается, что таблица полностью отвязана от базы данных. В данной
 * процедуре гарантировано, что если в таблице есть данные, то сначала будет
 * выполнен возврат управления, а само удаление будет выполнено в фоне. Если
 * данных нет, то таблица будет удалена синхронно.
 */
static u32
drop_osp (struct object_space* _osp, u32 _blimit)
{
	assert (_osp);

	say_debug ("%s", __func__);

	//
	// Сначала удаляем все данные из таблицы с подсчётом числа удалённых
	// записей
	//
	u32 count = 0;
	{
		//
		// Удаляем записи из всех индексов заданной таблицы и из памяти
		//
		for (; [_osp->index[0] size] > 0; ++count)
		{
			//
			// Если задано асинхронное выполнение удаления, то каждые
			// _blimit записей отдаём управление
			//
			// В случае прерывания операции не паникуем, а продолжаем дальше.
			// Нас пытается остановить процедура принудительной остановки
			// нитей, но нам нужно сначала полностью очистить память
			//
			if ((_blimit > 0) && (count%_blimit == 0))
				fiber_opdelay ();

			//
			// Берём любой объект и удаляем его из всех индексов и из памяти. Это
			// медленнее, чем сначала вычистить все объекты из памяти, а затем
			// очистить индексы, однако так мы получаем полный контроль над
			// асинхронностью очистки памяти, в том числе и индексов, для которых
			// контроль над очисткой не предусмотрен
			//
			[_osp->index[0] iterator_init];
			struct tnt_object* o = [_osp->index[0] iterator_next];

			//
			// Запись не должна иметь версий (то есть не должно быть открыто
			// транзакций по изменению записи)
			//
			assert (o && (tuple_visible_left (o) == o));

			//
			// Вычищаем запись из всех индексов (включая первичный). Порядок
			// обхода индексов здесь не важен
			//
			// FIXME: это делается в предположении, что по мере удаления данных
			//        из индекса он будет сбрасывать пустые страницы и таким
			//        образом мы память индекса будем освобождать не сразу, а
			//        постепенно
			//
			foreach_index (idx, _osp)
				[idx remove:o];

			//
			// Удаляем запись из памяти
			//
			tuple_free (o);
		}
	}

	//
	// Проходим по всему массиву индексов таблицы и удаляем их. Порядок здесь
	// опять таки не важен
	//
	for (int i = 0; i < nelem (_osp->index); ++i)
	{
		if (_osp->index[i])
			[_osp->index[i] free];
	}

	//
	// Окончательно очищаем память, которую занимала таблица
	//
	free (_osp);

	say_debug ("%s done", __func__);
	return count;
}

/**
 * @brief Удаляем заданную таблицу в отдельной нити
 */
static void
drop_osp_fb (va_list _ap)
{
	say_debug ("%s", __func__);

	//
	// Таблица для удаления
	//
	struct object_space* osp = va_arg (_ap, struct object_space*);
	//
	// Размер пакета обработки данных
	//
	u32 blimit = va_arg (_ap, u32);

	//
	// Устанавливаем блокировку на принудительную остановку нити до
	// полной очистки памяти и её завершения
	//
	fiber_flags_add (fiber, FIBER_FLAGS_CRITICAL_D);

	//
	// Выполняем удаление таблицы
	//
	drop_osp (osp, blimit);

	say_debug ("%s done", __func__);
}

/**
 * @brief Выполняем синхронное/асинхронное удаление таблицы
 */
static void
drop_osp_run (struct object_space *_osp, int _blimit)
{
	assert (_osp);

	say_debug ("%s", __func__);

	//
	// Если число записей в таблице больше лимита на выполнение длительной
	// операции, то удаление таблицы из памяти будем делать асинхронно,
	// чтобы не блокировать работу инстанса
	//
	if ((_blimit > 0) && ([_osp->index[0] size] > (u32)_blimit))
	{
		//
		// Здесь обязательно должна быть создана нить, так как данных в таблице
		// больше, чем один блок освобождения памяти
		//
		if (!fiber_create ("box/osp_free", drop_osp_fb, _osp, (u32)_blimit))
			panic ("%s: can't run box/osp_free fiber", __func__);
	}
	//
	// Иначе очистку делаем синхронно в той же нити
	//
	else
	{
		drop_osp (_osp, 0);
	}

	say_debug ("%s done", __func__);
}

/**
 * @brief Создание таблицы
 */
static void __attribute__((noinline))
prepare_create_osp (struct box_meta_txn* _txn, int _n, struct tbuf* _data)
{
	assert (_txn);

	say_debug ("%s n:%i", __func__, _n);

	//
	// Количество полей таблицы
	//
	char cardinalty = read_u8 (_data);

	//
	// Читаем конфигурацию первичного индекса
	//
	struct index_conf ic = {.n = 0};
	index_conf_read (_data, &ic);
	index_conf_validate (&ic);

	//
	// Проверяем корректность номера таблицы
	//
	if ((_n < 0) || (_n > nelem (_txn->box->object_space_registry) - 1))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad namespace number %i", _n);

	//
	// Проверяем существование таблицы с заданным номером
	//
	if (_txn->box->object_space_registry[(int)_n])
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "object_space %i is exists", _n);

	//
	// Первичный индекс должен быть уникальным
	//
	if (!ic.unique)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "primary index must be unique");

	//
	// Первичный индекс не может быть частичным
	//
	if (ic.notnull)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "primary index can't be notnull");

	//
	// Создаём первичный индекс таблицы
	//
	Index<BasicIndex>* pk = [Index new_conf:&ic dtor:box_tuple_dtor ()];
	if (!pk)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create primary index");

	//
	// Создаём таблицу. Здесь если не хватит памяти, то программа просто
	// упадёт
	//
	_txn->object_space              = xcalloc (1, sizeof (struct object_space));
	_txn->object_space->n           = _n;
	_txn->object_space->cardinality = cardinalty;
	_txn->object_space->statbase    = -1;
	_txn->object_space->statbase_cb = -1;

	//
	// Привязываем первичный индекс к таблице. Здесь связывать индексы в список
	// с помощью link_index не нужно, так как он один и его не с кем связывать
	//
	_txn->object_space->index[0] = pk;
}

/**
 * @brief Создание индекса
 *
 * @todo Данная операция --- прямой претендент на выполнение в отдельном потоке
 *       на отдельном ядре процессора. Поскольку операции с данными блокируются
 *       при выполнении длительных операций, то дополнительных блокировок не
 *       требуется.
 */
static void __attribute__((noinline))
prepare_create_index (struct box_meta_txn* _txn, int _n, struct tbuf* _data, struct iproto* _request)
{
	assert (_txn);

	say_debug ("%s", __func__);

	//
	// Таблица, для которой создаётся индекс
	//
	_txn->object_space = object_space (_txn->box, _n);

	//
	// Читаем номер индекса
	//
	struct index_conf ic = {.n = read_i8 (_data)};

	//
	// Номер индекса должен быть больше нуля
	//
	if (ic.n < 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "index number can't be negative");

	//
	// Здесь нельзя создать первичный индекс. Он создаётся как часть
	// команды по созданию таблицы
	//
	if (ic.n == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create primary index");

	//
	// Проверяем существование индекса с заданным номером
	//
	if (_txn->object_space->index[(int)ic.n])
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "index already exists");

	//
	// Читаем и проверяем конфигурацию индекса
	//
	index_conf_read (_data, &ic);
	index_conf_validate (&ic);

	//
	// Запоминаем признак уникальности индекса, так как после последующей
	// строчки все индексы будут уникальными, а нам нужно будет решать,
	// проверять индекс на дубликаты или нет
	//
	bool unique = ic.unique;

	//
	// Для неуникальных индексов добавляем к списку индексируемых полей
	// первичный ключ, чтобы преобразовать индекс в уникальный
	//
	if (!ic.unique)
		index_conf_merge_unique (&ic, &_txn->object_space->index[0]->conf);

	//
	// Создаём индекс таблицы
	//
	_txn->index = [Index new_conf:&ic dtor:box_tuple_dtor ()];
	if (!_txn->index)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create index");

	//
	// Первичный индекс таблицы, который содержит полный список объектов
	//
	Index<BasicIndex>* pk = _txn->object_space->index[0];
	assert (pk);

	//
	// Количество объектов в таблице
	//
	u32 pk_size = [pk size];

	//
	// Если количество объектов в таблице больше, чем величина одного шага
	// индексации, то запускаем параллельную нить построения индекса
	//
	if ((cfg.long_op_batch_limit > 0) && (pk_size > (u32)cfg.long_op_batch_limit))
	{
		_txn->box->long_op = fiber_create ("box/create_index", create_index_fill_fb, _txn, (int)unique, _request);
		if (!_txn->box->long_op)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't run fiber to create index");
	}
	//
	// Иначе если данные в таблице есть, то индексируем их непосредственно
	// при обработке запроса в синхронном режиме
	//
	else if (pk_size > 0)
	{
		create_index_fill (pk, _txn->index, unique, 0);
	}
	//
	// Иначе данных нет и добавлять в индекс нечего
	//

	say_debug ("%s done", __func__);
}

/**
 * @brief Подготовить таблицу для удаления
 */
static void __attribute__((noinline))
prepare_drop_osp (struct box_meta_txn* _txn, int _n)
{
	assert (_txn);

	say_debug ("%s", __func__);

	_txn->object_space = object_space (_txn->box, _n);

	say_debug ("%s done", __func__);
}

/**
 * @brief Подготовить таблицу для очистки
 */
static void __attribute__((noinline))
prepare_truncate_osp (struct box_meta_txn* _txn, int _n)
{
	assert (_txn);

	say_debug ("%s", __func__);

	//
	// Таблица для очистки (здесь проверяется валидность _n и наличие таблицы
	// и может быть выброшено исключение)
	//
	struct object_space* osp = object_space (_txn->box, _n);

	//
	// Создаём копию заголовка очищаемой таблицы
	//
	_txn->object_space = xcalloc (1, sizeof (*osp));
	memcpy (_txn->object_space, osp, sizeof (*osp));

	//
	// У новой таблицы нет индексов и к ней не привязана статистика
	//
	memset (_txn->object_space->index, 0, sizeof (_txn->object_space->index));
	_txn->object_space->statbase    = -1;
	_txn->object_space->statbase_cb = -1;

	//
	// Создаём для новой таблицы пустые индексы по образцу индексов
	// исходной таблицы
	//
	foreach_index (idx, osp)
	{
		//
		// Создаём новый индекс с той же конфигурацией
		//
		_txn->object_space->index[(int)idx->conf.n] = [Index new_conf:&idx->conf dtor:box_tuple_dtor ()];

		//
		// Здесь не может быть ошибок, так как если не хватает памяти, то
		// программа просто упадёт, а конфигурации индексов гарантировано
		// валидны
		//
		assert (_txn->object_space->index[(int)idx->conf.n]);
	}

	//
	// Перестраиваем список индексов для новой таблицы
	//
	link_index (_txn->object_space);

	say_debug ("%s done", __func__);
}

/**
 * @brief Подготовить индекс для удаления
 */
static void __attribute__((noinline))
prepare_drop_index (struct box_meta_txn* _txn, int _n, struct tbuf* _data)
{
	assert (_txn);

	say_debug ("%s", __func__);

	//
	// Таблица, в которой удаляется индекс
	//
	_txn->object_space = object_space (_txn->box, _n);

	//
	// Номер удаляемого индекса
	//
	int i = read_i8 (_data);

	//
	// Индекс должен попадать в диапазон
	//
	if ((i < 0) || (i > nelem (_txn->object_space->index)))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad index num");

	//
	// Первичный индекс удалять нельзя
	//
	if (i == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't drop primary key");

	//
	// Индекс для удаления
	//
	_txn->index = _txn->object_space->index[i];

	//
	// Проверяем наличие индекса для удаления
	//
	if (!_txn->index)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "attemp to drop non existent index");
}

/**
 * @brief Удалить заданный список таблиц
 */
static void
box_meta_drop_osps (struct object_space** _osps, int _count, u32 _blimit)
{
	//
	// Копируем массив таблиц в отдельную область памяти, так как он может быть
	// удалён вместе с объектом состояния до завершения освобождения памяти для
	// всех таблиц
	//
	struct object_space** osps = palloc (fiber->pool, sizeof (struct object_space*)*_count);
	memcpy (osps, _osps, sizeof (struct object_space*)*_count);

	//
	// Проходим по всем таблицам и удаляем их
	//
	for (int n = 0; n < _count; ++n)
	{
		//
		// Пропускаем не заданные таблицы
		//
		if (!osps[n])
			continue;

		//
		// Отключаем статистику для таблицы
		//
		object_space_stat_free (osps[n]);

		//
		// Удаляем таблицу из памяти
		//
		drop_osp (osps[n], _blimit);
	}
}

void
box_meta_drop_osps_fb (va_list _ap)
{
	//
	// Список таблиц для удаления
	//
	struct object_space** osps = va_arg (_ap, struct object_space**);
	//
	// Число таблиц в массиве
	//
	int count = va_arg (_ap, int);
	//
	// Размер пакета обработки данных
	//
	u32 blimit = va_arg (_ap, u32);

	//
	// Устанавливаем блокировку на принудительную остановку нити до
	// полной очистки памяти и её завершения
	//
	fiber_flags_add (fiber, FIBER_FLAGS_CRITICAL_D);

	//
	// Выполняем удаление таблиц
	//
	box_meta_drop_osps (osps, count, blimit);
}

void
box_meta_prepare (struct box_meta_txn* _txn, struct tbuf* _data, struct iproto* _request)
{
	assert (_txn);

	//
	// Таблица для модификации
	//
	i32 n = read_u32 (_data);

	//
	// Флаги операции
	//
	_txn->flags = read_u32 (_data);

	//
	// В зависимости от кода операции
	//
	switch (_txn->op)
	{
		case CREATE_OBJECT_SPACE:
			prepare_create_osp (_txn, n, _data);
			break;

		case CREATE_INDEX:
			prepare_create_index (_txn, n, _data, _request);
			break;

		case DROP_OBJECT_SPACE:
			prepare_drop_osp (_txn, n);
			break;

		case TRUNCATE:
			prepare_truncate_osp (_txn, n);
			break;

		case DROP_INDEX:
			prepare_drop_index (_txn, n, _data);
			break;

		default:
			raise_fmt ("unknown op:%"PRIu16, _txn->op);
	}
}

void
box_meta_commit (struct box_meta_txn* _txn)
{
	assert (_txn);
	assert (_txn->box);

	switch (_txn->op)
	{
		case CREATE_OBJECT_SPACE:
			say_info ("CREATE shard:%"PRIu16" object_space:%i 0:%s", [[_txn->box shard] id],
					  _txn->object_space->n, [_txn->object_space->index[0] info]);

			//
			// Регистрируем статистику для таблицы
			//
			if (cfg.box_extended_stat != 0)
				object_space_stat_init ([[_txn->box shard] id], _txn->object_space);

			//
			// Переносим созданную таблицу в базу
			//
			_txn->box->object_space_registry[_txn->object_space->n] = _txn->object_space;
			break;

		case CREATE_INDEX:
			say_info ("CREATE shard:%"PRIu16" index n:%i %i:%s", [[_txn->box shard] id],
					  _txn->object_space->n, _txn->index->conf.n, [_txn->index info]);

			//
			// Переносим созданный индекс в таблицу
			//
			_txn->object_space->index[(int)_txn->index->conf.n] = _txn->index;

			//
			// Перестраиваем список индексов
			//
			link_index (_txn->object_space);
			break;

		case DROP_OBJECT_SPACE:
			say_info ("DROP shard:%"PRIu16" object_space:%i", [[_txn->box shard] id],
					  _txn->object_space->n);

			//
			// Удаляем таблицу из списка таблиц шарда
			//
			_txn->box->object_space_registry[_txn->object_space->n] = NULL;

			//
			// Очищаем статистику по таблице
			//
			object_space_stat_free (_txn->object_space);

			//
			// Запускаем освобождение памяти таблицы
			//
			drop_osp_run (_txn->object_space, cfg.long_op_batch_limit);
			break;

		case TRUNCATE:
			say_info ("TRUNCATE shard:%"PRIu16" object_space:%i", [[_txn->box shard] id],
					  _txn->object_space->n);

			//
			// Таблицу с данными меняем на новую (пустую) таблицу с перерегистрацией
			// функций статистики (это необходимо, так как коллбэк использует
			// указатель на статистику)
			//
			{
				//
				// Регистрируем статистику для новой таблицы
				//
				if (cfg.box_extended_stat != 0)
					object_space_stat_init ([[_txn->box shard] id], _txn->object_space);

				//
				// Меняем предыдущую таблицу на новую
				//
				struct object_space* osp = _txn->box->object_space_registry[_txn->object_space->n];
				_txn->box->object_space_registry[_txn->object_space->n] = _txn->object_space;
				_txn->object_space = osp;

				//
				// Отключаем статистику для предыдущей таблицы
				//
				object_space_stat_free (_txn->object_space);
			}

			//
			// Запускаем освобождение памяти таблицы
			//
			drop_osp_run (_txn->object_space, cfg.long_op_batch_limit);
			break;

		case DROP_INDEX:
			say_info ("DROP shard:%"PRIu16" index:%i of object_space:%i", [[_txn->box shard] id],
					  _txn->index->conf.n, _txn->object_space->n);

			//
			// Убираем индекс из таблицы
			//
			_txn->object_space->index[(int)_txn->index->conf.n] = NULL;
			//
			// Перестраиваем список индексов
			//
			link_index (_txn->object_space);

			//
			// Удаляем индекс из памяти
			//
			// FIXME: это единственная оставшаяся синхронной операция с неопределённым
			//        временем завершения. Её можно реализовать так же как create_index
			//        в виде длительной операции, однако пока не знаю, стоит ли это
			//        делать или нет. Необходимость длительной операции здесь вызвана
			//        тем, что нужно сначала вычистить данные их индекса, а затем уже
			//        его удалять. Однако может так оказаться, что возня с реализацией
			//        окажется неоправданной, так как удаление индекса достаточно
			//        быстрая операция даже если не чистить данные
			//
			[_txn->index free];
			break;

		default:
			assert (0);
	}

	//
	// Увеличиваем версию структуры объекта состояния
	//
	++_txn->box->version;

	//
	// Сбрасываем флаг выполнения длительной операции
	//
	_txn->box->long_opstate = 0;
	_txn->box->long_op      = NULL;

	//
	// Очищаем память мета-транзакции. Это нужно, чтобы обеспечить
	// контроль за соблюдением условия её единственности
	//
	memset (_txn, 0, sizeof (*_txn));
}

void
box_meta_rollback (struct box_meta_txn* _txn)
{
	assert (_txn);
	assert (_txn->box);

	switch (_txn->op)
	{
		//
		// Удаляем таблицу. Первичный индекс будет удалён вместе с таблицей.
		// Поскольку таблица гарантировано пуста, то с асинхронным удалением
		// не заморачиваемся
		//
		case CREATE_OBJECT_SPACE:
			if (_txn->object_space)
				drop_osp (_txn->object_space, 0);
			_txn->object_space = NULL;
			break;

		//
		// Удаляем индекс
		//
		case CREATE_INDEX:
			if (_txn->index)
				[_txn->index free];
			_txn->object_space = NULL;
			_txn->index        = NULL;
			break;

		//
		// При удалении таблицы в object_space транзакции запоминается удаляемая
		// таблица. Очищаем её для контроля корректности отката транзакции
		//
		case DROP_OBJECT_SPACE:
			_txn->object_space = NULL;
			break;

		//
		// Удаляем таблицу, которая подготовлена для подмены таблицы с данными.
		// Поскольку она гарантировано пустая, то с асинхронным удалением не
		// заморачиваемся
		//
		case TRUNCATE:
			if (_txn->object_space)
				drop_osp (_txn->object_space, 0);
			_txn->object_space = NULL;
			break;

		//
		// При удалении индекса в object_space и index транзакции запоминаются
		// данные для удаления. Очищаем их для контроля корректности отката
		// транзакции
		//
		case DROP_INDEX:
			_txn->object_space = NULL;
			_txn->index        = NULL;
			break;
	}

	assert (!_txn->object_space);
	assert (!_txn->index);

	//
	// Сбрасываем флаг выполнения длительной операции
	//
	_txn->box->long_opstate = 0;
	_txn->box->long_op      = NULL;

	//
	// Очищаем память мета-транзакции. Это нужно, чтобы обеспечить
	// контроль за соблюдением условия её единственности
	//
	memset (_txn, 0, sizeof (*_txn));
}

void
box_meta_cb (struct netmsg_head* _wbuf, struct iproto* _request)
{
	say_debug2 ("%s: op:0x%02x sync:%u", __func__, _request->msg_code, _request->sync);

	//
	// Выполнение мета-команд необходимо выполнять вне транзакции модификации
	// данных. В текущей реализации это программная ошибка, создать такую
	// ситуацию через интерфейс должно быть невозможно
	//
	assert (fiber->txn == NULL);

	//
	// Модуль, для которого вызвана процедура изменения мета-информации
	//
	Box* box = box_getSelfByID (_request->shard_id, false);

	//
	// Для реплик изменение мета-информации не поддерживается
	//
	if ([[box shard] role] != SHARD_ROLE_LEADER)
		iproto_raise (ERR_CODE_NODE_IS_RO, "TXN is readonly");

	//
	// Если запущена длительная операция, то сообщаем, что команда не может
	// быть выполнена
	//
	if ([box opstate]&BOX_OPSTATE_LONG_OPERATION)
		iproto_raise (ERR_CODE_NODE_IS_RO, "TXN is readonly");

	//
	// Создаём мета-транзакцию
	//
	assert (box->mtxn.box == NULL);
	box->mtxn.op  = _request->msg_code;
	box->mtxn.box = box;

	@try
	{
		//
		// Подготавливаемся к выполнению мета-команды
		//
		box_meta_prepare (&box->mtxn, &TBUF (_request->data, _request->data_len, NULL), _request);

		//
		// Если в результате подготовки мета-команды была запущена длительная
		// операция, то здесь клиенту возвращаем ответ о том, что всё OK, но
		// без записи в журнал и без подтверждения транзакции. Это будет сделано
		// по завершении длительной операции
		//
		if ([box opstate] != 0)
		{
			iproto_reply_small (_wbuf, _request, ERR_CODE_OK);
			return;
		}

		//
		// Иначе записываем изменения в журнал
		//
		if (![[box shard] submit:(_request->msg_code<<5)|TAG_WLOG len:_request->data_len data:_request->data])
		{
			box_stat_collect (box, SUBMIT_ERROR, 1);

			//
			// Сохранить запись в журнале не удалось, сообщаем клиенту
			//
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
		}
	}
	@catch (id)
	{
		//
		// В случае ошибок на этапе подготовки выполнения мета-команды
		// откатываем её
		//
		box_meta_rollback (&box->mtxn);

		//
		// Саму ошибку передаст клиенту общий код обработки запроса
		//
		@throw;
	}

	@try
	{
		//
		// Подтверждаем выполнение команды. Возникающие здесь исключения
		// считаем фатальной ошибкой, так как они возникли уже после записи
		// информации о команде в журнал
		//
		box_meta_commit (&box->mtxn);

		//
		// Отправляем клиенту ответ, что всё в порядке
		//
		iproto_reply_small (_wbuf, _request, ERR_CODE_OK);
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception after WAL write: %s", e->reason);
	}
	@catch (id)
	{
		panic ("can't handle unknown exception after WAL write");
	}
}

/**
 * @brief Основное тело процедуры truncate, вызываемой через интерфейс
 *        администратора
 *
 * Выделено в отдельную функцию для упрощения логики блокировки/разблокировки
 * шарда.
 */
static int
box_meta_truncate0 (u16 _sid, int _n)
{
	//
	// Проверяем, что шард с заданным идентификатором существует
	//
	// Проверка должна выполняться после блокировки шарда, чтобы между
	// проверкой и блокировкой он не был создан параллельной командой
	//
	if (!rcvr_shard (_sid))
		return -4;

	//
	// Модуль управления состоянием для заданного шарда
	//
	Box* box = box_getSelfByID (_sid, true);
	if (!box)
		return -5;

	//
	// Проверяем существование таблицы
	//
	if (!box->object_space_registry[_n])
		return -6;

	//
	// Изменять состояние может только лидер
	//
	if ([[box shard] role] != SHARD_ROLE_LEADER)
		return -7;

	//
	// Пакуем параметры команды в буфер
	//
	// Используем функции упаковки вместо простого сохранения в массив
	// чтобы гарантировать, что при чтении с помощью функций read_u32
	// данные будут корректно распакованы
	//
	u32 data[/*_n*/sizeof (u32) + /*flags*/sizeof (u32)] = {0};
	struct tbuf buf = TBUF_BUF (data);
	write_u32 (&buf, _n);
	write_u32 (&buf,  0);

	//
	// Создаём мета-транзакцию
	//
	assert (box->mtxn.box == NULL);
	box->mtxn.op  = TRUNCATE;
	box->mtxn.box = box;

	@try
	{
		//
		// Подготавливаемся к выполнению мета-команды
		//
		box_meta_prepare (&box->mtxn, &TBUF_BUFL (buf.ptr, tbuf_len (&buf)), NULL);
		assert ([box opstate] == 0);

		//
		// Записываем изменения в журнал
		//
		if (![[box shard] submit:(box->mtxn.op<<5)|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr])
		{
			box_stat_collect (box, SUBMIT_ERROR, 1);

			//
			// Сохранить запись в журнале не удалось
			//
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
		}
	}
	@catch (Error* e)
	{
		//
		// Выводим ошибку в лог
		//
		say_error ("%s: error %s", __func__, [e reason]);
		[e release];

		//
		// В случае ошибок на этапе подготовки выполнения мета-команды
		// откатываем её
		//
		box_meta_rollback (&box->mtxn);

		//
		// Возвращаем ошибку выполнения команды
		//
		return -8;
	}
	@catch (id)
	{
		//
		// Выводим ошибку в лог
		//
		say_error ("%s: unknown error", __func__);

		//
		// В случае ошибок на этапе подготовки выполнения мета-команды
		// откатываем её
		//
		box_meta_rollback (&box->mtxn);

		//
		// Возвращаем ошибку выполнения команды
		//
		return -8;
	}

	@try
	{
		//
		// Подтверждаем выполнение команды. Возникающие здесь исключения
		// считаем фатальной ошибкой, так как они возникли уже после записи
		// информации о команде в журнал
		//
		box_meta_commit (&box->mtxn);
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception after WAL write: %s", e->reason);
	}
	@catch (id)
	{
		panic ("can't handle unknown exception after WAL write");
	}

	//
	// Всё в порядке
	//
	return 0;
}

int
box_meta_truncate (u16 _sid, int _n)
{
	say_info ("%s: TRUNCATE shard id:%"PRIu16" object_space n:%i ...",
			  __func__, _sid, _n);

	//
	// Результат выполнения операции
	//
	int r = 0;

	//
	// Удаление данных с помощью данной процедуры нельзя выполнить при её
	// запуске через iproto-протокол ни прямо ни косвенно, так как в этом
	// случае шард уже заблокирован в RLOCK режиме, а данная процедура
	// требует WLOCK уровня блокировки
	//
	// Проверять можно как fiber->txt, так и fiber->ushard. В данном случае
	// это эквивалентно. Проверка через ushard более общая, так как эта
	// переменная устанавливается на уровне core-части octopus при любых
	// вызовах через протокол iproto, а переменная fiber->txn только для
	// модуля Box. В реальности это означает, что при вызове данной функции
	// через iproto для любого типа модуля при использовании ushard будет
	// выдана данная ошибка. А если использовать fiber->txn, то для модуля
	// Box всё останется так же, а вот для не Box модуля будет выдана
	// ошибка (-5)
	//
	if (fiber->ushard >= 0/*fiber->txn*/)
		r = -1;

	//
	// Проверяем корректность идентификатора шарда
	//
	else if (_sid >= MAX_SHARDS)
		r = -2;

	//
	// Проверяем корректность идентификатора таблицы
	//
	else if ((_n < 0) || (_n >= OBJECT_SPACE_MAX))
		r = -3;

	//
	// Удаление данных выполняем в режиме исключительной блокировки, так как
	// это по факту изменение структуры шарда
	//
	else
	{
		wlock (rcvr_lock (_sid));
		r = box_meta_truncate0 (_sid, _n);
		wunlock (rcvr_lock (_sid));
	}

	say_info ("%s: TRUNCATE shard id:%"PRIu16" object_space n:%i done with result:%i",
			  __func__, _sid, _n, r);
	return r;
}

register_source ()
