/*
 * Copyright (C) 2015, 2016 Mail.RU
 * Copyright (C) 2015, 2016 Yuriy Vostrikov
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
#include <stdint.h>

#import <pickle.h>
#import <say.h>

#import <log_io.h>
#import <log_io_recovery.h>

#import <mod/box/tuple_index.h>
#import <mod/box/meta_op.h>

/**
 * @brief Создание таблицы
 */
static void __attribute__((noinline))
prepare_create_object_space (struct box_meta_txn* _tx, int _n, struct tbuf* _data)
{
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
	if ((_n < 0) || (_n > nelem (_tx->box->object_space_registry) - 1))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad namespace number %i", _n);

	//
	// Проверяем существование таблицы с заданным номером
	//
	if (_tx->box->object_space_registry[(int)_n])
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "object_space %i is exists", _n);

	//
	// Первмчный индекс должен быть уникальным
	//
	if (!ic.unique)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "index must be unique");

	//
	// Создаём первичный индекс таблицы
	//
	_tx->index = [Index new_conf:&ic dtor:box_tuple_dtor ()];
	if (!_tx->index)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create primary index");

	//
	// Создаём таблицу с привязкой к ней первичного индекса
	//
	_tx->object_space              = xcalloc (1, sizeof (struct object_space));
	_tx->object_space->n           = _n;
	_tx->object_space->cardinality = cardinalty;
	_tx->object_space->snap        = _tx->flags&1;
	_tx->object_space->wal         = _tx->flags&2;
	_tx->object_space->index[0]    = _tx->index;

	_tx->object_space->statbase = -1;
	if (cfg.box_extended_stat)
		object_space_fill_stat_names (_tx->object_space);

	//
	// Проверяем корректность созданной таблицы
	//
	assert (_tx->object_space->snap);
	assert (_tx->object_space->wal);
}

/**
 * @brief Одна итерация индексации
 *
 * @return true, если индексация объектов не закончена и false, если закончена.
 */
static bool __attribute__((noinline))
prepare_create_index_one_step (Index<BasicIndex>* _from, Index<BasicIndex>* _to, bool _unique, int _step)
{
	say_debug ("%s", __func__);

	//
	// Выполняем один шаг индексации заданной величины
	//
	for (int s = 0; s < _step; ++s)
	{
		//
		// Следующий объект для индексации
		//
		struct tnt_object* obj = [_from iterator_next];

		//
		// Индексация объектов закончена
		//
		if (!obj)
			return false;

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

	//
	// Индексация объектов не закончена
	//
	say_debug ("%s to be continue ...", __func__);
	return true;
}

/**
 * @brief Параллельная нить построения индекса
 */
static void
prepare_create_index_fb (va_list _ap)
{
	assert (cfg.long_op_batch_limit > 0);
	say_debug ("%s", __func__);

	//
	// Транзакция построения индекса
	//
	struct box_meta_txn* tx = va_arg (_ap, struct box_meta_txn*);
	assert (tx);
	assert (tx->box);
	assert (tx->object_space);
	assert (tx->object_space->index[0]);
	assert (tx->index);
	assert (tx->index != tx->object_space->index[0]);

	//
	// Надо ли проверять наличие дубликатов индексируемых данных
	//
	bool unique = (bool)va_arg (_ap, int);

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
	tx->box->long_opstate = BOX_OPSTATE_LONG_OPERATION;

	@try
	{
		//
		// Первичный индекс таблицы
		//
		Index<BasicIndex>* pk = tx->object_space->index[0];
		assert (pk);

		//
		// Индексируем данные с заданным ожиданием при передаче управления
		//
		[pk iterator_init];
		while (prepare_create_index_one_step (pk, tx->index, unique, cfg.long_op_batch_limit))
		{
			if (fiber_sleep (cfg.long_op_delay) < 0)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "create index operation cancelled");
		}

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
			if ([[tx->box shard] submit:(req->msg_code<<5)|TAG_WLOG len:req->data_len data:req->data] == 0)
			{
				box_stat_collect (SUBMIT_ERROR, 1);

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
		// В случае ошибок на этапе индексации откатываем транзакцию
		//
		box_meta_rollback (tx);

		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции,
		//        чтобы клиенты могли сообщить об этом
		//
		say_error ("%s: create index failed with error: %s", __func__, e->reason);
		return;
	}
	@catch (id e)
	{
		//
		// В случае ошибок на этапе индексации откатываем транзакцию
		//
		box_meta_rollback (tx);

		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции,
		//        чтобы клиенты могли сообщить об этом
		//
		say_error ("%s: create index failed with error: %s", __func__, "UNKNOWN");
		return;
	}

	@try
	{
		//
		// Подтверждаем выполнение команды. Возникающие здесь исключения
		// считаем фатальной ошибкой, так как они возникли уже после записи
		// информации о команде в журнал
		//
		box_meta_commit (tx);

		//
		// FIXME: здесь надо где-то запомнить результат выполнения транзакции
		//        чтобы клиенты могли сообщить об этом
		//
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception after WAL write: %s", e->reason);
	}
	@catch (id e)
	{
		panic_exc_fmt (e, "can't handle unknown exception after WAL write");
	}

	say_debug ("%s done", __func__);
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
prepare_create_index (struct box_meta_txn* _tx, struct tbuf* _data, struct iproto* _request)
{
	say_debug ("%s", __func__);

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
	// Проверяем существование индекса
	//
	if (_tx->object_space->index[(int)ic.n])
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
		index_conf_merge_unique (&ic, &_tx->object_space->index[0]->conf);

	//
	// Создаём индекс таблицы
	//
	_tx->index = [Index new_conf:&ic dtor:box_tuple_dtor ()];
	if (!_tx->index)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't create index");

	//
	// Первичный индекс таблицы, который содержит полный список объектов
	//
	Index<BasicIndex>* pk = _tx->object_space->index[0];
	assert (pk);

	//
	// Количество объектов в таблице
	//
	u32 pk_size = [pk size];

	//
	// Если количество объектов в таблице больше, чем величина одного шага
	// индексации, то запускаем параллельную нить построения индекса
	//
	if ((cfg.long_op_batch_limit > 0) && (pk_size > cfg.long_op_batch_limit))
	{
		_tx->box->long_op = fiber_create ("box/create_index", prepare_create_index_fb, _tx, (int)unique, _request);
		if (!_tx->box->long_op)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't run fiber to create index");
	}
	//
	// Иначе если данные в таблице есть, то индексируем их непосредственно
	// при обработке запроса
	//
	else if (pk_size > 0)
	{
		[pk iterator_init];
		while (prepare_create_index_one_step (pk, _tx->index, unique, cfg.long_op_batch_limit))
			;
	}
	//
	// Иначе данных нет и добавлять в индекс нечего
	//

	say_debug ("%s done", __func__);
}

/**
 * @brief Подготовить индекс для удаления
 */
static void __attribute__((noinline))
prepare_drop_index (struct box_meta_txn* _tx, struct tbuf* _data)
{
	say_debug ("%s", __func__);

	//
	// Номер удаляемого индекса
	//
	int i = read_i8 (_data);

	//
	// Индекс должен попадать в диапазон
	//
	if ((i < 0) || (i > nelem (_tx->object_space->index)))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad index num");

	//
	// Первичный индекс удалять нельзя
	//
	if (i == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't drop primary key");

	//
	// Индекс для удаления
	//
	_tx->index = _tx->object_space->index[i];

	//
	// Проверяем наличие индекса для удаления
	//
	if (_tx->index == NULL)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "attemp to drop non existent index");
}

/**
 * @brief Удалить все данные из заданной таблицы
 *
 * Если задано, то по завершении вызывается функция финализации транзакции.
 */
static int
box_meta_truncate_osp (struct object_space* _osp, void (*_finalize) (void*), void* _fdata)
{
	struct tnt_object* obj = NULL;

	//
	// Первичный индекс, по которому делаем проход для удаления
	// записей
	//
	id<BasicIndex> pk = _osp->index[0];

	//
	// Счётчик удалённых записей
	//
	int count = 0;

	//
	// Проходим по первичному индексу
	//
	[pk iterator_init];
	while ((obj = [pk iterator_next]))
	{
		//
		// Объект должен представлять собой обычную запись
		//
		assert (tuple_visible_left (obj) == obj);

		//
		//  Удаляем запись из памяти
		//
		tuple_free (obj);

		//
		// Считаем удалённые объекты
		//
		++count;
	}

	//
	// Проходим по всем индексам и очищаем их
	//
	foreach_index (index, _osp)
		[index clear];

	//
	// Вызываем функцию финализации
	//
	if (_finalize)
		_finalize (_fdata);

	return count;
}

int
box_meta_truncate (u16 _sid, int _n)
{
	say_info ("TRUNCATE shard id:%"PRIu16" object_space n:%i", _sid, _n);

	//
	// Удаление данных с помощью данной процедуры необходимо выполнять
	// вне транзакции модификации данных
	//
	// Таким образом данную функцию можно вызывать только из LUA-поцедур,
	// которые выполняются через административный telnet-интерфейс. Таким
	// образом мы гарантируем целостность данных
	//
	// FIXME: отключено для отладки
	//
	if (fiber->txn != NULL)
		return -1;

	//
	// Проверяем корректность идентификатора шарда
	//
	if (_sid >= MAX_SHARDS)
		return -2;

	//
	// Проверяем, что шард с заданным идентификатором существует
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
		return -3;

	//
	// Модуль управления состоянием для заданного шарда
	//
	Box* box = box_getSelfByID (_sid, true);
	if (!box)
		return -4;

	//
	// Изменять состояние может только лидер
	//
	if ([[box shard] role] != SHARD_ROLE_LEADER)
		return -5;

	//
	// Таблица
	//
	struct object_space* osp = object_space (box, _n);
	if (osp == NULL)
		return -6;

	//
	// Записываем изменения в журнал
	//
	{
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
		// Пишем буфер в журнал
		//
		if ([[box shard] submit:(TRUNCATE<<5)|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
		{
			box_stat_collect (SUBMIT_ERROR, 1);
			return -7;
		}
	}

	//
	// Удаляем все данные из таблицы
	//
	return box_meta_truncate_osp (osp, NULL, NULL);
}

void
box_meta_prepare (struct box_meta_txn* _tx, struct tbuf* _data, struct iproto* _request)
{
	//
	// Таблица для модификации
	//
	i32 n = read_u32 (_data);

	//
	// Флаги операции
	//
	_tx->flags = read_u32 (_data);

	//
	// В зависимости от кода операции
	//
	switch (_tx->op)
	{
		case CREATE_OBJECT_SPACE:
			prepare_create_object_space (_tx, n, _data);
			break;

		case CREATE_INDEX:
			_tx->object_space = object_space (_tx->box, n);
			prepare_create_index (_tx, _data, _request);
			break;

		case DROP_OBJECT_SPACE:
		case TRUNCATE:
			_tx->object_space = object_space (_tx->box, n);
			break;

		case DROP_INDEX:
			_tx->object_space = object_space (_tx->box, n);
			prepare_drop_index (_tx, _data);
			break;

		default:
			raise_fmt ("unknown op:%"PRIu16, _tx->op);
	}
}

/**
 * @brief Связать все индексы из массива в список, привязанный
 *        к первому индексу
 */
static void
link_index (struct object_space* _osp)
{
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
 * @brief Завершающие операции по удалению таблицы после её очистки от данных
 *
 * Данная функция передаётся в метод box_meta_truncate_osp для того, чтобы
 * её можно было вызывать в отложенном режиме из другой нити при запуске
 * длительной операции если количество записей в таблице больше чем разрешено
 * обрабатывать за один раз.
 */
static void
drop_object_space_finalize (void* _txn)
{
	struct box_meta_txn* txn = _txn;

	//
	// Проходим по всему массиву индексов таблицы и удаляем их
	//
	for (int i = 0; i < nelem (txn->object_space->index); ++i)
	{
		if (txn->object_space->index[i])
			[txn->object_space->index[i] free];
	}

	//
	// Удаляем таблицу из списка
	//
	txn->box->object_space_registry[txn->object_space->n] = NULL;

	//
	// Очищаем статистику
	//
	object_space_clear_stat_names (txn->object_space);

	//
	// Окончательно очищаем память, которую занимала таблица
	//
	free (txn->object_space);
}

void
box_meta_commit (struct box_meta_txn* _tx)
{
	assert (_tx);
	assert (_tx->box);

	switch (_tx->op)
	{
		case CREATE_OBJECT_SPACE:
			say_info ("CREATE object_space n:%i 0:%s", _tx->object_space->n, [_tx->object_space->index[0] info]);

			//
			// Переносим созданную таблицу в основной массив
			//
			_tx->box->object_space_registry[_tx->object_space->n] = _tx->object_space;
			break;

		case CREATE_INDEX:
			say_info ("CREATE index n:%i %i:%s", _tx->object_space->n, _tx->index->conf.n, [_tx->index info]);

			//
			// Переносим созданный индекс в основной массив
			//
			_tx->object_space->index[(int)_tx->index->conf.n] = _tx->index;
			//
			// Перестраиваем список индексов
			//
			link_index (_tx->object_space);
			break;

		case DROP_INDEX:
			say_info ("DROP index n:%i %i", _tx->object_space->n, _tx->index->conf.n);

			//
			// Убираем индекс из основного массива
			//
			_tx->object_space->index[(int)_tx->index->conf.n] = NULL;
			//
			// Удаляем индекс из памяти
			//
			[_tx->index free];
			//
			// Перестраиваем список индексов
			//
			link_index (_tx->object_space);
			break;

		case DROP_OBJECT_SPACE:
			say_info ("DROP object_space n:%i", _tx->object_space->n);

			//
			// Удаляем данные из таблицы
			//
			box_meta_truncate_osp (_tx->object_space, drop_object_space_finalize, _tx);
			break;

		case TRUNCATE:
			say_info ("TRUNCATE object_space n:%i", _tx->object_space->n);

			//
			// Удаляем данные из таблицы
			//
			box_meta_truncate_osp (_tx->object_space, NULL, NULL);
			break;

		default:
			assert (0);
	}

	//
	// Увеличиваем версию структуры объекта состояния
	//
	++_tx->box->version;

	//
	// Сбрасываем флаг выполнения длительной операции
	//
	_tx->box->long_opstate = 0;
	_tx->box->long_op      = NULL;

	//
	// Очищаем память мета-транзакции. Это нужно, чтобы обеспечить
	// контроль за соблюдением условия её единственности
	//
	memset (_tx, 0, sizeof (*_tx));
}

void
box_meta_rollback (struct box_meta_txn* _tx)
{
	assert (_tx);
	assert (_tx->box);

	switch (_tx->op)
	{
		//
		// Удаляем ранее распределённую память под таблицу
		//
		case CREATE_OBJECT_SPACE:
			if (_tx->object_space)
				object_space_clear_stat_names (_tx->object_space);
			free (_tx->object_space);
			_tx->object_space = NULL;

		//
		// Удаляем ранее распределённую память под индекс, работает
		// как для команды создания индекса, так и для команды
		// создания таблицы для удаления её первичного индекса, поэтому
		// оператор break у предыдущего case отсутствует
		//
		case CREATE_INDEX:
			if (_tx->index)
				[_tx->index free];
			_tx->index = NULL;
	}

	//
	// Сбрасываем флаг выполнения длительной операции
	//
	_tx->box->long_opstate = 0;
	_tx->box->long_op      = NULL;

	//
	// Очищаем память мета-транзакции. Это нужно, чтобы обеспечить
	// контроль за соблюдением условия её единственности
	//
	memset (_tx, 0, sizeof (*_tx));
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
		iproto_raise (ERR_CODE_NONMASTER, "replica is readonly");

	//
	// Если запущена длительная операция, то сообщаем, что команда не может
	// быть выполнена
	//
	if ([box opstate]&BOX_OPSTATE_LONG_OPERATION)
		iproto_raise (ERR_CODE_NODE_IS_RO, "long operation in progress");

	//
	// Создаём мета-транзакцию
	//
	assert (box->mtxn.box == NULL);
	box->mtxn.op  = _request->msg_code;
	box->mtxn.box = box;

	@try
	{
		//
		// Выполняем мета-команду
		//
		box_meta_prepare (&box->mtxn, &TBUF (_request->data, _request->data_len, NULL), _request);

		//
		// Если в результате выполнения мета-команды была запущена длительная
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
		if ([[box shard] submit:(_request->msg_code<<5)|TAG_WLOG len:_request->data_len data:_request->data] == 0)
		{
			box_stat_collect (SUBMIT_ERROR, 1);

			//
			// Сохранить запись в журнале не удалось, сообщаем клиенту
			//
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");
		}
	}
	@catch (id e)
	{
		//
		// В случае ошибок на этапе подготовки транзакции откатываем её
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
	@catch (id e)
	{
		panic_exc_fmt (e, "can't handle unknown exception after WAL write");
	}
}

register_source ()
