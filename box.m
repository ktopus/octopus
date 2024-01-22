/**
 * @file
 * @brief Реализация модуля
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <fiber.h>
#import <iproto.h>
#import <log_io.h>
#import <say.h>
#import <stat.h>
#import <octopus.h>
#import <tbuf.h>
#import <util.h>
#import <objc.h>
#import <index.h>
#import <spawn_child.h>

#import <log_io.h>
#import <log_io_recovery.h>

#import <mod/box/op.h>
#import <mod/box/meta_op.h>
#import <mod/box/box.h>
#import <mod/box/src-lua/moonbox.h>
#import <mod/box/box_version.h>
#import <mod/box/print.h>
#import <mod/box/tuple_index.h>

#if CFG_lua_path
#import <src-lua/octopus_lua.h>
#endif

#include <third_party/crc32.h>

#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sysexits.h>
#include <time.h>

/**
 * @brief Вывести в лог заданный список модификаций
 */
#define TRACE_PHI_CELLS(_phi) \
{ \
	if (will_say (DEBUG3)) \
	{ \
		struct box_phi_cell* xxx_cell; \
		TAILQ_FOREACH (xxx_cell, &(_phi)->cells, phi_link) \
		{ \
			say_debug3 ("%s[phi cells]: idx:%d phi:%p cell:%p obj:%p", __func__, \
						xxx_cell->phi->index->conf.n, xxx_cell->phi, xxx_cell, \
						xxx_cell->obj); \
		} \
	} \
}

/**
 * @brief Имя модуля
 *
 * В качестве имени используем имя, совпадающее с именем класса
 * для совместимости с версиями до рефакторинга, так как там в
 * качестве имени модуля использовалось имя класс.
 */
static const char g_module_name[] = "Box";

Box*
box_getSelfByID (u16 _sid, bool _nothrow _unused_)
{
	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no such shard:%"PRIu16,
						  __func__, _sid);
	}

	//
	// Получаем указатель на объект состояния
	//
	id<Executor> self = [shard executor];

	//
	// Проверяем, что это действительно Memcached-шард
	//
	// Для C++ легко меняется на dynamic_cast<Box*>, поэтому оставляем
	//
	if (!self || ([(id)self class] != [Box class]))
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: no box shard:%"PRIu16,
						  __func__, _sid);
	}

	//
	// Проверяем статус
	//
	if ([self state] != SHARD_STATE_VALID_D)
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "%s: shard:%"PRIu16" in invalid state:%"PRIi8,
						  __func__, _sid, [self state]);
	}

	return (Box*)self;
}

Box*
shard_box ()
{
	return ((struct box_txn*)fiber->txn)->box;
}

int
shard_box_id ()
{
	return [[shard_box () shard] id];
}

int
box_shard_id (Box* _box)
{
	if (!_box)
		return -1;

	return (int)[[_box shard] id];
}

int
box_opstate (Box* _box)
{
	if (!_box)
		return -1;

	return (int)[_box opstate];
}

int
box_version ()
{
	return shard_box ()->version;
}

struct object_space*
object_space (Box* _box, int _n)
{
	//
	// Проверяем выход индекса таблицы за границы допустимого диапазона
	//
	if ((_n < 0) || (_n > nelem (_box->object_space_registry) - 1))
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "bad namespace number %i", _n);

	//
	// Проверяем наличие заданной таблицы
	//
	if (!_box->object_space_registry[_n])
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "object_space %i is not enabled", _n);

	return _box->object_space_registry[_n];
}

void
box_idx_print_dups (void* _varg, struct index_node* _a, struct index_node* _b, uint32_t _pos)
{
	struct print_dups_arg* arg = _varg;

	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	tbuf_printf (&out, "Duplicate values space %d index %d : ", arg->space, arg->index);
	tuple_print (&out, tuple_cardinality (_a->obj), tuple_data (_a->obj));
	tbuf_printf (&out, " ");
	tuple_print (&out, tuple_cardinality (_b->obj), tuple_data (_b->obj));

	say_error ("%.*s", (int)tbuf_len (&out), (char*)out.ptr);

	//
	// Выводим позицию найденного дубликата в буфер
	//
	if (arg->positions)
		write_i32 (arg->positions, _pos);
}

/**
 * @brief Создание индекса для заданного в конфигурации object_space
 */
static Index*
configure_index (int _i, int _j, Index* _pk)
{
	struct index_conf* ic = cfg_box2index_conf (cfg.object_space[_i]->index[_j], _i, _j, 1);

	//
	// Конфигурацию индекса загрузить не удалось
	//
	if (!ic)
		panic ("(object_space = %"PRIu32" index = %"PRIu32") unknown index type `%s'",
			   _i, _j, cfg.object_space[_i]->index[_j]->type);

	ic->n = _j;

	//
	// Первичный индекс должен быть уникальным
	//
	if ((_j == 0) && !ic->unique)
		panic ("(object_space = %"PRIu32") object_space PK index must be unique", _i);

	//
	// ... и не может быть частичным
	//
	if ((_j == 0) && ic->notnull)
		panic ("(object_space = %" PRIu32 ") object_space PK index must include all objects and can't be notnull", _i);

	//
	// Для остальных неуникальных индексов добавляем в них поля
	// первичного индекса для того, чтобы сделать их уникальными
	//
	if ((_j > 0) && !ic->unique)
	{
		assert (_pk);

		index_conf_merge_unique (ic, &_pk->conf);
	}

	//
	// Создаём индекс с заданной конфигурацией и удаляем её
	//
	Index* index = [Index new_conf:ic dtor:box_tuple_dtor ()];
	free (ic);

	//
	// Если индекс по каким-то причинам создать не удалось
	//
	if (!index)
		panic ("(object_space = %" PRIu32 " index = %" PRIu32 ") "
			   "XXX unknown index type `%s'", _i, _j, cfg.object_space[_i]->index[_j]->type);

	//
	// Если индекс поддерживает резервирование, то резервируем место для
	// данных либо по предположительному количеству записей, либо по размеру
	// первичного индекса
	//
	// FIXME: only reasonable for HASH indexes
	//
	if ([index respondsTo:@selector(resize:)])
	{
		if (!_pk)
			[(id)index resize:cfg.object_space[_i]->estimated_rows];
		else
			[(id)index resize:[_pk size]];
	}

	return index;
}

/**
 * @brief Создание таблиц из конфигурации
 */
static void
configure_pk (Box* _box)
{
	//
	// Для всех возможных таблиц
	//
	for (int i = 0; i < nelem (_box->object_space_registry); ++i)
	{
		//
		// Если конфигурация таблицы не задана, то завершаем
		//
		if (!cfg.object_space[i])
			break;

		//
		// Пропускаем не определённые конфигурации
		//
		if (!CNF_STRUCT_DEFINED (cfg.object_space[i]))
			continue;

		//
		// Пропускаем таблицы, который указаны как не разрешённые или
		// игнорируемые
		//
		if (!cfg.object_space[i]->enabled || cfg.object_space[i]->ignored)
			continue;

		//
		// Пропускаем уже созданные таблицы
		//
		if (_box->object_space_registry[i])
			continue;

		//
		// Создаём таблицу
		//
		struct object_space* osp = _box->object_space_registry[i] = xcalloc (1, sizeof (struct object_space));
		//
		// Копируем конфигурацию
		//
		osp->n           = i;
		osp->ignored     = !!cfg.object_space[i]->ignored;
		osp->snap        = !!cfg.object_space[i]->snap;
		osp->wal         = osp->snap && !!cfg.object_space[i]->wal;
		osp->cardinality = cfg.object_space[i]->cardinality;

		osp->statbase = -1;
		if (cfg.box_extended_stat)
			object_space_fill_stat_names ([[_box shard] id], osp);

		//
		// Если конфигурация индексов для таблицы не задана
		//
		if (!cfg.object_space[i]->index)
			panic ("(object_space = %"PRIu32") at least one index must be defined", i);

		//
		// Создаём первичный индекс для таблицы
		//
		osp->index[0] = configure_index (i, 0, NULL);
	}
}

enum dup_action
{
	DUP_PANIC,
	DUP_IGNORE,
	DUP_DELETE
};

struct dup_conf
{
	int spaceno;
	int indexno;

	enum dup_action action;
} *dup_conf = NULL;

/**
 * @brief Определить необходимое действие для заданной таблицы и индекса
 */
static enum dup_action
on_duplicate_action (int _spaceno, int _indexno)
{
	if (dup_conf != NULL)
	{
		for (int i = 0; dup_conf[i].spaceno >= 0; ++i)
		{
			if ((dup_conf[i].spaceno == _spaceno) && (dup_conf[i].indexno == _indexno))
				return dup_conf[i].action;
		}
	}

	return cfg.no_panic_on_snapshot_duplicates ? DUP_IGNORE : DUP_PANIC;
}

/**
 * @brief Удаление из таблицы найденных дубликатов
 *
 * @warning _dups[_count] должен быть равен общему числу записей в массиве
 *          _nodes
 *
 */
static void
delete_duplicates (struct object_space* _osp, size_t _node_size, uint32_t* _dups,
				   uint32_t _count, void* _nodes)
{
	//
	// Проходим по всем найденным дубликатам и удаляем их из индексов
	//
	struct tbuf out = TBUF (NULL, 0, fiber->pool);
	for (int i = 0; i < _count; ++i)
	{
		struct index_node* node = _nodes + _node_size*_dups[i];

		tuple_print (&out, tuple_cardinality (node->obj), tuple_data (node->obj));
		say_warn ("space %d delete duplicate %.*s", _osp->n, (int)tbuf_len (&out), (char*)out.ptr);
		tbuf_reset (&out);

		foreach_index (index, _osp)
			[index remove: node->obj];
	}

	//
	// Проходим по всем найденным дубликатам и перемещаем их в конец списка
	// узлов
	//
	for (int i = 0; i < _count; ++i)
	{
		//
		// Позиция узла, следующего за дубликатом
		//
		uint32_t olda = _dups[i] + 1;
		//
		// Позиция следующего дубликата или общее число узлов в массиве _nodes
		//
		uint32_t oldb = _dups[i + 1];
		//
		// Позиция, следующая за последним перемещённым недубликатом
		//
		uint32_t newa = _dups[i] - i;

		//
		// Смещаем следующий недубликат в позицию, следующую за последним
		// недубликатом
		//
		memmove (_nodes + newa*_node_size, _nodes + olda*_node_size, (oldb - olda)*_node_size);
	}
}

/**
 * @brief Построение вторичных индексов для таблицы
 *
 * Данную функцию можно вызывать произвольное количество раз, заполняет
 * она только ранее не заполненные индексы.
 */
static void
build_secondary (struct object_space* _osp)
{
	//
	// Первичный индекс и общее количество объектов в таблице
	//
	Index<BasicIndex>* pk = _osp->index[0];
	size_t ntuples = [pk size];

	//
	// Если данных в таблице нет, то и индексировать нечего
	//
	if (ntuples == 0)
		return;

	//
	// Древовидные индексы
	//
	Tree* trees[MAX_IDX];
	int trees_count = 0;

	//
	// Прочие индексы, для которых нам нужна только поддержка метода
	// replace:
	//
	// Поскольку в конфигурации таблицы жёстко прошито, что все индексы
	// должны поддерживать интерфейс Index с протоколом BasicIndex, то
	// каких-то дополнительных проверок здесь не делаем
	//
	// FIXME: PHash не поддерживает протокол BasicIndex в полном объёме,
	//        я не знаю, проблема это или нет
	//
	Index<BasicIndex>* others[MAX_IDX];
	int others_count = 0;

	//
	// Разделяем все вторичные индексы на древовидные и остальные, поскольку
	// для древовидных индексов можно использовать более широкий функционал
	// (исключение дубликатов с предварительной сортировкой узлов)
	//
	for (int i = 1; i < MAX_IDX; ++i)
	{
		if (_osp->index[i])
		{
			if ([_osp->index[i] isKindOf:[Tree class]])
				trees[trees_count++] = (Tree*)_osp->index[i];
			else
				others[others_count++] = _osp->index[i];
		}
	}

	//
	// Если вторичных индексов нет, то завершаем работу, перестраивать нечего
	//
	if ((trees_count == 0) && (others_count == 0))
		return;

	say_info ("Building secondary indexes of object space %i", _osp->n);

	//
	// Заполняем конфигурацию dup_conf, которая является глобальной для всех
	// древовидных индексов таблицы и используется затем в функции on_duplicate_action
	// при определении действия, выполняемого для найденных дубликатов
	//
	if (cfg.on_snapshot_duplicates)
	{
		assert (dup_conf == NULL);

		int cnt = 0;
		for (int i = 0; cfg.on_snapshot_duplicates[i]; ++i)
		{
			if (CNF_STRUCT_DEFINED (cfg.on_snapshot_duplicates[i]))
				++cnt;
		}

		dup_conf = xcalloc (cnt + 1, sizeof (struct dup_conf));
		dup_conf[cnt].spaceno = -1;

		for (int k = 0, i = 0; cfg.on_snapshot_duplicates[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (cfg.on_snapshot_duplicates[i]))
				continue;

			__typeof__ (cfg.on_snapshot_duplicates[i]->index) indexes = cfg.on_snapshot_duplicates[i]->index;
			for (int j = 0; indexes[j]; ++j)
			{
				if (!CNF_STRUCT_DEFINED (indexes[j]))
					continue;

				dup_conf[k].spaceno = i;
				dup_conf[k].indexno = j;

				if (strcmp (indexes[j]->action, "IGNORE") == 0)
					dup_conf[k].action = DUP_IGNORE;
				else if (strcmp (indexes[j]->action, "DELETE") == 0)
					dup_conf[k].action = DUP_DELETE;
				else
					abort ();

				say_debug2 ("dup_conf[%d]={.spaceno=%d, .indexno=%d, .action=%d}", k, i, j, dup_conf[k].action);

				++k;
			}
		}
	}

	say_info ("Building secondary indexes of object space %i", _osp->n);
	title ("building_indexes/object_space: %i", _osp->n);

	//
	// Запоминаем изначальные размеры индексов
	//
	size_t trees_sizes[trees_count];
	for (int i = 0; i < trees_count; ++i)
		trees_sizes[i] = [trees[i] size];
	size_t others_sizes[others_count];
	for (int i = 0; i < others_count; ++i)
		others_sizes[i] = [others[i] size];

	//
	// Перестраиваем древовидные индексы с возможным удалением дубликатов
	//
	for (int i = 0; i < trees_count; ++i)
	{
		//
		// Если индекс изначально не содержал записей, то заполняем его
		//
		if (trees_sizes[i] == 0)
		{
			say_info ("    %i: %s", trees[i]->conf.n, [[trees[i] class] name]);

			//
			// Резервируем память под все объекты таблицы даже для частичных
			// индексов, так проще. Подсчёт реального количества объектов,
			// подходящих под условие включения в частичный индекс сделаем
			// одновременно с инициализацией соответствующих узлов
			//
			void* nodes = xmalloc (ntuples*trees[i]->node_size);

			//
			// Число инициализированных узлов
			//
			u32 t = 0;

			//
			// Инициализируем массив узлов индекса
			//
			struct tnt_object* obj = NULL;
			[pk iterator_init];
			while ((obj = [pk iterator_next]))
			{
				//
				// Учитываем, что индекс может быть частичным
				//
				if (tuple_match (&trees[i]->conf, obj))
				{
					//
					// Узел индекса для инициализации
					//
					struct index_node* node = nodes + t*trees[i]->node_size;

					//
					// Инициализация узла
					//
					trees[i]->dtor (obj, node, trees[i]->dtor_arg);

					//
					// Число инициализированных узлов
					//
					++t;
				}
			}

			//
			// Арументы операции сортировки
			//
			struct print_dups_arg arg = {.space = _osp->n, .index = trees[i]->conf.n, NULL};
			//
			// Действие при нахождении дубликатов для индексов, которые отмечены
			// как уникальные
			//
			enum dup_action action = on_duplicate_action (arg.space, arg.index);
			//
			// Если задано удаление дубликатов, то создаём буфер для записи
			// индексов дубликатов для удаления
			//
			if (action == DUP_DELETE)
				arg.positions = tbuf_alloc (fiber->pool);

			//
			// Сортируем массив узлов индекса по возрастанию. При этом если индекс
			// сконфигурирован как уникальный, то для всех найденных дубликатов
			// будет вызываться функция box_idx_print_dups и если дубликаты были
			// найдены, то будет возвращён признак false
			//
			if (![trees[i] sort_nodes:nodes count:ntuples onduplicate:box_idx_print_dups arg:(void*)&arg])
			{
				say_debug ("space %d index %d FOUND DUPS!!! action is %s",
							arg.space, arg.index,
							((action == DUP_PANIC) ?
								"PANIC" : (action == DUP_IGNORE) ?
									"IGNORE" : "DELETE"));

				if (action != DUP_IGNORE)
					say_error ("if you want to ignore this duplicates, add " \
								"on_snapshot_duplicates[%d].index[%d].action=\"IGNORE\"",
									arg.space, arg.index);

				if (action != DUP_DELETE)
					say_error ("if you want to delete duplicates rows, add " \
								"on_snapshot_duplicates[%d].index[%d].action=\"DELETE\"",
									arg.space, arg.index);

				if (action == DUP_PANIC)
					panic ("duplicate tuples");

				//
				// В случае если задано удаление дубликатов
				//
				if (action == DUP_DELETE)
				{
					//
					// Общее число позиций узлов в массиве дубликатов (используем
					// тот факт, что все 32x битные целые выводятся в буфер как
					// есть)
					//
					uint32_t npos = tbuf_len (arg.positions)/sizeof (int32_t);

					//
					// Пишем в конец общее количество инициализированных узлов
					// в массиве nodes
					//
					write_u32 (arg.positions, t);

					//
					// Удаляем дубликаты из массива узлов индекса
					//
					delete_duplicates (_osp, trees[i]->node_size, arg.positions->ptr, npos, nodes);

					//
					// Уменьшаем общее число узлов на количество удалённых дубликатов
					//
					t -= npos;
				}
			}

			[trees[i] set_sorted_nodes:nodes count:t];
		}
	}

	//
	// Проверяем наличие недревовидных индексов, чтобы зазря не проходить
	// по всем объектам первичного индекса
	//
	if (others_count > 0)
	{
		//
		// Перестраиваем недревовидные индексы
		//
		struct tnt_object* obj = NULL;
		[pk iterator_init];
		while ((obj = [pk iterator_next]))
		{
			for (int i = 0; i < others_count; ++i)
			{
				//
				// Если индекс изначально не содержал записей, то заполняем его
				//
				if (others_sizes[i] == 0)
				{
					//
					// Учитываем, что индекс может быть частичным
					//
					if (tuple_match (&others[i]->conf, obj))
					{
						@try
						{
							[others[i] replace:obj];
						}
						@catch (id e)
						{
							say_error ("can't insert object into osp:%i index:%i, "
									   "try to replace this index with non unique "
									   "TREE index", _osp->n, others[i]->conf.n);
						}
					}
				}
			}
		}
	}

	if (dup_conf)
	{
		free (dup_conf);
		dup_conf = NULL;
	}

	title (NULL);
}

/**
 * @brief Создание вторичных индексов в соответствии с конфигурацией
 */
static void
configure_secondary (Box* _box)
{
	//
	// Проходим по всем возможным таблицам
	//
	for (int i = 0; i < nelem (_box->object_space_registry); ++i)
	{
		//
		// Таблица для конфигурирования
		//
		struct object_space* osp = _box->object_space_registry[i];
		if (!osp)
			continue;

		//
		// Первичный индекс
		//
		Index* pk = osp->index[0];
		//
		// Переменная pv используется для связываения индексов в список
		//
		Index* pv = osp->index[0];
		//
		// Проходим по всем возможным индексам
		//
		for (int j = 1; j < nelem (osp->index); ++j)
		{
			//
			// Пропускаем индексы, для которых не задана конфигурация
			//
			if ((cfg.object_space[i]->index[j] == NULL) || !CNF_STRUCT_DEFINED (cfg.object_space[i]->index[j]))
				break;

			//
			// Если индекса ещё нет
			//
			if (!osp->index[j])
			{
				//
				// Создаём индекс
				//
				osp->index[j] = configure_index (i, j, pk);

				//
				// Привязываем созданный индекс к предыдущему
				//
				pv->next = osp->index[j];
				pv       = osp->index[j];
			}
		}

		//
		// Заполняем вторичные индексы таблицы, если они ещё не заполнены (если
		// мы грузили данные из снапшота и журнала и только после этого вызвали
		// данную функцию, то вторичные индексы ещё не заполнены
		//
		build_secondary (osp);
	}
}

/**
 * @brief Распаковка команд и их выполнение
 */
static void
prepare_tlv (struct box_txn* _txn, const struct tlv* _tlv)
{
	assert (_txn);
	assert (_tlv);

	switch (_tlv->tag)
	{
		//
		// В случае если это последовательность команд, то данные
		// представляют собой последовательность tlv структур
		//
		case BOX_MULTI_OP:
		{
			//
			// Начало и конец блока данных
			//
			const u8* val = _tlv->val;
			const u8* vnd = _tlv->val + _tlv->len;

			//
			// Пока не все вложенные tlv-структуры обработаны
			//
			// ВНИМАНИЕ: используем проверку на <, а не на !=, так как
			//           возможен приход невалидных данных, а способа их
			//           распознать нет
			//
			while (val < vnd)
			{
				//
				// Начало вложенной tlv-структуры
				//
				const struct tlv* nested = (struct tlv*)val;

				//
				// Рекурсивно вызываем сами себя для обработки вложенной tlv-структуры
				//
				prepare_tlv (_txn, nested);

				//
				// Переходим к следующей tlv-структуре
				//
				val += sizeof (*nested) + nested->len;
			}

			break;
		}

		//
		// В случае, если tlv-структура содержит одну команду
		//
		case BOX_OP:
			//
			// Вызываем обработку операции с передачей ей кода операции (первые два байта
			// блока данных) и данных операции (следующие за кодом операции данные блока)
			//
			box_prepare (_txn, *(u16*)_tlv->val, _tlv->val + sizeof (u16), _tlv->len - sizeof (u16));
			break;

		//
		// Неизвестные команды просто пропускаем
		//
		default:
			say_error ("Unknown command in prepare_tlv: %d", _tlv->tag);
			break;
	}
}

/**
 * @brief Проверяем индексы на эквивалентность
 *
 * Может вызываться только из записи снапшота, так как блокирует весь процесс,
 * а не одну нить.
 */
static void
verify_indexes (struct object_space* _osp)
{
	title ("snap_dump/check indexes");

	//
	// Число проверенных объектов
	//
	size_t pk_rows = 0;

	//
	// Объект из первичного индекса
	//
	struct tnt_object* obj = NULL;

	//
	// Проходим по всем объектам первичного индекса
	//
	Index<BasicIndex>* pk = _osp->index[0];
	[pk iterator_init];
	while ((obj = [pk iterator_next]))
	{
		//
		// Проверяем только рекально существующие объекты
		//
		obj = tuple_visible_left (obj);
		if (!obj)
			continue;

		//
		// Для каждого объекта проходим по всем вторичным индексам
		//
		foreach_indexi (1, index, _osp)
		{
			//
			// Проверяем должен ли объект находится в индексе
			//
			bool m = tuple_match (&index->conf, obj);

			//
			// Находим объект в индексе
			//
			struct tnt_object* index_obj = [index find_obj:obj];

			//
			// Если объект должен находиться в индексе, но не находится там,
			// то это ошибка
			//
			if (m && !index_obj)
				say_error ("index %i of object space %i violation found at "
						   "position %zi (object not found in index)",
						   index->conf.n, _osp->n, pk_rows);

			//
			// Если объект не должен находиться в индексе, но находится там,
			// то это ошибка
			//
			if (!m && index_obj)
				say_error ("index %i of object space %i violation found at "
						   "position %zi (object found in index)",
						   index->conf.n, _osp->n, pk_rows);
		}

		//
		// Временно засыпаем через заданное количество проверенных объектов
		// для того, чтобы не грузить ядро процессора непрерывно и дать поработать
		// другим процессам, поскольку реальная скорость сброса снапшота нам
		// не принципиальна, а данная функция вызывается только оттуда
		//
		// Используем блокирующую функцию nanosleep, так как сброс снапшота
		// происходит в исключительном режиме
		//
		if ((cfg.snap_dump_check_rows > 0) && ((++pk_rows%cfg.snap_dump_check_rows) == 0))
		{
			struct timespec duration;
			//set cfg.snap_dump_check_sleep in milliseconds
			duration.tv_sec  = (cfg.snap_dump_check_sleep >= 1000) ? cfg.snap_dump_check_sleep/1000 : 0;
			duration.tv_nsec = (cfg.snap_dump_check_sleep%1000)*1000000;
			nanosleep (&duration, NULL);
		}
	}
}

static void box_init (void);
static int box_config_check (struct octopus_cfg* _new);
static void box_config_reload (struct octopus_cfg* _old, struct octopus_cfg* _new);
static id<Executor> box_create (id<Shard> _shard);

//
// Гарантируем инициализацию модулей конфигурации и Recovery до данного
// модуля
//
static const char* g_module_depend_on[] = {"onlineconf", "recovery", NULL};
static struct tnt_module g_module_box =
{
	.name          = g_module_name,
	.version       = box_version_string,
	.depend_on     = g_module_depend_on,
	.init          = box_init,
	.check_config  = box_config_check,
	.reload_config = box_config_reload,
	.print_row     = box_print_row,
	.create        = box_create
};

@implementation Box
-(Box*)
init_with_shard:(id<Shard>)_shard
{
	[super init_with_shard:_shard];

	return self;
}

-(const struct tnt_module*)
module
{
	return &g_module_box;
}

-(u8)
opstate
{
	return long_opstate;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	say_debug2 ("%s shard:%"PRIu16" tag:%s", __func__, [[self shard] id], xlog_tag_to_a (_tag, NULL));

	assert ((_tag == (shard_state|TAG_SYS)) || (!long_op && (long_opstate == 0)));

	int tag_type = _tag&TAG_TYPE_MASK;
	int tag      = _tag&TAG_MASK;

	//
	// Обработка системных команд
	//
	if (tag_type == TAG_SYS)
	{
		if (tag == shard_state)
		{
			[super apply:_tag len:_len data:_data];

			if ([self state] == SHARD_STATE_VALID_D)
			{
				say_debug ("%s shard:%"PRIu16" set valid state of box", __func__, [[self shard] id]);

				//
				// Если инстанс запущен в нормальном режиме работы, это нулевой щард и данный
				// инстанс является его лидером, то запускаем для него постороение таблиц из
				// конфигурации, если они там, конечно, заданы
				//
				if (cfg.object_space && (rcvr_mode () == RCVR_MODE_NORMAL) && ([[self shard] id] == cfg.object_space_shard) && ([[self shard] role] == SHARD_ROLE_LEADER))
				{
					//
					// Проверяем существование таблиц, если хоть одна таблица задана, то
					// ничего не делаем
					//
					int i = 0;
					for (; i < nelem (object_space_registry); ++i)
					{
						if (object_space_registry[i])
							break;
					}

					//
					// Создаём таблицы из конфигурации только если их нет вообще
					//
					if (i == nelem (object_space_registry))
					{
						//
						// Привязываем буфер к пулу управления памятью. Буфер делаем один на все
						// операции, чтобы не забивать память постоянными перераспределениями
						//
						struct tbuf buf = TBUF (NULL, 0, fiber->pool);

						//
						// Создаём таблицы из конфигурации
						//
						// Разделение на две функции сложилось исторически, когда команды создания
						// в журнал и снапшот не писались, а грузились только из конфигурации. Для
						// того, чтобы оптимизировать загрузку данных из снапшота сначала создавались
						// таблицы только с первичными индексами, затем в них грузились данные, а
						// затем уже создавались и перестраивались вторичные индексы. Сейчас это
						// уже не актуально, но переделывать я не стал
						//
						configure_pk (self);
						configure_secondary (self);

						//
						// Пишем команды создания таблиц и индексов в журнал
						//
						for (int j = 0; j < nelem (object_space_registry); ++j)
						{
							struct object_space* osp = object_space_registry[j];
							if (!osp)
								continue;

							//
							// Сейчас нельзя задать в конфигурации таблицы, которые не
							// сохранялись бы в снапшоте и журнале. Без этого не будет
							// работать синхронизация данных
							//
							assert (osp->snap && osp->wal);
							{
								Index<BasicIndex>* pk = osp->index[0];

								//
								// Пишем в буфер конфигурацию таблицы и её первичного индекса
								//
								int flags = (osp->snap ? 1 : 0) | (osp->wal ? 2 : 0);
								tbuf_reset (&buf);
								write_i32  (&buf, j);
								write_i32  (&buf, flags);
								write_i8   (&buf, osp->cardinality);
								index_conf_write (&buf, &pk->conf);
								//
								// Пишем в журнал команду создания таблицы
								//
								if ([[self shard] submit:(CREATE_OBJECT_SPACE<<5)|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
									raise_fmt ("%s: can't write object space [%i] configuration into wlog", __func__, j);

								//
								// Пишем в журнал команды создания вторичных индексов
								//
								foreach_index (index, osp)
								{
									//
									// Пропускаем первичный индекс таблицы так как он уже
									// был сохранён ранее как часть описания таблицы
									//
									if (index->conf.n == 0)
										continue;

									//
									// Пишем в буфер конфигурацию вторичного индекса
									//
									tbuf_reset (&buf);
									write_i32  (&buf, j);
									write_i32  (&buf, 0); // flags
									write_i8   (&buf, index->conf.n);
									index_conf_write (&buf, &index->conf);
									//
									// Пишем в журнал команду создания индекса
									//
									if ([[self shard] submit:(CREATE_INDEX<<5)|TAG_WLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
										raise_fmt ("%s: can't write index [%i/%i] configuration into wlog", __func__, j, index->conf.n);
								}
							}
						}

						//
						// Выводим информацию по текущей конфигурации в лог
						//
						say_info ("Object spaces from configuration:");
						for (u32 n = 0; n < nelem (object_space_registry); ++n)
						{
							struct object_space* osp = object_space_registry[n];
							if (!osp)
								continue;

							say_info ("  Object space %i", n);
							foreach_index (index, osp)
								say_info ("    index[%i]: %s", index->conf.n, [index info]);
						}
					}
				}
			}
			else
			{
				say_debug ("%s set state %"PRIi8" of box", __func__, [self state]);

				//
				// При переводе шарда в невалидное состояние останавливаем
				// длительную операцию
				//
				switch ([self state])
				{
					case SHARD_STATE_INVALID_D:
					case SHARD_STATE_INVALID_RUN_CRC_D:
					case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
						if (long_op)
							resume (long_op, NULL);
						break;

					default:
						break;
				}
			}
		}

		//
		// На другие системные команды не реагируем
		//
		return;
	}

	//
	// Обработка команд по изменению структуры таблиц из журнала и снапшота
	//
	if (tag >= (CREATE_OBJECT_SPACE<<5))
	{
		//
		// Создаём мета-транзакцию
		//
		assert (mtxn.box == NULL);
		mtxn.op  = (tag >> 5);
		mtxn.box = self;

		say_debug3 ("%s row:%s", __func__, box_row_to_a (_tag, &TBUF (_data, _len, NULL)));
		@try
		{
			box_meta_prepare (&mtxn, &TBUF (_data, _len, NULL), NULL);
			if ([self opstate] == 0)
				box_meta_commit (&mtxn);
		}
		@catch (id e)
		{
			box_meta_rollback (&mtxn);
			@throw;
		}

		return;
	}

	//
	// Обработка команд по загрузке данных в таблицы
	//
	switch (tag_type)
	{
		case TAG_WLOG:
		{
			//
			// Создаём транзакцию
			//
			struct box_txn txn = {.box = self, .mode = RW, .ops = TAILQ_HEAD_INITIALIZER (txn.ops)};

			say_debug3 ("%s row:%s", __func__, box_row_to_a (_tag, &TBUF (_data, _len, NULL)));
			fiber->txn = &txn;
			@try
			{
				struct tbuf data = TBUF (_data, _len, NULL);

				//
				// Одиночная операция
				//
				if (tag == wlog_data)
				{
					//
					// Код операции
					//
					int op = read_u16 (&data);

					//
					// Выполнение операции
					//
					box_prepare (&txn, op, data.ptr, tbuf_len (&data));
				}
				//
				// Tag Length Value запись
				//
				else if (tag == tlv)
				{
					//
					// Пока буфер не пуст
					//
					while (tbuf_len (&data) > 0)
					{
						//
						// Загружаем данные из tlv буфера
						//
						struct tlv* tlv = read_bytes (&data, sizeof (*tlv));
						tbuf_ltrim  (&data, tlv->len);

						//
						// Загружаем данные в базу
						//
						prepare_tlv (&txn, tlv);
					}
				}
				//
				// Пользовательские операции
				//
				else if (tag >= user_tag)
				{
					//
					// Выполняем операцию, закодированную в тэге
					//
					box_prepare (&txn, tag >> 5, data.ptr, tbuf_len (&data));
				}
				else
				{
					return;
				}

				//
				// Фиксируем выполнение операции
				//
				box_commit (&txn);
			}
			@catch (id e)
			{
				//
				// В случае ошибки откатываем операцию
				//
				box_rollback (&txn);
				@throw;
			}

			break;
		}

		case TAG_SNAP:
		{
			//
			// Если это не данные снапшота
			//
			if (tag != snap_data)
				return;

			//
			// Восстанавливаемые данные
			//
			say_debug3 ("%s row:%s", __func__, box_row_to_a (_tag, &TBUF (_data, _len, NULL)));

			//
			// Заголовок записи снапшота
			//
			struct tbuf data = TBUF (_data, _len, NULL);
			const struct box_snap_row* snap_row = box_snap_row (&data);

			//
			// Таблица, для которой восстанавливаются данные
			//
			struct object_space* osp = object_space_registry[snap_row->object_space];
			if (!osp)
				raise_fmt ("object_space %i is not configured", snap_row->object_space);

			//
			// Проверяем наличие у таблицы первичного индекса
			//
			assert (osp->index[0]);

			//
			// Добавляем запись в таблицу (данные добавляются только в первичный
			// индекс)
			//
			snap_insert_row (osp, snap_row->tuple_size, snap_row->data, snap_row->data_size);
			break;
		}
	}
}

-(void)
info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx
{
	assert (_out && _pfx && _dlm && _sfx);

	tbuf_printf (_out, "%snamespaces%s%s", _pfx, _dlm, _sfx);
	for (u32 n = 0; n < nelem (self->object_space_registry); ++n)
	{
		if (!self->object_space_registry[n])
			continue;

		struct object_space* osp = self->object_space_registry[n];
		tbuf_printf (_out, "%s  - n%s%i%s", _pfx, _dlm, n, _sfx);
		tbuf_printf (_out, "%s    obj_bytes%s%"PRIu64"%s", _pfx, _dlm, osp->obj_bytes, _sfx);
		tbuf_printf (_out, "%s    slab_bytes%s%"PRIu64"%s", _pfx, _dlm, osp->slab_bytes, _sfx);
		tbuf_printf (_out, "%s    indexes%s%s", _pfx, _dlm, _sfx);

		foreach_index (index, osp)
		{
				tbuf_printf (_out, "%s      - n%s%i%s", _pfx, _dlm, index->conf.n, _sfx);
				tbuf_printf (_out, "%s        type%s%s%s", _pfx, _dlm, index_type(index->conf.type), _sfx);
				tbuf_printf (_out, "%s        unique%s%s%s", _pfx, _dlm, index->conf.unique ? "true" : "false", _sfx);
				tbuf_printf (_out, "%s        notnull%s%s%s", _pfx, _dlm, index->conf.notnull ? "true" : "false", _sfx);
				tbuf_printf (_out, "%s        cardinality%s%"PRIu32"%s", _pfx, _dlm, index->conf.cardinality, _sfx);
				tbuf_printf (_out, "%s        objects%s%"PRIu32"%s", _pfx, _dlm, [index size], _sfx);
				tbuf_printf (_out, "%s        slots%s%"PRIu32"%s", _pfx, _dlm, [index slots], _sfx);
				tbuf_printf (_out, "%s        bytes%s%"PRIu64"%s", _pfx, _dlm, [index bytes], _sfx);
				tbuf_printf (_out, "%s        fields%s%s", _pfx, _dlm, _sfx);
				for (int i = 0; i < index->conf.cardinality; ++i)
				{
						tbuf_printf (_out, "%s        - index%s%i%s", _pfx, _dlm, index->conf.field[i].index, _sfx);
						tbuf_printf (_out, "%s          type%s%s%s", _pfx, _dlm, index_field_type (index->conf.field[i].type), _sfx);
						tbuf_printf (_out, "%s          order%s%s%s", _pfx, _dlm, index_sort_order (index->conf.field[i].sort_order), _sfx);
				}
		}
	}
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn
{
	assert (_snap);
	assert (_ssn > 0);

	title ("dumper of pid %"PRIu32": dumping actions", getppid ());

	//
	// Идентификатор шарда
	//
	u16 sid = [[self shard] id];

	//
	// Номер состояния шарда
	//
	u64 scn = [[self shard] scn];
	if (!scn)
		return 0;

	//
	// Пул для управления памятью в процессе работы процедуры
	//
	struct palloc_pool* pool = palloc_create_pool ((struct palloc_config) {.name = __func__});

	//
	// Привязываем буфер к пулу управления памятью. Буфер делаем один на все
	// операции, чтобы не забивать память постоянными перераспределениями
	//
	struct tbuf buf = TBUF (NULL, 0, pool);

	//
	// Подсчитываем общее количество записей во всех таблицах
	//
	size_t total_rows = 0;
	for (int n = 0; n < nelem (object_space_registry); ++n)
	{
		if (object_space_registry[n] && object_space_registry[n]->snap)
			total_rows += [object_space_registry[n]->index[0] size];
	}

	//
	// Обработанное число записей на текущий момент
	//
	size_t rows = 0;
	@try
	{
		//
		// Проходим по всем таблицам
		//
		for (int n = 0; n < nelem (object_space_registry); ++n)
		{
			struct box_snap_row header;
			struct tnt_object* obj = NULL;

			//
			// Пропускаем несконфигурированные и не сохраняемые таблицы
			//
			if (!object_space_registry[n] || !object_space_registry[n]->snap)
				continue;

			//
			// Таблица для анализа
			//
			struct object_space* osp = object_space_registry[n];
			assert (n == osp->n);

			//
			// Проверяем, что все данные в таблице правильно проиндексированы
			//
			// В случае обнаружения ошибок просто выводим сообщения об ошибках
			// для того, чтобы администраторы могли разобраться с проблемой.
			// При этом запись снапшота не прерываем, так как само содержание
			// индексов не сохранятся и при обратной загрузке они будут
			// перестроены
			//
			verify_indexes (osp);

			//
			// Первичный ключ таблицы, по которому будем выполнять сканирование записей
			//
			Index<BasicIndex>* pk = osp->index[0];

			//
			// Пишем в буфер конфигурацию таблицы и первичного индекса
			//
			tbuf_reset (&buf);
			write_i32  (&buf, n);
			write_i32  (&buf, (osp->snap ? 1 : 0) | (osp->wal ? 2 : 0));
			write_i8   (&buf, osp->cardinality);
			index_conf_write (&buf, &pk->conf);
			//
			// Пишем в журнал команду создания таблицы
			//
			if (!xlog_append (_snap, sid, scn, ++_ssn, (CREATE_OBJECT_SPACE<<5)|TAG_SNAP, tbuf_len (&buf), buf.ptr))
			{
				say_error ("%s: can't write object space configuration [%i] into snapshot", __func__, osp->n);
				return 0;
			}

			//
			// Проходим по всем объектам таблицы
			//
			size_t osp_pk_rows = 0;
			[pk iterator_init];
			while ((obj = [pk iterator_next]))
			{
				//
				// Запоминаем исходный объект из индекса для вывода диагностики
				//
				struct tnt_object* origin = obj;
				//
				// Запись для вывода в журнал берём последнюю подверждённую
				//
				obj = tuple_visible_left (obj);
				if (!obj)
					continue;

				//
				// Проверяем тип объекта
				//
				switch (obj->type)
				{
					case BOX_SMALL_TUPLE:
					case BOX_TUPLE:
						break;

					case BOX_PHI:
						say_error ("%s: heap invariant violation: n:%i tuple %p "
								   "is a PHI (PHI recursion found in %p)", __func__,
								   n, obj, origin);
						if (origin->type == BOX_PHI)
							TRACE_PHI_CELLS (box_phi (origin));
						TRACE_PHI_CELLS (box_phi (obj));
						return 0;

					default:
						say_error ("%s: heap invariant violation: n:%i tuple %p "
								   "with wrong type %i found in %p", __func__,
								   n, obj, obj->type, origin);
						if (origin->type == BOX_PHI)
							TRACE_PHI_CELLS (box_phi (origin));
						return 0;
				}

				//
				// Проверяем валидность записи
				//
				if (!tuple_valid (obj))
				{
					say_error ("%s: heap invariant violation: n:%i invalid tuple %p", __func__, n, obj);
					return 0;
				}

				//
				// Проверяем счётчик ссылок
				//
				if ((obj->type == BOX_TUPLE) && (container_of (obj, struct gc_oct_object, obj)->refs <= 0))
				{
					say_error ("%s: heap invariant violation: n:%i obj->refs == %i", __func__, n, container_of (obj, struct gc_oct_object, obj)->refs);
					return 0;
				}

				//
				// Формируем заголовок для записи в лог
				//
				header.object_space = n;
				header.tuple_size   = tuple_cardinality (obj);
				header.data_size    = tuple_bsize (obj);

				//
				// Пишем запись в буфер
				//
				tbuf_reset  (&buf);
				tbuf_append (&buf, &header, sizeof (header));
				tbuf_append (&buf, tuple_data (obj), header.data_size);
				//
				// Пишем данные в снапшот
				//
				if (!xlog_append (_snap, sid, scn, ++_ssn, snap_data|TAG_SNAP, tbuf_len (&buf), buf.ptr))
				{
					say_error ("%s: can't write tuple into WLOG", __func__);
					return 0;
				}

				//
				// Общее количество объектов в первичном ключе
				//
				++osp_pk_rows;

				//
				// Индикация прогресса записи данных
				//
				if (++rows%100000 == 0)
				{
					float pct = 100.0*rows/total_rows;

					say_info ("%.1fM/%.2f%% rows written", rows/1000000.0, pct);
					title ("dumper of pid %"PRIu32": dumping actions (%.1fM/%.2f%% rows)",
						   getppid (), rows/1000000.0, pct);
				}
			}

			//
			// Пишем конфигурацию индексов в конце снапшота, чтобы они перегенерировались
			// после того, как будут загружены все данные снапшота
			//
			foreach_index (index, osp)
			{
				//
				// Пропускаем первичный индекс таблицы так как он уже был
				// сохранён ранее как часть команды создания таблицы
				//
				if (index->conf.n == 0)
					continue;

				//
				// Пишем в буфер конфигурацию индекса
				//
				tbuf_reset (&buf);
				write_i32  (&buf, n);
				write_i32  (&buf, 0); // flags
				write_i8   (&buf, index->conf.n);
				index_conf_write (&buf, &index->conf);
				//
				// Пишем в снапшот команду создания индекса
				//
				if (!xlog_append (_snap, sid, scn, ++_ssn, (CREATE_INDEX<<5)|TAG_SNAP, tbuf_len (&buf), buf.ptr))
				{
					say_error ("%s: can't write index configuration into snapshot", __func__);
					return 0;
				}
			}
		}
	}
	@catch (Error* e)
	{
		say_error ("%s: %s", __func__, [e reason]);
		[e release];
		return 0;
	}
	@catch (id e)
	{
		say_error ("%s: unknown", __func__);
		[e free];
		return 0;
	}
	@finally
	{
		//
		// Удаляем всю память, распределённую в процессе работы процедуры
		// при любом её завершении
		//
		palloc_destroy_pool (pool);
	}

	return _ssn;
}

-(id)
free
{
	//
	// Запускаем вычистку таблиц из памяти в отдельной нити
	//
	// Проверку на запуск нити не делаем, так как при пустом шарде или если
	// все таблицы шарда пусты нить может завершиться ни разу не вызвав yield,
	// что приведёт к возврату здесь NULL
	//
	fiber_create ("box/free", box_meta_drop_osps_fb,
				  object_space_registry, nelem (object_space_registry),
				  (u32)cfg.long_op_batch_limit);

	//
	// Окончательно удаляем объект состояния
	//
	return [super free];
}
@end

/**
 * @brief Обработчик изменений БД для сервиса только-чтение
 */
static void
box_roerr (struct netmsg_head* _h __attribute__((unused)), struct iproto* _request __attribute__((unused)))
{
	iproto_raise (ERR_CODE_NONMASTER, "updates are forbidden");
}

#define foreach_op(...) for (int* op = (int[]){__VA_ARGS__, 0}; *op; ++op)

/**
 * @brief Регистрация обработчиков первичного сервиса
 */
static void
box_init_primary (struct iproto_service* _primary)
{
	assert (_primary);

	//
	// Регистрируем обработчики выборок
	//
	// Эти обработчики никогда не встают на ожидании каких-либо событий,
	// поэтому они выполняются в основной нити обработки запросов без
	// передачи их в нити "воркеры", поскольку это бессмыслено
	//
	foreach_op (NOP, SELECT, SELECT_LIMIT)
		service_register_iproto (_primary, *op, box_select_cb, IPROTO_NONBLOCK);

	//
	// Регистрируем обработчики команд модификации данных
	//
	// Данные команды запускаются в отдельных нитях, так как они могут повисать
	// на ожидании в [shard submit:len:data]. В момент ожидания управление будет
	// передано другим нитям обработки запросов. Для этого регистрируем данные
	// обработчики без IPROTO_NONBLOCK. Поскольку это команды модификации данных,
	// то они могут быть запущены только на мастере. Для этого регистрируем их
	// с флагом IPROTO_ON_MASTER. Поскольку у нас реализованы транзакции, то
	// данные обработчики могут выполняться "параллельно" добавляя новые
	// модификации после предыдущих. При этом модификации никогда не смешиваются,
	// а выстраиваются в очередь. Если возникнет сбой в одном из запросов, то
	// будут отменены его модификации и модификации, сделанные всеми последующими
	// запросами. Транзакции позволяют регистрировать обработчики без указания
	// флага IPROTO_WLOCK и выполнять запросы "параллельно"
	//
	foreach_op (INSERT, UPDATE_FIELDS, DELETE, DELETE_1_3)
		service_register_iproto (_primary, *op, box_cb, IPROTO_ON_MASTER);

	//
	// Регистрируем обработчики команд модификации структуры данных
	//
	// Данные обработчики хотя и выполняются в рамках транзакций однако требуют
	// работы в режиме исключительного доступа к шарду и могут выполняться только
	// на мастере, поэтому регистрируем их с флагами IPROTO_ON_MASTER и IPROTO_WLOCK
	//
	foreach_op (CREATE_OBJECT_SPACE, CREATE_INDEX, DROP_OBJECT_SPACE, DROP_INDEX, TRUNCATE)
		service_register_iproto (_primary, *op, box_meta_cb, IPROTO_ON_MASTER|IPROTO_WLOCK);

#if CFG_lua_path || CFG_caml_path
	//
	// allow select only lua procedures updates are blocked by luaT_box_dispatch()
	//
	// FIXME: что-то я пока не нашёл никаких блокировок и пока не понял, как
	//        решается вопрос с параллелизацией выполнения данных процедур
	//
	service_register_iproto (_primary, EXEC_LUA, box_proc_cb, 0);
#endif
}

/**
 * @brief Регистрация обработчиков вторичного сервиса
 */
static void
box_init_secondary (struct iproto_service* _secondary)
{
	//
	// Если задан вторичный сервис для обработки @a iproto-запросов
	//
	if (_secondary)
	{
		foreach_op (NOP, SELECT, SELECT_LIMIT)
			service_register_iproto (_secondary, *op, box_select_cb, IPROTO_NONBLOCK);

		foreach_op (INSERT,
					UPDATE_FIELDS,
					DELETE,
					DELETE_1_3,
					CREATE_OBJECT_SPACE,
					CREATE_INDEX,
					DROP_OBJECT_SPACE,
					DROP_INDEX,
					TRUNCATE)
			service_register_iproto (_secondary, *op, box_roerr, IPROTO_NONBLOCK);

#if CFG_lua_path || CFG_caml_path
		//
		// allow select only lua procedures updates are blocked by luaT_box_dispatch()
		//
		service_register_iproto (_secondary, EXEC_LUA, box_proc_cb, 0);
#endif
	}
}

/**
 * @brief Вторая часть инициализации
 */
static void
box_init_finalize (struct iproto_service* _primary, struct iproto_service* _secondary, void* _data _unused_)
{
	box_init_primary (_primary);
	box_init_secondary (_secondary);

#if CFG_lua_path
	//
	// Инициализация подсистемы запуска Lua-скриптов
	//
	luaT_openbox (root_L);
	luaO_require_or_panic ("box_init", false, NULL);
#endif

#if CFG_caml_path
	//
	// Инициализация подсистемы запуска Ocaml-скриптов
	//
	extern void oct_caml_plugins ();
	oct_caml_plugins ();
#endif

	say_info ("%s: %s fully initialized", __func__, g_module_name);
}

/**
 * @brief Статистика по использованию памяти
 */
static void
box_stat_mem_cb (int _base _unused_)
{
	char cbuf[64];
	struct tbuf buf = TBUF_BUF (cbuf);

	for (u16 i = 0; i < MAX_SHARDS; ++i)
	{
		Box* box = box_getSelfByID (i, true);
		for (u32 n = 0; box && (n < nelem (box->object_space_registry)); ++n)
		{
			struct object_space* osp = box->object_space_registry[n];
			if (osp)
			{
				//
				// Общая часть имён
				//
				tbuf_reset      (&buf);
				tbuf_append_lit (&buf, "space_");
				tbuf_putu       (&buf, n);
				tbuf_putc       (&buf, '@');
				tbuf_putu       (&buf, i);
				size_t len = tbuf_len (&buf);

				tbuf_append_lit (&buf, "_objects");
				stat_report_gauge (buf.ptr, tbuf_len(&buf), [osp->index[0] size]);

				tbuf_reset_to   (&buf, len);
				tbuf_append_lit (&buf, "_obj_bytes");
				stat_report_gauge (buf.ptr, tbuf_len(&buf), osp->obj_bytes);

				tbuf_reset_to   (&buf, len);
				tbuf_append_lit (&buf, "_slab_bytes");
				stat_report_gauge(buf.ptr, tbuf_len(&buf), osp->slab_bytes);

				//
				// Общая часть имён для вывода индексов
				//
				tbuf_reset_to   (&buf, len);
				tbuf_append_lit (&buf, "_ix_");
				len = tbuf_len (&buf);

				foreach_index (index, osp)
				{
					tbuf_reset_to   (&buf, len);
					tbuf_putu       (&buf, index->conf.n);
					tbuf_append_lit (&buf, "_bytes");
					stat_report_gauge (buf.ptr, tbuf_len(&buf), [index bytes]);
				}
			}
		}
	}
}

/**
 * @brief Первая часть инициализации, которая непосредственно
 *        вызывается для инициализации модуля
 */
static void
box_init (void)
{
	say_info ("%s: %s start initialization ...", __func__, g_module_name);

	//
	// Инициализация системы управления памятью для box_phi и box_phi_cell
	//
	phi_cache_init ();

	//
	// Инициализация подсистемы статистики
	//
	box_stat_init ();

	//
	// Регистрация процедуры сбора статистики использования памяти
	//
	stat_register_callback ("box_mem", box_stat_mem_cb);

	//
	// Инициализация подсистемы печати
	//
	box_print_init ();

	//
	// Запрашиваем модуль Recovery сделать начальный запуск и вызвать нас с
	// заданной функцией после запуска в работу
	//
	rcvr_run (box_init_finalize, NULL);
}

/**
 * @brief Проверка конфигурации
 */
static int
box_config_check (struct octopus_cfg* _new)
{
	int errors = 0;

	if (_new->object_space != NULL)
	{
		for (u32 i = 0; i < OBJECT_SPACE_MAX; ++i)
		{
			if (_new->object_space[i] == NULL)
				break;

			if (!CNF_STRUCT_DEFINED (_new->object_space[i]))
				continue;

			if (!_new->object_space[i]->index)
			{
				say_error ("%s: (object_space = %"PRIu32") at least one index must be defined", __func__, i);
				++errors;
			}

			for (int j = 0; j < MAX_IDX; ++j)
			{
				if (!_new->object_space[i]->index[j])
					break;

				if (!CNF_STRUCT_DEFINED (_new->object_space[i]->index[j]))
					continue;

				struct index_conf* ic = cfg_box2index_conf (_new->object_space[i]->index[j], i, j, 0);
				if (ic == NULL)
					++errors;
				else
					free (ic);
			}
		}
	}

	if (_new->on_snapshot_duplicates)
	{
		for (int i = 0; _new->on_snapshot_duplicates[i]; ++i)
		{
			if (!CNF_STRUCT_DEFINED (_new->on_snapshot_duplicates[i]))
				continue;

			__typeof__ (_new->on_snapshot_duplicates[i]->index) indexes = _new->on_snapshot_duplicates[i]->index;
			if (!indexes)
			{
				say_error ("%s: no indexes for on_snapshot_duplicates[%d]", __func__, i);
				++errors;
			}
			else
			{
				for (int j = 0; indexes[j]; ++j)
				{
					if (!CNF_STRUCT_DEFINED (indexes[j]))
						continue;

#define eq(t, s) (strcasecmp((t),(s)) == 0)
					const char* action = indexes[j]->action;
					if (!action || !(eq (action, "DELETE") || !eq (action, "IGNORE")))
						say_warn ("%s: on_snapshot_duplicates[%d].index[%d].action unknown (=\"%s\")",
									__func__, i, j, action ?: "<null>");
#undef eq
				}
			}
		}
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Перезагрузка конфигурации
 */
static void
box_config_reload (struct octopus_cfg* _old _unused_, struct octopus_cfg* _new _unused_)
{
	//
	// Пока здесь ничего не делаем, так как конфигурация модуля Box не
	// меняется на лету
	//
}

/**
 * @brief Создать блок управления состоянием для заданного
 *        шарда
 */
static id<Executor>
box_create (id<Shard> _shard)
{
	return [[Box alloc] init_with_shard:_shard];
}

register_module (g_module_box)
register_source ()
