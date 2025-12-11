/**
 * @file
 * @brief Реализация модуля
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <cfg/defs.h>
#include <cfg/octopus.h>

#include <util.h>
#include <fiber.h>
#include <iproto.h>
#include <log_io.h>
#include <say.h>
#include <stat.h>
#include <octopus.h>
#include <tbuf.h>
#include <util.h>
#include <objc.h>
#include <index.h>
#include <spawn_child.h>

#include <net_service_iproto_sharded.h>

#include <log_io.h>
#include <log_io_raft.h>
#include <log_io_recovery.h>

#include <mod/box/common.h>
#include <mod/box/op.h>
#include <mod/box/meta_op.h>
#include <mod/box/box.h>
#include <mod/box/src-lua/moonbox.h>
#include <mod/box/box_version.h>
#include <mod/box/print.h>
#include <mod/box/tuple_index.h>

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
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
 * @brief Для быстрого доступа к классу кэшируем его при первом вызове
 */
static inline Class
box_getClass ()
{
	static Class box_class = nil;
	if (!box_class)
		box_class = [Box class];

	return box_class;
}

Box*
box_getSelfByID (u16 _sid, bool _nothrow)
{
	//
	// Проверяем наличие шарда
	//
	id<Shard> shard = rcvr_shard (_sid);
	if (!shard)
	{
		if (_nothrow)
			return nil;

		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no such shard");
	}

	//
	// Получаем указатель на объект состояния
	//
	// FIXME: для скорости прибито к Raft реализации шарда. Благо у нас пока
	//        других реализаций нет
	//
	id<Executor> self = raft_getExecutor (shard);

	//
	// Проверяем, что это действительно Box-шард
	//
	// Для C++ легко меняется на dynamic_cast<Box*>, поэтому оставляем
	//
	if (!self || (object_getClass (self) != box_getClass ()))
	{
		if (_nothrow)
			return nil;

		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no box shard");
	}

	//
	// Проверяем статус
	//
	if (!executor_is_valid (self))
	{
		if (_nothrow)
			return nil;

		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard in invalid state:%"PRIi8,
						  [self state]);
	}

	return (Box*)self;
}

Box*
shard_box ()
{
	//
	// Если нить не имеет ассоциированной транзакции, то невозможно
	// определить связанный с нитью шард
	//
	if (!fiber->txn)
		return NULL;

	//
	// Если с нитью ассоциирована не Box транзакция по изменению данных,
	// то доступ к данным с использованием интерфейса Box невозможен
	//
	if (fiber->txn->type != BOX_OP_TXN_TYPE)
		return NULL;

	//
	// Это транзакция Box для изменения данных, можно работать
	//
	return container_of (fiber->txn, struct box_txn, txn)->box;
}

int
shard_box_id ()
{
	return box_shard_id (shard_box ());
}

int
box_shard_id (Box* _box)
{
	if (!_box)
		return -1;

	return (int)[[_box shard] id];
}

struct tnt_object*
box_tuple_visible (struct tnt_object* _obj, const Index* _idx _unused_)
{
	if (!fiber->txn || (fiber->txn->type != BOX_OP_TXN_TYPE))
		raise_fmt ("%s: data access without transaction ot with wrong transaction type is forbidden", __func__);

	struct box_txn* txn = container_of (fiber->txn, struct box_txn, txn);
	switch (txn->mode)
	{
		case RO:
			_obj = tuple_visible_left (_obj);

			assert (!_obj || tuple_match (&_idx->conf, _obj));
			break;

		case RW:
			//
			// Если просматриваем неподверждённый объект, то увеличиваем
			// общий счётчик таких объектов для транзакции
			//
			if (_obj && (_obj->type == BOX_PHI))
				++txn->read_uncommitted;
			_obj = tuple_visible_right (_obj);

			assert (!_obj || tuple_match (&_idx->conf, _obj));
			break;

		default:
			panic ("%s: unknown transaction mode", __func__);
			break;
	}

	return _obj;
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
	Box* box = shard_box ();
	if (!box)
		return -1;

	return box->version;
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
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "object_space %i is not exists", _n);

	return _box->object_space_registry[_n];
}

/**
 * @brief Создание индекса для заданного в конфигурации object_space
 *
 * FIXME: надо избавиться от паник и перейди к исключениям, так как невозможность
 *        создания таблиц для одного из шардов не повод рушить инстанс и нарушать
 *        работу остальных.
 */
static Index*
configure_index (int _i, int _j, Index* _pk)
{
	struct index_conf* ic = cfg_box2index_conf (cfg.object_space[_i]->index[_j], _i, _j, 1);
	if (!ic)
		panic ("%s: (object_space = %"PRIu32" index = %"PRIu32") unknown index type '%s'",
			   __func__, _i, _j, cfg.object_space[_i]->index[_j]->type);

	ic->n = _j;

	//
	// Первичный индекс должен быть уникальным
	//
	if ((_j == 0) && !ic->unique)
		panic ("%s: (object_space = %"PRIu32") object_space PK index must be unique",
			   __func__, _i);

	//
	// ... и не может быть частичным
	//
	if ((_j == 0) && ic->notnull)
		panic ("%s: (object_space = %" PRIu32 ") object_space PK index must include "
				"all objects and can't be notnull", __func__, _i);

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
	// Создаём индекс с заданной конфигурацией
	//
	Index* index = [Index new_conf:ic dtor:box_tuple_dtor ()];

	//
	// Можно удалить конфигурацию индекса
	//
	free (ic);

	//
	// Если индекс по каким-то причинам создать не удалось
	//
	if (!index)
		panic ("%s: (object_space = %" PRIu32 " index = %" PRIu32 ") "
			   "XXX unknown index type '%s'", __func__, _i, _j,
			   cfg.object_space[_i]->index[_j]->type);

	//
	// Если индекс поддерживает резервирование, то резервируем место для
	// данных либо по предположительному количеству записей из конфигурации
	// (для первичного ключа), либо по максимальному из приблизительного
	// количества записей и размеру первичного ключа
	//
	// FIXME: используется только при создании таблицы из конфигурации, так что
	//        сейчас практически бесполезно
	//
	if ([index conformsToProtocol:@protocol(HashResize)])
	{
		if (_pk)
			[(id)index resize:MAX (cfg.object_space[_i]->estimated_rows, [_pk size])];
		else
			[(id)index resize:cfg.object_space[_i]->estimated_rows];
	}

	return index;
}

/**
 * @brief Создание таблиц из конфигурации для заданного шарда
 */
static void
configure_pk (Box* _box, u16 _sid)
{
	//
	// Для всех возможных таблиц и их определений в конфигурации
	//
	for (int i = 0; (i < nelem (_box->object_space_registry)) && cfg.object_space && cfg.object_space[i]; ++i)
	{
		//
		// Пропускаем уже созданные таблицы
		//
		if (_box->object_space_registry[i])
			continue;

		//
		// Пропускаем не определённые конфигурации
		//
		if (!CNF_STRUCT_DEFINED (cfg.object_space[i]))
			continue;

		//
		// Пропускаем таблицы, который указаны как не разрешённые или
		// игнорируемые
		//
		if (cfg.object_space[i]->enabled == 0)
			continue;

		//
		// Если для таблицы задан список шардов, то проверяем, что она
		// соответствует данному шарду. Если список не задан, то её
		// разрешено создавать в любом шарде
		//
		if (cfg.object_space[i]->shards && *cfg.object_space[i]->shards)
		{
			struct octopus_cfg_object_space_shards** p = cfg.object_space[i]->shards;
			for (; p && *p; ++p)
			{
				if (!CNF_STRUCT_DEFINED (*p))
					continue;

				if ((*p)->sid == _sid)
					break;
			}

			if (!p || !*p)
				continue;
		}

		//
		// Создаём таблицу
		//
		struct object_space* osp = _box->object_space_registry[i] = xcalloc (1, sizeof (struct object_space));
		//
		// Копируем конфигурацию
		//
		osp->n           = i;
		osp->cardinality = cfg.object_space[i]->cardinality;

		osp->statbase = -1;
		if (cfg.box_extended_stat != 0)
			object_space_stat_init ([[_box shard] id], osp);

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

/**
 * @brief Аргументы операции вывода дубликатов
 */
struct PrintDupArgs
{
	/**
	 * @brief Номер таблицы
	 */
	int space;

	/**
	 * @brief Номер индекса в таблице
	 */
	int index;
};

/**
 * @brief Функция вывода информации о найденных дубликатах в лог
 */
static void
box_idx_print_dups_obj (void* _vargs, struct tnt_object* _a, struct tnt_object* _b)
{
	struct PrintDupArgs* args = _vargs;

	struct tbuf out = TBUF (NULL, 0, fiber->pool);

	tbuf_printf (&out, "duplicate values space %d index %d : ", args->space, args->index);
	tuple_print (&out, tuple_cardinality (_a), tuple_data (_a));
	tbuf_printf (&out, " ");
	tuple_print (&out, tuple_cardinality (_b), tuple_data (_b));

	say_error ("%.*s", (int)tbuf_len (&out), (char*)out.ptr);
}

/**
 * @brief Функция вывода информации о найденных дубликатах в лог
 */
static void
box_idx_print_dups_nodes (void* _vargs, struct index_node* _a, struct index_node* _b, uint32_t _pos _unused_)
{
	box_idx_print_dups_obj (_vargs, _a->obj, _b->obj);
}

/**
 * @brief Построение вторичных индексов для таблицы
 *
 * Данную функцию можно вызывать произвольное количество раз, заполняет она
 * только ранее не заполненные индексы.
 *
 * @note Заполнение данными вторичных индексов сейчас не используется, так как
 *       данная функция вызывается только при создании таблиц из конфигурации,
 *       когда ещё никаких данных нет. При загрузке данных из снапшота и журнала
 *       данная функция не вызывается, там запускается заполнение индекса в фоне,
 *       чтобы не блокировать работу других шардов.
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
	// для древовидных индексов можно использовать более быстрый способ
	// построения индекса с предварительной сортировкой объектов по ключам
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

	title ("building_indexes/object_space: %i", _osp->n);
	say_info ("Building secondary indexes of object space %i", _osp->n);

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
	// Перестраиваем древовидные индексы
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
			// одновременно с генерацией ключей объектов
			//
			void* nodes = xmalloc (ntuples*trees[i]->node_size);

			//
			// Число сгенерированных ключей
			//
			u32 t = 0;

			//
			// Генерируем массив ключей индекса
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
					// Ключ объекта
					//
					struct index_node* node = nodes + t*trees[i]->node_size;

					//
					// Генерация ключа объекта
					//
					trees[i]->dtor (obj, node, trees[i]->dtor_arg);

					//
					// Число сгенерированных ключей
					//
					++t;
				}
			}

			//
			// Арументы операции сортировки
			//
			struct PrintDupArgs args = {.space = _osp->n, .index = trees[i]->conf.n};

			//
			// Сортируем массив ключей индекса. При нахождении дубликатов выводим
			// их в лог и завершаем работу программы
			//
			if ([trees[i] sort_nodes:nodes count:ntuples onduplicate:box_idx_print_dups_nodes arg:(void*)&args] > 0)
				panic ("duplicate tuples found, see logs for details");

			//
			// Строим индекс по массиву предварительно сгенерированных
			// и отсортированных ключей
			//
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
							//
							// Ищем дубликат, который полностью соответствует
							// объекту, добавляемому в индекс
							//
							// При восстановлении данных из снапшота или журнала
							// индекс не может содержать разные объекты, которые
							// дублируют друг друга
							//
							struct tnt_object* obj0 = [others[i] find_obj:obj];
							if (obj0)
							{
								//
								// Выводим данные о дубликатах в лог
								//
								struct PrintDupArgs args = {.space = _osp->n, .index = others[i]->conf.n};
								box_idx_print_dups_obj (&args, obj0, obj);

								raise_fmt ("duplicate tuples found for osp:%i index:%i",
										   _osp->n, others[i]->conf.n);
							}

							//
							// Добавляем объект в индекс
							//
							[others[i] replace:obj];
						}
						@catch (Error* e)
						{
							panic ("%s: can't load data with error %s", __func__, [e reason]);
						}
						@catch (...)
						{
							panic ("%s: can't load data with unknown error", __func__);
						}
					}
				}
			}
		}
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
verify_indexes (u16 _sid, struct object_space* _osp)
{
	//
	// Трек операции в заголовке процесса и в логе
	//
	title ("parent[%"PRIu32"] shard[%"PRIu16"] action[verify indexes of osp:%d]",
			getppid (), _sid, _osp->n);
	say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[verify indexes of osp:%d]",
				getppid (), _sid, _osp->n);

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
	u32 pk_size = [pk size];
	while ((obj = [pk iterator_next]))
	{
		//
		// Проверяем только реально существующие объекты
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
				say_error ("parent[%"PRIu32"] shard[%"PRIu16"] index %i of object "
						   "space %i violation found at position %zi (object not "
						   "found in index)", getppid (), _sid, index->conf.n,
						   _osp->n, pk_rows);

			//
			// Если объект не должен находиться в индексе, но находится там,
			// то это ошибка
			//
			if (!m && index_obj)
				say_error ("parent[%"PRIu32"] shard[%"PRIu16"] index %i of object "
						   "space %i violation found at position %zi (object found "
						   "in index)", getppid (), _sid, index->conf.n, _osp->n,
						   pk_rows);
		}

		//
		// Трек операции в заголовке процесса и в логе
		//
		if (++pk_rows%1000000 == 0)
		{
			float pct = 100.0*pk_rows/pk_size;

			title ("parent[%"PRIu32"] shard[%"PRIu16"] action[verify indexes of osp:%d %.1fM/%.2f%%]",
					getppid (), _sid, _osp->n, pk_rows/1000000.0, pct);
			say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[verify indexes of osp:%d %.1fM/%.2f%%]",
						getppid (), _sid, _osp->n, pk_rows/1000000.0, pct);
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

/**
 * @brief Добавить запись из снапшота в заданную таблицу
 */
static void
snap_insert_row (struct object_space* _osp, size_t _cardinality, const void* _data, u32 _len)
{
	//
	// Число полей в записи должно быть больше нуля
	//
	if (_cardinality == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "tuple cardinality can't be equal to 0");

	//
	// Проверяем валидность переданных данных
	//
	if ((_len == 0) || (fields_bsize (_cardinality, _data, _len) != _len))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "tuple encoding error");

	//
	// Создаём запись в памяти и копируем туда данные
	//
	struct tnt_object* obj = tuple_alloc (_cardinality, _len);
	memcpy (tuple_data (obj), _data, _len);

	@try
	{
		//
		// Проверяем валидность записи
		//
		if (!tuple_valid (obj))
			raise_fmt ("tuple misformatted");

		//
		// Добавляем запись в первичный индекс
		//
		// Добавление объекта в другие индексы будет сделано при их перестроении
		// после полной загрузки данных
		//
		[_osp->index[0] replace: obj];

		//
		// Увеличиваем объём данных
		//
		bytes_usage (_osp, obj, +1);
	}
	@catch (...)
	{
		tuple_free (obj);
		@throw;
	}
}

/**
 * @brief Обработчик изменений БД для сервиса только-чтение
 *
 * Не выбрасываем исключения чтобы не засорять лог. Просто отправляем
 * сообщение клиенту.
 */
static void
box_roerr (struct net_wbuf* _wbuf, const struct iproto* _req, void* _data _unused_)
{
	iproto_error (_wbuf, _req, ERR_CODE_NODE_IS_RO, "updates are forbidden");
}

/**
 * @brief Регистрация обработчиков первичного сервиса
 */
static void
box_init_primary (net_service_iproto_sharded* _primary)
{
	assert (_primary);

	//
	// Регистрируем обработчики выборок
	//
	// Эти обработчики никогда не встают на ожидании каких-либо событий,
	// поэтому они выполняются в основной нити обработки запросов без
	// передачи их в нити "воркеры", поскольку это бессмыслено
	//
	net_service_iproto_register_full (_primary, NOP, "box_NOP", box_select_cb,
									  NULL, NET_SERVICE_IPROTO_NONBLOCK);
	net_service_iproto_register_full (_primary, SELECT, "box_SELECT", box_select_cb,
									  NULL, NET_SERVICE_IPROTO_NONBLOCK);
	net_service_iproto_register_full (_primary, SELECT_LIMIT, "box_SELECT_LIMIT", box_select_cb,
									  NULL, NET_SERVICE_IPROTO_NONBLOCK);

	//
	// Регистрируем обработчики команд модификации данных
	//
	// Данные команды запускаются в отдельных нитях, так как они могут повисать
	// на ожидании в [shard submit:len:data]. В момент ожидания управление будет
	// передано другим нитям обработки запросов
	//
	// Поскольку это команды модификации данных, то они могут быть запущены
	// только на лидере шарда. Для этого регистрируем их с флагом IPROTO_ON_LEADER.
	// Поскольку у нас реализованы транзакции, то данные обработчики могут
	// выполняться "параллельно" добавляя новые модификации после предыдущих.
	// При этом модификации никогда не смешиваются, а выстраиваются в очередь.
	// Если возникнет сбой в одном из запросов, то будут отменены его модификации
	// и модификации, сделанные всеми последующими запросами. Транзакции позволяют
	// регистрировать обработчики без указания флага IPROTO_WLOCK и выполнять
	// запросы "параллельно"
	//
	net_service_iproto_register_full (_primary, INSERT, "box_INSERT", box_cb,
									  NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER);
	net_service_iproto_register_full (_primary, UPDATE_FIELDS, "box_UPDATE_FIELDS", box_cb,
									  NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER);
	net_service_iproto_register_full (_primary, DELETE, "box_DELETE", box_cb,
									  NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER);
	net_service_iproto_register_full (_primary, DELETE_1_3, "box_DELETE_1_3", box_cb,
									  NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER);

	//
	// Регистрируем обработчики команд модификации структуры данных
	//
	// Данные обработчики хотя и выполняются в рамках транзакций однако требуют
	// работы в режиме исключительного доступа к шарду и могут выполняться только
	// на мастере, поэтому регистрируем их с флагами IPROTO_ON_LEADER и IPROTO_WLOCK
	//
	net_service_iproto_register_full (_primary, CREATE_OBJECT_SPACE, "box_CREATE_OBJECT_SPACE",
									  box_meta_cb, NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER|
									  NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register_full (_primary, CREATE_INDEX, "box_CREATE_INDEX",
									  box_meta_cb, NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER|
									  NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register_full (_primary, DROP_OBJECT_SPACE, "box_DROP_OBJECT_SPACE",
									  box_meta_cb, NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER|
									  NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register_full (_primary, DROP_INDEX, "box_DROP_INDEX",
									  box_meta_cb, NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER|
									  NET_SERVICE_IPROTO_SHARDED_WLOCK);
	net_service_iproto_register_full (_primary, TRUNCATE, "box_TRUNCATE",
									  box_meta_cb, NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER|
									  NET_SERVICE_IPROTO_SHARDED_WLOCK);

#if CFG_lua_path
	//
	// LUA-скрипты, которые могут менять данные запускаются только на лидере.
	// Таким образом гарантируется, что поведение octopus4 с точки зрения
	// клиентов octopus3 не меняется
	//
	net_service_iproto_register_full (_primary, EXEC_LUA, "box_EXEC_LUA", box_proc_cb,
									  NULL, NET_SERVICE_IPROTO_SHARDED_ONLEADER);

	//
	// LUA-скрипты, которые только выбирают данные запускаются на лидере или
	// фолловерах. При этом они выполняются в основном потоке обработки запроса
	// и не передаются воркерам (аналогично SELECT-запросам)
	//
	net_service_iproto_register_full (_primary, EXEC_LUA_RO, "box_EXEC_LUA_RO", box_proc_cb,
									  NULL, NET_SERVICE_IPROTO_NONBLOCK);
#endif
}

/**
 * @brief Регистрация обработчиков вторичного сервиса
 */
static void
box_init_secondary (net_service_iproto_sharded* _secondary)
{
	//
	// Если задан вторичный сервис для обработки @a iproto-запросов. Все операции
	// через второй порт выполняются только локально и не проксируются (это
	// свзано с тем, что проксирование всегда выполняется только на первичный
	// порт)
	//
	if (_secondary)
	{
		//
		// Разрешены операции выборки данных
		//
		net_service_iproto_register (_secondary, NOP, box_select_cb,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, SELECT, box_select_cb,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, SELECT_LIMIT, box_select_cb,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);

		//
		// Операции модификации данных заблокированы
		//
		net_service_iproto_register (_secondary, INSERT, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, UPDATE_FIELDS, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, DELETE, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, DELETE_1_3, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, CREATE_OBJECT_SPACE, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, CREATE_INDEX, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, DROP_OBJECT_SPACE, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, DROP_INDEX, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
		net_service_iproto_register (_secondary, TRUNCATE, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);

#if CFG_lua_path
		//
		// LUA-скрипты, которые могут менять данные заблокированы
		//
		net_service_iproto_register (_secondary, EXEC_LUA, box_roerr,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);

		//
		// На втором порту можно выполнять LUA-скрипты только в режиме
		// чтения данных
		//
		net_service_iproto_register (_secondary, EXEC_LUA_RO, box_proc_cb,
									 NET_SERVICE_IPROTO_SHARDED_LOCAL|
									 NET_SERVICE_IPROTO_NONBLOCK);
#endif
	}
}

/**
 * @brief Проверка конфигурации
 */
static int
box_config_check (struct octopus_cfg* _new)
{
	assert (_new);

	int errors = 0;

	if (_new->object_space != NULL)
	{
		for (u16 i = 0; i < OBJECT_SPACE_MAX; ++i)
		{
			if (_new->object_space[i] == NULL)
				break;

			if (!CNF_STRUCT_DEFINED (_new->object_space[i]))
				continue;

			if (_new->object_space[i]->shards)
			{
				for (struct octopus_cfg_object_space_shards** p = _new->object_space[i]->shards; p && *p; ++p)
				{
					if (!CNF_STRUCT_DEFINED (*p))
						continue;

					if (((*p)->sid < 0) || ((*p)->sid >= MAX_SHARDS))
					{
							say_error ("%s: sid:%"PRIi32" of object_space:%"PRIu16" is out of range [0, %i]",
									   __func__, (*p)->sid, i, MAX_SHARDS - 1);
							++errors;
					}
				}
			}

			if (!_new->object_space[i]->index)
			{
				say_error ("%s: (object_space = %"PRIu32") at least one index must be defined",
						   __func__, i);
				++errors;
			}

			for (int j = 0; j < MAX_IDX; ++j)
			{
				if (!_new->object_space[i]->index[j])
					break;

				if (!CNF_STRUCT_DEFINED (_new->object_space[i]->index[j]))
					continue;

				struct index_conf* ic = cfg_box2index_conf (_new->object_space[i]->index[j], i, j, 0);
				if (!ic)
					++errors;
				free (ic);
			}
		}
	}

	return (errors > 0) ? -1 : 0;
}

/**
 * @brief Первичная инициализация модуля
 */
static void
box_init (void)
{
	//
	// Инициализация системы управления памятью для box_phi и box_phi_cell
	//
	phi_cache_init ();

	//
	// Инициализация подсистемы вывода записей журнала
	//
	box_print_init ();

#if CFG_lua_path
	//
	// Догружаем в LUA дополнительный функционал для работы модуля
	// Box (из moonbox.m)
	//
	luaT_box_init ();
#endif
}

/**
 * @brief Перезапуск модуля
 *
 * В данном случае выполняется только регистрация обработчиков шардированных
 * iproto-запросов как только будут доступны соответствующие сервисы.
 */
static void
box_restart (void)
{
	if (rcvr_primary ())
		box_init_primary (rcvr_primary ());

	if (rcvr_secondary ())
		box_init_secondary (rcvr_secondary ());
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

//
// Гарантируем инициализацию модулей lua, конфигурации и Recovery до
// данного модуля. На всякий случай требуем, чтобы init.lua был загружен
// до box_*.lua (lua/init в зависимостях)
//
static const char* g_module_depend[] = {"?lua",
										"?lua/init",
										"recovery",
										NULL};
static struct tnt_module g_module_box =
{
	.name          = "box",
	.version       = box_version_string,
	.depend        = g_module_depend,
	.init          = box_init,
	.restart       = box_restart,
	.check_config  = box_config_check,
	.print_row     = box_print_row,
	.create        = box_create
};

@implementation Box
-(Box*)
init_with_shard:(id<Shard>)_shard
{
	[super init_with_shard:_shard];

	//
	// Инициализация подсистемы статистики
	//
	box_stat_init (self);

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

-(bool)
needwlock:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source
{
	(void)_source;

	//
	// Метод базового класса ничего не делает и всегда возвращает false,
	// поэтому его не вызываем
	//
	// Исключительная блокировка требуется для записей, которые
	// потенциально могут запустить длительную операцию
	//
	// FIXME: получилось пока не очень красиво, так как по сути здесь
	//        используется знание о том, как шард сохраняет записи из
	//        снапшота в своём журнале
	//
	switch (_tag)
	{
		case (CREATE_INDEX<<5)|TAG_TYPE_SNAP:
		case (CREATE_INDEX<<5)|TAG_TYPE_XLOG:
			return true;

		case snap_data|TAG_TYPE_XLOG:
			if ((_len >= sizeof (u16)) && (*(const u16*)_data == ((CREATE_INDEX<<5)|TAG_TYPE_SNAP)))
				return true;
			break;

		default:
			break;
	}

	return false;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source
{
	say_debug2 ("%s shard:%"PRIu16" tag:%s", __func__, [[self shard] id], xlog_tag_to_a (_tag, NULL));

	assert ((_tag == (shard_state|TAG_TYPE_SYS)) || (!long_op && (long_opstate == 0)));

	int tag_type = _tag&TAG_TYPE_MASK;
	int tag      = _tag&TAG_MASK;

	//
	// Обработка системных команд
	//
	if (tag_type == TAG_TYPE_SYS)
	{
		if (tag == shard_state)
		{
			[super apply:_tag len:_len data:_data source:_source];

			if ([self state] == SHARD_STATE_VALID_D)
			{
				say_debug ("%s shard:%"PRIu16" is valid", __func__, [[self shard] id]);

				//
				// Если инстанс запущен в режиме основного процессаа и является
				// лидером шарда, то запускаем для него постороение таблиц из
				// конфигурации, если они там, конечно, заданы
				//
				if (cfg.object_space && (rcvr_mode () == RCVR_MODE_PRIMARY) && ([[self shard] role] == SHARD_ROLE_LEADER))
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
						configure_pk (self, [[self shard] id]);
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
							Index<BasicIndex>* pk = osp->index[0];

							//
							// Пишем в буфер конфигурацию таблицы и её первичного индекса
							//
							int flags = 1/*snap*/|2/*wal*/;
							tbuf_reset (&buf);
							write_i32  (&buf, j);
							write_i32  (&buf, flags);
							write_i8   (&buf, osp->cardinality);
							index_conf_write (&buf, &pk->conf);
							//
							// Пишем в журнал команду создания таблицы
							//
							if ([[self shard] submit:(CREATE_OBJECT_SPACE<<5)|TAG_TYPE_XLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
								raise_fmt ("can't write object space [%i] configuration into wlog", j);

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
								if ([[self shard] submit:(CREATE_INDEX<<5)|TAG_TYPE_XLOG len:tbuf_len (&buf) data:buf.ptr] == 0)
									raise_fmt ("can't write index [%i/%i] configuration into wlog", j, index->conf.n);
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
				say_debug ("%s shard:%"PRIu16" in state:%"PRIi8, __func__, [[self shard] id],
						   [self state]);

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
							fiber_cancel (long_op);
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
		mtxn.txn.type = BOX_META_OP_TXN_TYPE;
		mtxn.op  = (tag >> 5);
		mtxn.box = self;

		say_debug3 ("%s row:%s", __func__, box_row_to_a (_tag, &TBUF (_data, _len, NULL)));
		@try
		{
			box_meta_prepare (&mtxn, &TBUF (_data, _len, NULL), NULL);
			if ([self opstate] == 0)
				box_meta_commit (&mtxn);
		}
		@catch (...)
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
		case TAG_TYPE_XLOG:
		{
			say_debug3 ("%s row:%s", __func__, box_row_to_a (_tag, &TBUF (_data, _len, NULL)));

			//
			// Создаём статическую транзакцию с возможностью модификации
			// данных. Модификация объекта состояния из журнала работает
			// на фолловерах как в режиме начальной загрузки, так и при
			// репликации данных с лидера
			//
			struct box_txn txn = {
				.txn  = {.type = BOX_OP_TXN_TYPE},
				.box  = self,
				.mode = RW,
				.ops  = TAILQ_HEAD_INITIALIZER (txn.ops)
			};
			fiber->txn = &txn.txn;
			@try
			{
				struct tbuf data = TBUF (_data, _len, NULL);

				//
				// Одиночная операция из лога
				//
				if (tag == xlog_data)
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
					box_prepare (&txn, tag>>5, data.ptr, tbuf_len (&data));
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
			@catch (...)
			{
				//
				// В случае ошибки откатываем операцию
				//
				box_rollback (&txn);
				@throw;
			}

			break;
		}

		case TAG_TYPE_SNAP:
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
info:(struct tbuf*)_out ind:(u8)_ind
{
	assert (_out);

	const char* ind = indent (_ind, IFMT_YAML);

	tbuf_printf (_out, "%snamespaces:"CRLF, ind);
	for (u32 n = 0; n < nelem (self->object_space_registry); ++n)
	{
		if (!self->object_space_registry[n])
			continue;

		//
		// Выводим только информацию о структуре. Статистика будет выведена при
		// выводе информации по шарду (из-за структуры имени: shard_n_box)
		//
		struct object_space* osp = self->object_space_registry[n];
		tbuf_printf (_out, "%s  - n: %i"            CRLF, ind, n);
		tbuf_printf (_out, "%s    objects: %"PRIu32 CRLF, ind, [osp->index[0] size]);
		tbuf_printf (_out, "%s    obj_bytes: %zu"   CRLF, ind, osp->obj_bytes);
		tbuf_printf (_out, "%s    slab_bytes: %zu"  CRLF, ind, osp->slab_bytes);
		tbuf_printf (_out, "%s    indexes:"         CRLF, ind);
		foreach_index (index, osp)
		{
				tbuf_printf (_out, "%s      - n: %i"                CRLF, ind, index->conf.n);
				tbuf_printf (_out, "%s        slots: %"PRIu32       CRLF, ind, [index slots]);
				tbuf_printf (_out, "%s        size: %"PRIu32        CRLF, ind, [index size]);
				tbuf_printf (_out, "%s        bytes: %zu"           CRLF, ind, [index bytes]);
				tbuf_printf (_out, "%s        type: '%s'"           CRLF, ind, index_type(index->conf.type));
				tbuf_printf (_out, "%s        unique: %s"           CRLF, ind, index->conf.unique ? "true" : "false");
				tbuf_printf (_out, "%s        notnull: %s"          CRLF, ind, index->conf.notnull ? "true" : "false");
				tbuf_printf (_out, "%s        cardinality: %"PRIu32 CRLF, ind, index->conf.cardinality);

				tbuf_printf (_out, "%s        fields:"CRLF, ind);
				for (int i = 0; i < index->conf.cardinality; ++i)
				{
						tbuf_printf (_out, "%s        - index: %i"  CRLF, ind, index->conf.field[i].index);
						tbuf_printf (_out, "%s          type: '%s'" CRLF, ind, index_field_type (index->conf.field[i].type));
						tbuf_printf (_out, "%s          order: '%s'"CRLF, ind, index_sort_order (index->conf.field[i].sort_order));
				}
		}
	}
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn
{
	assert (_snap);
	assert (_ssn > 0);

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
	// Трек операции в заголовке процесса и в логе
	//
	title ("parent[%"PRIu32"] shard[%"PRIu16"] action[counting rows]",
			getppid (), sid);
	say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[counting rows]",
				getppid (), sid);

	//
	// Подсчитываем общее количество записей во всех таблицах
	//
	size_t total_rows = 0;
	for (int n = 0; n < nelem (object_space_registry); ++n)
	{
		if (object_space_registry[n])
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
			// Пропускаем отсутствующие таблицы
			//
			if (!object_space_registry[n])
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
			verify_indexes (sid, osp);

			//
			// Трек операции в заголовке процесса и в логе
			//
			if (total_rows > 0)
			{
				float pct = 100.0*rows/total_rows;

				title ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
						getppid (), sid, rows/1000000.0, pct);
				say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
							getppid (), sid, rows/1000000.0, pct);
			}

			//
			// Первичный ключ таблицы, по которому будем выполнять сканирование записей
			//
			Index<BasicIndex>* pk = osp->index[0];

			//
			// Пишем в буфер конфигурацию таблицы и первичного индекса
			//
			tbuf_reset (&buf);
			write_i32  (&buf, n);
			write_i32  (&buf, 1/*snap*/|2/*wal*/);
			write_i8   (&buf, osp->cardinality);
			index_conf_write (&buf, &pk->conf);
			//
			// Пишем в журнал команду создания таблицы
			//
			if (!xlog_append (_snap, sid, scn, ++_ssn, (CREATE_OBJECT_SPACE<<5)|TAG_TYPE_SNAP, tbuf_len (&buf), buf.ptr))
			{
				say_error ("parent[%"PRIu32"] shard[%"PRIu16"] can't write object "
						   "space configuration [%i] into snapshot", getppid (),
						   sid, osp->n);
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
						say_error ("parent[%"PRIu32"] shard[%"PRIu16"] heap invariant "
								   "violation: n:%i tuple %p is a PHI (PHI recursion "
								   "found in %p)", getppid (), sid, n, obj, origin);
						if (origin->type == BOX_PHI)
							TRACE_PHI_CELLS (box_phi (origin));
						TRACE_PHI_CELLS (box_phi (obj));
						return 0;

					default:
						say_error ("parent[%"PRIu32"] shard[%"PRIu16"] heap invariant "
								   "violation: n:%i tuple %p with wrong type %i found "
								   "in %p", getppid (), sid, n, obj, obj->type, origin);
						if (origin->type == BOX_PHI)
							TRACE_PHI_CELLS (box_phi (origin));
						return 0;
				}

				//
				// Проверяем валидность записи
				//
				if (!tuple_valid (obj))
				{
					say_error ("parent[%"PRIu32"] shard[%"PRIu16"] heap invariant "
							   "violation: n:%i invalid tuple %p", getppid (), sid,
							   n, obj);
					return 0;
				}

				//
				// Проверяем счётчик ссылок
				//
				if ((obj->type == BOX_TUPLE) && (container_of (obj, struct gc_oct_object, obj)->refs <= 0))
				{
					say_error ("parent[%"PRIu32"] shard[%"PRIu16"] heap invariant "
							   "violation: n:%i obj->refs == %i", getppid (), sid,
							   n, container_of (obj, struct gc_oct_object, obj)->refs);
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
				if (!xlog_append (_snap, sid, scn, ++_ssn, snap_data|TAG_TYPE_SNAP, tbuf_len (&buf), buf.ptr))
				{
					say_error ("%s: can't write tuple into WLOG", __func__);
					return 0;
				}

				//
				// Общее количество объектов в первичном ключе
				//
				++osp_pk_rows;

				//
				// Трек операции в заголовке процесса и в логе
				//
				if ((total_rows > 0) && (++rows%1000000 == 0))
				{
					float pct = 100.0*rows/total_rows;

					title ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
							getppid (), sid, rows/1000000.0, pct);
					say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping rows %.1fM/%.2f%%]",
								getppid (), sid, rows/1000000.0, pct);
				}
			}

			//
			// Трек операции в заголовке процесса и в логе
			//
			title ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping indexes of osp:%d]",
					getppid (), sid, osp->n);
			say_info ("parent[%"PRIu32"] shard[%"PRIu16"] action[dumping indexes of osp:%d]",
					  getppid (), sid, osp->n);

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
				if (!xlog_append (_snap, sid, scn, ++_ssn, (CREATE_INDEX<<5)|TAG_TYPE_SNAP, tbuf_len (&buf), buf.ptr))
				{
					say_error ("parent[%"PRIu32"] shard[%"PRIu16"] can't write "
							   "index %d configuration of osp:%d into snapshot",
							   getppid (), sid, index->conf.n, osp->n);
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
	@catch (...)
	{
		say_error ("%s: unknown", __func__);
		return 0;
	}
	@finally
	{
		//
		// Сбрасываем обратно имя процесса
		//
		title (NULL);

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
	// Прерываем длительную операцию
	//
	if (long_op)
		fiber_cancel (long_op);

	//
	// Запускаем вычистку таблиц из памяти в отдельной нити
	//
	// Проверку на запуск нити не делаем, так как при пустом шарде или если
	// все таблицы шарда пусты нить может завершиться ни разу не вызвав
	// fiber_yield, что приведёт к возврату здесь NULL
	//
	fiber_create ("box/free", box_meta_drop_osps_fb,
				  object_space_registry, nelem (object_space_registry),
				  (u32)cfg.long_op_batch_limit);

	//
	// Убираем статистику
	//
	box_stat_free (self);

	//
	// Окончательно удаляем объект состояния
	//
	return [super free];
}
@end

register_module (g_module_box)
register_source ()
