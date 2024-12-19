/**
 * @file
 * @brief Реализация выполнения операций над данными
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <fiber.h>
#import <iproto.h>
#import <log_io.h>
#import <net_io.h>
#import <pickle.h>
#import <say.h>
#import <stat.h>
#import <octopus.h>
#import <tbuf.h>
#import <objc.h>
#import <index.h>

#import <log_io.h>
#import <log_io_recovery.h>

#import <mod/box/meta_op.h>
#import <mod/box/box.h>
#if CFG_lua_path
#import <mod/box/src-lua/moonbox.h>
#endif
#if CFG_caml_path
#import <mod/box/src-ml/camlbox.h>
#endif

#include <stdint.h>

#import <mod/box/op.h>

enum txn_mode mode;

/**
 * @brief Вывести в лог список модификаций, связанных с заданной операцией
 */
#define TRACE_BOP_CELLS(_bop) \
{ \
	if (will_say (DEBUG3)) \
	{ \
		struct box_phi_cell* xxx_cell; \
		TAILQ_FOREACH (xxx_cell, &(_bop)->cells, bop_link) \
		{ \
			struct tnt_object* prev_obj = TAILQ_PREV (xxx_cell, phi_cells, phi_link) ? \
					TAILQ_PREV (xxx_cell, phi_cells, phi_link)->obj : xxx_cell->phi->obj; \
			say_debug3 ("%s[bop cells]: index:%d cell:%p phi:%p prev obj:%p obj:%p", \
						__func__, xxx_cell->phi->index->conf.n, xxx_cell, xxx_cell->phi, \
						prev_obj, xxx_cell->obj); \
		} \
	} \
}

/**
 * @brief Вставить запись об изменении объекта в индекс
 *
 * @param _bop текущая операция
 * @param _index индекс, в который вставляется объект
 * @param _idx_obj указатель на замещаемый объект в индексе (может указывать
 *                 либо на собственно замещаемый объект либо на список версий
 *                 объекта либо быть равным NULL)
 * @param _obj новая версия объекта для вставки в индекс
 */
static void
phi_insert (struct box_op* _bop, Index<BasicIndex>* _index, struct tnt_object* _idx_obj, struct tnt_object* _obj)
{
	assert (_bop && _index);
	//
	// Должен существовать либо замещаемый либо замещающий объект либо оба
	//
	assert (_idx_obj || _obj);
	//
	// Замещающий объект не может быть списком версий
	//
	assert (!_obj || (_obj->type != BOX_PHI));

	say_debug3 ("%s: _bop:%p _idx:%d _idx_obj:%p _obj:%p", __func__, _bop, _index->conf.n, _idx_obj, _obj);

	//
	// Новая версия объекта
	//
	struct box_phi_cell* cell = NULL;

	//
	// В случае, если замещаемый объект представляет собой список версий
	// объекта
	//
	if (_idx_obj && (_idx_obj->type == BOX_PHI))
	{
		//
		// Список версий объекта
		//
		struct box_phi* phi = box_phi (_idx_obj);

		//
		// Индекс, к которому привязан список версий должен совпадать с
		// заданным индексом
		//
		assert (phi->index == _index);

		//
		// Добавляем в список версий новую версию объекта
		//
		cell = phi_cell_alloc (phi, _obj, _bop);
	}
	//
	// Если замещаемый объект в индексе отсутствует либо представляет собой
	// обычную запись
	//
	else
	{
		//
		// Создаём список версий объекта
		//
		struct box_phi* phi = phi_alloc (_index, _idx_obj, _bop);

		//
		// Добавляем в него запись о новой версии объекта
		//
		cell = phi_cell_alloc (phi, _obj, _bop);

		//
		// Замещаем объект в индексе списком его версий
		//
		@try
		{
			[_index replace:(struct tnt_object*)phi];
		}
		@catch (...)
		{
			phi_cell_free (cell);
			phi_free (phi);
			@throw;
		}
	}

	//
	// Добавляем версию объекта в список изменений, выполненых заданной
	// операцией
	//
	// Делаем это здесь, а не в phi_cell_alloc, чтобы корректно обработать
	// ошибку добавления списка версий в индекс
	//
	TAILQ_INSERT_TAIL (&_bop->cells, cell, bop_link);
}

/**
 * @brief Зафиксировать заданную версию объекта в индексе
 */
static void
phi_commit (struct box_phi_cell* _cell)
{
	assert (_cell);

	say_debug3 ("%s: index:%d phi:%p cell:%p obj:%p",
				__func__, _cell->phi->index->conf.n, _cell->phi, _cell, _cell->obj);

	//
	// Список версий объекта, в котором находится данная версия
	//
	struct box_phi* phi = _cell->phi;

	//
	// Проверяем, что данная версия является самой первой в списке версий.
	// Подтверждать другие версии из списка нельзя
	//
	assert (_cell == TAILQ_FIRST (&phi->cells));

	//
	// Если это последняя версия объекта в списке версий объекта в индексе
	//
	if (_cell == TAILQ_LAST (&phi->cells, phi_cells))
	{
		//
		// В результате операции объект должен либо быть удалён либо не
		// являться списком версий
		//
		assert (!_cell->obj || (_cell->obj->type != BOX_PHI));

		//
		// Если последняя операция добавила новую версию объекта, то замещаем
		// список версий в индексе финальной версией объекта
		//
		if (_cell->obj)
			[phi->index replace:_cell->obj];
		//
		// Если операция удалила объект из индекса, то удаляем весь список
		// версий из индекса
		//
		else
			[phi->index remove:(struct tnt_object*)phi];

		//
		// Удаляем список версий объекта в индексе из памяти, он больше не нужен
		//
		// Саму версию объекта из памяти не удаляем, так как она принадлежит операции
		// и будет удалена вместе с ней. Из списка версий объекта в индексе её тоже не
		// удаляем, так как удаляется сам список
		//
		phi_free (phi);
	}
	//
	// Если это не последняя версия объекта в индексе
	//
	else
	{
		//
		// Объект должен существовать либо после данной операции либо после
		// последующей операции либо после них обеих (нельзя два раза подряд
		// удалить один и тот же объект)
		//
		assert (_cell->obj || TAILQ_NEXT (_cell, phi_link)->obj);

		//
		// Фиксируем версию объекта как начальную для всей цепочки версий
		//
		phi->obj = _cell->obj;

		//
		// Удаляем версию объекта из списка версий объекта в индексе
		//
		// Саму версию объекта из памяти не удаляем, так как она принадлежит
		// операции и будет удалена вместе с ней
		//
		// Удалять версию объекта из списка надо ДО!!! перезаписи объекта в
		// индексе, иначе для операции удаления у нас получится phi->obj == NULL
		// и obj первой версии в списке тоже NULL и программа упадёт при попытке
		// определить параметры индексируемой версии объекта
		//
		TAILQ_REMOVE (&phi->cells, _cell, phi_link);

		//
		// Теперь нам надо перезагрузить объект в индекс, так как в некоторых
		// случаях ключ индекса указывает внутрь версии объекта и если ничего
		// не трогать, то ключ будет указывать внутрь версии объекта, которую
		// мы удалим после коммита. Перезагрузка объекта в индекс гарантирует,
		// что ключи индекса всегда будут валидны
		//
		[phi->index replace:(struct tnt_object*)phi];
	}
}

/**
 * @brief Отменить заданную версию объекта в индексе
 */
static void
phi_rollback (struct box_phi_cell* _cell)
{
	assert (_cell);

	say_debug3 ("%s: index:%d phi:%p cell:%p obj:%p",
				__func__, _cell->phi->index->conf.n, _cell->phi, _cell, _cell->obj);

	//
	// Список версий объекта в индексе, в котором находится данная версий
	//
	struct box_phi* phi = _cell->phi;

	//
	// Проверяем, что данная версия является самой последней в списке.
	// Отменять другие версии из списка нельзя
	//
	assert (_cell == TAILQ_LAST (&phi->cells, phi_cells));

	//
	// Если это последняя версия объекта в списке версий объекта в индексе
	//
	if (_cell == TAILQ_FIRST (&phi->cells))
	{
		//
		// До начала последней операции должен либо присутствовать объект,
		// который не является списком версий либо объекта быть не должно
		//
		assert (!phi->obj || (phi->obj->type != BOX_PHI));

		//
		// Если объект существовал до начала транзакции, то вставляем его изначальную
		// версию в индекс вместо списка версий
		//
		if (phi->obj)
			[phi->index replace:phi->obj];
		//
		// Если до начала транзакции объекта не существовало, то просто удаляем
		// список версий объекта из индекса
		//
		else
			[phi->index remove:(struct tnt_object*)phi];

		//
		// Удаляем список изменений из памяти, он больше не нужен
		//
		// Саму запись об изменении из памяти не удаляем, так как она
		// принадлежит операции. Из списка её тоже не удаляем, так как
		// удаляется сам список
		//
		phi_free (phi);
	}
	//
	// Если это не последняя версия объекта в индексе
	//
	else
	{
		//
		// В списке присутствует удаление два раза подряд одного и того же
		// объекта. Такого быть не должно, это ошибка кода, поэтому ассертимся
		//
		assert (_cell->obj || TAILQ_PREV (_cell, phi_cells, phi_link)->obj);

		//
		// Здесь ничего перезагружать в индекс не надо, так как объект, по
		// которому строится индекс не удаляется (это либо phi->obj, либо
		// первая версия записи в phi, см. phi_obj) и, следовательно, индекс
		// остаётся валидным в любом случае
		//

		//
		// Просто удаляем версию объекта из списка делая актуальным предущее
		// изменение. Саму версию из памяти не удаляем, так как она принадлежит
		// операции и будет удалена вместе с ней
		//
		TAILQ_REMOVE (&phi->cells, _cell, phi_link);
	}
}

/**
 * @brief Удалить запись из таблицы
 */
static void
object_space_delete (struct box_op* _bop, struct tnt_object* _pk_obj, struct tnt_object* _old_obj)
{
	assert (_bop);
	//
	// Проверяем, что мы удаляем правильную версию объекта
	//
	assert (_pk_obj && _old_obj && (phi_right (_pk_obj) == _old_obj));

	//
	// Модифицируемая таблица
	//
	struct object_space* osp = _bop->object_space;

	//
	// Добавляем изменение с удалением объекта в первичный индекс
	//
	// Первичный индекс не может быть частичным, так как он должен
	// содержать все объекты таблицы
	//
	phi_insert (_bop, osp->index[0], _pk_obj, NULL);

	//
	// Проходим по всем остальным индексам
	//
	foreach_indexi (1, index, osp)
	{
		//
		// Должен ли объект находиться в индексе
		//
		bool m = tuple_match (&index->conf, _old_obj);

		//
		// Ищем объект в индексе (в случае частичного индекса объекта может в
		// индексе и не быть)
		//
		struct tnt_object* idx_obj = [index find_obj:_old_obj];

		//
		// Проверяем нахождение удаляемого объекта в индексе в зависимости
		// от того, подходит ли он под условие включения в индекс или нет
		//
		assert ((m && (phi_right (idx_obj) == _old_obj)) || (!m && (phi_right (idx_obj) == NULL)));

		//
		// Если объект находится в индексе, то исключаем его оттуда
		//
		// Здесь если по каким-то причинам объекта в индексе не было или он
		// был оттуда уже удалён при выполнении одной из предыдущих операций,
		// то повторное исключение объекта из индекса не делаем (то, что в
		// индексе не должно быть двух операций исключения объекта из индекса
		// подряд проверяется при подтверждении или откате тразнакции)
		//
		if (phi_right (idx_obj))
			phi_insert (_bop, index, idx_obj, NULL);
	}

	TRACE_BOP_CELLS (_bop);
}

/**
 * @brief Добавить объект в таблицу
 *
 * @param[in] _bop выполняемая операция
 * @param[in] _pk_obj объект в первичном индексе, который модифицируется операцией
 * @param[in] _obj вставляемый объект
 */
static void
object_space_insert (struct box_op* _bop, struct tnt_object* _pk_obj, struct tnt_object* _obj)
{
	assert (_bop);
	//
	// Последняя версия объекта в первичном индексе должна быть пустой,
	// однако цепочка версий может присутствовать
	//
	assert (!phi_right (_pk_obj));
	//
	// Проверяем наличие и тип добавляемого в цепочку версий объёкта
	//
	assert (_obj && (_obj->type != BOX_PHI));

	//
	// Модифицируемая таблица
	//
	struct object_space* osp = _bop->object_space;

	//
	// Добавляем новую версию объекта в первичный индекс
	//
	// Первичный индекс не может быть частичным, так как он должен содержать
	// все объекты таблицы
	//
	// Проверку на наличие объекта с таким ключём в первичном индексе уже
	// выполнила вызывающая процедура, поэтому здесь её не делаем
	//
	phi_insert (_bop, osp->index[0], _pk_obj, _obj);

	//
	// Проходим по всем вторичным индексам
	//
	foreach_indexi (1, index, osp)
	{
		//
		// Объект в индексе, соответствующий новому объекту
		//
		// Здесь поиск ведётся по полям объекта, которые позволяют его однозначно
		// идентифицировать. Если объект не соответствует условию включения его
		// в индекс, то ничего найдено здесь не будет
		//
		// При создании неуникального индекса к нему неявно добавляются все поля
		// первичного индекса, чтобы сделать его уникальным и контролировать наличие
		// в индексе конкретного объекта, а не всех объектов с таким сочетанием
		// значений индексируемых полей
		//
		struct tnt_object* idx_obj = [index find_obj:_obj];

		//
		// Поскольку при поиске объекта в неуникальном индексе учитываются поля
		// первичного ключа (а его уникальность была проверена ранее), то наличие
		// актуального объекта с заданным набором значений полей в неуникальном
		// индексе является программной ошибкой
		//
		assert (index->conf.unique || !phi_right (idx_obj));

		//
		// Если объект должен быть включён в индекс
		//
		// Для объектов, которые не соответствуют условию включения в индекс
		// ничего с индексом не делаем
		//
		if (tuple_match (&index->conf, _obj))
		{
			//
			// Для уникальных индексов наличие такого объекта не является программной
			// ошибкой, так как для них поля первичного ключа к индексу не добавляются
			// и фактически здесь мы проверяем уникальность объекта в пределах индекса,
			// о нарушении которой необходимо сообщить пользователю
			//
			if (phi_right (idx_obj))
			{
				iproto_raise_fmt (ERR_CODE_INDEX_VIOLATION,
									"duplicate key value violates unique index %i:%s",
									index->conf.n, [[index class] name]);
			}

			phi_insert (_bop, index, idx_obj, _obj);
		}
	}

	TRACE_BOP_CELLS (_bop);
}

/**
 * @brief Заменить объект в таблице
 *
 * @param[in] _bop операция, вызвавшая данное изменение
 * @parma[in] _pk_idx_old_obj объект в первичном индексе, который соответствует
 *                            предыдущей версии объекта
 * @parma[in] _old_obj предыдущая версия объекта
 * @param[in] _obj новая версия объекта
 */
static void
object_space_replace (struct box_op* _bop, int _pk_modified, struct tnt_object* _pk_idx_old_obj,
					  struct tnt_object* _old_obj, struct tnt_object* _obj)
{
	assert (_bop);

	//
	// Поскольку это операция замещения, то старая версия объекта должна
	// существовать
	//
	assert (_pk_idx_old_obj && (phi_right (_pk_idx_old_obj) == _old_obj));

	//
	// Проверяем тип предыдущей и новой версий объекта
	//
	assert (_old_obj && (_old_obj->type != BOX_PHI));
	assert (_obj && (_obj->type != BOX_PHI));

	//
	// Модифицируемая таблица
	//
	struct object_space* osp = _bop->object_space;

	//
	// Если данные, по которым объект индексируется первичным ключём,
	// не изменены, то просто замещаем предыдущую версию объекта в
	// первичном индексе новой версией
	//
	if (!_pk_modified)
	{
		phi_insert (_bop, osp->index[0], _pk_idx_old_obj, _obj);
	}
	else
	{
		//
		// Объект в первичном индексе, который совпадает по ключу с новой
		// версией объекта
		//
		// Поскольку в данной ветке алгоритма поля первичного ключа объекта
		// не совпадают с полями первичного ключа старой версии объекта, то
		// это гарантированно должен быть объект, отличный от старого
		//
		struct tnt_object* pk_idx_obj = [osp->index[0] find_obj:_obj];

		//
		// Если такой объект был найден и его последняя версия актуальна, то
		// диагностируем ошбку - попытка добавить в таблицу объект с неуникальным
		// первичным ключём
		//
		if (phi_right (pk_idx_obj))
		{
			iproto_raise_fmt (ERR_CODE_INDEX_VIOLATION,
								"duplicate key value violates unique primary index %i:%s",
								0, [[osp->index[0] class] name]);
		}

		//
		// Удаляем из первичного индекса предыдущую версию объекта
		//
		phi_insert (_bop, osp->index[0], _pk_idx_old_obj, NULL);
		//
		// Добавляем в первичный индекс новую версию объекта
		//
		phi_insert (_bop, osp->index[0], pk_idx_obj, _obj);
	}

	//
	// Проходим по всем вторичным индексам
	//
	foreach_indexi (1, index, osp)
	{
		//
		// Объект в индексе, соответсвующий новой версии объекта
		//
		// Здесь поиск ведётся по полям объекта, которые позволяют его однозначно
		// идентифицировать, так как при создании неуникального индекса к нему
		// неявно добавляются все поля первичного индекса, чтобы сделать его
		// уникальным и контролировать наличие в индексе конкретного объекта
		//
		struct tnt_object* idx_obj = [index find_obj:_obj];

		//
		// Если объект в индексе существует и содержит актуальную версию объекта,
		// совпадающего по ключевым полям индекса с новым объектом, но при этом
		// не является его предыдущей версией, то это ошибка
		//
		// Поскольку для уникальных индексов поля первичного индекса не добавляются,
		// то здесь мы контролируем уникальность объекта в пределах уникального индекса
		// (так как объекты с разными первичными ключами могут быть эквивалентны по
		// индексируемым полям). Это проблема клиента, сообщаем ему об этом
		//
		if (phi_right (idx_obj) && (phi_right (idx_obj) != _old_obj))
		{
			iproto_raise_fmt (ERR_CODE_INDEX_VIOLATION,
								"duplicate key value violates unique index %i:%s",
								index->conf.n, [[index class] name]);
		}

		//
		// Если это тот же самый объект, то это означает, что его индексируемые
		// поля для данного индекса не изменились, а следовательно не изменились
		// и условия включения данного объекта в индекс, если он условный. Так
		// что дополнительно можно ничего не проверять и просто добавить в индекс
		// новую версию объекта
		//
		if (phi_right (idx_obj) == _old_obj)
		{
			phi_insert (_bop, index, idx_obj, _obj);
		}
		//
		// Если объекта с такими ключевыми полями в данном индексе нет (был из
		// индекса удалён предыдущей операцией или его вовсе не было в индексе)
		//
		else
		{
			//
			// Ищем в индексе предыдущую версию объекта
			//
			struct tnt_object* idx_old_obj = [index find_obj:_old_obj];

			//
			// Если такая версия есть и она актуальна (поскольку индекс может быть
			// условным, то её может и не быть или она может быть не актуальна и
			// тогда ничего со старой версией делать не надо), то исключаем её из
			// индекса (так как это операция замещения старого объекта на новый, то
			// делаем это не зависимо от того, попадает ли новая версия объекта в
			// индекс или нет)
			//
			if (phi_right (idx_old_obj))
				phi_insert (_bop, index, idx_old_obj, NULL);

			//
			// Если новая версия объекта попадает под условие включения его в
			// индекс, то добавляем её туда
			//
			if (tuple_match (&index->conf, _obj))
				phi_insert (_bop, index, idx_obj, _obj);
		}
	}

	TRACE_BOP_CELLS (_bop);
}

void
prepare_replace (struct box_op* _bop, size_t _cardinality, const void* _data, u32 _len)
{
	//
	// Если количество полей объекта равно 0, то это ошибка
	//
	if (_cardinality == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "tuple cardinality can't be equal to 0");

	//
	// Если размер блока данных объекта имеет нулевой размер или он
	// не совпадает с размером объекта, посчитанным по его полям, то
	// это ошибка
	//
	if ((_len == 0) || (fields_bsize (_cardinality, _data, _len) != _len))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "tuple encoding error");

	//
	// Создаём новую версию записи
	//
	_bop->obj = tuple_alloc (_cardinality, _len);
	//
	// ... и копируем в неё новые данные
	//
	memcpy (tuple_data (_bop->obj), _data, _len);

	//
	// Первичный индекс таблицы
	//
	Index<BasicIndex>* pk = _bop->object_space->index[0];

	//
	// Ищем объект в первичном индексе. Это может быть как сам объект,
	// так и box_phi структура, которая содержит выполненные, но ещё не
	// подтверждённые операции над индексом
	//
	struct tnt_object* idx_obj = [pk find_obj:_bop->obj];

	//
	// Запоминаем в операции указатель на предыдущую версию объекта
	//
	_bop->old_obj = phi_right (idx_obj);

	//
	// Если это замена предыдущей версии объекта, то количество изменённых
	// объектов равно 2 иначе - 1
	//
	_bop->obj_affected = (_bop->old_obj) ? 2 : 1;

	//
	// Если это должна быть операция добавления объекта и при этом найдена
	// предыдущая версия, то это ошибка
	//
	// Удалять здесь новую версию записи не обязательно, так как она будет
	// удалена в процессе отката транзакции
	//
	if ((_bop->flags & BOX_ADD) && _bop->old_obj)
		iproto_raise (ERR_CODE_NODE_FOUND, "tuple found");

	//
	// Если это должна быть операция замены предыдущей версии объекта и при
	// этом предыдущая версия объекта не найдена, то это ошибка
	//
	if ((_bop->flags & BOX_REPLACE) && !_bop->old_obj)
		iproto_raise (ERR_CODE_NODE_NOT_FOUND, "tuple not found");

	//
	// Если предыдущая версия объекта существует, то заменяем её на новую
	//
	// Здесь @a _pk_modified всегда 0, так как иначе мы бы не нашли в первичном
	// индексе _bop->old_obj
	//
	if (_bop->old_obj)
		object_space_replace (_bop, 0, idx_obj, _bop->old_obj, _bop->obj);
	//
	// Иначе добавляем в индекс новую версию объекта
	//
	else
		object_space_insert (_bop, idx_obj, _bop->obj);
}

/**
 * @brief Выполнение набора арифметических операций над данными
 */
static void
do_field_arith (u8 _op, struct tbuf* _field, const void* _arg, u32 _arg_size)
{
	if (tbuf_len (_field) != _arg_size)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "num op arg size (%d) not equal to field size (%d)",
						  _arg_size, tbuf_len (_field));

	switch (_arg_size)
	{
		case 2:
			switch (_op)
			{
				case 1:
					*(u16*)_field->ptr += *(u16*)_arg;
					break;

				case 2:
					*(u16*)_field->ptr &= *(u16*)_arg;
					break;

				case 3:
					*(u16*)_field->ptr ^= *(u16*)_arg;
					break;

				case 4:
					*(u16*)_field->ptr |= *(u16*)_arg;
					break;

				default:
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown num op");
			}
			break;

		case 4:
			switch (_op)
			{
				case 1:
					*(u32*)_field->ptr += *(u32*)_arg;
					break;

				case 2:
					*(u32*)_field->ptr &= *(u32*)_arg;
					break;

				case 3:
					*(u32*)_field->ptr ^= *(u32*)_arg;
					break;

				case 4:
					*(u32*)_field->ptr |= *(u32*)_arg;
					break;

				default:
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown num op");
			}
			break;

		case 8:
			switch (_op)
			{
				case 1:
					*(u64*)_field->ptr += *(u64*)_arg;
					break;

				case 2:
					*(u64*)_field->ptr &= *(u64*)_arg;
					break;

				case 3:
					*(u64*)_field->ptr ^= *(u64*)_arg;
					break;

				case 4:
					*(u64*)_field->ptr |= *(u64*)_arg;
					break;

				default:
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unknown num op");
			}
			break;

		default:
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "bad num op size");
	}
}

/**
 * @brief Полный размер памяти, занимаемый упакованным полем, значение которого
 *        находится в буфере
 *
 * Складывается из длины закодированного размера буфера и самого размера буфера
 */
static inline size_t __attribute__((pure))
field_len (const struct tbuf* _buf)
{
	return varint32_sizeof (tbuf_len(_buf)) + tbuf_len (_buf);
}

/**
 * @brief Заменить заданную часть буфера заданным блоком
 *
 * @param[inout] _buf буфер, в котором должна быть замещена часть
 * @param[in] _args аргументы операции
 * @param[in] _size размер аргументов операции
 *
 * @return разницу размеров буфера до и после операции
 *
 * Аргументы представляют собой три закодированных так же как и поля записи (размер +
 * значение) параметра:
 *    * смещение вырезаемой части в буфере (если значение смещения отрицательное, то
 *      это значит, что оно задаётся относительно конца буфера);
 *    * размер вырезаемой части буфера (если значение размера отрицательное, то это
 *      значит, что оно задаётся по направлению от конца буфера к его началу);
 *    * блок, который должен заместить заданную часть буфера.
 */
static size_t
do_field_splice (struct tbuf* _buf, const void* _args, u32 _size)
{
	//
	// Аргументы операции, представленные как буфер для упрощения чтения
	//
	struct tbuf args = TBUF (_args, _size, NULL);

	//
	// Новый буфер распределяем в пуле памяти текущей сопрограммы
	//
	struct tbuf* buf_new = tbuf_alloc (fiber->pool);

	//
	// Расставляем указатели на аргументы
	//
	const u8* foffset = read_field (&args);
	const u8* flength = read_field (&args);
	const u8* fdata   = read_field (&args);

	//
	// Если размер буфера аргументов после их чтения не пуст, значит что-то
	// пошло не так
	//
	if (tbuf_len (&args) != 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: bad args");

	//
	// Смещение вырезаемой части относительно начала буфера. По умолчанию
	// с начала буфера
	//
	u32 noffset = 0;
	//
	// Размер значения смещения
	//
	u32 offset_size = LOAD_VARINT32 (foffset);
	//
	// Если размер значения поля смещения равен 32-битному целому со знаком
	//
	if (offset_size == sizeof (i32))
	{
		//
		// Декодируем значение смещения
		//
		i32 offset = *(u32*)foffset;

		//
		// Если размер смещения отрицателен, то смещение указано относительно
		// конца буфера, а не его начала
		//
		if (offset < 0)
		{
			//
			// Если абсолютная величина смещения больше размера буфера, то
			// это ошибка так как позиция, идентифицируемая этим смещением,
			// выйдет за границы буфера
			//
			if (tbuf_len (_buf) < -offset)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: noffset is negative");

			//
			// Преобразуем отрицательное значение смещения в смещение в буфере относительно
			// начала буфера
			//
			noffset = tbuf_len (_buf) + offset;
		}
		//
		// Иначе смещение указано относительно начала буфера
		//
		else
		{
			noffset = offset;
		}
	}
	//
	// Иначе если размер значения смещение не равен нулю, то передали что-то странное
	//
	else if (offset_size != 0)
	{
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: bad size of offset field");
	}

	//
	// Принудительно обрезаем смещение по размеру буфера
	//
	if (noffset > tbuf_len (_buf))
		noffset = tbuf_len (_buf);

	//
	// Длина вырезаемой части буфера по направлению от его начала до конца
	// буфера. По умолчанию до конца буфера
	//
	u32 nlength = tbuf_len (_buf) - noffset;
	//
	// Размер значения длины
	//
	u32 length_size = LOAD_VARINT32 (flength);
	//
	// Если размер поля длины равен 32-битному целому со знаком
	//
	if (length_size == sizeof (i32))
	{
		//
		// Если размер значения смещения равен нулю, то размер значения длины так же должен
		// быть равен нулю (то есть вырезаем весь буфер)
		//
		if (offset_size == 0)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: offset field is empty but length is not");

		//
		// Декодируем значение длины
		//
		i32 length = *(i32*)flength;

		//
		// Если длина меньше нуля, то это значит, что длина отсчитывается по направлению
		// к началу буфера
		//
		if (length < 0)
		{
			//
			// Если поле выходит за пределы начала буфера, то устанавливаем
			// нормализованную длину в 0 (то есть ничего не вырезаем, а просто
			// вставляем новые данные в заданную позицию)
			//
			if ((tbuf_len (_buf) - noffset) < -length)
				nlength = 0;
			//
			// Иначе преобразуем длину в длину относительно нормализованного
			// смещения по направлению к концу буфера
			//
			else
				nlength = tbuf_len (_buf) - noffset + length;
		}
		//
		// Иначе длина и так указана относительно нормализованного смещения
		// по направлению к концу буфера
		//
		else
		{
			nlength = length;
		}
	}
	//
	// Иначе если размер значения длины не равен нулю, то передали что-то странное
	//
	else if (length_size != 0)
	{
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: bad size of length field");
	}

	//
	// При необходимости обрезаем длину замещаемой части по размеру буфера
	//
	if (nlength > (tbuf_len (_buf) - noffset))
		nlength = tbuf_len (_buf) - noffset;

	//
	// Размер блока, который должен быть скопирован в выходной буфер. После чтения
	// длины fdata будет указывать на начало блока данных, вставляемого в буфер
	//
	u32 data_size = LOAD_VARINT32 (fdata);
	//
	// Если размер блока данных больше нуля, то должен быть задан и размер замещаемой
	// части
	//
	if ((data_size > 0) && (length_size == 0))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: length field is empty but data is not");
	//
	// Итоговый размер буфера после вставки новых данных не должен превышать значение,
	// которое может храниться в 32-битном целом
	//
	if (data_size > (UINT32_MAX - (tbuf_len (_buf) - nlength)))
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "do_field_splice: list_size is too long");

	//
	// Инициализируем новый буфер (FIXME: а есть необходимость после tbuf_alloc?)
	//
	tbuf_reset (buf_new);
	//
	// Добавляем в новый буфер часть входного буфера от его начала до начала вырезаемой
	// части
	//
	tbuf_append (buf_new, _buf->ptr, noffset);
	//
	// Добавляем в новый буфер заданный в аргументах блок памяти
	//
	tbuf_append (buf_new, fdata, data_size);
	//
	// Добавляем в новый буфер хвост входного буфера после вырезаемой части и до его конца
	//
	tbuf_append (buf_new, _buf->ptr + noffset + nlength, tbuf_len (_buf) - (noffset + nlength));

	//
	// Изменение размера буфера
	//
	size_t diff = field_len (buf_new) - field_len (_buf);

	//
	// Передаём на выход новый буфер
	//
	*_buf = *buf_new;

	return diff;
}

/**
 * @brief Возвращает признак того, что индексируемые поля объекта будут
 *        сдвинуты при добавлении или удалении заданного поля
 *
 * @param _index проверяемый индекс
 * @param _field индекс проверяемого поля
 *
 * @return 1 если индексы полей, входящих в первичный ключ, изменятся
 *         при удалении или добавлении заданного поля и 0 в противном
 *         случае
 */
static int
idxAffected (Index<BasicIndex>* _index, u32 _field)
{
	int affected = 0;

	for (int i = 0; !affected && (i < _index->conf.cardinality); ++i)
	{
		if (_index->conf.field[i].index >= _field)
			affected = 1;
	}

	return affected;
}

/**
 * @brief Выполнение заданного списка операций над записью
 */
static void __attribute__((noinline))
prepare_update_fields (struct box_op* _bop, struct tbuf* _args)
{
	//
	// Размерность ключа модифицируемой записи
	//
	u32 key_cardinality = read_u32 (_args);
	//
	// Размерность ключа записи должна совпадать с размерностью первичного индекса
	// модифицируемой таблицы
	//
	if (key_cardinality != _bop->object_space->index[0]->conf.cardinality)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "key fields count doesn't match");

	//
	// Первичный ключ модифицируемой таблицы
	//
	Index<BasicIndex>* pk = _bop->object_space->index[0];

	//
	// Ищем предыдущую версию записи по первичному ключу. Это либо обычная
	// запись, либо список версий
	//
	struct tnt_object* index_old = [pk find_key:_args cardinalty:key_cardinality];
	//
	// Получаем последнюю версию записи на момент начала операции
	//
	_bop->old_obj = phi_right (index_old);

	//
	// Если предыдущая версия записи не найдена, то завершаем работу, так как
	// модифицировать нечего. При этом устанавливаем буфер аргументов в полностью
	// прочитанное состояние, чтобы вызывающий код не зафиксировал ошибку
	//
	if (!_bop->old_obj)
	{
		tbuf_ltrim (_args, tbuf_len (_args));
		return;
	}

	//
	// Число операций над записью
	//
	u32 op_count = read_u32 (_args);
	if (op_count == 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "no ops");

	//
	// Число изменённых в рамках операции записей. Поскольку ключ задаётся
	// только один, то сколько бы операций не было задано изменится ровно
	// одна запись (или две, если будет изменено значение первичного ключа)
	//
	_bop->obj_affected = 1;

	//
	// Параметры модифицируемой записи: размер и число полей
	//
	size_t bsize       = tuple_bsize (_bop->old_obj);
	int    cardinality = tuple_cardinality (_bop->old_obj);

	//
	// Размер массива буферов под поля модифицируемой записи. Поскольку
	// возможны операции добавления полей в запись, то для уменьшения
	// количества перераспределений памяти применяем некоторую магию для
	// вычисления резерва по буферам. Магия заключается в том, что на
	// каждые пять полей записи мы добавляем один дополнительный буфер
	//
	int buffer_count = cardinality + cardinality/5;

	//
	// Распределяем память под буфера для полей в пуле памяти сопрограммы
	//
	struct tbuf* buffers = palloc (fiber->pool, buffer_count*sizeof (struct tbuf));

	//
	// Заполняем массив буферами, ссылающимися на память соответствующих полей
	// в записи
	//
	// ВНИМАНИЕ!!! Каждый буфер не является нормальным буфером, а содержит
	// следующую информацию:
	//     .ptr  - указатель на начало поля (на начало закодированной длины поля);
	//     .end  - указатель на начало данных поля;
	//     .free - размер данных поля без длины поля.
	//
	{
		void* p = tuple_data (_bop->old_obj);
		for (int i = 0; i < cardinality; ++i)
		{
			//
			// Начало поля (указывает на закодированную длину данных поля)
			//
			const u8* f = p;
			//
			// Длина данных поля. После выполнения этой операции p передвинется
			// на начало данных
			//
			int len = LOAD_VARINT32 (p);

			//
			// Заполняем очередной буфер
			//
			buffers[i].ptr  = (void*)f;
			buffers[i].end  = (void*)p;
			buffers[i].free = len;
			buffers[i].pool = NULL;

			//
			// Переходим к следующему полю
			//
			p += len;
		}
	}

	//
	// Проходим по всему списку операций
	//
	while (op_count-- > 0)
	{
		//
		// Буфер, который указывает на модифицирумое поле
		//
		struct tbuf* buf = NULL;

		//
		// Индекс поля, к которому применяется операция
		//
		u32 field_no = read_u32 (_args);
		//
		// Код операции
		//
		u8 op = read_u8 (_args);
		//
		// Начало аргументов операции. После этого указатель _args переместится
		// на начало следующей операции
		//
		const u8* arg = read_field (_args);
		//
		// Размер аргументов операции. После этого указатель arg переместится
		// собственно на начало аргументов
		//
		i32 arg_size = LOAD_VARINT32 (arg);

		//
		// Для всех операций, кроме добавления поля
		//
		if (op <= 6)
		{
			//
			// Проверяем, что индекс модифицируемого поля не выходит за пределы
			// полей записи
			//
			if (field_no >= cardinality)
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "update of field beyond tuple cardinality");

			//
			// Инициализируем указатель на модифицируемое поле указателем на
			// соответствующий буфер массива
			//
			buf = &buffers[field_no];
		}

		//
		// Для всех операций, кроме операций удаления или добавления поля записи
		//
		if (op < 6)
		{
			//
			// Если заданное поле ещё не модифицировалось, то заполняем буфер
			// исходным значением поля
			//
			if (!buf->pool)
			{
				//
				// Устанавливаем пул, в котором будет распреляться память
				//
				buf->pool = fiber->pool;

				//
				// Указатель на начало исходных данных поля
				//
				void* fdata = buf->end;
				//
				// Размер данных поля
				//
				int fsize = buf->free;
				//
				// Ожидаемый размер данных поля после модификации равен максимальному
				// из размера данных аргумента операции или размера данных поля
				//
				int expected_size = MAX (arg_size, fsize);

				//
				// Распределяем память под модифицированные данные. Если ожидаемый
				// размер данных равен нулю, то распределяем 8 байт
				//
				buf->ptr = palloc (buf->pool, expected_size ?: 8);
				//
				// Копируем исходные данные поля в буфер
				//
				memcpy (buf->ptr, fdata, fsize);
				//
				// Устанавливаем указатель на конец данных поля
				//
				buf->end = buf->ptr + fsize;
				//
				// Устанавливаем размер свободной памяти в буфере
				//
				buf->free = expected_size - fsize;
			}
		}

		//
		// Начинаем выполнение операции
		//
		switch (op)
		{
			//
			// Установить новое значение заданного поля
			//
			case 0:
				//
				// Уменьшаем общий размер записи на размер модифицируемого поля
				//
				bsize -= field_len (buf);
				//
				// Увеличиваем общий размер записи на размер новой версии поля
				//
				bsize += varint32_sizeof (arg_size) + arg_size;
				//
				// Устанавливаем новое значение поля
				//
				tbuf_reset  (buf);
				tbuf_append (buf, arg, arg_size);
				break;

			//
			// Операции над полем. Поскольку операции могут выполняться только
			// с полями равных размеров, то bsize остаётся неизменным
			//
			case 1 ... 4:
				do_field_arith (op, buf, arg, arg_size);
				break;

			//
			// Заменить заданную часть поля с коррекцией итогового размера записи
			//
			case 5:
				bsize += do_field_splice (buf, arg, arg_size);
				break;

			//
			// Удалить поле
			//
			case 6:
				//
				// Операция удаления поля не должна иметь аргументов
				//
				if (arg_size != 0)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "delete must have empty arg");

				//
				// Поле, которое влияет на первичный ключ, удалять нельзя
				//
				if (idxAffected (pk, field_no))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unable to delete field because PK is affected");

				//
				// Уменьшаем общий размер записи на размер удаляемого поля
				//
				if (buf->pool)
					bsize -= field_len (buf);
				else
					bsize -= tbuf_len (buf) + tbuf_free (buf);

				//
				// Удаляем поле с заданным индексом из массива буферов
				//
				for (int i = field_no; i < (cardinality - 1); i++)
					buffers[i] = buffers[i + 1];

				//
				// Уменьшаем число полей записи
				//
				--cardinality;
				break;

			//
			// Добавить поле
			//
			case 7:
				//
				// Поле нельзя добавить, если это повлияет на первичный ключ
				//
				if (idxAffected (pk, field_no))
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "unable to insert field because PK is affected");

				//
				// Нельзя вставить поле вне записи. Единственное исключение - если
				// field_no равен cardinality то это означает, что поле будет добавлено
				// в конец записи
				//
				if (field_no > cardinality)
					iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "update of field beyond tuple cardinality");

				//
				// Если исчерпался запас зарезервированных буферов, то увеличиваем
				// количество буферов на 128, чтобы уж с запасом, но считаем этот
				// случай маловероятным
				//
				if (unlikely (cardinality == buffer_count))
				{
					struct tbuf* b = buffers;
					buffers = palloc (fiber->pool, (buffer_count + 128)*sizeof (struct tbuf));
					memcpy (buffers, b, buffer_count*sizeof (struct tbuf));
					buffer_count += 128;
				}

				//
				// Освобождаем место под вставляемое поле
				//
				for (int i = cardinality - 1; i >= field_no; --i)
					buffers[i + 1] = buffers[i];

				//
				// Инициализируем данные поля
				//
				{
					void* p = palloc (fiber->pool, arg_size);
					buffers[field_no] = TBUF (p, arg_size, fiber->pool);
					memcpy (buffers[field_no].ptr, arg, arg_size);
				}

				//
				// Увеличиваем итоговый размер записи
				//
				bsize += varint32_sizeof (arg_size) + arg_size;

				//
				// Увеличиваем число полей записи
				//
				++cardinality;
				break;

			//
			// Остальные коды операций не поддерживаются
			//
			default:
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "invalid op");
		}
	}

	//
	// Если операции закончились, а аргументы ещё нет, то это ошибка
	// входящего запроса
	//
	if (tbuf_len (_args) != 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't unpack request");

	//
	// Создаём новую запись с модифицированным количеством полей и
	// размером, достаточным для упаковки всех полей
	//
	_bop->obj = tuple_alloc (cardinality, bsize);

	//
	// Упаковываем данные из буферов в запись
	//
	{
		//
		// Указатель на область памяти в новой записи
		//
		void* p = tuple_data (_bop->obj);

		//
		// Проходим по всем заполненным буферам
		//
		for (int i = 0; i < cardinality; ++i)
		{
			//
			// Если поле не изменялось, то копируем его в итоговую запись
			// "как есть"
			//
			if (!buffers[i].pool)
			{
				//
				// Начало и конец поля в исходной записи
				//
				void* ptr = buffers[i].ptr;
				void* end = buffers[i].end + buffers[i].free;
				//
				// Копируем поле из буфера исходной записи в итоговую вместе
				// с длиной
				//
				memcpy (p, ptr, end - ptr);
				//
				// Смещаем указатель на свободную память за конец скопированной
				// области
				//
				p += end - ptr;
			}
			//
			// Иначе поле изменялось и нужно его упаковать
			//
			else
			{
				//
				// Размер поля равен размеру буфера
				//
				int len = tbuf_len (&buffers[i]);
				//
				// Записываем размер поля со сдвигом указателя на свободную
				// память за область длины
				//
				p = save_varint32 (p, len);
				//
				// Копируем значение поля
				//
				memcpy (p, buffers[i].ptr, len);
				//
				// Смещаем указатель на свободную память за конец заполненной
				// области
				//
				p += len;
			}
		}
	}

	//
	// Проверяем, изменился ли первичный ключ объекта. Это нужно делать
	// проверкой эквивалентности объектов по первичному ключу, а не просто
	// проверкой, что было задано изменение поля, входящего в ключ, так как
	// мы могли в итоге всех операций поменять значение поля на такое же,
	// что по факту означает, что ключ не поменялся, хотя и было задано
	// изменение его полей
	//
	int pk_modified = ![pk eq:_bop->old_obj :_bop->obj];

	//
	// Если первичный ключ изменился, то изменение затрагивает по факту два
	// объекта, а не один
	//
	if (pk_modified)
		++_bop->obj_affected;

	//
	// Замещаем объект его новой версией
	//
	object_space_replace (_bop, pk_modified, index_old, _bop->old_obj, _bop->obj);
}

/**
 * @brief Удалить запись из базы
 */
static void __attribute__((noinline))
prepare_delete (struct box_op* _bop, struct tbuf* _key)
{
	//
	// Число полей ключа
	//
	u32 c = read_u32 (_key);

	//
	// Запись для удаления
	//
	struct tnt_object* index_old = [_bop->object_space->index[0] find_key:_key cardinalty:c];

	//
	// Последняя версия удаляемой записи
	//
	_bop->old_obj = phi_right (index_old);

	//
	// Если есть, что удалять
	//
	if (_bop->old_obj)
	{
		//
		// Число затронутых записей
		//
		_bop->obj_affected = 1;

		//
		// Заносим информацию об удалении в индекс
		//
		object_space_delete (_bop, index_old, _bop->old_obj);
	}
}

/**
 * @brief Преобразование кодов сообщений
 */
static inline enum BOX_SPACE_STAT
message_to_boxstat (enum messages _msg)
{
	switch (_msg)
	{
		case INSERT:
			return BSS_INSERT;

		case UPDATE_FIELDS:
			return BSS_UPDATE;

		case DELETE:
			return BSS_DELETE;

		case DELETE_1_3:
			return BSS_DELETE;

		default:
			panic ("MSG == %d", _msg);
	}
}

/**
 * @brief Выполнить выборку данных из базы
 *
 * @param _h хендлер для отправки результатов
 * @param _idx индекс, по которому выполняются запросы
 * @param _limit количество записей в результате
 * @param _offset смещение окна результатов
 * @param _kcount число запрошенных ключей
 * @param _data параметры запросов
 *
 * @return количество найденых записей
 */
static u32 __attribute__((noinline))
process_select (struct netmsg_head* _h, Index<BasicIndex>* _idx, u32 _limit, u32 _offset, u32 _kcount, struct tbuf* _data)
{
	say_debug ("SELECT");

	//
	// Признак того, что индекс является хэшем
	//
	bool is_hash = index_type_is_hash (_idx->conf.type);

	//
	// Функция сравнения ключа. Используется только для древовидного индекса
	// в случае его обхода по неполному совпадению количества полей ключа в
	// запросе с ключом индекса
	//
	index_cmp cmp = NULL;
	if (!is_hash)
		cmp = [(Tree*)_idx compare];

	//
	// Первым в результате будет возвращаться число найденных записей,
	// поэтому добавляем к результату память под соответствующее число
	// и запоминаем указатель на него, чтобы можно было его корректировать
	// в процессе поиска
	//
	uint32_t* tcount = net_add_alloc (_h, sizeof (uint32_t));
	*tcount = 0;

	//
	// Для всех заданных в запросе ключей
	//
	for (u32 i = 0; i < _kcount; ++i)
	{
		//
		// Число полей ключа в запросе
		//
		u32 c = read_u32 (_data);

		//
		// Если число полей индекса совпадает с числом полей ключа
		// в запросе, то не важно каким именно является индекс, так
		// как поиск выполняется с помощью полиморфной функции
		//
		// Поскольку при неуникальном древовидном индексе к нему неявно
		// добавляется в конец первичный ключ, который делает его уникальным,
		// то получается, что данный код нормально работает и в случае
		// неуникального древовидного индекса
		//
		if (_idx->conf.cardinality == c)
		{
			//
			// Ищем запись по индексу. Поскольку данные запакованы в буфер,
			// то при их чтении буфер будет автоматически смещён к следующему
			// запросу
			//
			// В результате мы получаем последнюю закомиченныю версию объекта
			// на момент выполнения запроса, то есть даже если текущие транзакции
			// не будут закоммичены, то запрос SELECT вернёт валидные данные.
			// Таким образом мы гарантируем, что запрос SELECT выполняется
			// с уровнем изоляции SERIALIZABLE
			//
			// При этом проблемы конкурентных изменений для многоэтапных
			// модификаций данных должны решать разработчики клиентов
			// самостоятельно (например с помощью помощью хранимых LUA-процедур,
			// в которых операции выборки и модификации данных могут быть
			// объединены в единую ACID транзакцию)
			//
			struct tnt_object* obj = tuple_visible_left ([_idx find_key:_data cardinalty:c]);

			//
			// Запись не найдена, продолжнаем перебор ключей
			//
			if (!obj)
				continue;

			//
			// Лимит исчерпан, продолжаем перебор ключей
			//
			// Проверку на лимит ставим именно здесь, так как нужно, чтобы
			// find_key индекса вычитал из буфера данных значение ключа в
			// любом случае, независимо от того исчерпано количество записей
			// для выдачи или нет. Иначе невозможно будет проверить корректность
			// запроса, так как он не будет вычитан полностью
			//
			if (unlikely (_limit == 0))
				continue;

			//
			// Если задано смещение и оно ещё не достигнуто, то переходим к
			// следующему ключу
			//
			if (unlikely (_offset > 0))
			{
				--_offset;
				continue;
			}

			//
			// Увеличиваем число найденных записей
			//
			++(*tcount);

			//
			// Добавляем запись в результат
			//
			net_tuple_add (_h, obj);

			//
			// Уменьшаем число оставшихся записей для добавления в результат
			//
			--_limit;
		}
		//
		// Если число полей индекса не совпадает с числом полей ключа
		// поиска, то поиск можно выполнять только по древовидному
		// индексу
		//
		else if (!is_hash)
		{
			Tree* tree = (Tree*)_idx;

			//
			// Инициализация итератора по дереву для заданного ключа. Поскольку
			// данные запакованы в буфер, то при их чтении буфер будет автоматически
			// смещён к следующему запросу
			//
			[tree iterator_init_with_key:_data cardinalty:c];

			//
			// Лимит исчерпан, переходим к следующему запросу
			//
			// Проверку на лимит ставим именно здесь, так как нужно, чтобы
			// iterator_init_with_key индекса вычитал из буфера данных значение
			// ключа в любом случае, независимо от того исчерпано количество
			// записей для выдачи или нет. Иначе невозможно будет проверить
			// корректность запроса, так как он не будет вычитан полностью
			//
			if (unlikely (_limit == 0))
				continue;

			//
			// Проходим по индексу с использованием заданной функции сравнения,
			// поскольку в результате теперь может быть не одна запись
			//
			struct tnt_object* obj = NULL;
			while ((obj = [tree iterator_next_check:cmp]) != NULL)
			{
				//
				// Найденная запись. В результате мы получаем последнюю подтверждённую
				// версию записи (committed read)
				//
				obj = tuple_visible_left (obj);

				//
				// Если запись не найдена. По идее этого случиться не должно, но
				// на всякий случай
				//
				if (unlikely (obj == NULL))
					continue;

				//
				// Если задано смещение и оно ещё не достигнуто, то продолжаем
				// проход про индексу и/или выполнение операций
				//
				if (unlikely (_offset > 0))
				{
					--_offset;
					continue;
				}

				//
				// Увеличиваем число найденных записей
				//
				++(*tcount);

				//
				// Добавляем запись в результат
				//
				net_tuple_add (_h, obj);

				//
				// Уменьшаем число оставшихся записей для добавления в результат.
				// Если лимит достигнут, то прерываем проход по индексу и
				// переходим к следующему ключу
				//
				if (--_limit == 0)
					break;
			}
		}
		//
		// Число полей ключа не совпадает с числом полей индекса и индекс
		// является хэшем. В этом случае завершаемся с ошибкой, так как по
		// хэшу можно искать записи только по полному совпадению с ключем
		//
		else
		{
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "cardinality mismatch");
		}
	}

	//
	// Проверяем, что запрос полностью обработан
	//
	if (tbuf_len (_data) != 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't unpack request");

	//
	// Возвращаем число найденных записей
	//
	return *tcount;
}

/**
 * @brief Создать операцию и добавить её в список операций транзакции
 */
static struct box_op*
box_op_alloc (struct box_txn* _txn, int _op, const void* _data, int _len)
{
	assert (_txn);

	//
	// Распределяем память под операцию в пуле текущей сопрограммы и инициализируем
	// её нулями
	//
	struct box_op* bop = p0alloc (fiber->pool, sizeof (struct box_op) + _len);

	//
	// Заполняем данные операции
	//
	bop->txn      = _txn;
	bop->op       = _op & 0xffff;
	bop->data_len = _len;
	memcpy (bop->data, _data, _len);

	TAILQ_INIT (&bop->cells);

	//
	// Добавляем операцию в список операций транзакции
	//
	TAILQ_INSERT_TAIL (&_txn->ops, bop, link);

	return bop;
}

struct box_op*
box_prepare (struct box_txn* _txn, int _op, const void* _data, u32 _len)
{
	assert (_txn);

	say_debug ("%s op:%i/%s", __func__, _op, box_op_name (_op));

	//
	// Изменение данных в режиме "только чтение" заблокировано
	//
	if (_txn->mode != RW)
		iproto_raise (ERR_CODE_NODE_IS_RO, "TXN is readonly");

	//
	// Буфер для распаковки данных стандартными процедурами
	//
	struct tbuf buf = TBUF (_data, _len, NULL);

	//
	// Выполняемая операция
	//
	struct box_op* bop = box_op_alloc (_txn, _op, _data, _len);

	//
	// Читаем номер таблицы
	//
	u32 n = read_u32 (&buf);

	//
	// Таблица, для которой выполняется операция (для NOP пишется фейковая
	// таблица, поэтому не пытаемся её получить)
	//
	if (_op != NOP)
		bop->object_space = object_space (_txn->box, n);

	//
	// В зависимости от кода операции
	//
	switch (_op)
	{
		//
		// Операция добавления/обновления записи
		//
		case INSERT:
			//
			// Флаги операции
			//
			bop->flags = read_u32 (&buf);
			//
			// Количество полей в записи
			//
			u32 cardinality = read_u32 (&buf);
			//
			// Размер данных записи
			//
			u32 tuple_blen = tbuf_len (&buf);
			//
			// Данные записи
			//
			const void* tuple_bytes = read_bytes (&buf, tuple_blen);

			//
			// Выполняем операцию вставки записи
			//
			prepare_replace (bop, cardinality, tuple_bytes, tuple_blen);

			//
			// Возвращаем добавленную запись
			//
			bop->ret_obj = bop->obj;
			break;

		//
		// Операция удаления записи
		//
		case DELETE:
			//
			// Флаги операции DELETE (только для версии > 1.3)
			//
			bop->flags = read_u32 (&buf); /* RETURN_TUPLE */

		//
		// Для операции удаления v1.3 флаги операции не передаются
		//
		case DELETE_1_3:
			//
			// Выполняем операцию удаления записи
			//
			prepare_delete (bop, &buf);

			//
			// Возвращаем удалённую запись
			//
			bop->ret_obj = bop->old_obj;
			break;

		//
		// Операция обновления данных записи
		//
		case UPDATE_FIELDS:
			//
			// Флаги операции
			//
			bop->flags = read_u32 (&buf);

			//
			// Обновляем данные записи
			//
			prepare_update_fields (bop, &buf);

			//
			// Возвращаем новую версию записи
			//
			bop->ret_obj = bop->obj;
			break;

		//
		// Операции NOP игнорируем
		//
		case NOP:
			break;

		//
		// Всё остальные случаи ошибочны
		//
		default:
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "unknown opcode:%"PRIi32, _op);
	}

	//
	// Если в результате выполнения операции создана новая запись
	//
	if (bop->obj)
	{
		//
		// Проверяем, что если задано количество полей таблицы, то оно равно количеству полей новой записи
		//
		if ((bop->object_space->cardinality > 0) && (bop->object_space->cardinality != tuple_cardinality (bop->obj)))
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "tuple cardinality must match object_space cardinality");

		//
		// Проверяем валидность новой записи
		//
		if (!tuple_valid (bop->obj))
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "internal error: invalid new tuple");

		//
		// Новая запись не может быть PHI-объектом
		//
		if (bop->obj->type == BOX_PHI)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "internal error: new tuple can't be PHI (PHI recursion found)");
	}

	//
	// Если не все данные запроса обработаны
	//
	if (tbuf_len (&buf) != 0)
		iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "can't unpack request");

	return bop;
}

/**
 * @brief Сбор статистики по времени выполнения операций до записи в журнал
 *
 * То есть это чисто процессорное время, затраченное на выполнение операции,
 * причём только для операций, которые выполняют запись в журнал. Операции
 * выборки данных измеряются отдельно.
 */
static ev_tstamp
txn_stat_cpu (struct box_txn* _txn)
{
	assert (_txn);

	if ((cfg.box_extended_stat != 0) && _txn->name)
	{
		struct tbuf name = TBUF (NULL, 0, fiber->pool);

		//
		// Вычисляем время выполенния транзакции
		//
		ev_tstamp now = ev_time ();
		ev_tstamp diff = 1000.0*(now - _txn->start);

		//
		// Имя статистики
		//
		tbuf_append (&name, _txn->name, _txn->namelen);
		tbuf_append_lit (&name, ":cpu");

		//
		// Собираем статистику
		//
		box_stat_aggregate_named (_txn->box, name.ptr, tbuf_len (&name), diff);
		box_stat_aggregate_named (_txn->box, "TXN:cpu", 7, diff);

		return now;
	}

	return 0;
}

/**
 * @brief Завершение транзакции и запись статистики
 */
static void
txn_cleanup (struct box_txn* _txn)
{
	assert (_txn);
	assert (fiber->txn == _txn);

	say_debug3 ("%s: txn:%i/%p", __func__, _txn->id, _txn);

	//
	// Если задано, то разблокируем шард
	//
	if (_txn->rlock)
		runlock (rcvr_lock (_txn->sid));

	//
	// Отключаем транзакцию от нити
	//
	fiber->txn = NULL;

	//
	// Пишем статистику
	//
	if ((cfg.box_extended_stat != 0) && _txn->name)
	{
		box_stat_sum_named (_txn->box, _txn->name, _txn->namelen, 1);
		box_stat_sum_named (_txn->box, "TXN", 3, 1);
	}
}

/**
 * @brief Подтверждение выполнения операции
 */
static void
box_op_commit (struct box_op* _bop)
{
	say_debug2 ("%s: old_obj:%p obj:%p", __func__, _bop->old_obj, _bop->obj);

	if (!_bop->object_space)
		return;

	//
	// Если это изменение предыдущей записи (удаление/обновление)
	//
	if (_bop->old_obj)
		bytes_usage (_bop->object_space, _bop->old_obj, -1);

	//
	// Если добавлена новая запись (добавление/обновление)
	//
	if (_bop->obj)
		bytes_usage (_bop->object_space, _bop->obj, +1);

	TRACE_BOP_CELLS (_bop);

	//
	// Проходим по всему списку изменений, которые привязаны к
	// данной операции
	//
	struct box_phi_cell* cell;
	struct box_phi_cell* tmp;
	TAILQ_FOREACH_SAFE (cell, &_bop->cells, bop_link, tmp)
	{
		//
		// Подтверждаем изменение и удаляем его из списка,
		// привязанного к операции
		//
		phi_commit (cell);

		//
		// Удаляем изменение из памяти, оно больше не нужно
		//
		phi_cell_free (cell);
	}

	//
	// Удаляем старую версию записи, она больше не нужна, так
	// как операция полностью подтверждена
	//
	if (_bop->old_obj)
		tuple_free (_bop->old_obj);

	//
	// Статистика по количеству подтверждённых операций
	//
	if (_bop->op != NOP)
		box_osp_stat_sum (_bop->object_space, message_to_boxstat (_bop->op), 1);
}

void
box_commit (struct box_txn* _txn)
{
	assert (_txn);

	say_debug2 ("%s: txn:%i/%p state:%i", __func__, _txn->id, _txn, _txn->state);

	@try
	{
		//
		// Здесь транзакция может находиться только в неподтверждённом состоянии
		//
		assert (_txn->state == UNDECIDED);

		//
		// Переводим транзакцию в подтверждённое состояние
		//
		_txn->state = COMMIT;

		//
		// Последовательно подтверждаем все операции транзакции
		//
		struct box_op* bop;
		TAILQ_FOREACH (bop, &_txn->ops, link)
			box_op_commit (bop);

		//
		// Завершаем транзакцию
		//
		txn_cleanup (_txn);
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception at commit time: %s", e->reason);
	}
	@catch (...)
	{
		panic ("can't handle unknown exception at commit time");
	}
}

/**
 * @brief Отменяем операцию
 */
static void
box_op_rollback (struct box_op* _bop)
{
	assert (_bop);

	say_debug3 ("%s:", __func__);

	if (!_bop->object_space)
		return;

	//
	// Проходим по всему списку изменений, которые привязаны к
	// данной операции
	//
	struct box_phi_cell* cell;
	struct box_phi_cell* tmp;
	TAILQ_FOREACH_REVERSE_SAFE (cell, &_bop->cells, phi_cells, bop_link, tmp)
	{
		//
		// Отменяем изменение и удаляем его из списка,
		// привязанного к операции
		//
		phi_rollback (cell);

		//
		// Удаляем изменение, оно больше не нужно
		//
		phi_cell_free (cell);
	}

	//
	// Удаляем новую версию объекта, так как операция отменена
	// и новая версия больше не нужна
	//
	if (_bop->obj)
		tuple_free (_bop->obj);
}

void
box_rollback (struct box_txn* _txn)
{
	assert (_txn);

	say_debug2 ("%s: txn:%i/%p state:%i", __func__, _txn->id, _txn, _txn->state);

	@try
	{
		//
		// Здесь транзакция может находиться только в неподтверждённом состоянии
		//
		assert(_txn->state == UNDECIDED);

		//
		// Переводим транзакцию в откаченное состояние
		//
		_txn->state = ROLLBACK;

		//
		// Откатываем все операции транзакции начиная с последней и до самой
		// первой
		//
		struct box_op* bop;
		TAILQ_FOREACH_REVERSE (bop, &_txn->ops, box_ops, link)
			box_op_rollback (bop);

		//
		// Дополнительная статистика для именованных транзакций по откатам
		//
		if ((cfg.box_extended_stat != 0) && _txn->name)
		{
			struct tbuf buf = TBUF (NULL, 0, fiber->pool);

			tbuf_append (&buf, _txn->name, _txn->namelen);
			tbuf_append_lit (&buf, ":rollback");

			box_stat_sum_named (_txn->box, buf.ptr, tbuf_len (&buf), 1);
			box_stat_sum_named (_txn->box, "TXN:rollback", 12, 1);
		}

		//
		// Завершаем транзакцию с записью общей статистики
		//
		txn_cleanup (_txn);
	}
	@catch (Error* e)
	{
		panic_exc_fmt (e, "can't handle exception at rollback time: %s", e->reason);
	}
	@catch (...)
	{
		panic ("can't handle unknown exception at rollback time");
	}
}

int
box_submit (struct box_txn* _txn)
{
	//
	// Для транзакций "только для чтения" проверяем, что список операций
	// пуст. Если он не пуст, то это ошибка разработки, поэтому падаем с
	// диагностикой и стеком иначе возвращаем ноль как признак успешной
	// операции. Транзакции RO никогда не читают закоммиченные записи и
	// в них не должно выполняться операций. RW транзакции должны запускаться
	// только в отдельных нитях
	//
	assert (_txn);
	assert ((_txn->mode == RW) || !TAILQ_FIRST (&_txn->ops));
	assert ((_txn->mode == RW) || (_txn->read_uncommitted == 0));
	assert ((_txn->mode == RW) || (TAILQ_FIRST (&_txn->ops) == NULL));
	assert ((_txn->mode == RO) || (fiber != sched));

	say_debug2 ("%s: txn:%i/%p state:%i", __func__, _txn->id, _txn, _txn->state);

	//
	// В момент запуска записи в журнал фиксируем статистику по времени
	// выполнения операции без включения времени записи данных в журнал
	//
	ev_tstamp submit_start = txn_stat_cpu (_txn);

	//
	// Выполненная операция
	//
	struct box_op* bop_one = NULL;
	//
	// Счётчик операций с данными
	//
	int count = 0;
	//
	// Проходим по всем операциям транзакции и подсчитываем число
	// операций для записи в журнал
	//
	struct box_op* bop;
	TAILQ_FOREACH (bop, &_txn->ops, link)
	{
		//
		// Если к операции привязаны данные, то увеличиваем счётчики
		// и запоминаем данную операцию на случай, если она окажется
		// единственной
		//
		if (bop->object_space && (bop->data_len > 0))
		{
			bop_one = bop;
			++count;
		}

		//
		// Увеличиваем общее количество изменённых в транзакции объектов
		//
		_txn->obj_affected += bop->obj_affected;
	}

	//
	// Если нет ни одной операции для записи в журнал, но при этом в процессе
	// выполнения транзакции были просмотрены неподтверждённые объекты, то
	// записываем NOP. Таким образом мы гарантируем, что запросы, которые
	// выполнялись в режиме чтения-записи (RW) всегда при необходимости будут
	// дожидаться успешного завершения всех предыдущих операций. Этим решается
	// проблема "грязного чтения", когда прочитанные данные могут быть изменены
	// откатом предыдущих транзакций и в этом случае необходимо отказаться от
	// результатов данной операции и отправить клиенту ошибку. Таким образом мы
	// гарантируем уровень SERIALIZABLE изоляции транзакций
	//
	// Особенно это актуально для LUA-скриптов, выполняемых в режиме RW, но
	// при этом не модифицирующих данные и возвращающих какой-то результат
	// клиенту. Для обычных операций INSERT/UPDATE/DELETE всегда создаётся
	// операция даже если она не приводит ни к каким изменениям, и для них
	// count всегда будет равен 1
	//
	if (count == 0)
	{
		//
		// Если txn_submit_mode установлен в 0 или в рамках транзакции
		// не было просмотрено ни одного неподтверждённого объекта, то
		// можно ничего не ждать
		//
		// Очень важно проверять, что не было чтения незакоммиченных
		// записей, так как транзакции RO запускаются не в отдельных
		// нитях, а непосредственно из sched нити, а субмиты нельзя
		// запускать из sched нити
		//
		if ((cfg.txn_submit_mode == 0) || (_txn->read_uncommitted == 0))
			return (_txn->submit = 0);

		//
		// Реализуем новое поведение с ожиданием подтверждения предыдущих
		// транзакций через запись NOP операции в журнал (пишем специальный
		// NOP для box, а не общий, чтобы не путаться. Хотя в принципе здесь
		// может быть что угодно, главное, чтобы при обратной загрузке ни на
		// что не влияло)
		//
		_txn->submit = ([[_txn->box shard] submit:(NOP<<5)|TAG_TYPE_XLOG len:sizeof (NO_DATA32) data:&NO_DATA32] > 0) ? 1 : 0;
	}
	//
	// Если в журнал надо записать ровно одну операцию (указатель на которую
	// запомнен в bop_last)
	//
	else if (count == 1)
	{
		//
		// Записываем операцию в журнал с кодом операции в качестве тэга
		//
		_txn->submit = ([[_txn->box shard] submit:(bop_one->op<<5)|TAG_TYPE_XLOG len:bop_one->data_len data:bop_one->data] > 0) ? 1 : 0;
	}
	//
	// Если в журнал надо записать несколько операций
	//
	else
	{
		//
		// Буфер для записи данных об операциях
		//
		struct tbuf buf = TBUF (NULL, 0, fiber->pool);

		//
		// Проверяем, что в буфере хватит места под заголовок tlv-структуры
		// для мультиоперации
		//
		if (!tbuf_enough (&buf, sizeof (struct tlv)))
			return -1;

		//
		// Добавляем в буфер заголовок tlv-структуры с тэгом
		// последовательности операций
		//
		int off_mop = tlv_add (&buf, BOX_MULTI_OP);

		//
		// Для каждой операции транзакции
		//
		TAILQ_FOREACH (bop, &_txn->ops, link)
		{
			//
			// Операция должна выполнять модификацию данных
			//
			if (bop->object_space && (bop->data_len > 0))
			{
				//
				// Проверяем, что в буфере хватит места под заголовок tlv-структуры,
				// код операции и данные операции
				//
				if (!tbuf_enough (&buf, sizeof (struct tlv) + sizeof (bop->op) + bop->data_len))
					return -1;

				//
				// Добавляем в буфер заголовок tlv-структуры с тэгом
				// одиночной операции
				//
				int off_op = tlv_add (&buf, BOX_OP);

				//
				// Добавляем в буфер код операции
				//
				tbuf_append (&buf, &bop->op, sizeof (bop->op));

				//
				// Добавляем в буфер данные операции
				//
				tbuf_append (&buf, bop->data, bop->data_len);

				//
				// Фиксируем размер данных tlv-структуры
				//
				tlv_end (&buf, off_op);
			}
		}

		//
		// Фиксируем размер данных tlv-структуры
		//
		tlv_end (&buf, off_mop);

		//
		// Записываем данные из буфера в журнал с тэгом tlv
		//
		_txn->submit = ([[_txn->box shard] submit:tlv|TAG_TYPE_XLOG len:tbuf_len (&buf) data:buf.ptr] > 0) ? 1 : 0;
	}

	//
	// Расширенная статистика по времени записи в журнал данных транзакций
	//
	if ((cfg.box_extended_stat != 0) && (submit_start != 0.0))
		box_stat_aggregate_named (_txn->box, "TXN:submit", 10, (ev_time () - submit_start)*1000);

	//
	// Если данные в журнал не были записаны (здесь submit 0 это ошибка)
	//
	if (_txn->submit == 0)
		box_stat_sum (_txn->box, SUBMIT_ERROR, 1);

	//
	// Возвращаем количество записей в журнал или -1 если данные не были записаны
	//
	return _txn->submit ?: -1;
}

/**
 * @brief Проверка необходимости отложить изменения до завершения
 *        реконфигурирования шарда
 *
 * Для пользовательских iproto-запросов реализована специальная процедура
 * ожидания, но для транзакций, открываемых из LUA-нитей данная проверка
 * будет работать.
 */
static bool
box_wait4alter (struct Box* _box)
{
	assert (_box);

	//
	// Если последней закоммиченной командой не является команда изменения
	// конфигурации, то ничего откладывать не нужно
	//
	// Сначала проверяем данное условие, так как оно будет выполняться намного
	// чаще, чем остальные и соответственно всё будет работать немного быстрее
	//
	if ([[_box shard] committed:NULL] != (shard_alter|TAG_TYPE_XLOG))
		return true;

	//
	// Если данный инстанс не является лидером шарда, то откладывать нечего не
	// нужно, так как данных шард так и так ничего писать не будет
	//
	if ([[_box shard] role] != SHARD_ROLE_LEADER)
		return true;

	//
	// Если шард доступен (YES) или находится в неопределённом состоянии
	// (UNDEFINED), то ничего откладывать не нужно
	//
	// Проверять дополнительно на режим POR/RAFT нет смысла, так как такая
	// проверка полностью перекрывается проверкой availability
	//
	if ([[_box shard] availability] != SHARD_AVAILABILITY_NO)
		return true;

	//
	// В остальных случаях транзакции не открываем
	//
	say_warn ("%s: have to delay transaction due alter command", __func__);
	return false;
}

struct box_txn*
box_txn_alloc (u16 _sid, const char* _name, bool _rlock)
{
	/**
	 * @brief Глобальный счётчик транзакций для генерации их идентификаторов
	 */
	static int cnt = 0;

	//
	// Проверяем, что текущая нить ещё не имеет ассоциированной транзакции
	//
	// Такая проверка необходима, так как транзакции могут создаваться и из
	// LUA-скриптов и в них могут быть ошибки, которые не должны приводить к
	// падению программы из-за создания вложенных транзакций
	//
	if (fiber->txn)
		return NULL;

	//
	// Проверяем, что заданный шард существует и связан с модулем Box
	//
	Box* box = box_getSelfByID (_sid, true);
	if (!box)
		return NULL;

	//
	// Проверяем, что выборка данных не заблокирована из-за длительной операции
	//
	// Проверять здесь и BOX_OPSTATE_LONG_OPERATION нельзя, так как транзакции
	// могут открываться из LUA-скриптов и нельзя сказать, будут ли они только
	// выбирать данные или и модифицировать их тоже
	//
	if (box->long_opstate&BOX_OPSTATE_BLOCK_SELECT)
		return NULL;

	//
	// Проверяем необходимость отложить транзакцию из-за ожидания подтверждения
	// конфигурации
	//
	if (!box_wait4alter (box))
		return NULL;

	//
	// Распределяем память под транзакцию в пуле сопрограммы и инициализируем
	// её нулями
	//
	struct box_txn* txn = p0alloc (fiber->pool, sizeof (struct box_txn));

	//
	// Инициализируем транзакцию
	//
	txn->box   = box;
	txn->id    = cnt++;
	txn->mode  = RO;
	txn->state = UNDECIDED;
	txn->start = ev_time ();
	txn->sid   = _sid;
	txn->rlock = _rlock;
	TAILQ_INIT (&txn->ops);

	//
	// Если НЕ выполняется длительная операция и данный инстанс является
	// лидером шарда, то открываем транзакцию, которая допускает изменение
	// данных
	//
	if (((box->long_opstate&BOX_OPSTATE_LONG_OPERATION) == 0) && ([[box shard] role] == SHARD_ROLE_LEADER))
		txn->mode = RW;

	//
	// Привязываем транзакцию к нити, а нить к транзакции
	//
	fiber->txn = txn;
	txn->fiber = fiber;

	//
	// Если задана расширенная статистика и это именованная транзакция
	//
	if ((cfg.box_extended_stat != 0) && _name && (_name[0] != '\0'))
	{
		//
		// Запоминаем имя тразнакции
		//
		txn->namelen = strlen (_name);
		txn->name    = palloc (fiber->pool, txn->namelen);
		memcpy ((void*)txn->name, _name, txn->namelen);

		say_debug2 ("%s: txn:%i/%p name:%.*s", __func__, txn->id, txn, (int)txn->namelen, txn->name);
	}
	else
	{
		say_debug2 ("%s: txn:%i/%p", __func__, txn->id, txn);
	}

	//
	// Если задано, то блокируем шард на чтение
	//
	if (txn->rlock)
		rlock (rcvr_lock (txn->sid));

	return txn;
}

#if CFG_lua_path || CFG_caml_path
void
box_proc_cb (struct netmsg_head* _wbuf, struct iproto* _request)
{
	assert (_wbuf);
	assert (_request);

	say_debug ("%s: op:0x%02x sync:%u", __func__, _request->msg_code, _request->sync);

	//
	// Буфер, представляющий собой переданный запрос
	//
	struct tbuf req = TBUF (_request->data, _request->data_len, NULL);

	//
	// Игнорируем переданные флаги
	//
	tbuf_ltrim (&req, sizeof (u32));

	//
	// Длина имени переданной процедуры
	//
	int len = read_varint32 (&req);

	//
	// Имя переданной процедуры
	//
	const char* proc = req.ptr;

	//
	// Имя транзакции для расширенной статистики
	//
	struct tbuf txnname = TBUF (NULL, 0, fiber->pool);
	if (cfg.box_extended_stat != 0)
	{
		//
		// Имя статистической переменной
		//
		tbuf_append_lit (&txnname, "exec_lua.");
		tbuf_append (&txnname, proc, len);

		//
		// Заменяем символы '.' на символы '-' только в имени вызываемой процедуры
		//
		char* p = txnname.ptr + sizeof ("exec_lua");
		while ((p = strchr (p + 1, '.')) != NULL)
			*p = '-';
	}

	//
	// Транзакция, ассоциированная с данным LUA-скриптом
	//
	// Если транзакцию создать не удалось, то будет выброшено исключение,
	// которое обрабатывается внешним обработчиком iproto-запроса
	//
	// Требуется, чтобы операции одной транзакции шли последовательно и не
	// перемешивались с операциями других транзакций даже в случае выборки
	// данных. Это гарантируется реализацией функций передачи управления из
	// LUA-скриптов fiber.yield и fiber.sleep (см. octopus_lua.m).
	//
	struct box_txn* txn = box_txn_alloc (_request->shard_id, txnname.ptr, false);
	if (!txn)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" is not a Box "
							"or can't start transaction", _request->shard_id);

	//
	// Из-за того, что функция box_txn_alloc может вызываться из LUA-скриптов,
	// которые запускаются вне запросов режим транзакции в ней выставляется
	// только в зависимости от условий выполнения скрипта (длительная операция,
	// запуск на лидере)
	//
	// Для того, чтобы гарантировать единое поведение LUA-скриптов, запущенных
	// в рамках запроса EXEC_LUA_RO, при установке транзакции в режим записи
	// при таком запросе сбрасываем его обратно в режим только-чтение даже если
	// скрипт выполняется на лидере
	//
	if ((txn->mode == RW) && (_request->msg_code == EXEC_LUA_RO))
		txn->mode = RO;

	@try
	{
#if CFG_caml_path
		//
		// Запускаем Ocaml-процедуру, если она завершилась успешно, то
		// коммитим изменения и завершаем обработку процедуры
		//
		int ret = box_dispach_ocaml (_wbuf, _request);
		if (ret == 0)
		{
			box_commit (txn);
			return;
		}

#if !CFG_lua_path
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "no such proc '%.*s'", len, proc);
#endif
#endif

#if CFG_lua_path
		//
		// Если запуск Ocaml-процедур не поддерживается или она завершилась
		// неудачно, то запускаем LUA процедуру и коммитим изменения после
		// её завершения
		//
		box_dispatch_lua (_wbuf, _request);
		box_commit (txn);
#endif
	}
	@catch (Error* e)
	{
		//
		// В случае ошибок откатываем транзакцию, печатаем сообщение и
		// пробрасываем ошибку дальше
		//
		box_rollback (txn);

		say_warn ("aborting proc request, [%s reason:\"%s\"] at %s:%d",
				  [[e class] name], e->reason, e->file, e->line);
		if (e->backtrace)
			say_debug ("backtrace:\n%s", e->backtrace);

		@throw;
	}
	@finally
	{
		//
		// Общее количество вызовов LUA-процедур
		//
		box_stat_sum (txn->box, _request->msg_code, 1);
	}
}
#endif

void
box_cb (struct netmsg_head* _wbuf, struct iproto* _request)
{
	assert (_wbuf);
	assert (_request);

	say_debug2 ("%s: c:%p op:0x%02x sync:%u", __func__, NULL, _request->msg_code, _request->sync);

	//
	// Создаём транзакцию для выполнения команд
	//
	struct box_txn* txn = box_txn_alloc (_request->shard_id, box_op_name (_request->msg_code), false);
	if (!txn)
		iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "shard:%"PRIu16" is not a Box "
							"or can't start transaction", _request->shard_id);

	//
	// Весь остальной блок выполняем в try, так как нужно корректно очистить
	// транзакцию при любых вариантах событий
	//
	@try
	{
		//
		// Если запущена модификация структуры данных, то модифицировать сами
		// данные нельзя
		//
		if (txn->box->mtxn.box)
			iproto_raise (ERR_CODE_NODE_IS_RO, "meta operation in progress");

		//
		// Выполняем операцию
		//
		struct box_op* bop = box_prepare (txn, _request->msg_code, _request->data, _request->data_len);
		if ((_request->msg_code != NOP) && !bop->object_space)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "object space is not exist");

		//
		// Здесь все данные уже успешно изменены, поэтому пишем информацию об изменениях
		// в журнал
		//
		if (box_submit (txn) < 0)
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

		//
		// Конструируем ответ сервера на запрос
		//
		struct iproto_retcode* reply = iproto_reply (_wbuf, _request, ERR_CODE_OK);

		//
		// Добавляем в ответ количество изменённых записей
		//
		net_add_iov_dup (_wbuf, &txn->obj_affected, sizeof (txn->obj_affected));

		//
		// Если установлен флаг запроса записи как результата выполнения операции и есть
		// что возвращать, то добавляем запись в возвратный буфер
		//
		if ((bop->flags & BOX_RETURN_TUPLE) && bop->ret_obj)
			net_tuple_add (_wbuf, bop->ret_obj);

		//
		// Закрываем ответ
		//
		iproto_reply_fixup (_wbuf, reply);

		//
		// Фиксируем транзакцию
		//
		box_commit (txn);
	}
	@catch (Error* e)
	{
		//
		// Пишем информацию в лог если для исключения задан файл исходного кода
		//
		if (e->file)
		{
			say_warn ("aborting txn, [%s reason:\"%s\"] at %s:%d peer:%s",
					  [[e class] name], e->reason, e->file, e->line,
					  net_fd_name (container_of (_wbuf, struct netmsg_io, wbuf)->fd));

			if (e->backtrace)
				say_debug ("backtrace:\n%s", e->backtrace);
		}

		//
		// Откатываем транзакцию
		//
		box_rollback (txn);

		//
		// Пробрасываем исключение выше по стеку
		//
		@throw;
	}
}

void
box_select_cb (struct netmsg_head* _wbuf, struct iproto* _request)
{
	assert (_wbuf);
	assert (_request);

	say_debug ("%s: select from shard:%"PRIu16, __func__, _request->shard_id);

	//
	// Блок данных для выборки
	//
	Box* box = box_getSelfByID (_request->shard_id, false);

	//
	// Если установлен флаг блокировки в том числе и выборки данных
	//
	if ([box opstate]&BOX_OPSTATE_BLOCK_SELECT)
		iproto_raise (ERR_CODE_NODE_IS_RO, "long operation in progress, no select allowed");

	//
	// Запрос
	//
	struct tbuf data = TBUF (_request->data, _request->data_len, fiber->pool);
	//
	// Структура для формирования ответа на запрос
	//
	struct iproto_retcode* reply = iproto_reply (_wbuf, _request, ERR_CODE_OK);

	//
	// Параметры запроса: номер таблицы для выборки, номер индекса для выборки
	// смещение окна данных, размер окна данных, общее число ключей в запросе
	//
	i32 n      = read_u32 (&data);
	u32 indexn = read_u32 (&data);
	u32 offset = read_u32 (&data);
	u32 limit  = read_u32 (&data);
	u32 kcount = read_u32 (&data);

	//
	// Таблица для выборки
	//
	struct object_space* osp = object_space (box, n);

	@try
	{
		//
		// Выход номера индекса за пределы
		//
		if (indexn > MAX_IDX)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "index too big");

		//
		// Индекс для выборки
		//
		Index<BasicIndex>* index = osp->index[indexn];
		if (!index)
			iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "index is invalid");

		//
		// Если индекс является хэш-таблицей, то время вычисления запроса
		// не очень интересно, так как является константой. Однако если
		// число ключей в запросе больше одного, то всё же время замеряем,
		// так как оно становится более интересным для анализа взаимодействия
		// сервера и приложения
		//
		// Для древовидных индексов время замеряем всегда, так как оно
		// меняется в зависимости от количества данных в индексе
		//
		bool is_hash = index_type_is_hash (index->conf.type);
		ev_tstamp start = 0.0;
		if ((kcount > 1) || !is_hash)
			start = ev_time ();

		//
		// Выполняем запрос
		//
		u32 tcount = process_select (_wbuf, index, limit, offset, kcount, &data);
		//
		// Корректируем размер ответа
		//
		iproto_reply_fixup (_wbuf, reply);

		//
		// Статистика в целом по шарду
		//
		box_stat_sum       (box, _request->msg_code, 1     );
		box_stat_aggregate (box, SELECT_KEYS       , kcount);
		box_stat_aggregate (box, SELECT_TUPLES     , tcount);
		//
		// Статистика по индексу таблицы
		//
		box_osp_stat_sum       (osp, BSS_SELECT_IDX0        + indexn, 1     );
		box_osp_stat_aggregate (osp, BSS_SELECT_KEYS_IDX0   + indexn, kcount);
		box_osp_stat_aggregate (osp, BSS_SELECT_TUPLES_IDX0 + indexn, tcount);
		//
		// Если был начат замер времени выполнения запроса
		//
		if (start > 0.0)
		{
			//
			// Поскольку запросы выполняются очень быстро, то умножаем время
			// выполнения на 1000, то есть выдаём количество миллисекунд, за
			// которые выполняется запрос, иначе за нулями ничего видно не
			// будет, особенно при выдаче статистики в интерфейсе администратора
			// или Графите, где данные округляются до трёх знаков после запятой
			//
			double dtime = 1000.0*(ev_time () - start);
			box_osp_stat_aggregate (osp, BSS_SELECT_TIME_IDX0 + indexn, dtime);
			box_stat_aggregate     (box, SELECT_TIME, dtime);
		}
	}
	@catch (...)
	{
		//
		// Общее количество ошибок для таблицы
		//
		char statname[] = "SELECT_ERR_000\0";
		int len = sprintf (statname, "SELECT_ERR_%d", n);
		box_stat_sum_named (box, statname, len, 1);

		@throw;
	}
}

register_source ()
