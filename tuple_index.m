/**
 * @file
 * @brief Конфигурирования и использования индексов для записей Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <say.h>

#include <mod/box/tuple.h>
#include <mod/box/tuple_index.h>

/**
 * @brief Конструктор ключа индекса по заданному 32х-битному полю записи
 *
 * @param _obj объект, который индексируется
 * @param _node конструируемый ключ индекса
 * @param _arg номер поля записи, по которому строится ключ
 */
static struct index_node*
box_tuple_u32_dtor (struct tnt_object* _obj, struct index_node* _node, void* _arg)
{
	//
	// Номер поля записи. Хранится прямо в указателе
	//
	int n = (uintptr_t)_arg;

	//
	// Получаем указатель на индексируемое поле и проверяем его валидность
	//
	const void* f = tuple_field (_obj, n);
	if (!f)
		index_raise ("tuple cardinality too small to index");
	size_t size = LOAD_VARINT32 (f);
	if (size != sizeof (u32))
		index_raise ("expected u32 as tuple field to index");

	//
	// Проиндексированный объект
	//
	_node->obj = _obj;

	//
	// Значение ключа
	//
	_node->key.u32 = *(u32*)f;

	return _node;
}

/**
 * @brief Конструктор ключа индекса по заданному 64х-битному полю записи
 *
 * @param _obj объект, который индексируется
 * @param _node конструируемый ключ индекса
 * @param _arg номер поля записи, по которому строится ключ
 */
static struct index_node*
box_tuple_u64_dtor (struct tnt_object* _obj, struct index_node* _node, void* _arg)
{
	//
	// Номер поля записи. Хранится прямо в указателе
	//
	int n = (uintptr_t)_arg;

	//
	// Получаем указатель на индексируемое поле и проверяем его валидность
	//
	const void* f = tuple_field (_obj, n);
	if (!f)
		index_raise ("tuple cardinality too small to index");
	//
	// Проверяем размер поля. Несмотря на то, что кажется, что можно проверить
	// только первый байт (поле же 64-х битное и оно берётся из таблицы, где
	// все данные проверены) так всё же делать не надо, путь проверка будет
	// полной, много процессорного времени это не отнимет
	//
	size_t size = LOAD_VARINT32 (f);
	if (size != sizeof (u64))
		index_raise ("expected u64 as tuple field to index");

	//
	// Проиндексированный объект
	//
	_node->obj = _obj;

	//
	// Значение ключа
	//
	_node->key.u64 = *(u64*)f;

	return _node;
}

/**
 * @brief Конструктор ключа индекса по заданному полю записи произвольного
 *        размера
 *
 * @param _obj объект, который индексируется
 * @param _node конструируемый ключ индекса
 * @param _arg номер поля записи, по которому строится ключ
 *
 * Для значений поля, размер которых больше 14 байт, следует учитывать, что
 * ключ индекса хранит внутри себя только начальную 14-байтную часть значения
 * поля. Для остальной части хранится указатель на область памяти непосредственно
 * в записи. Таким образом если запись меняется, то ключ необходимо перестроить
 * даже если новая запись по ключевым полям полностью совпадает с пердыдущей.
 */
static struct index_node*
box_tuple_lstr_dtor (struct tnt_object* _obj, struct index_node* _node, void* _arg)
{
	//
	// Номер поля записи. Хранится в указателе
	//
	int n = (uintptr_t)_arg;

	//
	// Получаем указатель на индексируемое поле и проверяем его валидность
	//
	const void* f = tuple_field (_obj, n);
	if (!f)
		index_raise ("tuple cardinality too small to index");
	size_t size = LOAD_VARINT32 (f);
	if (size > 0xffff)
		index_raise ("string key too long to index");

	//
	// Проиндексированный объект
	//
	_node->obj = _obj;

	//
	// Значение ключа
	//
	set_lstr_field (&_node->key, size, f);

	return _node;
}

/**
 * @brief Конструктор ключа индекса по его описанию
 *
 * @param _obj объект, который индексируется
 * @param _node конструируемый ключ индекса
 * @param _arg общее описание индекса
 */
static struct index_node*
box_tuple_gen_dtor (struct tnt_object* _obj, struct index_node* _node, void* _arg)
{
	//
	// Описание индекса
	//
	struct index_conf* desc = (struct index_conf*)_arg;

	//
	// Проиндексированный объект
	//
	_node->obj = _obj;

	//
	// Если запись индексируется по одному полю
	//
	if (desc->cardinality == 1)
	{
		//
		// Получаем указатель на индексируемое поле и проверяем его валидность
		//
		const void* f = tuple_field (_obj, desc->field[0].index);
		if (!f)
			index_raise ("tuple cardinality too small to index");

		//
		// Получаем размер индексируемого поля и переходим к данным поля
		//
		u32 size = LOAD_VARINT32 (f);

		//
		// Значение ключа
		//
		gen_set_field (&_node->key, desc->field[0].type, size, f);

		return _node;
	}

	//
	// Если количество полей записи меньше количества полей для индексации
	//
	if (tuple_cardinality (_obj) < desc->min_tuple_cardinality)
		index_raise ("tuple cardinality too small to index");

	//
	// Данные записи
	//
	u8* data = tuple_data (_obj);

	//
	// Проходим по всем полям записи и конструируем значение ключа
	//
	// Для построения составного ключа используется специальный маппинг, который
	// позволяет построить ключ индекса за один проход полей записи, так как поля
	// в индексе могут быть указаны не в том порядке, в котором они встречаются
	// в записи
	//
	for (int i = 0, j = 0; (i < desc->cardinality) && (j < tuple_cardinality (_obj)); ++j)
	{
		//
		// Получаем размер поля и переходим к началу собственно данных поля
		//
		u32 size = LOAD_VARINT32 (data);

		//
		// Описание индексируемого поля
		//
		struct index_field_desc* field = &desc->field[(int)desc->fill_order[i]];

		//
		// Если данная запись индексируется по данному полю
		//
		//
		if (j == field->index)
		{
			//
			// Заполняем очередную часть ключа индекса
			//
			gen_set_field ((void*)&_node->key + field->offset, field->type, size, data);

			//
			// Переходим к следующему полю индекса
			//
			++i;
		}

		//
		// Переходим к следующему полю записи
		//
		data += size;
	}

	return (struct index_node*)_node;
}

struct dtor_conf*
box_tuple_dtor (void)
{
	static struct dtor_conf dtor =
	{
		.u32     = box_tuple_u32_dtor,
		.u64     = box_tuple_u64_dtor,
		.lstr    = box_tuple_lstr_dtor,
		.generic = box_tuple_gen_dtor
	};

	return &dtor;
}

/**
 * @brief Сопоставление символического имени типа поля с кодом
 */
typedef struct FType
{
	/**
	 * @brief Имя типа
	 */
	const char* name;

	/**
	 * @brief Код типа
	 */
	enum index_field_type type;
} FType;

/**
 * @brief Сравнение двух типов полей для поиска с использованием bsearch
 */
static int
ftype_cmp (const void* _a, const void* _b)
{
	assert (_a && _b);

	const struct FType* a = (const struct FType*)_a;
	const struct FType* b = (const struct FType*)_b;

	return strcasecmp (a->name, b->name);
}

/**
 * @brief Функция преобразования имени типа поля в его код
 */
static enum index_field_type
ftypename2ftype (const char* _name)
{
	assert (_name);

	//
	// Определение типов полей для индексов
	//
	// Отсортировано в лексикографическом порядке по именам типов
	// для быстрого поиска
	//
	static const FType g_column_ftypes[] =
		{
			{"NUM"  , UNUM32},
			{"NUM16", UNUM16},
			{"NUM32", UNUM32},
			{"NUM64", UNUM64},
			{"NUM8" , UNUM8 },

			{"SNUM"  , SNUM32},
			{"SNUM16", SNUM16},
			{"SNUM32", SNUM32},
			{"SNUM64", SNUM64},
			{"SNUM8" , SNUM8 },

			{"STR"   , STRING},
			{"STRING", STRING},

			{"UNUM"  , UNUM32},
			{"UNUM16", UNUM16},
			{"UNUM32", UNUM32},
			{"UNUM64", UNUM64},
			{"UNUM8" , UNUM8 },
		};

	struct FType ftype = {_name, UNDEF};
	const struct FType* type = bsearch (&ftype, g_column_ftypes, nelem (g_column_ftypes),
										sizeof (struct FType), ftype_cmp);

	return type ? type->type : UNDEF;
}

extern void out_warning (int _v, char* _format, ...);

/**
 * @brief Проверка эквивалентности строк без учёта регистра
 */
#define eq(_s1, _s2) (strcasecmp ((_s1), (_s2)) == 0)

/**
 * @brief Реакция на ошибку в зависимости от значения параметра @a _do_panic
 *
 * Только для использования в функции cfg_box2index_conf, так как завязана на
 * имена передаваемых в неё параметров и локальных переменных.
 */
#define exception(_fmt, ...)                                                                 \
	{                                                                                        \
		if (_do_panic)                                                                       \
			panic ("%s: space %d index %d " _fmt, __func__, _sno, _ino, ##__VA_ARGS__);      \
		out_warning (0, "%s: space %d index %d " _fmt, __func__, _sno, _ino, ##__VA_ARGS__); \
		free (d);                                                                            \
		return NULL;                                                                         \
	}

struct index_conf*
cfg_box2index_conf (struct octopus_cfg_object_space_index* _c, int _sno, int _ino,
					int _do_panic)
{
	//
	// Распределение папяти под конфигурацию (возвращаемый указатель не
	// проверяем, так как xcalloc паникует при нехватке памяти)
	//
	struct index_conf* d = xcalloc (1, sizeof (*d));
	//
	// Специальная инициализация описания индексируемых полей
	//
	for (int i = 0; i < nelem (d->field); ++i)
		d->field[i].index = d->fill_order[i] = d->field[i].offset = -1;

	//
	// Базовые параметры индекса
	//
	d->unique  = _c->unique;
	d->notnull = _c->notnull;

	//
	// Пеобразуем символический тип индекса в код
	//
	if (eq (_c->type, "HASH"))
		d->type = HASH;
	else if (eq (_c->type, "NUMHASH"))
		d->type = NUMHASH;
	else if (eq (_c->type, "TREE"))
		d->type = COMPACTTREE;
	else if (eq (_c->type, "FASTTREE"))
		d->type = FASTTREE;
	else if (eq (_c->type, "SPTREE"))
		d->type = SPTREE;
	else if (eq (_c->type, "POSTREE"))
		d->type = POSTREE;
	else if (eq (_c->type, "HUGEHASH"))
		d->type = PHASH;
	else
		exception ("unknown index type \"%s\"", _c->type);

	//
	// Хэш индексы могут быть только уникальными
	//
	if (!d->unique && ((d->type == HASH) || (d->type == NUMHASH) || (d->type == PHASH)))
		exception ("hash index should be unique");

	//
	// Проверяем конфигурацию полей индекса с подсчётом количества полей в индексе
	//
	for (d->cardinality = 0; _c->key_field[(int)d->cardinality] != NULL; ++d->cardinality)
	{
		__typeof__ (_c->key_field[0]) key_field = _c->key_field[(int)d->cardinality];

		if (key_field->fieldno < 0)
			exception ("key %d fieldno should be set (got %i)", d->cardinality, key_field->fieldno);
		if (key_field->fieldno > 255)
			exception ("key %d fieldno must be between 0 and 255 (got %i)", d->cardinality, key_field->fieldno);
		if (!eq (key_field->sort_order, "ASC") && !eq (key_field->sort_order, "DESC"))
			exception ("key %d unknown sort order '%s'", d->cardinality, key_field->sort_order);
		if (d->cardinality > nelem (d->field))
			exception ("key %d index cardinality is too big", d->cardinality);
	}

	//
	// Поля индекса не заданы
	//
	if (d->cardinality == 0)
		exception ("index cardinality is 0");

	//
	// Проходим по все полям индекса
	//
	for (int k = 0; k < d->cardinality; ++k)
	{
		__typeof__ (_c->key_field[k]) key_field = _c->key_field[k];

		d->fill_order[k]       = k;
		d->field[k].index      = key_field->fieldno;
		d->field[k].sort_order = eq (key_field->sort_order, "ASC") ? ASC : DESC;

		//
		// Преобразуем текстовое представление типа поля индекса в его код
		//
		enum index_field_type ftype = ftypename2ftype (key_field->type);
		if (ftype == UNDEF)
			exception ("key %d unknown field data type: `%s'", k, key_field->type);

		//
		// Запоминаем код типа в конфигурации индекса
		//
		d->field[k].type = ftype;

		//
		// Корректируем минимально допустимое количество полей в записи (количество
		// полей в записи не может быть меньше, чем максимальная позиция индексируемого
		// поля плюс 1, иначе будет невозможно построить индекс)
		//
		if ((key_field->fieldno + 1) > d->min_tuple_cardinality)
			d->min_tuple_cardinality = key_field->fieldno + 1;
	}

	//
	// Сортируем поля
	//
	index_conf_sort_fields (d);

	return d;
}

register_source ()
