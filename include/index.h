/**
 * @file
 * @brief Управление индексами
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __INDEX_H
#define __INDEX_H

#include <objc.h>
#include <util.h>
#include <vbuf.h>

#include <stdbool.h>
#include <string.h>
#include <third_party/twltree/twltree.h>
#include <third_party/nihtree/nihtree.h>

/**
 * @brief Варианты упорядочивания объектов в индексе
 *
 * По умолчанию используется сортировка ASC с заданием -1, 0, 1 в зависимости
 * от результатов сравнения. Для того, чтобы преобразовать сортировку ASC в
 * сортировку DESC с учётом конфигурации индекса достаточно умножить результат
 * сравнения на значение из конфигурации. Тогда результат при сортировке ASC
 * останется неизменным, а при сортировке DESC отразится ровно на обратный.
 */
enum index_sort_order {
	/**
	 * @brief В порядке увеличения значения поля ключа
	 */
	ASC = 1,

	/**
	 * @brief В порядке уменьшения значения поля ключа
	 */
	DESC = -1
};

/**
 * @brief Тип значения индексируемого поля ключа
 *
 * Порядок в данном списке менять нельзя, иначе будет нарушена совместимость
 * со всеми уже накопленными и сохранёнными на дисках данными, так как код
 * типа сохраняется при сохранении описаний структуры данных например для
 * модуля Box.
 */
enum index_field_type {
	UNDEF,
	UNUM16,
	SNUM16,
	UNUM32,
	SNUM32,
	UNUM64,
	SNUM64,
	STRING,
	UNUM8,
	SNUM8,
	MAX_FIELD_TYPE
};

/**
 * @brief Описание индексируемого поля ключа
 *
 * Позволяет плотно упаковывать значения полей ключа в памяти с учётом того,
 * что для разных типов значений нужно разное количество памяти.
 */
struct index_field_desc {
	/**
	 * @brief Смещение положения значения поля ключа в index_node
	 *
	 * @code
	 * struct index_conf ic = ...
	 * struct index_node nd = ...
	 *
	 * union index_field* fkey = &nd.key + ic.field[i].offset
	 * @endcode
	 */
	u8 offset;

	/**
	 * @brief Положение поля в индексируемой записи
	 */
	u8 index;

	/**
	 * @brief Порядок сортировки объектов по значению данного поля
	 */
	char sort_order;

	/**
	 * @brief Тип значения поля
	 */
	char type;
};

/**
 * @brief Тип индекса
 *
 * Порядок в данном списке менять нельзя, иначе будет нарушена совместимость
 * со всеми уже накопленными и сохранёнными на дисках данными, так как код
 * типа сохраняется при сохранении описаний структуры данных например для
 * модуля Box.
 */
enum index_type {
	HASH,
	NUMHASH,
	SPTREE,
	FASTTREE,
	COMPACTTREE,
	POSTREE,
	PHASH,
	MAX_INDEX_TYPE
};

/**
 * @brief Максимальное количество полей индекса
 */
#define MAX_INDEX_CARDINALITY (8)

/**
 * @brief Конфигурация индекса
 */
struct index_conf {
	/**
	 * @brief Минимальное количество полей объекта для корректного помещения
	 *        его в данный индекс
	 */
	char min_tuple_cardinality;

	/**
	 * @brief Количество полей ключа индекса
	 *
	 * Это значение определяет реальное количество элементов массивов
	 * fill_order и field.
	 */
	char cardinality;

	/**
	 * @brief Тип индекса
	 */
	char type;

	/**
	 * @brief Индекс допускает хранение только уникальных по значениям ключа
	 *        объектов
	 *
	 * В настоящий момент в итоге все индексы должны быть уникальными иначе
	 * нет возможности удалять конкретные объекты из индекса. Однако при
	 * описании конфигурации данное поле может быть установлено в true и
	 * тогда конкретный модуль должен автоматически доопределить индекс
	 * полями, которые обеспечат его уникальность.
	 */
	bool unique;

	/**
	 * @brief Должны ли в данный индекс включаться объекты одно из значений
	 *        ключа которых равно NULL
	 *
	 * Что такое NULL значение поля и включать или не включать объект в индекс
	 * по данному признаку это ответственность использующего индекс кода. В
	 * самом индексе данное поле не используется и понятие NULL значения не
	 * определяется.
	 */
	bool notnull;

	/**
	 * @brief Номер индекса в конфигурации таблицы
	 */
	char n;

	/**
	 * @brief Позиция описания значения поля ключа в массиве field
	 *
	 * Данный список отсортирован в порядке увеличения значений field.index
	 * и позволяет выполнять заполнение ключа при последовательном обходе
	 * значений полей объекта в порядке увеличения индекса соответствующего
	 * поля в объекте.
	 *
	 * Это позволяет ускорить построение ключа в случае если поля объектов
	 * упакованы для уменьшения размера объекта и доступ к конкретному
	 * значению может быть получен только последовательным проходом по
	 * всем предшестующим значениям.
	 */
	u8 fill_order[MAX_INDEX_CARDINALITY];

	/**
	 * @brief Описание полей ключа
	 */
	struct index_field_desc field[MAX_INDEX_CARDINALITY];
};

/**
 * @brief Значение поля ключа в зависимости от типа
 *
 * Обеспечивает хранение значений со специальной упаковкой строковых значений,
 * когда начальная часть строки хранится непосредственно в ключе, а часть в
 * памяти, распределённой объекту (при этом в ключе хранится указатель на эту
 * часть).
 *
 * Все значения типов, размеры которых меньше sizeof (u32) хранятся в 32-х
 * битном поле с соответствующим знаком. Это нужно для того, чтобы и значения
 * упаковать с минимальным размером и обеспечить оптимальное выравнивание поля
 * в памяти для скорости.
 *
 * Строки всегда представлены парой {длина, значение} для того, чтобы в качестве
 * ключа можно было использовать произвольные данные. Такая сложная схема
 * сохранения строки в поле ключа призвана по максимуму использовать память
 * поля, так как всё равно где-то нужно хранить размер поля (16-бит) и указатель
 * на данные и мы по любому выходим за размер в 64 бита (16+64). Для того, чтобы
 * все поля были выровнены по 32-м битам для скорости доступа к памяти добавляем
 * (32+16)-битный префикс и храним в нём начало строки. Это так же позволяет чуть
 * ускорить сравнение строк за счёт использования арифметических команд сравнения
 * процессора а не побайтное сравнение с учётом специальной упаковки начала
 * строки в эти префиксы. В поле data может быть упакована как сама строка,
 * так и указатель на часть строки, расположенной вне данной структуры. поле
 * data.u64 используется для быстрого доступа к данной части строки при
 * вычислении её хэш-значения.
 */
union index_field {
	i32 i32;
	u32 u32;
	i64 i64;
	u64 u64;
	struct {
		u32 prefix1;
		u16 prefix2;
		u16 len;
		union {
			char bytes[sizeof(u64)];
			u64 u64;
			const void *ptr;
		} data;
	} str __attribute__((packed));
};

/**
 * @brief Значение ключа и связанный с ним объект (или количество полей ключа
 *        для ключей поиска)
 *
 * Нам нужно, чтобы список значений полей следовал сразу же после указателя на
 * obj, поэтому задаём атрибут packed. На этом основано вычисление реального
 * размера ключа для хранения в некоторых индексах.
 */
struct index_node {
	/**
	 * @brief Указатель на объект или количество полей ключа
	 *
	 * Различение того, что именно хранит данное поле делается в предположении,
	 * что адрес объекта всегда > MAX_INDEX_CARDINALITY. Поэтому при необходимости
	 * увеличения максимального количества индексируемых полей следует быть очень
	 * внимательным.
	 */
	struct tnt_object* obj;

	/**
	 * @brief Массив значений полей ключа
	 *
	 * Для экономии памяти размер поля ключа может меняться в зависимости от
	 * типа. Конкретная позиция и тип поля заданы в index_field_desc::offset
	 * и index_field_desc::type. Полный размер ключа определяется полем индекса
	 * Index::node_size и не обязательно занимает всю память, которая определена
	 * в данной структуре. Данная структура определяет максимальный размер
	 * памяти под ключ (такой размер будет у ключа, состоящего из восьми полей
	 * типа STRING).
	 */
	union {
		/**
		 * @brief Упрощённый доступ к первому полю ключа
		 */
		union index_field key;

		/**
		 * @brief Память под максимальное количество полей ключа максимального
		 *        размера
		 */
		u8 bytes[MAX_INDEX_CARDINALITY*sizeof (union index_field)];
	};
} __attribute__((packed));

/**
 * @brief Индекс является хэшем
 */
static inline bool
index_type_is_hash (enum index_type _tp)
{
	return (_tp == HASH) || (_tp == NUMHASH) || (_tp == PHASH);
}

/**
 * @brief Индекс является древовидным индексом
 */
static inline bool
index_type_is_tree (enum index_type _tp)
{
	return (_tp == SPTREE) || (_tp == FASTTREE) || (_tp == COMPACTTREE) || (_tp == POSTREE);
}

/**
 * @brief Текстовое представление типа индекса
 */
const char* index_type (enum index_type _t);

/**
 * @brief Текстовое представление типа поля
 */
const char* index_field_type (enum index_field_type _t);

/**
 * @brief Текстовое представление порядка сортировки
 */
const char* index_sort_order (enum index_sort_order _t);

/**
 * @brief Отсотрировать поле _d->fill_order в соответствии с порядком
 *        заполнения полей ключа
 */
void index_conf_sort_fields (struct index_conf* _d);

/**
 * @brief Проверка конфигурации индекса и доопределение некоторых полей
 */
void index_conf_validate (struct index_conf* _d);

/**
 * @brief Дополнить неуникальный индекс @a _to полями из уникального индекса
 *        @a _from так, чтобы гарантировать уникальность индекса @a _to
 */
void index_conf_merge_unique (struct index_conf* _to, struct index_conf* _from);

/**
 * @brief Сохранить конфигурацию индекса в буфере
 */
void index_conf_write (struct vbuf* _b, struct index_conf* _ic);

/**
 * @brief Загрузить конфигурацию индекса из буфера
 */
void index_conf_read (struct vbuf* _b, struct index_conf* _ic);

/**
 * @brief Вывести конфигурацию индекса в буфер в читабельном виде
 */
void index_conf_print (struct vbuf* _b, const struct index_conf* _ic);

/**
 * @brief Тип функции генерации ключа индекса для объекта
 */
typedef struct index_node* (index_dtor_t) (struct tnt_object* _o, struct index_node* _n, void* _arg);

/**
 * @brief Набор функций генерации ключа по видам индекса
 *
 * Задание нескольких вариантов функции генерации позволяет ускорить построение
 * ключей для часто встречающихся видов индексов.
 */
struct dtor_conf
{
	/**
	 * @brief Функция генерации ключа для одноколоночного индекса с типом
	 *        значения i32/u32
	 */
	index_dtor_t* u32;

	/**
	 * @brief Функция генерации ключа для одноколоночного индекса с типом
	 *        значения i64/u64
	 */
	index_dtor_t* u64;

	/**
	 * @brief Функция генерации ключа для одноколоночного индекса с типом
	 *        значения STRING
	 */
	index_dtor_t* str;

	/**
	 * @brief Универсальная функция генерации ключа для любого индекса
	 *        с произвольным количеством полей
	 */
	index_dtor_t* gen;
};

#ifdef __amd64__
/**
 * @brief Для архитектуры x86_64 определяем указатель на объект для хранения
 *        в индексе как младшие 48 бит полного указателя на объект
 *
 * В архитектуре x86_64 до настоящего времени процессоры используют адресацию
 * с помощью только максимум 48-битных адресов, так как и так объём адресуемой
 * памяти получается более чем достаточным.
 *
 * Данный тип используется в twltree, nihtree и в GenHash для уменьшения размера
 * служебных данных индекса. Используя указанные выше сведения дополнительно
 * экономим по два байта на объект, в которых можно разместить дополнительную
 * информацию для индексируемого объекта или более плотно упаковать указатели.
 *
 * Аналогичный подход к компрессии указателей используется и в ptr_hash, но там
 * используется собственное определение подобной структуры.
 */
typedef struct tnt_ptr
{
	uintptr_t ptr:48;
} __attribute__((packed)) tnt_ptr;

#define tnt_ptr2obj(_p) ((struct tnt_object*)(uintptr_t)(_p).ptr)
#define tnt_obj2ptr(_o) ((tnt_ptr){.ptr = (uintptr_t)_o})

#else
/**
 * @brief Для других типов архитектур храним в индексе неупакованные указатели
 */
typedef struct tnt_object* tnt_ptr;

#define tnt_ptr2obj(_p) (_p)
#define tnt_obj2ptr(_o) (_o)
#endif

/**
 * @brief Преобразовать заданный массив ключей (struct index_node) в массив
 *        указателей (tnt_ptr)
 *
 * @return Указатель на тот же самый блок памяти @a _nodes, так как размер
 *         tnt_ptr гарантировано меньше размера index_node и все преобразования
 *         делаются в том же блоке памяти.
 */
void* index_node2ptr (void* _nodes, size_t _count, size_t _nmemb);

/**
 * @brief Базовый протокол работы с индексом
 *
 * @warning Функции итерирования дожны использоваться только вне функций
 *          модификации индекса. Любая операция модификации может разрушить
 *          итератор из-за изменения внутренних структур индекса. Поэтому
 *          при необходимости изменить объекты с перезаписью в индексе
 *          необходимо сначала отобрать их в отдельный список а уже затем
 *          выполнять модификацию объектов и индекса.
 */
@protocol BasicIndex
	/**
	 * @brief Сравнение двух объектов на равенство ключей
	 */
	-(int) eq:(struct tnt_object*)_a :(struct tnt_object*)_b;

	/**
	 * @brief Проверка соответствия объекта индексу
	 */
	-(void) valid_object:(struct tnt_object*)_obj;

	/**
	 * @brief Упрощённая функция поиска объекта
	 *
	 * Конкретная интерпретация параметра @a _key зависит от реализации индекс.
	 * Как правило реализована так, чтобы быть удобной для поиска по одному полю
	 * индекса.
	 */
	-(struct tnt_object*) find:(const char*)_key;

	/**
	 * @brief Поиск объекта в индексе по заданному объекту
	 *
	 * Позволяет удобно проверять наличие объекта в индексе, а так же
	 * удалять и модифицировать объекты.
	 */
	-(struct tnt_object*) find_obj:(struct tnt_object*)_obj;

	/**
	 * @brief Поиск объекта по сгенерированному ключу
	 */
	-(struct tnt_object*) find_node:(const struct index_node*)_node;

	/**
	 * @brief Поиск объекта по ключу с заданным @a _c количеством полей
	 *
	 * Описание полей в @a _key должно быть закодировано парами {varint32,
	 * value} и соответствовать типам и порядку полей в индексе.
	 */
	-(struct tnt_object*) find_key:(struct vbuf*)_key cardinalty:(u32)_c;

	/**
	 * @brief Удалить из индекса заданный объект
	 *
	 * Объект удаляется только из индекса, но не из памяти. За это должен
	 * отвечать код, который использует индекс.
	 */
	-(int) remove:(struct tnt_object*)_obj;

	/**
	 * @brief Заменить объект в индексе или добавить его туда
	 */
	-(void) replace:(struct tnt_object*)_obj;

	/**
	 * @brief Инициализация полного обхода индекса
	 */
	-(void) iterator_init;

	/**
	 * @brief Инициализация обхода индекса начиная с объекта, идентифицируемого
	 *        заданным ключом
	 */
	-(void) iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c;

	/**
	 * @brief Инициализация обхода индекса начиная с заданного объекта
	 */
	-(void) iterator_init_with_object:(struct tnt_object*)_obj;

	/**
	 * @brief Инициализация обхода индекса начиная с объекта, идентифицируемого
	 *        заданным ключом
	 */
	-(void) iterator_init_with_node:(const struct index_node*)_node;

	/**
	 * @brief Переход к следующему объекту
	 *
	 * Что такое "следующий объект" индекса определяется его реализацией. Надо
	 * учитывать, что данная функция не проверяет соответствие следующего объекта
	 * условию начала итерирования, поэтому завершение итерирования нужно проверять
	 * дополнительно.
	 */
	-(struct tnt_object*) iterator_next;

	/**
	 * @brief Текущее количество объектов в индексе
	 */
	-(u32) size;

	/**
	 * @brief Число слотов индекса
	 *
	 * Данное число зависит от реализации и отражает текущее число распределённой
	 * для объектов индекса памяти.
	 */
	-(u32) slots;

	/**
	 * @brief Общий размер памяти используемый внутренними структурами индекса
	 *
	 * Данное число зависит от реализации.
	 */
	-(size_t) bytes;

	/**
	 * @brief Число полей ключа индекса
	 */
	-(u32) cardinality;

	/**
	 * @brief Полностью очистить индекс
	 *
	 * Следует учитывать, что удаляются только внутренние структуры индекса.
	 * Проиндексированные объекты не удаляются и за это должен отвечать код,
	 * в котором используется индекс.
	 */
	-(void) clear;
@end

/**
 * @brief Сгенерировать ключ для заданного объекта в заданном буфере и
 *        вернуть указатель на него
 *
 * Данный макрос можно использовать только в методах индекса, так как
 * выполняет обращение к его внутреннему полю.
 */
#define GET_NODE(_o, _n) ({ dtor (_o, _n, dtor_arg); _n; })

/**
 * @brief Определение общих данных для всех реализаций индексов и реализация
 *        некоторых общих методов
 *
 * Поскольку Objective-C не допускает описания классов с не полным
 * определением интерфейсов, то здесь не задаём реализуемый интерфейс.
 */
@interface Index : Object {
	@public
		/**
		 * @brief Конфигурация индекса
		 */
		struct index_conf conf;

		/**
		 * @brief Поле для связывания индексов в односвязный список
		 */
		Index* next;

		/**
		 * @brief Размер ключа
		 *
		 * Данный размер определяет область памяти, которая будет использована
		 * для ключей индекса (реально используемая память в index_node).
		 */
		size_t node_size;

		/**
		 * @brief Функция генерации ключа для объекта
		 */
		index_dtor_t* dtor;

		/**
		 * @brief Дополнительный аргумент для передачи в функции сравнения и
		 *        генерации ключей
		 */
		void* dtor_arg;

		/**
		 * @brief Указатель на функцию проверки двух ключей на равенство
		 */
		int (*eq) (const void*, const void*, void*);

		/**
		 * @brief Указатель на функцию сравнения двух ключей на меньше/равно/больше
		 */
		int (*compare) (const void*, const void*, void*);

		/**
		 * @brief Указатель на функцию генерации ключа из данных буфера
		 */
		void (*init_pattern) (struct vbuf*, int, struct index_node*, void*);

		/**
		 * @brief Буфер для генерации ключа объекта
		 */
		struct index_node node_a;

		/**
		 * @brief Буфер для генерации ключа поиска
		 */
		struct index_node search_pattern;
	}

	/**
	 * @brief Создание класса с заданной конфигурацией
	 *
	 * Эта функция создаёт объект нужного класса (исходя из заданной
	 * конфигурации) и инициализирует его.
	 */
	+(id) new_conf:(const struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc;

	/**
	 * @brief Базовая инициализация индекса
	 */
	-(id) init:(const struct index_conf*)_ic dtor:(const struct dtor_conf*)_dc;

	/**
	 * @name Частичная реализация методов интерфейса BasicIndex
	 */
	/** @{*/
	-(u32) cardinality;
	-(int) eq:(struct tnt_object*)_a :(struct tnt_object*)_b;
	-(void) valid_object:(struct tnt_object*)_obj;
	-(struct tnt_object*) find:(const char*)_key;
	-(u32) size;
	-(const char*) info;
	/** @}*/
@end

static inline bool
index_is_hash (const Index* _idx)
{
	return index_type_is_hash (_idx->conf.type);
}

static inline bool
index_is_tree (const Index* _idx)
{
	return index_type_is_tree (_idx->conf.type);
}

/**
 * @brief Интерфейс резервирования размера хэша
 */
@protocol HashResize
	-(void) resize:(u32)_buckets;
@end

/**
 * @brief Полный интерфейс хэш-индекса
 */
@protocol HashIndex<BasicIndex, HashResize>
	-(struct tnt_object*) get:(u32)_i;
	-(u32) cur_iter;
	-(void) iterator_init_pos:(u32)_i;
@end

/**
 * @brief Базовая реализация хэш-индекса
 */
@interface Hash : Index
	{
		size_t iter;
	}

	-(void) iterator_init;
	-(void) iterator_init_pos:(u32)_pos;
	-(u32) cur_iter;
@end

@interface Int32Hash : Hash<HashIndex>
	{
		struct mh_i32_t* h;
	}
@end

@interface Int64Hash : Hash<HashIndex>
	{
		struct mh_i64_t* h;
	}
@end

@interface GenHash : Hash<HashIndex>
	{
		struct mh_gen_t* h;
	}
@end

@interface PHash : Hash<HashIndex>
	{
		struct ptr_hash* h;
	}
@end

/* must be same as sptree_direction_t */
enum iterator_direction {
	iterator_forward = 1,
	iterator_backward = -1
};

typedef int (*index_cmp_t) (const void*, const void*, void*);

/**
 * @brief Интерфейс итерирования по древовидному индексу
 */
@protocol IterIndex
	-(void) iterator_init_with_direction:(enum iterator_direction)_d;
	-(void) iterator_init_with_key:(struct vbuf*)_key cardinalty:(u32)_c direction:(enum iterator_direction)_d;
	-(void) iterator_init_with_object:(struct tnt_object*)_obj direction:(enum iterator_direction)_d;
	-(void) iterator_init_with_node:(const struct index_node*)_n direction:(enum iterator_direction)_d;

	-(struct tnt_object*) iterator_next_check:(index_cmp_t)_cmp;
	-(index_cmp_t) compare;
@end

/**
 * @brief Функция реагирования на найденные дубликаты
 */
typedef void (*ixsort_on_duplicate) (void*, struct index_node*, struct index_node*, uint32_t);

/**
 * @brief Базовая реализация древовидного индекса
 */
@interface Tree : Index<BasicIndex, IterIndex>
	/**
	 * @brief Отсортировать массив ключей с реагированием на найденные дубликаты
	 *
	 * @return Количество найденных дубликатов если данный индекс является
	 *         уникальным. Если дубликатов нет или в индексе могут храниться
	 *         дубликаты, то возвращается 0
	 */
	-(size_t) sort_nodes:(void*)_nodes count:(size_t)_count onduplicate:(ixsort_on_duplicate)_ondup arg:(void*)_x;

	/**
	 * @brief Загрузить в индекс массив отсортированных ключей
	 */
	-(void) set_sorted_nodes:(void*)_nodes count:(size_t)_count;
@end

@interface SPTree : Tree {
	@public
		struct sptree_t *tree;
		struct sptree_iterator *iterator;
	}
@end

@interface TWLTree : Tree {
	@public
		struct twltree_t tree;
		struct twliterator_t iter;
	}
@end

@interface TWLFastTree : TWLTree
@end

@interface TWLCompactTree : TWLTree
@end

@interface NIHTree : Tree {
	@public
		nihtree_t tree;
		nihtree_conf_t tconf;

		size_t used_bytes;
		uint32_t used_slots;

		struct index_node node_b;

		nihtree_iter_t iter;
		void* __iter_padding[2*6]; /* spare space for iter */
	}

	-(uint32_t) position_with_node:(const struct index_node*)_key;
	-(uint32_t) position_with_object:(struct tnt_object*)_obj;
@end

@interface NIHCompactTree : NIHTree
@end

@interface IndexError : Error
@end

void index_raise_ (const char* _file, int _line, const char* _msg) __attribute__((noreturn)) oct_cold;

#define index_raise(msg) index_raise_(__FILE__, __LINE__, (msg))

/**
 * @name Группа функций сравнения
 */
/** @{*/
/**
 * @name Группа функций сравнения данных в порядке ASC
 *
 * Индекс поля объекта (!), по которому выполняется сортировка, передаётся
 * как @a _x. Однако в данных функциях предполагается, что сравнение
 * выполняется по первому и единственному полю ключа типа, который
 * определяется назначенной функцией сортировки.
 *
 * Для всех функций сравнения гарантируется, что в случае сравнения ключа
 * с объектом ключ будет передаваться как @a _na.
 *
 * @return -1 если @a _na < @a _nb, 0 если @a _na == @a _nb и 1 если @a _na > @a _nb
 */
 /** @}*/
int u32_compare (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i32_compare (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_compare (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i64_compare (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_compare (const struct index_node* _na, const struct index_node* _nb, void* _x);
/** @}*/

/**
 * @name Группа функций сравнения данных в порядке DESC
 *
 * @return -1 если @a _na > @a _nb, 0 если @a _na == @a _nb и 1 если @a _na < @a _nb
 */
 /** @}*/
int u32_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i32_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i64_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_compare_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
/** @}*/

/**
 * @name Группа функций сравнения данных в порядке ASC и DESC с учётом адреса
 *       объекта или cardinality ключа
 *
 * Для данных функций вполне допустимо возвращать 0 для объектов с разными
 * адресами. В этом случае функции начала итерирования будут останавливаться
 * на первом из эквивалентных объектов. Однако это не позволяет по объекту
 * однозначно идентифицировать его в индексе для удаления или изменения,
 * поэтому функции сравнения с учётом адреса всё таки реализованы так, чтобы
 * обеспечить уникальную идентификацию объектов в индексе в случае неуникальных
 * индексов. Таким образом все индексы по факту превращаются в уникальные с
 * неявным добавлением для неуникальных индексов адреса объекта в качестве поля
 * индексации.
 *
 * Сортировка по адресу объекта всегда выполняется в порядке ASC.
 */
 /** @}*/
int u32_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i32_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i64_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_compare_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);

int u32_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i32_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int i64_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_compare_with_addr_desc (const struct index_node* _na, const struct index_node* _nb, void* _x);
/** @*/

/**
 * @name Группа функций проверки на равенство
 *
 * Поскольку при проверке на равенство знак не существеннен, то реализуем и
 * используем один вариант функции сравнения для типов со знаком и типов без
 * знака.
 *
 * @return 1 если _na == _nb и 0 если _na != _nb
 */
 /** @}*/
int u32_eq (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_eq (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_eq (const struct index_node* _na, const struct index_node* _nb, void* _x);

int u32_eq_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int u64_eq_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
int str_eq_with_addr (const struct index_node* _na, const struct index_node* _nb, void* _x);
/** @}*/

/**
 * @name Обобщённые функции сравнения и проверки на равенство
 *
 * В качестве дополнительного параметра передаётся указатель на конфигурацию
 * индекса.
 */
/** @{*/
int gen_compare (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic);
int gen_compare_with_addr (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic);
int gen_eq (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic);
int gen_eq_with_addr (struct index_node* _na, struct index_node* _nb, struct index_conf* _ic);
/** @}*/
/** @}*/

/**
 * @name Конструкторы ключа по заданному значению
 */
/** @{*/
void i32_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
void u32_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
void i64_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
void u64_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
void str_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
void gen_init_pattern (struct vbuf* _key, int _c, struct index_node* _n, void* _x);
/** @}*/

/**
 * @brief Сохранить заданную строку в поле ключа
 */
void set_str_field (union index_field* _f, u32 _len, const u8* _s);

/**
 * @brief Функции задания значения поля из произвольных данных
 */
void gen_set_field (union index_field* _f, enum index_field_type _type, int _len, const void* _data);

/**
 * @brief Функция вычисления хэш-значения для заданного ключа
 */
u64 gen_hash_node (const struct index_node* _n, struct index_conf* _ic);

#endif
