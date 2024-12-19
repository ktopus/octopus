/**
 * @file
 * @brief Реализация выполнения операций над данными
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __BOX_OP_H
#define __BOX_OP_H

#import <third_party/queue.h>

#import <iproto.h>

#import <mod/box/common.h>
#import <mod/box/tuple.h>
#import <mod/box/box.h>

/**
 * @name Дополнительные флаги операций
 */
/** @{*/
/**
 * @brief Запрошен возврат записи, которая является результатом операции
 */
#define BOX_RETURN_TUPLE 1

/**
 * @brief Запрошено добавления записи
 *
 * В случае существования предыдущей версии записи детектируется ошибка.
 */
#define BOX_ADD 2

/**
 * @brief Запрошена замена записи
 *
 * В случае отсутствия предыдущей версии записи детектируется ошибка.
 */
#define BOX_REPLACE 4
/** @}*/

/**
 * @brief Режимы работы транзакций
 */
enum txn_mode
{
	/**
	 * @brief Транзакция, которая допускает только чтение данных
	 */
	RO,

	/**
	 * @brief Транзакция, которая допускает и чтение и модификацию данные
	 */
	RW
};

/**
 * @brief Режим работы транзакции
 */
extern enum txn_mode mode;

/**
 * @brief Состояние транзакции
 */
enum txn_state
{
	/**
	 * @brief Неопределённое состояние транзакции
	 *
	 * Новая транзакция находится в этом состоянии, пока не будет
	 * подтверждена или отменена.
	 */
	UNDECIDED,

	/**
	 * @brief Транзакция подтверждена
	 */
	COMMIT,

	/**
	 * @brief Транзакция отменена
	 */
	ROLLBACK
};

/**
 * @brief Транзакция
 */
struct box_txn
{
	/**
	 * @brief Модуль, в котором выполняется транзакция
	 */
	Box* box;

	/**
	 * @brief Текущий режим транзакции
	 */
	enum txn_mode mode;

	/**
	 * @brief Текущее состояние транзакции
	 */
	enum txn_state state;

	/**
	 * @brief Число просмотренных в рамках транзакции неподтверждённых
	 *        объектов
	 */
	u32 read_uncommitted;

	/**
	 * @brief Число изменённых транзакцией объектов
	 */
	u32 obj_affected;

	/**
	 * @brief Результат записи транзакции в журнал (-1 в случае неудачи
	 *        или 1 в случае успеха)
	 */
	int submit;

	/**
	 * @brief Идентификатор транзакции
	 */
	int id;

	/**
	 * @brief Нить, в рамках которой выполняется транзакция
	 */
	struct Fiber* fiber;

	/**
	 * @brief Имя транзакции
	 */
	const char* name;

	/**
	 * @brief Длина имени транзакции
	 */
	size_t namelen;

	/**
	 * @brief Время запуска транзакции
	 */
	ev_tstamp start;

	/**
	 * @brief Идентификатор шарда
	 *
	 * Используем, чтобы не дёргать виртуальные функции для доступа к шарду,
	 * а затем его идентификатору.
	 */
	u16 sid;

	/**
	 * @brief Нужно ли выполнять блокировку/разблокировку шарда
	 *
	 * Используется для синхронизации доступа к шарду при явном создании
	 * транзакций в рамках LUA-скриптов.
	 */
	bool rlock;

	/**
	 * @brief Список операций, выполненных в рамках данной транзакции
	 */
	TAILQ_HEAD(box_ops, box_op) ops;
};

/**
 * @brief Операция над данными
 */
struct box_op
{
	/**
	 * @brief Код операции
	 */
	u16 op;

	/**
	 * @brief Флаги операции
	 */
	u32 flags;

	/**
	 * @brief Таблица, к записи которой применена операция
	 */
	struct object_space *object_space;

	/**
	 * @brief Версия объекта до выполнения операции
	 */
	struct tnt_object* old_obj;

	/**
	 * @brief Версия объекта после выполнения операции
	 */
	struct tnt_object* obj;

	/**
	 * @brief Результат операции
	 *
	 * Может быть указателем либо на old_obj либо obj.
	 */
	struct tnt_object* ret_obj;

	/**
	 * @brief Список версий объекта в каждом из индексов, которые были
	 *        изменены операцией
	 *
	 * Связь box_phi_cell выполняется по полю box_phi_cell::bop_link.
	 * Всеми box_phi_cell в этом списке владеет сама операция. При этом
	 * box_phi_cell одновременно добавлены в списки версий объекта
	 * box_phi, которые замещают объект в каждом изменённом индексе.
	 * Списки версий box_phi_cell'ами не владеют.
	 */
	struct phi_cells cells;

	/**
	 * @brief Количество объектов операции
	 *
	 * Если это операция добавления записи, то 1, если замены, то 2, если
	 * удаления, то 1.
	 */
	u32 obj_affected;

	/**
	 * @brief Структура для связывания операций в список операций, выполненных
	 *        одной транзакцией
	 */
	TAILQ_ENTRY(box_op) link;

	/**
	 * @brief Указатель на транзакцию, в рамках которой выполнена операция
	 */
	struct box_txn* txn;

	/**
	 * @brief Размер данных операции
	 */
	int data_len;

	/**
	 * @brief Начало блока данных операции
	 */
	char data[];
};

/**
 * @brief Создание транзакции
 *
 * Используется в lua-функциях, поэтому сделано открытым объявлением. Так же
 * из-за использования в lua-функциях не выбрасывает исключение, а в случае
 * невозможности запустить транзакцию возвращает NULL.
 *
 * Параметр @a _rlock указывает была ли уже выполнена блокировка шарда и
 * нужно ли её освобождать при завершении транзакции. false, если блокировка
 * была выполнена ранее и true, если требуется заблокировать шард при создании
 * транзакции и разблокировать при её завершении.
 */
struct box_txn* box_txn_alloc (u16 _sid, const char* _name, bool _rlock);

/**
 * @brief Выполнение операции модификации данных
 */
struct box_op* box_prepare (struct box_txn* _txn, int _op, const void* _data, u32 _len);

/**
 * @brief Запись транзакции в журнал
 *
 * @return 0, если данных для записи в журнал нет, -1 в случае ошибки и
 *         1, если данные успешно сохранены (все данные сохраняются всегда
 *         в виде единственной записи в журнал, поэтому результат 0 или 1
 *         можно рассматривать как количество сохранённых записей в журнале).
 */
int box_submit (struct box_txn* _txn) __attribute__ ((warn_unused_result));

/**
 * @brief Зафиксировать транзакцию
 */
void box_commit (struct box_txn* _txn);

/**
 * @brief Откатить транзакцию
 */
void box_rollback (struct box_txn* _txn);

/**
 * @brief Выполнение операции добавления/замены записи
 */
void prepare_replace (struct box_op* _bop, size_t _cardinality, const void* _data, u32 _len);

#if CFG_lua_path || CFG_caml_path
/**
 * @brief Обработка вызова процедур Ocaml и/или LUA
 */
void box_proc_cb (struct netmsg_head* _wbuf, struct iproto* _request);
#endif

/**
 * @brief Обработчик команд модификации данных базы
 */
void box_cb (struct netmsg_head* _wbuf, struct iproto* _request);

/**
 * @brief Обработчик выборок данных из базы
 */
void box_select_cb (struct netmsg_head* _wbuf, struct iproto* _request);

#endif // __BOX_OP_H
