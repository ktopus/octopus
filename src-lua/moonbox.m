/**
 * @file
 * @brief Интеграция LUA для работы в составе модуля Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <math.h>

#include <util.h>
#include <fiber.h>
#include <say.h>
#include <pickle.h>
#include <assoc.h>
#include <net_io.h>
#include <index.h>

#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>

#include <mod/box/op.h>
#include <mod/box/meta_op.h>
#include <mod/box/box.h>
#include <mod/box/src-lua/moonbox.h>

#import <log_io_recovery.h>

#include <third_party/luajit/src/lj_obj.h> /* for LJ_TCDATA */

const int object_space_max_idx = MAX_IDX;

/**
 * @brief Получить заданную таблицу с перехватом исключения
 */
struct object_space*
object_space_l (Box* _box, int _n)
{
	//
	// Проверяем класс переданного объекта, чтобы гарантировать, что это
	// именно Box. На тип можно не обращать внимание, так без проверки
	// это просто указатель на некий класс Objective-C
	//
	if ((id)([_box class]) != [Box class])
		return NULL;

	@try
	{
		return object_space (_box, _n);
	}
	@catch (...)
	{
		return NULL;
	}
}

/**
 * @brief Проверить, находится ли заданный объект состояния на лидере шарда
 */
bool
luaT_box_is_primary (Box* _box)
{
	//
	// Проверяем класс переданного объекта, чтобы гарантировать, что это
	// именно Box. На тип можно не обращать внимание, так без проверки
	// это просто указатель на некий класс Objective-C
	//
	if (!_box || ([_box class] != [Box class]))
		return false;

	return ([_box state] == SHARD_STATE_VALID_D) && ([[_box shard] role] == SHARD_ROLE_LEADER);
}

u8*
luaT_box_shard_alloc ()
{
	return bits_alloc (MAX_SHARDS, NULL);
}

void
luaT_box_shard_set (u8* _shards, int _sid, bool _v)
{
	if ((_sid < 0) || (_sid >= MAX_SHARDS))
		say_error ("%s: sid %d is out of range [0, %d]", __func__, _sid, MAX_SHARDS - 1);
	else
		bits_set (_shards, _sid, _v);
}

int
luaT_box_next_primary_n (int _n, u8* _shards)
{
	//
	// Если _n < 0, то начинаем поиск шарда с нулевого индекса, иначе начинаем
	// поиск со следующего за заданным
	//
	if (++_n < 0)
		_n = 0;

	//
	// Проходим по всем шардам (за это отвечает переменная цикла i), пока не
	// найдём следующий подходящий (включая тот, который был нам передан, если
	// он единственный шард в списке)
	//
	for (u16 i = 0; i < MAX_SHARDS; ++i, ++_n)
	{
		//
		// Замыкаем список шардов в кольцо
		//
		if (_n >= MAX_SHARDS)
			_n = 0;

		//
		// Если задан список шардов и данный шард не входит в него то
		// пропускаем шард даже не проверяя
		//
		if (_shards && !bits_is (_shards, _n))
			continue;

		//
		// Если подходящий шард найден, то возвращаем его идентификатор
		//
		id<Shard> shard = rcvr_shard (_n);
		if (shard && luaT_box_is_primary ([shard executor]))
			return _n;
	}

	//
	// Ни одного подходящего шарда нет
	//
	return -1;
}

const void*
luaT_tuple_field (u32 _bsize, int _cardinality, const void* _data, int _c, const void* _f)
{
	assert (_data);
	assert (_cardinality > 0);

	//
	// Здесь мы проверяем только общие границы _c, так как если задано поле
	// в середине записи, то _c будет откладываться от него и такой случай
	// можно будет проверить только выходом за границы области данных
	//
	if ((_c < 0) || (_c >= _cardinality))
		raise_fmt ("%s: field count %d out of range [0, %d[", __func__, _c, _cardinality);

	//
	// Первое поле
	//
	const void* f = _f;
	if (!f)
		f = _data;

	//
	// Проверяем, что указатель на поле находится в преределах области данных
	//
	if ((f < _data) || (f >= (_data + _bsize)))
		raise_fmt ("%s: field pointer %p out of range [%p, %p[", __func__, f, _data, _data + _bsize);

	//
	// Дальше для безопасности будем использовать буфер
	//
	struct tbuf b = TBUF (_data, _bsize, NULL);
	if (f != _data)
		read_bytes (&b, f - _data);

	//
	// Последовательно идём по всем полям пока не дойдём до поля с заданным
	// индексом начиная от заданного (учитываем что read_field возвращает
	// указатель на поле, которое он прочитал, а не следующее за ним,
	// поэтому используем do ... while, заодно это гарантирует, что нужное
	// поле находится в буфере и имеет корректную длину)
	//
	do
		f = read_field (&b);
	while (_c-- > 0);

	//
	// Возвращаем указатель на найденное поле
	//
	return f;
}

u32
luaT_tuple_field_size (const void* _f)
{
	if (!_f)
		return 0;

	const void* f = _f;
	u32 len = LOAD_VARINT32 (f);
	return (f - _f) + len;
}

u32
luaT_tuple_field_len (const void* _f)
{
	if (!_f)
		return 0;

	return LOAD_VARINT32 (_f);
}

const void*
luaT_tuple_field_data (const void* _f)
{
	if (!_f)
		return NULL;

	u32 len = LOAD_VARINT32 (_f);
	return (len > 0) ? _f : NULL;
}

/**
 * @brief Разместить указатель на объект на стеке LUA
 *
 * Возвращается простой указатель на объект, так как в большинстве случаев
 * он нужен только в пределах транзакции. Если он нужен дольше, то за это
 * отвечает уже тот, кто вызвал операцию (см. dyn_tuple.lua:make_long_living).
 */
static int
push_obj (lua_State* _L, struct tnt_object* _obj)
{
	if (_obj)
	{
		assert ((_obj->type == BOX_TUPLE) || (_obj->type == BOX_SMALL_TUPLE));

		lua_pushlightuserdata (_L, _obj);
		return 1;
	}

	return 0;
}

/**
 * @brief Извлечь из стека LUA указатель на данные и их размер
 */
static inline const char*
luaT_checkdata (lua_State* _L, int _idx, size_t* _len)
{
	char* const* p = lua_topointer (_L, _idx);
	*_len = luaL_checkinteger (_L, _idx + 1);
	return *p;
}

/**
 * @brief LUA box._txn_alloc вторая часть
 */
static int
luaT_box_txn_alloc0 (lua_State* _L)
{
	assert (_L);
	assert (_L != luaO_getrootL ());
	assert (lua_gettop (_L) == 2);
	assert (!fiber_is_sched ());

	//
	// Параметры функции
	//
	u16 sid = (u16)floor (lua_tonumber (_L, 1));
	const char* name = NULL;
	if (!lua_isnil (_L, 2))
		name = lua_tostring (_L, 2);

	//
	// Захватываем разделяемую блокировку шарда. Здесь возможна передача
	// управления другим нитям на ожидании блокировки, если шард заблокирован
	// в исключительном режиме
	//
	rlock (rcvr_lock (sid));
	if (fiber_is_cancelled (fiber))
	{
		say_warn ("box._txn_alloc: can't lock shard %d, cancelled", sid);

		runlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushnil (_L);
		return lua_gettop (_L);
	}

	//
	// Проверяем конфигурацию. Здесь возможна передача управления другим
	// нитям на задержке между проверками подтверждения конфигурации и
	// ожидании блокировки
	//
	if (!rcvr_wait4alter (sid, false))
	{
		say_warn ("box._txn_alloc: shard:%"PRIu16" is not available for txn:%s",
				  sid, name ?: "noname");

		runlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushnil (_L);
		return lua_gettop (_L);
 	}

	//
	// Всё ок, можно начинать транзакцию с разблокировкой шарда по её
	// завершении
	//
	struct box_txn* txn = NULL;
	@try
	{
		txn = box_txn_alloc (sid, name, true);
	}
	@catch (Error* e)
	{
		say_error ("box._txn_alloc: %s", [e reason]);
		[e release];
	}
	@catch (...)
	{
		say_error ("box._txn_alloc: unknown error");
	}

	//
	// Если не удалось создать транзакцию, то разблокируем шард
	//
	if (!txn)
		runlock (rcvr_lock (sid));

	//
	// Возврат результата
	//
	lua_settop (_L, 0);
	if (txn)
		lua_pushlightuserdata (_L, txn);
	else
		lua_pushnil (_L);
	return lua_gettop (_L);
}

/**
 * @brief LUA box._txn_alloc первая часть
 */
static int
luaT_box_txn_alloc (lua_State* _L)
{
	assert (_L);

	//
	// Данная функция не может быть вызвана из корневого LUA-контекста
	//
	if (_L == luaO_getrootL ())
	{
		lua_pushfstring (_L, "box._txn_alloc: can't be called from root LUA");
		lua_error (_L);
	}

	//
	// Данная функция не может быть вызвана из нити основного процесса
	//
	if (fiber_is_sched ())
	{
		lua_pushfstring (_L, "box._txn_alloc: can't be called from sched fiber");
		lua_error (_L);
	}

	//
	// Данная функция может быть вызвана только для нити без ассоциированной
	// транзакции
	//
	if (fiber->txn)
	{
		lua_pushstring (_L, "box._txn_alloc: recursive TXN is not allowed");
		lua_error (_L);
	}

	//
	// Функция вызывается с одним или двумя параметрами
	//
	if ((lua_gettop (_L) != 1) && (lua_gettop (_L) != 2))
	{
		lua_pushliteral (_L, "box._txn_txn_alloc: expect only one or two args");
		lua_error (_L);
	}

	//
	// Первым должен быть идентификатор шарда
	//
	if (!lua_isnumber (_L, 1))
	{
		lua_pushliteral (_L, "box._txn_alloc: first arg must be number of shard");
		lua_error (_L);
	}
	{
		//
		// Проверяем что номер шарда является целым числом
		//
		lua_Number sid = lua_tonumber (_L, 1);
		if (sid != floor (sid))
		{
			lua_pushfstring (_L, "box._txn_alloc: shard number %f must be an integer", sid);
			lua_error (_L);
		}

		//
		// Проверяем идентификатор шарда
		//
		int isid = floor (sid);
		if ((isid < 0) || (isid >= MAX_SHARDS))
		{
			lua_pushfstring (_L, "box._txn_alloc: shard number %d must be in range [0, %d[",
							 isid, MAX_SHARDS);
			lua_error (_L);
		}

		//
		// Проверяем наличие шарда и его тип
		//
		if (!box_getSelfByID (isid, true))
		{
			lua_pushfstring (_L, "box._txn_alloc: none of local shard %d", isid);
			lua_error (_L);
		}
	}

	//
	// Второго параметра может не быть или в нём передаётся имя транзакции
	// или nil
	//
	if (lua_gettop (_L) < 2)
		lua_pushnil (_L);
	if (!lua_isnil (_L, 2) && !lua_isstring (_L, 2))
	{
		lua_pushliteral (_L, "box._txn_alloc: second arg must be a string or nil");
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaT_box_txn_alloc0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief LUA box._submit вторая часть
 */
static int
luaT_box_submit0 (lua_State* _L)
{
	assert (_L);
	assert (_L != luaO_getrootL ());
	assert (!fiber_is_sched ());

	//
	// Транзакция для подтверждения
	//
	struct box_txn* txn = (void*)lua_topointer (_L, 1);

	//
	// Подтверждение транзакции
	//
	int r = box_submit (txn);

	//
	// Замещаем результатом работы функции все параметры,
	// которые были на стеке при вызове lua_yield
	//
	lua_settop (_L, 0);
	lua_pushinteger (_L, r);
	return lua_gettop (_L);
}

/**
 * @brief LUA box._submit первая часть
 */
static int
luaT_box_submit (lua_State* _L)
{
	assert (_L);

	//
	// Данная функция не может быть вызвана из корневого LUA-контекста
	//
	if (_L == luaO_getrootL ())
	{
		lua_pushfstring (_L, "box._submit: can't be called from root LUA");
		lua_error (_L);
	}

	//
	// Данная функция не может быть вызвана из нити основного процесса
	//
	if (fiber_is_sched ())
	{
		lua_pushfstring (_L, "box._submit: can't be called from sched fiber");
		lua_error (_L);
	}

	//
	// Данная функция может быть вызвана только для нити с ассоциированной
	// транзакцией
	//
	if (!fiber->txn)
	{
		lua_pushstring (_L, "box._submit: fiber has no associated TXN");
		lua_error (_L);
	}

	//
	// Функция вызывается с одним параметром
	//
	if (lua_gettop (_L) != 1)
	{
		lua_pushliteral (_L, "box._submit: expect only one arg");
		lua_error (_L);
	}

	//
	// Это должен быть light-указатель на транзакцию
	//
	if (!lua_islightuserdata (_L, 1))
	{
		lua_pushliteral (_L, "box._submit: expect pointer to TXN");
		lua_error (_L);
	}

	//
	// Указатель на транзакцию должен совпадать с текущей активной
	// транзакцией нити
	//
	struct box_txn* txn = (void*)lua_topointer (_L, 1);
	if (!txn)
	{
		lua_pushstring (_L, "box._submit: no TXN given");
		lua_error (_L);
	}
	if (container_of (fiber->txn, struct box_txn, txn) != txn)
	{
		lua_pushfstring (_L, "box._submit: associated TXN (%p) mismatch with TXN (%p)",
							fiber->txn, txn);
		lua_error (_L);
	}
	if (txn->fiber != fiber)
	{
		lua_pushfstring (_L, "box._submit: associated TXN fiber (%p) is not current fiber (%p)",
							txn->fiber, fiber);
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaT_box_submit0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief Основное тело процедуры truncate, вызываемой из LUA-скриптов
 *
 * @return 0 при успешном удалении данных и -1 при невозможности удалить
 *         данные (необходимо смотреть лог для более подробной информации)
 *
 * Повторные проверки требуются так как во время ожидания блокировок может
 * быть изменена конфигурация шарда и его состояние
 */
static int
luaT_box_truncate0 (lua_State* _L)
{
	assert (_L);
	assert (_L != luaO_getrootL ());
	assert (!fiber_is_sched ());

	//
	// Параметры функции
	//
	u16 sid = (u16)floor (lua_tonumber (_L, 1));
	int n   = (int)floor (lua_tonumber (_L, 2));

	//
	// Захватываем исключительную блокировку шарда. Здесь возможна передача
	// управления другим нитям на ожидании блокировки, если шард заблокирован
	//
	wlock (rcvr_lock (sid));
	if (fiber_is_cancelled (fiber))
	{
		say_warn ("box._truncate: can't lock shard %d, cancelled", sid);

		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
	}

	//
	// Проверяем конфигурацию. Здесь возможна передача управления другим
	// нитям на задержке между проверками подтверждения конфигурации и
	// ожидании блокировки
	//
	if (!rcvr_wait4alter (sid, true))
	{
		say_warn ("box._truncate: shard:%"PRIu16" is not available", sid);

		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
 	}

	//
	// Проверяем, что шард с заданным идентификатором существует
	//
	// Проверка должна выполняться после блокировки шарда, чтобы между
	// проверкой и блокировкой он не был создан параллельной командой
	//
	Box* box = NULL;
	if (!(box = box_getSelfByID (sid, true)))
	{
		say_warn ("box._truncate: shard:%"PRIu16" is not exists locally", sid);

		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
 	}

	//
	// Изменять состояние таблицы может только лидер
	//
	if ([[box shard] role] != SHARD_ROLE_LEADER)
	{
		say_warn ("box._truncate: no leader of local shard %d", n);

		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
	}

	//
	// Пакуем параметры команды в буфер
	//
	u32 data[/*n*/sizeof (u32) + /*flags*/sizeof (u32)] = {0};
	struct tbuf buf = TBUF_BUF (data);
	write_u32 (&buf, n);
	write_u32 (&buf, 0);

	//
	// Открываем мета-транзакцию
	//
	assert (box->mtxn.box == NULL);
	box->mtxn.txn.type = BOX_META_OP_TXN_TYPE;
	box->mtxn.op  = TRUNCATE;
	box->mtxn.box = box;

	@try
	{
		//
		// Подготавливаемся к выполнению мета-команды
		//
		// Данные передаём через временный буфер, так как нам потребуется
		// ещё писать данные в журнал
		//
		box_meta_prepare (&box->mtxn, &TBUF_BUFL (buf.ptr, tbuf_len (&buf)), NULL);
		assert ([box opstate] == 0);

		//
		// Записываем изменения в журнал
		//
		if (![[box shard] submit:(box->mtxn.op<<5)|TAG_TYPE_XLOG len:tbuf_len (&buf) data:buf.ptr])
		{
			box_stat_sum (box, SUBMIT_ERROR, 1);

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
		say_error ("box._trnucate: error %s", [e reason]);
		[e release];

		//
		// В случае ошибок на этапе подготовки выполнения мета-команды
		// откатываем её
		//
		box_meta_rollback (&box->mtxn);

		//
		// Возвращаем ошибку выполнения команды
		//
		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
	}
	@catch (...)
	{
		//
		// Выводим ошибку в лог
		//
		say_error ("box._truncate: unknown error");

		//
		// В случае ошибок на этапе подготовки выполнения мета-команды
		// откатываем её
		//
		box_meta_rollback (&box->mtxn);

		//
		// Возвращаем ошибку выполнения команды
		//
		wunlock (rcvr_lock (sid));
		lua_settop (_L, 0);
		lua_pushinteger (_L, -1);
		return lua_gettop (_L);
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
		panic_exc_fmt (e, "can't handle exception after WAL write: %s", [e reason]);
	}
	@catch (...)
	{
		panic ("can't handle unknown exception after WAL write");
	}

	//
	// Всё в порядке
	//
	wunlock (rcvr_lock (sid));
	lua_settop (_L, 0);
	lua_pushinteger (_L, 0);
	return lua_gettop (_L);
}

/**
 * @brief Удалить все данные из заданной таблицы заданного шарда
 *
 * В качестве параметров функции должны задаваться идентификатор шарда и
 * номер таблицы.
 */
static int
luaT_box_truncate (lua_State* _L)
{
	assert (_L);

	//
	// Удаление данных с помощью данной процедуры нельзя сделать в рамках
	// транзакции ни запускаемой при обработке iproto-запросов ни отдельно
	// из LUA-скрипта, так как в этом случае шард уже заблокирован в RLOCK
	// режиме, а данная процедура требует WLOCK уровня блокировки
	//
	if (fiber->txn)
	{
		lua_pushstring (_L, "box._truncate: can't truncate object space inside "
							"transaction, use admin interface or TRUNCATE iproto "
							"command");
		lua_error (_L);
	}

	//
	// Данная функция не может быть вызвана из корневого LUA-контекста,
	// так как возможно ей придётся ожидать пока сможет захватить шард
	// в исключительном режиме
	//
	if (_L == luaO_getrootL ())
	{
		lua_pushfstring (_L, "box._truncate: can't be called from root LUA");
		lua_error (_L);
	}

	//
	// Данная функция не может быть вызвана из нити основного процесса,
	// так как ей нужно будет отдавать управление
	//
	if (fiber_is_sched ())
	{
		lua_pushfstring (_L, "box._truncate: can't be called from sched fiber");
		lua_error (_L);
	}

	//
	// Функция вызывается с двумя параметрами
	//
	if (lua_gettop (_L) != 2)
	{
		lua_pushliteral (_L, "box._truncate: expect exactly two args");
		lua_error (_L);
	}

	//
	// Первым параметром должен быть идентификатор шарда
	//
	if (!lua_isnumber (_L, 1))
	{
		lua_pushliteral (_L, "box._truncate: expect number of shard");
		lua_error (_L);
	}

	Box* box = NULL;
	{
		//
		// Проверяем что номер шарда является целым числом
		//
		lua_Number sid = lua_tonumber (_L, 1);
		if (sid != floor (sid))
		{
			lua_pushfstring (_L, "box._truncate: shard number %f must be an integer", sid);
			lua_error (_L);
		}

		//
		// Проверяем идентификатор шарда
		//
		int isid = floor (sid);
		if ((isid < 0) || (isid >= MAX_SHARDS))
		{
			lua_pushfstring (_L, "box._truncate: shard number %d must be in range [0, %d]",
							 isid, MAX_SHARDS - 1);
			lua_error (_L);
		}

		//
		// Проверяем наличие шарда и его тип
		//
		if (!(box = box_getSelfByID (isid, true)))
		{
			lua_pushfstring (_L, "box._truncate: shard %d is not exists locally", isid);
			lua_error (_L);
		}

		//
		// Изменять состояние может только лидер
		//
		if ([[box shard] role] != SHARD_ROLE_LEADER)
		{
			lua_pushfstring (_L, "box._truncate: no leader of local shard %d", isid);
			lua_error (_L);
		}
	}

	//
	// Вторым параметром должен быть идентификатор таблицы
	//
	if (!lua_isnumber (_L, 2))
	{
		lua_pushliteral (_L, "box._truncate: expect number of object space");
		lua_error (_L);
	}
	{
		//
		// Проверяем что номер таблицы является целым числом
		//
		lua_Number n = lua_tonumber (_L, 2);
		if (n != floor (n))
		{
			lua_pushfstring (_L, "box._truncate: object space number %f must be an integer", n);
			lua_error (_L);
		}

		//
		// Проверяем идентификатор таблицы
		//
		int in = floor (n);
		if ((in < 0) || (in >= OBJECT_SPACE_MAX))
		{
			lua_pushfstring (_L, "box._truncate: object space number %d must be in range [0, %d]",
							 in, OBJECT_SPACE_MAX - 1);
			lua_error (_L);
		}

		//
		// Проверяем наличие таблицы
		//
		if (!box->object_space_registry[in])
		{
			lua_pushfstring (_L, "box._truncate: object space %d in shard %d is not exists",
							 in, [[box shard] id]);
			lua_error (_L);
		}
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaT_box_truncate0;
	return lua_yield (_L, lua_gettop (_L));
}

/**
 * @brief Точка входа из LUA-скриптов для изменения данных
 *
 * Добавляет заданную операцию в транзакцию, связанную с данной нитью
 * обработки LUA-скрипта.
 *
 * Требуется, чтобы операции одной транзакции шли последовательно и не
 * перемешивались с операциями других транзакций. Это гарантируется
 * реализацией функций передачи управления из LUA-скриптов fiber.yield
 * и fiber.sleep (см. octopus_lua.m).
 */
static int
luaT_box_dispatch (lua_State* _L)
{
	//
	// Модификации доступны только в рамках транзакции
	//
	if (!fiber->txn)
	{
		lua_pushstring (_L, "LUA has no associated transaction");
		lua_error (_L);
	}

	//
	// Транзакция должна быть нужного типа
	//
	if (fiber->txn->type != BOX_OP_TXN_TYPE)
	{
		lua_pushfstring (_L, "LUA associate with wrong transaction type %"PRIu32, fiber->txn->type);
		lua_error (_L);
	}

	//
	// Код операции размещён в первом параметре функции
	//
	int op = luaL_checkinteger (_L, 1);

	//
	// В следующих одном или двух параметрах размещены данные операции
	//
	const char* req = NULL;
	size_t len = 0;
	if (lua_type (_L, 2) == ~LJ_TCDATA)
		req = luaT_checkdata (_L, 2, &len);
	else
		req = luaL_checklstring (_L, 2, &len);

	@try
	{
		//
		// Выполняем операцию без фиксации тразакции
		//
		struct box_op* bop = box_prepare (container_of (fiber->txn, struct box_txn, txn), op, req, len);

		//
		// Результат выполнения операции в зависимости от запроса на возврат
		// данных от вызывающего LUA-скрипта
		//
		return (bop->flags&BOX_RETURN_TUPLE) ? push_obj (_L, bop->ret_obj) : 0;
	}
	@catch (IProtoError* e)
	{
		lua_pushfstring (_L, "code:%d reason:%s", [e code], [e reason]);
		[e release];
		lua_error (_L);
	}
	@catch (Error* e)
	{
		lua_pushstring (_L, [e reason]);
		[e release];
		lua_error (_L);
	}

	return 0;
}

void
luaT_box_init ()
{
	lua_State* rootL = luaO_getrootL ();

	//
	// Функции для выполнения модификации данных в рамках текущей
	// транзакции
	//
	static const struct luaL_Reg lib [] =
		{
			{"_txn_alloc", luaT_box_txn_alloc},
			{"_submit"   , luaT_box_submit   },
			{"_truncate" , luaT_box_truncate },
			{"_dispatch" , luaT_box_dispatch },
			{NULL, NULL}
		};
	luaL_register (rootL, "box.lib", lib);
	lua_pop (rootL, 1);

	//
	// Добавляем дополнительный путь поиска LUA модулей к переменной
	// package.path
	//
	lua_getglobal (rootL, "package");
	lua_getfield (rootL, -1, "path");
	lua_pushliteral (rootL, ";mod/box/src-lua/?.lua");
	lua_concat (rootL, 2);
	lua_setfield (rootL, -2, "path");
	lua_pop (rootL, 1);

	//
	// Запускаем вкомпилированный в Box LUA-скрипт box_prelude.lua
	//
	luaO_require_or_panic ("box_prelude", true, NULL);

	//
	// Если есть то запускаем дополнительный LUA-скрипт box_init.lua,
	// который позволяет администраторам загрузить и запустить всё,
	// что требует дополнительного функционала модуля Box
	//
	luaO_require_or_panic ("box_init", false, NULL);
}

/**
 * @brief Восстановление стека виртуальной LUA-машины в заданное значение
 */
static void
restore_top (int* _top)
{
	lua_settop (luaO_getrootL (), *_top);
}

/**
 * @brief Разместить на стеке виртуальной LUA-машины следующий аргумент
 *        LUA-скрипта, прочитанный из буфера
 */
static void
read_push_field (lua_State* _L, struct tbuf* _buf)
{
	//
	// Запоминаем начальное положение указателя на данные в буфере для
	// восстановления в случае ошибки
	//
	void* p = _buf->ptr;
	@try
	{
		//
		// Читаем размер поля
		//
		u32 data_len = read_varint32 (_buf);

		//
		// Помещаем указатель на аргумент вызова LUA-функции на стек виртуальной
		// LUA-машины
		//
		// Хотя все данные помещаются в виде "строк" на самом деле они могут
		// представлять собой любые бинарные данные в зависимости от того, как
		// договорились между собой разработчик LUA-функции и её пользователь.
		// Поскольку в LUA строка представляет собой произвольный набор байт
		// вместе с их количеством туда можно запихнуть что угодно
		//
		// Единственное надо учитывать, что никаких преобразований данных при
		// этом не делается и при передаче чисел, если нужна независимость от
		// архитектуры, то нужно что-то придумывать и со стороны клиента и со
		// стороны разработчика LUA-функции
		//
		lua_pushlstring (_L, read_bytes (_buf, data_len), data_len);
	}
	@catch (...)
	{
		//
		// Возвращаем буфер в начальное состояние
		//
		_buf->ptr = p;

		//
		// ... и пробрасываем исключение дальше
		//
		@throw;
	}
}

void
box_dispatch_lua (struct net_wbuf* _wbuf, const struct iproto* _req)
{
	assert (!fiber->L);
	assert (fiber->txn);
	assert (fiber->txn->type == BOX_OP_TXN_TYPE);
	assert (_wbuf);
	assert (_req);

	struct tbuf data = TBUF (_req->data, _req->data_len, NULL);

	//
	// Игнорируем флаги
	//
	(void)read_u32 (&data);

	//
	// Длина имени функции LUA
	//
	u32 flen = read_varint32 (&data);
	//
	// Имя lua-скрипта
	//
	const char* fname = read_bytes (&data, flen);
	//
	// Число аргументов lua-скрипта
	//
	u32 nargs = read_u32 (&data);

	//
	// LUA функцию вызываем в блоке, расположенном до перехода в режим ожидания
	// сохранения результата транзакции на диске, чтобы восстановление стека LUA
	// было сделано сразу по завершении выполнения LUA-кода или возникновения
	// ошибки. Иначе параллельно выполняющиеся запросы поломают стек виртуальной
	// машины LUA
	//
	{
		//
		// Текущий контекст для запуска функции LUA (это всегда корневой
		// контекст, так как обработчики запросов не имеют связанных с ними
		// LUA нитей). Вызов всегда делается через lua_pcall
		//
		lua_State* L = luaO_getrootL ();

		//
		// Запоминаем текущее положение стека виртуальной машины LUA
		//
		// С помощью специального атрибута устанавливаем функцию восстановления
		// стека виртуальной машины LUA в запомненное значение при любом выходе
		// из данного блока (таким образом в каком бы состоянии не оказался
		// стек он всегда будет возвращен в начальное состояние и не будет
		// утечек памяти стека)
		//
		int __attribute__((cleanup(restore_top))) top_to_restore = lua_gettop (L);

		//
		// На вершину стека помещаем функцию трассировки
		//
		luaO_pushtraceback (L);

		//
		// Текущее положение стека с учётом помещённой на него функции
		// трассировки, чтобы в последствии проверить возвращённый
		// результат
		//
		int top = lua_gettop (L);

		//
		// При первом вызове кэшируем идентификатор функции-обёртки, через
		// которую запускаем функции LUA
		//
		static int g_box_entry_i = -1;
		if (g_box_entry_i < 0)
		{
			luaO_getglobal (L, "__M_box", "__entry__");
			g_box_entry_i = luaL_ref (L, LUA_REGISTRYINDEX);
		}

		//
		// Настраиваем вызов функции-обёртки LUA с передачей ей в качестве
		// параметров имени запускаемой функции LUA, буфера для записи
		// результата и запроса
		//
		lua_rawgeti (L, LUA_REGISTRYINDEX, g_box_entry_i);
		lua_pushlstring (L, fname, flen);
		lua_pushlightuserdata (L, _wbuf);
		lua_pushlightuserdata (L, (void*)_req);

		//
		// Проверяем возможность размещения на стеке переданного в запросе
		// числа аргументов lua-скрипта
		//
		if (!lua_checkstack (L, nargs))
			iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS, "too many args (%"PRIu32") "
													   "to exec: %.*s",
							  nargs, flen, fname);
		//
		// Размещаем аргументы lua-скрипта на стеке виртуальной машины
		//
		for (int i = 0; i < nargs; ++i)
			read_push_field (L, &data);

		//
		// Запускаем lua-скрипт через обёртку box.entry. При ошибке на
		// стеке будет размещено её текстовое описание
		//
		if (lua_pcall (L, 3 + nargs, LUA_MULTRET, top) != 0)
			@throw luaO_exc (L);

		//
		// Новое положение стека
		//
		int newtop = lua_gettop (L);
		//
		// Если положение стека изменилось, значит были возвращены какие-то
		// данные, которые надо передать клиенту иначе ответ уже полностью
		// сформирован в буфере и больше ничего делать не надо
		//
		if (newtop != top)
		{
			//
			// Из lua-скрипта можно вернуть либо три параметра (имя функции
			// упаковки результата в выходной буфер (1), код ответа (2) и
			// собственно результат (3)), либо два параметра (имя функции
			// упаковки результата в выходной буфер (1), код ответа (2) и
			// пустой результат). Во втором случае ничего делать не надо
			// кроме формирования заголовка ответа с соответствующим кодом
			//
			if ((newtop != (top + 3)) && (newtop != (top + 2)))
				iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "unexpected number of results "
														  "for wrapped %.*s",
								  flen, fname);

			//
			// Формируем во временном буфере ответ клиенту с кодом ответа,
			// который вернул lua-скрипт
			//
			struct iproto_retcode* reply = iproto_reply (_wbuf, _req, lua_tointeger (L, top + 2));
			//
			// Если в качестве результата была возвращена функция упаковки
			// результата в буфер и результаты вызова lua-скрипта (иначе
			// результаты не нужны, достаточно кода ответа)
			//
			if ((newtop == (top + 3)) && !lua_isnil (L, top + 3))
			{
				//
				// Удаляем со стека код ответа, он уже использован, а функция
				// упаковки результата в буфер ожидает только самого результата
				// как первого параметра и второго --- указателя на буфер, в
				// который нужно упаковать результат
				//
				lua_remove (L, top + 2);
				//
				// Добавляем на стек указатель на временный буфер для упаковки
				// результата
				//
				lua_pushlightuserdata (L, _wbuf);
				//
				// Вызываем функцию упаковки результата в буфер. При ошибке
				// выбрасываем исключение с описанием ошибки, которое сохранёно
				// на стеке
				//
				if (lua_pcall (L, 2, 0, top))
					iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%.*s error:%s",
									  flen, fname, lua_tostring (L, -1));
			}

			//
			// Пересчитываем параметры ответа
			//
			iproto_fixup (_wbuf, (struct iproto*)reply);
		}
	}

	//
	// Пытаемся сохранить изменения, сделанные lua-скриптом в журнале. В
	// этой точке управление может быть передано другим нитям и могут быть
	// запущены параллельные транзакции
	//
	if (box_submit (container_of (fiber->txn, struct box_txn, txn)) < 0)
		iproto_raise_fmt (ERR_CODE_UNKNOWN_ERROR, "%.*s error:unable write wal row",
						  flen, fname);
}

register_source ()
