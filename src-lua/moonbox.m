/**
 * @file
 * @brief Интеграция LUA для работы в составе модуля Box
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <fiber.h>
#import <say.h>
#import <pickle.h>
#import <assoc.h>
#import <net_io.h>
#import <index.h>

#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>

#import <mod/box/op.h>
#import <mod/box/box.h>
#import <mod/box/src-lua/moonbox.h>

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
	@catch (Error* e)
	{
		return NULL;
	}
}

/**
 * @brief Следующий за заданным (по увеличению значения идентификатора) шард
 *        типа Box, для которого данный инстанс является лидером
 */
int
shard_box_next_primary_n (int _n)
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
		// Если подходящий шард найден, то возвращаем его идентификатор
		//
		id<Shard> shard = rcvr_shard (_n);
		if (shard && [shard executor] && ([(id)([shard executor]) class] == [Box class]) &&
				([[shard executor] state] == SHARD_STATE_VALID_D) && ([shard role] == SHARD_ROLE_LEADER))
			return _n;
	}

	//
	// Ни одного подходящего шарда в списке нет (список пуст)
	//
	return -1;
}

/**
 * @brief Проверить, находится ли заданный объект состояния на лидере шарда
 */
bool
box_is_primary (Box* _box)
{
	//
	// Проверяем класс переданного объекта, чтобы гарантировать, что это
	// именно Box. На тип можно не обращать внимание, так без проверки
	// это просто указатель на некий класс Objective-C
	//
	if ((id)([_box class]) != [Box class])
		return false;

	return [[_box shard] role] == SHARD_ROLE_LEADER;
}

/**
 * @brief Закешировать длины и позиции полей записи в памяти нити
 */
u32*
box_tuple_cache_update (int _cardinality, const unsigned char* _data)
{
	u32* cache = palloc (fiber->pool, 2*_cardinality*sizeof (u32));

	const unsigned char* field = _data;
	for (int i = 0; i < _cardinality; ++i)
	{
		u32 len = LOAD_VARINT32 (field);

		cache[i*2]     = len;
		cache[i*2 + 1] = field - _data;

		field = field + len;
	}

	return cache;
}

/**
 * @brief Создать копию объекта в пуле памяти нити
 */
struct tnt_object*
box_small_tuple_palloc_clone (struct tnt_object* _obj)
{
	assert (_obj->type == BOX_SMALL_TUPLE);

	int osize = sizeof (struct tnt_object) + sizeof (struct box_small_tuple) + tuple_bsize (_obj);
	struct tnt_object *copy = palloc (fiber->pool, osize);
	return memcpy (copy, _obj, osize);
}

/**
 * @brief Разместить копию объекта на стеке LUA
 */
static int
push_obj (lua_State* _L, struct tnt_object* _obj)
{
	if (_obj)
	{
		switch (_obj->type)
		{
			case BOX_TUPLE:
				object_incr_ref_autorelease (_obj);
				lua_pushlightuserdata (_L, _obj);
				return 1;

			case BOX_SMALL_TUPLE:
				_obj = box_small_tuple_palloc_clone (_obj);
				lua_pushlightuserdata (_L, _obj);
				return 1;

			default:
				assert (false && "unexpected tuple type");
				break;
		}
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
 * @brief LUA box._submit вторая часть
 */
static int
luaT_box_submit0 (lua_State* _L)
{
	assert (_L);
	assert (_L != luaO_getrootL ());
	assert (fiber != sched);

	//
	// Транзакция для подтверждения
	//
	struct box_txn* const* txn = lua_topointer (_L, 1);

	//
	// Подтверждение транзакции
	//
	int r = box_submit (*txn);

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
	if (fiber == sched)
	{
		lua_pushfstring (_L, "box._submit: can't be called sched fiber");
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
	// Должен быть передан указатель на транзакцию и он должен совпадать
	// с текущей активной транзакцией нити
	//
	// Учитываем то, что в самой переменной, указатель на которую мы здесь
	// получаем хранится не указатель на транзакцию, а указатель на то место,
	// где хранится указатель на транзакцию
	//
	struct box_txn* const* txn = lua_topointer (_L, 1);
	if (!txn || !*txn)
	{
		lua_pushstring (_L, "box._submit: has no TXN");
		lua_error (_L);
	}
	if (fiber->txn != *txn)
	{
		lua_pushfstring (_L, "box._submit: associated TXN (%p) mismatch with TXN (%p)",
							fiber->txn, *txn);
		lua_error (_L);
	}
	if ((*txn)->fiber != fiber)
	{
		lua_pushfstring (_L, "box._submit: associated TXN fiber (%p) is not current fiber (%p)",
							(*txn)->fiber, fiber);
		lua_error (_L);
	}

	//
	// Передаём управление второй части функции
	//
	fiber->Lyield = luaT_box_submit0;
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
		return 0;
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
		struct box_op* bop = box_prepare (fiber->txn, op, req, len);

		//
		// Результат выполнения операции в зависимости от запроса на возврат
		// данных от вызывающего LUA-скрипта
		//
		return (bop->flags&BOX_RETURN_TUPLE) ? push_obj (_L, bop->ret_obj) : 0;
	}
	@catch (Error* e)
	{
		if ([e respondsTo:@selector (code)])
			lua_pushfstring (_L, "code:%d reason:%s", [(id)e code], e->reason);
		else
			lua_pushstring (_L, e->reason);

		[e release];
		lua_error (_L);
	}

	return 0;
}

void
luaT_box_openlib (lua_State* _L)
{
	//
	// Функция для выполнения модификации данных в рамках текущей транзакции
	//
	static const struct luaL_Reg lib [] =
		{
			{"_submit"  , luaT_box_submit  },
			{"_dispatch", luaT_box_dispatch},
			{NULL, NULL}
		};

	luaL_register (_L, "box.lib", lib);
	lua_pop (_L, 1);

	lua_getglobal (_L, "package");
	lua_getfield (_L, -1, "path");
	lua_pushliteral (_L, ";mod/box/src-lua/?.lua");
	lua_concat (_L, 2);
	lua_setfield (_L, -2, "path");
	lua_pop (_L, 1);

	luaO_pushtraceback (_L);
	lua_getglobal (_L, "require");
	lua_pushliteral (_L, "box_prelude");
	if (lua_pcall (_L, 1, 0, -3) != 0)
		panic ("%s: %s", __func__, lua_tostring(_L, -1));
	lua_pop (_L, 1);
}

/**
 * @brief Восстановление стека виртуальной LUA-машины в заданное значение
 */
static void
restore_top (int* _top)
{
	lua_settop (luaO_getL (), *_top);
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
box_dispatch_lua (struct netmsg_head* _wbuf, struct iproto* _req)
{
	WITH_AUTORELEASE;

	struct tbuf data = TBUF (_req->data, _req->data_len, fiber->pool);

	//
	// Игнорируем флаги
	//
	(void)read_u32 (&data);

	//
	// Длина имени lua-скрипта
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
	// Инициализируем временный буфер, который будет использоваться для
	// формирования результата работы lua-скрипта с тем же контекстом
	// памяти, что и буфер, в который затем будет перенесено содержание
	// временного буфера для отправки клиенту
	//
	// Отдельный буфер нужен, чтобы можно было сформировать результат не
	// трогая буфер для отправки ответов клиенту. Это позволяет сначала
	// выполнить lua-скрипт и сформировать ответ клиенту, а уже потом
	// попытаться сохранить запись в журнале. При сбое lua-скрипта или
	// записи в журнал буфер будет выброшен и клиенту будет отправлено
	// сообщение об ошибке с использованием общего механизма исключений
	//
	struct netmsg_head wbuf;
	netmsg_head_init (&wbuf, _wbuf->ctx);

	//
	// Весь код выполняем в блоке try, чтобы корректно очистить wbuf при
	// выбросе исключения
	//
	@try
	{
		//
		// Выполняем вызов процедуры LUA в отдельном блоке, чтобы корректно
		// восстановился стек после её вызова и упаковки результата в буфер
		//
		{
			//
			// Текущий контекст запуска LUA-функции (это всегда корневой
			// контекст, так как обработчики запросов не связаны с
			// LUA-потоками)
			//
			lua_State* L = luaO_getL ();

			//
			// Запоминаем текущее положение стека виртуальной lua-машины
			//
			// С помощью специального атрибута устанавливаем функцию восстановления
			// стека виртуальной LUA-машины в запомненное значение при любом выходе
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
			// трассировки
			//
			int top = lua_gettop (L);

			//
			// При первом вызове кэшируем идентификатор функции-обёртки для запуска
			// lua-скриптов
			//
			static int g_box_entry_i = 0;
			if (g_box_entry_i == 0)
			{
				lua_getglobal (L, "box");
				lua_getfield (L, -1, "entry");
				lua_remove (L, -2);

				g_box_entry_i = luaL_ref (L, LUA_REGISTRYINDEX);
			}

			//
			// Настраиваем вызов функции запуска lua-скриптов с передачей ей в
			// качестве параметров имени запускаемого lua-скрипта и параметров
			// запроса и временного буфера для формирования ответа/результата
			//
			lua_rawgeti (L, LUA_REGISTRYINDEX, g_box_entry_i);
			lua_pushlstring (L, fname, flen);
			lua_pushlightuserdata (L, &wbuf);
			lua_pushlightuserdata (L, _req);

			//
			// Проверяем возможность размещения на стеке переданного в запросе
			// числа аргументов lua-скрипта
			//
			if (!lua_checkstack (L, nargs))
				iproto_raise (ERR_CODE_ILLEGAL_PARAMS, "too many args to exec_lua");
			//
			// Размещаем аргументы lua-скрипта на стеке виртуальной машины
			//
			for (int i = 0; i < nargs; ++i)
				read_push_field (L, &data);

			//
			// Запускаем lua-скрипт через обёртку box.entry. При ошибке на стеке
			// будет размещено её текстовое описание
			//
			// FIXME: switch to native exceptions?
			//
			if (lua_pcall (L, 3 + nargs, LUA_MULTRET, top))
			{
				//
				// Если описание ошибки не содержит кода, то по умолчанию используем
				// код неверных параметров
				//
				int code = ERR_CODE_ILLEGAL_PARAMS;

				//
				// Извлекаем со стека описание ошибки
				//
				const char* reason = lua_tostring (L, -1);

				//
				// Если описание ошибки содержит её код и описание, то извлекаем их
				// из строки
				//
				if (strncmp (reason, "code:", 5) == 0)
				{
					char* r = strchr (reason, 'r');
					if (r && strncmp (r, "reason:", 7) == 0)
					{
						code = atoi (reason + 5);
						reason = r + 7;
					}
				}

				//
				// Преобразуем ошибку в исключение
				//
				iproto_raise (code, reason);
			}

			//
			// Новое положение стека
			//
			int newtop = lua_gettop (L);
			//
			// Если положение стека изменилось, значит были возвращены какие-то
			// данные, которые надо передать клиенту иначе ответ уже полностью
			// сформирован во временном буфере и больше ничего делать не надо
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
					iproto_raise_fmt (ERR_CODE_ILLEGAL_PARAMS,
									  "illegal return from wrapped lua script '%.*s'",
									  flen, fname);

				//
				// Формируем во временном буфере ответ клиенту с кодом ответа,
				// который вернул lua-скрипт
				//
				struct iproto_retcode* reply = iproto_reply (&wbuf, _req, lua_tointeger (L, top + 2));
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
					lua_pushlightuserdata (L, &wbuf);

					//
					// Вызываем функцию упаковки результата в буфер. При ошибке
					// выбрасываем исключение с описанием ошибки, которое сохранёно
					// на стеке
					//
					if (lua_pcall (L, 2, 0, top))
						iproto_raise (ERR_CODE_ILLEGAL_PARAMS, lua_tostring (L, -1));
				}

				//
				// Пересчитываем параметры ответа
				//
				iproto_reply_fixup (&wbuf, reply);
			}
		}

		//
		// Пытаемся сохранить изменения, сделанные lua-скриптом в журнале. В
		// этой точке управление может быть передано другим нитям и могут быть
		// запущены параллельные транзакции
		//
		if (fiber->txn && (box_submit (fiber->txn) < 0))
			iproto_raise (ERR_CODE_UNKNOWN_ERROR, "unable write wal row");

		//
		// Всё ок, переносим данные из временного буфера в буфер для отправки
		// клиенту. Данная процедура именно переносит данные, поэтому чистить
		// wbuf после этого нет необходимости, но для "красоты" вызываем
		// функцию очистки
		//
		// В данной точке уже не будет выброшено никаких исключений, так как
		// при переносе данных из буфера в буфер просто меняются указатели
		//
		netmsg_concat (_wbuf, &wbuf);
		netmsg_head_dealloc (&wbuf);
	}
	@catch (IProtoError* e)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' error[%d]:%s", __func__,
				   flen, fname, [e code], [e reason]);
		@throw;
	}
	@catch (Error* e)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' error:%s", __func__,
				   flen, fname, [e reason]);
		@throw;
	}
	@catch (...)
	{
		netmsg_head_dealloc (&wbuf);
		say_error ("%s: lua script '%.*s' unknown error", __func__,
				   flen, fname);
		@throw;
	}
}

register_source ()
