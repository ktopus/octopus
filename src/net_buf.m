/**
 * @brief Реализация буферов ввода/вывода
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 */
#include <config.h>
#include <cfg/defs.h>

#include <errno.h>

#include <palloc.h>
#include <objc.h>
#include <say.h>
#include <net_buf.h>

#if HAVE_VALGRIND_VALGRIND_H && !defined(NVALGRIND)
# include <valgrind/valgrind.h>
# include <valgrind/memcheck.h>
#else
# define VALGRIND_MAKE_MEM_DEFINED(_qzz_addr, _qzz_len) (void)0
# define VALGRIND_MAKE_MEM_UNDEFINED(_qzz_addr, _qzz_len) (void)0
# define VALGRIND_MALLOCLIKE_BLOCK(addr, sizeB, rzB, is_zeroed) (void)0
# define VALGRIND_FREELIKE_BLOCK(addr, rzB) (void)0
#endif

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

/**
 * @brief Получить текущий глобальный пул памяти
 *
 * Если размер текущего пула превысил заданную величину, то ссылка на него
 * удаляется и вместо него создаётся новый. Старый пул памяти будет удалён
 * как только на него исчезнет последняя ссылка, то есть будут удалены все
 * данные, которые в нём распределены.
 */
static struct palloc_pool*
netmsg_pool_get ()
{
	//
	// Текущий пул памяти, в котором распределяются новые данные для
	// буферов ввода/вывода
	//
	static struct palloc_pool* g_netmsg_pool = NULL;

	//
	// Пока константу забиваем жёстко. В дальнейшем можно будет вынести её в
	// конфигурацию
	//
	if (!g_netmsg_pool || (palloc_allocated (g_netmsg_pool) > 2*1024*1024))
	{
		static struct palloc_config netmsg_cfg = { .name = "netmsg pool" };

		if (g_netmsg_pool)
			palloc_pool_ref_release (g_netmsg_pool);
		g_netmsg_pool = palloc_pool_ref_create (netmsg_cfg);
	}

	return g_netmsg_pool;
}

#define NETMSG_IOV_SIZE 64

/**
 * @brief Блок данных, состоящий из векторов
 */
struct netmsg
{
	/**
	 * @brief Поле для связывания блоков в очередь
	 */
	TAILQ_ENTRY(netmsg) link;

	/**
	 * @brief Ссылка на пул памяти, в котором распределён данный блок и
	 *        связанные с ним данные, продублированные в буфер
	 */
	struct palloc_pool* pool;

	/**
	 * @brief Список векторов данных из которых состоит блок
	 */
	struct iovec iov[NETMSG_IOV_SIZE];

	/**
	 * @brief Список ссылок на объекты, которые связаны с соответствующими
	 *        векторами в блоке
	 */
	uintptr_t ref[NETMSG_IOV_SIZE];

	/**
	 * @brief Общее число занятых векторов в блоке
	 */
	int count;
};

uintptr_t
netmsg_get_ref (struct netmsg* _m, int _i)
{
	assert (_m);
	assert ((_i >= 0) && (_i < _m->count));

	return _m->ref[_i];
}

/**
 * @brief Освободить ссылки на объекты в блоке в заданных позициях
 */
static void
netmsg_release (struct netmsg* _m, int _from, int _count)
{
	assert (_m);
	assert ((_from + _count) <= _m->count);

	//
	// Счётчик ссылок на объекты LUA, для которых и нужно вызвать
	// __netmsg_unref__
	//
	int lua_refs = 0;

	//
	// Сначала чистим массив ссылок на объекты добавленные через
	// netmsg_add_obj_iov заодно проверяя нет ли ссылок на LUA-объекты
	//
	for (int i = _from; i < (_from + _count); ++i)
	{
		if (!_m->ref[i])
			continue;

		//
		// Ссылки на объекты LUA пропускаем, их почистим отдельно с помощью
		// LUA-функции
		//
		if (_m->ref[i]&1)
		{
#if CFG_lua_path
			++lua_refs;
#else
			panic ("%s: LUA ref found but LUA is not supported", __func__);
#endif
		}
		//
		// Ссылки на tnt-объекты чистим
		//
		else
		{
#if OCT_OBJECT
			object_decr_ref ((struct tnt_object*)_m->ref[i]);
#else
			panic ("%s: tnt_object ref found but tnt_object is not supported", __func__);
#endif
		}
	}

	//
	// Если в списке были найдены ссылки на LUA-объекты, то их надо почистить
	// с помощью LUA-функции
	//
	// Вызываем эту функцию либо в текущем контексте нити, либо в глобальном
	// контексте
	//
	if (lua_refs > 0)
	{
#if CFG_lua_path
		lua_State* L = luaO_getL ();

		static int g_netmsg_unref_i = 0;
		if (!g_netmsg_unref_i)
		{
			lua_getglobal (L, "net");
			lua_getfield (L, -1, "__netmsg_unref__");
			lua_remove (L, -2);

			g_netmsg_unref_i = luaL_ref (L, LUA_REGISTRYINDEX);
		}

		//
		// Помещаем на стек функцию-враппер и параметры
		//
		lua_rawgeti (L, LUA_REGISTRYINDEX, g_netmsg_unref_i);
		lua_pushlightuserdata (L, _m);
		lua_pushinteger (L, _from);
		lua_pushinteger (L, _count);

		//
		// Поскольку __netmsg_unref__ не вызывает никаких других LUA-функций,
		// то обходимся обычным lua_call без обработки ошибок
		//
		lua_call (L, 3, 0);
#else
		abort ();
#endif
	}
}

/**
 * @brief Удалить данные с заданной позиции блока и до конца
 */
static void
netmsg_releaser (struct netmsg* _m, int _from)
{
	assert (_m);

	netmsg_release (_m, _from, _m->count - _from);

	memset (_m->ref + _from, 0, (_m->count - _from)*sizeof (_m->ref[0]));
	memset (_m->iov + _from, 0, (_m->count - _from)*sizeof (_m->iov[0]));

	_m->count = _from;
}

/**
 * @brief Удалить заданное число данных с начала блока
 */
static void
netmsg_releasel (struct netmsg* _m, int _count)
{
	assert (_m);

	netmsg_release (_m, 0, _count);

	int leave = _m->count - _count;

	memmove (_m->ref, _m->ref + _count, leave*sizeof (_m->ref[0]));
	memmove (_m->iov, _m->iov + _count, leave*sizeof (_m->iov[0]));

	memset (_m->ref + leave, 0, _count*sizeof (_m->ref[0]));
	memset (_m->iov + leave, 0, _count*sizeof (_m->iov[0]));

	_m->count -= _count;
}

/**
 * @brief Добавить новый блок в буфер
 */
static struct netmsg*
netmsg_wbuf_malloc (struct netmsg_wbuf* _wbuf)
{
	assert (_wbuf);

	//
	// Текущий глобальный пул памяти
	//
	struct palloc_pool* pool = netmsg_pool_get ();

	//
	// Распределяем новый блок в текущем пуле и захватываем ссылку на него
	// сохраняя её в самом же блоке. Теперь пул не будет удалён пока не будет
	// очищен сам блок
	//
	struct netmsg* m = p0alloc (pool, sizeof (struct netmsg));
	m->pool = pool;
	palloc_pool_ref_retain (m->pool);

	//
	// Добавляем новый блок в конец очереди
	//
	TAILQ_INSERT_TAIL (&_wbuf->q, m, link);
	_wbuf->last_used_iov = m->iov;

	VALGRIND_MAKE_MEM_DEFINED (&m->count, sizeof (m->count));
	VALGRIND_MAKE_MEM_DEFINED (m->iov   , sizeof (m->iov));
	VALGRIND_MAKE_MEM_DEFINED (m->ref   , sizeof (m->ref));
	return m;
}

/**
 * @brief Блок со свободными слотами для записи вектора данных
 */
static struct netmsg*
netmsg_wbuf_mget (struct netmsg_wbuf* _wbuf)
{
	assert (_wbuf);

	struct netmsg* m = TAILQ_LAST (&_wbuf->q, netmsg_queue);
	if (!m || (m->count == nelem (m->iov)))
		m = netmsg_wbuf_malloc (_wbuf);
	return m;
}

/**
 * @brief Удалить заданный блок из буфера и из памяти
 */
static void
netmsg_wbuf_mdealloc (struct netmsg_wbuf* _wbuf, struct netmsg* _m)
{
	assert (_wbuf);
	assert (_m);

	//
	// Удаляем блок из очереди
	//
	TAILQ_REMOVE (&_wbuf->q, _m, link);

	//
	// Удаляем блок из памяти. Поскольку он распределялся в пуле памяти,
	// то реально память будет освобождена после удаления последней ссылки
	// на данный пул
	//
	netmsg_releaser (_m, 0);
	palloc_pool_ref_release (_m->pool);
}

/**
 * @brief Специальный указатель, который блокирует простое увеличение
 *        предыдущего вектора при добавлении нового элемента массива
 *
 * Необходимо для объектов, которые управляются подсчётом ссылок для
 * того, чтобы указатель на каждый такой объект добавлялся как отдельный
 * @a iovec, даже если они находятся в массиве указателей на объекты, то
 * есть в непрерывной области памяти.
 */
static struct iovec dummy;

void
netmsg_wbuf_init (struct netmsg_wbuf* _wbuf)
{
	assert (_wbuf);

	TAILQ_INIT (&_wbuf->q);
	_wbuf->bytes = 0;
	_wbuf->last_used_iov = &dummy;
}

void
netmsg_wbuf_reset (struct netmsg_wbuf* _wbuf)
{
	assert (_wbuf);

	struct netmsg* m;
	struct netmsg* t;
	TAILQ_FOREACH_SAFE (m, &_wbuf->q, link, t)
		netmsg_wbuf_mdealloc (_wbuf, m);

	_wbuf->last_used_iov = &dummy;
	_wbuf->bytes         = 0;
}

void
netmsg_wbuf_dealloc (struct netmsg_wbuf* _wbuf)
{
	netmsg_wbuf_reset (_wbuf);
}

struct netmsg_wbuf*
netmsg_wbuf_concat (struct netmsg_wbuf* _dst, struct netmsg_wbuf* _src)
{
	assert (_dst);
	assert (_src);

	//
	// Собственно перенос всех блоков данных
	//
	TAILQ_CONCAT (&_dst->q, &_src->q, link);

	//
	// Добавляем общий размер данных из исходного буфера  итоговый
	//
	_dst->bytes += _src->bytes;

	//
	// Полностью чистим исходный буфер. Данные при этом удалены не будут,
	// так как TAILQ_CONCAT заново инициализировал _src->q
	//
	netmsg_wbuf_reset (_src);
	return _dst;
}

void
netmsg_wbuf_getmark (struct netmsg_wbuf* _wbuf, struct netmsg_mark* _mark)
{
	assert (_wbuf);
	assert (_mark);

	struct netmsg* m = netmsg_wbuf_mget (_wbuf);
	_mark->m      = m;
	_mark->offset = m->count;
	_mark->iov    = m->iov[m->count];
}

void
netmsg_wbuf_rewind (struct netmsg_wbuf* _wbuf, const struct netmsg_mark* _mark)
{
	assert (_wbuf);
	assert (_mark);

	//
	// Удаляем все блоки от конца очереди к началу пока не дойдём до
	// помеченного
	//
	struct netmsg* m;
	struct netmsg* t;
	TAILQ_FOREACH_REVERSE_SAFE (m, &_wbuf->q, netmsg_queue, link, t)
	{
		if (m == _mark->m)
			break;

		for (int i = 0; i < m->count; ++i)
			_wbuf->bytes -= m->iov[i].iov_len;

		netmsg_wbuf_mdealloc (_wbuf, m);
	}

	//
	// Очищаем все вектора данных от метки и далее
	//
	assert (m == _mark->m);
	for (int i = _mark->offset; i < _mark->m->count; ++i)
		_wbuf->bytes -= _mark->m->iov[i].iov_len;
	netmsg_releaser (_mark->m, _mark->offset);
	*(m->iov + m->count) = _mark->iov;
}

const void*
netmsg_wbuf_add_iov (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len)
{
	assert (_wbuf);

	//
	// Если нечего добавлять, то ничего и не добавляем
	//
	if (!_buf || !_len)
		return NULL;

	//
	// Увеличиваем общий размер буфера
	//
	_wbuf->bytes += _len;

	//
	// Предыдущий добавленный вектор данных
	//
	struct iovec* v = _wbuf->last_used_iov;

	//
	// Если новый вектор данных является продолжением предыдущего
	// ветора, то просто увеличиваем размер предыдущего вектора
	//
	// Если в _wbuf->last_used_iov был запомнен указатель на dummy,
	// то ни один добавляемый вектор данных не будет являться его
	// продолжением, поэтому специальной проверки на v != &dummy
	// не делаем
	//
	if ((v->iov_base + v->iov_len) == _buf)
	{
		v->iov_len += _len;
	}
	else
	{
		//
		// Блок данных со свободными векторами
		//
		struct netmsg* m = netmsg_wbuf_mget (_wbuf);

		//
		// Указатель на первый пустой вектор в блоке сразу помечаем
		// как занятый
		//
		v = &m->iov[m->count++];

		//
		// Заполняем пустой вектор
		//
		v->iov_base = (void*)_buf;
		v->iov_len  = _len;

		//
		// Запоминаем добавленный вектор как последний
		//
		_wbuf->last_used_iov = v;
	}

	//
	// Возвращаем указатель на добавленный в буфер блок памяти
	//
	return _buf;
}

void*
netmsg_wbuf_add_alloc (struct netmsg_wbuf* _wbuf, size_t _len)
{
	return (void*)netmsg_wbuf_add_iov (_wbuf, palloc (netmsg_wbuf_mget (_wbuf)->pool, _len), _len);
}

void*
netmsg_wbuf_add_iov_dup (struct netmsg_wbuf* _wbuf, const void* _buf, size_t _len)
{
	return memcpy (netmsg_wbuf_add_alloc (_wbuf, _len), _buf, _len);
}

const void*
netmsg_wbuf_add_iov_ref (struct netmsg_wbuf* _wbuf, uintptr_t _o, const void* _buf, size_t _len)
{
	assert (_wbuf);

	//
	// Увеличиваем общий размер буфера
	//
	_wbuf->bytes += _len;

	//
	// Текущий блок векторов
	//
	struct netmsg *m = netmsg_wbuf_mget (_wbuf);

	//
	// Указатель на следующий пустой слот в блоке
	//
	struct iovec* v = &m->iov[m->count];
	//
	// Заполняем пустой слот
	//
	v->iov_base = (void*)_buf;
	v->iov_len  = _len;

	//
	// ... и соответствующий ему слот ссылки на объект
	//
	m->ref[m->count] = _o;

	//
	// Увеличиваем счётчик использованных слотов в блоке
	//
	++m->count;

	//
	// Для того, чтобы в случае массива объектов каждый блок
	// памяти добавлялся в отдельный вектор
	//
	_wbuf->last_used_iov = &dummy;

	//
	// Возвращаем указатель на добавленный в буфер блок памяти
	//
	return _buf;
}

#ifdef OCT_OBJECT
const void*
netmsg_wbuf_add_iov_obj (struct netmsg_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len)
{
	assert (_wbuf);

	//
	// Проверяем, что объект задан и это не ссылка на объект, захваченная в
	// LUA-скрипте (у таких ссылок всегда установлен младший бит)
	//
	// FIXME: комментарий от Юры: will work because sizeof(gc_oct_object->refs) == 4
	//        Я так понимаю что-то с выравниванием в памяти, которое гарантирует,
	//        что для объектов, для которых первое поле 4 байта начальный адрес
	//        всегда будет кратен sizeof (gc_oct_object->refs) == 4 и поэтому
	//        для них младший бит адреса всегда будет равен 0
	//
	assert (_o && (((uintptr_t)_o&1) == 0));

	object_incr_ref (_o);
	return netmsg_wbuf_add_iov_ref (_wbuf, (uintptr_t)_o, _buf, _len);
}
#endif

/**
 * @brief Скопировать в массив векторов заданного размера вектора из заданного
 *        списка блоков не более заданного количества
 *
 * Возвращает "конец" массива, то есть указатель на элемент массива сразу за
 * последним актуальным.
 */
static struct iovec*
netmsg2iovec (struct iovec* _iovb, size_t _cnt, struct netmsg* _m)
{
	for (; _m && (_cnt > 0); _m = TAILQ_NEXT (_m, link))
	{
		for (int i = 0; (i < _m->count) && (_cnt > 0); ++i)
		{
			assert (_m->iov[i].iov_base);
			assert (_m->iov[i].iov_len > 0);

			*(_iovb++) = _m->iov[i];
			--_cnt;
		}
	}

	return _iovb;
}

#ifndef IOV_MAX
#  define IOV_MAX 1024
#endif

ssize_t
netmsg_wbuf_writev (int _fd, struct netmsg_wbuf* _wbuf)
{
	assert (_fd >= 0);
	assert (_wbuf);

	ssize_t done = 0;
	if (_wbuf->bytes > 0)
	{
		//
		// Память под массив векторов. Поскольку она по факту является
		// локальной переменной, то её можно распределить на стеке или
		// в пуле памяти. Однако поскольку данная функция никогда не
		// отдаёт управление другим нитям, то для экономии памяти можно
		// распределить её в виде статического массива
		//
		static struct iovec iovcache[IOV_MAX];

		//
		// Начало вектора для отправки
		//
		struct iovec* iovb = iovcache;
		//
		// Собираем векторы данных из буфера в общий массив. За один вызов
		// netmsg_writev отправляем не более IOV_MAX векторов
		//
		struct iovec* iove = netmsg2iovec (iovb, nelem (iovcache), TAILQ_FIRST (&_wbuf->q));
		//
		// Общее количество векторов для отправки в массиве
		//
		size_t cnt = iove - iovb;

		//
		// Начинаем отправку массива векторов
		//
		while (iovb < iove)
		{
			ssize_t r = writev (_fd, iovb, iove - iovb);

			//
			// Ошибка отправки данных. Учитываем все отправленные данные
			// и выходим. Ожидание готовности сокета для дальнейшей отправки
			// данных должна организовывать вызывающая процедура
			//
			if (r <= 0)
			{
				if (r < 0)
				{
					//
					// Если запись данных была прервана системой, то сразу же
					// пробуем ещё раз
					//
					if (errno == EINTR)
						continue;

					//
					// В случае возникновения неустранимой ошибки сокета плюём
					// на отправленные данные и возвращаем ошибку, чтобы внешний
					// код мог на неё отреагировать
					//
					if ((errno != EAGAIN) && (errno != EWOULDBLOCK))
						return r;
				}

				//
				// Запросы повторить отправку позже или закрытие сокета пусть
				// обрабатывает внешний код после очистки буфера от ранее
				// отправленных данных
				//
				break;
			}

			//
			// Корректируем оставшиеся данные для отправки
			//
			_wbuf->bytes -= r;
			//
			// Корректируем отправленные данные
			//
			done += r;

			//
			// Данные полностью отправлены. Можно сразу очистить буфер и вернуть
			// результат ничего не распределяя
			//
			if (_wbuf->bytes == 0)
			{
				netmsg_wbuf_reset (_wbuf);
				return done;
			}

			//
			// Данные отправлены не полностью, необходимо скорректировать
			// массив векторов. Необходимо иметь в виду, что мы скорректировали
			// вектор во врЕменном массиве векторов, а не в исходном буфере
			//
			while (r > 0)
			{
				//
				// Если оставшееся число сохранённых данных находится
				// в пределах очередного элемента вектора, то отрезаем
				// соответствующий кусок начала элемента и прерываем
				// цикл распределения результата. Переходим к очередной
				// попытке отправки следующей части массива векторов
				//
				if (r < iovb->iov_len)
				{
					iovb->iov_base += r;
					iovb->iov_len  -= r;
					break;
				}

				//
				// Элемент отправился полностью, переходим к следующему и
				// уменьшаем число нераспределённых данных на его размер
				//
				r -= (iovb++)->iov_len;
			}
		}

		//
		// Количество неотправленных векторов из массива (включая, возможно,
		// частично отправленный вектор)
		//
		size_t ucnt = iove - iovb;
		//
		// Количество полностью отправленных векторов в списке
		//
		cnt -= ucnt;

		//
		// Убираем из буфера полностью отправленные блоки кроме последнего
		//
		struct netmsg* m = TAILQ_FIRST (&_wbuf->q);
		while (m->count <= cnt)
		{
			struct netmsg* p = TAILQ_NEXT (m, link);
			if (!p)
				break;

			cnt -= m->count;
			netmsg_wbuf_mdealloc (_wbuf, m);
			m = p;
		}

		//
		// Если остались оправленные вектора, то убираем их из последнего
		// из оставшихся блоков
		//
		if (cnt > 0)
			netmsg_releasel (m, cnt);

		//
		// Если какие-то данные не были отправлены, то нужно скорректировать
		// первый вектор первого блока буфера в соответствии с первым вектором
		// из массива, который не был полностью отправлен, так как у него,
		// возможно, изменились позиция и размер
		//
		if (ucnt > 0)
			*m->iov = *iovb;
	}

	return done;
}

void*
netmsg_wbuf2buf (struct netmsg_wbuf* _wbuf, struct tbuf* _buf)
{
	assert (_wbuf);
	assert (_buf);
	assert (_buf->pool || (tbuf_free (_buf) > _wbuf->bytes));

	//
	// Проверяем, что программа не упадёт на assert при выделении свободной
	// памяти в буфере
	//
	if (!tbuf_enough (_buf, _wbuf->bytes + 1))
		raise_fmt ("%s: can't write %zu bytes into buf %p", __func__, _wbuf->bytes, _buf);

	//
	// Гарантируем наличие достаточного количества свободной памяти в буфере
	//
	tbuf_ensure (_buf, _wbuf->bytes + 1);

	//
	// Начало области данных. Поскольку мы сразу зарезервировали достаточно
	// памяти, то можно просто сохранить указатель, память перераспределяться
	// не будет
	//
	void* p = _buf->end;

	//
	// Переносим все данные в буфер
	//
	// Код повторяет код функции tbuf_append. Можно было бы использовать и её,
	// но во первых это постоянный call. А во вторых там каждый раз делается
	// проверка на достаточность памяти. Это быстро, но всё равно излишне
	//
	for (struct netmsg* m = TAILQ_FIRST (&_wbuf->q); m; m = TAILQ_NEXT (m, link))
	{
		for (int i = 0; i < m->count; ++i)
		{
			assert (m->iov[i].iov_base);
			assert (m->iov[i].iov_len > 0);
			assert (m->iov[i].iov_len < _buf->free);

			//
			// Копируем данные в буфер
			//
			memcpy (_buf->end, m->iov[i].iov_base, m->iov[i].iov_len);

			//
			// Маркируем данную область буфера как занятую
			//
			_buf->end  += m->iov[i].iov_len;
			_buf->free -= m->iov[i].iov_len;
		}
	}

	//
	// Замыкаем данные в буфере (при добавлении в буфер новых данных этот
	// ноль будет перезаписан)
	//
	*((char*)_buf->end) = '\0';

	//
	// Чистим исходные данные, так как это перенос, а не копирование
	//
	_wbuf->bytes = 0;
	netmsg_wbuf_reset (_wbuf);

	return p;
}

void
netmsg_rbuf_init (struct tbuf* _rbuf)
{
	assert (_rbuf);

	*_rbuf = TBUF (NULL, 0, NULL);
}

void
netmsg_rbuf_reset (struct tbuf* _rbuf)
{
	assert (_rbuf);

	if (_rbuf->pool)
	{
		palloc_pool_ref_release (_rbuf->pool);
		*_rbuf = TBUF (NULL, 0, NULL);
	}
}

void
netmsg_rbuf_ltrim (struct tbuf* _rbuf, int _size)
{
	tbuf_ltrim (_rbuf, _size);
	if (tbuf_len (_rbuf) == 0)
		netmsg_rbuf_reset (_rbuf);
}

/**
 * @brief Инициализировать буфер блоком памяти заданного размера
 */
static void
netmsg_rbuf_alloc (struct tbuf* _rbuf, int _size)
{
	assert (_rbuf);
	assert (_size > 0);

	struct palloc_pool* pool = netmsg_pool_get ();

	void* buf = palloc (pool, 2*_size);
	_rbuf->free = 2*_size;
	_rbuf->ptr  = buf;
	_rbuf->end  = buf;
	_rbuf->pool = pool;
	palloc_pool_ref_retain (_rbuf->pool);
}

void
netmsg_rbuf_ensure (struct tbuf* _rbuf, int _size)
{
	assert (_rbuf);
	assert (_size > 0);

	//
	// Если буфер не связан с пулом памяти значит он пуст. Распределяем новый
	// с двойным резервированием памяти под данные
	//
	if (!_rbuf->pool)
	{
		netmsg_rbuf_alloc (_rbuf, 2*_size);
	}
	//
	// Если памяти в буфере не хватает
	//
	else if (tbuf_free (_rbuf) < _size)
	{
		//
		// Если пул памяти не поменялся, то распределяем новую память в нём
		//
		if (_rbuf->pool == netmsg_pool_get ())
		{
			tbuf_ensure (_rbuf, _size);
		}
		//
		// Если пул памяти поменялся
		//
		else
		{
			//
			// Текущие параметры буфера
			//
			struct palloc_pool* pool = _rbuf->pool;
			char* ptr = _rbuf->ptr;
			int   len = tbuf_len (_rbuf);

			//
			// Распределяем новый буфер в пуле памяти и копируем туда
			// актуальные данные
			//
			netmsg_rbuf_alloc (_rbuf, _size + len);
			tbuf_append (_rbuf, ptr, len);

			//
			// Освобождаем ссылку на старый пул. Если это последняя
			// ссылка, то вся память пула будет освобождена
			//
			palloc_pool_ref_release (pool);
		}
	}
}

ssize_t
netmsg_rbuf_recv (int _fd, struct tbuf* _rbuf, int _size)
{
	assert (_fd >= 0);
	assert (_rbuf);
	assert (_size > 0);

	netmsg_rbuf_ensure (_rbuf, _size);
	return tbuf_recv (_rbuf, _fd);
}
