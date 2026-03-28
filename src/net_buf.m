/**
 * @brief Реализация буферов ввода/вывода
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich<syatskevich@mail.ru>
 */
#include <config.h>
#include <cfg/defs.h>
#include <cfg/octopus.h>

#include <errno.h>

#include <salloc.h>
#include <palloc.h>
#include <objc.h>
#include <say.h>
#include <pickle.h>
#include <net_buf.h>

#if CFG_lua_path
#include <src-lua/octopus_lua.h>
#endif

/**
 * @brief Максимальное количество векторов в блоке
 */
#define NETMSG_IOV_SIZE 64

/**
 * @brief Алокатор для блоков векторов
 *
 * Для увеличения эффективности слияния памяти при объединении буферов вывода
 * и при добавлении скопированных данных блоки векторов распределяем в отдельном
 * аллокаторе. Это нужно, чтобы память под сам блок не разбивала последовательно
 * выделяемые области памяти в palloc пуле на части и была возможность максимально
 * объединить участки памяти для записи в сокет (так как сами блоки векторов никуда
 * не отправляются). На синтетических тестах при пакетировании NONBLOCK запросов
 * это даёт заметный выигрыш по скорости их выполнения. В реальной жизни выигрыш,
 * конечно, сильно меньше.
 *
 * Эффективность подобного слияния блоков памяти в один вектор связана с тем,
 * что palloc захватывает память в системе блоками фиксированного размера и
 * выделяет запрашиваемую память в блоке последовательно, пока хватает места
 * при этом не записывая в неё никакой служебной информации. Таким образом
 * несколько последовательных вызовов palloc могут образовывать непрерывную
 * область памяти просто размеченную указателями на отдельные участки.
 *
 * Это активно используется во всех подсистемах когда для мелких областей
 * памяти мы выбираем копирование в буфер вместо вставки ссылки на область
 * памяти. Такой подход отлично работает и для схемы с маркировкой/откатом
 * и для схемы с временными буферами.
 */
static struct salloc_cache g_netmsg_cache;

/**
 * @brief Блок векторов
 */
struct netmsg
{
	/**
	 * @brief Поле для связывания блоков в очередь
	 */
	TAILQ_ENTRY(netmsg) link;

	/**
	 * @brief Ссылка на пул памяти, в котором распределены скопированные
	 *        в блок данные
	 */
	struct palloc_pool* pool;

	/**
	 * @brief Список векторов из которых состоит блок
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

/**
 * @brief Получить текущий глобальный пул памяти для буферов вывода
 *
 * Если размер текущего пула превысил заданную величину, то ссылка на него
 * удаляется и вместо него создаётся новый. Старый пул памяти будет удалён
 * как только на него исчезнет последняя ссылка, то есть будут отправлены все
 * данные, которые в нём распределены.
 */
static struct palloc_pool*
net_buf_wbuf_pool_get ()
{
	//
	// Текущий пул памяти, в котором распределяются новые данные для
	// буферов ввода/вывода
	//
	static struct palloc_pool* g_pool = NULL;

	//
	// Переключение на следующий пул памяти
	//
	if (!g_pool || (palloc_allocated (g_pool) > (size_t)((cfg.net_palloc_limit < 256) ? 256 : cfg.net_palloc_limit)*1024))
	{
		static const struct palloc_config pool_cfg = { .name = "net_buf/wbuf" };

		if (g_pool)
			palloc_pool_ref_release (g_pool);
		g_pool = palloc_pool_ref_create (pool_cfg);
	}

	return g_pool;
}

/**
 * @brief Получить текущий глобальный пул памяти для буферов ввода
 *
 * Характер использования памяти отличается для буферов ввода и вывода, поэтому
 * используем разные пулы.
 */
static struct palloc_pool*
net_buf_rbuf_pool_get ()
{
	//
	// Текущий пул памяти, в котором распределяются новые данные для
	// буферов ввода/вывода
	//
	static struct palloc_pool* g_pool = NULL;

	//
	// Переключение на следующий пул памяти
	//
	if (!g_pool || (palloc_allocated (g_pool) > (size_t)((cfg.net_palloc_limit < 256) ? 256 : cfg.net_palloc_limit)*1024))
	{
		static const struct palloc_config pool_cfg = { .name = "net_buf/rbuf" };

		if (g_pool)
			palloc_pool_ref_release (g_pool);
		g_pool = palloc_pool_ref_create (pool_cfg);
	}

	return g_pool;
}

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
	// Данная LUA функция может вызываться и из корневого LUA контекста и из
	// контекста LUA потока, поэтому используем getL
	//
	if (lua_refs > 0)
	{
#if CFG_lua_path
		lua_State* L = luaO_getL ();

		static int g_netmsg_unref_i = 0;
		if (!g_netmsg_unref_i)
		{
			luaO_getglobal (L, "__M_net", "__netmsg_unref__");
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
	assert (_m->count >= _from);

	netmsg_release (_m, _from, _m->count - _from);

	bzero (_m->ref + _from, (_m->count - _from)*sizeof (_m->ref[0]));
	bzero (_m->iov + _from, (_m->count - _from)*sizeof (_m->iov[0]));

	_m->count = _from;
}

/**
 * @brief Удалить заданное число данных с начала блока
 */
static void
netmsg_releasel (struct netmsg* _m, int _count)
{
	assert (_m);
	assert (_m->count >= _count);

	netmsg_release (_m, 0, _count);

	_m->count -= _count;

	memmove (_m->ref, _m->ref + _count, _m->count*sizeof (_m->ref[0]));
	memmove (_m->iov, _m->iov + _count, _m->count*sizeof (_m->iov[0]));

	bzero (_m->ref + _m->count, _count*sizeof (_m->ref[0]));
	bzero (_m->iov + _m->count, _count*sizeof (_m->iov[0]));
}

/**
 * @brief Добавить новый блок в буфер
 */
static struct netmsg*
net_wbuf_nmalloc (struct net_wbuf* _wbuf)
{
	assert (_wbuf);

	//
	// Распределяем память под новый блок
	//
	struct netmsg* m = salloc_cache_alloc (&g_netmsg_cache);
	bzero (m, sizeof (*m));

	//
	// Привязываем к нему текущий глобальный пул памяти
	//
	palloc_pool_ref_retain (m->pool = net_buf_wbuf_pool_get ());

	//
	// Добавляем новый блок в конец очереди буфера вывода
	//
	TAILQ_INSERT_TAIL (&_wbuf->q, m, link);

	return m;
}

/**
 * @brief Удалить заданный блок из буфера и освободить связанную с ним
 *        память
 */
static void
net_wbuf_nmdealloc (struct net_wbuf* _wbuf, struct netmsg* _m)
{
	assert (_wbuf);
	assert (_m);

	//
	// Освобождаем ссылки на объекты в блоке
	//
	netmsg_releaser (_m, 0);

	//
	// Удаляем блок из очереди буфера вывода
	//
	TAILQ_REMOVE (&_wbuf->q, _m, link);

	//
	// Отвязываем пул памяти
	//
	palloc_pool_ref_release (_m->pool);

	//
	// Освобождаем память блока
	//
	salloc_cache_free (&g_netmsg_cache, _m);
}

/**
 * @brief Пул памяти для копирования данных в заданный буфер
 *
 * Если переключения пула при любом добавлении данных в буфер гарантировано
 * не будет, то возвращаем пул памяти. Иначе возвращаем NULL.
 */
static inline struct palloc_pool*
net_wbuf_pool_get (struct net_wbuf* _wbuf)
{
	struct netmsg* m = TAILQ_LAST (&_wbuf->q, netmsg_queue);
	if (m && (m->count < nelem (m->iov)))
		return m->pool;
	return NULL;
}

/**
 * @brief Блок со свободными слотами для записи вектора данных
 *
 * Здесь может произойти переключение на новый пул памяти.
 */
static inline struct netmsg*
net_wbuf_nmget (struct net_wbuf* _wbuf)
{
	assert (_wbuf);

	struct netmsg* m = TAILQ_LAST (&_wbuf->q, netmsg_queue);
	if (!m || (m->count == nelem (m->iov)))
		m = net_wbuf_nmalloc (_wbuf);
	return m;
}

void
net_wbuf_init (struct net_wbuf* _wbuf)
{
	assert (_wbuf);

	TAILQ_INIT (&_wbuf->q);
	_wbuf->bytes = 0;
	_wbuf->ctx   = NULL;
}

void
net_wbuf_reset (struct net_wbuf* _wbuf)
{
	assert (_wbuf);

	struct netmsg* m;
	while ((m = TAILQ_FIRST (&_wbuf->q)))
		net_wbuf_nmdealloc (_wbuf, m);

	_wbuf->bytes = 0;
}

void
net_wbuf_destroy (struct net_wbuf* _wbuf)
{
	net_wbuf_reset (_wbuf);
	_wbuf->ctx = NULL;
}

void
net_wbuf_mark (struct net_wbuf* _wbuf, struct net_wbuf_mark* _mark)
{
	assert (_wbuf);
	assert (_mark);

	struct netmsg* m = TAILQ_LAST (&_wbuf->q, netmsg_queue);

	//
	// Запоминаем текущий блок
	//
	_mark->m = m;

	//
	// Запоминаем позицию первого пустого слота блока
	//
	_mark->tail = m ? m->count : 0;

	//
	// Запоминаем параметры последнего непустого вектора блока
	//
	bzero (&_mark->iov, sizeof (_mark->iov));
	if (_mark->tail > 0)
		_mark->iov = m->iov[_mark->tail - 1];
}

void
net_wbuf_cut (struct net_wbuf* _wbuf, const struct net_wbuf_mark* _mark)
{
	assert (_wbuf);
	assert (_mark);

	//
	// Если до маркера буфер был пуст, то просто очищаем его
	//
	if (!_mark->m)
	{
		net_wbuf_reset (_wbuf);
		return;
	}

	//
	// Сначала чистим все блоки от конца буфера до маркера не включая
	// сам маркированый блок
	//
	struct netmsg* m;
	struct netmsg* t;
	TAILQ_FOREACH_REVERSE_SAFE (m, &_wbuf->q, netmsg_queue, link, t)
	{
		if (m == _mark->m)
			break;

		for (int i = 0; i < m->count; ++i)
			_wbuf->bytes -= m->iov[i].iov_len;
		net_wbuf_nmdealloc (_wbuf, m);
	}

	//
	// Полностью отсекаем "хвост" из векторов для маркированного блока
	//
	assert (m == _mark->m);
	for (int i = _mark->tail; i < _mark->m->count; ++i)
		_wbuf->bytes -= _mark->m->iov[i].iov_len;
	netmsg_releaser (_mark->m, _mark->tail);

	//
	// Восстанавливаем состояние вектора до маркера (убираем результаты
	// слияния памяти если они были после маркировки позиции)
	//
	if ((_mark->tail > 0) && (m->iov[_mark->tail - 1].iov_len != _mark->iov.iov_len))
	{
		assert (m->iov[_mark->tail - 1].iov_base == _mark->iov.iov_base);
		assert (m->iov[_mark->tail - 1].iov_len  >  _mark->iov.iov_len);

		_wbuf->bytes -= (m->iov[_mark->tail - 1].iov_len - _mark->iov.iov_len);
		m->iov[_mark->tail - 1].iov_len = _mark->iov.iov_len;
	}
}

struct net_wbuf*
net_wbuf_concat (struct net_wbuf* _dst, struct net_wbuf* _src)
{
	assert (_dst);
	assert (_src);

	//
	// Проверяем переполнение буфера
	//
	if (((size_t)_dst->bytes + (size_t)_src->bytes) > INT32_MAX)
		raise_fast ("net_wbuf overflow");

	//
	// Пытаемся присоединить память из первого вектора первого блока
	// _src к последнему вектору последнего блока _dst
	//
	// Поскольку мы постоянно используем под ответы на запросы временные
	// буфера вывода и распределяем в них память часто в пуле памяти (что
	// приводит к появлению непрерывных участков памяти), то такая операция
	// слияния может сильно поднять эффективность работы системы при этом
	// не слишком её замедляя там, где такое слияние невозможно
	//
	// Проверять остальные вектора и блоки в _src кроме первого на предмет
	// слияния нет смысла, так как если они не были слиты при построении
	// _src, то и здесь они слиты не будут, а если их не сливать, то и слияние
	// первого вектора погоды уже не сделает
	//
	// Заполнять "дырки" в итоговом буфере не нужно, так как вывод сработает
	// и так, а никакого выигрыша я здесь не вижу
	//
	if (!TAILQ_EMPTY (&_dst->q) && !TAILQ_EMPTY (&_src->q))
	{
		struct netmsg* p = TAILQ_LAST  (&_dst->q, netmsg_queue);
		struct netmsg* n = TAILQ_FIRST (&_src->q);
		assert (p);
		assert (n);

		//
		// Слияние делаем только если пулы памяти блоков совпадают
		// и во втором буфере в первом блоке находится единственный
		// вектор
		//
		if ((p->pool == n->pool) && (n->count == 1))
		{
			//
			// Вектор, с которым возможно слияние памяти (слияние
			// может быть выполнено даже если блок памяти полностью
			// заполнен)
			//
			struct iovec* plast = NULL;
			if ((p->count > 0) && !p->ref[p->count - 1])
				plast = &p->iov[p->count - 1];
			//
			// Вектор, для которого возможно слияние памяти
			//
			struct iovec* nfirst = NULL;
			if ((n->count > 0) && !n->ref[0])
				nfirst = &n->iov[0];

			//
			// Если возможно, то присоединяем память из второго буфера к
			// первому и удаляем блок из второго буфера, так как блок после
			// слияния памяти будет пустым
			//
			if (plast && nfirst && ((plast->iov_base + plast->iov_len) == nfirst->iov_base))
			{
				plast->iov_len += nfirst->iov_len;
				net_wbuf_nmdealloc (_src, n);
			}
		}
	}

	//
	// Оставшиеся блоки просто переносим
	//
	TAILQ_CONCAT (&_dst->q, &_src->q, link);

	//
	// Добавляем общий размер данных из _src к _dst (здесь не важно, было
	// ли выполнено слияние или нет, размер присоединённых данных от этого
	// не меняется)
	//
	_dst->bytes += _src->bytes;

	//
	// Заново инициализируем исходный буфер, так как все данные перенесены
	//
	net_wbuf_init (_src);
	return _dst;
}

const void*
net_wbuf_add (struct net_wbuf* _wbuf, const void* _buf, size_t _len)
{
	assert (_wbuf);
	assert (_buf && (_len > 0));

	//
	// Проверяем переполнение буфера
	//
	if (((size_t)_wbuf->bytes + _len) > ((size_t)INT32_MAX))
		raise_fast ("net_wbuf overflow");

	//
	// Последний блок в очереди буфера
	//
	struct netmsg* m = TAILQ_LAST (&_wbuf->q, netmsg_queue);
	//
	// Вектор, с которым возможно слияние по памяти (слияние
	// может быть выполнено даже если блок памяти полностью
	// заполнен). Случай, когда память была распределена в
	// новом пуле автоматически приведёт к заполнению нового
	// вектора так как она не может быть продолжением памяти
	// из другого пула
	//
	struct iovec* mlast = NULL;
	if (m && (m->count > 0) && !m->ref[m->count - 1])
		mlast = &m->iov[m->count - 1];

	//
	// Если заданная память является продолжением памяти последнего
	// вектора в блоке, то просто увеличиваем размер этого вектора
	//
	if (mlast && ((mlast->iov_base + mlast->iov_len) == _buf))
	{
		mlast->iov_len += _len;
	}
	else
	{
		//
		// Блок данных со свободными векторами (не обязательно это последний
		// блок буфера, может быть добавлен новый если последний полностью
		// заполнен)
		//
		m = net_wbuf_nmget (_wbuf);

		//
		// Первый пустой вектор в блоке отмечаем как занятый
		//
		mlast = &m->iov[m->count++];

		//
		// Заполняем пустой вектор
		//
		mlast->iov_base = (void*)_buf;
		mlast->iov_len  = _len;
	}

	//
	// Увеличиваем общий размер буфера
	//
	_wbuf->bytes += _len;

	//
	// Возвращаем указатель на добавленный в буфер блок памяти
	//
	return _buf;
}

void*
net_wbuf_add_alloc (struct net_wbuf* _wbuf, size_t _len)
{
	assert (_wbuf);
	assert (_len > 0);

	//
	// Если при добавлении данных в любом случае не будет переключения
	// на новый пул, то распределяем память в этом пуле и добавляем её
	// в буфер. Сдесь может вместо добавления нового вектора произойти
	// добавление памяти к предыдущему вектору, если она составляет
	// один непрерывный участок памяти
	//
	struct palloc_pool* pool = net_wbuf_pool_get (_wbuf);
	if (pool)
		return (void*)net_wbuf_add (_wbuf, p0alloc (pool, _len), _len);

	//
	// Добавить без слияния памяти
	//
	// Если при добавлении данных может произойти переключение на новый
	// пул памяти, то сначала добавлям новый вектор, а уже потом распределяем
	// память в привязанном к нему пулу памяти. Это даёт гарантию что пока
	// будет существовать вектор будет валидна и память
	//
	// То есть получается, что слияние памяти может быть выполнено только
	// в пределах одного netmsg. После заполнения netmsg новая память не
	// может быть больше к нему присоединена
	//
	// FIXME: пока не удаётся решить проблему с переключением netmsg на
	//        другой пул памяти относительно того, где была распределена
	//        память, поскольку проверка на необходимость переключения
	//        выполняется уже после распределения памяти и может получиться
	//        так, что память будет распределена в старом пуле, а привязан
	//        будет уже новый пул
	//
	struct netmsg* m = net_wbuf_nmget (_wbuf);
	struct iovec*  v = &m->iov[m->count++];

	v->iov_base = p0alloc (m->pool, _len);
	v->iov_len  = _len;

	_wbuf->bytes += _len;
	return v->iov_base;
}

void*
net_wbuf_add_dup (struct net_wbuf* _wbuf, const void* _buf, size_t _len)
{
	assert (_wbuf);
	assert (_buf);
	assert (_len > 0);

	return memcpy (net_wbuf_add_alloc (_wbuf, _len), _buf, _len);
}

const void*
net_wbuf_add_varint32 (struct net_wbuf* _wbuf, u32 _len)
{
	assert (_wbuf);

	//
	// Выделяем буфер для сохранения максимального значения числа
	//
	// Здесь можно было бы использовать varint32_sizeof вместо задания
	// максимально возможного размера, однако это привело бы к
	// дополнительным вычислениям при сомнительной экономии памяти
	//
	u8  buf[5];
	u8* end = save_varint32 (buf, _len);
	u32 vsz = end - buf;

	return net_wbuf_add_dup (_wbuf, buf, vsz);
}

const void*
net_wbuf_add_field (struct net_wbuf* _wbuf, const void* _buf, size_t _len)
{
	assert (_wbuf);

	//
	// Выделяем буфер для сохранения максимального значения числа
	//
	// Здесь можно было бы использовать varint32_sizeof вместо задания
	// максимально возможного размера, однако это привело бы к
	// дополнительным вычислениям при сомнительной экономии памяти
	//
	u8  buf[5];
	u8* end = save_varint32 (buf, (_buf ? _len : 0));
	u32 vsz = end - buf;

	void* p = net_wbuf_add_alloc (_wbuf, vsz + _len);
	memcpy (p, buf, vsz);
	if (_buf && (_len > 0))
		memcpy (p + vsz, _buf, _len);
	return p;
}

const void*
net_wbuf_add_ref (struct net_wbuf* _wbuf, uintptr_t _o, const void* _buf, size_t _len)
{
	assert (_wbuf);

	//
	// Проверяем переполнение буфера
	//
	if (((size_t)_wbuf->bytes + _len) > INT32_MAX)
		raise_fast ("net_wbuf overflow");

	//
	// Блок векторов со свободными слотами
	//
	struct netmsg *m = net_wbuf_nmget (_wbuf);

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
	// Увеличиваем общий размер буфера
	//
	_wbuf->bytes += _len;

	//
	// Возвращаем указатель на добавленный в буфер блок памяти
	//
	return _buf;
}

#ifdef OCT_OBJECT
const void*
net_wbuf_add_obj (struct net_wbuf* _wbuf, struct tnt_object* _o, const void* _buf, size_t _len)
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
	return net_wbuf_add_ref (_wbuf, (uintptr_t)_o, _buf, _len);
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
#define IOV_MAX 1024
#endif

ssize_t
net_wbuf_writev (int _fd, struct net_wbuf* _wbuf)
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
		ssize_t cnt = iove - iovb;

		//
		// Начинаем отправку массива векторов
		//
		while (iovb < iove)
		{
			//
			// Пишем данные в сеть. Здесь не обязательно будет отправлены все
			// данные и даже не обязательно размер отправленных данных будет
			// составлять целое число векторов. Вектор может быть отправлен
			// частично
			//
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
				net_wbuf_reset (_wbuf);
				return done;
			}

			//
			// Данные отправлены не полностью, необходимо скорректировать
			// массив векторов. Нужно иметь в виду, что мы скорректировали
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
				if (r < (ssize_t)iovb->iov_len)
				{
					iovb->iov_base += r;
					iovb->iov_len  -= r;
					break;
				}

				//
				// Вектор отправился полностью, переходим к следующему и
				// уменьшаем число нераспределённых данных на его размер
				//
				r -= (iovb++)->iov_len;
			}
		}

		//
		// Количество неотправленных векторов из массива (включая,
		// возможно, частично отправленный вектор)
		//
		ssize_t ucnt = iove - iovb;
		//
		// Количество полностью (!!!) отправленных векторов
		//
		cnt -= ucnt;

		//
		// Убираем из буфера полностью отправленные блоки
		//
		struct netmsg* m = TAILQ_FIRST (&_wbuf->q);
		while (m && (m->count <= cnt))
		{
			cnt -= m->count;

			struct netmsg* n = TAILQ_NEXT (m, link);
			net_wbuf_nmdealloc (_wbuf, m);
			m = n;
		}

		//
		// Либо все данные должны быть отправлены либо последний блок
		// должен быть отправлен не полностью (или вообще не отправлен)
		//
		assert ((!m && (cnt == 0)) || (m && (cnt < m->count)));

		//
		// Если остались полностью оправленные вектора, то убираем их
		// из первого из оставшихся блоков
		//
		if (cnt > 0)
			netmsg_releasel (m, cnt);

		//
		// Если остались неотправленные вектора то нужно скорректировать
		// первый вектор первого блока буфера в соответствии с первым вектором
		// из массива, который не был полностью отправлен, так как у него,
		// возможно, изменились позиция и размер
		//
		if (ucnt > 0)
			m->iov[0] = iovb[0];
	}

	return done;
}

void*
net_wbuf2buf (struct net_wbuf* _wbuf, struct tbuf* _buf, bool _move)
{
	assert (_wbuf);
	assert (_buf);
	assert (tbuf_free (_buf) > _wbuf->bytes);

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
	// Чистим исходные данные, если это перенос, а не копирование
	//
	if (_move)
		net_wbuf_reset (_wbuf);

	return p;
}

void
net_rbuf_init (struct net_rbuf* _rbuf)
{
	assert (_rbuf);

	bzero (_rbuf, sizeof (*_rbuf));
}

void
net_rbuf_reset (struct net_rbuf* _rbuf)
{
	assert (_rbuf);

	if (_rbuf->buf.pool)
		palloc_pool_ref_release (_rbuf->buf.pool);
	net_rbuf_init (_rbuf);
}

/**
 * @brief Полный размер свободной памяти
 */
static inline int
net_rbuf_free (struct net_rbuf* _rbuf)
{
	assert (_rbuf);
	assert (_rbuf->base);
	assert (_rbuf->buf.ptr);

	return _rbuf->buf.ptr - _rbuf->base + tbuf_free (&_rbuf->buf);
}

/**
 * @brief Дефрагментация буфера
 */
static void
net_rbuf_defrag (struct net_rbuf* _rbuf)
{
	assert (_rbuf);
	assert (_rbuf->base);
	assert (_rbuf->buf.ptr);

	if (_rbuf->base < _rbuf->buf.ptr)
	{
		int len = tbuf_len (&_rbuf->buf);
		memmove (_rbuf->base, _rbuf->buf.ptr, len);
		_rbuf->buf.free += _rbuf->buf.ptr - _rbuf->base;
		_rbuf->buf.ptr   = _rbuf->base;
		_rbuf->buf.end   = _rbuf->buf.ptr + len;
	}
}

/**
 * @brief Инициализировать буфер блоком памяти заданного размера
 */
static void
net_rbuf_alloc (struct net_rbuf* _rbuf, int _size)
{
	assert (_rbuf);
	assert (_size > 0);

	struct palloc_pool* pool = net_buf_rbuf_pool_get ();
	palloc_pool_ref_retain (pool);

	void* buf = palloc (pool, _size);
	_rbuf->buf.free = _size;
	_rbuf->buf.ptr  = buf;
	_rbuf->buf.end  = buf;
	_rbuf->buf.pool = pool;
	_rbuf->base = _rbuf->buf.ptr;
}

void
net_rbuf_ensure (struct net_rbuf* _rbuf, int _size)
{
	assert (_rbuf);
	assert (_size > 0);

	//
	// Если буфер не связан с пулом памяти значит он пуст. Распределяем
	// новый
	//
	if (!_rbuf->buf.pool)
	{
		net_rbuf_alloc (_rbuf, _size);
	}
	//
	// Если памяти в буфере не хватает
	//
	else if (tbuf_free (&_rbuf->buf) < _size)
	{
		//
		// Если общей свободной памяти в буфере хватает, то просто
		// дефрагментируем буфер
		//
		if (_size <= net_rbuf_free (_rbuf))
		{
			net_rbuf_defrag (_rbuf);
		}
		//
		// Если пул памяти не поменялся, то распределяем свободную память
		// в нём же. Предварительно выполняем дефрагментацию, так как память
		// перераспределяется с помощью prealloc и при удаче она просто
		// добавится за счёт свободной области чанка на недостающий размер
		//
		else if (_rbuf->buf.pool == net_buf_rbuf_pool_get ())
		{
			net_rbuf_defrag (_rbuf);
			if (!tbuf_enough (&_rbuf->buf, _size))
				raise_fmt ("%s: can't enlarge rbuf to %d bytes", __func__, _size);
			tbuf_ensure (&_rbuf->buf, _size);
			_rbuf->base = _rbuf->buf.ptr;
		}
		//
		// Если и памяти не хватает и пул памяти поменялся, то копируем
		// данные в новый пул с увеличением размера буфера
		//
		else
		{
			if (!tbuf_enough (&_rbuf->buf, _size))
				raise_fmt ("%s: can't enlarge rbuf to %d bytes", __func__, _size);

			//
			// Текущие параметры буфера
			//
			struct palloc_pool* pool = _rbuf->buf.pool;
			void* ptr = _rbuf->buf.ptr;
			int   len = tbuf_len (&_rbuf->buf);

			//
			// Распределяем новый буфер в пуле памяти и копируем туда
			// актуальные данные
			//
			net_rbuf_alloc (_rbuf, len + _size);
			tbuf_append (&_rbuf->buf, ptr, len);

			//
			// Освобождаем ссылку на старый пул. Если это последняя
			// ссылка, то вся память пула будет освобождена
			//
			palloc_pool_ref_release (pool);
		}
	}
}

ssize_t
net_rbuf_recv (int _fd, struct net_rbuf* _rbuf, int _size)
{
	assert (_fd >= 0);
	assert (_rbuf);
	assert (_size > 0);

	net_rbuf_ensure (_rbuf, _size);
	return tbuf_recv (&_rbuf->buf, _fd);
}

/**
 * @brief Инициализация модуля
 *
 * Используем динамическую инициализацию, чтобы не распределять кэш тогда,
 * когда это не нужно.
 */
static void
net_buf_module_init (void)
{
	salloc_cache_init (&g_netmsg_cache, sizeof (struct netmsg), SALLOC_ARENA_GROW, "net/buf/netmsg");
}

static struct tnt_module g_net_buf_module =
{
	.name = "net/buf",
	.init = net_buf_module_init,
};

register_module (g_net_buf_module)
register_source ()
