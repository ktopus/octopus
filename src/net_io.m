/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
 * Copyright (C) 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions
 * are met:
 * 1. Redistributions of source code must retain the above copyright
 *    notice, this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright
 *    notice, this list of conditions and the following disclaimer in the
 *    documentation and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY AUTHOR AND CONTRIBUTORS ``AS IS'' AND
 * ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED.  IN NO EVENT SHALL AUTHOR OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS
 * OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION)
 * HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT
 * LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY
 * OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF
 * SUCH DAMAGE.
 */

#import <net_io.h>
#import <palloc.h>
#import <salloc.h>
#import <fiber.h>
#import <util.h>
#import <say.h>
#import <objc.h>

#include <third_party/queue.h>

#include <errno.h>
#include <stdlib.h>
#include <sys/uio.h>
#include <sysexits.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/ioctl.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>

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
#import <src-lua/octopus_lua.h>
#endif

static struct slab_cache g_netmsg_cache;

/* HACK WARNING: palloc_ctx() is used as integer counter */
static void
palloc_ref (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	palloc_ctx (_pool, (void*)(rc + 1));
}

static void
palloc_unref (struct palloc_pool* _pool)
{
	uintptr_t rc = (uintptr_t)palloc_ctx (_pool, NULL);
	assert (rc > 0);

	if (rc == 1)
		palloc_destroy_pool (_pool);
	else
		palloc_ctx (_pool, (void*)(rc - 1));
}

void
netmsg_pool_ctx_init (struct netmsg_pool_ctx* _ctx, const char* _name, int _limit)
{
	_ctx->cfg.name = _name;
	_ctx->cfg.ctx  = (void*)(uintptr_t)1;
	_ctx->pool     = palloc_create_pool (_ctx->cfg);
	_ctx->limit    = _limit;
}

void
netmsg_pool_ctx_dealloc (struct netmsg_pool_ctx* _ctx)
{
	if (_ctx->pool)
	{
		palloc_unref (_ctx->pool);
		_ctx->pool = NULL;
	}
}

void
netmsg_pool_ctx_gc (struct netmsg_pool_ctx* _ctx)
{
	if (palloc_allocated (_ctx->pool) > _ctx->limit)
	{
		palloc_unref (_ctx->pool);
		_ctx->pool = palloc_create_pool (_ctx->cfg);
	}
}

/**
 * @brief Добавить новый блок в начало списка
 */
static struct netmsg*
netmsg_alloc (struct netmsg_head* _h)
{
	struct netmsg* m = slab_cache_alloc (&g_netmsg_cache);
	m->pool = _h->ctx->pool;
	palloc_ref (m->pool);

	TAILQ_INSERT_HEAD (&_h->q, m, link);
	_h->last_used_iov = m->iov;

	VALGRIND_MAKE_MEM_DEFINED (&m->count, sizeof (m->count));
	VALGRIND_MAKE_MEM_DEFINED (m->iov   , sizeof (m->iov));
	VALGRIND_MAKE_MEM_DEFINED (m->ref   , sizeof (m->ref));
	return m;
}

/**
 * @brief Специальный указатель, который блокирует простое увеличение
 *        предыдущего вектора при добавлении нового элемента массива
 *
 * Необходимо для объектов, которые управляются подсчётом ссылок для
 * того, чтобы указатель на каждый такой объект добавлялся как отдельный
 * @a iovec, даже если они находятся в массиве указателей на объекты.
 */
static struct iovec dummy;

void
netmsg_head_init (struct netmsg_head* _h, struct netmsg_pool_ctx* _ctx)
{
	if (!_ctx)
	{
		static struct netmsg_pool_ctx g_ctx = {.pool = NULL};
		if (!g_ctx.pool)
			netmsg_pool_ctx_init (&g_ctx, "netmsg_head_init", 64*1024);
		netmsg_pool_ctx_gc (&g_ctx);

		_ctx = &g_ctx;
	}

	TAILQ_INIT(&_h->q);
	_h->ctx = _ctx;
	_h->bytes = 0;
	_h->last_used_iov = &dummy;
}

/**
 * @brief Освободить ссылки в блоке в заданных позициях
 */
static void
netmsg_release (struct netmsg* _m, int _from, int _count)
{
	assert ((_from + _count) <= _m->count);

	//
	// Признак того, что найдены ссылки на объекты LUA и нужно вызвать
	// __netmsg_unref для их удаления
	//
	bool have_lua_refs = 0;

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
		if (_m->ref[i] & 1)
		{
#if CFG_lua_path
			have_lua_refs = 1;
#else
			abort ();
#endif
		}
		else
		{
#if OCT_OBJECT
			object_decr_ref ((struct tnt_object*)_m->ref[i]);
#else
			abort ();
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
	if (have_lua_refs)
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
	netmsg_release (_m, _from, _m->count - _from);

	memset(_m->ref + _from, 0, (_m->count - _from) * sizeof(_m->ref[0]));
	memset(_m->iov + _from, 0, (_m->count - _from) * sizeof(_m->iov[0]));

	_m->count = _from;
}

/**
 * @brief Удалить заданное число данных с начала блока
 */
static void
netmsg_releasel (struct netmsg* _m, int _count)
{
	netmsg_release (_m, 0, _count);

	int leave = _m->count - _count;

	memmove (_m->ref, _m->ref + _count, leave*sizeof (_m->ref[0]));
	memmove (_m->iov, _m->iov + _count, leave*sizeof (_m->iov[0]));

	memset (_m->ref + leave, 0, _count*sizeof (_m->ref[0]));
	memset (_m->iov + leave, 0, _count*sizeof (_m->iov[0]));

	_m->count -= _count;
}

/**
 * @brief Блок со свободными слотами для записи вектора
 *
 * Блоки связываются в список от конца к началу. То есть последний блок в
 * списке --- это первый блок в который записывались данные.
 */
static struct netmsg*
netmsg_first (struct netmsg_head* _h)
{
	struct netmsg *m = TAILQ_FIRST (&_h->q);
	if (!m || (m->count == nelem (m->iov)))
		m = netmsg_alloc (_h);
	return m;
}

static void
netmsg_free (struct netmsg* _m)
{
	netmsg_releaser (_m, 0);
	palloc_unref (_m->pool);

	slab_cache_free (&g_netmsg_cache, _m);
}

/* WARNING: call only if tailq length > 2  */
static void
netmsg_dealloc (struct netmsg_tailq* _q, struct netmsg* _m)
{
	//
	// Удаляем блок из списка
	//
	TAILQ_REMOVE (_q, _m, link);

	//
	// Полностью очищаем блок
	//
	netmsg_free (_m);
}

void
netmsg_head_dealloc (struct netmsg_head* _h)
{
	struct netmsg* m;
	struct netmsg* t;
	TAILQ_FOREACH_SAFE (m, &_h->q, link, t)
		netmsg_free (m);
}

void
netmsg_reset (struct netmsg_head* _h)
{
	struct netmsg* m;
	struct netmsg* t;
	TAILQ_FOREACH_SAFE (m, &_h->q, link, t)
		netmsg_dealloc (&_h->q, m);

	_h->last_used_iov = &dummy;
	_h->bytes = 0;
}

struct netmsg*
netmsg_concat (struct netmsg_head* _dst, struct netmsg_head* _src)
{
	//
	// Контекст памяти должен быть один и тот же
	//
	assert (_dst->ctx == _src->ctx);

	//
	// Собственно перенос всех данных
	//
	TAILQ_CONCAT (&_dst->q, &_src->q, link);

	//
	// Добавляем общий размер данных из исходного буфера  итоговый
	//
	_dst->bytes += _src->bytes;

	//
	// Полностью чистим исходный буфер, но без очистки памяти
	//
	_src->last_used_iov = &dummy;
	_src->bytes = 0;

	return TAILQ_FIRST (&_dst->q);
}

void
netmsg_rewind (struct netmsg_head* _h, const struct netmsg_mark* _mark)
{
	struct netmsg* m;
	struct netmsg* tvar;
	TAILQ_FOREACH_SAFE (m, &_h->q, link, tvar)
	{
		if (m == _mark->m)
			break;

		for (int i = 0; i < m->count; ++i)
			_h->bytes -= m->iov[i].iov_len;

		netmsg_dealloc (&_h->q, m);
	}

	assert (m == _mark->m);
	for (int i = _mark->offset; i < _mark->m->count; ++i)
		_h->bytes -= _mark->m->iov[i].iov_len;
	netmsg_releaser (_mark->m, _mark->offset);
	*(m->iov + m->count) = _mark->iov;
}

void
netmsg_getmark (struct netmsg_head* _o, struct netmsg_mark* _mark)
{
	struct netmsg* m = netmsg_first (_o);
	_mark->m = m;
	_mark->offset = m->count;
	_mark->iov = m->iov[m->count];
}

void
net_add_iov (struct netmsg_head* _o, const void* _buf, size_t _len)
{
	//
	// Увеличиваем общий размер буфера
	//
	_o->bytes += _len;

	//
	// Последний добавленный вектор
	//
	struct iovec* v = _o->last_used_iov;

	//
	// Если новый блок памяти является продолжением предыдущего
	// ветора, то просто увеличиваем размер предыдущего вектора
	//
	// Если в _o->last_used_iov был запомнен указатель на dummy,
	// то ни один добавляемый блок памяти не будет являться его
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
		// Текущий блок векторов
		//
		struct netmsg* m = netmsg_first (_o);

		//
		// Указатель на следующий пустой слот в блоке
		//
		v = &m->iov[m->count++];

		//
		// Заполняем пустой слот
		//
		v->iov_base = (void*)_buf;
		v->iov_len  = _len;

		//
		// Запоминаем добавленный вектор как последний
		//
		_o->last_used_iov = v;
	}
}

void*
net_add_alloc (struct netmsg_head* _o, size_t _len)
{
	struct netmsg* m = netmsg_first (_o);
	void* p = palloc (m->pool, _len);
	net_add_iov (_o, p, _len);
	return p;
}

void*
net_add_iov_dup (struct netmsg_head* _o, const void* _buf, size_t _len)
{
	return memcpy (net_add_alloc (_o, _len), _buf, _len);
}

void
net_add_ref_iov (struct netmsg_head* _h, uintptr_t _obj, const void* _buf, size_t _len)
{
	//
	// Увеличиваем общий размер буфера
	//
	_h->bytes += _len;

	//
	// Текущий блок векторов
	//
	struct netmsg *m = netmsg_first (_h);

	//
	// Указатель на следующий пустой слот в блоке
	//
	struct iovec* v = &m->iov[m->count];
	//
	// Заполняем пустой слот
	//
	v->iov_base = (void*)_buf;
	v->iov_len = _len;

	//
	// ... и соответствующий ему слот ссылки на объект
	//
	m->ref[m->count] = _obj;

	//
	// Увеличиваем счётчик использованных слотов в блоке
	//
	++m->count;

	//
	// Для того, чтобы в случае массива объектов каждый блок
	// памяти добавлялся в отдельный вектор
	//
	_h->last_used_iov = &dummy;
}

#ifdef OCT_OBJECT
void
net_add_obj_iov (struct netmsg_head* _o, struct tnt_object* _obj, const void* _buf, size_t _len)
{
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
	assert (_obj && (((uintptr_t)_obj & 1) == 0));

	object_incr_ref (_obj);
	net_add_ref_iov (_o, (uintptr_t)_obj, _buf, _len);
}
#endif

void
netmsg_verify_ownership (struct netmsg_head* _h)
{
	struct netmsg* m;
	TAILQ_FOREACH (m, &_h->q, link)
	{
		for (int i = 0; i < m->count; ++i)
		{
			if (m->ref[i])
				assert (!palloc_owner (m->pool, m->iov[i].iov_base));
			else
				assert (palloc_owner (m->pool, m->iov[i].iov_base));
		}
	}
}

int
rbuf_len (const struct netmsg_io* _io)
{
	return tbuf_len (&_io->rbuf);
}

static void
rbuf_reset (struct netmsg_io* _io)
{
	if (_io->rbuf.pool)
	{
		palloc_unref (_io->rbuf.pool);
		_io->rbuf = TBUF (NULL, 0, NULL);
	}
}

//
// rbuf_ltrim может зачистить _io->rbuf, поэтому его надо вызывать
// после того, как манипуляции с данными из _io->rbuf закончены
//
void
rbuf_ltrim (struct netmsg_io* _io, int _size)
{
	tbuf_ltrim (&_io->rbuf, _size);
	if (tbuf_len (&_io->rbuf) == 0)
		rbuf_reset (_io);
}

static void
rbuf_alloc (struct netmsg_io* _io, int _size)
{
	struct palloc_pool* pool = _io->ctx->pool;

	void* buf = palloc (pool, 2*_size);
	_io->rbuf.free = 2*_size;
	_io->rbuf.ptr  = buf;
	_io->rbuf.end  = buf;
	_io->rbuf.pool = pool;

	palloc_ref (pool);
}

ssize_t
rbuf_recv (struct netmsg_io* _io, int _size)
{
	//
	// Если пула памяти ещё нет или он был удалён, то распределяем новый
	// с двойным резервированием памяти под буфер
	//
	if (!_io->rbuf.pool)
	{
		rbuf_alloc (_io, 2*_size);
	}
	//
	// Если памяти в буфере не хватает
	//
	else if (tbuf_free (&_io->rbuf) < _size)
	{
		//
		// Если пул памяти в контексте не поменялся, то распределяем новую
		// память в нём же
		//
		if (_io->rbuf.pool == _io->ctx->pool)
		{
			tbuf_ensure (&_io->rbuf, _size);
		}
		//
		// Если пул памяти в контексте поменялся
		//
		else
		{
			//
			// Сохраняем текущий пул и блок памяти в нём, который содержит
			// актуальные данные
			//
			struct palloc_pool* pool = _io->rbuf.pool;
			char* ptr = _io->rbuf.ptr;
			int   len = rbuf_len (_io);

			//
			// Распределяем новый буфер в пуле памяти контекста и копируем туда
			// актуальные данные
			//
			rbuf_alloc (_io, _size + len);
			tbuf_append (&_io->rbuf, ptr, len);

			//
			// Освобождаем собственную ссылку на старый пул. Если это последняя
			// ссылка, то вся память пула будет освобождена
			//
			palloc_unref (pool);
		}
	}

	return tbuf_recv (&_io->rbuf, _io->fd);
}

/**
 * @brief Скопировать в массив векторов заданного размера вектора из заданного
 *        списка блоков не более заданного количества
 */
static struct iovec*
netmsg2iovec (struct iovec* _iovb, size_t _cnt, struct netmsg* _m)
{
	for (; _m && (_cnt > 0); _m = TAILQ_PREV (_m, netmsg_tailq, link))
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

ssize_t
netmsg_writev (int _fd, struct netmsg_head* _head)
{
	assert (_fd >= 0);
	assert (_head);

	ssize_t done = 0;
	if (_head->bytes > 0)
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
		struct iovec* iove = netmsg2iovec (iovb, IOV_MAX, TAILQ_LAST (&_head->q, netmsg_tailq));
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
			_head->bytes -= r;
			//
			// Корректируем отправленные данные
			//
			done += r;

			//
			// Данные полностью отправлены. Можно сразу очистить буфер и вернуть
			// результат ничего не распределяя
			//
			if (_head->bytes == 0)
			{
				netmsg_reset (_head);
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
		struct netmsg* m = TAILQ_LAST (&_head->q, netmsg_tailq);
		while (m->count <= cnt)
		{
			struct netmsg* p = TAILQ_PREV (m, netmsg_tailq, link);
			if (!p)
				break;

			cnt -= m->count;
			netmsg_dealloc (&_head->q, m);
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
netmsg_tobuf (struct tbuf* _buf, struct netmsg_head* _head)
{
	assert (_buf);
	assert (_head);
	assert ( _buf->pool || (tbuf_free (_buf) > _head->bytes));

	//
	// Проверяем, что программа не упадёт на assert при выделении свободной
	// памяти в буфере
	//
	if (!tbuf_enough (_buf, _head->bytes + 1))
		raise_fmt ("%s: can't write %zu bytes into buf %p", __func__, _head->bytes, _buf);

	//
	// Гарантируем наличие достаточного количества свободной памяти в буфере
	//
	tbuf_ensure (_buf, _head->bytes + 1);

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
	for (struct netmsg* m = TAILQ_LAST (&_head->q, netmsg_tailq); m; m = TAILQ_PREV (m, netmsg_tailq, link))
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
	// Замыкаем данные в буфере (после добавления в буфер новых данных этот
	// ноль будет перезаписан)
	//
	*((char*)_buf->end) = '\0';

	//
	// Чистим исходные данные, так как это перенос, а не копирование
	//
	_head->bytes = 0;
	netmsg_reset (_head);

	return p;
}

void
netmsg_io_shutdown(struct netmsg_io *io, int how)
{
	if ((how == SHUT_WR || how == SHUT_RDWR) && io->out.fd != -1) {
		ev_io_stop(&io->out);
		io->out.fd = -1;
	}
	if ((how == SHUT_RD || how == SHUT_RDWR) && io->in.fd != -1) {
		ev_io_stop(&io->in);
		io->in.fd = -1;
	}
}

void
netmsg_io_close(struct netmsg_io* _io)
{
	if (_io->fd < 0)
		return;

	netmsg_io_shutdown (_io, SHUT_RDWR);
	if (close (_io->fd) < 0)
		say_syswarn ("close");

	_io->fd = -1;
}

ssize_t
netmsg_io_write_for_cb (ev_io* _ev, int _events _unused_)
{
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, out);

	ssize_t r = netmsg_writev (_ev->fd, &io->wbuf);
	if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
	{
		say_syswarn ("%s: write to %i[%s] failed", __func__, _ev->fd, net_fd_name (_ev->fd));
		[io close];
		return r;
	}

	if (io->wbuf.bytes == 0)
	{
		ev_io_stop (_ev);

		if (io->flags & NETMSG_IO_LINGER_CLOSE)
		{
			netmsg_io_close (io);
			netmsg_io_release (io);
		}
	}

	return r;
}

void
netmsg_io_write_cb (ev_io* _ev, int _events)
{
	netmsg_io_write_for_cb (_ev, _events);
}

ssize_t
netmsg_io_read_for_cb (ev_io* _ev, int _events _unused_)
{
	struct netmsg_io* io = container_of (_ev, struct netmsg_io, in);

	//
	// Чистим память контекста
	//
	if ((io->flags & NETMSG_IO_SHARED_POOL) == 0)
		netmsg_pool_ctx_gc (io->ctx);

	//
	// Гарантируем наличие свободного места в буфере для приёма данных и
	// загружаем данные
	//
	ssize_t r = rbuf_recv (io, 16*1024);

	//
	// Данные приняты
	//
	[io data_ready];

	//
	// Ошибка чтения из сокета, выводим предупреждение
	//
	if ((r < 0) && (errno != EINTR) && (errno != EAGAIN) && (errno != EWOULDBLOCK))
		say_syswarn ("%s: recv (%i/%i) from %s failed", __func__, _ev->fd, io->fd,
					 net_fd_name (_ev->fd));

	//
	// При ошибке или если вернулся 0 (соединение закрыто с другой стороны),
	// то закрываем соединение
	//
	if (r <= 0)
		[io close];

	return r;
}

void
netmsg_io_read_cb (ev_io* _ev, int _events)
{
	netmsg_io_read_for_cb (_ev, _events);
}

void
netmsg_io_init (struct netmsg_io* _io, struct netmsg_pool_ctx* _ctx, int _fd)
{
	_io->rc = 0;
	netmsg_io_retain (_io);

	netmsg_head_init (&_io->wbuf, _ctx);
	_io->rbuf = TBUF (NULL, 0, NULL);
	_io->ctx = _ctx;
	ev_init (&_io->in, netmsg_io_read_cb);
	ev_init (&_io->out, netmsg_io_write_cb);

	if (_fd >= 0)
		netmsg_io_setfd (_io, _fd);
	else
		_io->fd = -1;
}

void
netmsg_io_setfd(struct netmsg_io *io, int fd)
{
	io->fd = fd;
	ev_io_set(&io->in, fd, EV_READ);
	ev_io_set(&io->out, fd, EV_WRITE);
}

@implementation netmsg_io
-(id)
retain
{
	netmsg_io_retain (self);
	return self;
}

-(void)
release
{
	netmsg_io_release (self);
}

//
// never call [free] directly, use [release]
//
-(void)
free
{
	if (fd != -1)
		[self close];
	rbuf_reset (self);
	netmsg_head_dealloc (&wbuf);
	[super free];
}

- (void)
data_ready
{
}

- (void)
tac_event:(int)event
{
	(void)event;
}

- (void)
shutdown:(int)how
{
	netmsg_io_shutdown(self, how);
}

- (void)
close
{
	netmsg_io_close(self);
}

- (void)
linger_close
{
	if (fd < 0)
		return;
	if (wbuf.bytes == 0)
		return netmsg_io_close(self);

	netmsg_io_retain(self);
	netmsg_io_shutdown(self, SHUT_RD);
	flags |= NETMSG_IO_LINGER_CLOSE;
}

@end

enum tac_result
tcp_async_connect (struct tac_state* _s, ev_watcher* _w,
					struct sockaddr_in* _src, ev_tstamp _timeout)
{
	int	optval = 1;

	int fd = _s->ev.fd;
	if (fd < 0)
	{
		fd = socket (AF_INET, SOCK_STREAM, 0);
		if (fd < 0)
		{
			say_syserror ("socket");
			goto error;
		}

		if (ioctl (fd, FIONBIO, &optval) < 0)
		{
			say_syserror ("ioctl");
			goto error;
		}

		if ((setsockopt (fd, SOL_SOCKET, SO_REUSEADDR, &optval, sizeof (optval)) < 0) ||
			(setsockopt (fd, SOL_SOCKET, SO_KEEPALIVE, &optval, sizeof (optval)) < 0))
		{
			say_syserror ("setsockopt");
			goto error;
		}

		if (_src)
		{
			if (bind (fd, (struct sockaddr *)_src, sizeof(*_src)) < 0)
			{
				say_syserror ("bind(%s)", sintoa (_src, NULL));
				goto error;
			}
		}

		if (connect (fd, (struct sockaddr *)&_s->daddr, sizeof(_s->daddr)) < 0)
		{
			if (errno != EINPROGRESS)
			{
				say_syserror ("connect");
				goto error;
			}
		}

		_s->error_tstamp = 0;
		ev_io_init (&_s->ev, (void *)fiber, fd, EV_WRITE);
		ev_timer_init (&_s->timer, (void *)fiber, _timeout, 0.);
		_s->ev.coro = _s->timer.coro = 1;
		if (_timeout > 0)
			ev_timer_start (&_s->timer);
		ev_io_start (&_s->ev);

		return tac_wait;
	}

	if ((_w != (ev_watcher*)&_s->ev) && (_w != (ev_watcher*)&_s->timer))
		return tac_alien_event;

	ev_timer_stop (&_s->timer);
	ev_io_stop (&_s->ev);
	_s->ev.fd = -1;

	if (_w == (ev_watcher*)&_s->timer)
	{
		errno = ETIMEDOUT;
		say_syserror ("timeout");
		goto error;
	}

	socklen_t optlen = sizeof (optval);
	if (getsockopt (fd, SOL_SOCKET, SO_ERROR, &optval, &optlen) < 0)
	{
		say_syserror ("getsockopt");
		goto error;
	}

	if (optval != 0)
	{
		errno = optval;
		goto error;
	}

	return fd;

error:
	_s->error_tstamp = ev_now ();
	if (fd >= 0)
		close (fd);

	return tac_error;
}

void
abort_tcp_async_connect (struct tac_state* _s)
{
	ev_timer_stop (&_s->timer);
	ev_io_stop (&_s->ev);

	if (_s->ev.fd >= 0)
	{
		close (_s->ev.fd);
		_s->ev.fd = -1;
	}
}

int
tcp_connect (struct sockaddr_in* _daddr, struct sockaddr_in* _saddr, ev_tstamp _timeout)
{
	struct tac_state s = { .daddr = *_daddr, .ev = {.fd = -1} };

	ev_watcher *w = NULL;
	for(;;)
	{
		int r = tcp_async_connect (&s, w, _saddr, _timeout);
		switch (r)
		{
			case tac_wait:
				w = yield ();
				break;

			case tac_error:
				return -1;

			case tac_alien_event:
				abort ();

			default:
				return r;
		}
	}
}

void
rendevouz (va_list ap)
{
	struct sockaddr_in* self_addr = va_arg (ap, struct sockaddr_in*);
	struct tac_list*    list      = va_arg (ap, struct tac_list*);

	//
	// Таймер принудительного обхода списка на предмет новых соединений
	//
	ev_timer timer = { .coro = 1 };
	ev_timer_init (&timer, (void*)fiber, 0, 0.1);
	ev_timer_start (&timer);

	//
	// Начинаем цикл обслуживания соединений
	//
	for (;;)
	{
		//
		// Явное прерывание этой нити не предусмотрено, она запускается при
		// создании первого соединения и работает всегда. NULL используется
		// для того, чтобы явно пнуть данную нить при создании нового соединения,
		// чтобы она начала его обработку как можно быстрее
		//
		ev_watcher* w = yield ();

		//
		// Проходим по всему списку соединений
		//
		struct tac_state *ts;
		struct tac_state *tmp;
		SLIST_FOREACH_SAFE (ts, list, link, tmp)
		{
			//
			// Если соединение уже установлено или с предыдущей ошибки прошло
			// слишком мало времени, то ничего не делаем
			//
			if ((ts->io->fd >= 0) || ((ev_now () - ts->error_tstamp) < 0.1))
				continue;

			//
			// Выполняем очередную итерацию для соединения из списка
			//
			int r = tcp_async_connect (ts, w, self_addr, 5);
			switch (r)
			{
				//
				// Если соединение пока не установлено или полученное от yield
				// событие вообще не относится к данному соединению, то продолжаем
				// проход по списку
				//
				case tac_wait:
				case tac_alien_event:
					continue;

				//
				// Ошибка соединения. Выводим сообщение только один раз иначе
				// можем получить длинную простыню дубликатов сообщений в лог
				//
				// FIXME: может переделать на счётчик и выводит сообщение каждые
				//        N итераций?
				//
				case tac_error:
					if (!ts->error_printed)
						say_syserror ("connect to %s failed", net_sin_name(&ts->daddr));
					ts->error_printed = true;
					break;

				//
				// Соединение установлено, запускаем его в работу
				//
				// FIXME: Для особого случая, когда клиент и сервер должны быть
				//        запущены на одной и той же машине, но при этом сервер
				//        не запущен то при случайном выборе исходящего порта
				//        клиента он может попасть на порт сервера и Linux
				//        (Ubuntu/22.04) соединит его сам с собой и сообщения
				//        по этому соединению будут восприниматься как ответы.
				//        Отслеживать данную проблему слишком сложно для такого
				//        специального случая
				//
				//        Чтобы гарантировать отсутствие данной проблемы нужно
				//        выбирать порты для сервера из диапазона вне диапазона
				//        портов для клиентских соединений:
				//            $ sysctl net.ipv4.ip_local_port_range
				//            net.ipv4.ip_local_port_range = 32768 60999
				//
				default:
					assert (ts->io->fd < 0);
					say_info ("connect(%i) to %s", r, net_sin_name (&ts->daddr));
					netmsg_io_setfd (ts->io, r);
					ev_io_start (&ts->io->in);
					if (ts->io->wbuf.bytes > 0)
						ev_io_start (&ts->io->out);
					ts->error_printed = false;
					break;
			}

			[ts->io tac_event:r];
		}
	}

	//
	// Никогда не сработает, но для чистоты кода оставим. Может что-то в будущем
	// изменится, чтобы не забыть
	//
	ev_timer_stop (&timer);
}

int
server_socket (int _type, struct sockaddr *_saddr, int _nonblock, void (*_on_bind)(int), int (*_sleep)(ev_tstamp))
{
	_nonblock = !!_nonblock;

	int fd;
	if ((fd = socket (_saddr->sa_family, _type, 0)) < 0)
	{
		say_syserror ("socket");
		return -1;
	}

	int one = 1;
	struct linger ling = { 0, 0 };
	if ((setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof (one)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof (one)) < 0) ||
		(setsockopt(fd, SOL_SOCKET, SO_LINGER, &ling, sizeof (ling))  < 0))
	{
		say_syserror ("setsockopt");
		goto error;
	}

	if ((_type == SOCK_STREAM) && (_saddr->sa_family == AF_INET))
	{
		if (setsockopt (fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof (one)) < 0)
		{
			say_syserror ("setsockopt");
			goto error;
		}
	}

	if (ioctl (fd, FIONBIO, &_nonblock) < 0)
	{
		say_syserror ("ioctl");
		goto error;
	}

#if OCT_CHILDREN
	int keepalive_count = 0;
#endif

	char buf[22] = {0};
	const char* saddr_str = saddrtoa (_saddr, buf);
	int saddr_size = (_saddr->sa_family == AF_INET) ? sizeof (struct sockaddr_in) : sizeof(struct sockaddr_un);

	if (_on_bind)
		_on_bind (-1);

	//
	// Начинаем привязку сокета к адресу
	//
	u32 bind_count = 0;
	while (bind (fd, _saddr, saddr_size) < 0)
	{
		if ((errno != EADDRINUSE) || !_sleep)
		{
			say_syserror ("bind(%s)", saddr_str);
			goto error;
		}

		//
		// Раз в 10 секунд выводим сообщение о попытках биндинга
		//
		if (((bind_count++)%100) == 0)
		{
			say_syserror ("bind(%s)", saddr_str);
			say_info ("will retry binding after 1 seconds.");
		}

		//
		// Ждём с помощью переданной функции в течении десятой секунды. Здесь
		// нельзя ставить большое время ожидания, чтобы порт мог быть захвачен
		// как можно быстрее
		//
		if (_sleep (0.1) < 0)
		{
			say_warn ("%s: abort sleep on bind", __func__);
			goto error;
		}

#if OCT_CHILDREN
		//
		// it is possible to main process die while we looping here
		// so, ping it at least one time a second and die with him
		//
		if ((master_pid != getpid ()) && (keepalive_count++ > 10))
		{
			keepalive_count = 0;
			keepalive ();
		}
#endif
	}

	if (_on_bind)
		_on_bind (fd);

	if (_type == SOCK_STREAM)
	{
		if (listen (fd, cfg.backlog) < 0)
		{
			say_syserror ("listen");
			goto error;
		}
	}

	if (_saddr->sa_family == AF_UNIX)
		say_info ("bound to UNIX/%s", saddr_str);
	else
		say_info ("bound to %s/%s", (_type == SOCK_STREAM) ? "TCP" : "UDP", saddr_str);

	return fd;

error:
	if (fd >= 0)
	{
		close (fd);
		if (_saddr->sa_family == AF_UNIX)
			unlink (((struct sockaddr_un*)_saddr)->sun_path);
	}

	return -1;
}

void
tcp_server_stop (struct tcp_server_state* _state)
{
	if (_state->io.fd == -1)
		return;

	if (((struct sockaddr *)&_state->saddr)->sa_family == AF_UNIX)
		unlink (((struct sockaddr_un *)&_state->saddr)->sun_path);

	ev_io_stop (&_state->io);
	close (_state->io.fd);
	_state->io.fd = -1;
}

void
tcp_server (va_list _ap)
{
	struct tcp_server_state state;
	state.io.coro = 1;
	state.addr    = va_arg(_ap, const char*);
	state.handler = va_arg(_ap, void (*)(int, void*, struct tcp_server_state*));
	state.on_bind = va_arg(_ap, void (*)(int fd));
	state.data    = va_arg(_ap, void*);

	//
	// Проверяем корректность задания адреса
	//
	if (!state.addr)
		return;
	if (atosaddr (state.addr, (struct sockaddr *)&state.saddr) < 0)
		return;

	//
	// Открываем сокет, на котором будем слушать входящие соединения
	//
	int fd;
	if ((fd = server_socket (SOCK_STREAM, (struct sockaddr*)&state.saddr, 1, state.on_bind, fiber_sleep)) < 0)
		return;
	//
	// Тип сокета
	//
	int af_inet = ((struct sockaddr *)&state.saddr)->sa_family == AF_INET;

	@try
	{
		//
		// Запускаем обработку событий на сокете входящих соединений
		//
		ev_io_init (&state.io, (void *)fiber, fd, EV_READ);
		ev_io_start (&state.io);

		//
		// Цикл приёма входящих соединений
		//
		for (;;)
		{
			//
			// Ждём входящее соединение или прерывание
			//
			void* w = yield ();
			assert (!w || (w == &state.io));
			if (!w)
			{
				assert (fiber_is_cancelled (fiber));
				return;
			}

			//
			// Принимаем входящее соединение
			//
			int cfd;
			while ((cfd = accept (fd, NULL, NULL)) > 0)
			{
				//
				// Параметр для передачи в вызовы настройки сокета
				//
				static const int one = 1;

				//
				// Не удалось установить для сокета отсутствие блокировки при
				// ожидании данных. Обрабатывать такие сокеты нельзя, так как
				// это полностью заблокирует работу инстанса. Но и останавливать
				// обработку нет смысла, возможно это временные проблемы
				//
				if (ioctl (cfd, FIONBIO, &one) < 0)
				{
					say_syserror ("ioctl");
					close (cfd);
					continue;
				}

				//
				// Для сетевых соединений
				//
				if (af_inet)
				{
					//
					// Ничего не делаем, ошибка не фатальная
					//
					if (setsockopt (cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof (one)) < 0)
						say_syserror ("setsockopt failed");
				}

				//
				// Запускаем обработку входящего соединения
				//
				state.handler (cfd, state.data, &state);

				//
				// Если обработчик запросил явную остановку обработки соединений
				// (это ещё один способ прервать обработку входящих запросов)
				//
				if (fiber_is_cancelled (fiber) || !ev_is_active (&state.io))
					return;
			}

			//
			// "Жёсткие" проблемы инстанса, останавливаем работу
			//
			if ((errno == EINVAL) || (errno == EBADF) || (errno == ENOTSOCK))
				return;

			//
			// Слишком много входящих запросов, попробуем снова через полсекунды
			//
			if (errno == EMFILE)
			{
				say_error ("can't accept, too many open files, throttling");

				//
				// Отключаем приём входящих соединений на время периода ожидания
				//
				ev_io_stop (&state.io);
				if (fiber_sleep (0.5) < 0)
				{
					assert (fiber_is_cancelled (fiber));
					return;
				}
				ev_io_start (&state.io);
				continue;
			}

			//
			// Если нас попросили повторить позже, то переходим на ожидание
			// входящих запросов
			//
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				continue;

			//
			// В случае всех прочих ошибок попробуем снова через секунду
			//
			say_syserror ("accept");
			//
			// Отключаем приём входящих соединений на время периода ожидания
			//
			ev_io_stop (&state.io);
			if (fiber_sleep (1.0) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				return;
			}
			ev_io_start (&state.io);
		}
	}
	@finally
	{
		tcp_server_stop (&state);
		say_info ("tcp_server is stopped");
	}
}

void
udp_server (va_list _ap)
{
	const char* addr = va_arg (_ap, const char*);
	void (*handler) (const char*, ssize_t, void*) = va_arg (_ap, void (*)(const char*, ssize_t, void*));
	void (*on_bind) (int) = va_arg (_ap, void (*)(int fd));
	void* data = va_arg (_ap, void*);

	//
	// Проверяем корректность адреса входящих сообщений
	//
	if (!addr)
		return;
	struct sockaddr_in saddr;
	if (atosin (addr, &saddr) < 0)
		return;

	//
	// Сокет приёма входящих сообщений
	//
	int fd;
	if ((fd = server_socket (SOCK_DGRAM, (struct sockaddr *)&saddr, 1, on_bind, NULL)) < 0)
		return;

	//
	// Максимальный размер UDP-пакета
	//
	const unsigned MAXUDPPACKETLEN = 65527 + 1; /* +1 for \0 */

#if HAVE_RECVMMSG
#ifndef RECVMMSG_VEC
#define RECVMMSG_VEC 128
#endif

	struct mmsghdr* msgvec = xcalloc (RECVMMSG_VEC, sizeof (struct mmsghdr));
	struct iovec*   iovec  = xcalloc (RECVMMSG_VEC, sizeof (struct iovec));

	char* buf = xmalloc (MAXUDPPACKETLEN*RECVMMSG_VEC);
	for (int i = 0; i < RECVMMSG_VEC; ++i)
	{
		iovec[i].iov_base = buf + MAXUDPPACKETLEN*i;
		iovec[i].iov_len  = MAXUDPPACKETLEN;

		msgvec[i].msg_hdr.msg_iov    = iovec + i;
		msgvec[i].msg_hdr.msg_iovlen = 1;
	}
#else
	char* buf = xmalloc (MAXUDPPACKETLEN);
#endif

	@try
	{
		//
		// Запускаем приём входящих сообщений
		//
		for (;;)
		{
			//
			// Бесконечно ждём получения данных или остановки нити
			//
			int w = fiber_io_ready (fd, EV_READ, 0);
			if (w < 0)
			{
				assert (fiber_is_cancelled (fiber));
				break;
			}

			ssize_t sz = 0;
#if HAVE_RECVMMSG
			while ((sz = recvmmsg (fd, msgvec, RECVMMSG_VEC, MSG_DONTWAIT, NULL)) > 0)
			{
				for (int i = 0; i < sz; ++i)
					handler (msgvec[i].msg_hdr.msg_iov->iov_base, msgvec[i].msg_len, data);
			}
#else
			while ((sz = recv (fd, buf, MAXUDPPACKETLEN, MSG_DONTWAIT)) > 0)
				handler (buf, sz, data);
#endif
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
				continue;

			say_syserror ("%s: recvfrom", __func__);
			if (fiber_sleep (1) < 0)
			{
				assert (fiber_is_cancelled (fiber));
				break;
			}

			//
			// Чистим память нити
			//
			fiber_gc ();
		}
	}
	@finally
	{
		free (buf);
		free (iovec);
		free (msgvec);
		close (fd);
	}
}

int
atosin(const char *orig, struct sockaddr_in *addr)
{
	int port;
	addr->sin_family = AF_UNSPEC;

	if (orig == NULL || *orig == 0) {
		say_warn("empty addr, using INADDR_ANY");
		addr->sin_addr.s_addr = INADDR_ANY;
		return -1;
	}

	if (strlen(orig) > 24) {
		say_error("too long addr: %s", orig);
		return -1;
	}

	char str[25];
	strncpy(str, orig, 25);
	str[24] = 0;

	char *colon = strchr(str, ':');

	if (colon != NULL) {
		*colon = 0;
		port = atoi(colon + 1); /* port is next after ':' */
	} else {
		port = atoi(str);
	}

	if (port <= 0 || port >= UINT16_MAX) {
		say_error("bad port in addr: %s", orig);
		return -1;
	}

	memset(addr, 0, sizeof(*addr));

	if (colon == NULL || colon == str) { /* "33013" ":33013" */
		addr->sin_addr.s_addr = INADDR_ANY;
	} else {
		if (inet_aton(str, &addr->sin_addr) == 0) {
			say_syserror("inet_aton");
			return -1;
		}
	}

	addr->sin_family = AF_INET;
	addr->sin_port = htons(port);
	return 0;
}

int
atosun(const char *str, struct sockaddr_un *addr)
{
	if (strlen(str) + 1 > sizeof(addr->sun_path)) {
		say_error("too long addr: %s", str);
		return -1;
	}
	addr->sun_family = AF_UNIX;
	strcpy(addr->sun_path, str);
	return 0;
}

int
atosaddr(const char *str, struct sockaddr *addr)
{
	if ((*str == '.' && *(str + 1) == '/') || *str == '/')
		return atosun(str, (struct sockaddr_un *)addr);
	else
		return atosin(str, (struct sockaddr_in *)addr);
}

const char*
sintoa (const struct sockaddr_in* _addr, char* _buf)
{
	static char buf[22] = {0}; /* strlen(xxx.xxx.xxx.xxx:yyyyy) + 1 */

	char* pbuf = _buf ?: buf;
	snprintf (pbuf, sizeof(buf), "%s:%i",
			  inet_ntoa(_addr->sin_addr), ntohs(_addr->sin_port));
	return pbuf;
}

const char*
saddrtoa (const struct sockaddr* _addr, char* _buf)
{
	switch (_addr->sa_family)
	{
		case AF_INET:
			return sintoa ((const struct sockaddr_in *)_addr, _buf);

		case AF_UNIX:
			return ((struct sockaddr_un *)_addr)->sun_path;
	}

	panic ("%s: unknown socket type:%i", __func__, _addr->sa_family);
	return NULL;
}

#if CFG_peer
static const char *
sintoname(const struct sockaddr_in *addr)
{
	static struct sockaddr_in sin;
	if (cfg.peer == NULL)
		return NULL;

	for (struct octopus_cfg_peer** c = cfg.peer; *c; ++c)
	{
		if (atosin ((*c)->addr, &sin) < 0)
			continue;

		if (memcmp (addr, &sin, sizeof (sin)) == 0)
			return (*c)->name;

		if ((*c)->feeder_port > 0)
		{
			sin.sin_port = htons ((u16)(*c)->feeder_port);
			if (memcmp (addr, &sin, sizeof (sin)) == 0)
				return (*c)->name;
		}
	}

	return NULL;
}
#endif

const char *
net_sin_name(const struct sockaddr_in *addr)
{
#if CFG_peer
	static char buf[16+22];
	const char *name = sintoname(addr);
	if (name) {
		snprintf(buf, sizeof(buf), "%s/%s", sintoname(addr), sintoa(addr, NULL));
		return buf;
	}
#endif
	return sintoa(addr, NULL);
}

const char *
net_fd_name(int fd)
{
	struct sockaddr_in peer;
	socklen_t peer_len = sizeof(peer);

	if (fd < 3)
		return NULL;

	memset(&peer, 0, peer_len);
	if (getpeername(fd, (struct sockaddr *)&peer, &peer_len) < 0)
		return NULL;

	uint32_t zero = 0;
	if (memcmp(&peer.sin_addr, &zero, sizeof(zero)) == 0)
		return NULL;

	return net_sin_name(&peer);
}

int
net_fixup_addr(char **addr, int port)
{
	if ((*addr == NULL) && (port == 0))
		return 0;

	if ((*addr == NULL) && (port > 0)) /* port override disabled addr */
		*addr = "";

	assert(*addr);

	if (port > 0)
	{
		if (strlen (*addr) == 0)
		{
			/* special case for INADDR_ANY, compat with prev. versions */
			char* tmp = malloc (16);
			sprintf (tmp, "%i", port);
			*addr = tmp;
			return 1;
		}

		int ret = 1;
		char* c = strchr (*addr, ':');
		if (c)
		{
			if (atoi (c + 1) == port) /* already fixed */
				return 0;
			*c = 0;
			ret = -1;
		}

		char *end;
		int aport = strtol (*addr, &end, 10);
		if (*end == 0)
		{
			if (aport == port) /* already fixed, INADDR_ANY special case */
				return 0;
			*addr = "";
			ret = -1;
		}

		/* len = addr + ':' + 5 digit max + \0 */
		char* tmp = malloc (strlen(*addr) + 7);
		sprintf (tmp, "%s:%i", *addr, port);
		*addr = tmp;
		return ret;
	}

	if ((port == 0) && (strlen (*addr) == 0))
	{
		*addr = NULL;
		return 1;
	}

	return 0;
}

static void netmsg_ctor(void *ptr)
{
	struct netmsg *n = ptr;
	memset(n->ref, 0, NETMSG_IOV_SIZE * sizeof(n->ref[0]));
	memset(n->iov, 0, NETMSG_IOV_SIZE * sizeof(n->iov[0]));
	n->count = 0;
}

static void __attribute__((constructor))
init_slab_cache(void)
{
	slab_cache_init(&g_netmsg_cache, sizeof(struct netmsg), SLAB_GROW, "net_io/netmsg");
	g_netmsg_cache.ctor = netmsg_ctor;
}

register_source()
