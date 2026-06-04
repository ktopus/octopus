/**
 * @file
 * @brief Функции работы с динамическим буфером
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <sys/socket.h>
#include <ctype.h>

#include <objc.h>
#include <say.h>

#include <palloc.h>
#include <vbuf.h>

/**
 * Максимальный размер буфера 256Мб
 */
#define VBUF_SIZE_MAX (256*1024*1024)

/**
 * @brief Проверка корректности указателей буфера
 */
#define vbuf_assert(_b)                                                            \
	{                                                                              \
		const struct vbuf* b = (_b);                                               \
		assert (b);                                                                \
		assert ((!b->ptr && !b->end) || (b->ptr && b->end && (b->ptr <= b->end))); \
	}

size_t
varint32_sizeof (uint32_t _v)
{
	int s = 1;

	while (_v >= (1 << 7))
	{
		_v >>= 7;
		++s;
	}

	return s;
}

const void*
varint32_load (const void* _p, uint32_t* _v)
{
	assert (_p);

	uint32_t v = 0;

	const uint8_t* p = _p;
	do
		v = (v << 7) | (*p & 0x7f);
	while ((*p++ & 0x80) && ((p - (const uint8_t*)_p) < 5));

	if (_v)
		*_v = v;
	return p;
}

void*
varint32_save (void* _p, uint32_t _v)
{
	assert (_p);

	if (_v >= (1 << 7))
	{
		if (_v >= (1 << 14))
		{
			if (_v >= (1 << 21))
			{
				if (_v >= (1 << 28))
					*(uint8_t*)(_p++) = (uint8_t)(_v >> 28) | 0x80;
				*(uint8_t*)(_p++) = (uint8_t)(_v >> 21) | 0x80;
			}
			*(uint8_t*)(_p++) = (uint8_t)((_v >> 14) | 0x80);
		}
		*(uint8_t*)(_p++) = (uint8_t)((_v >> 7) | 0x80);
	}
	*(uint8_t*)(_p++) = (uint8_t)((_v) & 0x7F);

	return _p;
}

/**
 * @brief Добавить заданное количество памяти в конец буфера при использовании
 *        пула памяти
 *
 * Использовать для пула памяти какие-либо эвристики для резервирования
 * дополнительной памяти помимо запрошенной не нужно. В большинстве случаев
 * стиль управления памятью через пул используется для временных буферов,
 * которые заполняются одним разом. Для такого случая в palloc есть достаточно
 * хороший механизм слияния последовательных кусков памяти в один. Ну а если
 * нужно, то пользователь может сам заранее задать сколько ему свободной памяти
 * необходимо.
 */
static int
vbuf_enlarge_pool (struct vbuf* _b, int _add)
{
	vbuf_assert (_b);
	assert (_b->mem);

	if (_add < -1)
	{
		_b->ptr = _b->end = NULL;
		_b->free = 0;

		return 0;
	}

	if (_add < 0)
		return VBUF_SIZE_MAX;

	int len = _b->end - _b->ptr;
	int sze = len + _b->free;
	if (_add > 0)
	{
		if ((sze + _add) > VBUF_SIZE_MAX)
			raise_fmt ("pool: can't allocate %d bytes due max size exceeded",
					   sze + _add);

		void* p = prealloc ((struct palloc_pool*)_b->mem, _b->ptr, sze, sze + _add);
		if (!p)
			raise_fmt ("pool: can't allocate %d bytes", sze + _add);
		_b->free += _add;
		_b->ptr = p;
		_b->end = p + len;
	}

	return sze + _add;
}

/**
 * @brief Основная задача -- добавить заданное количество свободной памяти
 *        в конец буфера при использовании чанков
 */
static int
vbuf_enlarge_chunk (struct vbuf* _b, int _add)
{
	vbuf_assert (_b);
	assert ((!_b->mem && !_b->ptr && !_b->end) ||
			(_b->mem && _b->ptr && _b->end && (_b->mem <= _b->ptr) &&
			 (size_t)(_b->end - _b->mem + _b->free) == pchunk_usable (_b->mem)));

	//
	// Если задано освобождение буфера
	//
	if (_add < -1)
	{
		if (_b->mem)
			pchunk_realloc (_b->mem, 0, 0);
		_b->mem = _b->ptr = _b->end = NULL;
		_b->free = 0;

		return 0;
	}

	//
	// Запрос на максимальный размер буфера
	//
	if (_add < 0)
		return VBUF_SIZE_MAX;

	//
	// Если задано увеличение свободной области памяти в конце буфера
	//
	// Мы можем здесь использовать int только с учётом ограничения на
	// максимальный размер буфера VBUF_SIZE_MAX
	//
	if (_add > 0)
	{
		//
		// Размер свободной области буфера до начала данных
		//
		int bfr = _b->ptr - _b->mem;
		//
		// Размер данных в буфере
		//
		int len = _b->end - _b->ptr;

		//
		// Проверяем ограничение на максимальный размер буфера с учётом
		// дефрагментации (bfr увеличит _b->free но ровно на столько же
		// уменьшит _add, поэтому его не учитываем)
		//
		if ((len + _b->free + _add) > VBUF_SIZE_MAX)
			raise_fmt ("chunk: can't allocate %d bytes due max size exceeded",
					   len + _b->free + _add);

		//
		// Пороги дефрагментации
		//
		// Максимальный размер данных, который считаем недорогим для memmove
		//
		const int MAX_SMALL_LEN = 64*1024;
		//
		// Минимальный размер bfr, начиная с которого имеет смысл связываться
		// с memmove даже при небольшом объёме данных в буфере
		//
		const int MIN_BFR_SMALL_LEN = 8;
		//
		// Максимальный объём данных больших MAX_SMALL_LEN, который считаем
		// приемлемым для дефрагментации без дополнительных условий по объёму
		// данных. То есть считаем что при таком объёме данных memmove по
		// любому выгоднее чем возможный mremap
		//
		const int MAX_LARGE_LEN = 1*1024*1024;
		//
		// Считаем, что при наличии более-менее приличного объёма данных
		// дефрагментация имеет смысл только если она даёт не меньше
		// заданного количества свободной памяти
		//
		const int MIN_BFR_LARGE_LEN = 4*1024;
		//
		// Если объём данных таков, что стоимость memmove относительно велика,
		// то считаем, что дефрагментация имеет смысл только при значительном
		// выигрыше по свободной памяти (bfr должен быть > 1/16 от len, это
		// инвестиция на сокращение вызовов vbuf_enlarge_chunk в будущем)
		//
		const int MIN_BFR_RATIO = 16;
		//
		// Вычисляем необходимость дефрагментации
		//
		bool do_defrag =
			//
			// Если данных нет но свободное место в начале буфера есть, то
			// дефрагментация предельно дёшева и делаем её всегда (это очень
			// частый случай, когда мы переходим к получению новых запросов
			// от клиента после полной выгрузки предыдущих запросов из буфера)
			//
			((bfr > 0) && (len == 0)) ||
			//
			// Если общий размер буфера без дефрагментации превысит лимит то
			// дефрагментация нужна в любом случае (здесь мы учитываем, что без
			// дефрагментации у нас в начале буфера останется bfr байт и размер
			// _add не уменьшится, так как увеличения _b->free не будет)
			//
			((bfr + len + _b->free + _add) > VBUF_SIZE_MAX) ||
			//
			// Если есть и данные и свободное место в начале буфера, то всё
			// зависит от выгодности дефрагментации
			//
			(
				//
				// Если в начале буфера есть более-менее нормальное количество
				// свободного места а данных мало то всегда дефрагментируем (это
				// и сокращение вызовов mremap и инвестиция в уменьшение количества
				// вызовов vbuf_enlarge_chunk в будущем)
				//
				((bfr > MIN_BFR_SMALL_LEN) && (len < MAX_SMALL_LEN)) ||
				//
				// Если выигрыш от дефрагментации составляет более 4Кб и либо
				// объём данных меньше предельно выгодного для memmove либо
				// выигрыш от дефрагментации существенно выше затрат на memmove
				// с точки зрения инвестиций в будущее то тоже дефрагментируем
				//
				((bfr > MIN_BFR_LARGE_LEN) && ((len < MAX_LARGE_LEN) || ((bfr*MIN_BFR_RATIO) > len)))
			);

		//
		// Дефрагментируем буфер с коррекцией параметров изменения его
		// размера
		//
		if (do_defrag)
		{
			//
			// Выполняем дефрагментацию
			//
			if (len > 0)
				memmove (_b->mem, _b->ptr, len);
			_b->free += bfr;
			_b->ptr = _b->mem;
			_b->end = _b->ptr + len;

			//
			// Уменьшаем потребность в расширении на размер добавленного
			// места из начала буфера. Здесь допустимо что _add станет
			// отрицательным, то есть всё запрошенное увеличение размера
			// свободного пространства в конце буфера с запасом покрыто
			// перемещённой свободной областью из начала буфера
			//
			_add -= bfr;

			//
			// Свободное место из начала буфера переехало в конец
			//
			bfr = 0;
		}

		//
		// Если есть потребность в изменении размера буфера в большую
		// или меньшую сторону
		//
		if (_add != 0)
		{
			//
			// Перераспределяем память. pchunk_realloc сам отследит нужно ли
			// её в принципе перераспределять и как это лучше сделать. Если
			// памяти не хватает то паникуем. Это общая реакция octopus на
			// нахватку оперативки
			//
			// Передаваемый в pchunk_realloc размер всегда положителен, так
			// как отрицательным _add может стать только после вычитания из
			// него положительного bfr, а bfr мы при этом добавили к изначально
			// неотрицательному _b->free. Ну а len всегда неотрицателен по
			// определению. При этом новый размер буфера может получиться меньше
			// текущего размера и это нормально. В этом случае pchunk_realloc
			// может по своему разумению начать сокращать размер памяти под
			// буфер оптимизируя таким образом общее использование памяти
			//
			void* nmem = pchunk_realloc (_b->mem, bfr + len, bfr + len + _b->free + _add);
			if (!nmem)
				panic ("%s: can't allocate %d bytes", __func__, len + _b->free + _add);

			//
			// Коррекцию свободного места в буфере надо делать всегда,
			// так как даже оставшись на том же месте чанк мог изменить
			// размер (как в большую так и в меньшую сторону) и при этом
			// мы не знаем как именно он его изменил и изменил ли вообще,
			// поэтому необходимо запросить новый доступный размер памяти
			//
			_b->free = pchunk_usable (nmem) - len - bfr;
			//
			// А вот указатели нужно корректировать только если память
			// переехала. Но поскольку операция копеечная, то тоже
			// делаем эту коррекцию всегда
			//
			_b->mem = nmem;
			_b->ptr = _b->mem + bfr;
			_b->end = _b->ptr + len;
		}
	}

	//
	// Возвращаем текущий размер буфера
	//
	return _b->end - _b->mem + _b->free;
}

/**
 * @brief Добавить заданное количество памяти в конец фиксированного буфера
 */
static int
vbuf_enlarge_fixed (struct vbuf* _b, int _add)
{
	vbuf_assert (_b);
	assert (_b->mem && _b->ptr && _b->end && (_b->mem <= _b->ptr));

	//
	// Если задано освобождение буфера
	//
	if (_add < -1)
	{
		_b->free += _b->end - _b->mem;
		_b->ptr = _b->mem;
		_b->end = _b->mem;
	}
	//
	// Добавление свободной памяти в конце буфера можно выполнить только
	// его дефрагментацией
	//
	// Дефрагментацию нужно выполнять всегда, так как данная функция
	// вызывается только когда в конце буфера не хватает свободной
	// памяти
	//
	else if (_add > 0)
	{
		//
		// Размер свободной области буфера до начала данных
		//
		int bfr = _b->ptr - _b->mem;
		//
		// Размер данных в буфере
		//
		int len = _b->end - _b->ptr;

		//
		// Если свободной области памяти недостаточно
		//
		if (bfr < _add)
			raise_fmt ("fixed: buffer %d size is less than requested %d bytes",
					   len + _b->free + bfr, len + _b->free + _add);

		//
		// Дефрагментируем буфер
		//
		if (len  > 0)
			memmove (_b->mem, _b->ptr, len);
		_b->free += bfr;
		_b->ptr   = _b->mem;
		_b->end   = _b->ptr + len;
	}

	//
	// Максимальный размер буфера равен текущему размеру и не может
	// быть изменён
	//
	return _b->end - _b->mem + _b->free;
}

void
vbuf_ro (struct vbuf* _b, const void* _data, int _len)
{
	assert (_b);
	assert (_data || (!_data && (_len == 0)));

	bzero (_b, sizeof (*_b));
	_b->ptr = (void*)_data;
	_b->end = (void*)_data + _len;
}

void
vbuf_rwpool (struct vbuf* _b, struct palloc_pool* _pool)
{
	assert (_b);

	bzero (_b, sizeof (*_b));
	_b->enlarge = vbuf_enlarge_pool;
	_b->mem = _pool;
}

void
vbuf_rwchunk (struct vbuf* _b)
{
	assert (_b);

	bzero (_b, sizeof (*_b));
	_b->enlarge = vbuf_enlarge_chunk;
}

void
vbuf_rwfixed (struct vbuf* _b, void* _buf, int _size)
{
	assert (_b);
	assert (_buf && (_size > 0));

	bzero (_b, sizeof (*_b));
	_b->mem = _buf;
	_b->ptr = _buf;
	_b->end = _buf;
	_b->free = _size;
	_b->enlarge = vbuf_enlarge_fixed;
}

int
vbuf_type (struct vbuf* _b)
{
	assert (_b);

	if (_b->enlarge == vbuf_enlarge_pool)
		return VBUF_TYPE_RWPOOL;
	if (_b->enlarge == vbuf_enlarge_chunk)
		return VBUF_TYPE_RWCHUNK;
	if (_b->enlarge == vbuf_enlarge_fixed)
		return VBUF_TYPE_RWFIXED;
	return VBUF_TYPE_RO;
}

void
vbuf_mv (struct vbuf* _to, struct vbuf* _from)
{
	vbuf_assert (_to);
	vbuf_assert (_from);

	vbuf_destroy (_to);
	*_to = *_from;
	bzero (_from, sizeof (*_from));
}

void
vbuf_destroy (struct vbuf* _b)
{
	vbuf_assert (_b);

	if (_b->enlarge)
		_b->enlarge (_b, -2);
	bzero (_b, sizeof (*_b));
}

bool
vbuf_isro (const struct vbuf* _b)
{
	vbuf_assert (_b);

	return !_b->enlarge;
}

int
vbuf_size (const struct vbuf* _b)
{
	vbuf_assert (_b);

	if (_b->enlarge)
		return _b->enlarge ((void*)_b, 0);
	return _b->end - _b->ptr + _b->free;
}

int
vbuf_len (const struct vbuf* _b)
{
	vbuf_assert (_b);

	return _b->end - _b->ptr;
}

int
vbuf_free (const struct vbuf* _b)
{
	vbuf_assert (_b);

	return _b->free;
}

int
vbuf_off (const struct vbuf* _b, const void* _p)
{
	vbuf_assert (_b);
	assert ((!_b->ptr && !_b->end && !_p) ||
			(_b->ptr && _b->end && _p && (_b->ptr <= _p) && (_p <= _b->end)));

	return _p - _b->ptr;
}

void*
vbuf_at (const struct vbuf* _b, int _off)
{
	vbuf_assert (_b);
	assert ((_off >= 0) && _off < (_b->end - _b->ptr));

	return _b->ptr + _off;
}

void
vbuf_can_read (struct vbuf* _b, int _n)
{
	vbuf_assert (_b);

	if ((_n < 0) || (vbuf_len (_b) < _n))
		raise_fmt ("can't read %d bytes, vbuf too short", _n);
}

void
vbuf_read_atend (struct vbuf* _b, const char* _e)
{
	if (vbuf_len (_b) != 0)
		raise_fast (_e ?: "vbuf not empty");
}

bool
vbuf_enough (struct vbuf* _b, int _req)
{
	vbuf_assert (_b);
	assert (_req > 0);

	if (_b->enlarge)
		return (vbuf_len (_b) + _req) <= _b->enlarge (_b, -1);
	return false;
}

void
vbuf_ensure (struct vbuf* _b, int _req)
{
	assert (_b);
	assert (_req > 0);

	//
	// Если памяти в конце буфера не хватает
	//
	if ((int)_b->free < _req)
	{
		//
		// Попытка расширить буфер "только для чтения"
		//
		if (!_b->enlarge)
			raise_fmt ("%s: can't enlarge read only vbuf", __func__);

		//
		// Добавляем в конец буфера недостающую память
		//
		_b->enlarge (_b, _req - _b->free);
	}
}

void
vbuf_reset (struct vbuf* _b)
{
	vbuf_assert (_b);

	_b->free += _b->end - _b->ptr;
	_b->end   = _b->ptr;
}

void
vbuf_ltrim (struct vbuf* _b, int _diff)
{
	vbuf_assert (_b);
	assert (_diff >= 0);

	_diff = MIN (_diff, _b->end - _b->ptr);
	_b->ptr += _diff;
}

void
vbuf_rtrim (struct vbuf* _b, int _diff)
{
	vbuf_assert (_b);
	assert (_diff >= 0);

	_diff = MIN (_diff, _b->end - _b->ptr);
	_b->free += _diff;
	_b->end  -= _diff;
}

void*
vbuf_append (struct vbuf* _b, const void* _data, int _len)
{
	vbuf_assert (_b);

	//
	// Гарантируем наличие свободного места в буфере. Добавляем
	// один дополнительный байт для завершающего нуля, который
	// не будет учтён в размере буфера, но будет добавлен после
	// последнего добавленного байта. Это удобно при использовании
	// буфера для формирования текста, чтобы сразу получить C-строку
	//
	vbuf_ensure (_b, _len + 1);

	//
	// Если заданы данные
	//
	if (_data)
	{
		//
		// Копируем их в буфер
		//
		memcpy (_b->end, _data, _len);

		//
		// Замыкаем данные в буфере (после добавления новых данных этот
		// ноль будет перезаписан)
		//
		*(((char*)_b->end) + _len) = '\0';
	}

	//
	// Начало области данных в буфере
	//
	void* p = _b->end;

	//
	// Маркируем данную область буфера как занятую
	//
	_b->end  += _len;
	_b->free -= _len;

	//
	// Возвращаем указатель на начало области данных
	//
	return p;
}

void*
vbuf_append_lit (struct vbuf* _b, const char* _s)
{
	vbuf_assert (_b);
	assert (_s);

	return vbuf_append (_b, _s, strlen (_s));
}

void*
vbuf_append_f (struct vbuf* _b, const void* _f)
{
	uint32_t size = 0;
	const void* end = varint32_load (_f, &size);
	end += size;

	return vbuf_append (_b, _f, end - _f);
}

void*
vbuf_vprintf (struct vbuf* _b, const char* _format, va_list _ap)
{
	vbuf_assert (_b);
	assert (_format);

	//
	// Копия входных параметров
	//
	va_list ap_copy;
	va_copy (ap_copy, _ap);

	//
	// Печатаем строку в свободную область буфера
	//
	int free = vbuf_free (_b);
	int plen = vsnprintf ((char*)_b->end, free, _format, _ap);

	//
	// Если размера свободной области буфера оказалось недостаточно, то
	// увеличиваем её и снова печатаем строку
	//
	if (free < (plen + 1))
	{
		vbuf_ensure (_b, plen + 1);
		free = vbuf_free (_b);
		plen = vsnprintf ((char*)_b->end, free, _format, ap_copy);
	}

	//
	// Проматываем буфер за напечатанную строку
	//
	void* p = vbuf_append (_b, NULL, plen);

	//
	// Чистим скопированные параметры
	//
	va_end (ap_copy);
	return p;
}

void*
vbuf_printf (struct vbuf* _b, const char* _format, ...)
{
	vbuf_assert (_b);
	assert (_format);

	va_list args;
	va_start (args, _format);
	void* p = vbuf_vprintf (_b, _format, args);
	va_end (args);

	return p;
}

void*
vbuf_putc (struct vbuf* _b, char _c)
{
	vbuf_assert (_b);

	vbuf_ensure (_b, 2);
	char* p = _b->end;
	p[0] = _c;
	p[1] = '\0';

	_b->end  += 1;
	_b->free -= 1;
	return p;
}

static const char g_hex[] = "0123456789ABCDEF";

void*
vbuf_putx (struct vbuf* _b, char _c)
{
	vbuf_assert (_b);

	vbuf_ensure (_b, 3);
	char* p = _b->end;
	p[0] = g_hex[((uint8_t)_c) >> 4];
	p[1] = g_hex[((uint8_t)_c) & 0x0f];
	p[2] = '\0';

	_b->end  += 2;
	_b->free -= 2;
	return p;
}

void*
vbuf_putxs (struct vbuf* _b, const char* _s, size_t _len)
{
	vbuf_assert (_b);

	vbuf_ensure (_b, 2*_len + 1);
	char* p = _b->end;
	char* v = _b->end;
	char* e = _b->end + 2*_len;
	for (; v != e; ++_s, v += 2)
	{
		v[0] = g_hex[((uint8_t)(*_s)) >> 4];
		v[1] = g_hex[((uint8_t)(*_s)) & 0x0f];
	}
	*e = '\0';

	_b->end   = e;
	_b->free -= 2*_len;
	return p;
}

static void*
vbuf_putu_i (struct vbuf* _b, uint32_t _u, bool _zp)
{
	char d[] = "0000000000";
	int p = 9;
	do
	{
		uint32_t n = _u/10;
		d[p] = (_u - 10*n) + '0';
		_u = n;
		--p;
	}
	while (_u > 0);

	if (!_zp)
		return vbuf_append (_b, d + p + 1, 9 - p);
	return vbuf_append (_b, d + 1, 9);
}

void*
vbuf_putu (struct vbuf* _b, uint32_t _u)
{
	vbuf_assert (_b);

	return vbuf_putu_i (_b, _u, false);
}

void*
vbuf_puti (struct vbuf* _b, int32_t _i)
{
	vbuf_assert (_b);
	void* p = _b->end;

	if (_i < 0)
	{
		vbuf_putc (_b, '-');
		_i = -_i;
	}

	vbuf_putu_i (_b, (uint32_t)_i, false);
	return p;
}

void*
vbuf_putul (struct vbuf* _b, uint64_t _u)
{
	vbuf_assert (_b);
	void* p = _b->end;

	const uint64_t e9 = (uint64_t)1e9;
	bool zp = false;
	if (_u >= e9*e9)
	{
		uint64_t v = _u/(e9*e9);
		_u -= v*(e9*e9);
		vbuf_putu_i(_b, (uint32_t)v, false);
		zp = true;
	}

	if (_u >= e9)
	{
		uint64_t v = _u/e9;
		_u -= v*e9;
		vbuf_putu_i (_b, (uint32_t)v, zp);
		zp = true;
	}

	vbuf_putu_i (_b, (uint32_t)_u, zp);
	return p;
}

void*
vbuf_putl (struct vbuf* _b, int64_t _i)
{
	vbuf_assert (_b);
	void* p = _b->end;

	if (_i < 0)
	{
		vbuf_putc (_b, '-');
		_i = -_i;
	}

	vbuf_putul (_b, (uint64_t)_i);
	return p;
}

ssize_t
vbuf_recv (int _fd, struct vbuf* _b)
{
	vbuf_assert (_b);

	ssize_t r = recv (_fd, _b->end, vbuf_free (_b), 0);
	if (r > 0)
	{
		_b->end  += r;
		_b->free -= r;
	}

	return r;
}

void*
vbuf_read_bytes (struct vbuf* _b, uint32_t _n)
{
	vbuf_can_read (_b, _n);

	void* p = _b->ptr;
	_b->ptr += _n;
	return p;
}

const char*
vbuf_read_u8cstring (struct vbuf* _b)
{
	vbuf_assert (_b);

	uint8_t slen = vbuf_read_u8 (_b);
	if (slen == 0)
		return NULL;

	const char* s = vbuf_read_bytes (_b, slen);
	if (s[slen - 1] != '\0')
		raise_fmt ("string '%.*s' is not '\\0' terminated", (int)slen, s);

	return s;
}

const char*
vbuf_read_u16cstring (struct vbuf* _b)
{
	vbuf_assert (_b);

	uint16_t slen = vbuf_read_u16 (_b);
	if (slen == 0)
		return NULL;

	const char* s = vbuf_read_bytes (_b, slen);
	if (s[slen - 1] != '\0')
		raise_fmt ("string '%.*s' is not '\\0' terminated", (int)slen, s);

	return s;
}

uint32_t
vbuf_read_varint32 (struct vbuf* _b)
{
	vbuf_assert (_b);

	uint32_t v = 0;

	//
	// Здесь нельзя пользоваться varint32_load, так как нужно контролировать
	// выход за пределы конца данных в буфере
	//
	uint8_t* p = _b->ptr;
	for (; (p < (uint8_t*)_b->end) && ((p - (uint8_t*)_b->ptr) < 5); v <<= 7, ++p)
	{
		v |= *p & 0x7f;

		if ((*p & 0x80) == 0)
		{
			_b->ptr = p + 1;
			return v;
		}
	}

	if (p == _b->end)
		raise_fmt ("can't read varint32, vbuf too short");

	if ((v > ((uint32_t)0xffffffff >> 7)) || ((*p & 0x80) != 0))
		raise_fmt ("bad varint32");

	v |= *p & 0x7f;
	_b->ptr = p + 1;
	return v;
}

void*
vbuf_read_f (struct vbuf* _b)
{
	vbuf_assert (_b);

	void* p = _b->ptr;
	vbuf_read_bytes (_b, vbuf_read_varint32 (_b));
	return p;
}

/**
 * @name Блок функций для доступа к типизированного чтения данных из буфера
 *
 * @warning получение доступа к данным в буфере через указатель корректно
 *          работает только для x86. На ARM будет alignment fault. Для
 *          портируемости нужно использовать memcpy, но пока не заморачиваемся
 *          кроме как на x86 octopus не используется.
 */
/** @{*/
/**
 * @brief Шаблон функции чтения из буфера целых без знака
 */
#define vbuf_read_u(bits)                              \
	uint##bits##_t vbuf_read_u##bits (struct vbuf* _b) \
	{                                                  \
		vbuf_assert (_b);                              \
		vbuf_can_read (_b, bits/8);                    \
		uint##bits##_t r = *(uint##bits##_t*)_b->ptr;  \
		vbuf_ltrim (_b, bits/8);                       \
		return r;                                      \
	}

vbuf_read_u(8)
vbuf_read_u(16)
vbuf_read_u(32)
vbuf_read_u(64)

/**
 * @brief Шаблон функции чтения из буфера целых со знаком
 */
#define vbuf_read_i(bits)                             \
	int##bits##_t vbuf_read_i##bits (struct vbuf* _b) \
	{                                                 \
		vbuf_assert (_b);                             \
		vbuf_can_read (_b, bits/8);                   \
		int##bits##_t r = *(int##bits##_t*)_b->ptr;   \
		vbuf_ltrim (_b, bits/8);                      \
		return r;                                     \
	}

vbuf_read_i(8)
vbuf_read_i(16)
vbuf_read_i(32)
vbuf_read_i(64)

/**
 * @brief Шаблон функций чтения из буфера беззнаковых целых разной
 *        битности записанных в виде пар {длина/BER, значение}
 */
#define vbuf_read_fu(bits)                                  \
	uint##bits##_t vbuf_read_fu##bits (struct vbuf* _b)     \
	{                                                       \
		vbuf_assert (_b);                                   \
		vbuf_can_read (_b, bits/8);                         \
		if (*(uint8_t*)_b->ptr != bits/8)                   \
			raise_fmt ("bad field");                        \
		uint##bits##_t r = *(uint##bits##_t*)(_b->ptr + 1); \
		_b->ptr += bits/8 + 1;                              \
		return r;                                           \
	}

vbuf_read_fu(8)
vbuf_read_fu(16)
vbuf_read_fu(32)
vbuf_read_fu(64)

/**
 * @brief Шаблон функций чтения из буфера целых со знаком разной
 *        битности записанных в виде пар {длина/BER, значение}
 */
#define vbuf_read_fi(bits)                                \
	int##bits##_t vbuf_read_fi##bits(struct vbuf* _b)     \
	{                                                     \
		vbuf_assert (_b);                                 \
		vbuf_can_read (_b, bits/8);                       \
		if (*(uint8_t*)_b->ptr != bits/8)                 \
			raise_fmt ("bad field");                      \
		int##bits##_t r = *(int##bits##_t*)(_b->ptr + 1); \
		_b->ptr += bits/8 + 1;                            \
		return r;                                         \
	}

vbuf_read_fi(8)
vbuf_read_fi(16)
vbuf_read_fi(32)
vbuf_read_fi(64)

/**
 * @brief Шаблон функций записи в буфер целого без знака
 */
#define vbuf_write_u(bits)                                        \
	void* vbuf_write_u##bits (struct vbuf* _b, uint##bits##_t _v) \
	{                                                             \
		vbuf_assert (_b);                                         \
		vbuf_ensure (_b, bits/8);                                 \
		void* p = _b->end;                                        \
		*(uint##bits##_t*)_b->end = _v;                           \
		_b->end  += bits/8;                                       \
		_b->free -= bits/8;                                       \
		return p;                                                 \
	}

vbuf_write_u(8)
vbuf_write_u(16)
vbuf_write_u(32)
vbuf_write_u(64)

/**
 * @brief Шаблон функций записи в буфер целого со знаком
 */
#define vbuf_write_i(bits)                                       \
	void* vbuf_write_i##bits (struct vbuf* _b, int##bits##_t _v) \
	{                                                            \
		vbuf_assert (_b);                                        \
		vbuf_ensure (_b, bits/8);                                \
		void* p = _b->end;                                       \
		*(int##bits##_t*)_b->end = _v;                           \
		_b->end  += bits/8;                                      \
		_b->free -= bits/8;                                      \
		return p;                                                \
	}

vbuf_write_i(8)
vbuf_write_i(16)
vbuf_write_i(32)
vbuf_write_i(64)

/**
 * @brief Шаблон функции записи в буфер целого без знака в виде
 *        пары {длина/BER, значение}
 */
#define vbuf_write_fu(bits)                                        \
	void* vbuf_write_fu##bits (struct vbuf* _b, uint##bits##_t _v) \
	{                                                              \
		assert (_b);                                               \
		vbuf_ensure (_b, bits/8 + 1);                              \
		void* p = _b->end;                                         \
		*(uint8_t*)_b->end = bits/8;                               \
		*(uint##bits##_t*)(_b->end + 1) = _v;                      \
		_b->end  += bits/8 + 1;                                    \
		_b->free -= bits/8 + 1;                                    \
		return p;                                                  \
	}

vbuf_write_fu(8)
vbuf_write_fu(16)
vbuf_write_fu(32)
vbuf_write_fu(64)

/**
 * @brief Шаблон функции записи в буфер целого со знаком в виде
 *        пары {длина/BER, значение}
 */
#define vbuf_write_fi(bits)                                       \
	void* vbuf_write_fi##bits (struct vbuf* _b, int##bits##_t _v) \
	{                                                             \
		assert (_b);                                              \
		vbuf_ensure (_b, bits/8 + 1);                             \
		void* p = _b->end;                                        \
		*(uint8_t*)_b->end = bits/8;                              \
		*(int##bits##_t*)(_b->end + 1) = _v;                      \
		_b->end  += bits/8 + 1;                                   \
		_b->free -= bits/8 + 1;                                   \
		return p;                                                 \
	}

vbuf_write_fi(8)
vbuf_write_fi(16)
vbuf_write_fi(32)
vbuf_write_fi(64)
/** @}*/

void*
vbuf_write_u8cstring (struct vbuf* _b, const char* _s)
{
	vbuf_assert (_b);

	int slen = _s ? (strlen (_s) + 1) : 0;
	if ((slen + 1) > UINT8_MAX)
		raise_fmt ("can't pack string '%s' len into 8bit", _s);

	void* p = _b->end;
	vbuf_write_u8 (_b, slen);
	if (slen > 0)
		vbuf_append (_b, _s, slen);
	return p;
}

void*
vbuf_write_u16cstring (struct vbuf* _b, const char* _s)
{
	vbuf_assert (_b);

	int slen = _s ? (strlen (_s) + 1) : 0;
	if ((slen + 1) > UINT16_MAX)
		raise_fmt ("can't pack string '%s' len into 16bit", _s);

	void* p = _b->end;
	vbuf_write_u16 (_b, slen);
	if (slen > 0)
		vbuf_append (_b, _s, slen);
	return p;
}

void*
vbuf_write_varint32 (struct vbuf* _b, uint32_t _v)
{
	//
	// Проверяем, что буфер имеет достаточно памяти для сохранения
	// максимального значения числа. Если памяти в буфере не достаточно,
	// то буфер будет переаллоцирован с резервированием достаточного
	// количества памяти
	//
	// Здесь можно было бы использовать varint32_sizeof вместо задания
	// максимально возможного размера, однако это привело бы к
	// дополнительным вычислениям при сомнительной экономии памяти
	//
	vbuf_ensure (_b, 5);

	void* p = _b->end;
	uint8_t* end = varint32_save (_b->end, _v);
	_b->free -= end - (uint8_t*)_b->end;
	_b->end   = end;
	return p;
}

void*
vbuf_write_fs (struct vbuf* _b, const uint8_t* _s, uint32_t _n)
{
	void* p = _b->end;
	vbuf_write_varint32 (_b, _n);
	vbuf_append (_b, _s, _n);
	return p;
}

int
vbuf_parsenames (struct vbuf* _out, const char* _s, int _slen, int _smax)
{
	assert (_out);
	assert ((_smax > 0) && (_smax < (UINT8_MAX + 1)));

	//
	// Входной буфер
	//
	struct vbuf in;
	vbuf_ro (&in, _s, _slen);

	//
	// Резервируем место под идентификаторы
	//
	vbuf_ensure (_out, vbuf_len (&in));

	//
	// Очередной идентификатор
	//
	int     off = 0;
	uint8_t len = 0;

	//
	// Общее количество идентификаторов
	//
	int n = 0;
	while (vbuf_len (&in) > 0)
	{
		//
		// Очередной символ из буфера
		//
		uint8_t ch = vbuf_read_u8 (&in);
		//
		// Если это допустимый символ идентификатора
		//
		if ((ch == '_') || (isascii (ch) && isalnum (ch)))
		{
			//
			// Если это первый символ нового идентификатора то резервируем
			// в буфере место для его длины с запоминанием её позиции
			//
			if (len == 0)
			{
				off = vbuf_len (_out);
				vbuf_write_u8 (_out, 0);
			}

			//
			// Пишем символ идентификатора в буфер
			//
			vbuf_write_u8 (_out, ch);
			++len;

			//
			// Если превышен лимит на размер идентификатора
			//
			if (len >= _smax)
			{
				say_error ("%s: memcached name len (%i) limit exceeded", __func__,
						   _smax);
				return -1;
			}
		}

		//
		// Иначе если шёл набор символов идентификатора
		//
		else if (len > 0)
		{
			//
			// Запоминаем длину идентификатора
			//
			*(uint8_t*)(_out->ptr + off) = len;
			//
			// Увеличиваем общее число идентификаторов
			//
			++n;

			//
			// Начинаем новый идентификатор
			//
			off = 0;
			len = 0;
		}
	}

	//
	// Если входной буфер закончился на наборе символов идентификатора
	//
	if (len > 0)
	{
		//
		// Запоминаем длину идентификатора
		//
		*(uint8_t*)(_out->ptr + off) = len;
		//
		// Увеличиваем общее число идентификаторов
		//
		++n;
	}

	//
	// Возвращаем общее количество идентификаторов
	//
	return n;
}

int
vbuf_parseshards (struct vbuf* _out, const char* _s, int _slen, int _smax)
{
	assert (_out);
	assert ((_smax > 0) && (_smax < (UINT16_MAX + 1)));

	//
	// Входной буфер
	//
	struct vbuf in;
	vbuf_ro (&in, _s, _slen);

	//
	// Резервируем достаточно места под идентификаторы шардов
	//
	vbuf_ensure (_out, vbuf_len (&in));

	//
	// Очередной идентификатор
	//
	int sid = -1;

	//
	// Общее количество идентификаторов
	//
	int n = 0;
	while (vbuf_len (&in) > 0)
	{
		//
		// Очередной символ из буфера
		//
		uint8_t ch = vbuf_read_u8 (&in);

		//
		// Если это очередная цифра идентификатора
		//
		if (isdigit (ch))
		{
			//
			// Новое значение идентификатора
			//
			sid = ((sid < 0) ? 0 : sid*10) + (ch - '0');
			//
			// Проверяем его
			//
			if ((sid < 0) || (sid >= _smax))
			{
				say_error ("%s: wrong shard id %i", __func__, sid);
				return -1;
			}
		}

		//
		// Иначе если набран идентификатор то пишем его в буфер
		//
		else if (sid >= 0)
		{
			vbuf_write_u16 (_out, (uint16_t)sid);
			sid = -1;
			++n;
		}
	}

	//
	// Если входной буфер закончился но при этом последний идентификатор
	// не был записан в буфер
	//
	if (sid >= 0)
	{
		vbuf_write_u16 (_out, (uint16_t)sid);
		sid = -1;
		++n;
	}

	//
	// Возвращаем общее количество идентификаторов
	//
	return n;
}

int
tlv_add (struct vbuf* _b, uint16_t _tag)
{
	vbuf_assert (_b);

	//
	// Смещение от начала данных буфера до заголовка
	//
	int off = vbuf_len (_b);

	//
	// Добавляем в буфер и заполняем заголовок tlv-структуры
	//
	struct tlv* tlv = vbuf_append (_b, NULL, sizeof (struct tlv));
	tlv->tag = _tag;
	tlv->len = 0;

	//
	// Возвращаем смещение
	//
	return off;
}

void
tlv_end (struct vbuf* _b, int _off)
{
	vbuf_assert (_b);

	//
	// Указатель на заголовок в буфере
	//
	struct tlv* tlv = vbuf_at (_b, _off);

	//
	// Размер данных tlv-структуры равен текущему размеру данных в
	// буфере минус смещение заголовка tlv-структуры и минус размер
	// этого заголовка
	//
	tlv->len = vbuf_len (_b) - _off - sizeof (*tlv);
}

char*
vbuf2hex (const struct vbuf* _b, struct palloc_pool* _pool)
{
	vbuf_assert (_b);

	const uint8_t* data = _b->ptr;
	int len = vbuf_len (_b);

	char* out = palloc (_pool, len*3 + 1);
	char* p = out;
	for (int i = 0; i < len; ++i, p += 3)
	{
		uint8_t c = data[i];
		p[0] = g_hex[c >> 4];
		p[1] = g_hex[c & 0x0f];
		p[2] = ' ';
	}

	*p = '\0';
	return out;
}

register_source ()
