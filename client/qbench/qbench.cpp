#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <cctype>
#include <cinttypes>
#include <cmath>
#include <cassert>
#include <iostream>
#include <iomanip>
#include <string_view>
#include <exception>
#include <atomic>
#include <limits>
#include <vector>
#include <future>
#include <thread>
#include <chrono>

typedef uint8_t  u8;
typedef uint16_t u16;
typedef uint32_t u32;
typedef uint64_t u64;
typedef int8_t   i8;
typedef int16_t  i16;
typedef int32_t  i32;
typedef int64_t  i64;

/**
 * @name Одиночные команды
 */
/** @{*/
const u32 ADD_ITEM     = 20;
const u32 GET_ACTIVE   = 21;
const u32 DELETE_ITEMS = 22;
const u32 UPDATE_ITEMS = 24;
const u32 GET_ITEMS    = 28;
const u32 FULL_UPDATE  = 30;
const u32 ADD_DATA     = 34;
const u32 QUEUE_STAT   = 36;
/** @}*/

/**
 * @name Сценарии
 */
/** @{*/
/**
 * @brief Получить заданное число активных сообщений и удалить их
 */
const u32 GET_ACTIVE_DELETE = 128;
/**
 * @brief Получить заданное число активных сообщений и обовить их время
 */
const u32 GET_ACTIVE_UPDATE = 129;
/**
 * @brief Получить заданное число активных сообщений и обовить их время
 *        и данные
 */
const u32 GET_ACTIVE_FULL_UPDATE = 130;
/** @}*/

/**
 * @name Коды ошибок
 */
/** @{*/
const u8 QUEUED_LOGIC_ERROR           = 1;
const u8 QUEUED_WRONG_ITEM            = 2;
const u8 QUEUED_MEM_ALLOCATION_FAILED = 3;
const u8 QUEUED_UNKNOWN_QUEUE         = 4;
const u8 QUEUED_REQ_ALREADY_PROCESSED = 8;
const u8 QUEUED_ITEMS_LOCKED          = 9;
const u8 QUEUED_WRONG_REQUEST         = 10;
const u8 QUEUED_BAD_REQUEST_LENGTH    = 11;

const u8 QUEUED_NO_ACTIVE_ITEMS           = 5;
const u8 QUEUED_INSUFFICIENT_ACTIVE_COUNT = 6;
const u8 QUEUED_WRONG_ID                  = 7;
/** @}*/

/**
 * @brief Глобальный счётчик общего числа выполненных запросов
 *        для всех задач
 */
static std::atomic<int> g_current_request = 0;

/**
 * @brief Манипулятор для вывода заданной строки в виде набора байт
 *        в шестнадцатеричном виде
 */
struct __Pbuf
{
	const std::string_view& sv;
};

/**
 * @brief Конструктор манипулятора
 */
inline __Pbuf
pbuf (const std::string_view& _sv)
{
	return __Pbuf{_sv};
}

/**
 * @brief Реализация манипулятора
 */
static std::ostream&
operator<< (std::ostream& _os, const __Pbuf& _pb)
{
	for (auto i = _pb.sv.begin (); i != _pb.sv.end (); ++i)
	{
		if (i != _pb.sv.begin ())
			_os << ' ';
		_os << "0x" << std::hex << std::setfill ('0') << std::setw (2) << ((u32)(unsigned char)*i) << std::dec;
	}

	return _os;
}

/**
 * @brief Шаблон статистической переменной
 *
 * Данная переменная служит для накопления статистики измеряемой
 * величины и расчёта - числа измерений, среднего значения величины,
 * стандартного отклонения, минимального и максимального значений
 * величины.
 *
 * Конструктор копирования и оператор присваивания не определены для
 * обеспечения тривиальности данного класса чтобы его можно было
 * использовать вместе с std::atomic.
 */
template<typename _V = double>
class StatValue
{
	std::size_t m_count; //!< Счётчик измерений
	_V m_amount;  //!< Сумма значений
	_V m_amount2; //!< Сумма квадратов значений
	_V m_min;     //!< Минимальное значение
	_V m_max;     //!< Максимальное значение

public:
	StatValue () : m_count (0), m_amount (_V ()), m_amount2 (_V ()), m_min (_V ()), m_max (_V ())
	{}

	StatValue (const _V& _v) : m_count (1), m_amount (_v), m_amount2 (_v*_v), m_min (_v), m_max (_v)
	{}

	StatValue (std::size_t _count, const _V& _amount, const _V& _amount2, const _V& _min, const _V& _max) :
		m_count (_count), m_amount (_amount), m_amount2 (_amount2), m_min (_min), m_max (_max)
	{}

	StatValue& reset ()
	{
		m_count   = 0;
		m_amount  = _V ();
		m_amount2 = _V ();
		m_min     = _V ();
		m_max     = _V ();

		return *this;
	}

	StatValue& operator= (const _V& _v)
	{
		m_count   = 1;
		m_amount  = _v;
		m_amount2 = _v*_v;
		m_min     = _v;
		m_max     = _v;

		return *this;
	}

	StatValue& operator+= (const _V& _v)
	{
		if (m_count == 0)
		{
			m_count   = 1;
			m_amount  = _v;
			m_amount2 = _v*_v;
			m_min     = _v;
			m_max     = _v;
		}
		else
		{
			m_count   += 1;
			m_amount  += _v;
			m_amount2 += _v*_v;
			m_min     = std::min (m_min, _v);
			m_max     = std::max (m_max, _v);
		}

		return *this;
	}

	StatValue& operator+= (const StatValue& _v)
	{
		if (_v.m_count > 0)
		{
			if (m_count == 0)
			{
				m_count   = _v.m_count;
				m_amount  = _v.m_amount;
				m_amount2 = _v.m_amount2;
				m_min     = _v.m_min;
				m_max     = _v.m_max;
			}
			else
			{
				m_count   += _v.m_count;
				m_amount  += _v.m_amount;
				m_amount2 += _v.m_amount2;
				m_min     = std::min (m_min, _v.m_min);
				m_max     = std::max (m_max, _v.m_max);
			}
		}

		return *this;
	}

	/**
	 * @brief Количество измерений
	 */
	std::size_t count () const
	{
		return m_count;
	}

	/**
	 * @brief Накопленная сумма значений
	 */
	_V amount () const
	{
		return m_amount;
	}

	/**
	 * @brief Накопленная сумма квадратов значений
	 */
	_V amount2 () const
	{
		return m_amount2;
	}

	/**
	 * @brief Среднее значение
	 */
	_V avg () const
	{
		return (m_count == 0) ? _V () : m_amount/m_count;
	}

	/**
	 * @brief Стандартное отклонение
	 *
	 * Поскольку для расчёта стандартного отклонения используется функция sqrt, то
	 * результат вызвращается всегда типа double.
	 */
	double stddev () const
	{
		_V vavg = avg ();

		return (m_count == 0) ? 0.0 : std::sqrt (std::fabs ((double)m_amount2/m_count - (double)vavg*(double)vavg));
	}

	/**
	 * @brief Минимальное значение
	 */
	_V min () const
	{
		return (m_count == 0) ? _V () : m_min;
	}

	/**
	 * @brief Максимальное значение
	 */
	_V max () const
	{
		return (m_count == 0) ? _V () : m_max;
	}
};

/**
 * @brief Сложение двух статистических переменных
 */
template<typename _T>
inline StatValue<_T>
operator+ (const StatValue<_T>& _v0, const StatValue<_T>& _v1)
{
	StatValue<_T> v (_v0);
	v += _v1;
	return v;
}

/**
 * @brief Шаблон буфера для записи/чтения данных
 *
 * Данный буфер оптимизирован для использования с произвольным
 * аллокатором памяти и предназначен для уменьшения операций
 * распределения/удаления памяти. Новый блок памяти распределяется
 * только в случае если в текущем полностью отсутствует место под
 * новые данные (и в начале и в конце буфера). Если места достаточно,
 * то имеющиеся данные просто смещаются в начало буфера и свободная
 * область получается объединением областей из начала и конца буфера.
 * При стандартном использовании, когда данные то пишутся в буфер то
 * обратно читаются из него это позволяет автоматически определить
 * оптимальный размер буфера при котором память практически перестаёт
 * распределяться. При этом в случае полного вычитывания данных из
 * буфера перед следующей записью полностью отсутствуют операции
 * перемещения областей памяти, что выводит использование такого
 * буфера на максимум эффективности.
 *
 * Использование в качестве параметра аллокатора позволяет адаптировать
 * буфер под разные стратегии работы с памятью (например реализовать
 * аллокатор для palloc и использовать буфер с аллокацией во врЕменном
 * пуле памяти).
 */
template<typename _A = std::allocator<u8>>
class tbuf
{
public:
	/**
	 * @brief Тип аллокатора для управления памятью буфера
	 *
	 * Поскольку аллокатор -- это просто стратегия выделения памяти то
	 * используем rebind чтобы гарантировать, что аллокатор для tbuf
	 * будет выделять память строго нужного нам типа вне зависимости
	 * от того, каков был исходный тип данных аллокатора.
	 *
	 * Тип аллокатора вынесен в публичный доступ для того, чтобы можно
	 * было объявить переменную аллокатор и создавать буфера, связанные
	 * с одним и тем же аллокатором.
	 */
	typedef typename _A::template rebind<u8>::other alloc_type;

private:
	//
	// Буфер нельзя копировать
	//
	tbuf (const tbuf&);
	tbuf& operator= (const tbuf&);

	/**
	 * @brief Аллокатор для распределения памяти буфера
	 *
	 * Поскольку здесь может быть использован аллокатор с состоянием,
	 * то используем переменную.
	 */
	alloc_type m_alloc;

	/**
	 * @brief Блок памяти для буфера
	 */
	u8* m_mem;

	/**
	 * @brief Начало занятой области памяти в буфере
	 *
	 * С этой позиции будет выполняться чтение данных из буфера.
	 */
	u32 m_ptr;

	/**
	 * @brief Размер занятой области памяти в буфере
	 */
	u32 m_len;

	/**
	 * @brief Размер свободной области памяти от конца занятой области
	 *        и до конца памяти буфера
	 *
	 * В эту область будет выполняться запись данных в буфер начиная
	 * с позиции m_ptr + m_len.
	 */
	u32 m_free;

	/**
	 * @brief Флаги текущего состояния буфера
	 */
	u32 m_flags;

	/**
	 * @brief Признак того, что область памяти под данные управляется
	 *        самим буфером
	 */
	static const u8 FLAG_MEM_ALLOCATED = 1 << 0;

	/**
	 * @brief Размер распределённой памяти
	 */
	u32 allocated ()
	{
		return (m_mem && (m_flags&FLAG_MEM_ALLOCATED)) ? m_ptr + m_len + m_free : 0;
	}

	/**
	 * @brief Проверить наличие заданного размера области данных
	 */
	void read_must_have (size_t _len) const
	{
		if (_len > m_len)
			throw std::runtime_error ("out of buffer at read");
	}

public:
	tbuf (const alloc_type& _a, void* _mem = NULL, u32 _len = 0, u32 _free = 0) :
		m_alloc (_a),
		m_mem ((u8*)_mem),
		m_ptr (0),
		m_len (_mem ? _len : 0),
		m_free (_mem ? _free : 0),
		m_flags (0)
	{}

	tbuf (void* _mem = NULL, u32 _len = 0, u32 _free = 0) :
		m_alloc (alloc_type ()),
		m_mem ((u8*)_mem),
		m_ptr (0),
		m_len (_mem ? _len : 0),
		m_free (_mem ? _free : 0),
		m_flags (0)
	{}

	~tbuf ()
	{
		u32 sze = allocated ();
		if (sze > 0)
			m_alloc.deallocate (m_mem, sze);
	}

	/**
	 * @brief Указатель на начало занятой области буфера
	 */
	const void* ptr () const
	{
		return m_mem + m_ptr;
	}

	/**
	 * @brief Размер занятой области буфера
	 */
	u32 len () const
	{
		return m_len;
	}

	/**
	 * @brief Размер свободной памяти в конце буфера
	 */
	u32 free () const
	{
		return m_free;
	}

	/**
	 * @brief Общий размер свободной памяти в буфере
	 *
	 * Чтобы сделать данную область памяти непрерывной без аллокации
	 * нового блока памяти можно вызвать:
	 *     b.ensure (b.afree ());
	 *
	 * После данного вызова занятая область памяти будет гарантировано
	 * располагаться с начала буфера а вся имеющаяся свободная память
	 * будет располаться за занятой до конца буфера.
	 */
	u32 afree () const
	{
		return m_ptr + m_free;
	}

	/**
	 * @brief Гарантировать наличие заданного количества свободной
	 *        памяти в буфере для записи данных
	 *
	 * @return указатель на начало свободной области памяти размером
	 *         не менее @a _free, расположенной сразу за занятой зоной
	 *         буфера
	 */
	void* ensure (size_t _free);

	/**
	 * @brief Полностью очистить буфер с возможным изменением его
	 *        размера
	 */
	void reset (u32 _size = 0);

	/**
	 * @brief "Прочитать" и исключить из буфера область данных заданного
	 *        размера
	 *
	 * @return указатель на прочитанную область буфера. Указатель будет
	 *         валидным до тех пор, пока в буфер не будут записаны новые
	 *         данные или не будет вызван метод ensure
	 */
	const void* read_bytes (u32 _len)
	{
		read_must_have (_len);

		const void* p = ptr ();
		m_ptr += _len;
		m_len -= _len;

		return p;
	}

	/**
	 * @brief Скопировать в буфер заданную область памяти
	 *
	 * @return указатель на начало скопированной области в буфере.
	 *         Указатель будет валидным до тех пор, пока в буфер не
	 *         будут записаны новые данные или не будет вызван метод
	 *         ensure
	 *
	 * Параметр @a _p может быть равен NULL, в этом случае в буфере
	 * резервируется область памяти заданного размера без её начальной
	 * инициализации. Такой подход можно так же использовать если буфер
	 * используется для записи данные вне его собственных методов и
	 * нужно просто отметить область записанных данных как занятую.
	 */
	void* write_bytes (u32 _len, const void* _p = NULL)
	{
		void* p = ensure (_len);
		if (_p)
			memcpy (p, _p, _len);
		m_len  += _len;
		m_free -= _len;

		return p;
	}

	/**
	 * @brief Преобразование указателя в позицию в буфере относительно
	 *        начала записанных данных
	 *
	 * Данный метод позволяет получить позицию в буфере не зависящую
	 * от положения данных в буфере и размещения памяти самого буфера.
	 * Таким образом можно запомнить положение ранее распределённого
	 * блока данных в буфере, чтобы затем записать в него какие-то
	 * данные уже после дополнительных записей.
	 */
	u32 at (const void* _p) const
	{
		if ((_p < (m_mem + m_ptr)) || (_p >= (m_mem + m_ptr + m_len)))
			throw std::runtime_error ("out of buffer");

		return (const u8*)_p - m_mem - m_ptr;
	}

	/**
	 * @brief Преобразование позиции в буфере относительно начала
	 *        записанных данных в указатель с проверкой длины
	 *
	 * Если длина равна нулю, то считаем до конца буфера
	 */
	void* at (u32 _p, u32 _len)
	{
		if (_len == 0)
			_len = len () - _p;

		read_must_have (_p + _len);
		return m_mem + m_ptr + _p;
	}

	/**
	 * @brief Аналогичная const версия фунции
	 */
	const void* at (u32 _p, u32 _len) const
	{
		if (_len == 0)
			_len = len () - _p;

		read_must_have (_p + _len);
		return m_mem + m_ptr + _p;
	}

	/**
	 * @brief Преобразование позиции в буфере относительно начала
	 *        записанных данных в указатель на заданный тип
	 */
	template<typename _T>
	_T* at (u32 _p)
	{
		return reinterpret_cast<_T*> (at (_p, sizeof (_T)));
	}

	/**
	 * @brief Преобразование позиции в буфере относительно начала
	 *        записанных данных в указатель на заданный тип
	 */
	template<typename _T>
	const _T* at (u32 _p) const
	{
		return reinterpret_cast<const _T*> (at (_p, sizeof (_T)));
	}

	/**
	 * @brief Прочитать из буфера данные заданного типа
	 */
	template<typename _T>
	const _T& read ()
	{
		return *reinterpret_cast<const _T*> (read_bytes (sizeof (_T)));
	}

	/**
	 * @brief Записать в буфер данные заданного типа
	 */
	template<typename _T>
	_T& write (const _T& _v)
	{
		return *reinterpret_cast<_T*> (write_bytes (sizeof (_v), &_v));
	}
};

template<typename _A>
void*
tbuf<_A>::ensure (size_t _free)
{
	//
	// Если уже имеющейся свободной памяти в конце буфера не хватает
	//
	if (free () < _free)
	{
		//
		// Текущая память буфера с её размером
		//
		u8* mem = m_mem;
		u32 sze = allocated ();

		//
		// Если общей свободной памяти в буфере не хватает, то
		// распределяем новый буфер необходимого размера
		//
		if (afree () < _free)
		{
			m_flags |= FLAG_MEM_ALLOCATED;
			m_free = _free - m_ptr;
			m_mem  = m_alloc.allocate (m_ptr + m_len + m_free);
		}

		//
		// Если в буфере были какие-то данные, то переносим их в
		// начало области памяти буфера
		//
		// Таким образом даже если новой памяти распределено не
		// было свободная область памяти сливается в один блок.
		// В типовом варианте использования буфера, когда сначала
		// в пустом буфере формируется набор данных, затем он
		// полностью используется а затем формируется новый набор
		// после некоторого периода адаптации размера буфера никакого
		// перемещения данных вообще не будет происходить, а просто
		// будет выполняться перевычисление размеров и позиций
		//
		if (mem && (m_len > 0))
			memmove (m_mem, mem + m_ptr, m_len);
		m_free += m_ptr;
		m_ptr   = 0;

		//
		// Если была распределена новая память под буфер и предыдущая
		// память находилась под управлением буфера то удаляем её
		//
		if ((mem != m_mem) && (sze > 0))
			m_alloc.deallocate (mem, sze);
	}

	//
	// Начало свободной области памяти за занятым блоком размером
	// больше или равной _free
	//
	return m_mem + m_ptr + m_len;
}

template<typename _A>
void
tbuf<_A>::reset (u32 _size)
{
	//
	// Очищаем буфер от данных
	//
	m_free += m_ptr + m_len;
	m_ptr   = 0;
	m_len   = 0;

	//
	// Если задано изменение размера памяти буфера
	//
	if ((_size > 0) && (m_free != _size))
	{
		//
		// Текущая память буфера с её размером
		//
		u8* mem = m_mem;
		u32 sze = allocated ();

		//
		// Распределяем новую память
		//
		m_flags |= FLAG_MEM_ALLOCATED;
		m_mem  = m_alloc.allocate (_size);
		m_free = _size;

		//
		// Освобождаем предыдущий блок
		//
		if (sze > 0)
			m_alloc.deallocate (mem, sze);
	}
}

/**
 * @brief Проверка что аргумент является целым числом
 */
static bool
checkint (const char* _a, bool _noneg = true)
{
	assert (_a);

	for (int a = 0; a < strlen (_a); ++a)
	{
		if (a == 0)
		{
			if (_a[a] == '+')
			{
				if (strlen (_a) < 2)
					return false;
				continue;
			}
			if (_a[a] == '-')
			{
				if (_noneg)
					return false;
				if (strlen (_a) < 2)
					return false;
				continue;
			}
		}

		if (!std::isdigit (_a[a], std::locale ()))
			return false;
	}
	return true;
}

/**
 * @brief Код ошибки в виде описания
 */
static const char*
decode_retcode (u8 _rcode)
{
	switch (_rcode)
	{
		case 0:
			return "OK";

		case QUEUED_LOGIC_ERROR:
			return "logic error";

		case QUEUED_WRONG_ITEM:
			return "wrong item";

		case QUEUED_MEM_ALLOCATION_FAILED:
			return "mem allocation failed";

		case QUEUED_UNKNOWN_QUEUE:
			return "unknown queue";

		case QUEUED_REQ_ALREADY_PROCESSED:
			return "req allready processed";

		case QUEUED_ITEMS_LOCKED:
			return "items locked";

		case QUEUED_WRONG_REQUEST:
			return "wrong request";

		case QUEUED_BAD_REQUEST_LENGTH:
			return "bad request length";

		case QUEUED_NO_ACTIVE_ITEMS:
			return "no active items";

		case QUEUED_INSUFFICIENT_ACTIVE_COUNT:
			return "insufficient active count";

		case QUEUED_WRONG_ID:
			return "wrong id";
	}

	return "unknown";
}

/**
 * @brief Генератор идентификаторов запросов
 *
 * По большому счёту идентификатор запросов нужен для привязки ответов
 * на пакет запросов отправленных по одному соединению. Между несколькими
 * соединениями идентификаторы могут пересекаться. Однако удобнее иметь
 * общую функцию генерации идентификаторов запросов и поэтому используем
 * глобальный генератор. Более сложные методы генерации идентификаторов
 * запросов (типа генераторов случайных чисел) использовать нет смысла.
 *
 * Даже такой генератор идентификаторов запросов можно было бы не
 * использовать поскольку мы никогда не генерируем запросы пачками
 * а всегда дожидаемся ответа на ранее отправленный одиночный запрос,
 * но пусть всё же будет так, накладные расходы невелики.
 */
static u32
get_sync ()
{
	static std::atomic<u32> g_sync = 0;

	u32 sync;
	while ((sync = ++g_sync) == 0)
		;

	return sync;
}

/**
 * @brief Вывести подсказку по использованию программы
 */
static void
usage (const char* _argv[])
{
	std::cerr << "usage: " << _argv[0] << " <addr> <port> <connect num> <request num> <cmd>" << std::endl;
	std::cerr << "\tsingle:" << std::endl;
	std::cerr << "\t\taddi <PID> (0 - auto) <RID> (0 - auto) <QID> <MID> (0 - auto) <ATS> (0 - now) [<data>]" << std::endl;
	std::cerr << "\t\tgeta <QID> [count]" << std::endl;
	std::cerr << "\t\tdeli <QID> <MID>[ ...]" << std::endl;
	std::cerr << "\t\tupdi <QID> <ATS> <ATS type> (0 - ATS (0 - now), 1 - now+ATS, 2 - now-ATS) <MID>[ ...]" << std::endl;
	std::cerr << "\t\tgeti <QID> <MID>[ ...]" << std::endl;
	std::cerr << "\t\tfupd <QID> <ATS> (0 - now, -1 - don't update TS) <<MID> [<data>]>[ ...]" << std::endl;
	std::cerr << "\t\taddd <QID> <MID> <data>" << std::endl;
	std::cerr << "\t\tstat <QID>" << std::endl;
	std::cerr << "\tsequences:" << std::endl;
	std::cerr << "\t\tgeta+deli <QID> [count (0 - auto)]" << std::endl;
	std::cerr << "\t\tgeta+updi <QID> [count (0 - auto) [<ATS> [<ATS type> (0 - ATS (0 - now), 1 - now+ATS, 2 now-ATS)]]]" << std::endl;
	std::cerr << "\t\tgeta+fupd <QID> [count (0 - auto) [<ATS> (0 - now, -1 - don't update TS) [<data>]]]" << std::endl;
}

/**
 * @brief Проверить наличие полного IProto-сообщения в буфере
 */
static inline bool
tbuf_iproto_full (const tbuf<>& _b)
{
	return
		(_b.len () >= (3*sizeof (u32) + sizeof (u8))) &&
		(_b.len () >= (3*sizeof (u32) + *_b.at<u32> (sizeof (u32))));
}

/**
 * @brief Проверить параметры командной строки и преобразовать текстовое
 *        представление команды в код
 */
static int
check_args (int _argc, const char* _argv[])
{
	if (_argc < 6)
		throw std::runtime_error ("total number of args can't be less than 5");

	if (strcasecmp (_argv[5], "addi") == 0)
	{
		if ((_argc != 11) && (_argc != 12))
			throw std::runtime_error ("addi number of args must be 5 or 6");
		return ADD_ITEM;
	}
	else if (strcasecmp (_argv[5], "geta") == 0)
	{
		if ((_argc != 7) && (_argc != 8))
			throw std::runtime_error ("geta number of args must be 1 or 2");
		return GET_ACTIVE;
	}
	else if (strcasecmp (_argv[5], "deli") == 0)
	{
		if (_argc < 8)
			throw std::runtime_error ("deli number of args must be equal or greater than 2");
		return DELETE_ITEMS;
	}
	else if (strcasecmp (_argv[5], "updi") == 0)
	{
		if (_argc < 10)
			throw std::runtime_error ("updi number of args must be equal or greater than 4");
		return UPDATE_ITEMS;
	}
	else if (strcasecmp (_argv[5], "geti") == 0)
	{
		if (_argc < 8)
			throw std::runtime_error ("geti number of args must be equal or greater than 2");
		return GET_ITEMS;
	}
	else if (strcasecmp (_argv[5], "fupd") == 0)
	{
		if (_argc < 9)
			throw std::runtime_error ("fupd number of args must be equal or greater than 3");
		return FULL_UPDATE;
	}
	else if (strcasecmp (_argv[5], "addd") == 0)
	{
		if (_argc != 9)
			throw std::runtime_error ("addd number of args must be 3");
		return ADD_DATA;
	}
	else if (strcasecmp (_argv[5], "stat") == 0)
	{
		if (_argc != 7)
			throw std::runtime_error ("stat number of args must be 1");
		return QUEUE_STAT;
	}
	else if (strcasecmp (_argv[5], "geta+deli") == 0)
	{
		if ((_argc != 7) && (_argc != 8))
			throw std::runtime_error ("geta+deli number of args must be 1 or 2");
		return GET_ACTIVE_DELETE;
	}
	else if (strcasecmp (_argv[5], "geta+updi") == 0)
	{
		if ((_argc != 7) && (_argc != 8) && (_argc != 9) && (_argc != 10))
			throw std::runtime_error ("geta+updi number of args must be 1, 2, 3, or 4");
		return GET_ACTIVE_UPDATE;
	}
	else if (strcasecmp (_argv[5], "geta+fupd") == 0)
	{
		if ((_argc != 7) && (_argc != 8) && (_argc != 9) && (_argc != 10))
			throw std::runtime_error ("geta+fupd number of args must be 1, 2, 3, or 4");
		return GET_ACTIVE_FULL_UPDATE;
	}

	return -1;
}

/**
 * @brief Кодирование запроса из параметров командной строки
 *
 * При задании параметра @a _b == NULL работает как проверка валидности
 * параметров для команды, чтобы не делать отдельную функцию.
                                                                                                   */
static ssize_t
write_req (tbuf<>* _b, u32 _cmd, int _argc, const char* _argv[])
{
	//
	// msg_code+shard_id_full (u32)
	//
	if (_b)
	{
		switch (_cmd)
		{
			case ADD_ITEM:
			case GET_ACTIVE:
			case DELETE_ITEMS:
			case UPDATE_ITEMS:
			case GET_ITEMS:
			case FULL_UPDATE:
			case ADD_DATA:
			case QUEUE_STAT:
				_b->write<u32> (_cmd);
				break;

			case GET_ACTIVE_DELETE:
			case GET_ACTIVE_UPDATE:
			case GET_ACTIVE_FULL_UPDATE:
				_b->write<u32> (GET_ACTIVE);
				break;
		}
	}

	//
	// data_len (u32). Здесь только резервируем место. Запоминаем
	// не указатель а позицию в буфере относительно начала записанных
	// данных, так как память в буфере может перераспределяться и
	// смещаться в процессе последующих операций записи
	//
	u32 plen = 0;
	if (_b)
		plen = _b->at (_b->write_bytes (sizeof (u32)));

	//
	// sync (u32)
	//
	if (_b)
		_b->write<u32> (get_sync ());

	//
	// Проверяем или пишем данные запроса
	//
	switch (_cmd)
	{
		case ADD_ITEM:
			//
			// PID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("PID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
			{
				static std::hash<std::thread::id> hasher;
				u32 pid = atoi (_argv[0]);
				if (pid == 0)
					pid = hasher (std::this_thread::get_id ());
				_b->write<u32> (pid);
			}

			//
			// RID
			//
			if (!_b && !checkint (_argv[1]))
				throw std::runtime_error (std::string ("RID is not a nonnegative integer: ") + _argv[1]);
			if (_b)
			{
				static std::atomic<u32> next_rid = 0;
				u32 rid = atoi (_argv[1]);
				if (rid == 0)
					rid = next_rid++;
				_b->write<u32> (rid);
			}

			//
			// QID
			//
			if (!_b && !checkint (_argv[2]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[2]);
			if (_b)
				_b->write<u16> (atoi (_argv[2]));

			//
			// MID
			//
			if (!_b && !checkint (_argv[3]))
				throw std::runtime_error (std::string ("MID is not a nonnegative integer: ") + _argv[3]);
			if (_b)
				_b->write<u64> (strtoull (_argv[3], NULL, 10));

			//
			// ATS
			//
			if (!_b && !checkint (_argv[4]))
				throw std::runtime_error (std::string ("ATS is not a nonnegative integer: ") + _argv[4]);
			if (_b)
				_b->write<u32> (atoi (_argv[4]));

			//
			// Запись дополнительных данных сообщения
			//
			if (_b)
			{
				//
				// Длина пишется всегда
				//
				u16 len = 0;
				if (_argc == 6)
					len = strlen (_argv[5]);
				_b->write<u16> (len);

				//
				// Данные
				//
				if (len > 0)
					_b->write_bytes (len, _argv[5]);
			}
			break;

		case DELETE_ITEMS:
		case GET_ITEMS:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// count
			//
			if (_b)
				_b->write<u32> (_argc - 1);

			//
			// MIDs
			//
			for (int a = 1; a < _argc; ++a)
			{
				if (!_b && !checkint (_argv[a]))
					throw std::runtime_error (std::string ("MID is not a nonnegative integer: ") + _argv[a]);
				if (_b)
					_b->write<u64> (strtoull (_argv[a], NULL, 10));
			}
			break;

		case UPDATE_ITEMS:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// ATS
			//
			if (!_b && !checkint (_argv[1]))
				throw std::runtime_error (std::string ("ATS is not a nonnegative integer: ") + _argv[1]);
			if (_b)
				_b->write<u32> (atoi (_argv[1]));

			{
				//
				// type of ATS
				//
				if (!_b && !checkint (_argv[2]))
					throw std::runtime_error (std::string ("type is not a nonnegative integer: ") + _argv[2]);
				u8 type = atoi (_argv[2]);
				if (!_b && (type != 0) && (type != 1) && (type != 2))
					throw std::runtime_error (std::string ("type is not a 0, 1 or 2: ") + _argv[2]);

				//
				// count
				//
				if (_b)
					_b->write<u32> (_argc - 3);

				//
				// MIDs
				//
				for (int a = 3; a < _argc; ++a)
				{
					if (!_b && !checkint (_argv[a]))
						throw std::runtime_error (std::string ("MID is not a nonnegative integer: ") + _argv[a]);
					if (_b)
						_b->write<u64> (strtoull (_argv[a], NULL, 10));
				}

				if (_b && (type > 0))
					_b->write<u8> (type);
			}
			break;

		case FULL_UPDATE:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// ATS (может быть равен -1)
			//
			{
				if (!_b && !checkint (_argv[1], false))
					throw std::runtime_error (std::string ("ATS is not an integer: ") + _argv[1]);
				int ats = atoi (_argv[1]);
				if (!_b && (ats < 0) && (ats != -1))
					throw std::runtime_error (std::string ("ATS must be nonnegative integer or -1: ") + _argv[1]);
				if (_b)
					_b->write<u32> ((u32)ats);
			}

			//
			// count
			//
			if (_b)
				_b->write<u32> ((_argc - 2)/2 + (_argc - 2)%2);

			//
			// MIDs и данные
			//
			for (int a = 2; a < _argc; a += 2)
			{
				if (!_b && !checkint (_argv[a]))
					throw std::runtime_error (std::string ("MID is not a nonnegative integer: ") + _argv[a]);
				if (_b)
					_b->write<u64> (strtoull (_argv[a], NULL, 10));

				u16 len = 0;
				if ((a + 1) < _argc)
					len = strlen (_argv[a + 1]);
				if (_b)
					_b->write<u16> (len);
				if (_b && (len > 0))
					_b->write_bytes (len, _argv[a + 1]);
			}
			break;

		case ADD_DATA:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// MID
			//
			if (!_b && !checkint (_argv[1]))
				throw std::runtime_error (std::string ("MID is not a nonnegative integer: ") + _argv[1]);
			if (_b)
				_b->write<u64> (strtoull (_argv[1], NULL, 10));

			//
			// Данные
			//
			{
				u16 len = strlen (_argv[2]);
				if (!_b && (len == 0))
					throw std::runtime_error ("No data");
				if (_b)
				{
					_b->write<u16> (len);
					_b->write_bytes (len, _argv[2]);
				}
			}

			break;

		case QUEUE_STAT:
			//
			// version
			//
			if (_b)
				_b->write<u8> (1);

			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));
			break;

		case GET_ACTIVE:
		case GET_ACTIVE_DELETE:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// count
			//
			if (_argc > 1)
			{
				if (!_b && !checkint (_argv[1]))
					throw std::runtime_error (std::string ("count is not a nonnegative integer: ") + _argv[1]);
				if (_b)
					_b->write<u32> (atoi (_argv[1]));
			}
			else
			{
				if (_b)
					_b->write<u32> (0);
			}
			break;

		case GET_ACTIVE_UPDATE:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// count
			//
			if (_argc > 1)
			{
				if (!_b && !checkint (_argv[1]))
					throw std::runtime_error (std::string ("count is not a nonnegative integer: ") + _argv[1]);
				if (_b)
					_b->write<u32> (atoi (_argv[1]));
			}
			else
			{
				if (_b)
					_b->write<u32> (0);
			}

			//
			// Дополнительные параметры здесь только проверяем, писаться они
			// будут в дополнительный запрос при обработке ответа на запрос
			// GET_ACTIVE
			//
			// ATS
			//
			if ((_argc > 2) && !_b && !checkint (_argv[2]))
				throw std::runtime_error (std::string ("ATS is not a nonnegative integer: ") + _argv[2]);
			//
			// type of ATS
			//
			if (_argc > 3)
			{
				if (!_b && !checkint (_argv[3]))
					throw std::runtime_error (std::string ("type is not a nonnegative integer: ") + _argv[3]);
				u8 type = atoi (_argv[3]);
				if (!_b && (type != 0) && (type != 1) && (type != 2))
					throw std::runtime_error (std::string ("type is not a 0, 1 or 2: ") + _argv[3]);
			}
			break;

		case GET_ACTIVE_FULL_UPDATE:
			//
			// QID
			//
			if (!_b && !checkint (_argv[0]))
				throw std::runtime_error (std::string ("QID is not a nonnegative integer: ") + _argv[0]);
			if (_b)
				_b->write<u16> (atoi (_argv[0]));

			//
			// count
			//
			if (_argc > 1)
			{
				if (!_b && !checkint (_argv[1]))
					throw std::runtime_error (std::string ("count is not a nonnegative integer: ") + _argv[1]);
				if (_b)
					_b->write<u32> (atoi (_argv[1]));
			}
			else
			{
				if (_b)
					_b->write<u32> (0);
			}

			//
			// Дополнительные параметры здесь только проверяем, писаться они
			// будут в дополнительный запрос при обработке ответа на запрос
			// GET_ACTIVE
			//
			// ATS (может быть равен -1)
			//
			if (_argc > 2)
			{
				if (!_b && !checkint (_argv[2], false))
					throw std::runtime_error (std::string ("ATS is not an integer: ") + _argv[2]);
				int ats = atoi (_argv[2]);
				if (!_b && (ats < 0) && (ats != -1))
					throw std::runtime_error (std::string ("ATS must be nonnegative integer or -1: ") + _argv[2]);
			}
			break;

		default:
			throw std::runtime_error (std::string ("Unimplemented command: ") + std::to_string (_cmd));
			break;
	}

	//
	// Итоговый размер данных запроса
	//
	if (_b)
		*(_b->at<u32> (plen)) = _b->len () - (3*sizeof (u32));

	//
	// Полный размер запроса
	//
	return _b ? _b->len () : -1;
}

/**
 * @brief Дождаться ответа и загрузить его в заданный буфер
 */
static bool
recv_reply (int _fd, tbuf<>& _b)
{
	ssize_t n = 0;
	do
	{
		//
		// Из-за того, что порядок вычисления аргументов при вызове
		// процедуры в C/C++ от конца к началу приходится сначала
		// резервировать место под буфер и запоминать его в отдельной
		// переменной а уже потом вызывать процедуру приёма данных
		//
		void* buf = _b.ensure (1024);
		n = read (_fd, buf, _b.free ());
		//
		// Маркируем область памяти с принятыми данными как занятую
		// никак её не модифицируя
		//
		if (n > 0)
			_b.write_bytes (n);
	}
	while ((n > 0) && !tbuf_iproto_full (_b));
	return n > 0;
}

/**
 * @brief Декодирование и вывод ответа
 *
 * При обработке ответа может быть выполнен дополнительный запрос
 * и обработан ответ с использованием того же буфера.
 */
static bool
decode_reply (int _fd, u32 _cmd, int _argc, const char* _argv[], tbuf<>& _b, std::ostream* _os)
{
	try
	{
		//
		// msg_code+shard_id_full (u32)
		//
		auto msg = _b.read<u32> ();
		switch (_cmd)
		{
			case ADD_ITEM:
			case GET_ACTIVE:
			case DELETE_ITEMS:
			case UPDATE_ITEMS:
			case FULL_UPDATE:
			case GET_ITEMS:
			case ADD_DATA:
			case QUEUE_STAT:
				if (msg != _cmd)
				{
					if (_os)
						*_os << "mismatch reply: " << msg << " with CMD:" << _cmd << std::endl;
					return false;
				}
				break;

			case GET_ACTIVE_DELETE:
				switch (msg)
				{
					case GET_ACTIVE:
					case DELETE_ITEMS:
						break;

					default:
						if (_os)
							*_os << "mismatch reply: " << msg << " with CMD:" << _cmd << std::endl;
						return false;
				}
				break;

			case GET_ACTIVE_UPDATE:
				switch (msg)
				{
					case GET_ACTIVE:
					case UPDATE_ITEMS:
						break;

					default:
						if (_os)
							*_os << "mismatch reply: " << msg << " with CMD:" << _cmd << std::endl;
						return false;
				}
				break;

			case GET_ACTIVE_FULL_UPDATE:
				switch (msg)
				{
					case GET_ACTIVE:
					case FULL_UPDATE:
						break;

					default:
						if (_os)
							*_os << "mismatch reply: " << msg << " with CMD:" << _cmd << std::endl;
						return false;
				}
				break;
		}

		//
		// data_len (u32)
		//
		/*auto len = */_b.read<u32> ();

		//
		// sync (u32)
		//
		/*auto sync = */_b.read<u32> ();

		//
		// ret_code (u8)
		//
		auto rcode = _b.read<u8> ();

		//
		// Анализируем код результата
		//
		switch (rcode)
		{
			case 0:
				if (_os)
					*_os << (u32)rcode << " (" << decode_retcode (rcode) << ')' << std::endl;
				break;

			case QUEUED_LOGIC_ERROR:
			case QUEUED_WRONG_ITEM:
			case QUEUED_MEM_ALLOCATION_FAILED:
			case QUEUED_UNKNOWN_QUEUE:
			case QUEUED_REQ_ALREADY_PROCESSED:
			case QUEUED_ITEMS_LOCKED:
			case QUEUED_WRONG_REQUEST:
			case QUEUED_BAD_REQUEST_LENGTH:
				{
					auto len = _b.len ();
					auto buf = _b.read_bytes (len);
					if (_os)
					{
						*_os << "err: " << (u32)rcode << " (" << decode_retcode (rcode) << ')';
						if (len > 0)
							*_os << ' ' << std::string_view ((const char*)buf, len);
						*_os << std::endl;
					}
				}
				return true;

			case QUEUED_NO_ACTIVE_ITEMS:
			case QUEUED_INSUFFICIENT_ACTIVE_COUNT:
			case QUEUED_WRONG_ID:
				{
					auto len = _b.len ();
					auto buf = _b.read_bytes (len);
					if (_os)
					{
						*_os << "wrn: " << (u32)rcode << " (" << decode_retcode (rcode) << ')';
						if (len > 0)
							*_os << ' ' << std::string_view ((const char*)buf, len);
						*_os << std::endl;
					}
				}
				break;
		}

		//
		// Декодируем данные ответа в зависимости от команды
		//
		switch (_cmd)
		{
			case ADD_ITEM:
				{
					auto mid = _b.read<u64> ();
					if (_os)
						*_os << mid << std::endl;
				}
				break;

			case DELETE_ITEMS:
			case UPDATE_ITEMS:
			case FULL_UPDATE:
			case ADD_DATA:
				break;

			case GET_ACTIVE:
			case GET_ITEMS:
				if (_b.len () >= sizeof (u32))
				{
					auto count = _b.read<u32> ();

					if (_os)
						*_os << "count = " << count << std::endl;
					for (u32 i = 0; i < count; ++i)
					{
						auto mid = _b.read<u64> ();
						auto len = _b.read<u16> ();
						auto buf = _b.read_bytes (len);

						if (_os)
							*_os << mid << ' ' << std::string_view ((char*)buf, len) << std::endl;
					}
				}
				break;

			case QUEUE_STAT:
				{
					auto mcount = _b.read<u32> ();
					auto active = _b.read<u32> ();
					auto locked = _b.read<u32> ();

					if (_os)
						*_os << "mcount = " << mcount << "; "
								"active = " << active << "; "
								"locked = " << locked << std::endl;
				}
				break;

			case GET_ACTIVE_DELETE:
				if (_b.len () >= sizeof (u32))
				{
					auto count = _b.read<u32> ();
					if (_os)
						*_os << "count = " << count << std::endl;

					//
					// Формируем запрос на удаление сообщений
					//
					tbuf<> b;
					b.ensure (3*sizeof (u32) + sizeof (u16) + sizeof (u32) + count*sizeof (u64)); // Размер сообщения с заголовком
					b.write<u32> (DELETE_ITEMS);
					b.write<u32> (sizeof (u16) + sizeof (u32) + count*sizeof (u64)); // Размер сообщения без заголовка
					b.write<u32> (get_sync ());
					b.write<u16> (atoi (_argv[0])); // Идентификатор очереди
					b.write<u32> (count);

					//
					// Загружаем принятые сообщения
					//
					for (u32 i = 0; i < count; ++i)
					{
						auto mid = _b.read<u64> ();
						auto len = _b.read<u16> ();
						auto buf = _b.read_bytes (len);
						if (_os)
							*_os << mid << ' ' << std::string_view ((char*)buf, len) << std::endl;

						//
						// Пишем идентификаторы сообщений в запрос на удаление
						//
						b.write<u64> (mid);
					}

					//
					// Отправляем запрос на удаление сообщений
					//
					if (_os)
						*_os << "send: " << pbuf (std::string_view ((char*)b.ptr (), b.len ())) << std::endl;
					ssize_t n = b.len ();
					n = write (_fd, b.read_bytes (n), n);
					if (n <= 0)
					{
						std::cerr << "can't send request: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Принимаем ответ от сервера пока в результате приёма данных
					// в буфере не появится полный ответ
					//
					if (!recv_reply (_fd, b))
					{
						std::cerr << "can't receive reply: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Декодируем ответ
					//
					if (_os)
						*_os << "recv: ";
					if (!decode_reply (_fd, _cmd, _argc, _argv, b, _os))
						return false;
				}
				break;

			case GET_ACTIVE_UPDATE:
				if (_b.len () >= sizeof (u32))
				{
					auto count = _b.read<u32> ();
					if (_os)
						*_os << "count = " << count << std::endl;

					//
					// Тип ATS
					//
					u8 type = 0;
					if (_argc > 3)
						type = atoi (_argv[3]);

					//
					// Формируем запрос на обновление/разблокировку сообщений
					//
					tbuf<> b;
					b.ensure (3*sizeof (u32) + sizeof (u16) + 2*sizeof (u32) + count*sizeof (u64) + ((type > 0) ? sizeof (u8) : 0)); // Размер сообщения с заголовком
					b.write<u32> (UPDATE_ITEMS);
					b.write<u32> (sizeof (u16) + 2*sizeof (u32) + count*sizeof (u64) + ((type > 0) ? sizeof (u8) : 0)); // Размер сообщения без заголовка
					b.write<u32> (get_sync ());
					b.write<u16> (atoi (_argv[0])); // Идентификатор очереди

					//
					// Пишем ATS
					//
					if (_argc > 2)
						b.write<u32> (atoi (_argv[2]));
					else
						b.write<u32> (0);

					//
					// Пишем число обновляемых записей
					//
					b.write<u32> (count);

					//
					// Загружаем принятые сообщения
					//
					for (u32 i = 0; i < count; ++i)
					{
						auto mid = _b.read<u64> ();
						auto len = _b.read<u16> ();
						auto buf = _b.read_bytes (len);
						if (_os)
							*_os << mid << ' ' << std::string_view ((char*)buf, len) << std::endl;

						//
						// Пишем идентификатор сообщения в запрос
						//
						b.write<u64> (mid);
					}

					//
					// Тип ATS пишем в конце запроса
					//
					if (type > 0)
						b.write<u8> (type);

					//
					// Отправляем запрос на обновление/разблокировку сообщений
					//
					if (_os)
						*_os << "send: " << pbuf (std::string_view ((char*)b.ptr (), b.len ())) << std::endl;
					ssize_t n = b.len ();
					n = write (_fd, b.read_bytes (n), n);
					if (n <= 0)
					{
						std::cerr << "can't send request: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Принимаем ответ от сервера
					//
					if (!recv_reply (_fd, b))
					{
						std::cerr << "can't receive reply: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Декодируем ответ
					//
					if (_os)
						*_os << "recv: ";
					if (!decode_reply (_fd, _cmd, _argc, _argv, b, _os))
						return false;
				}
				break;

			case GET_ACTIVE_FULL_UPDATE:
				if (_b.len () >= sizeof (u32))
				{
					auto count = _b.read<u32> ();
					if (_os)
						*_os << "count = " << count << std::endl;

					//
					// Новые данные
					//
					u16 dlen = 0;
					if (_argc > 3)
						dlen = strlen (_argv[3]);

					//
					// Формируем запрос на обновление/разблокировку сообщений
					//
					tbuf<> b;
					b.ensure (3*sizeof (u32) + sizeof (u16) + 2*sizeof (u32) + count*(sizeof (u64) + sizeof (u16) + dlen)); // Размер сообщения с заголовком
					b.write<u32> (FULL_UPDATE);
					b.write<u32> (sizeof (u16) + 2*sizeof (u32) + count*(sizeof (u64) + sizeof (u16) + dlen)); // Размер сообщения без заголовка
					b.write<u32> (get_sync ());
					b.write<u16> (atoi (_argv[0])); // Идентификатор очереди

					//
					// Пишем ATS
					//
					if (_argc > 2)
						b.write<u32> (atoi (_argv[2]));
					else
						b.write<u32> (0);

					//
					// Пишем число обновляемых записей
					//
					b.write<u32> (count);

					//
					// Загружаем принятые сообщения
					//
					for (u32 i = 0; i < count; ++i)
					{
						auto mid = _b.read<u64> ();
						auto len = _b.read<u16> ();
						auto buf = _b.read_bytes (len);
						if (_os)
							*_os << mid << ' ' << std::string_view ((char*)buf, len) << std::endl;

						//
						// Пишем идентификатор сообщения в запрос
						//
						b.write<u64> (mid);
						//
						// Пишем данные
						//
						b.write<u16> (dlen);
						if (dlen > 0)
							b.write_bytes (dlen, _argv[3]);
					}

					//
					// Отправляем запрос на обновление/разблокировку сообщений
					//
					if (_os)
						*_os << "send: " << pbuf (std::string_view ((char*)b.ptr (), b.len ())) << std::endl;
					ssize_t n = b.len ();
					n = write (_fd, b.read_bytes (n), n);
					if (n <= 0)
					{
						std::cerr << "can't send request: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Принимаем ответ от сервера
					//
					if (!recv_reply (_fd, b))
					{
						std::cerr << "can't receive reply: " << strerror (errno) << std::endl;
						return false;
					}

					//
					// Декодируем ответ
					//
					if (_os)
						*_os << "recv: ";
					if (!decode_reply (_fd, _cmd, _argc, _argv, b, _os))
						return false;
				}
				break;

			default:
				if (_os)
					*_os << "unknown CMD = " << _cmd << std::endl;
				break;
		}

		//
		// Проверяем что данные запроса полностью прочитаны
		//
		if (_b.len () != 0)
			std::cerr << "rest size of buffer: " << _b.len () << std::endl;
	}
	catch (const std::exception& _ex)
	{
		std::cerr << _ex.what () << std::endl;
		return false;
	}

	return true;
}

/**
 * @brief Асинхронная задача выполнения запросов по отдельному
 *        соединению с сервером
 */
static StatValue<>
do_requests (const struct sockaddr_in& _saddr, int _cnum, int _rnum, u32 _cmd,
				int _argc, const char* _argv[])
{
	//
	// Статистика выполнения запросов в рамках данной задачи
	//
	StatValue stat;

	//
	// Подключаемся к серверу
	//
	int fd = -1;
	if ((fd = socket (AF_INET, SOCK_STREAM, IPPROTO_TCP)) < 0)
	{
		std::cerr << "socket error: " << strerror (errno) << std::endl;
		return stat;
	}
	if (connect (fd, (struct sockaddr*)&_saddr, sizeof (_saddr)) < 0)
	{
		std::cerr << "connect error" << std::endl;
		close (fd);
		return stat;
	}

	//
	// Выводим лог только если задано выполнение одного запроса в
	// одном соединении. В остальных случаях только подсчитываем
	// статистику по времени выполнения запросов
	//
	std::ostream* os = NULL;
	if ((_cnum == 1) && (_rnum == 1))
		os = &std::cout;

	//
	// Буфер для запроса и ответа
	//
	tbuf<> b;

	//
	// Выполняем запрос заданное число раз накапливая локальную
	// статистику выполнения запросов
	//
	while (g_current_request++ < _rnum)
	{
		//
		// Кодируем запрос
		//
		ssize_t n = write_req (&b, _cmd, _argc, _argv);
		if (n <= 0)
			break;
		if (os)
			*os << "send: " << pbuf (std::string_view ((char*)b.ptr (), b.len ())) << std::endl;

		//
		// Засекаем время начала выполнения запроса и отправляем запрос
		//
		auto beg = std::chrono::high_resolution_clock::now ();
		n = write (fd, b.read_bytes (n), n);
		if (n <= 0)
		{
			std::cerr << "can't send request: " << strerror (errno) << std::endl;
			break;
		}

		//
		// Принимаем ответ от сервера
		//
		if (!recv_reply (fd, b))
		{
			std::cerr << "can't receive reply: " << strerror (errno) << std::endl;
			return false;
		}

		//
		// Декодируем ответ. Поскольку частью декодирования ответа
		// может быть выполнение дополнительного запроса то полное
		// время выполнения запроса считаем вместе с декодированием
		// ответа
		//
		if (os)
			*os << "recv: ";
		if (!decode_reply (fd, _cmd, _argc, _argv, b, os))
			break;

		//
		// Засекаем время завершения выполнения запроса
		//
		auto end = std::chrono::high_resolution_clock::now ();
		//
		// Считаем время выполнения запроса в миллисекундах
		//
		std::chrono::duration<double, std::milli> d = end - beg;
		//
		// Накапливаем статистику по времени выполнения запросов
		//
		stat += d.count ();
	}

	close (fd);

	//
	// Возвращаем результат
	//
	return stat;
}

int
main (int _argc, const char* _argv[])
{
	try
	{
		//
		// Проверяем аргументы и декодируем команду
		//
		int cmd = check_args (_argc, _argv);

		//
		// Проверяем и компилируем адрес сервера
		//
		struct sockaddr_in saddr;
		memset (&saddr, 0, sizeof (saddr));
		saddr.sin_family = AF_INET;
		if (inet_pton (AF_INET, _argv[1], &saddr.sin_addr) <= 0 )
			throw std::runtime_error (std::string ("inet_pton error for ") + _argv[1]);
		if (!checkint (_argv[2]))
			throw std::runtime_error (std::string ("port is not a nonnegative integer: ") + _argv[2]);
		saddr.sin_port = htons ((u16)atoi (_argv[2]));

		//
		// Проверяем количество соединений
		//
		if (!checkint (_argv[3]))
			throw std::runtime_error (std::string ("connections is not a nonnegative integer: ") + _argv[3]);

		//
		// Проверяем количество запросов
		//
		if (!checkint (_argv[4]))
			throw std::runtime_error (std::string ("request num is not a nonnegative integer: ") + _argv[4]);

		//
		// Декодируем количество соединений
		//
		int cnum = atoi (_argv[3]);
		std::cout << "connect num = " << cnum << std::endl;

		//
		// Декодируем количество запросов
		//
		int rnum = atoi (_argv[4]);
		std::cout << "request num = " << rnum << std::endl;

		//
		// Проверяем агрументы команды
		//
		write_req (NULL, cmd, _argc - 6, _argv + 6);

		//
		// Засекаем время начала выполнения задач
		//
		auto beg = std::chrono::high_resolution_clock::now ();

		//
		// Запускаем задачи выполнения запросов
		//
		std::vector<std::future<StatValue<>>> rs;
		for (int c = 0; c < cnum; ++c)
			rs.push_back (std::async (do_requests, saddr, cnum, rnum,
										cmd, _argc - 6, _argv + 6));

		//
		// Ожидаем завершения задач и считаем общую статистику
		//
		StatValue stat;
		for (auto r = rs.begin (); r != rs.end (); ++r)
			stat += r->get ();

		//
		// Засекаем время завершения выполнения задач
		//
		auto end = std::chrono::high_resolution_clock::now ();

		//
		// Статистика по времени выполнения запросов
		//
		std::cout << "reqs: " << stat.count () << " ("
						"avg: " << stat.avg ()    << "ms "
						"dev: " << stat.stddev () << "ms "
						"min: " << stat.min ()    << "ms "
						"max: " << stat.max ()    << "ms)" << std::endl;

		//
		// Общее время выполнения
		//
		std::chrono::duration<double> d = end - beg;
		auto hour = std::chrono::duration_cast<std::chrono::hours> (d);
		auto mins = std::chrono::duration_cast<std::chrono::minutes> (d - hour);
		auto secs = std::chrono::duration_cast<std::chrono::seconds> (d - hour - mins);
		auto mscs = std::chrono::duration_cast<std::chrono::milliseconds> (d - hour - mins - secs);

		std::cout << "time: "
			<< std::setfill ('0') << std::setw (2) << hour.count () << ':'
			<< std::setfill ('0') << std::setw (2) << mins.count () << ':'
			<< std::setfill ('0') << std::setw (2) << secs.count () << '.'
			<< std::setfill ('0') << std::setw (2) << mscs.count () << std::endl;
	}
	catch (const std::exception& ex)
	{
		std::cerr << "Error: " << ex.what () << std::endl << std::endl;
		usage (_argv);
		return -1;
	}

	return 0;
}
