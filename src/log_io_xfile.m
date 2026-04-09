/**
 * @file
 * @brief Собственная реализация работы с файлами
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <sys/file.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <unistd.h>

#include <util.h>
#include <fiber.h>
#include <palloc.h>
#include <say.h>
#include <vbuf.h>
#include <octopus_ev.h>

#include "log_io_xfile.h"

@interface XFile : Object
	{
		/**
		 * @brief Дескриптор файла
		 */
		int m_fd;

		/**
		 * @brief Режимы, с которыми открыт файл
		 */
		u16 m_mode;

		/**
		 * @brief Текущее состояние файла
		 */
		u16 m_state;

		/**
		 * @brief Позиция в файле, с которой начинается буфер
		 *
		 * То есть это смещение от начала файла до тех данных, которые
		 * находятся в памяти начиная с m_buf[0].
		 */
		off_t m_buf_beg;

		/**
		 * @brief Позиция в файле, до которой данные прочитаны/записаны
		 *
		 * Это смещение от начала файла до данных, которые находятся в
		 * памяти начиная с m_buf[m_buf_end - m_buf_beg].
		 */
		off_t m_buf_end;

		/**
		 * @brief Текущая позиция чтения/записи в буфере
		 *
		 * При чтении данная позиция всегда находится в диапазоне:
		 *     * [m_buf_beg, m_buf_end];
		 * а при записи в диапазоне:
		 *     * [m_buf_end, m_buf_beg + sizeof (m_buf)].
		 */
		off_t m_buf_pos;

		/**
		 * @brief Буфер чтения/записи
		 *
		 * Выбран 1 Мбайт, чтобы в него при чтении влезал максимальный заголовок
		 * файла, так как там требуется самое большое количество откатов позиции
		 * чтения (см. реализацию xf_gets) и такой размер позволяет резко снизить
		 * количество синхронных системных вызовов lseek/read.
		 *
		 * С другой стороны выбран минимальный размер, который позволяет быстро
		 * писать журналы. Размеры буферов чтения и записи равны, так как если
		 * сделать буфер чтения меньше, чем буфер записи, то фолловеры, работающие
		 * через фидеры, при максимальной нагрузке начинают отставать от лидеров,
		 * так как не успевают вычитывать данные.
		 */
		u8 m_buf[1024*1024];
	}
@end

@implementation XFile
XFile*
xf_open (const char* _name, u16 _mode)
{
	//
	// Формируем набор флагов для открытия файла
	//
	int oflags = 0;

	//
	// Если файл открывается для чтения
	//
	if ((_mode&XLOG_OPEN_MASK) == XLOG_OPEN_READ)
	{
		oflags |= O_RDONLY;
	}
	//
	// Если файл открывается для записи, то всегда разрешаем его перезапись.
	// Можно или нельзя перезаписывать файл должно определяться в вызывающей
	// процедуре
	//
	else
	{
		oflags |= O_CREAT|O_TRUNC|O_WRONLY|O_APPEND;
	}

	//
	// Для асинхронной работы с файлом добавляем флаг O_NONBLOCK (пока
	// игнорируется ядром)
	//
	if ((_mode&XLOG_MODE_MASK) == XLOG_MODE_ASYNC)
		oflags |= O_NONBLOCK;

	//
	// Если файл открыть не удалось, то просто выходим, нет необходимости
	// что-то чистить
	//
	int fd = open (_name, oflags, S_IRUSR|S_IWUSR|S_IRGRP|S_IROTH);
	if (fd < 0)
		return nil;

	//
	// Файл открыть удалось, создаём и возвращаем дескриптор
	//
	XFile* xf = [[XFile alloc] init];
	xf->m_fd      = fd;
	xf->m_mode    = _mode;
	xf->m_state   = 0;
	xf->m_buf_beg = 0;
	xf->m_buf_end = 0;
	xf->m_buf_pos = 0;
	return xf;
}

/**
 * @brief Режим работы файла
 */
u16
xf_mode (XFile* _xf)
{
	assert (_xf);

	return _xf->m_mode;
}

/**
 * @brief Текущее системное время
 */
ev_tstamp
xf_now (XFile* _xf)
{
	assert (_xf);

	return ((xf_mode (_xf)&XLOG_MODE_MASK) == XLOG_MODE_ASYNC) ? ev_now () : ev_time ();
}

u16
xf_state (XFile* _xf)
{
	assert (_xf);

	return _xf->m_state;
}

u16
xf_add (XFile* _xf, u16 _state)
{
	assert (_xf);

	u16 state = _xf->m_state;
	_xf->m_state |= _state;
	return state;
}

bool
xf_fatal (XFile* _xf)
{
	assert (_xf);

	return !!(xf_state (_xf)&XLOG_STATE_FATAL);
}

bool
xf_eof (XFile* _xf)
{
	assert (_xf);

	return (xf_state (_xf)&XLOG_STATE_EOF) && (_xf->m_buf_pos == _xf->m_buf_end);
}

u16
xf_clear (XFile* _xf)
{
	assert (_xf);

	u16 state = _xf->m_state;
	_xf->m_state &= ~(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT|XLOG_STATE_EOF);
	return state;
}

off_t
xf_set (XFile* _xf, off_t _pos)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);
	assert (!xf_fatal (_xf));

	//
	// Если новая позиция находится в пределах буфера, то просто
	// устанавливаем позицию чтения в буфере в неё
	//
	if ((_xf->m_buf_pos >= 0) && (_xf->m_buf_beg <= _pos) && (_pos <= _xf->m_buf_end))
		_xf->m_buf_pos = _pos;
	//
	// Если новая позиция находится вне буфера, то смещаем буфер в неё,
	// но сам буфер не читаем. Это будет сделано когда это понадобится
	//
	else
		_xf->m_buf_pos = _xf->m_buf_beg = _xf->m_buf_end = lseek (_xf->m_fd, _pos, SEEK_SET);

	//
	// При ошибке установки позиции
	//
	if (_xf->m_buf_pos < 0)
	{
		//
		// Добавляем флаг сбрасываемой ошибки
		//
		xf_add (_xf, XLOG_STATE_FAIL);
		//
		// Пытаемся синхронизировать положение буфера с позицией чтения в
		// ядре
		//
		_xf->m_buf_pos = _xf->m_buf_beg = _xf->m_buf_end = lseek (_xf->m_fd, 0, SEEK_CUR);
		//
		// Если не удалось, то добавляем флаг фатальной ошибки. Больше
		// с файлом работать нельзя, так как его состояние абсолютно
		// непонятно
		//
		if (_xf->m_buf_pos < 0)
			xf_add (_xf, XLOG_STATE_FATAL);
		//
		// Сообщаем о наличии проблемы
		//
		return -1;
	}

	//
	// Результат выполнения операции
	//
	return _xf->m_buf_pos;
}

int
xf_flush (XFile* _xf, bool _sync)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	//
	// Пока в буфере есть несохранённые данные
	//
	while (_xf->m_buf_end < _xf->m_buf_pos)
	{
		//
		// Если установлен какой-либо флаг, то больше ничего делать
		// не пытаемся и возвращаем ошибку
		//
		if (xf_state (_xf) != 0)
			return -1;

		//
		// Ранее записанная часть буфера
		//
		ssize_t done = _xf->m_buf_end - _xf->m_buf_beg;
		//
		// Часть, которую надо записать в файл
		//
		ssize_t rest = _xf->m_buf_pos - _xf->m_buf_end;

		//
		// Пишем ещё не записанную часть буфера в файл
		//
		errno = 0;
		ssize_t r = write (_xf->m_fd, _xf->m_buf + done, rest);
		if (r <= 0)
		{
			//
			// Пока такие ошибки вряд ли появятся (так как запись в файл
			// всегда синхронная вне зависимости от параметра FIONBIO),
			// но на всякий случай
			//
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
				continue;

			//
			// Остальные отрицательные результаты трактуем как ошибку
			//
			xf_add (_xf, XLOG_STATE_FAIL);
			//
			// Пытаемся синхронизировать позицию записи с ядром
			//
			off_t p = lseek (_xf->m_fd, 0, SEEK_CUR);
			//
			// Если позиция записи в ядре определяется корректно. Так как
			// файл открыт для записи в режиме добавления данных, то считаем,
			// что все данные до этой позиции успешно сохранены
			//
			if ((p >= _xf->m_buf_end) && (p <= _xf->m_buf_pos))
			{
				//
				// Корректируем позицию конца записи
				//
				_xf->m_buf_end = p;
				//
				// Идём на попытку синхронизации записанных данных с диском
				//
				break;
			}
			//
			// Позицию с ядром синхронизировать невозможно, lseek
			// вернул либо ошибку либо очень странную позицию, всё,
			// файл можно только закрыть
			//
			xf_add (_xf, XLOG_STATE_FATAL);
			return -1;
		}

		_xf->m_buf_end += r;
	}

	//
	// Если задано, то сбрасываем данные из буферов ядра на диск
	//
	if (_sync)
	{
#if HAVE_FDATASYNC
		if (fdatasync (_xf->m_fd) < 0)
		{
			xf_add (_xf, XLOG_STATE_FATAL|XLOG_STATE_FAIL);
			return -1;
		}
#else
		if (fsync (_xf->m_fd) < 0)
		{
			xf_add (_xf, XLOG_STATE_FATAL|XLOG_STATE_FAIL);
			return -1;
		}
#endif

		//
		// Говорим ядру, что данные в кэше больше не нужны
		//
		xf_fadvise (_xf, _xf->m_buf_end);
	}

	return 0;
}

int
xf_allocate (XFile* _xf _unused_, int _mode _unused_, __off_t _off _unused_, __off_t _len _unused_)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));
	assert (_len > 0);

#if HAVE_FALLOCATE
	if (fallocate (_xf->m_fd, _mode, _off, _len) < 0)
	{
		xf_add (_xf, XLOG_STATE_FAIL);
		//
		// Проверяем, что позиция записи в ядре не изменилась
		//
		if (lseek (_xf->m_fd, 0, SEEK_CUR) != _xf->m_buf_pos)
			xf_add (_xf, XLOG_STATE_FATAL);
		return -1;
	}
#endif

	return 0;
}

off_t
xf_tell (XFile* _xf)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert (_xf->m_buf_pos >= 0);
	assert (!xf_fatal (_xf));

	return _xf->m_buf_pos;
}

int
xf_truncate (XFile* _xf, off_t _pos)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert (!xf_fatal (_xf));
	assert ((_pos >= 0) && (_pos <= _xf->m_buf_pos));

	//
	// Отрезана ещё не сохранённая в файле часть буфера, просто переставлем
	// позицию записи. При этом если обрезка выполняется ровно по сохранённые
	// ранее данные то всё же вызываем ftruncate для того, чтобы отрезать
	// преаллоцированную часть файла
	//
	if (_pos > _xf->m_buf_end)
	{
		_xf->m_buf_pos = _pos;
		return 0;
	}

	//
	// Отрезана сохранённая в файле часть буфера, но в пределах буфера
	//
	if (_pos >= _xf->m_buf_beg)
	{
		//
		// Реально отрезаем хвост файла
		//
		if (ftruncate (_xf->m_fd, _pos) < 0)
		{
			//
			// Все отрицательные результаты трактуем как ошибку
			//
			xf_add (_xf, XLOG_STATE_FAIL);
			//
			// Пытаемся синхронизировать позицию записи с ядром
			//
			off_t p = lseek (_xf->m_fd, 0, SEEK_CUR);
			//
			// Если позиция записи в ядре определяется корректно
			//
			if ((p >= _xf->m_buf_beg) && (p <= _xf->m_buf_end))
				_xf->m_buf_end = _xf->m_buf_pos = p;
			//
			// Позицию с ядром синхронизировать невозможно, lseek
			// вернул либо ошибку либо очень странную позицию, всё,
			// файл можно только закрыть
			//
			else
				xf_add (_xf, XLOG_STATE_FATAL);
			return -1;
		}

		//
		// Корректируем конец буфера и позицию записи
		//
		_xf->m_buf_end = _xf->m_buf_pos = _pos;
		return 0;
	}

	//
	// Отрезан кусок файла вместе с буфером, реально отрезаем хвост файла
	//
	if (ftruncate (_xf->m_fd, _pos) < 0)
	{
		//
		// Все отрицательные результаты трактуем как ошибку
		//
		xf_add (_xf, XLOG_STATE_FAIL);
		//
		// Пытаемся синхронизировать позицию записи с ядром
		//
		off_t p = lseek (_xf->m_fd, 0, SEEK_CUR);
		//
		// Если позиция записи в ядре определяется корректно
		//
		if ((p >= 0) && (p < _xf->m_buf_beg))
			_xf->m_buf_beg = _xf->m_buf_end = _xf->m_buf_pos = _pos;
		//
		// Позицию с ядром синхронизировать невозможно, lseek
		// вернул либо ошибку либо очень странную позицию, всё,
		// файл можно только закрыть
		//
		else
			xf_add (_xf, XLOG_STATE_FATAL);
		return -1;
	}

	//
	// Корректируем буфер и позицию записи
	//
	_xf->m_buf_beg = _xf->m_buf_end = _xf->m_buf_pos = _pos;
	return 0;
}

void
xf_fadvise (XFile* _xf _unused_, off_t _pos _unused_)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));
	assert ((_pos >= 0) && (_pos >= _xf->m_buf_beg) && (_pos <= _xf->m_buf_end));

#if HAVE_POSIX_FADVISE
	if (posix_fadvise (_xf->m_fd, 0, _pos, POSIX_FADV_DONTNEED) == 0)
	{
		memmove (_xf->m_buf, _xf->m_buf + (_pos - _xf->m_buf_beg), _xf->m_buf_pos - _pos);
		_xf->m_buf_beg = _pos;
	}
	else
	{
		xf_add (_xf, XLOG_STATE_FAIL);
	}
#endif
}

int
xf_close (XFile* _xf)
{
	int rf = 0;
	int rt = 0;
	int rc = 0;

	if (_xf)
	{
		if (_xf->m_fd >= 0)
		{
			if ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE)
			{
				rf = xf_flush (_xf, true);
				if (rc == 0)
					rt = xf_truncate (_xf, xf_tell (_xf));
			}

			rc = close (_xf->m_fd);
		}

		[_xf free];
	}

	return (rf < 0) ? rf : ((rt < 0) ? rt : rc);
}

/**
 * @brief Аналог fiber_io_ready за тем исключением, что таймаут задаётся не
 *        периодом, а временем, до которого функция должна ждать и в качестве
 *        параметра выступает файл
 */
static int
xf_io_ready (XFile* _xf, int _events, ev_tstamp _deadline)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert (!xf_fatal (_xf));

	//
	// Проверяем истечение @a _deadline
	//
	if (_deadline >= BACKEND_MINTIME)
	{
		if (_deadline < (xf_now (_xf) - BACKEND_MINTIME))
		{
			xf_add (_xf, XLOG_STATE_TIMEOUT);
			return 0;
		}
	}

	//
	// Данная функция передаёт управление другим нитям только если она вызвана
	// не в рамках основного потока программы (например при загрузке данных по
	// команде --cat <lsn> данная функция будет вызываться в основном потоке)
	// и файл открыт в асинхронном режиме. В остальных случаях она только
	// проверяет _deadline
	//
	if ((fiber != sched) && ((xf_mode (_xf)&XLOG_MODE_MASK) == XLOG_MODE_ASYNC))
	{
		//
		// Вычисляем оставшееся время ожидания
		//
		ev_tstamp delay = 0.0;
		if (_deadline >= BACKEND_MINTIME)
			delay = _deadline - xf_now (_xf);

		//
		// Ждём появления данных на дескрипторе с помощью общей функции. Если
		// ожидание было прервано с помощью fiber_resume (..., NULL) или в
		// результате таймаута, то завершаем чтение данных с сответствующим
		// результатом
		//
		int r = 0;
		if ((delay == 0.0) || (delay >= BACKEND_MINTIME))
			r = fiber_io_ready (_xf->m_fd, _events, delay);
		if (r == 0)
			xf_add (_xf, XLOG_STATE_TIMEOUT);

		//
		// Возвращаем результат ожидания
		//
		return r;
	}

	return _events;
}

ssize_t
xf_read (XFile* _xf, void* _buf, ssize_t _size, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_READ);
	assert (!xf_fatal (_xf));
	assert (_buf);
	assert (_size > 0);

	//
	// Настраиваем отсечку по времени
	//
	ev_tstamp deadline = 0.0;
	if (_timeout >= BACKEND_MINTIME)
		deadline = xf_now (_xf) + _timeout;

	//
	// Отданные данные
	//
	ssize_t done = 0;
	for (;;)
	{
		//
		// Если в буфере ещё есть не отданные данные
		//
		if (_xf->m_buf_pos < _xf->m_buf_end)
		{
			//
			// Количество данных ранее прочитанных из буфера
			//
			ssize_t used = _xf->m_buf_pos - _xf->m_buf_beg;
			//
			// Количество данных для выгрузки из буфера
			//
			ssize_t rest = MIN (_size - done, _xf->m_buf_end - _xf->m_buf_pos);

			//
			// Выгружаем данные из буфера в выходной буфер в позицию, в которой
			// закончили предыдущую выгрузку
			//
			memcpy (_buf + done, _xf->m_buf + used, rest);
			_xf->m_buf_pos += rest;
			done += rest;
		}

		//
		// Если все данные выгружены, то завершаемся вне зависимости от того,
		// закончился буфер или нет и какие флаги выставлены
		//
		if (done == _size)
			break;

		//
		// Данных в буфере не хватило, надо догрузить новые, но сначала
		// проверяем не были ли установлены флаги на одном из предыдущих
		// шагов и если установлены, то больше ничего не делаем
		//
		assert ((done < _size) && (_xf->m_buf_pos == _xf->m_buf_end));
		if (xf_state (_xf) != 0)
			break;

		//
		// Использованная часть буфера
		//
		ssize_t used = _xf->m_buf_end - _xf->m_buf_beg;

		//
		// Переходим к следующему блоку файла, если в буфере уже нет места
		//
		// В буфере может остаться свободное место, если в предыдущий раз при
		// чтении мы упёрлись в конец файла. Позже в файл могли быть добавлены
		// новые данные
		//
		if (used == sizeof (_xf->m_buf))
		{
			used = 0;
			_xf->m_buf_beg = _xf->m_buf_end;
		}

		{
			ssize_t r;
			for (;;)
			{
				//
				// Всегда предварительно ждём готовности файла, заодно даём
				// поработать другим нитям
				//
				if (xf_io_ready (_xf, EV_READ, deadline) <= 0)
					return done;

				//
				// Пытаемся загрузить данные в свободную часть буфера
				//
				errno = 0;
				r = read (_xf->m_fd, _xf->m_buf + used, sizeof (_xf->m_buf) - used);
				if (r <= 0)
				{
					//
					// Пока такие ошибки вряд ли появятся, но на всякий случай
					//
					if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
						continue;

					//
					// При чтении возникла ошибка
					//
					if (r < 0)
					{
						//
						// Остальные отрицательные результаты трактуем как ошибку
						//
						xf_add (_xf, XLOG_STATE_FAIL);
						//
						// Пытаемся синхронизировать позицию с ядром
						//
						r = lseek (_xf->m_fd, 0, SEEK_CUR) - _xf->m_buf_end;
						//
						// Если позиция чтения в ядре определяется корректно
						//
						if ((r >= 0) && (r <= ((ssize_t)sizeof (_xf->m_buf) - used)))
							break;
						//
						// Позицию с ядром синхронизировать невозможно, lseek
						// вернул либо ошибку либо очень странную позицию, всё,
						// файл можно только закрыть
						//
						xf_add (_xf, XLOG_STATE_FATAL);
						return done;
					}

					//
					// Обнаружен конец файла
					//
					xf_add (_xf, XLOG_STATE_EOF);
					break;
				}

				//
				// Что-то прочиталось, надо это учесть
				//
				break;
			}

			//
			// Cдвигаем конец буфера на величину прочитанных данных к
			// позиции чтения в ядре
			//
			_xf->m_buf_end += r;
		}
	}

	return done;
}

ssize_t
xf_write (XFile* _xf, const void* _buf, ssize_t _size, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));
	assert (_buf);
	assert (_size > 0);

	//
	// Настраиваем отсечку по времени
	//
	ev_tstamp deadline = 0.0;
	if (_timeout >= BACKEND_MINTIME)
		deadline = xf_now (_xf) + _timeout;

	//
	// Записанные данные
	//
	ssize_t done = 0;
	for (;;)
	{
		//
		// Если в буфере ещё есть свободное место
		//
		if (_xf->m_buf_pos < (_xf->m_buf_beg + (off_t)sizeof (_xf->m_buf)))
		{
			//
			// Количество данных в буфере
			//
			ssize_t used = _xf->m_buf_pos - _xf->m_buf_beg;
			//
			// Количество данных для записи в буфер
			//
			ssize_t rest = MIN (_size - done, sizeof (_xf->m_buf) - used);

			//
			// Пишем данные в свободную часть буфера из позиции, в которой
			// закончили предыдущую запись
			//
			memcpy (_xf->m_buf + used, _buf + done, rest);
			_xf->m_buf_pos += rest;
			done += rest;
		}

		//
		// Если все данные записаны, то завершаемся вне зависимости от того,
		// закончился буфер или нет и какие флаги выставлены
		//
		if (done == _size)
			break;

		//
		// Буфера не хватило для записи всех данных, надо освободить буфер,
		// но сначала проверяем не были ли установлены флаги на одном из
		// предыдущих шагов и если установлены, то больше ничего не делаем
		//
		assert ((done < _size) && (_xf->m_buf_pos == (_xf->m_buf_beg + (off_t)sizeof (_xf->m_buf))));
		if (xf_state (_xf) != 0)
			break;

		//
		// Всегда предварительно ждём готовности сокета, заодно даём
		// поработать другим нитям
		//
		if (xf_io_ready (_xf, EV_WRITE, deadline) <= 0)
			break;

		//
		// Пытаемся записать данные из буфера в файл без полной синхронизации
		// с диском. При любой проблеме прерываем запись, сколько записалось,
		// столько и записалось
		//
		if (xf_flush (_xf, false) < 0)
			break;

		//
		// Если не возникло ошибки, то смещаем буфер в позицию записи и
		// тем самым освобождаем его
		//
		_xf->m_buf_beg = _xf->m_buf_end;
	}

	return done;
}

ssize_t
xf_writev (XFile* _xf, const struct iovec* _iov, int _cnt, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));
	assert (_iov);
	assert (_cnt > 0);

	//
	// Просто сбрасываем весь набор данных в буфер
	//
	ssize_t done = 0;
	for (int i = 0; i < _cnt; ++i)
	{
		if (_iov[i].iov_len > 0)
		{
			ssize_t r = xf_write (_xf, _iov[i].iov_base, _iov[i].iov_len, _timeout);
			done += r;
			if (r != (ssize_t)_iov[i].iov_len)
				break;
		}
	}

	return done;
}

char*
xf_gets (XFile* _xf, char* _buf, ssize_t _size, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_READ);
	assert (!xf_fatal (_xf));
	assert (_buf);
	assert (_size > 0);

	//
	// Начальная позиция чтения
	//
	off_t off = xf_tell (_xf);
	assert (off >= 0);

	//
	// Загружаем данные в буфер оставляя один символ на замыкание строки
	// символом '\0'
	//
	ssize_t r = xf_read (_xf, _buf, _size - 1, _timeout);
	if (r != (_size - 1))
	{
		//
		// Если это конец файла, то это не обязательно ошибка, так как мы
		// читаем буфер целиком. А вот если не конец и мы прочитали не весь
		// буфер, то что-то с файлом не то
		//
		if ((xf_state (_xf) != 0) && !xf_eof (_xf))
		{
			say_syserror ("%s: can't read header with state:%"PRIu16, __func__, xf_state (_xf));
			return NULL;
		}

		//
		// Мы так же могли не прочитать целиком данные в буфер, если нас
		// прервали. В этом случае размер данных не соответствует размеру
		// буфера, а статус равен 0
		//
		if (xf_state (_xf) == 0)
			return NULL;

		//
		// Очищаем состояние файла
		//
		xf_clear (_xf);
	}

	//
	// Замыкаем данные в буфере символом '\0'
	//
	_buf[r] = '\0';

	//
	// Ищем в строке символ '\n'
	//
	char* nl;
	if (!(nl = strchr (_buf, '\n')))
	{
		xf_add (_xf, XLOG_STATE_EOF);
		return NULL;
	}

	//
	// Итоговый размер строки вместе с '\n'
	//
	ssize_t slen = nl - _buf + 1;
	//
	// Замыкаем строку в буфере
	//
	_buf[slen] = '\0';

	//
	// Отматываем указатель на файл за пределы строки
	//
	if (xf_set (_xf, off + slen) < 0)
	{
		say_syserror ("%s: can't set file pos:%"PRIofft, __func__, off + slen);
		return NULL;
	}

	//
	// Возвращаем указатель на начало буфера
	//
	return _buf;
}
@end

register_source ()
