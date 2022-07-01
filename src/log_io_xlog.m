/**
 * @file
 * @brief Модуль работы с файлами и каталогами журналов и снапшотов
 * @author Yura Sokolov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 */
#include <config.h>

#include <sys/file.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <pickle.h>
#import <tbuf.h>

#import <log_io_xlog.h>

#if !HAVE_DECL_FDATASYNC
extern int fdatasync (int fd);
#endif

static const char* g_v03 = "0.03\n";
static const char* g_v04 = "0.04\n";
static const char* g_v11 = "0.11\n";
static const char* g_v12 = "0.12\n";

static const char* g_snap_mark = "SNAP\n";
static const char* g_xlog_mark = "XLOG\n";
static const char* g_inprogress_suffix = ".inprogress";

/**
 * @brief Маркер начала записи для версии журнала v12
 *
 * Задание маркера как массива байт будет одинаково работать на
 * любой архитектуре в отличии от задания маркера как целого
 * числа.
 */
static const u8 g_row_mark_value[] = {0xED, 0xAB, 0x0B, 0xBA};

/**
 * @brief Маркер конца журнала для версии журнала v12
 */
static const u8 g_eof_mark_value[] = {0x1E, 0xAB, 0xAD, 0x10};

const u32 g_version_11 = 11;
const u32 g_default_version = 12;
XLogDir* g_snap_dir = nil;
XLogDir* g_wal_dir = nil;
int g_allow_snap_overwrite = 0;

/**
 * @brief Описание маркера
 */
typedef struct mark_t
{
	/**
	 * @brief Маркер
	 */
	const u8* mark;

	/**
	 * @brief Размер маркера
	 */
	off_t size;
} mark_t;

/**
 * @brief Сравнение двух 64-х битных целых для сортировки с использованием
 *        qsort
 */
static int
cmp_i64 (const void* _a, const void* _b)
{
	const i64* a = _a;
	const i64* b = _b;

	if (*a == *b)
		return 0;

	return (*a > *b) ? 1 : -1;
}

/**
 * @brief Сравнить два числа на _a < _b
 */
static bool
lt_i64 (i64 _a, i64 _b)
{
	return _a < _b;
}

/**
 * @brief Сравнить два числа на _a <= _b
 */
static bool
le_i64 (i64 _a, i64 _b)
{
	return _a <= _b;
}

/**
 * @brief Найти @a lsn журнала, в котором содержится запись, которая
 *        идентифицируется @a _needle по @a _haystack
 *
 * @a haystack может либо совпадать с @a _lsns, либо содержать @a scn,
 * загруженные для конкретного шарда из файла журнала с соответствующим
 * @a _lsn.
 *
 * Дополнительная функция сравнения нужна потому, что поиск в случае
 * поиска по @ lsn и по @ scn требует разного сравнения. В случае
 * поиска по @a lsn номер журнала (его начальный @a lsn) соответствует
 * @a lsn первой сохранённой в нём записи, поэтому при поиске журнала
 * нам нужен журнал, чей @a lsn меньше либо равен заданному. В случае
 * же @a scn нам нужен журнал, в котором @a scn заданного шарда
 * соответствует состоянию до того состояния, которому соответствует
 * заданная запись.
 *
 * Раньше данная разница нивелировалась тем, что в файл писались @a scn
 * шардов, увеличенные на единицу, однако мне это не очень нравится, так
 * как требует дополнительных действий при сохранении файлов, где не
 * очень ясно, что это делается для того, чтобы унифицированно работал
 * алгоритм, реализованный совсем в другом месте.
 */
static i64
find (int _count, const char* _type, i64 _needle, i64* _haystack, i64* _lsns, bool (*_cmp) (i64, i64))
{
	//
	// Переходим в конец списков
	//
	_haystack += _count - 1;
	_lsns      += _count - 1;

	//
	// Пока в списках есть непросмотренные записи
	//
	while (_count > 0)
	{
		//
		// Ошибка
		//
		if (*_haystack < 0)
			return -1;

		//
		// Если *haystack == 0 то вернуть нужно данный файл, потому что мы не
		// знаем заранее, есть ли в этом файле нужная запись или нет
		//
		// Ищем строго меньше, так как нам нужен журнал, при создании которого
		// шард был в состоянии, которое было до того, как появилась нужная нам
		// запись. Например при создании шарда (@a scn == 1) нам нужен первый
		// журнал, который соответствует состоянию до создания шарда (@a scn == 0),
		// это гарантирует, что в этом или последующем журнале точно есть данная
		// запись
		//
		// Это условие так же гарантирует, что как только будет найден журнал,
		// в котором нет записи о шарде (*_haystack == 0), то он и будет возвращён,
		// так как @a scn всегда больше нуля
		//
		// А вот для legacy журналов, в которых @a scn == @a lsn это условие не
		// очень оптимально, так как там журнал соответствует @a lsn первой
		// имеющейся в нём записи. При данном условии мы будем возвращать
		// предыдущий журнал
		//
		if (_cmp (*_haystack, _needle))
		{
			say_debug2 ("%s: %s:%"PRIi64 " lsn:%"PRIi64, __func__, _type, _needle, *_lsns);
			return *_lsns;
		}

		//
		// Переходим к предыдущим элементам списка
		//
		--_haystack;
		--_lsns;
		--_count;
	}

	say_warn ("%s: requested %s:%"PRIi64" is missing", __func__, _type, _needle);
	return -1;
}

/**
 * @brief Назначить буфер для предварительного чтения данных файла
 */
static char*
set_file_buf (FILE* _fd, int _fsize)
{
	char* vbuf = xmalloc (_fsize);
	setvbuf (_fd, vbuf, _IOFBF, _fsize);

	return vbuf;
}

static u16
fix_tag_v3 (u16 _tag)
{
	switch (_tag)
	{
		case snap_data:
			return _tag|TAG_SNAP;

		case wal_data:
			return _tag|TAG_WAL;

		case snap_initial:
		case snap_final:
		case wal_final:
		case run_crc:
		case nop:
		case raft_append:
		case raft_vote:
		case unused:
			return _tag|TAG_SYS;

		default:
			abort ();
	}
}

const char*
buf_to_hex (const u8* _data, size_t _len)
{
	//
	// Набор шестнадцатеричных символов
	//
	static const char* hex = "0123456789ABCDEF";

	//
	// Выходной буфер резервируем для представлени 150 байт
	// с учётом того, что каждый байт представлен 2 символами
	// с предшествующей запятой, если это не первый байт и
	// завершающим нулём
	//
	static char out[150*3] = {0};

	//
	// Текущая позиция записи
	//
	char* p = out;

	//
	// Пока не конец данных и не конец буфера
	//
	for (const u8* e = _data; e < (_data + _len) && (p < (out + sizeof (out) - 4)); ++e)
	{
		u8 c = *e;

		if (p != out)
			*p++ = ',';
		*p++ = hex[c >> 4];
		*p++ = hex[c&0x0F];
	}

	//
	// Если достигнут конец буфера, то по возможности пишем ...
	//
	if (p >= (out + sizeof (out) - 4))
	{
		if (p < (out + sizeof (out) - 3))
			*p++ = '.';
		if (p < (out + sizeof (out) - 2))
			*p++ = '.';
		if (p < (out + sizeof (out) - 1))
			*p++ = '.';
	}

	*p = '\0';

	return out;
}

void
fixup_row_v12 (struct row_v12* _row)
{
	if (cfg.io12_hack && (_row->scn == 0))
		_row->scn = _row->lsn;

	int tag      = _row->tag&TAG_MASK;
	int tag_type = _row->tag&~TAG_MASK;

	//
	// compat: fix tags in old style row
	//
	if ((tag_type == 0) ||
		((tag_type == TAG_WAL) && (tag != wal_data) && (tag != tlv) && (tag < user_tag)) ||
		((tag_type == TAG_SNAP) && (tag == snap_initial)))
		_row->tag = fix_tag_v3 (tag);
}

@class XLogDir;

/**
 * @brief Базовый класс для реализации журналов для записи данных в файл
 *
 * Данная реализация всегда работает в синхронном режиме.
 */
@interface XLog : Object
	{
		/**
		 * @brief Число подтверждённых записей, сохранённых в файле
		 */
		size_t rows;

		/**
		 * @brief Число неподтверждённых записей, сохранённых в файле
		 *
		 * Записи переходят в разряд подтверждённых только при успешном сбросе
		 * данных на диск
		 */
		size_t wet_rows;

		bool eof;

#if HAVE_SYNC_FILE_RANGE
		size_t sync_bytes;
		off_t sync_offset;
#endif

		void* vbuf;
		ev_stat stat;

		FILE* fd;
		i64 last_read_lsn;

	@public
		char* filename;

		XLogDir* dir;
		i64 lsn;
		i64 next_lsn;

		enum log_mode
		{
			LOG_READ,
			LOG_WRITE
		} mode;

		/**
		 * @brief Использовать ли механизм подтверждения сохранения записей в файле
		 *
		 * Данный признак устанавливается при записи снапшотов, так как там не может
		 * быть частичной записи, снапшот либо должне быть записан полностью, либо
		 * не записан вообще.
		 */
		bool no_wet;

		bool inprogress;

		/**
		 * @brief Общий размер сохранённых в файле данных
		 */
		size_t bytes_written;

		/**
		 * @brief Размер буфера для хранения смещений неподтверждённых записей
		 */
		size_t wet_rows_offset_size;

		/**
		 * @brief Смещение до конца подтверждённых записей
		 */
		off_t offset;

		/**
		 * @brief Текущее распределённое для файла журнала место на диске
		 *
		 * Работает только для записываемых файлов через периодический вызов
		 * xlog_prealloc.
		 */
		off_t alloced;

		/**
		 * @brief Буфер, в котором хранятся смещения от начала файла до конца каждой из
		 *        неподтверждённых записей
		 */
		off_t* wet_rows_offset;
	}

	/**
	 * @brief Версия журнала
	 */
	-(u32) version;

	/**
	 * @brief Маркер начала записи в журнале
	 */
	-(const mark_t*) row_mark;

	/**
	 * @brief Маркер конца журнала
	 */
	-(const mark_t*) eof_mark;

	/**
	 * @brief Проверить и пропустить заголовок журнала
	 */
	-(int) read_header;

	/**
	 * @brief Записать заголовок журнала
	 */
	-(int) write_header:(const i64*)_shard_scn_map;

	/**
	 * @brief Прочитать запись из журнала
	 */
	-(struct row_v12*) read_row;

	/**
	 * @brief Добавить запись в журнал
	 */
	-(const struct row_v12*) append_row:(struct row_v12*)_row data:(const void*)_data;
@end

/**
 * @brief Реализация загрузки журнала версии 03
 *
 * FIXME: похоже недоделана, так как нет собственно загрузки и преобразования
 *        данных. Может удалить?
 */
@interface XLog03Template : XLog
	-(u32) version;
	-(const mark_t*) row_mark;
	-(const mark_t*) eof_mark;
	-(int) read_header;
@end

/**
 * @brief Реализация загрузки журнала версии 04
 */
@interface XLog04 : XLog
	-(u32) version;
	-(const mark_t*) row_mark;
	-(const mark_t*) eof_mark;
	-(int) read_header;
	-(struct row_v12*) read_row;
@end

/**
 * @brief Реализация загрузки/записи журнала версии 11
 */
@interface XLog11 : XLog
	-(u32) version;
	-(int) write_header:(const i64*)_shard_scn_map;
	-(struct row_v12*) read_row;
	-(const struct row_v12*) append_row:(struct row_v12*)_row12 data:(const void*)_data;
@end

/**
 * @brief Реализация загрузки/записи журнала версии 12
 */
@interface XLog12 : XLog
	-(u32) version;
	-(int) read_header;
	-(int) write_header:(const i64*)_shard_scn_map;
	-(struct row_v12*) read_row;
	-(const struct row_v12*) append_row:(struct row_v12*)_row data:(const void*)_data;
@end

/**
 * @brief Реализация загрузки/записи снапшота версии 12
 */
@interface Snap12 : XLog12
	{
		/**
		 * @brief Общий объем сохранённых в снапшоте данных
		 */
		size_t bytes;

		/**
		 * @brief Время завершения предыдущей синхронизации данных с
		 *        диском
		 */
		ev_tstamp step_ts;

		/**
		 * @brief Время начала расчёта средней скорости сохранения данных
		 *        на диск (Bytes Per Second)
		 */
		ev_tstamp last_ts;
	}

	-(const struct row_v12*) append_row:(struct row_v12*)_row12 data:(const void*)_data;
@end

/**
 * @brief Каталог журналов/снапшотов octopus
 *
 * В принципе здесь класс не нужен, так как все функции невиртуальные,
 * но оставим, так как со структурой несколько больше хлопот.
 */
@interface XLogDir : Object
	{
		Class xlog_class;
		int fd;
		const char* filetype;
		const char* suffix;
		const char* dirname;
	};
@end

@implementation XLog
-(u32)
version
{
	panic ("%s: must be reimplemented in subclasses", __func__);
	return 0;
}

-(const mark_t*)
row_mark
{
	static const mark_t row_mark = {g_row_mark_value, sizeof (g_row_mark_value)};

	return &row_mark;
}

-(const mark_t*)
eof_mark
{
	static const mark_t eof_mark = {g_eof_mark_value, sizeof (g_eof_mark_value)};

	return &eof_mark;
}

-(int)
read_header
{
	char buf[256];
	char* r;
	for (;;)
	{
		r = fgets (buf, sizeof (buf), fd);
		if (r == NULL)
		{
			say_syserror ("fgets");
			return -1;
		}

		if ((strcmp (r, "\n") == 0) || (strcmp (r, "\r\n") == 0))
			break;
	}

	return 0;
}

-(int)
write_header:(const i64*)_shard_scn_map
{
	(void)_shard_scn_map;

	panic ("%s: must be reimplemented in subclasses", __func__);
	return 0;
}

-(struct row_v12*)
read_row
{
	return NULL;
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row data:(const void*)_data
{
	(void)_row;
	(void)_data;

	panic ("%s: must be reimplemented in subclasses", __func__);
	return _row;
}

/**
 * @brief Иницализация XLog
 */
static XLog*
xlog_init (XLog* _xlog, const char* _filename, FILE* _fd, XLogDir* _dir, char* _vbuf, i64 _lsn, enum log_mode _mode, int _inprogress, bool _no_wet)
{
	[_xlog init];

	_xlog->filename   = strdup (_filename);
	_xlog->fd         = _fd;
	_xlog->dir        = _dir;
	_xlog->vbuf       = _vbuf;
	_xlog->lsn        = _lsn;
	_xlog->next_lsn   = _lsn;
	_xlog->mode       = _mode;
	_xlog->inprogress = _inprogress;

	_xlog->alloced = 0;
	_xlog->offset  = ftello (_xlog->fd);

	_xlog->wet_rows_offset_size = 0;
	_xlog->wet_rows_offset = NULL;
	_xlog->no_wet = _no_wet;
	if (!_xlog->no_wet)
	{
		_xlog->wet_rows_offset_size = 16;
		_xlog->wet_rows_offset = xmalloc (_xlog->wet_rows_offset_size*sizeof (*_xlog->wet_rows_offset));
	}

	return _xlog;
}

XLog*
xlog_open_for_read (const char* _filename, XLogDir* _dir)
{
	//
	// Объявляем здесь, чтобы исключить освобождение неинициализированной
	// переменной
	//
	char* fbuf = NULL;
	FILE* fd   = NULL;

	//
	// Если файл открыть не удалось, то просто выходим, нет
	// необходимости что-то чистить
	//
	if ((fd = fopen (_filename, "r")) == NULL)
		return nil;

	//
	// Читаем тип и версию журнала
	//
	char ftype[32];
	char ver[32];
	if ((fgets (ftype, sizeof (ftype), fd) == NULL) || (fgets (ver, sizeof (ver), fd) == NULL))
	{
		if (feof (fd))
			say_error ("unexpected EOF reading %s", _filename);
		else
			say_syserror ("can't read header of %s", _filename);
		goto error;
	}

	//
	// Сверяем тип журнала и тип каталога, в котором они хранятся
	//
	if (_dir && (strncmp (xdir_filetype (_dir), ftype, sizeof (ftype)) != 0))
	{
		say_error ("filetype mismatch of %s", _filename);
		goto error;
	}

	//
	// Создаём класс для работы с журналом соответствующей версии
	//
	XLog* xlog = nil;
	if (strcmp (ver, g_v12) == 0)
		xlog = [XLog12 alloc];
	else if (strcmp (ver, g_v11) == 0)
		xlog = [XLog11 alloc];
	else if (strcmp (ver, g_v04) == 0)
		xlog = [XLog04 alloc];
	else if (strcmp (ver, g_v03) == 0)
		xlog = [XLog03Template alloc];

	//
	// Если обработчик лога создать не удалось
	//
	if (xlog == nil)
	{
		say_error ("bad version `%s' of %s", ver, _filename);
		goto error;
	}

	//
	// libc will try prepread sizeof(vbuf) bytes on every fseeko,
	// so no reason to make vbuf particulary large
	//
	fbuf = set_file_buf (fd, 64*1024);

	//
	// Инициализируем обработчик лога и читаем заголовок
	//
	xlog_init (xlog, _filename, fd, _dir, fbuf, 0, LOG_READ, 0, false);
	if ([xlog read_header] < 0)
	{
		if (feof (xlog->fd))
			say_error ("unexpected EOF reading %s", _filename);
		else
			say_syserror ("can't read header of %s", _filename);

		//
		// Аккуратно чистим при ошибке
		//
		xlog_free (xlog);
		return nil;
	}

	return xlog;

error:
	fclose (fd);
	free (fbuf);
	return nil;
}

u32
xlog_version (XLog* _xlog)
{
	assert (_xlog);

	return [_xlog version];
}

const char*
xlog_filename (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->filename;
}

XLogDir*
xlog_dir (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->dir;
}

bool
xlog_eof (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->eof;
}

i64
xlog_lsn (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->lsn;
}

i64
xlog_last_read_lsn (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->last_read_lsn;
}

size_t
xlog_rows (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->rows + _xlog->wet_rows;
}

bool
xlog_inprogress (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->inprogress;
}

void
xlog_prealloc (XLog* _xlog, off_t _reserved)
{
#if HAVE_FALLOCATE && defined (FALLOC_FL_KEEP_SIZE)
	//
	// Если текущий размер дисковой памяти для файла меньше чем
	// текущее смещение плюс 512Кб
	//
	if (_xlog->alloced < (_xlog->offset + _reserved))
	{
		//
		// Текущее распределённое место для файла
		//
		off_t old_alloced = _xlog->alloced;

		//
		// Вычисляем новое место так, чтобы оно превышало превышало заданный
		// лимит и было кратно 512Кб
		//
		while (_xlog->alloced < (_xlog->offset + _reserved))
			_xlog->alloced += _reserved;

		//
		// Резервируем дополнительное место для файла журнала
		//
		int r = fallocate (fileno (_xlog->fd), FALLOC_FL_KEEP_SIZE, old_alloced, _xlog->alloced - old_alloced);
		if (r == -1)
			say_syserror ("can't prealloc additional disk space %"PRIofft" of %s", _xlog->alloced - old_alloced, _xlog->filename);
	}
#endif
}

int
xlog_flush (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->wet_rows == 0);

	if (fflush (_xlog->fd) < 0)
	{
		say_syserror ("fflush");
		return -1;
	}

#if HAVE_FDATASYNC
	if (fdatasync (fileno (_xlog->fd)) < 0)
	{
		say_syserror ("fdatasync");
		return -1;
	}
#else
	if (fsync (fileno (_xlog->fd)) < 0)
	{
		say_syserror ("fsync");
		return -1;
	}
#endif

	return 0;
}

int
xlog_close (XLog* _xlog)
{
	assert (_xlog);

	if (_xlog->fd == NULL)
		return 0;

#if HAVE_POSIX_FADVISE
	posix_fadvise (fileno (_xlog->fd), 0, ftello (_xlog->fd), POSIX_FADV_DONTNEED);
#endif

	if (fclose (_xlog->fd) < 0)
	{
		say_syserror ("can't close");
		return -1;
	}

	_xlog->fd = NULL;
	return 0;
}

id
xlog_free (XLog* _xlog)
{
	if (!_xlog)
		return nil;

	ev_stat_stop (&_xlog->stat);

	if ((_xlog->mode == LOG_READ) && (_xlog->rows == 0) && (access (_xlog->filename, F_OK) == 0))
	{
		bool legacy_snap = ([_xlog version] < g_default_version) && (strcmp (xdir_filetype (_xlog->dir), g_snap_mark) == 0);
		if (!legacy_snap)
			panic ("no valid rows were read");
	}

	if (_xlog->fd)
	{
		if (_xlog->mode == LOG_WRITE)
			xlog_write_eof_mark (_xlog);
		xlog_close (_xlog);
	}

	free (_xlog->wet_rows_offset);
	free (_xlog->filename);
	free (_xlog->vbuf);

	return [_xlog free];
}

int
xlog_write_eof_mark (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->mode == LOG_WRITE);
	assert (_xlog->fd);

	//
	// Мы всегда сохраняем данные в формате последней версии журнала,
	// поэтому здесь маркеры не запрашиваем, а жёстко пишем маркеры
	// последней версии
	//
	if (fwrite (g_eof_mark_value, sizeof (g_eof_mark_value), 1, _xlog->fd) != 1)
	{
		say_syserror ("can't write eof_marker");
		return -1;
	}

	if (xlog_flush (_xlog) == -1)
		return -1;

	if (xlog_close (_xlog) == -1)
		return -1;

	return 0;
}

int
xlog_inprogress_rename (XLog* _xlog)
{
	assert (_xlog);

	//
	// Второй раз ничего делать не надо
	//
	if (!_xlog->inprogress)
		return 0;

	//
	// Копируем текущее имя файла на стек (чтобы не заморачиваться
	// с освобождением памяти)
	//
	char filename[strlen (_xlog->filename) + 1];
	strncpy (filename, _xlog->filename, sizeof (filename));

	//
	// Ищем правую точку в имени файла, после которой должен следовать
	// обязательный суффикс
	//
	char* suffix = strrchr (filename, '.');
	assert (strcmp (suffix, g_inprogress_suffix) == 0);
	//
	// Отрезаем суффикс
	//
	*suffix = '\0';

	//
	// Переименовываем файл
	//
	if (rename (_xlog->filename, filename) != 0)
	{
		say_syserror ("can't rename %s to %s", _xlog->filename, filename);
		return -1;
	}

	//
	// Файл журнала больше не рабочий
	//
	_xlog->inprogress = 0;

	//
	// Отрезаем суффикс уже у имени файла, который лежит в описателе
	// журнала (поскольку имена изначально представляют собой копии
	// друг друга, то можно просто вычисли положение, а не искать
	// снова)
	//
	*(_xlog->filename + (filename - suffix)) = '\0';

	//
	// Гарантируем, что изменённое имя файла сохранено на диске
	//
	int result = xdir_sync (_xlog->dir);
	if (result < 0)
		say_syserror ("can't fsync dir");

	return result;
}

/**
 * @brief Указать операционной системе, что часть файла журнала в ближайшее
 *        время использоваться не будет
 */
static void
xlog_fadvise_dont_need (XLog* _xlog)
{
	assert (_xlog);

#if HAVE_POSIX_FADVISE
	//
	// Текущее смещение в файле
	//
	off_t end = ftello (_xlog->fd);

	//
	// Если текущее смещение меньше, чем 132Кб, то ничего не делаем
	//
	if (end < (128*1024 + 4096))
		return;

	//
	// Указываем, что последние 132Кб ОС не должна оптимизировать
	//
	end -= 128*1024 + end%4096;

	//
	// Говорим ОС, что начальный кусок файла, за исключением хвоста
	// в 132Кб, можно убирать из памяти
	//
	posix_fadvise (fileno (_xlog->fd), 0, end, POSIX_FADV_DONTNEED);
#endif
}

struct row_v12*
xlog_fetch_row (XLog* _xlog)
{
	assert (_xlog);

	//
	// Маркер записи для текущего формата журнала
	//
	const mark_t* row_mark = [_xlog row_mark];

	//
	// Маркер конца журнала
	//
	const mark_t* eof_mark = [_xlog eof_mark];

	//
	// Буфер для поиска маркера начала записи
	//
	u8 magic[row_mark->size];

	//
	// Запоминаем начало поиска маркера записи (считаем, что до него
	// всё прочлось успешно)
	//
	off_t good_offset = ftello (_xlog->fd);

restart:
	//
	// Смещение до маркера начала текущей записи
	//
	off_t mark_offt = 0;

	//
	// Если установлен статус достижения конца файла, то сбрасываем
	// его
	//
	if (feof (_xlog->fd))
		clearerr (_xlog->fd);

	//
	// Если мы ранее уже находили маркер, то начинаем поиск следующего
	// с его второго байта (FIXME: а нафига?)
	//
	if (mark_offt > 0)
		fseeko (_xlog->fd, mark_offt + 1, SEEK_SET);

	say_debug3 ("%s: start offt %08" PRIofft, __func__, ftello (_xlog->fd));

	//
	// Читаем блок файла размером с маркер начала записи
	//
	if (fread (magic, row_mark->size, 1, _xlog->fd) != 1)
		goto eof;

	//
	// Пока не найден маркер начала следующей записи сдвигаем
	// блок маркера на один байт
	//
	while (memcmp (magic, row_mark->mark, row_mark->size) != 0)
	{
		//
		// Читаем следующий байт из файла
		//
		int c = fgetc (_xlog->fd);
		if (c == EOF)
			goto eof;

		//
		// Сдвигаем блок маркера на один байт влево
		//
		memmove (magic, magic + 1, row_mark->size - 1);
		//
		// Пишем в конец загруженный из файла байт
		//
		magic[row_mark->size - 1] = (u8)(c&0xFF);
	}

	//
	// Начало маркера записи (с учётом, что ftello вернёт смещение, указывающее
	// на первый байт за маркером, так как маркер мы уже прочитали)
	//
	mark_offt = ftello (_xlog->fd) - row_mark->size;

	//
	// Если мы не нашли маркер с текущей позиции, то это значит, что мы не вычитали
	// полностью предыдущую записи или неправильно прочли заголовок. В общем у нас
	// проблемы с форматом файла
	//
	if (good_offset != mark_offt)
		say_warn ("skipped %" PRIofft " bytes after %08" PRIofft " offset", mark_offt - good_offset, good_offset);
	say_debug3 ("    magic found at %08" PRIofft, mark_offt);

	//
	// Читаем запись после маркера
	//
	struct row_v12* row = [_xlog read_row];

	//
	// Если прочесть запись не удалось, то это значит, что в файле обнаружена
	// какая-то ошибка
	//
	if (row == NULL)
	{
		//
		// Если файл закончился, то идём на обработку ошибки формата файла
		//
		if (feof (_xlog->fd))
			goto eof;

		//
		// Иначе снова ищем маркер
		//
		say_warn ("failed to read row");
		clearerr (_xlog->fd);
		goto restart;
	}

	//
	// Увеличиваем число прочитанных записей
	//
	++_xlog->rows;

	//
	// Запоминаем @a lsn последней прочитанной записи
	//
	_xlog->last_read_lsn = row->lsn;

	return row;

eof:
	off_t eof_offset = ftello (_xlog->fd);

	//
	// Если это ожидаемый конец журнала
	//
	if (eof_offset == (good_offset + eof_mark->size))
	{
		//
		// Если данный формат журнала не имеет маркера конца
		//
		if (eof_mark->size == 0)
		{
			//
			// Нашли маркер конца файла
			//
			_xlog->eof = 1;

			return NULL;
		}

		//
		// Снова смещаемся в точку начала поиска маркера
		//
		fseeko (_xlog->fd, good_offset, SEEK_SET);

		//
		// Если достигнут конец файла, то сбрасываем статус
		//
		if (feof (_xlog->fd))
			clearerr (_xlog->fd);

		//
		// Зачищаем буфер для поиска маркера
		//
		memset (magic, 0, sizeof (magic));

		//
		// Читаем блок файла размером с маркер конца журнала
		//
		if (fread (magic, eof_mark->size, 1, _xlog->fd) != 1)
		{
			//
			// Неудачно - опять возвращаем файл в исходное состояние
			//
			fseeko (_xlog->fd, good_offset, SEEK_SET);
			return NULL;
		}

		//
		// Если это не маркер конца журнала
		//
		if (memcmp (magic, eof_mark->mark, eof_mark->size) != 0)
		{
			//
			// Возвращаем файл в исходное состояние
			//
			fseeko (_xlog->fd, good_offset, SEEK_SET);
			return NULL;
		}

		//
		// Нашли маркер конца журнала
		//
		_xlog->eof = 1;

		return NULL;
	}

	//
	// libc will try prepread sizeof(vbuf) bytes on fseeko,
	// and this behavior will trash system on continous log follow mode
	// since every fetch_row will result in seek + read(sizeof(vbuf))
	//
	// libc пытается предварительно прочитать sizeof(vbuf) байт на каждый
	// fseeko и такое поведение приводит к падению системы в режиме непрерывного
	// чтения файла журнала так как кажды fetch_row будет вызывать чтение
	// seek + read (sizeof (vbuf)). Поэтому каждый раз возвращаем файл к
	// месту последнему месту успешного чтения.
	//
	// FIXME: что-то мне это место не совсем ясно, надо как-то проверить
	//        данное утверждение предыдущего автора
	//
	if (eof_offset != good_offset)
		fseeko (_xlog->fd, good_offset, SEEK_SET);

	return NULL;
}

void
xlog_follow (XLog* _xlog, follow_cb* _cb, void* _data)
{
	assert (_xlog);

	//
	// Если слежение за статусом файла уже активно, то ничего
	// не делаем
	//
	if (ev_is_active (&_xlog->stat))
		return;

	//
	// Если в качестве обратного вызова задан NULL, то останавливаем
	// слежение за журналом
	//
	if (_cb == NULL)
	{
		ev_stat_stop (&_xlog->stat);
		return;
	}

	//
	// Устанавливаем запуск обратного вызова на каждое изменение
	// статуса файла
	//
	ev_stat_init (&_xlog->stat, _cb, _xlog->filename, 0.0);
	//
	// Настраиваем интервал опроса статуса файла журнала
	//
	_xlog->stat.interval = (ev_tstamp)cfg.wal_dir_rescan_delay/10;
	//
	// Устанавливаем пользовательские данные, который будут переданы в
	// обратный вызов
	//
	_xlog->stat.data = _data;

	//
	// Запускаем слежение за статусом файла журнала
	//
	ev_stat_start (&_xlog->stat);
}

i64
xlog_next_lsn (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->next_lsn != 0);

	//
	// Для снапшота всегда возвращается один и тот же @a lsn, равный
	// @a lsn последней сохранённой в снапшоте записи
	//
	if (strcmp (xdir_filetype (_xlog->dir), g_snap_mark) == 0)
		return _xlog->next_lsn;

	//
	// Для журналов возвращается следующий @a lsn по порядку
	// сохранения записей в журнале
	//
	return _xlog->next_lsn + _xlog->wet_rows;
}

const struct row_v12*
xlog_append_row (XLog* _xlog, struct row_v12* _row, const void* _data)
{
	assert (_xlog);
	assert (_row->scn != 0);

	return [_xlog append_row:_row data:_data];
}

const struct row_v12*
xlog_append_data (XLog* _xlog, i64 _scn, u16 _tag, u32 _len, const void* _data)
{
	//
	// Распределяем память под заголовок строки статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	// FIXME: может стоит делать для этого буфер в XLog, чтобы хотя бы
	//        по разным xlog буфера не пересекались?
	//
	static struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn = _scn;
	row.tm  = ev_now ();
	row.tag = _tag;
	row.len = _len;

	return xlog_append_row (_xlog, &row, _data);
}

const struct row_v12*
xlog_append_shard_data (XLog* _xlog, i64 _shard_id, i64 _scn, u16 _tag, u32 _len, const void* _data)
{
	//
	// Распределяем память под заголовок строки статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	static struct row_v12 row;
	memset (&row, 0, sizeof (row));
	row.scn      = _scn;
	row.tm       = ev_now ();
	row.tag      = _tag;
	row.shard_id = _shard_id;
	row.len      = _len;

	return xlog_append_row (_xlog, &row, _data);
}

/**
 * @brief Сообщить о количестве успешно сохранённых в журнале записей
 */
void
xlog_append_successful (XLog* _xlog, size_t _bytes)
{
	if (_xlog->no_wet)
	{
		++_xlog->rows;
		return;
	}

	//
	// Если превышен размер буфера неподтверждённых данных, то увеличиваем его
	// в два раза
	//
	if (_xlog->wet_rows_offset_size == _xlog->wet_rows)
	{
		_xlog->wet_rows_offset_size *= 2;
		_xlog->wet_rows_offset = xrealloc (_xlog->wet_rows_offset, _xlog->wet_rows_offset_size*sizeof (*_xlog->wet_rows_offset));
	}

	//
	// Значение смещения для конца предыдущей неподтверждённой записи
	//
	off_t prev_offt = (_xlog->wet_rows == 0) ? _xlog->offset : _xlog->wet_rows_offset[_xlog->wet_rows - 1];
	//
	// Запоминаем значение смещения в файле для конца новой неподтверждённой записи
	//
	_xlog->wet_rows_offset[_xlog->wet_rows] = prev_offt + _bytes;
	//
	// Увеличиваем счётчик неподверждённых записей
	//
	++_xlog->wet_rows;
}

/**
 * @brief Подтвердить запись данных в журнал
 */
i64
xlog_confirm (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->next_lsn != 0);
	assert (_xlog->mode == LOG_WRITE);

	//
	// Если нет неподтверждённых записей, то здесь делать нечего
	//
	if (_xlog->wet_rows == 0)
		goto exit;

	off_t tail;

	//
	// Пытаемся сбросить добавленные в журнал данные на диск. Если
	// не удалось
	//
	if (fflush (_xlog->fd) < 0)
	{
		say_syserror ("fflush");

		//
		// Текущее место в файле, до которого данные успешно сброшены
		//
		tail = ftello (_xlog->fd);

		say_debug3 ("%s offset:%llu tail:%lli", __func__, (long long)_xlog->offset, (long long)tail);

		//
		// Смещение до конца записей, успешно сброшенных на диск
		//
		off_t confirmed_offset = 0;

		//
		// Проверяем какие записи были успешно сброшены на диск
		//
		for (int i = 0; i < _xlog->wet_rows; ++i)
		{
			//
			// Если нашли запись, которая уже не полностью сброшена на диск
			//
			if (_xlog->wet_rows_offset[i] > tail)
			{
				say_error ("failed to sync %lli rows", (long long)(_xlog->wet_rows - i));

				//
				// Если на диск всё же была сброшена часть записей, то обрезаем файл по
				// размеру успешно сброшенных записей
				//
				if (confirmed_offset > 0)
				{
					if (fseeko (_xlog->fd, confirmed_offset, SEEK_SET) == -1)
						say_syserror ("fseeko");
					if (ftruncate (fileno (_xlog->fd), confirmed_offset) == -1)
						say_syserror ("ftruncate");
				}

				break;
			}

			//
			// Подтверждаем успешность сброса на диск очередной записи
			//
			confirmed_offset = _xlog->wet_rows_offset[i];

			say_debug3 ("confirmed offset %lli", (long long)confirmed_offset);

			//
			// Корректируем счётчики с учётом подтверждённых записей
			//
			++_xlog->next_lsn;
			++_xlog->rows;
		}
	}
	//
	// Если все данные успешно сброшены на диск, то просто фиксируем новые
	// значения счётчиков
	//
	else
	{
		tail             = _xlog->wet_rows_offset[_xlog->wet_rows - 1];
		_xlog->next_lsn += _xlog->wet_rows;
		_xlog->rows     += _xlog->wet_rows;
	}

#if HAVE_SYNC_FILE_RANGE
	_xlog->sync_bytes += tail - _xlog->offset;
	if (_xlog->sync_bytes > 32*4096)
	{
		sync_file_range (fileno (_xlog->fd), _xlog->sync_offset, 0, SYNC_FILE_RANGE_WRITE);
		_xlog->sync_offset += _xlog->sync_bytes;
		_xlog->sync_bytes = 0;
	}
#endif

	_xlog->bytes_written += tail - _xlog->offset;
	_xlog->offset         = tail;
	_xlog->wet_rows       = 0;

exit:
	//
	// Возвращаем @a lsn последней сохранённой в файле записи
	//
	return _xlog->next_lsn - 1;
}
@end

@implementation XLog03Template
-(u32)
version
{
	return 3;
}

-(const mark_t*)
row_mark
{
	static const u8 row_mark_value_v03[] = {0xFF, 0xFF, 0xFF, 0xFF};
	static const mark_t row_mark_v03 = {row_mark_value_v03, sizeof (row_mark_value_v03)};

	return &row_mark_v03;
}

-(const mark_t*)
eof_mark
{
	static const mark_t eof_mark_v03 = {NULL, 0};

	return &eof_mark_v03;
}

-(int)
read_header
{
	char buf[256];
	int year, mon, day, hour, min, sec;

	char* r = fgets (buf, sizeof (buf), fd);
	if (r == NULL)
		return -1;

	int n = sscanf (r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6)
		return -1;

	return 0;
}
@end

/**
 * @brief Заголовок записи журнала версии 04
 */
struct _row_v04
{
	i64 lsn;
	u16 type;
	u32 len;
	u8 data[];
} __attribute__((packed));

/**
 * @brief Получить указатель на заголовок записи из буфера
 */
static inline struct _row_v04* row_v04 (const struct tbuf* _tbuf)
{
	return (struct _row_v04*)_tbuf->ptr;
}

/**
 * @brief Преобразование записи в формате 04 в формат 12
 */
static struct tbuf*
convert_row_v04_to_v12 (struct tbuf* _m)
{
	struct tbuf* v12 = tbuf_alloc (_m->pool);

	//
	// Добавляем в буфер место под заголовок записи
	//
	tbuf_append (v12, NULL, sizeof (struct row_v12));
	//
	// Очищаем заголовок
	//
	memset (row_v12 (v12), 0, sizeof (struct row_v12));

	//
	// Заполняем заголовок данными из заголовка записи версии 04
	//
	row_v12 (v12)->lsn = row_v04 (_m)->lsn;
	row_v12 (v12)->scn = row_v04 (_m)->lsn;
	row_v12 (v12)->tm  = 0;
	row_v12 (v12)->len = row_v04 (_m)->len + sizeof (u16); /* type */
	row_v12 (v12)->tag = wal_data|TAG_WAL;

	//
	// Тип записи добавляем в буфер как часть данных записи
	//
	tbuf_add_dup (v12, &row_v04 (_m)->type);

	//
	// Добавляем данные записи в буфер
	//
	tbuf_append (v12, _m->ptr + sizeof (struct _row_v04), row_v04 (_m)->len);

	//
	// Считаем контрольную сумму данных
	//
	row_v12 (v12)->data_crc32c = crc32c (0, row_v12 (v12)->data, row_v12 (v12)->len);

	//
	// Считаем контрольную сумму заголовка записи
	//
	size_t header_crc32_s = field_sizeof (struct row_v12, header_crc32c);
	row_v12 (v12)->header_crc32c = crc32c (0, v12->ptr + header_crc32_s, sizeof (struct row_v12) - header_crc32_s);

	return v12;
}

@implementation XLog04
-(u32)
version
{
	return 4;
}

-(const mark_t*)
row_mark
{
	static const u8 row_mark_value_v04[] = {0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF};
	static const mark_t row_mark_v04 = {row_mark_value_v04, sizeof (row_mark_value_v04)};

	return &row_mark_v04;
}

-(const mark_t*)
eof_mark
{
	static const u8 eof_mark_value_v04[] = {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
	static const mark_t eof_mark_v04 = {eof_mark_value_v04, sizeof (eof_mark_value_v04)};

	return &eof_mark_v04;
}

-(int)
read_header
{
	char buf[256];
	int year, mon, day, hour, min, sec;

	char* r = fgets (buf, sizeof (buf), fd);
	if (r == NULL)
		return -1;

	int n = sscanf(r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6)
		return -1;

	return 0;
}

-(struct row_v12*)
read_row
{
	//
	// Буфер под чтение записи версии 04
	//
	struct tbuf* m = tbuf_alloc (fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	tbuf_append (m, NULL, sizeof (struct _row_v04));
	//
	// Читаем заголовок из файла
	//
	if (fread (m->ptr, sizeof (struct _row_v04), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (m, NULL, row_v04 (m)->len);
	//
	// Читаем данные из файла
	//
	if (fread (row_v04 (m)->data, row_v04 (m)->len, 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}

	//
	// Читаем контрольную сумму записи
	//
	u32 row_crc;
	if (fread (&row_crc, sizeof (row_crc), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}

	//
	// Подсчитываем контрольную сумму прочитанных данных
	//
	u32 calc_crc = crc32 (m->ptr, tbuf_len (m));

	//
	// Если контрольный суммы не совпадают
	//
	if (row_crc != calc_crc)
	{
		say_error ("data crc32c mismatch %x %x", row_crc, calc_crc);
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIu64, __func__, row_v04 (m)->lsn);

	//
	// Возвращаем преобразованную в формат 12 версию записи
	//
	return convert_row_v04_to_v12 (m)->ptr;
}
@end

struct tbuf*
convert_row_v11_to_v12 (struct tbuf* _v11)
{
	struct tbuf* v12 = tbuf_alloc (_v11->pool);

	//
	// Резервируем в буфере место под заголовок
	//
	tbuf_append (v12, NULL, sizeof (struct row_v12));
	//
	// Очищаем заголовок
	//
	memset (row_v12 (v12), 0, sizeof (struct row_v12));

	//
	// Заполняем заголовок данными из заголовка записи версии 11
	//
	row_v12 (v12)->scn = row_v11 (_v11)->lsn;
	row_v12 (v12)->lsn = row_v11 (_v11)->lsn;
	row_v12 (v12)->tm  = row_v11 (_v11)->tm;
	row_v12 (v12)->len = row_v11 (_v11)->len - sizeof (u16) - sizeof (u64); /* tag & cookie */

	//
	// Переходим к данным в буфере записи версии 11
	//
	tbuf_ltrim (_v11, sizeof (struct _row_v11));

	//
	// Восстанавливаем тэг записи
	//
	u16 tag = read_u16 (_v11);
	if (tag == (u16)-1)
	{
		row_v12 (v12)->tag = snap_data|TAG_SNAP;
	}
	else if (tag == (u16)-2)
	{
		row_v12 (v12)->tag = wal_data|TAG_WAL;
	}
	else
	{
		say_error ("unknown tag %i", (int)tag);
		return NULL;
	}

	//
	// Пропускаем куку
	//
	(void)read_u64 (_v11);

	//
	// Оставшиеся данные переписываем в итоговый буфер
	//
	tbuf_append (v12, _v11->ptr, row_v12 (v12)->len);

	//
	// Контрольная сумма блока данных
	//
	row_v12 (v12)->data_crc32c = crc32c (0, _v11->ptr, row_v12 (v12)->len);

	//
	// Контрольная сумма заголовка
	//
	size_t header_crc32c_s = field_sizeof (struct row_v12, header_crc32c);
	row_v12 (v12)->header_crc32c = crc32c (0, v12->ptr + header_crc32c_s, sizeof (struct row_v12) - header_crc32c_s);

	return v12;
}

@implementation XLog11
-(u32)
version
{
	return 11;
}

-(int)
write_header:(const i64*)_shard_scn_map
{
	assert (_shard_scn_map == NULL);

	fwrite (xdir_filetype (dir), strlen (xdir_filetype (dir)), 1, fd);
	fwrite (g_v11, strlen (g_v11), 1, fd);
	fwrite ("\n", 1, 1, fd);

	if (((offset = ftello (fd)) < 0) || ferror (fd))
		return -1;

	return 0;
}

-(struct row_v12*)
read_row
{
	struct tbuf* v11 = tbuf_alloc (fiber->pool);

	//
	// Аллоцируем память под заголовок записи
	//
	tbuf_ensure (v11, sizeof (struct _row_v11));
	//
	// Читаем заголовок записи из файла
	//
	if (fread (v11->ptr, sizeof (struct _row_v11), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}
	//
	// Проматываем указатель буфера для добавления данных на область
	// данных записи
	//
	tbuf_append (v11, NULL, offsetof (struct _row_v11, data));

	//
	// Считаем CRC32 загруженного заголовка по полям <lsn, tm, len, data_crc32c>
	//
	size_t header_crc_s = offsetof (struct _row_v11, lsn);
	u32 header_crc = crc32c (0, v11->ptr + header_crc_s, sizeof (struct _row_v11) - header_crc_s);
	//
	// ... и проверяем корректность загрузки заголовка
	//
	if (row_v11 (v11)->header_crc32c != header_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Добавляем в буфер память под данные записи
	//
	tbuf_ensure (v11, tbuf_len (v11) + row_v11 (v11)->len);
	//
	// Читаем данные записи из файла
	//
	if (fread (row_v11 (v11)->data, row_v11 (v11)->len, 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}

	//
	// Проматываем указатель буфера для добавления данных за область записи
	//
	tbuf_append (v11, NULL, row_v11 (v11)->len);

	//
	// Считаем CRC32 данных записи
	//
	u32 data_crc = crc32c (0, row_v11 (v11)->data, row_v11 (v11)->len);
	//
	// ... и проверяем корректность загрузки данных
	//
	if (row_v11 (v11)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	//
	// Если длина загруженной записи меньше чем заголовок и обязательный тэг,
	// то запись прочитана не полностью
	//
	if (tbuf_len (v11) < (sizeof (struct _row_v11) + sizeof (u16)))
	{
		say_error ("row is too short");
		return NULL;
	}

	say_debug2 ("%s: lsn:%" PRIi64, __func__, row_v11 (v11)->lsn);

	//
	// Конвертируем запись версии 11 в запись версии 12
	//
	struct row_v12* v12 = row_v12 (convert_row_v11_to_v12 (v11)->ptr);

	//
	// Некоторые старые версии снапшотов Tarantool'а содержат все
	// записи с lsn == 0, то есть использование lsn из записи сбросит
	// lsn, установленный snap_initial_tag в 0. Так же снапшоты версии 0.11
	// подразумевают, что scn == lsn, поэтому scn тоже корректируем
	//
	if ((v12->lsn == 0) && ((v12->tag&TAG_SNAP) == TAG_SNAP))
		v12->scn = v12->lsn = self->lsn;

	return v12;
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row12 data:(const void*)_data
{
	assert (_row12->tag & ~TAG_MASK);
	assert (_row12->len > 0); /* fwrite() has funny behavior if size == 0 */

	struct _row_v11 row;
	u16 tag    = _row12->tag&TAG_MASK;
	u64 cookie = 0;

	if (tag == snap_data)
	{
		tag = (u16)-1;
	}
	else if (tag == wal_data)
	{
		tag = (u16)-2;
	}
	else if ((tag == snap_initial) || (tag == snap_final) || (tag == wal_final))
	{
		/* SEGV value non equal to NULL */
		return (const struct row_v12 *)(intptr_t)1;
	}
	else
	{
		say_error ("unknown tag %i", (int)tag);
		errno = EINVAL;

		return NULL;
	}

	_row12->lsn = row.lsn = xlog_next_lsn (self);
	if (_row12->scn == 0)
		_row12->scn = _row12->lsn;

	//
	// When running remote recovery of octopus (read: we'r replica) remote
	// rows come in v12 format with SCN != 0
	//
	// If cfg.io_compat enabled, ensure invariant LSN == SCN, since in this
	// mode rows doesn't have distinct SCN field
	//
	if (_row12->scn != _row12->lsn)
	{
		say_error ("io_compat mode doesn't support SCN tagged rows");
		errno = EINVAL;

		return NULL;
	}

	row.tm  = ev_now();
	row.len = sizeof (tag) + sizeof (cookie) + _row12->len;

	//
	// Контрольная сумма данных
	//
	row.data_crc32c = crc32c (0, (void*)&tag, sizeof (tag));
	row.data_crc32c = crc32c (row.data_crc32c, (void*)&cookie, sizeof (cookie));
	row.data_crc32c = crc32c (row.data_crc32c, _data, _row12->len);

	//
	// Контрольная сумма заголовка
	//
	row.header_crc32c = crc32c (0, (void*)&row + sizeof (row.header_crc32c), sizeof (row) - sizeof (row.header_crc32c));

	//
	// Пишем запись в журнал
	//
	if ((fwrite (g_row_mark_value, sizeof (g_row_mark_value), 1, fd) != 1) ||
		(fwrite (&row, sizeof (row), 1, fd) != 1) ||
		(fwrite (&tag, sizeof (tag), 1, fd) != 1) ||
		(fwrite (&cookie, sizeof (cookie), 1, fd) != 1) ||
		(fwrite (_data, _row12->len, 1, fd) != 1))
	{
		say_syserror ("fwrite");

		return NULL;
	}

	//
	// Фиксируем добавление записи в журнал
	//
	xlog_append_successful (self, sizeof (g_row_mark_value) + sizeof (row) + sizeof (tag) + sizeof (cookie) + _row12->len);

	return _row12;
}
@end

@implementation XLog12
-(u32)
version
{
	return 12;
}

-(int)
read_header
{
	char buf[256];
	for (;;)
	{
		char* r = fgets (buf, sizeof (buf), fd);
		if (r == NULL)
			return -1;

		if ((strcmp (r, "\n") == 0) || (strcmp (r, "\r\n") == 0))
			break;
	}

	return 0;
}

-(int)
write_header:(const i64*)_shard_scn_map
{
	fwrite (xdir_filetype (dir), strlen (xdir_filetype (dir)), 1, fd);
	fwrite (g_v12, strlen (g_v12), 1, fd);
	fprintf (fd, "Created-by: octopus\n");
	if (cfg.log_io_octopus_version > 0)
		fprintf (fd, "Octopus-version: %s\n", octopus_version ());

	if (_shard_scn_map)
	{
		for (int i = 0; i < MAX_SHARD; ++i)
		{
			if (_shard_scn_map[i] != 0)
			{
				if (i == 0)
					fprintf (fd, "SCN: %"PRIi64"\n", _shard_scn_map[i]);
				else
					fprintf (fd, "SCN-%i: %"PRIi64"\n", i, _shard_scn_map[i]);
			}
		}
	}

	fprintf (fd, "\n");
	if (((offset = ftello (fd)) < 0) || ferror (fd))
		return -1;

	return 0;
}

-(struct row_v12*)
read_row
{
	//
	// Распределяем буфер для чтения в пуле текущего потока управления
	//
	struct tbuf* m = tbuf_alloc (fiber->pool);

	//
	// Резервируем достаточно памяти в буфере для загрузки заголовка
	// записи
	//
	tbuf_ensure (m, sizeof (struct row_v12));
	//
	// Читаем заголовок записи непосредственно в буфер
	//
	if (fread (m->ptr, sizeof (struct row_v12), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error("fread error");
		return NULL;
	}
	//
	// Корректируем размер буфера с учётом прочитанных данных
	//
	tbuf_append (m, NULL, offsetof (struct row_v12, data));

	//
	// Считаем контрольную сумму заголовка записи
	//
	size_t header_crc_s = offsetof (struct row_v12, lsn);
	u32 header_crc = crc32c (0, m->ptr + header_crc_s, sizeof (struct row_v12) - header_crc_s);
	//
	// Проверяем корректность загрузки данных
	//
	if (row_v12 (m)->header_crc32c != header_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Резервируем в буфере достаточно места для загрузки пользовательских
	// данных записи
	//
	tbuf_ensure (m, tbuf_len (m) + row_v12 (m)->len);
	//
	// Читаем пользовательские данные непосредственно в буфер
	//
	if (fread (row_v12 (m)->data, row_v12 (m)->len, 1, fd) != 1)
	{
		if (ferror (fd))
			say_error("fread error");
		return NULL;
	}
	//
	// Корректируем размер буфера с учётом прочитанных данных
	//
	tbuf_append (m, NULL, row_v12 (m)->len);

	//
	// Считаем контрольную сумму пользовательских данных
	//
	u32 data_crc = crc32c (0, row_v12 (m)->data, row_v12 (m)->len);
	//
	// Проверяем корректность загрузки данных
	//
	if (row_v12 (m)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	//
	// Проверяем размер загруженных данных
	//
	assert (tbuf_len (m) == (sizeof (struct row_v12) + row_v12 (m)->len));

	//
	// Корректируем тэги для записей, сохранённых в стиле предыдущих
	// версий
	//
	fixup_row_v12 (row_v12 (m));

	say_debug2 ("%s: lsn:%" PRIi64, __func__, row_v12 (m)->lsn);
	return m->ptr;
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row data:(const void*)_data
{
	assert (_row->tag & ~TAG_MASK);
	assert (_row->len > 0); /* fwrite() has funny behavior if size == 0 */

	//
	// Устанавливаем LSN записи по счётчику LSN данного файла
	//
	_row->lsn = xlog_next_lsn (self);
	//
	// Считаем контрольную сумму пользовательских данных
	//
	_row->data_crc32c = crc32c (0, _data, _row->len);
	//
	// Считаем контрольную сумму заголовка записи (вместе с _row->data_src32c,
	// поэтому контрольную сумму заголовка считаем ПОСЛЕ контрольной суммы
	// пользовательских данных)
	//
	_row->header_crc32c = crc32c (0, (unsigned char*)_row + sizeof (_row->header_crc32c), sizeof (*_row) - sizeof (_row->header_crc32c));

	//
	// Пишем в файл маркер записи, заголовок записи и пользовательские данные
	//
	if ((fwrite (g_row_mark_value, sizeof (g_row_mark_value), 1, fd) != 1) ||
		(fwrite (_row, sizeof (*_row), 1, fd) != 1) ||
		(fwrite (_data, _row->len, 1, fd) != 1))
	{
		say_syserror ("fwrite");

		return NULL;
	}

	//
	// Фиксируем добавление в файл нового объёма данных
	//
	xlog_append_successful (self, sizeof (g_row_mark_value) + sizeof (*_row) + _row->len);

	return _row;
}
@end

@implementation Snap12
-(const struct row_v12*)
append_row:(struct row_v12*)_row12 data:(const void*)_data
{
	//
	// Добавляем строку в файл снапшота
	//
	const struct row_v12* row = [super append_row:_row12 data:_data];
	if (row == NULL)
		return NULL;

	//
	// Общая сумма сохранённых данных
	//
	bytes += sizeof (*row) + row->len;

	//
	// Начинаем период расчёта показателей средней скорости сохранения
	// данных на диске
	//
	if (last_ts == 0)
	{
		bytes   = 0;
		last_ts = ev_now ();
		step_ts = ev_now ();

		return row;
	}

	//
	// Пока число строк не кратно 256, больше ничего не делаем, чтобы
	// не слишком часто делать учёт лимита скорости сохранения данных
	// на диск
	//
	if ((rows%256) != 0)
		return row;

	//
	// Снапшот сохраняется в синхронном режиме, поэтому нам придётся
	// вручную обновлять время для расчётов
	//
	ev_now_update ();

	//
	// Если ограничений на скорость нет
	//
	if (cfg.snap_io_rate_limit <= 0)
	{
		//
		// Если с момента завершения предыдущей синхронизации прошло больше
		// 0.1 секунды (не запускаем синхронизацию слишком часто)
		//
		if ((ev_now () - step_ts) > 0.1)
		{
			//
			// Сбрасываем данные на диск
			//
			if (xlog_flush (self) < 0)
				return NULL;
			if (cfg.snap_fadvise_dont_need)
				xlog_fadvise_dont_need (self);

			//
			// Обновляем время завершения фиксации данных
			//
			ev_now_update ();
			step_ts = ev_now ();
		}

		return row;
	}

	//
	// Сюда мы попадаем, если задано ограничение на скорость и мы
	// уже какое-то время сохраняем данные
	//

	//
	// Ограничение на скорость записи данных на диск задано в мегабайтах
	// в секунду, пересчитываем в байты в секунду
	//
	const int io_rate_limit = cfg.snap_io_rate_limit*1024*1024;

	//
	// Если с момента завершения предыдущей синхронизации прошло больше
	// 0.02 секунды (не запускаем синхронизацию слишком часто)
	//
	if ((ev_now () - step_ts) > 0.02)
	{
		//
		// Интервал времени, прошедший с момента начала расчёта средней
		// скорости сохранения данных
		//
		double delta = ev_now () - last_ts;
		//
		// Считаем среднюю скорость сохранения данных на диск
		//
		size_t bps = bytes/delta;

		//
		// Если средняя скорость больше заданного ограничения
		//
		if (bps > io_rate_limit)
		{
			//
			// Рассчитываем интервал времени (в секундах), которое нужно
			// подождать, чтобы средняя скорость сохранения данных снизилась
			// до заданного значения
			//
			double sec = delta*(bps - io_rate_limit)/io_rate_limit;

			//
			// Выдерживаем рассчитанное время полностью блокируя процесс
			// сохранения снапшота
			//
			// При сбросе снапшота нужно использовать именно блокирующую
			// функцию, а не fiber_sleep, так как нам нужно, чтобы состояние
			// шардов гарантировано не менялось в процессе записи снапшота
			//
			// @see snap_write в log_io_recovery.m
			//
			usleep (sec*1e6);

			//
			// После слипа обновляем текущее время, показатели не пересчитываем,
			// они нам больше не понадобятся
			//
			ev_now_update ();
		}

		//
		// Здесь у нас гарантировано скорость меньше заданного лимита, так
		// как мы специально для этого сделали паузу, поэтому начинаем сброс
		// данных на диск
		//
		if (xlog_flush (self) < 0)
			return NULL;
		if (cfg.snap_fadvise_dont_need)
			xlog_fadvise_dont_need (self);

		//
		// Поскольку синхронизация может выполняться ощутимое время, то
		// обновляем текущее время и время завершения очередной синхронизации
		// данных
		//
		ev_now_update ();
		step_ts = ev_now ();
	}

	//
	// Если период расчёта средней скорости сохранения данных превысил
	// одну секунду, то сбрасываем все параметры для расчёта ограничения
	// скорости
	//
	// Иначе предыдущие провалы в скорости сохранения начнут слишком сильно
	// влиять на наше решение делать паузы или нет и мы, в начале сильно
	// притормозив по независящим от нас причинам (например нас долго держал
	// какой-то активный процесс) можем получить в конце записи снапшота
	// полное отсутствие ограничения на скорость сохранения данных и,
	// соответственно, ругань от админов, что наш процесс забил весь процессор
	// и пропускную способность дисковой подсистемы
	//
	if (ev_now () > (last_ts + 1))
	{
		bytes   = 0;
		last_ts = ev_now ();
		step_ts = ev_now ();
	}

	return row;
}
@end

@implementation XLogDir
/**
 * @brief Инициализация класса каталога журналов/снапшотов
 */
static XLogDir*
xdir_init (XLogDir* _xdir, const char* _dirname, Class _xlog_class)
{
	assert (_xdir);

	[_xdir init];

	_xdir->dirname = _dirname;

	_xdir->fd = open (_xdir->dirname, O_RDONLY);
	if (_xdir->fd < 0)
		panic ("can't open dir: %s: %s", _xdir->dirname, strerror_o (errno));

	_xdir->xlog_class = _xlog_class;

	return _xdir;
}

const char*
xdir_filetype (XLogDir* _xdir)
{
	assert (_xdir);

	return _xdir->filetype;
}

const char*
xdir_dirname (XLogDir* _xdir)
{
	assert (_xdir);

	return _xdir->dirname;
}

int
xdir_fd (XLogDir* _xdir)
{
	assert (_xdir);

	return _xdir->fd;
}

int
xdir_sync (XLogDir* _xdir)
{
	assert (_xdir);

	return fsync (_xdir->fd);
}

id
xdir_free (XLogDir* _xdir)
{
	assert (_xdir);

	close (_xdir->fd);

	return [_xdir free];
}

int
xdir_lock (XLogDir* _xdir)
{
	assert (_xdir);

	return flock (_xdir->fd, LOCK_EX|LOCK_NB);
}

int
xdir_stat (XLogDir* _xdir, struct stat* _buf)
{
	assert (_xdir);

	return fstat (_xdir->fd, _buf);
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename_full (XLogDir* _xdir, i64 _lsn, const char* _prefix, const char* _suffix)
{
	assert (_xdir);

	//
	// Распределяем память под имя файла статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	// FIXME: может стоит делать для этого буфер в XLogDir, чтобы
	//        хотя бы по разным xdir буфера не пересекались?
	//
	static char filename[PATH_MAX + 1];

	snprintf (filename, sizeof (filename), "%s%s/%020"PRIi64"%s%s", _prefix, _xdir->dirname, _lsn, _xdir->suffix, _suffix);

	return filename;
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename_suffix (XLogDir* _xdir, i64 _lsn, const char* _suffix)
{
	assert (_xdir);

	return xdir_format_filename_full (_xdir, _lsn, "", _suffix);
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename (XLogDir* _xdir, i64 _lsn)
{
	assert (_xdir);

	return xdir_format_filename_full (_xdir, _lsn, "", "");
}

XLog*
xdir_open_for_read (XLogDir* _xdir, i64 _lsn)
{
	assert (_xdir);

	return xlog_open_for_read (xdir_format_filename (_xdir, _lsn), _xdir);
}

XLog*
xdir_open_for_write (XLogDir* _xdir, i64 _lsn, const i64* _shard_scn_map)
{
	assert (_xdir);
	assert (_lsn > 0);

	//
	// Объявляем здесь, чтобы нормально обработать ошибки
	//
	char* fbuf = NULL;
	FILE* fd   = NULL;
	XLog* xlog = NULL;

	//
	// Финальное имя файлп
	//
	const char* filename = xdir_format_filename (_xdir, _lsn);

	//
	// Если запись файлов журналов не разрешена и при этом файл уже
	// существует, то выходим по ошибке
	//
	if (!g_allow_snap_overwrite && (access (filename, F_OK) == 0))
	{
		errno = EEXIST;
		say_error ("failed to create '%s': file already exists", filename);
		goto error;
	}

	//
	// Имя файла для журнала, в который будет вестись запись
	//
	filename = xdir_format_filename_suffix (_xdir, _lsn, g_inprogress_suffix);

	//
	// .inprogress file не может потверждённых записей, поэтому перезаписываем его
	// без дополнительных сообщений
	//
	fd = fopen (filename, "w");
	if (!fd)
	{
		say_syserror ("fopen of %s for writing failed", filename);
		goto error;
	}

	//
	// Создаём описатель файла журнала, тип которого задан в описателе каталога
	//
	// Для снапшотов отключаем режим сохранения черновых записей. Снапшот может
	// быть сохранён только целиком
	//
	fbuf = set_file_buf (fd, 1024*1024);
	xlog = xlog_init ([_xdir->xlog_class alloc], filename, fd, _xdir, fbuf, _lsn, LOG_WRITE, 1,
						(strcmp (xdir_filetype (_xdir), g_snap_mark) == 0));

	if (!xlog)
		goto error;

	//
	// Если всё ок, то сбрасываем локальные переменные, чтобы они не
	// освобождались на следующей ошибке, так как здесь они уже
	// привязаны к xlog
	//
	fbuf = NULL;
	fd   = NULL;

	if ([xlog write_header:_shard_scn_map] < 0) {
		say_syserror ("failed to write header");
		goto error;
	}

	return xlog;

error:
	if (fd)
		fclose (fd);

	free (fbuf);
	xlog_free (xlog);

	return NULL;
}

/**
 * @brief Просканировать каталог журналов для сбора массива @a lsn,
 *        на которые разбит журнал
 *
 * Журнал разбит на множество файлов журнала, каждый из которых именуется
 * @a lsn с которого начинаются записи в этом журнале. Для того, чтобы всё
 * это работало, чтобы @lsn записей, сохраняемых в этом журнале, нумеровались
 * с помощью монотонно возрастающей последовательности.
 */
static ssize_t
xdir_scan (XLogDir* _xdir, i64** _lsns)
{
	assert (_xdir);

	ssize_t result = -1;

	//
	// Каталог для сканирования
	//
	DIR* dh = opendir (_xdir->dirname);
	if (dh == NULL)
		goto out;

	//
	// Массив под результаты сканирования с начальным резервом
	//
	size_t size = 1024;
	i64* lsns = palloc (fiber->pool, sizeof (i64)*size);
	if (lsns == NULL)
		goto out;

	//
	// Сканируем каталог выбирая из него все файлы журналов и
	// преобразуя их имена в @a lsn
	//
	errno = 0;
	size_t i = 0;
	struct dirent* dent = NULL;
	while ((dent = readdir (dh)) != NULL)
	{
		//
		// Пытаемся выделить lsn из имени файла
		//
		char* psuffix = dent->d_name;
		i64 lsn = strtoll (dent->d_name, &psuffix, 10);

		//
		// Проверяем, что мы разбирали именно файл журнала (по расширению)
		//
		if ((dent->d_name == psuffix) || (strncmp (psuffix, _xdir->suffix, strlen (_xdir->suffix)) != 0))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Проверяем валидность значения @a lsn
		//
		if ((lsn == LLONG_MAX) || (lsn == LLONG_MIN))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Запоминаем выделенный @a lsn
		//
		lsns[i++] = lsn;

		//
		// Если достигли конца ранее распределённого под результат массива,
		// то перераспределяем его с увеличением размера в два раза от
		// текущего
		//
		if (i == size)
		{
			lsns = prealloc (fiber->pool, lsns, sizeof (i64)*size, sizeof (i64)*size*2);
			if (lsns == NULL)
				goto out;

			size = size*2;
		}
	}

	//
	// Сортируем массив @a lsn по возрастанию значений
	//
	qsort (lsns, i, sizeof (i64), cmp_i64);

	//
	// Запоминаем успешный результата
	//
	*_lsns = lsns;
	result = i;

out:
	if (errno != 0)
		say_syserror ("error reading directory `%s'", _xdir->dirname);

	if (dh != NULL)
		closedir (dh);

	return result;
}

i64
xdir_greatest_lsn (XLogDir* _xdir)
{
	assert (_xdir);

	//
	// Сканируем файлы в каталоге
	//
	i64* lsns;
	ssize_t count = xdir_scan (_xdir, &lsns);

	//
	// При ошибке возвращаем код ошибки от xdir_scan
	//
	if (count <= 0)
		return count;

	return lsns[count - 1];
}

XLog*
xdir_xlog_containg_lsn (XLogDir* _xdir, i64 _lsn)
{
	assert (_xdir);

	i64* lsns;
	ssize_t count = xdir_scan (_xdir, &lsns);

	//
	// При ошибке сканирования
	//
	if (count <= 0)
		return nil;

	//
	// Если заданный @a lsn меньше наименьшего @a lsn в каталоге
	//
	if (_lsn < *lsns)
	{
		say_warn ("%s: requested lsn:%"PRIi64" is missing", __func__, _lsn);
		return nil;
	}

	//
	// Начиная с наименьшего из @a lsn
	//
	while (count > 1)
	{
		//
		// Если заданный @a lsn находится в пределах одного из журналов,
		// то мы нашли нужный журнал
		//
		if ((*lsns <= _lsn) && (_lsn < *(lsns + 1)))
			goto out;

		++lsns;
		--count;
	}

	//
	// Если мы дошли до конца списка журналов, то возвращаем последний,
	// поскольку здесь слишком сложно проверять имеет или нет последний
	// журнал запись с заданным @a lsn
	//

out:
	say_debug2 ("%s: target_lsn:%"PRIi64 " file_lsn:%"PRIi64, __func__, _lsn, *lsns);

	return xdir_open_for_read (_xdir, *lsns);
}

/**
 * @brief Вернуть список @a scn для заданного списка @a _lsn и шарда
 *
 * @a scn будут содержать -1 в случае ошибки чтения журнала с заданным @a lsn,
 * 0 - если в журнале с заданным @a lsn шард с заданным @a _shard_id отсутствует
 * и значение @a scn для шарда @a _shard_id.
 */
static i64*
xdir_scan_for_shard (XLogDir* _xdir, int _shard_id, i64* _lsn, int _count)
{
	assert (_xdir);

	i64* scns = p0alloc (fiber->pool, sizeof (i64)*_count);

	//
	// Для всех заданных @ _lsn
	//
	for (int i = 0; i < _count; ++i)
	{
		//
		// Имя файла журнала (сканируем только закрытые журналы)
		//
		const char* filename = xdir_format_filename (_xdir, _lsn[i]);

		//
		// Открываем файл журнала
		//
		FILE* fd = fopen (filename, "r");
		if (!fd)
		{
			say_syserror ("fopen of %s for reading failed in %s", filename, __func__);
			scns[i] = -1;
			continue;
		}

		//
		// Конструируем формат для вызова функции сканирования буфера
		//
		char fmt[256] = {'\0'};
		if (_shard_id == 0)
			snprintf (fmt, sizeof (fmt), "SCN: %%"PRIi64);
		else
			snprintf (fmt, sizeof (fmt), "SCN-%i: %%"PRIi64, _shard_id);

		//
		// Построчно сканируем заголовок файла журнала
		//
		for (;;)
		{
			char buf[256];
			i64 scn;

			//
			// Загружаем новую строку из файла журнала в буфер
			//
			if (fgets (buf, sizeof (buf), fd) == NULL)
			{
				say_syserror ("fgets failed for %s in %s", filename, __func__);
				scns[i] = -1;
				break;
			}

			//
			// Если буфер представляет собой пустую строку, то весь заголовок
			// файла журнала просканирован и ничего не найдено. Поскольку у нас
			// весь список @a scns инициализирован нулями, то здесь можно ничего
			// не делать
			//
			if ((strcmp (buf, "\n") == 0) || (strcmp (buf, "\r\n") == 0))
				break;

			//
			// Пытаемся выделить из буфера @a scn для заданного шарда. Поскольку
			// строка формата уже включает в себя индекс шарда, то здесь дополнительно
			// совпадение на номер шарда не проверяем
			//
			if (sscanf (buf, fmt, &scn) == 1)
			{
				scns[i] = scn;
				break;
			}
		}
	}

	return scns;
}

XLog*
xdir_find_with_lsn (XLogDir* _xdir, i64 _lsn)
{
	assert (_xdir);

	//
	// Загружаем отсортированный список @a lsn для всех файлов
	// в каталоге журналов
	//
	i64* lsns;
	ssize_t count = xdir_scan (_xdir, &lsns);

	//
	// Ищем @a lsn файла журнала, который содержит заданный @a _lsn
	//
	i64 lsn = find (count, "LSN", _lsn, lsns, lsns, le_i64);
	if (lsn <= 0)
		return nil;

	//
	// Открываем найденный журнал для чтения
	//
	return xdir_open_for_read (_xdir, lsn);
}

XLog*
xdir_find_with_scn (XLogDir* _xdir, i64 _scn, int _shard_id)
{
	assert (_xdir);

	//
	// Загружаем отсортированный список @a lsn для всех файлов
	// в каталоге журналов
	//
	i64* lsns;
	ssize_t count = xdir_scan (_xdir, &lsns);

	//
	// Загружаем список @a scn, соответствующие заданному шарду
	// для всех файлов журналов
	//
	i64* scns = xdir_scan_for_shard (_xdir, _shard_id, lsns, count);

	//
	// Ищем @a lsn журнала, который содержит запись для заданного
	// шарда с заданным @a scn
	//
	// Если у нас были откаты @a scn записей, то будет найден последний
	// из журналов, который содержит заданный @a scn
	//
	i64 lsn = find (count, "SCN", _scn, scns, lsns, lt_i64);
	if (lsn <= 0)
		return nil;

	//
	// Открываем найденный журнал для чтения
	//
	return xdir_open_for_read (_xdir, lsn);
}

XLogDir*
xdir_wal_new (const char* _dirname)
{
	XLogDir* xdir = xdir_init ([XLogDir alloc], _dirname, [XLog12 class]);
	if (xdir)
	{
		xdir->filetype = g_xlog_mark;
		xdir->suffix = ".xlog";
	}

	return xdir;
}

XLogDir*
xdir_snap_new (const char* _dirname)
{
	XLogDir* xdir = xdir_init ([XLogDir alloc], _dirname, [Snap12 class]);
	if (xdir)
	{
		xdir->filetype = g_snap_mark;
		xdir->suffix = ".snap";
	}

	return xdir;
}
@end

register_source();
