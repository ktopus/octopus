/**
 * @file
 * @brief Модуль работы с файлами и каталогами журналов и снапшотов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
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
#import <tbuf.h>
#import <pickle.h>

#import <log_io.h>
#import <log_io_xlog.h>

#if !HAVE_DECL_FDATASYNC
extern int fdatasync (int fd);
#endif

static const char* g_v04 = "0.04\n";
static const char* g_v11 = "0.11\n";
static const char* g_v12 = "0.12\n";
static const char* g_v14 = "0.14\n";

static const char* g_snap_mark = "SNAP\n";
static const char* g_xlog_mark = "XLOG\n";
static const char* g_inprogress_suffix = ".inprogress";

/**
 * @brief Маркер начала записи для версий журнала v11, v12 и v14
 *
 * Задание маркера как массива байт будет одинаково работать на
 * любой архитектуре в отличии от задания маркера как целого
 * числа.
 */
static const u8 g_row_mark_value[] = {0xED, 0xAB, 0x0B, 0xBA};

/**
 * @brief Маркер конца журнала для версий журнала v11, v12 и v14
 */
static const u8 g_eof_mark_value[] = {0x1E, 0xAB, 0xAD, 0x10};

const u32 g_version_11 = 11;
const u32 g_version_12 = 12;
const u32 g_version_14 = 14;
XDir* g_snap_dir = nil;
XDir* g_wlog_dir = nil;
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
 * @brief Назначить буфер для блочного чтения/записи файла
 */
static char*
set_file_buf (FILE* _fd, size_t _size)
{
	char* vbuf = xmalloc (_size);
	setvbuf (_fd, vbuf, _IOFBF, _size);

	return vbuf;
}

/**
 * @brief Гарантировать, что тэг журнала/снапшота соответствует версии 14
 *
 * @param[in] _tag тэг записи из журнала/снапшота любой версии
 * @param[in] _type тип записи, соответствущий источнику (TAG_SNAP для
 *                  снапшотов и TAG_WLOG для журналов)
 *
 * FIXME: могут быть проблемы с загрузкой записей через feeder, так как
 *        нам нужно указать откуда загружена запись - из снапшота или из
 *        журнала. Не все записи можно различить только по тэгам, так как
 *        некоторые из них могут появляться и в снапшоте и в журнале (
 *        для версии 12). Придётся как-то трэчить что именно сейчас грузится
 *        через feeder. Можно попробовать ориентироваться на состояние
 *        [shard executor] - если @a *LOCAL_SNAP или @a *REMOTE_SNAP -
 *        значит грузим снапшот, иначе - грузим журнал. Исключение -
 *        состояние @a *INITIAL, но в этом состоянии может пойти только
 *        тэг @a snap_initial для снапшота для версии 12 и её отправлять
 *        всегда с типом TAG_SNAP как и положено, а всё остальное - TAG_WLOG,
 *        так как с других тэгов может начинаться только журнал. Для версии
 *        12 если запись имеет scn == -1, то она отправляется минуя фильтры,
 *        (это записи snap_initial/snap_final), так что всё норм. Если
 *        версия 12 отправляет записи версии 11, то она эти "скобки"
 *        эмулирует. А для версии 11 записи журнала и снапшота легко
 *        различаются по тэгам. Так что так или иначе, но различить
 *        получится.
 */
static u16
fix_tag (u16 _tag, u16 _type)
{
	assert ((_type == TAG_SNAP) || (_type == TAG_WLOG));

	//
	// Очищаем тэг от типа, так как в предыдущих версиях тип тэга не
	// нёс по сути никакой нагрузки. Сэйчас же тип указывает откуда
	// именно загружена записи и есть или нет у неё дополнительные
	// данные в поле @a data
	//
	u16 tag = _tag&TAG_MASK;

	//
	// В зависимости от тэга и источника записи назначаем тип
	// тэга
	//
	switch (tag)
	{
		case snap_initial:
		case snap_final:
		case snap_data:
		case shard_final:
			if (_type != TAG_SNAP)
				panic ("%s: mismatch tag type %"PRIu16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_SNAP;

		case nop:
		case wlog_data:
		case run_crc:
		case shard_alter:
		case shard_vote:
			if (_type != TAG_WLOG)
				panic ("%s: mismatch tag type %"PRIu16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_WLOG;

		case shard_state:
		case wlog_cut:
		case wlog_scn:
			return tag|TAG_SYS;

		case shard_create:
		case tlv:
		default:
			return tag|_type;
	}

	assert (false);
	return 0;
}

struct row_v14*
convert_row_v04_to_v14 (struct tbuf* _b, u16 _type)
{
	//
	// Буфер под новую версию записи
	//
	struct tbuf b = TBUF (NULL, 0, _b->pool);

	//
	// Читаем заголовок записи версии 04
	//
	struct row_v04* v04 = read_bytes (_b, sizeof (struct row_v04));

	//
	// Сразу резервируем место под данные, чтобы избежать перераспределения
	// и перерасхода памяти
	//
	tbuf_ensure (&b, sizeof (struct row_v14) + 2*sizeof (u64)/*prev_term, term*/ + v04->len + sizeof (u16)/*type*/);

	//
	// Заголовок записи версии 14
	//
	// Поскольку мы сразу зарезервировали достаточно памяти, чтобы она не
	// перераспределялась, то можем сохранить указатель и работать через
	// него, а не кастовать его каждый раз после добавления новых данных
	//
	struct row_v14* v14 = _row_v14 (&b);

	//
	// Перематываем указатель позиции записи в буфере за заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (*v14));

	//
	// Остальные поля заголовка
	//
	v14->shard_id = 0;
	v14->lsn      = (v04->lsn > 0) ? v04->lsn : 0;
	v14->tm       = 0;
	v14->len      = 2*sizeof (u64)/*prev_term, term*/ + v04->len + sizeof (u16)/*type*/;

	//
	// Заполняем поля @a scn и @a ssn в зависимости от того, откуда
	// взята запись
	//
	if (_type == TAG_SNAP)
	{
		v14->tag = snap_data|TAG_SNAP;
		v14->scn = v14->lsn;
		v14->ssn = 0;
	}
	else
	{
		assert (v14->lsn > 0);

		v14->tag = wlog_data|TAG_WLOG;
		v14->scn = v14->lsn - 1;
		v14->ssn = v14->lsn;
	}

	//
	// Добавляем в блок данных два фиксированных поля @a prev_term
	// и @a term с одним и тем же значением 1
	//
	write_u64 (&b, 1);
	write_u64 (&b, 1);

	//
	// Тип записи добавляем в буфер как часть данных записи
	//
	write_u16 (&b, v04->type);

	//
	// Добавляем данные исходной записи в новый буфер
	//
	assert (_b->ptr == v04->data);
	tbuf_append (&b, read_bytes (_b, v04->len), v04->len);

	//
	// Считаем контрольную сумму данных
	//
	v14->data_crc = crc32c (0, v14->data, v14->len);

	//
	// Считаем контрольную сумму заголовка записи
	//
	v14->head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));

	return v14;
}

struct row_v14*
convert_row_v11_to_v14 (struct tbuf* _b, u16 _type)
{
	assert ((_type == TAG_SNAP) || (_type == TAG_WLOG));

	//
	// Заголовок записи версии 11
	//
	struct row_v11* v11 = read_bytes (_b, sizeof (struct row_v11));

	//
	// Буфер под новую версию записи
	//
	struct tbuf b = TBUF (NULL, 0, _b->pool);

	//
	// Размер данных из исходной записи, который будет переписан в новую
	//
	u32 v11_len = v11->len - sizeof (u16)/*tag*/ - sizeof (u64)/*cookie*/;

	//
	// Сразу резервируем место под данные, чтобы избежать перераспределения
	// и перерасхода памяти
	//
	if (_type == TAG_SNAP)
		tbuf_ensure (&b, sizeof (struct row_v14) + v11_len);
	else
		tbuf_ensure (&b, sizeof (struct row_v14) + 2*sizeof (u64)/*prev_term, term*/ + v11_len);

	//
	// Заголовок записи версии 14
	//
	// Поскольку мы сразу зарезервировали достаточно памяти, чтобы она не
	// перераспределялась, то можем сохранить указатель и работать через
	// него, а не кастовать его каждый раз после добавления новых данных
	//
	struct row_v14* v14 = _row_v14 (&b);

	//
	// Перематываем указатель позиции записи в буфере за заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (*v14));

	//
	// Заполняем заголовок данными из заголовка записи версии 11. Поскольку
	// в 11 версии у нас даже близко не было шардирования, то все записи
	// этой версии относим к нулевому шарду
	//
	v14->lsn      = (v11->lsn > 0) ? v11->lsn : 0;
	v14->shard_id = 0;
	v14->tm       = v11->tm;

	//
	// Заполняем поля @a scn и @a ssn в зависимости от того, откуда
	// взята запись
	//
	if (_type == TAG_SNAP)
	{
		v14->scn = v14->lsn;
		v14->ssn = 0;
	}
	else
	{
		assert (v14->lsn > 0);

		v14->scn = v14->lsn - 1;
		v14->ssn = v14->lsn;
	}

	//
	// Длина итоговой записи зависит от того, откуда взята исходная
	//
	if (_type == TAG_SNAP)
		v14->len = v11_len;
	else
		v14->len = 2*sizeof (u64)/*prev_term, term*/ + v11_len;

	//
	// Читаем тэг записи
	//
	u16 tag = read_u16 (_b);
	assert (((_type == TAG_SNAP) && (tag == (u16)-1)) ||
			((_type == TAG_WLOG) && (tag == (u16)-2)));

	//
	// Восстанавливаем тэг
	//
	if (tag == (u16)-1)
		v14->tag = snap_data|TAG_SNAP;
	else if (tag == (u16)-2)
		v14->tag = wlog_data|TAG_WLOG;

	//
	// Пропускаем куку, она нам не нужна
	//
	(void)read_u64 (_b);

	//
	// Добавляем в блок данных два фиксированных поля @a prev_term
	// и @a term с одним и тем же значением 1 если запись из журнала
	//
	if (_type == TAG_WLOG)
	{
		write_u64 (&b, 1);
		write_u64 (&b, 1);
	}

	//
	// Оставшиеся данные из исходной записи переписываем в новую
	//
	tbuf_append (&b, read_bytes (_b, v11_len), v11_len);

	//
	// Считаем контрольную сумму данных
	//
	v14->data_crc = crc32c (0, v14->data, v14->len);

	//
	// Считаем контрольную сумму заголовка записи
	//
	v14->head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));

	return v14;
}

struct row_v14*
convert_row_v12_to_v14 (struct tbuf* _b, u16 _type)
{
	assert ((_type == TAG_SNAP) || (_type == TAG_WLOG));

	//
	// Заголовок записи версии 12
	//
	struct row_v12* v12 = read_bytes (_b, sizeof (struct row_v12));

	//
	// Буфер под новую версию записи
	//
	struct tbuf b = TBUF (NULL, 0, _b->pool);

	//
	// Сразу резервируем место под данные, чтобы избежать перераспределения
	// и перерасхода памяти в большинстве случаев
	//
	if (_type == TAG_SNAP)
		tbuf_ensure (&b, sizeof (struct row_v14) + v12->len);
	else
		tbuf_ensure (&b, sizeof (struct row_v14) + 2*sizeof (u64)/*prev_term, term*/ + v12->len);

	//
	// Перематываем указатель позиции записи в буфере за заголовок записи
	// на поле данных
	//
	tbuf_append (&b, NULL, sizeof (struct row_v14));
	{
		//
		// Заголовок записи версии 14
		//
		// Поскольку мы сразу зарезервировали достаточно памяти, чтобы она не
		// перераспределялась, то можем сохранить указатель и работать через
		// него, а не кастовать его каждый раз после добавления новых данных
		//
		struct row_v14* v14 = _row_v14 (&b);

		//
		// Сначала преобразуем тэг, так как от него потом много что зависит
		//
		// В версии 12 были попытки реализовать PAXOS и RAFT алгоритмы синхронизации,
		// которые предполагали хранение дополнительных данных в блоке данных, однако
		// в бой они не пошли и там работает только старый вариант синхронизации,
		// аналогичный версии 11, так что никаких дополнительных данных в блоке
		// данных не хранится и мы эти нереализованные варианты не учитываем
		//
		// Более того, практически все новые тэги удалось впихнуть вместо тэгов PAXOS
		// и RAFT версии 12, так что попытка загрузить данные от этих вариантов даст
		// такое месиво, что лучше даже не пытаться. Впрочем Юра тоже с этим не сильно
		// заморачивался, так как тэги RAFT у него были помещены на место тэгов PAXOS
		//
		v14->tag = fix_tag (v12->tag, _type);

		//
		// Немногое, что переезжает почти без изменений :-)
		//
		assert (v12->lsn > 0);
		v14->lsn = (u64)v12->lsn;
		v14->tm  = v12->tm;

		//
		// Преобразуем идентификатор шарда, учитываем, что теперь в идентификатор
		// шарда к записям, которые не относятся ни к каким шардам пишется
		// невалидное значение шарда, что, как мне кажется, более правильно, чем
		// писать нулевой шард
		//
		if ((v12->tag == (snap_initial|TAG_SNAP)) || (v12->tag == (snap_final|TAG_SNAP)))
			v14->shard_id = SHARD_ID_UNDEFINED;
		else
			v14->shard_id = v12->shard_id;

		//
		// Длина изначально всегда 0, чтобы дать возможность записывать в выходной
		// буфер данные, которые превышают его изначально выделенный размер
		//
		v14->len = 0;

		//
		// Заполняем поля @a ssn и @a scn в зависимости от того, откуда
		// взята запись
		//
		if (_type == TAG_SNAP)
		{
			v14->scn = (v12->scn > 0) ? (u64)v12->scn : 0;
			v14->ssn = 0;
		}
		else
		{
			//
			// FIXME: Непонятные телодвижения из предыдущей версии кода,
			//        пока впихнул туда, где мне это показалось логичным
			//
			// FIXME: в шаблоне конфига есть пояснение по этому параметру,
			//        надо разобраться
			//
			if (cfg.io12_hack && (v12->scn <= 0))
			{
				assert (v14->lsn > 0);

				v14->ssn = v14->lsn;
				v14->scn = v14->ssn - 1;
			}
			//
			// Вот так должно быть в большинстве случаев
			//
			else
			{
				//
				// FIXME: проверить, что это корректно и scn в версии 12 не может
				//        быть нулевым
				//
				assert (v12->scn > 0);

				v14->ssn = (u64)v12->scn;
				v14->scn = v14->ssn - 1;
			}
		}
	}

	//
	// Далее нельзя использовать @a v14, так как память буфера может переехать
	// при перераспределении в случае добавления данных, больших чем есть сейчас
	// памяти (в ряде случаев можно, однако лучше этого не делать для общности
	// кода, оверхэд небольшой)
	//

	//
	// Добавляем @a prev_term и @a term в записи журнала
	//
	if (_type == TAG_WLOG)
	{
		write_u64 (&b, 1);
		_row_v14 (&b)->len += sizeof (u64);

		write_u64 (&b, 1);
		_row_v14 (&b)->len += sizeof (u64);
	}

	//
	// Для начальной записи снапшота данные исходной записи игнорируем
	//
	if (_row_v14 (&b)->tag == (snap_initial|TAG_SNAP))
	{
		write_u8 (&b, 1);
		_row_v14 (&b)->len += sizeof (u8);

		(void)read_bytes (_b, v12->len);
	}
	//
	// Для финальной записи снапшота данные исходной записи игнорируем
	//
	else if (_row_v14 (&b)->tag == (snap_final|TAG_SNAP))
	{
		static const char end[] = "END";
		tbuf_append (&b, end, sizeof (end));
		_row_v14 (&b)->len += sizeof (end);

		(void)read_bytes (_b, v12->len);
	}
	//
	// FIXME: преобразование shard_op из версии 0 в версию 1 для тэгов
	//        shard_alter/shard_create. А надо ли? Может пока все боевые
	//        данные хранятся только в формате версии 11 и конверсия из
	//        версии 12 вообще не нужна? Было же зачем-то в версии 12
	//        реализовано сохранение данных в режиме версии 11 и работа
	//        в таком режиме ...
	//
	else if ((_row_v14 (&b)->tag == (shard_create|TAG_SNAP)) ||
			 (_row_v14 (&b)->tag == (shard_create|TAG_WLOG)) ||
			 (_row_v14 (&b)->tag == (shard_alter|TAG_WLOG)))
	{
		struct shard_op* sop = NULL;
		tbuf_append (&b, sop, sop_size (sop));
		_row_v14 (&b)->len += sop_size (sop);

		(void)read_bytes (_b, v12->len);
	}
	//
	// Для финальной записи шарда данные исходной записи игнорируем
	//
	else if (_row_v14 (&b)->tag == (shard_final|TAG_SNAP))
	{
		static const char nop[2] = {0};
		tbuf_append (&b, nop, sizeof (nop));
		_row_v14 (&b)->len += sizeof (nop);

		(void)read_bytes (_b, v12->len);
	}
	else
	{
		assert (_b->ptr == v12->data);
		tbuf_append (&b, read_bytes (_b, v12->len), v12->len);
		_row_v14 (&b)->len += v12->len;
	}

	//
	// Считаем контрольную сумму данных
	//
	_row_v14 (&b)->data_crc = crc32c (0, _row_v14 (&b)->data, _row_v14 (&b)->len);

	//
	// Считаем контрольную сумму заголовка записи
	//
	_row_v14 (&b)->head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));

	return _row_v14 (&b);
}

const char*
buf_to_hex (size_t _len, const u8* _data, char* _out)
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
	static char buf[150*3] = {0};

	char* out = _out ? _out : buf;

	//
	// Текущая позиция записи
	//
	char* p = out;

	//
	// Пока не конец данных и не конец буфера
	//
	for (const u8* e = _data; e < (_data + _len) && (p < (out + sizeof (buf) - 4)); ++e)
	{
		u8 c = *e;

		if (p != out)
			*p++ = ',';
		*p++ = hex[c >> 4];
		*p++ = hex[c&0x0F];
	}

	//
	// Если достигнут конец буфера, то по возможности пишем "..."
	//
	if (p >= (out + sizeof (buf) - 4))
	{
		if (p < (out + sizeof (buf) - 3))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 2))
			*p++ = '.';
		if (p < (out + sizeof (buf) - 1))
			*p++ = '.';
	}

	*p = '\0';

	return out;
}

@class XDir;

/**
 * @name Режимы открытия файла снапшота/журнала
 */
/** @{*/
static const int LOG_READ  = 0;
static const int LOG_WRITE = 1;
/** @}*/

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
		size_t m_rows;

		/**
		 * @brief Число неподтверждённых записей, сохранённых в файле
		 *
		 * Записи переходят в разряд подтверждённых только при успешном сбросе
		 * данных на диск
		 */
		size_t m_wet_rows;

		/**
		 * @brief Флаг, устанавливающийся, когда обнаружен конец файла
		 */
		bool m_eof;

#if HAVE_SYNC_FILE_RANGE
		size_t m_sync_bytes;
		off_t m_sync_offset;
#endif

		/**
		 * @brief Структура для реализации наблюдения за добавлением в файл новых записей
		 */
		ev_stat m_stat;

		/**
		 * @brief Файл снапшота/журнала
		 */
		FILE* m_fd;

		/**
		 * @brief Буфер блочного ввода/вывода, присоединённый к дескриптору файла
		 */
		void* m_vbuf;

		/**
		 * @brief Имя файла снапшота/журнала
		 */
		char* m_filename;

		/**
		 * @brief Тип файла снапшота/журнала
		 *
		 * Должен быть либо @a g_snap_mark либо @a g_xlog_mark
		 */
		const char* m_filetype;

		/**
		 * @brief Каталог, в котором находится файл
		 *
		 * @a note Может быть NULL.
		 */
		XDir* m_dir;

		/**
		 * @brief @a lsn первой записи, сохранённой в данном файле
		 */
		u64 m_lsn;

		/**
		 * @brief @a lsn последней записи, которая сохранена в файле журнала или
		 *        прочитана из него
		 *
		 * При открытии журнала на запись @a lsn_last == @a lsn и записей в нём ещё нет,
		 * поэтому в качестве @a lsn новой записи возвращается @a lsn а не @a lsn_last + 1.
		 *
		 * При открытии журнала на чтение @a lsn_last == 0.
		 */
		u64 m_lsn_last;

		/**
		 * @brief Режим, в котором открыт файл
		 */
		int m_mode;

		/**
		 * @brief Использовать ли механизм подтверждения сохранения записей в файле
		 *
		 * Данный признак устанавливается при записи снапшотов, так как там не может
		 * быть частичной записи, снапшот либо должне быть записан полностью, либо
		 * не записан вообще.
		 */
		bool m_no_wet;

		/**
		 * @brief Имеет ли файл в данный момент расширение .inprogress
		 */
		bool m_inprogress;

		/**
		 * @brief Общий размер сохранённых в файле данных
		 */
		size_t m_bytes_written;

		/**
		 * @brief Размер буфера для хранения смещений неподтверждённых записей
		 */
		size_t m_wet_rows_offset_size;

		/**
		 * @brief Смещение до конца подтверждённых записей
		 */
		off_t m_offset;

		/**
		 * @brief Текущее распределённое для файла журнала место на диске
		 *
		 * Работает только для записываемых файлов через периодический вызов
		 * xlog_prealloc.
		 */
		off_t m_alloced;

		/**
		 * @brief Буфер, в котором хранятся смещения от начала файла до конца каждой из
		 *        неподтверждённых записей
		 */
		off_t* m_wet_rows_offset;

		/**
		 * @brief Буфер для заголовков записей
		 */
		struct row_v14 m_row;
	}

	/**
	 * @brief Версия файла
	 */
	-(u32) version;

	/**
	 * @brief Маркер начала записи в файле
	 *
	 * Реализация для XLog возвращает маркер для версий 11, 12 и 14.
	 */
	-(const mark_t*) row_mark;

	/**
	 * @brief Маркер конца файла
	 *
	 * Реализация для XLog возвращает маркер для версий 11, 12 и 14.
	 */
	-(const mark_t*) eof_mark;

	/**
	 * @brief Загрузить данные из заголовка файла
	 *
	 * @param[in] _scns данные из заголовка. Если NULL, то просто пропустить
	 *                  заголовок
	 *
	 * Базовая реализация для XLog разбирает заголовок версий 12 и 14.
	 */
	-(int) head_read:(u64*)_scns;

	/**
	 * @brief Записать заголовок файла
	 */
	-(int) head_write:(const u64*)_scns;

	/**
	 * @brief Прочитать запись из файла
	 */
	-(struct row_v14*) read_row;

	/**
	 * @brief Добавить запись в файл
	 */
	-(const struct row_v14*) append_row:(struct row_v14*)_row data:(const void*)_data;
@end

/**
 * @brief Реализация загрузки журнала версии 04
 */
@interface XLog04 : XLog
	-(u32) version;
	-(const mark_t*) row_mark;
	-(const mark_t*) eof_mark;
	-(int) head_read:(u64*)_scns;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки снапшота версии 04
 */
@interface XSnap04 : XLog04
	{
		/**
		 * @brief @a ssn, назначенный последней загруженной из снапшота
		 *        записи
		 */
		u64 m_ssn_last;
	}

	-(XLog*) init;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки журнала версии 11
 */
@interface XLog11 : XLog
	-(u32) version;
	-(int) head_read:(u64*)_scns;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки снапшота версии 11
 */
@interface XSnap11 : XLog11
	{
		/**
		 * @brief @a ssn, назначенный последней загруженной из снапшота
		 *        записи
		 */
		u64 m_ssn_last;
	}

	-(XLog*) init;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки журнала версии 12
 */
@interface XLog12 : XLog
	-(u32) version;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки снапшота версии 12
 */
@interface XSnap12 : XLog12
	{
		/**
		 * @brief @a ssn, назначенный последней загруженной из снапшота
		 *        записи
		 */
		u64 m_ssn_last;
	}

	-(XLog*) init;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки/записи журнала версии 14
 */
@interface XLog14 : XLog
	-(u32) version;
	-(int) head_write:(const u64*)_scns;
	-(struct row_v14*) read_row;
	-(const struct row_v14*) append_row:(struct row_v14*)_row data:(const void*)_data;
@end

/**
 * @brief Реализация загрузки снапшота версии 14
 *
 * Поскольку данный класс реализует только замедление сохранения записей
 * никак не затрагивая формат (который совпадает с журналом), то отдельный
 * класс снапшота реализуется только для той версии, которая сохраняет
 * данные. Чтение файлов снапшота и журнала выполняется одним и тем же
 * классом, тип которого различается по каталогу, из которого файл открыт.
 */
@interface XSnap14 : XLog14
	{
		/**
		 * @brief Общий объем сохранённых в снапшоте данных на одной итерации
		 *        расчёта средней скорости сохранения данных
		 */
		size_t m_bytes;

		/**
		 * @brief Время завершения предыдущей синхронизации данных с
		 *        диском
		 */
		ev_tstamp m_step_ts;

		/**
		 * @brief Время начала расчёта средней скорости сохранения данных
		 *        на диск (Bytes Per Second)
		 */
		ev_tstamp m_last_ts;
	}

	-(const struct row_v14*) append_row:(struct row_v14*)_row data:(const void*)_data;
@end

/**
 * @brief Каталог журналов/снапшотов octopus
 *
 * В принципе здесь класс не нужен, так как все функции невиртуальные,
 * но оставим, так как со структурой несколько больше хлопот.
 */
@interface XDir : Object
	{
		/**
		 * @brief Класс файла, который связан с данным каталогом
		 */
		Class m_xlog_class;

		/**
		 * @brief Файловый дескриптор каталога
		 */
		int m_fd;

		/**
		 * @brief Тип файлов в каталоге (снапшоты или журналы)
		 */
		const char* m_filetype;

		/**
		 * @brief Расширение имён файлов в каталоге
		 */
		const char* m_suffix;

		/**
		 * @brief Полное имя каталога
		 */
		const char* m_dirname;
	};
@end

//
// Предварительные объявления некоторых функций
//
static const char* _xlog_filetype (XLog* _xlog);
static const char* _xdir_filetype (XDir* _xdir);

@implementation XLog
-(u32)
version
{
	panic ("%s: must be reimplemented in subclass", __func__);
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
head_read:(u64*)_scns
{
	static const char created_by[] = "Created-by:";
	static const char octopus_vr[] = "Octopus-version:";

	if (_scns)
		memset (_scns, 0, sizeof (*_scns)*MAX_SHARDS);

	char buf[256];
	u16 sid;
	u64 scn;

	//
	// Построчно сканируем заголовок файла журнала
	//
	for (;;)
	{
		//
		// Загружаем новую строку из файла в буфер
		//
		if (fgets (buf, sizeof (buf), xlog_fd (self)) == NULL)
			return -1;

		//
		// Если буфер представляет собой пустую строку, то весь заголовок
		// файла просканирован
		//
		if ((strcmp (buf, "\n") == 0) || (strcmp (buf, "\r\n") == 0))
			break;

		//
		// Пропускаем заголовки Created-by и Octopus-version
		//
		if (strncmp (buf, created_by, sizeof (created_by) - 1) == 0)
			continue;
		if (strncmp (buf, octopus_vr, sizeof (octopus_vr) - 1) == 0)
			continue;

		//
		// Пытаемся распознать @a scn для нулевого шарда
		//
		if (sscanf (buf, "scn: %"PRIu64, &scn) == 1)
		{
			if (scn == 0)
				say_error ("%s: skip invalid scn:%"PRIu64, __func__, scn);
			else if (_scns)
				_scns[0] = scn;
		}
		//
		// Пытаемся распознать @a scn для ненулевого шарда
		//
		else if (sscanf (buf, "SCN-%hu: %"PRIu64, &sid, &scn) == 2)
		{
			if (sid >= MAX_SHARDS)
				say_error ("%s: skip out of range shard:%"PRIu16, __func__, sid);
			else if (scn == 0)
				say_error ("%s: skip invalid scn:%"PRIu64, __func__, scn);
			else if (_scns)
				_scns[sid] = scn;
		}
		//
		// Нераспознанная строка заголовка
		//
		else
		{
			say_warn ("%s: unknown header record '%s' of file '%s'", __func__, buf, xlog_filename (self));
		}
	}

	return 0;
}

-(int)
head_write:(const u64*)_scns
{
	(void)_scns;

	panic ("%s: must be reimplemented in subclass", __func__);
	return 0;
}

-(struct row_v14*)
read_row
{
	panic ("%s: must be reimplemented in subclass", __func__);
	return NULL;
}

-(const struct row_v14*)
append_row:(struct row_v14*)_row data:(const void*)_data
{
	(void)_row;
	(void)_data;

	panic ("%s: must be reimplemented in subclass", __func__);
	return _row;
}

/**
 * @brief Иницализация XLog
 *
 * @param[in] _filetype тип файла. Должен быть либо @a g_snap_mark либо
 *                      @a g_xlog_mark. Поскольку тип указывает на статическую
 *                      строку, то его не strdup'им и сравнивать его можно
 *                      по указателю, а не по строке.
 */
static XLog*
xlog_init (XLog* _xlog, const char* _filename, const char* _filetype, FILE* _fd, XDir* _xdir, char* _vbuf, u64 _lsn,
		   int _mode, bool _inprogress, bool _no_wet)
{
	assert (_xlog && _filename && _filetype && _vbuf && ((_mode == LOG_READ) || (_mode == LOG_WRITE)));
	assert ((_filetype == g_snap_mark) || (_filetype == g_xlog_mark));
	assert (!_xdir || (_filetype == _xdir_filetype (_xdir)));

	[_xlog init];

	_xlog->m_filename   = strdup (_filename);
	_xlog->m_filetype   = _filetype;
	_xlog->m_fd         = _fd;
	_xlog->m_dir        = _xdir;
	_xlog->m_vbuf       = _vbuf;
	_xlog->m_lsn        = _lsn;
	_xlog->m_lsn_last   = (_mode == LOG_WRITE) ? _lsn : 0;
	_xlog->m_mode       = _mode;
	_xlog->m_inprogress = _inprogress;

	_xlog->m_alloced = 0;
	_xlog->m_offset  = ftello (_xlog->m_fd);

	_xlog->m_wet_rows_offset_size = 0;
	_xlog->m_wet_rows_offset      = NULL;
	_xlog->m_no_wet               = _no_wet;
	if (!_xlog->m_no_wet)
	{
		_xlog->m_wet_rows_offset_size = 16;
		_xlog->m_wet_rows_offset      = xmalloc (_xlog->m_wet_rows_offset_size*sizeof (*_xlog->m_wet_rows_offset));
	}

	return _xlog;
}

XLog*
xlog_open_for_read (const char* _filename, XDir* _xdir, u64* _scns)
{
	assert (_filename);

	//
	// Объявляем здесь, чтобы исключить освобождение неинициализированной
	// переменной
	//
	char* fbuf = NULL;
	FILE* fd   = NULL;

	//
	// Если файл открыть не удалось, то просто выходим, нет необходимости
	// что-то чистить
	//
	if ((fd = fopen (_filename, "r")) == NULL)
		return nil;

	//
	// Читаем тип и версию файла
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
	// Проверяем тип файла
	//
	const char* ftype_mark = NULL;
	if (strcmp (ftype, g_snap_mark) == 0)
		ftype_mark = g_snap_mark;
	else if (strcmp (ftype, g_xlog_mark) == 0)
		ftype_mark = g_xlog_mark;
	if (!ftype_mark)
	{
		say_error ("unknown file type: %s", ftype);
		goto error;
	}

	//
	// Сверяем тип файла и тип каталога, в котором он хранится
	//
	if (_xdir && (ftype_mark != _xdir_filetype (_xdir)))
	{
		say_error ("filetype mismatch of %s (%s != %s)", _filename, ftype_mark, _xdir_filetype (_xdir));
		goto error;
	}

	//
	// Создаём класс для работы с файлом соответствующей версии и типа
	//
	XLog* xlog = nil;
	if ((ftype_mark == g_snap_mark) && (strcmp (ver, g_v14) == 0))
		xlog = [[XSnap14 alloc] init];
	else if ((ftype_mark == g_xlog_mark) && (strcmp (ver, g_v14) == 0))
		xlog = [[XLog14 alloc] init];
	else if ((ftype_mark == g_snap_mark) && (strcmp (ver, g_v12) == 0))
		xlog = [[XSnap12 alloc] init];
	else if ((ftype_mark == g_xlog_mark) && (strcmp (ver, g_v12) == 0))
		xlog = [[XLog12 alloc] init];
	else if ((ftype_mark == g_snap_mark) && (strcmp (ver, g_v11) == 0))
		xlog = [[XSnap11 alloc] init];
	else if ((ftype_mark == g_xlog_mark) && (strcmp (ver, g_v11) == 0))
		xlog = [[XLog11 alloc] init];
	else if ((ftype_mark == g_snap_mark) && (strcmp (ver, g_v04) == 0))
		xlog = [[XSnap04 alloc] init];
	else if ((ftype_mark == g_xlog_mark) && (strcmp (ver, g_v04) == 0))
		xlog = [[XLog04 alloc] init];

	//
	// Если дескриптор файла не создан
	//
	if (xlog == nil)
	{
		say_error ("bad version '%s' of '%s'", ver, _filename);
		goto error;
	}

	//
	// libc будет пытаться прочитать блок данных, размером с назначенный
	// файлу буфер на каждый fseek, так что нет смысла делать буфер очень
	// большим
	//
	fbuf = set_file_buf (fd, 64*1024);

	//
	// Инициализируем дескриптор и читаем заголовок
	//
	xlog_init (xlog, _filename, ftype_mark, fd, _xdir, fbuf, 0, LOG_READ, 0, false);
	if ([xlog head_read:_scns] < 0)
	{
		if (feof (xlog->m_fd))
			say_error ("unexpected EOF reading %s", _filename);
		else
			say_syserror ("can't read header of %s", _filename);

		//
		// Аккуратно чистим при ошибке. Дескриптор сам закроет файл и удалит
		// связанный с ним буфер, так что переходить к error: не нужно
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

static const char*
_xlog_filetype (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_filetype;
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

	return _xlog->m_filename;
}

u16
xlog_filetype (XLog* _xlog)
{
	assert (_xlog);

	if (_xlog->m_filetype == g_snap_mark)
		return TAG_SNAP;

	if (_xlog->m_filetype == g_xlog_mark)
		return TAG_WLOG;

	return TAG_INVALID;
}

FILE*
xlog_fd (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_fd;
}

XDir*
xlog_dir (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_dir;
}

bool
xlog_eof (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_eof;
}

u64
xlog_lsn (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_lsn;
}

u64
xlog_lsn_last (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_lsn_last;
}

/**
 * @brief Следующий @a lsn, который должен быть назначен сохраняемой
 *        записи
 */
static u64
xlog_lsn_next (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);
	assert (_xlog->m_lsn != 0);

	//
	// Для снапшота всегда возвращается один и тот же @a lsn, равный
	// @a lsn самого снапшота
	//
	if (_xlog_filetype (_xlog) == g_snap_mark)
		return _xlog->m_lsn;

	//
	// Для журналов возвращается следующий @a lsn по порядку сохранения
	// записей в журнале. При этом когда файл только открыт вызвращается
	// @a lsn журнала, так как он должен соответствовать @a lsn первой
	// записи, которая в нём должна быть сохранена
	//
	return ((_xlog->m_lsn_last == _xlog->m_lsn) ? _xlog->m_lsn : (_xlog->m_lsn_last + 1)) + _xlog->m_wet_rows;
}

size_t
xlog_rows (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_rows + _xlog->m_wet_rows;
}

size_t
xlog_wet_rows (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_wet_rows;
}

bool
xlog_inprogress (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_inprogress;
}

void
xlog_prealloc (XLog* _xlog, off_t _reserved)
{
#if HAVE_FALLOCATE && defined (FALLOC_FL_KEEP_SIZE)
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);

	//
	// Если текущий размер дисковой памяти для файла меньше чем
	// текущее смещение плюс 512Кб
	//
	if (_xlog->m_alloced < (_xlog->m_offset + _reserved))
	{
		//
		// Текущее распределённое место для файла
		//
		off_t old_alloced = _xlog->m_alloced;

		//
		// Вычисляем новое место так, чтобы оно превышало заданный
		// лимит и было кратно 512Кб
		//
		while (_xlog->m_alloced < (_xlog->m_offset + _reserved))
			_xlog->m_alloced += _reserved;

		//
		// Резервируем дополнительное место для файла журнала
		//
		int r = fallocate (fileno (_xlog->m_fd), FALLOC_FL_KEEP_SIZE, old_alloced, _xlog->m_alloced - old_alloced);
		if (r == -1)
			say_syserror ("can't prealloc additional disk space %"PRIofft" of %s", _xlog->m_alloced - old_alloced, _xlog->m_filename);
	}
#endif
}

int
xlog_flush (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);
	assert (_xlog->m_wet_rows == 0);

	if (fflush (_xlog->m_fd) < 0)
	{
		say_syserror ("fflush");
		return -1;
	}

#if HAVE_FDATASYNC
	if (fdatasync (fileno (_xlog->m_fd)) < 0)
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

	if (!_xlog->m_fd)
		return 0;

#if HAVE_POSIX_FADVISE
	posix_fadvise (fileno (_xlog->m_fd), 0, ftello (_xlog->m_fd), POSIX_FADV_DONTNEED);
#endif

	if (fclose (_xlog->m_fd) < 0)
	{
		say_syserror ("can't close");
		return -1;
	}

	_xlog->m_fd = NULL;
	return 0;
}

id
xlog_free (XLog* _xlog)
{
	if (!_xlog)
		return nil;

	ev_stat_stop (&_xlog->m_stat);

	//
	// Если файл открыт, то он должен быть прочитан
	//
	if ((_xlog->m_mode == LOG_READ) && (_xlog->m_rows == 0) && (access (_xlog->m_filename, F_OK) == 0))
	{
		//
		// Только снапшот версии 11 может быть пустым. Снапшоты более старших версий
		// должны содержать как минимум записи snap_initial/snap_final
		//
		if (([_xlog version] != g_version_11) && (_xlog_filetype (_xlog) == g_snap_mark))
			say_warn ("%s: no valid rows were read from %s", __func__, xlog_filename (_xlog));
	}

	if (_xlog->m_fd)
	{
		if (_xlog->m_mode == LOG_WRITE)
			xlog_write_eof_mark (_xlog);
		xlog_close (_xlog);
	}

	free (_xlog->m_wet_rows_offset);
	free (_xlog->m_filename);
	free (_xlog->m_vbuf);

	return [_xlog free];
}

int
xlog_write_eof_mark (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);

	const mark_t* eof_mark = [_xlog eof_mark];
	if ((eof_mark->size > 0) && (fwrite (eof_mark->mark, eof_mark->size, 1, _xlog->m_fd) != 1))
	{
		say_syserror ("can't write eof mark");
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
	if (!_xlog->m_inprogress)
		return 0;

	//
	// Копируем текущее имя файла на стек (чтобы не заморачиваться
	// с освобождением памяти)
	//
	char filename[strlen (_xlog->m_filename) + 1];
	strncpy (filename, _xlog->m_filename, sizeof (filename));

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
	if (rename (_xlog->m_filename, filename) != 0)
	{
		say_syserror ("can't rename %s to %s", _xlog->m_filename, filename);
		return -1;
	}

	//
	// Файл журнала больше не временный
	//
	_xlog->m_inprogress = 0;

	//
	// Отрезаем суффикс уже у имени файла, который лежит в описателе
	// журнала (поскольку имена изначально представляют собой копии
	// друг друга, то можно просто вычисли положение, а не искать
	// снова)
	//
	*(_xlog->m_filename + (filename - suffix)) = '\0';

	//
	// Гарантируем, что изменённое имя файла сохранено на диске
	//
	// FIXME: надо ли откатывать переименование?
	//
	int result = xdir_sync (_xlog->m_dir);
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
	assert (_xlog->m_fd);

#if HAVE_POSIX_FADVISE
	//
	// Текущее смещение в файле
	//
	off_t end = ftello (_xlog->m_fd);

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
	posix_fadvise (fileno (_xlog->m_fd), 0, end, POSIX_FADV_DONTNEED);
#endif
}

struct row_v14*
xlog_fetch_row (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_READ);

	//
	// Маркер начала записи
	//
	const mark_t* row_mark = [_xlog row_mark];

	//
	// Маркер конца файла
	//
	const mark_t* eof_mark = [_xlog eof_mark];

	//
	// Буфер для поиска маркеров
	//
	u8 mark_buf[MAX (row_mark->size, eof_mark->size)];

	//
	// Запоминаем текущую позицию. Начиная с неё при правильном формате
	// файла должен находится либо маркер начала записи (и следующая за
	// ним запись), либо маркер конца файла
	//
	off_t good_offt = ftello (_xlog->m_fd);

	//
	// Смещение до найденного маркера начала записи. В идеальном случае
	// должен оказаться равным @a goog_offt
	//
	off_t row_mark_offt = 0;

	//
	// Если при предыдущих вызовах мы упирались в конец файла, то сбрасываем
	// соответствущий статус, так как файл мог быть дополнен между чтениями
	// и его надо анализировать заново
	//
	if (feof (_xlog->m_fd))
		clearerr (_xlog->m_fd);

	//
	// Начинаем поиск начала и загрузку записи
	//
	for (;;)
	{
		//
		// Если ранее был найден маркер начала записи, то это значит, что после
		// него запись прочесть не удалось и при этом конец файла не достигнут,
		// то есть файл порушен
		//
		// Попытаемся найти следующий маркер и загрузить запись после него. Для
		// этого начнём поиск с позиции, следующей за первым символом ранее
		// найденного маркера. Это с одной стороны не даст нам попасть в
		// бесконечный цикл обнаружения одного и того же маркера, а с другой -
		// даст возможность проверить все возможные положения чего-то, похожего
		// на маркер. В порушенном файле может быть что угодно
		//
		// При нормальном режиме работы octopus такие сбои приведут к его
		// неработоспособности, так как там выполняется жёсткий контроль
		// последовательности записей
		//
		if (row_mark_offt > 0)
			fseeko (_xlog->m_fd, row_mark_offt + 1, SEEK_SET);

		say_debug3 ("%s: start offt %08" PRIofft, __func__, ftello (_xlog->m_fd));

		//
		// Читаем блок файла размером с маркер начала записи. Если не удалось,
		// то идём на проверку завершения файла (размеры маркеров записи и конца
		// файла могут быть разными, поэтому то, что не удалось прочесть маркер
		// начала записи не означает, что не сможем прочесть маркер конца файла
		//
		if (fread (mark_buf, row_mark->size, 1, _xlog->m_fd) != 1)
			break;

		//
		// Если удалось прочитать блок файла размером с маркер начала записи, то
		// проверяем не найден ли маркер начала записи и пока не найдём или не
		// доберёмся до конца файла пытаемся читать файл посимвольно и проверять
		// не нашёлся ли маркер начала записи
		//
		while (memcmp (mark_buf, row_mark->mark, row_mark->size) != 0)
		{
			//
			// Читаем следующий байт из файла
			//
			int c = fgetc (_xlog->m_fd);
			//
			// Если дошли до конца файла, то поиск маркера начала записи
			// завершаем
			//
			if (c == EOF)
				break;

			//
			// Выбрасываем первый символ из прочитанного ранее блока
			//
			memmove (mark_buf, mark_buf + 1, row_mark->size - 1);
			//
			// Пишем в конец блока загруженный из файла байт
			//
			mark_buf[row_mark->size - 1] = (u8)(c&0xFF);
		}

		//
		// Если при поиске маркера дошли до конца файла, то идём на проверку
		// его завершения
		//
		if (feof (_xlog->m_fd))
			break;

		//
		// Здесь мы успешно нашли маркер начала записи (не факт, что это именно
		// он, может так совпали байты) и при этом не оказались в конце файла
		//
		// Запоминаем позицию его начала, чтобы если что-то пойдёт не так, то
		// продолжить поиск следующего маркера с него
		//
		row_mark_offt = ftello (_xlog->m_fd) - row_mark->size;

		//
		// Если так оказалось, что маркер начала записи мы нашли не с начала
		// анализируемой части файла (то есть файл почему-то порушен), то
		// выводим предупреждение об этом
		//
		if (good_offt != row_mark_offt)
			say_warn ("skipped %"PRIofft" bytes after %08"PRIofft" offset", row_mark_offt - good_offt, good_offt);
		say_debug3 ("    row mark found at %08" PRIofft, row_mark_offt);

		//
		// Читаем запись после маркера
		//
		struct row_v14* row = [_xlog read_row];
		//
		// Если прочесть запись не удалось
		//
		if (!row)
		{
			//
			// Если файл при чтении закончился, то это может означать, что
			// запись в нём сохранена не полностью. Это не ошибка, просто
			// возможно ещё не все данные дописаны, поэтому идём на проверку
			// завершения файла
			//
			if (feof (_xlog->m_fd))
				break;

			//
			// Если конец файла не достигнут, а запись прочитать не удалось,
			// то это значит нарушен формат записи.	Предупреждаем об этом и
			// идём на поиск следующего маркера начала записи, может с ним
			// всё получится
			//
			say_warn ("failed to read row");
			clearerr (_xlog->m_fd);
			continue;
		}

		//
		// Запись удалось прочитать полностью и корректно
		//

		//
		// Увеличиваем число прочитанных записей
		//
		++_xlog->m_rows;

		//
		// Запоминаем @a lsn последней прочитанной записи
		//
		_xlog->m_lsn_last = row->lsn;

		//
		// Возвращаем прочитанную запись
		//
		return row;
	}

	//
	// Здесь мы оказываемся, если в процессе чтения добрались до конца
	// файла
	//
	off_t eof_offt = ftello (_xlog->m_fd);

	//
	// Если размер от начального смещения до конца файла равен размеру
	// маркера конца файла
	//
	if (eof_offt == (good_offt + eof_mark->size))
	{
		//
		// Если данный формат файла не имеет маркера конца, то считаем,
		// что файл нормально завершился, выставляем соответствующий
		// признак и выходим
		//
		if (eof_mark->size == 0)
		{
			_xlog->m_eof = 1;
			return NULL;
		}

		//
		// Смещаемся в точку начала анализа файла и очищаем статус
		//
		fseeko (_xlog->m_fd, good_offt, SEEK_SET);
		clearerr (_xlog->m_fd);

		//
		// Зачищаем буфер для поиска маркера
		//
		memset (mark_buf, 0, sizeof (mark_buf));

		//
		// Читаем блок файла размером с маркер конца файла. Если
		// неудачно, то снова восстанавливаем исходное состояние
		// и выходим
		//
		if (fread (mark_buf, eof_mark->size, 1, _xlog->m_fd) != 1)
		{
			fseeko (_xlog->m_fd, good_offt, SEEK_SET);
			return NULL;
		}

		//
		// Если это не маркер конца файла, то это значит, что конец
		// файла ещё не достигнут. Возвращаем всё в исходное состояние
		// и выходим
		//
		if (memcmp (mark_buf, eof_mark->mark, eof_mark->size) != 0)
		{
			fseeko (_xlog->m_fd, good_offt, SEEK_SET);
			return NULL;
		}

		//
		// Ура, мы нашли маркер конца файла, весь файл прочитан и
		// новых записей в нём гарантировано не появится
		//
		_xlog->m_eof = 1;
		return NULL;
	}

	//
	// Здесь мы оказываемся, если достигнут конец файла, но при этом
	// блок файла от good_offt до его конца не заполнен корректными
	// данными
	//
	// Это абсолютно нормальная ситуация, если в файл ещё не дописано
	// ни одной полной записи с предыдущего чтения и файл не закрыт
	//
	// Восстанавливаем исходное состояние файла и выходим
	//
	// FIXME: вроде всё работает, но предыдущий автор оставил такое
	//        замечание. Надо разобраться:
	// libc will try prepread sizeof(vbuf) bytes on fseeko, and this
	// behavior will trash system on continous log follow mode since
	// every fetch_row will result in seek + read(sizeof(vbuf))
	//
	if (eof_offt != good_offt)
		fseeko (_xlog->m_fd, good_offt, SEEK_SET);

	return NULL;
}

void
xlog_follow (XLog* _xlog, follow_cb* _cb, void* _data)
{
	assert (_xlog);

	//
	// Если в качестве обратного вызова задан NULL, то останавливаем
	// слежение за журналом
	//
	// FIXME: здесь могут быть проблемы, если вызывать отключение
	//        коллбэка в самой процедуре реакции? Но вообще-то другие
	//        эвентеры вполне справляются с остановкой в реакции
	//
	if (_cb == NULL)
	{
		ev_stat_stop (&_xlog->m_stat);
		return;
	}

	//
	// Если слежение за статусом файла уже активно, то ничего не
	// делаем
	//
	if (ev_is_active (&_xlog->m_stat))
		return;

	//
	// Устанавливаем запуск заданного обратного вызова на каждое изменение
	// статуса файла
	//
	ev_stat_init (&_xlog->m_stat, _cb, _xlog->m_filename, 0.0);
	//
	// Настраиваем интервал опроса статуса файла журнала
	//
	_xlog->m_stat.interval = (ev_tstamp)cfg.wal_dir_rescan_delay/10;
	//
	// Устанавливаем пользовательские данные, который будут переданы в
	// обратный вызов
	//
	_xlog->m_stat.data = _data;

	//
	// Запускаем слежение за статусом файла журнала
	//
	ev_stat_start (&_xlog->m_stat);
}

const struct row_v14*
xlog_append_row (XLog* _xlog, struct row_v14* _row, const void* _data)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);

	assert_row (_row);
	assert (_row->ssn > 0);
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_filetype (_xlog));

	return [_xlog append_row:_row data:_data];
}

const struct row_v14*
xlog_append (XLog* _xlog, u16 _sid, u64 _scn, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	assert (_xlog);

	//
	// Используем под заголовок записи буфер в XLog, так как нам нужно
	// вернуть заголовок на память, которая будет валидна после вызова,
	// а память аллочить не хочется
	//
	memset (&_xlog->m_row, 0, sizeof (_xlog->m_row));
	_xlog->m_row.shard_id = _sid;
	_xlog->m_row.scn      = _scn;
	_xlog->m_row.ssn      = _ssn;
	_xlog->m_row.tm       = ev_now ();
	_xlog->m_row.tag      = _tag;
	_xlog->m_row.len      = _len;

	return xlog_append_row (_xlog, &_xlog->m_row, _data);
}

/**
 * @brief Сообщить о количестве успешно сохранённых в журнале записей
 */
void
xlog_append_successful (XLog* _xlog, size_t _bytes)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);

	if (_xlog->m_no_wet)
	{
		++_xlog->m_rows;
		return;
	}

	//
	// Если превышен размер буфера неподтверждённых данных, то увеличиваем его
	// в два раза
	//
	if (_xlog->m_wet_rows_offset_size == _xlog->m_wet_rows)
	{
		_xlog->m_wet_rows_offset_size *= 2;
		_xlog->m_wet_rows_offset = xrealloc (_xlog->m_wet_rows_offset, _xlog->m_wet_rows_offset_size*sizeof (*_xlog->m_wet_rows_offset));
	}

	//
	// Значение смещения для конца предыдущей неподтверждённой записи
	//
	off_t prev_offt = (_xlog->m_wet_rows == 0) ? _xlog->m_offset : _xlog->m_wet_rows_offset[_xlog->m_wet_rows - 1];
	//
	// Запоминаем значение смещения в файле для конца новой неподтверждённой записи
	//
	_xlog->m_wet_rows_offset[_xlog->m_wet_rows] = prev_offt + _bytes;
	//
	// Увеличиваем счётчик неподверждённых записей
	//
	++_xlog->m_wet_rows;
}

/**
 * @brief Подтвердить запись данных в журнал
 */
u64
xlog_confirm (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert (_xlog->m_mode == LOG_WRITE);
	assert (_xlog->m_lsn_last > 0);

	//
	// Если есть неподтверждённые записи
	//
	if (_xlog->m_wet_rows > 0)
	{
		//
		// Текущий "хвост" файла
		//
		off_t tail;

		//
		// Пытаемся сбросить добавленные в журнал данные на диск. Если
		// не удалось сбросить всё, то пытаемся обрезать файл по размеру
		// успешно сохранённых записей с выяснением @a lsn последней
		//
		if (fflush (_xlog->m_fd) < 0)
		{
			say_syserror ("fflush");

			//
			// Текущее место в файле, до которого данные успешно сброшены
			//
			tail = ftello (_xlog->m_fd);

			say_debug3 ("%s offset:%"PRIofft" tail:%"PRIofft, __func__, _xlog->m_offset, tail);

			//
			// Смещение до конца записей, успешно сброшенных на диск
			//
			off_t confirmed_offset = 0;

			//
			// Проверяем какие записи были успешно сброшены на диск
			//
			for (size_t i = 0; i < _xlog->m_wet_rows; ++i)
			{
				//
				// Если нашли запись, которая уже не полностью сброшена на диск
				//
				if (tail < _xlog->m_wet_rows_offset[i])
				{
					say_error ("failed to sync %"PRIu64" rows", _xlog->m_wet_rows - i);

					//
					// Если на диск всё же была сброшена часть записей, то обрезаем файл по
					// размеру успешно сброшенных записей
					//
					if (confirmed_offset > 0)
					{
						if (fseeko (_xlog->m_fd, confirmed_offset, SEEK_SET) == -1)
							say_syserror ("fseeko");
						if (ftruncate (fileno (_xlog->m_fd), confirmed_offset) == -1)
							say_syserror ("ftruncate");
					}

					break;
				}

				//
				// Подтверждаем успешность сброса на диск очередной записи
				//
				confirmed_offset = _xlog->m_wet_rows_offset[i];

				say_debug3 ("confirmed offset %"PRIofft, confirmed_offset);

				//
				// Корректируем счётчики с учётом подтверждённых записей
				//
				++_xlog->m_lsn_last;
				++_xlog->m_rows;
			}
		}
		//
		// Если все данные успешно сброшены на диск, то просто фиксируем новые
		// значения счётчиков
		//
		else
		{
			tail             = _xlog->m_wet_rows_offset[_xlog->m_wet_rows - 1];
			_xlog->m_lsn_last += _xlog->m_wet_rows;
			_xlog->m_rows     += _xlog->m_wet_rows;
		}

#if HAVE_SYNC_FILE_RANGE
		_xlog->m_sync_bytes += tail - _xlog->m_offset;
		if (_xlog->m_sync_bytes > 32*4096)
		{
			//
			// FIXME: функция может вернуть ошибку!
			//
			sync_file_range (fileno (_xlog->m_fd), _xlog->m_sync_offset, 0, SYNC_FILE_RANGE_WRITE);
			_xlog->m_sync_offset += _xlog->m_sync_bytes;
			_xlog->m_sync_bytes = 0;
		}
#endif

		_xlog->m_bytes_written += tail - _xlog->m_offset;
		_xlog->m_offset         = tail;
		_xlog->m_wet_rows       = 0;
	}

	//
	// Возвращаем @a lsn последней успешно сохранённой в файле записи
	//
	return _xlog->m_lsn_last;
}
@end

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
head_read:(u64*)_scns
{
	//
	// Учитываем, что тип и версию мы уже прочитали
	//

	char buf[256];
	int year, mon, day, hour, min, sec;

	char* r = fgets (buf, sizeof (buf), xlog_fd (self));
	if (r == NULL)
		return -1;

	int n = sscanf (r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6)
		return -1;

	//
	// Если задана загрузка данных заголовка, то конвертируем @a lsn
	// файла в @a scn так же, как конвертировали соответсвующее поле
	// в convert_row_v04_to_v14 (по сути это @a scn первой записи в
	// данном файле журнала)
	//
	if (_scns)
	{
		//
		// Зачищаем список
		//
		memset (_scns, 0, sizeof (*_scns)*MAX_SHARDS);

		//
		// Преобразуем @a lsn журнала в @a scn нулевого шарда
		//
		u64 lsn = xlog_lsn (self);
		if (lsn > 0)
		{
			if (_xlog_filetype (self) == g_xlog_mark)
				_scns[0] = lsn - 1;
			else
				_scns[0] = lsn;
		}
	}

	return 0;
}

-(struct row_v14*)
read_row
{
	//
	// Буфер под чтение записи
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (struct row_v04));
	//
	// Читаем заголовок из файла
	//
	if (fread (b.ptr, sizeof (struct row_v04), 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v04 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (fread (_row_v04 (&b)->data, _row_v04 (&b)->len, 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Читаем контрольную сумму записи
	//
	u32 row_crc;
	if (fread (&row_crc, sizeof (row_crc), 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}
	//
	// Подсчитываем контрольную сумму записи
	//
	u32 calc_crc = crc32 (b.ptr, tbuf_len (&b));
	//
	// Если контрольные суммы не совпадают
	//
	if (row_crc != calc_crc)
	{
		say_error ("data crc32c mismatch %x %x", row_crc, calc_crc);
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIi64, __func__, _row_v04 (&b)->lsn);

	//
	// В зависимости от типа файла возвращаем преобразованную версию записи
	//
	return convert_row_v04_to_v14 (&b, xlog_filetype (self));
}
@end

@implementation XSnap04
-(XLog*)
init
{
	[super init];

	//
	// Поскольку на уровне загрузки файла снапшота 04 версии в XLogReader нам
	// создаются виртуальные записи о начале и конце снапшота (snap_initial/snap_final
	// и шарда shard_create/shard_final), то здесь для версии 04 мы начинаем с
	// записи, следующей за виртуальной shard_create
	//
	// Делать генерацию виртуальных записей где-то в другом месте, кроме загрузчика
	// неудобно, так как всё равно придётся их генерировать там при загрузке данных
	// из инстанса, присылающего данные версии 11
	//
	m_ssn_last = 2;

	return self;
}

-(struct row_v14*)
read_row
{
	struct row_v14* row = [super read_row];

	if (row)
		row->ssn = ++m_ssn_last;

	return row;
}
@end

@implementation XLog11
-(u32)
version
{
	return 11;
}

-(int)
head_read:(u64*)_scns
{
	//
	// Учитываем, что тип и версию мы уже прочитали
	//

	char buf[256];
	int year, mon, day, hour, min, sec;

	char* r = fgets (buf, sizeof (buf), xlog_fd (self));
	if (r == NULL)
		return -1;

	int n = sscanf (r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6)
		return -1;

	//
	// Если задана загрузка данных заголовка, то конвертируем @a lsn
	// файла в @a scn так же, как конвертировали соответсвующее поле
	// в convert_row_v11_to_v14 (по сути это @a scn первой записи в
	// данном файле журнала)
	//
	if (_scns)
	{
		//
		// Зачищаем список
		//
		memset (_scns, 0, sizeof (*_scns)*MAX_SHARDS);

		//
		// Преобразуем @a lsn журнала в @a scn нулевого шарда
		//
		i64 lsn = xlog_lsn (self);
		if (lsn > 0)
		{
			if (_xlog_filetype (self) == g_xlog_mark)
				_scns[0] = (u64)lsn - 1;
			else
				_scns[0] = (u64)lsn;
		}
	}

	return 0;
}

-(struct row_v14*)
read_row
{
	//
	// Буфер под чтение записи
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (struct row_v11));
	//
	// Читаем заголовок из файла
	//
	if (fread (b.ptr, sizeof (struct row_v11), 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 заголовка
	//
	u32 head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v11) - sizeof (u32));
	//
	// ... и проверяем корректность заголовка
	//
	if (_row_v11 (&b)->header_crc32c != head_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v11 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (fread (_row_v11 (&b)->data, _row_v11 (&b)->len, 1, xlog_fd  (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 данных записи
	//
	u32 data_crc = crc32c (0, _row_v11 (&b)->data, _row_v11 (&b)->len);
	//
	// ... и проверяем корректность данных
	//
	if (_row_v11 (&b)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	//
	// Если длина загруженной записи меньше чем заголовок и обязательный тэг,
	// то запись прочитана не полностью
	//
	if (tbuf_len (&b) < (sizeof (struct row_v11) + sizeof (u16)))
	{
		say_error ("row is too short");
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIi64, __func__, _row_v11 (&b)->lsn);

	//
	// В зависимости от типа файла конвертируем версию записи
	//
	struct row_v14* row = convert_row_v11_to_v14 (&b, xlog_filetype (self));

	//
	// Некоторые старые версии снапшотов Tarantool'а содержат все записи с
	// @a lsn == 0. Корректируем все зависящие от @a lsn поля, устанавливая
	// их из @a lsn самого снапшота
	//
	if (row && ((row->tag&TAG_TYPE_MASK) == TAG_SNAP) && (row->lsn == 0))
		row->ssn = row->scn = row->lsn = xlog_lsn (self);

	return row;
}
@end

@implementation XSnap11
-(XLog*)
init
{
	[super init];

	//
	// Поскольку на уровне загрузки файла снапшота 11 версии в XLogReader нам
	// создаются виртуальные записи о начале и конце снапшота (snap_initial/snap_final
	// и шарда shard_create/shard_final), то здесь для версии 11 мы начинаем с
	// записи, следующей за виртуальной shard_create
	//
	// Делать генерацию виртуальных записей где-то в другом месте, кроме загрузчика
	// неудобно, так как всё равно придётся их генерировать там при загрузке данных
	// из инстанса, присылающего данные версии 11
	//
	m_ssn_last = 2;

	return self;
}

-(struct row_v14*)
read_row
{
	struct row_v14* row = [super read_row];

	if (row)
		row->ssn = ++m_ssn_last;

	return row;
}
@end

@implementation XLog12
-(u32)
version
{
	return 12;
}

-(struct row_v14*)
read_row
{
	//
	// Буфер под чтение записи
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (struct row_v12));
	//
	// Читаем заголовок из файла
	//
	if (fread (b.ptr, sizeof (struct row_v12), 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 заголовка
	//
	u32 head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v12) - sizeof (u32));
	//
	// ... и проверяем корректность заголовка
	//
	if (_row_v12 (&b)->header_crc32c != head_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v12 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (fread (_row_v12 (&b)->data, _row_v12 (&b)->len, 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 данных записи
	//
	u32 data_crc = crc32c (0, _row_v12 (&b)->data, _row_v12 (&b)->len);
	//
	// ... и проверяем корректность данных
	//
	if (_row_v12 (&b)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIi64, __func__, _row_v12 (&b)->lsn);

	//
	// В зависимости от типа файла возвращаем преобразованную версию записи
	//
	return convert_row_v12_to_v14 (&b, xlog_filetype (self));
}
@end

@implementation XSnap12
-(XLog*)
init
{
	[super init];

	m_ssn_last = 0;

	return self;
}

-(struct row_v14*)
read_row
{
	struct row_v14* row = [super read_row];

	if (row)
		row->ssn = ++m_ssn_last;

	return row;
}
@end

@implementation XLog14
-(u32)
version
{
	return 14;
}

-(int)
head_write:(const u64*)_scns
{
	const char* ftype = _xlog_filetype (self);

	fwrite (ftype, strlen (ftype), 1, xlog_fd (self));
	fwrite (g_v14, strlen (g_v14), 1, xlog_fd (self));
	fprintf (xlog_fd (self), "Created-by: octopus\n");
	if (cfg.log_io_octopus_version > 0)
		fprintf (xlog_fd (self), "Octopus-version: %s\n", octopus_version ());

	if (_scns)
	{
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (_scns[i] != 0)
			{
				if (i == 0)
					fprintf (xlog_fd (self), "SCN: %"PRIu64"\n", _scns[i]);
				else
					fprintf (xlog_fd (self), "SCN-%i: %"PRIu64"\n", i, _scns[i]);
			}
		}
	}

	fprintf (xlog_fd (self), "\n");
	if (((m_offset = ftello (xlog_fd (self))) < 0) || ferror (xlog_fd (self)))
		return -1;

	return 0;
}

-(struct row_v14*)
read_row
{
	//
	// Буфер под чтение записи
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	tbuf_append (&b, NULL, sizeof (struct row_v14));
	//
	// Читаем заголовок из файла
	//
	if (fread (b.ptr, sizeof (struct row_v14), 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 заголовка
	//
	u32 head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v12) - sizeof (u32));
	//
	// ... и проверяем корректность заголовка
	//
	if (_row_v14 (&b)->head_crc != head_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v14 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (fread (_row_v14 (&b)->data, _row_v14 (&b)->len, 1, xlog_fd (self)) != 1)
	{
		if (ferror (xlog_fd (self)))
			say_error ("fread error");
		return NULL;
	}

	//
	// Считаем CRC32 данных записи
	//
	u32 data_crc = crc32c (0, _row_v14 (&b)->data, _row_v14 (&b)->len);
	//
	// ... и проверяем корректность данных
	//
	if (_row_v14 (&b)->data_crc != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIu64, __func__, _row_v14 (&b)->lsn);
	return _row_v14 (&b);
}

-(const struct row_v14*)
append_row:(struct row_v14*)_row data:(const void*)_data
{
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_filetype (self));
	assert (_row->len > 0); /* fwrite() has funny behavior if size == 0 */

	//
	// Маркер начала записи
	//
	const mark_t* row_mark = [self row_mark];

	//
	// Устанавливаем @a lsn записи по счётчику @a lsn данного файла
	//
	_row->lsn = xlog_lsn_next (self);
	//
	// Считаем контрольную сумму пользовательских данных
	//
	_row->data_crc = crc32c (0, _data, _row->len);
	//
	// Считаем контрольную сумму заголовка записи (вместе с _row->data_crc,
	// поэтому контрольную сумму заголовка считаем ПОСЛЕ контрольной суммы
	// пользовательских данных)
	//
	_row->head_crc = crc32c (0, (unsigned char*)_row + sizeof (_row->head_crc), sizeof (*_row) - sizeof (_row->head_crc));

	//
	// Пишем в файл маркер записи, заголовок записи и пользовательские данные
	//
	if ((fwrite (row_mark->mark, row_mark->size, 1, xlog_fd (self)) != 1) ||
		(fwrite (_row, sizeof (*_row), 1, xlog_fd (self)) != 1) ||
		(fwrite (_data, _row->len, 1, xlog_fd (self)) != 1))
	{
		say_syserror ("fwrite");
		return NULL;
	}

	//
	// Фиксируем добавление в файл новой записи
	//
	xlog_append_successful (self, row_mark->size + sizeof (*_row) + _row->len);

	return _row;
}
@end

@implementation XSnap14
-(const struct row_v14*)
append_row:(struct row_v14*)_row data:(const void*)_data
{
	//
	// Добавляем строку в файл снапшота
	//
	const struct row_v14* row = [super append_row:_row data:_data];
	if (row == NULL)
		return NULL;

	//
	// Общая сумма сохранённых данных
	//
	m_bytes += sizeof (*row) + row->len;

	//
	// Начинаем период расчёта показателей средней скорости сохранения
	// данных на диске
	//
	if (m_last_ts == 0)
	{
		m_bytes   = 0;
		m_last_ts = ev_now ();
		m_step_ts = ev_now ();

		return row;
	}

	//
	// Пока число строк не кратно 256, больше ничего не делаем, чтобы
	// не слишком часто делать учёт лимита скорости сохранения данных
	// на диск
	//
	if ((m_rows%256) != 0)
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
		if ((ev_now () - m_step_ts) > 0.1)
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
			m_step_ts = ev_now ();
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
	if ((ev_now () - m_step_ts) > 0.02)
	{
		//
		// Интервал времени, прошедший с момента начала расчёта средней
		// скорости сохранения данных
		//
		double delta = ev_now () - m_last_ts;
		//
		// Считаем среднюю скорость сохранения данных на диск
		//
		size_t bps = m_bytes/delta;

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
			// @see rcvr_snapshot_write в log_io_recovery.m
			//
			usleep (sec*1e6);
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
		m_step_ts = ev_now ();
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
	if (ev_now () > (m_last_ts + 1))
	{
		m_bytes   = 0;
		m_last_ts = ev_now ();
		m_step_ts = ev_now ();
	}

	return row;
}
@end

/**
 * @brief Сравнение двух беззнаковых 64-х битных целых для сортировки
 *        с использованием qsort
 */
static int
cmp_u64 (const void* _a, const void* _b)
{
	const u64* a = _a;
	const u64* b = _b;

	if (*a == *b)
		return 0;

	return (*a < *b) ? -1 : 1;
}

@implementation XDir
/**
 * @brief Инициализация класса каталога журналов/снапшотов
 */
static XDir*
xdir_init (XDir* _xdir, const char* _dirname, Class _xlog_class)
{
	assert (_xdir);

	[_xdir init];

	_xdir->m_dirname = _dirname;

	_xdir->m_fd = open (_xdir->m_dirname, O_RDONLY);
	if (_xdir->m_fd < 0)
		panic ("can't open dir: %s: %s", _xdir->m_dirname, strerror_o (errno));

	_xdir->m_xlog_class = _xlog_class;

	return _xdir;
}

const char*
xdir_dirname (XDir* _xdir)
{
	assert (_xdir);

	return _xdir->m_dirname;
}

static const char*
_xdir_filetype (XDir* _xdir)
{
	assert (_xdir);

	return _xdir->m_filetype;
}

u16
xdir_filetype (XDir* _xdir)
{
	assert (_xdir);

	if (_xdir->m_filetype == g_snap_mark)
		return TAG_SNAP;

	if (_xdir->m_filetype == g_xlog_mark)
		return TAG_WLOG;

	return TAG_INVALID;
}

int
xdir_fd (XDir* _xdir)
{
	assert (_xdir);

	return _xdir->m_fd;
}

int
xdir_sync (XDir* _xdir)
{
	assert (_xdir);

	return fsync (_xdir->m_fd);
}

id
xdir_free (XDir* _xdir)
{
	assert (_xdir);

	close (_xdir->m_fd);

	return [_xdir free];
}

int
xdir_lock (XDir* _xdir)
{
	assert (_xdir);

	return flock (_xdir->m_fd, LOCK_EX|LOCK_NB);
}

int
xdir_unlock (XDir* _xdir)
{
	assert (_xdir);

	return flock (_xdir->m_fd, LOCK_UN);
}

int
xdir_stat (XDir* _xdir, struct stat* _buf)
{
	assert (_xdir);

	return fstat (_xdir->m_fd, _buf);
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename_full (XDir* _xdir, u64 _lsn, const char* _prefix, const char* _suffix)
{
	assert (_xdir);

	//
	// Распределяем память под имя файла статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	// Поскольку далее имя файла будет strdup'иться, то можно не
	// париться с защитой от перезаписи
	//
	static char filename[PATH_MAX + 1];

	snprintf (filename, sizeof (filename), "%s%s/%020"PRIu64"%s%s", _prefix, _xdir->m_dirname, _lsn, _xdir->m_suffix, _suffix);

	return filename;
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename_suffix (XDir* _xdir, u64 _lsn, const char* _suffix)
{
	assert (_xdir);

	return xdir_format_filename_full (_xdir, _lsn, "", _suffix);
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename (XDir* _xdir, u64 _lsn)
{
	assert (_xdir);

	return xdir_format_filename_full (_xdir, _lsn, "", "");
}

XLog*
xdir_open_for_read (XDir* _xdir, u64 _lsn, u64* _scns)
{
	assert (_xdir && (_lsn > 0));

	return xlog_open_for_read (xdir_format_filename (_xdir, _lsn), _xdir, _scns);
}

XLog*
xdir_open_for_write (XDir* _xdir, u64 _lsn, const u64* _scns)
{
	assert (_xdir && (_lsn > 0));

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
	// Имя файла для файла, в который будет вестись запись (добавляем
	// расширение .inprogress)
	//
	filename = xdir_format_filename_suffix (_xdir, _lsn, g_inprogress_suffix);

	//
	// .inprogress файл не может содержать подтверждённых записей (это гарантируется
	// логикой, реализованной в WLog), поэтому перезаписываем его без дополнительных
	// сообщений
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
	// Для снапшотов отключаем режим сохранения черновых записей с последующим
	// подтверждением успешно сброшенных на диск. Снапшот может быть сохранён
	// только целиком
	//
	fbuf = set_file_buf (fd, 1024*1024);
	xlog = xlog_init ([_xdir->m_xlog_class alloc], filename, _xdir_filetype (_xdir), fd, _xdir, fbuf, _lsn, LOG_WRITE, true,
						(_xdir_filetype (_xdir) == g_snap_mark));
	if (!xlog)
		goto error;

	//
	// Если всё ок, то сбрасываем локальные переменные, чтобы они не
	// освобождались на следующей ошибке, так как здесь они уже
	// привязаны к xlog
	//
	fbuf = NULL;
	fd   = NULL;

	if ([xlog head_write:_scns] < 0)
	{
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
 *
 * @return число найденных @a lsn
 */
static size_t
xdir_scan (XDir* _xdir, u64** _lsns)
{
	assert (_xdir);

	//
	// Число загруженных @a lsn
	//
	size_t count = 0;

	//
	// Каталог для сканирования
	//
	DIR* dh = opendir (_xdir->m_dirname);
	if (!dh)
	{
		say_syserror ("%s: can't open directory '%s'", __func__, _xdir->m_dirname);
		return 0;
	}

	//
	// Массив под результаты сканирования с начальным резервом в 8Кбайт
	//
	size_t size = 1024;

	//
	// Пытаемся распределить начальный массив
	//
	u64* lsns = palloc (fiber->pool, sizeof (u64)*size);
	if (!lsns)
	{
		say_error ("%s: can't allocate %"PRIu64"Kb memory block", __func__, sizeof (u64)*size/1024);
		closedir (dh);
		return 0;
	}

	//
	// Сканируем каталог выбирая из него все файлы журналов и
	// преобразуя их имена в @a lsn
	//
	errno = 0;
	struct dirent* dent = NULL;
	while ((dent = readdir (dh)))
	{
		//
		// Пытаемся выделить lsn из имени файла
		//
		char* psuffix = dent->d_name;
		u64 lsn = strtoull (dent->d_name, &psuffix, 10);

		//
		// Проверяем, что это нужный файл (по расширению файлов в каталоге и
		// без .inprogress)
		//
		if ((dent->d_name == psuffix) || (strncmp (psuffix, _xdir->m_suffix, strlen (_xdir->m_suffix)) != 0))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Проверяем валидность значения @a lsn
		//
		if ((lsn == 0) || (lsn == ULLONG_MAX))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Запоминаем извлечённый из имени файла @a lsn
		//
		lsns[count++] = lsn;

		//
		// Если достигли конца ранее распределённого под результат массива,
		// то перераспределяем его с увеличением размера в два раза от
		// текущего
		//
		if (count == size)
		{
			lsns = prealloc (fiber->pool, lsns, sizeof (u64)*size, sizeof (u64)*size*2);
			if (!lsns)
			{
				say_error ("%s: can't allocate %"PRIu64"Kb memory block", __func__, sizeof (u64)*size/1024);
				closedir (dh);
				return 0;
			}

			size = size*2;
		}
	}

	//
	// Сортируем массив @a lsn по возрастанию значений и возвращаем
	// успешный результат
	//
	if (count > 0)
	{
		qsort (lsns, count, sizeof (u64), cmp_u64);
		*_lsns = lsns;
	}

	return count;
}

u64
xdir_greatest_lsn (XDir* _xdir)
{
	assert (_xdir);

	//
	// Сканируем каталог
	//
	u64* lsns = NULL;
	size_t count = xdir_scan (_xdir, &lsns);

	//
	// При ошибке возвращаем невалидный @a lsn
	//
	return (count > 0) ? lsns[count - 1] : 0;
}

XLog*
xdir_find_with_lsn (XDir* _xdir, u64 _lsn)
{
	assert (_xdir);

	//
	// Загружаем отсортированный список @a lsn для всех файлов
	// в каталоге журналов
	//
	u64* lsns;
	size_t count = xdir_scan (_xdir, &lsns);

	//
	// Если файлов в каталоге нет
	//
	if (count == 0)
		return nil;

	//
	// Сразу проверяем крайний случай, когда заданный @a lsn меньше
	// наименьшего @a lsn в каталоге
	//
	if (_lsn < *lsns)
	{
		say_warn ("%s: requested lsn:%"PRIu64" is missing", __func__, _lsn);
		return nil;
	}

	//
	// Ищем с конца списка
	//
	lsns += count - 1;

	//
	// Пока в списке есть непроверенные @a lsn
	//
	while (count > 0)
	{
		//
		// Если @a lsn файла меньше или равен заданному @a lsn, то нужный
		// нам файл найден
		//
		if (*lsns <= _lsn)
			break;

		//
		// Переходим к предыдущим элементам списка
		//
		--lsns;
		--count;
	}

	//
	// Нужный файл найден
	//
	assert (count > 0);
	return xdir_open_for_read (_xdir, *lsns, NULL);
}

XLog*
xdir_find_with_scn (XDir* _xdir, u64 _scn, u16 _sid)
{
	assert (_xdir);
	assert (_scn > 0);
	assert (_sid < MAX_SHARDS);

	//
	// Реализация не максимально эффективная, зато предельно простая,
	// а с учётом того, что данная функция пока нигде не используется,
	// то и так сойдёт
	//
	u64 scns[MAX_SHARDS] = {0};
	scns[_sid] = _scn;
	return xdir_find_with_scns (_xdir, scns);
}

XLog*
xdir_find_with_scns (XDir* _xdir, const u64* _scns)
{
	assert (_xdir && _scns);

	//
	// Загружаем отсортированный список @a lsn для всех файлов
	// в заданном каталоге
	//
	u64* lsns;
	size_t count = xdir_scan (_xdir, &lsns);
	if (count == 0)
		return nil;

	//
	// Ищем с конца списка
	//
	lsns += count - 1;

	//
	// Список @a scn шардов из заголовка файла. Здесь список можно
	// не инициализировать, всё равно будет полностью перезаписан
	//
	// Сейчас занимает 32Кбайта, так что можно распределить и на
	// стеке. Если увеличить количество шардов, то может оказаться
	// необходимым palloc'ить память
	//
	u64 scns[MAX_SHARDS];

	//
	// Пока в списках есть непросмотренные записи
	//
	while (count > 0)
	{
		//
		// Открываем файл журнала с разбором заголовка
		//
		XLog* xlog = xdir_open_for_read (_xdir, *lsns, scns);
		if (!xlog)
		{
			say_error ("%s: can't open xlog with lsn:%"PRIu64" in '%s'", __func__, *lsns, xdir_dirname (_xdir));
			return nil;
		}

		//
		// Проверяем является ли данный файл файлом, у которого все @a scn
		// шардов в заголовке меньше заданных. Для этого ищем хоть один
		// @a scn в заголовке, который не удовлетворяет заданным условиям
		//
		u64 i = 0;
		for (; i < MAX_SHARDS; ++i)
		{
			//
			// Если @a scn соответствующего шарда задан и он меньше или
			// равен @a scn данного шарда из заголовка файла, то данный
			// файл нам не подходит
			//
			if ((_scns[i] > 0) && (_scns[i] <= scns[i]))
				break;
		}

		//
		// Если все @a scn в заголовке файла оказались меньше заданных
		// @a scn, то нужный файл найден. Его и возвращаем
		//
		if (i == MAX_SHARDS)
			return xlog;

		//
		// Закрываем проверенный, но не подошедший файл
		//
		xlog_free (xlog);

		//
		// ... и переходим к предыдущему элементу списка
		//
		--lsns;
		--count;
	}

	say_warn ("%s: requested scns is missing", __func__);
	return nil;
}

XDir*
xdir_wlog_new (const char* _dirname)
{
	XDir* xdir = xdir_init ([XDir alloc], _dirname, [XLog14 class]);
	if (xdir)
	{
		xdir->m_filetype = g_xlog_mark;
		xdir->m_suffix = ".xlog";
	}

	return xdir;
}

XDir*
xdir_snap_new (const char* _dirname)
{
	XDir* xdir = xdir_init ([XDir alloc], _dirname, [XSnap14 class]);
	if (xdir)
	{
		xdir->m_filetype = g_snap_mark;
		xdir->m_suffix = ".snap";
	}

	return xdir;
}
@end

register_source ()
