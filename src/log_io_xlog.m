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
#include <limits.h>
#include <unistd.h>

#include <third_party/crc32.h>

#include <util.h>
#include <fiber.h>
#include <palloc.h>
#include <say.h>
#include <tbuf.h>
#include <pickle.h>
#include <octopus_ev.h>

#include <log_io.h>

#include "log_io_xlog.h"

static const char* g_v12 = "0.12\n";
static const char* g_v14 = "0.14\n";

static const char* g_snap_mark = "SNAP\n";
static const char* g_xlog_mark = "XLOG\n";
static const char* g_inprogress_suffix = ".inprogress";

/**
 * @brief Маркер начала записи для версий журнала v12 и v14
 *
 * Задание маркера как массива байт будет одинаково работать на любой
 * архитектуре процессора в отличии от задания маркера как целого числа.
 */
static const u8 g_row_mark_value[] = {0xED, 0xAB, 0x0B, 0xBA};

/**
 * @brief Маркер конца файла для версий журнала v12 и v14
 */
static const u8 g_eof_mark_value[] = {0x1E, 0xAB, 0xAD, 0x10};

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
 * @brief Вспомогательная структура для конфигурации шарда в журнале
 *        версии 12
 */
struct shard_op_v12_aux
{
	i64 current_scn;
};

/**
 * @brief Конфигурация шарда в журнале версии 12
 */
struct shard_op_v12
{
	u8 ver;
	u8 type;
	u32 row_count;
	u32 run_crc_log;
	char mod_name[16];
	char peer[5][16];
	struct shard_op_v12_aux aux[0];
} __attribute__((packed));

/**
 * @brief Гарантировать, что тэг журнала/снапшота соответствует версии 14
 *
 * @param[in] _tag тэг записи из журнала/снапшота любой версии
 * @param[in] _type тип записи, соответствущий источнику (TAG_SNAP для
 *                  снапшотов и TAG_WLOG для журналов)
 */
static u16
fix_tag (u16 _tag, u16 _type)
{
	assert ((_type == TAG_SNAP) || (_type == TAG_WLOG));

	//
	// Очищаем значение тэга от типа, так как в предыдущих версиях тип тэга не
	// соответствовал источнику записи. Сэйчас же тип указывает откуда именно
	// получена запись
	//
	u16 tag = _tag&TAG_MASK;

	//
	// В зависимости от тэга и источника записи проверяем тэг и назначаем его
	// тип
	//
	switch (tag)
	{
		//
		// Тэги, которые могут появляться только в снапшотах
		//
		case snap_initial:
		case snap_final:
		case snap_data:
		case shard_final:
			if (_type != TAG_SNAP)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_SNAP;

		//
		// Тэги, которые могут появляться только в журналах
		//
		case nop:
		case wlog_data:
		case run_crc:
		case shard_alter:
		case shard_vote:
			if (_type != TAG_WLOG)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_WLOG;

		//
		// Тэги, которые могут быть только управляющими командами
		//
		case shard_state:
		case wlog_cut:
		case wlog_scn:
			return tag|TAG_SYS;

		//
		// Универсальные тэги для снашотов и журналов
		//
		case shard_create:
		case tlv:
		default:
			if (_type == TAG_SYS)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|_type;
	}

	assert (false);
	return 0;
}

struct row_v14*
convert_row_v12_to_v14 (struct tbuf* _b, u16 _type)
{
	assert ((_type == TAG_SNAP) || (_type == TAG_WLOG));

	//
	// Читаем запись версии 12
	//
	struct row_v12* v12 = read_bytes (_b, sizeof (struct row_v12) + _row_v12 (_b)->len);

	//
	// Буфер под новую версию записи
	//
	struct tbuf b = TBUF (NULL, 0, _b->pool);

	//
	// Сразу резервируем место под сконвертированную запись, чтобы избежать
	// перераспределения и перерасхода памяти в большинстве случаев
	//
	if (_type == TAG_SNAP)
		tbuf_ensure (&b, sizeof (struct row_v14) + v12->len);
	else
		tbuf_ensure (&b, sizeof (struct row_v14) + 2*sizeof (u64)/*prev_term, term*/ + v12->len);

	//
	// Добавляем заголовок записи в буфер
	//
	tbuf_append (&b, NULL, sizeof (struct row_v14));
	{
		//
		// Заголовок записи версии 14
		//
		// Поскольку здесь мы корректируем только данные ранее добавленного
		// заголовка, то можем сохранить указатель и работать через него, а
		// не кастовать его каждый раз заново
		//
		struct row_v14* v14 = _row_v14 (&b);

		//
		// Сначала преобразуем тэг, так как от него потом много что зависит
		//
		// В версии 12 были попытки реализовать PAXOS и RAFT алгоритмы синхронизации,
		// которые предполагали хранение дополнительных данных в блоке данных,
		// однако в бой эти версии не пошли и там работает только старый вариант
		// синхронизации, аналогичный версии 11, так что никаких дополнительных
		// данных в блоке данных не хранится и мы эти неиспользуемые варианты не
		// учитываем
		//
		// Более того, практически все новые тэги удалось впихнуть вместо тэгов
		// PAXOS и RAFT версии 12, так что попытка загрузить данные от этих
		// вариантов даст такое месиво, что лучше даже не пытаться. Впрочем Юра
		// тоже с этим не сильно заморачивался, так как тэги RAFT у него были
		// помещены на место тэгов PAXOS
		//
		v14->tag = fix_tag (v12->tag, _type);

		//
		// То немногое, что переезжает почти без изменений
		//
		assert (v12->lsn > 0);
		v14->lsn = (u64)v12->lsn;
		v14->tm  = v12->tm;

		//
		// Преобразуем идентификатор шарда
		//
		// Учитываем, что теперь в идентификатор шарда к записям, которые не
		// относятся ни к каким шардам пишется невалидное значение шарда, что,
		// как мне кажется, более правильно, чем писать нулевой шард
		//
		switch (v14->tag)
		{
			case snap_initial|TAG_SNAP:
			case snap_final|TAG_SNAP:
			case wlog_cut|TAG_SYS:
				v14->shard_id = SHARD_ID_UNDEFINED;
				break;

			default:
				v14->shard_id = v12->shard_id;
				break;
		}

		//
		// Длина изначально всегда 0
		//
		// Длину скорректируем после добавления данных в буфер, так как заранее
		// размер данных можно вычислить только приблизительно (из-за довольно
		// сложного преобразования данных для команд create_shard, alter_shard)
		//
		v14->len = 0;

		//
		// Назначаем @a scn и @a ssn записи
		//
		assert (v12->lsn > 0);
		switch (v14->tag)
		{
			case snap_initial|TAG_SNAP:
			case snap_final|TAG_SNAP:
				v14->scn = v14->ssn = 0;
				break;

			default:
				//
				// Заполняем поля @a ssn и @a scn
				//
				// Поскольку версия 12 поддерживала только режим синхронизации POR,
				// то все записи делаем самоподтверждаемыми
				//
				// Для снапшота ssn будет в дальнейшем перенумерован, так что здесь
				// с типами не заморачиваемся
				//
				assert (v12->scn >= 0);
				v14->scn = v14->ssn = (u64)v12->scn;
				break;
		}
	}

	//
	// Далее нельзя использовать указатель на заголовок @a v14, так как память
	// буфера может переехать при перераспределении в случае добавления данных,
	// больших чем зарезервировано в буфере памяти (в ряде случаев можно, однако
	// лучше этого не делать для общности кода, оверхэд небольшой)
	//

	//
	// Добавляем @a prev_term и @a term в записи журнала
	//
	switch (_row_v14 (&b)->tag)
	{
		case shard_create|TAG_SNAP:
		case shard_create|TAG_WLOG:
			break;

		default:
			if (_type == TAG_WLOG)
			{
				write_u64 (&b, 1); // prev_term = 1
				write_u64 (&b, 1); // term = 1
			}
			break;
	}

	//
	// Индивидуальное преобразование данных записей
	//
	switch (_row_v14 (&b)->tag)
	{
		//
		// Для начальной записи снапшота данные исходной записи игнорируем
		//
		case snap_initial|TAG_SNAP:
			write_u8 (&b, 1); // version = 1
			break;

		//
		// Для финальной записи снапшота данные исходной записи игнорируем
		//
		case snap_final|TAG_SNAP:
			tbuf_append (&b, &NO_DATA, sizeof (NO_DATA));
			break;

		//
		// Преобразование ShardOp из версии 0 в версию 1 для тэгов
		// shard_create/shard_alter
		//
		case shard_create|TAG_SNAP:
		case shard_create|TAG_WLOG:
		case shard_alter|TAG_WLOG:
		{
			//
			// Исходная конфигурация
			//
			struct shard_op_v12* sop_v12 = (struct shard_op_v12*)v12->data;

			//
			// Пишем в буфер заголовок новой конфигурации и заполяем его
			//
			tbuf_append (&b, NULL, sizeof (struct ShardOp));
			{
				struct ShardOp* sop = (struct ShardOp*)_row_v14 (&b)->data;
				sop->ver       = 1;
				sop->type      = 0;
				sop->mode      = SHARD_MODE_POR;
				sop->scn       = _row_v14 (&b)->scn;
				sop->prev_term = 1;
				sop->term      = 1;
				sop->sterm     = 1;
				sop->run_crc   = sop_v12->run_crc_log;
				sop->peers_crc = 0;
			}

			//
			// Имя модуля
			//
			write_cstring_u8 (&b, sop_v12->mod_name);

			//
			// Число инстансов в конфигурации шарда
			//
			u8 n = 0;
			for (; (n < nelem (sop_v12->peer)) && (*sop_v12->peer[n] != '\0'); ++n)
				;
			write_u8 (&b, n);

			//
			// Имена инстансов
			//
			for (u8 i = 0; i < n; ++i)
				write_cstring_u8 (&b, sop_v12->peer[i]);

			//
			// Длина блока данных переменной длины в конфигурации
			//
			((struct ShardOp*)_row_v14 (&b)->data)->data_len =
					tbuf_len (&b) - sizeof (struct row_v14) - sizeof (struct ShardOp);
			break;
		}

		//
		// Для финальной записи шарда данные исходной записи игнорируем
		//
		case shard_final|TAG_SNAP:
			tbuf_append (&b, &NO_DATA, sizeof (NO_DATA));
			break;

		//
		// В остальных случаях переписываем данные как есть
		//
		default:
			tbuf_append (&b, v12->data, v12->len);
			break;
	}

	//
	// Вычисляем размер записи по итоговому размеру буфера
	//
	_row_v14 (&b)->len = tbuf_len (&b) - sizeof (struct row_v14);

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
	// Выходной буфер резервируем для представления 150 байт с учётом того, что
	// каждый байт представлен 2 символами с предшествующей запятой, если это
	// не первый байт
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

/**
 * @name Флаги открытие файла для чтения/записи
 */
/** @{*/
#define XLOG_OPEN_MASK  (1 << 0)
#define XLOG_OPEN_READ  (0 << 0)
#define XLOG_OPEN_WRITE (1 << 0)
/** @}*/

/**
 * @name Флаги состояний файла
 */
/** @{*/
/**
 * @brief Обнаружена фатальная ошибка, её сбросить нельзя
 */
#define XLOG_STATE_FATAL (1 << 0)
/**
 * @brief Обнаружена ошибка
 */
#define XLOG_STATE_FAIL (1 << 1)
/**
 * @brief Истёк таймаут на чтение данных
 */
#define XLOG_STATE_TIMEOUT (1 << 2)
/**
 * @brief Обнаружен конец файла
 */
#define XLOG_STATE_EOF (1 << 3)
/** @}*/

/**
 * @brief Собственная реализация работы с файлами
 *
 * Данная реализация потребовалась для асинхронной работы с файлами при чтении
 * и большего контроля за операциями над ними. Это нужно для того, чтобы позволить
 * одному процессу фидера обслуживать сразу нескольких клиентов.
 *
 * В https://stackoverflow.com/questions/5648969/end-of-nonblocking-file
 * утверждается, что обычные файлы на Linux никогда не открываются в
 * неблокирующемся режиме и флаг O_NONBLOCK для них игнорируется. Это
 * объясняется тем, что для локальных файлов очень трудно придумать
 * непротиворечивую семантику неблокируемого ввода/вывода. Например
 * между получением информации о загрузке страницы файла в кэш и запросом
 * на чтение может пройти неопределённое количество времени и страница
 * может уже быть выгружена. А что делать для операций seek и тому
 * подобное.
 *
 * Чтобы в будущем, если будет реализован какой-то вариант неблокирующего
 * чтения/записи, меньше переделывать код он реализован так, как будто
 * флаг O_NONBLOCK работает. Тем не менее для реализации асинхронности
 * в текущих реалиях (возможности параллельного чтения файлов с нерабочим
 * O_NONBLOCK) используется принудительная передача управления перед
 * получением очередного блока данных из ядра или записью его туда. То
 * есть получается, что нить после разбора очередного блока и перед загрузкой
 * следующего сначала даёт поработать другим нитям, а затем грузит очередной
 * блок и работает сама. За счёт того, что буфер составляет 64Кбайта получается
 * одновременно снизить число системных вызовов и уменьшить частоту переключения
 * между нитями, но из-за того, что буфер относительно невелик всё равно
 * получить достаточную степень параллелизации. Смещать акцент в ту или иную
 * сторону подбирая оптимальную производительность можно меняя размер буфера.
 *
 * Так же я отказался от попыток что-то подсказать ядру с помощью *fadvise и
 * аналогичных, так как реально предсказать, что именно понадобится из данных
 * файла с учётом того, что он может читаться из разных процессов/нитей
 * параллельно, не получается. А эксперименты показывают, что *fadvise
 * работает глобально, то есть ядро после вызова начинает выгружать страницы
 * даже если другие процессы/нити ничего про них не сказали и как только
 * эти страницы понадобились снова грузит их обратно. Получается вместо
 * экономии памяти загруз дисковой подсистемы. Так что планирование работы
 * с диском полностью отдано ядру.
 */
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
		 */
		off_t m_buf_beg;

		/**
		 * @brief Позиция в файле, до которой данные прочитаны/записаны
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
		 * Выбран 64Кбайт, чтобы в него при чтении влезал максимальный заголовок
		 * файла, так как там требуется самое большое количество откатов позиции
		 * чтения (см. реализацию xf_gets) и такой размер позволяет резко снизить
		 * количество синхронных системных вызовов lseek/read.
		 */
		u8 m_buf[64*1024];
	}
@end

@implementation XFile
/**
 * @brief Открыть файл с заданным именем в заданном режиме
 */
static XFile*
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
	// Если файл открывается для записи
	//
	else
	{
		oflags |= O_CREAT|O_WRONLY|O_APPEND;

		//
		// При установке параметра разрешаем перезаписывать любые файлы. То,
		// что разрешено перезаписывать только файлы снапшота проверяется в
		// другом месте
		//
		if (g_allow_snap_overwrite != 0)
			oflags |= O_TRUNC;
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
 * @brief Закрыть заданный файл
 */
static int
xf_close (XFile* _xf)
{
	int r = 0;

	if (_xf)
	{
		if (_xf->m_fd >= 0)
			r = close (_xf->m_fd);
		[_xf free];
	}

	return r;
}

/**
 * @brief Режим работы файла
 */
static inline u16
xf_mode (XFile* _xf)
{
	assert (_xf);

	return _xf->m_mode;
}

/**
 * @brief Текущее состояние файла
 */
static inline u16
xf_state (XFile* _xf)
{
	assert (_xf);

	return _xf->m_state;
}

/**
 * @brief Добавить заданный набор флагов к состоянию файла
 */
static inline u16
xf_add (XFile* _xf, u16 _state)
{
	assert (_xf);

	u16 state = _xf->m_state;
	_xf->m_state |= _state;
	return state;
}

/**
 * @brief С файлом в состоянии фатальной ошибки работать нельзя
 */
static inline bool
xf_fatal (XFile* _xf)
{
	assert (_xf);

	return !!(xf_state (_xf)&XLOG_STATE_FATAL);
}

/**
 * @brief Данных в файле больше нет если все данные из файла прочитаны в
 *        буфер и указатель на текущую позицию чтения/записи указывает
 *        на конец буфера
 */
static inline bool
xf_eof (XFile* _xf)
{
	assert (_xf);

	return (xf_state (_xf)&XLOG_STATE_EOF) && (_xf->m_buf_pos == _xf->m_buf_end);
}

/**
 * @brief Перейти в конец файла пропустив непрочитанные данные
 *
 * Здесь нам не важно, оказались ли мы реально в конце файла или нет, важно,
 * чтобы xf_eof возвращал соответствующий признак, поэтому системные вызовы
 * не делаем, а просто устанавливаем флаг и пропускаем непрочитанные в буфере
 * данные. При этом позиция чтения остаётся синхронизированной с позицией чтения
 * в ядре и сбросив флаг конца файла можно спокойно продолжить работу с файлом
 * дальше.
 */
static inline void
xf_toeof (XFile* _xf)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);

	_xf->m_buf_pos = _xf->m_buf_end;
	xf_add (_xf, XLOG_STATE_EOF);
}

/**
 * @brief Задать текущую позицию в файле
 */
static off_t
xf_set (XFile* _xf, off_t _pos)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert (!xf_fatal (_xf));

	if ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_READ)
	{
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

	//
	// FIXME: В режиме записи нужно запретить смену позиции, так как файл
	//        открыт в режиме добавления данных и только записи. Но это
	//        после реализации буферизации записи
	//
	// Или нет? В общем нужно дорабатывать буферизацию записи и тогда уже
	// решать
	//
	off_t r = lseek (_xf->m_fd, _pos, SEEK_SET);
	if (r < 0)
		xf_add (_xf, XLOG_STATE_FAIL);

	return r;
}

/**
 * @brief Очистить установленые флаги состояния
 *
 * Очистить можно любые флаги кроме *FATAL, так как этот флаг устанавливается,
 * когда мы уже не можем точно сказать, что с дескриптором файла и его можно
 * только закрыть.
 */
static inline u16
xf_clear (XFile* _xf)
{
	assert (_xf);

	u16 state = _xf->m_state;
	_xf->m_state &= ~(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT|XLOG_STATE_EOF);
	return state;
}

/**
 * @brief Гарантировать, что данные сохранены на постоянном ЗУ
 *
 * @todo При записи данных из буфера в файл позиции m_buf_end и m_buf_pos
 *       устанавливаются по размеру реально сохранённых данных. То есть те
 *       данные, которые мы не смогли записать мы теряем и xf_tell возвращает
 *       позицию, до которой данные успешно сохранены.
 *
 * FIXME: что делать, если не удалось выполнить fdatasync?
 */
static int
xf_flush (XFile* _xf)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));

	//
	// При прямой записи в дескриптор файла без промежуточной буферизации
	// ничего дополнительно делать не надо, всё уже и так находится в ядре.
	// Если добавлю буферизацию нужно будет сюда добавить соответствующий
	// код сброса данных из буфера в ядро
	//
	//if (fflush (_xlog->m_fd) < 0)
	//{
	//	say_syserror ("fflush");
	//	return -1;
	//}

	//
	// Синхронизация с диском является блокируемой операцией, поэтому
	// используем её только в режиме синхронной записи данных на диск
	//
	if ((_xf->m_mode&XLOG_MODE_MASK) == XLOG_MODE_SYNC)
	{
#if HAVE_FDATASYNC
		if (fdatasync (_xf->m_fd) < 0)
		{
			say_syserror ("%s: fdatasync failed", __func__);
			xf_add (_xf, XLOG_STATE_FAIL);
			return -1;
		}
#else
		if (fsync (_xf->m_fd) < 0)
		{
			say_syserror ("%s: fsync failed", __func__);
			xf_add (_xf, XLOG_STATE_FAIL);
			return -1;
		}
#endif
	}

	return 0;
}

/**
 * @brief Зарезервировать дополнительные блоки на диске
 */
static int
xf_allocate (XFile* _xf, int _mode _unused_, __off_t _off _unused_, __off_t _len _unused_)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));

#if HAVE_FALLOCATE && defined (FALLOC_FL_KEEP_SIZE)
	//
	// Системный вызов fallocate блокируется, поэтому данный функционал
	// работает, только в режиме синхронной записи данных на диск
	//
	if ((xf_mode (_xf)&XLOG_MODE_MASK) == XLOG_MODE_SYNC)
		return fallocate (_xf->m_fd, _mode, _off, _len);
#endif

	return 0;
}

/**
 * @brief Получить текущую позицию чтения/записи в файле
 */
static inline off_t
xf_tell (XFile* _xf)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert (_xf->m_buf_pos >= 0);
	assert (!xf_fatal (_xf));

	if ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_READ)
		return _xf->m_buf_pos;

	off_t r = lseek (_xf->m_fd, 0, SEEK_CUR);
	if (r < 0)
		xf_add (_xf, XLOG_STATE_FAIL);
	return r;
}

/**
 * @brief Обрезать файл по заданную позицию
 *
 * @todo При реализаци буферизации сделать ftruncate работающей только в
 *       пределах файла, без возможности добавления данных и с синхронизацией
 *       состояния позиций с ядром.
 */
static int
xf_truncate (XFile* _xf, off_t _pos)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (!xf_fatal (_xf));
	assert (_pos >= 0);

	//
	// TODO: три варианта:
	//    * отрезать часть ещё не сохранённого хвоста;
	//    * отрезать уже сохранённый хвост в пределах буфера;
	//    * отрезать хвост файла со смещением буфера в позицию отрезки
	//      (полный сброс буфера).
	//
	// При этом всегда согласовывать позиции с ядром
	//

	return ftruncate (_xf->m_fd, _pos);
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
		if (_deadline < (ev_now () - BACKEND_MINTIME))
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
	// проверяет @a _deadline
	//
	if ((fiber != sched) && ((xf_mode (_xf)&XLOG_MODE_MASK) == XLOG_MODE_ASYNC))
	{
		//
		// Ускоряем возврат управления обратно
		//
		zero_io_collect_interval ();

		//
		// Вычисляем оставшееся время ожидания
		//
		ev_tstamp delay = 0.0;
		if (_deadline >= BACKEND_MINTIME)
			delay = _deadline - ev_now ();

		//
		// Ждём появления данных на дескрипторе с помощью общей функции. Если
		// ожидание было прервано с помощью resume (..., NULL) или в результате
		// таймаута, то завершаем чтение данных с сответствующим результатом
		//
		// Всё ожидание здесь делается исключительно, чтобы временно передать
		// управление другим функциям
		//
		int r = 0;
		if ((delay == 0.0) || (delay >= BACKEND_MINTIME))
			r = fiber_io_ready (_xf->m_fd, _events, delay);
		if (r == 0)
			xf_add (_xf, XLOG_STATE_TIMEOUT);

		//
		// Отменяем ускорение и возвращаем результат ожидания
		//
		unzero_io_collect_interval ();
		return r;
	}

	return _events;
}

/**
 * @brief Прочитать данные заданного размера в заданный буфер
 */
static ssize_t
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
		deadline = ev_now () + _timeout;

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
			// Количество данных для выгрузки из буфера
			//
			ssize_t rest = MIN (_size - done, _xf->m_buf_end - _xf->m_buf_pos);
			//
			// Количество данных ранее прочитанных из буфера
			//
			ssize_t used = _xf->m_buf_pos - _xf->m_buf_beg;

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
			return done;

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

		//
		// Пытаемся загрузить данные в свободную часть буфера
		//
		{
			ssize_t r;
			for (;;)
			{
				//
				// Всегда предварительно ждём готовности сокета, заодно даём
				// поработать другим нитям
				//
				if (xf_io_ready (_xf, EV_READ, deadline) <= 0)
					return done;

				if ((r = read (_xf->m_fd, _xf->m_buf + used, sizeof (_xf->m_buf) - used)) <= 0)
				{
					//
					// При чтении возникла ошибка
					//
					if (r < 0)
					{
						//
						// Попросили повторить, переходим опять на ожидание
						// готовности данных
						//
						if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
							continue;

						//
						// Остальные результаты трактуем как ошибку
						//
						xf_add (_xf, XLOG_STATE_FAIL);
						//
						// Пытаемся синхронизировать позицию с ядром, вдруг
						// что-то прочиталось
						//
						off_t p = lseek (_xf->m_fd, 0, SEEK_CUR);
						r = p - _xf->m_buf_end;
						//
						// Если какие-то данные либо догрузились либо их нет,
						// но при этом позиция чтения определяется, то идём
						// на следующий цикл
						//
						// Поскольку я точно не знаю логику выставления позиции
						// ядром в случае ошибки, то страхуюсь от всех вариантов
						//
						if ((r >= 0) && (r <= (sizeof (_xf->m_buf) - used)))
							break;
						//
						// Данные с ядром синхронизировать невозможно, lseek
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

/**
 * @brief Записать данные заданного размера из заданого буфера
 *
 * FIXME: запись пока делается напрямую
 */
static ssize_t
xf_write (XFile* _xf, const void* _buf, size_t _size, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((_xf->m_mode&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (xf_state (_xf) == 0);
	assert (_buf);
	assert (_size > 0);

	//
	// Настраиваем отсечку по времени
	//
	ev_tstamp deadline = 0.0;
	if (_timeout >= BACKEND_MINTIME)
		deadline = ev_now () + _timeout;

	ssize_t done = 0;
	while (done < _size)
	{
		//
		// Всегда предварительно ждём готовности сокета, заодно даём
		// поработать другим нитям
		//
		if (xf_io_ready (_xf, EV_WRITE, deadline) <= 0)
			return done;

		ssize_t r;
		if ((r = write (_xf->m_fd, _buf + done, _size - done)) <= 0)
		{
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
			{
				//
				// Для обычных файлов сюда мы скорее всего никогда не попадём
				//
				if (xf_io_ready (_xf, EV_WRITE, deadline) <= 0)
					return done;
				continue;
			}

			//
			// Остальные результаты трактуем как ошибку
			//
			xf_add (_xf, XLOG_STATE_FAIL);
			return done;
		}

		done += r;
	}

	return done;
}

/**
 * @brief Записать данные заданного размера из заданого буфера
 *
 * FIXME: запись пока делается напрямую
 */
static ssize_t
xf_writev (XFile* _xf, const struct iovec* _iov, int _cnt, ev_tstamp _timeout)
{
	assert (_xf);
	assert (_xf->m_fd >= 0);
	assert ((xf_mode (_xf)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (xf_state (_xf) == 0);
	assert (_iov);
	assert (_cnt > 0);

	//
	// Копируем данные для записи на стек, чтобы можно было их корректировать
	// не затрагивая входые данные
	//
	int cnt = _cnt;
	struct iovec biov[cnt];
	struct iovec* iov = biov;
	memcpy (iov, _iov, sizeof (struct iovec)*cnt);

	//
	// Настраиваем отсечку по времени
	//
	ev_tstamp deadline = 0.0;
	if (_timeout >= BACKEND_MINTIME)
		deadline = ev_now () + _timeout;

	ssize_t done = 0;
	do
	{
		//
		// Всегда предварительно ждём готовности сокета, заодно даём
		// поработать другим нитям
		//
		if (xf_io_ready (_xf, EV_WRITE, deadline) <= 0)
			return done;

		ssize_t r;
		if ((r = writev (_xf->m_fd, iov, cnt)) <= 0)
		{
			if ((errno == EAGAIN) || (errno == EWOULDBLOCK) || (errno == EINTR))
			{
				//
				// Для обычных файлов сюда мы скорее всего никогда не попадём
				//
				if (xf_io_ready (_xf, EV_WRITE, deadline) <= 0)
					return done;

				continue;
			}

			//
			// Остальные результаты трактуем как ошибку
			//
			xf_add (_xf, XLOG_STATE_FAIL);
			return done;
		}

		//
		// Высчитываем общий размер записанных даных
		//
		done += r;

		//
		// Корректируем вектор входных даных с учётом записаных
		//
		do
		{
			if (iov->iov_len <= r)
			{
				r -= iov->iov_len;
				--cnt;
				++iov;
			}
			else
			{
				iov->iov_base += r;
				iov->iov_len  -= r;
				break;
			}
		}
		while (r > 0);
	}
	while (cnt > 0);

	return done;
}

/**
 * @brief Загрузить строку в заданный буфер
 */
static char*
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
	if (off < 0)
	{
		say_syserror ("%s: can't get offset", __func__);
		return NULL;
	}

	//
	// Загружаем данные в буфер оставляя один символ на замыкание строки
	// символом '\0'
	//
	ssize_t r = xf_read (_xf, _buf, _size - 1, _timeout);
	if (r < (_size - 1))
	{
		//
		// Если это конец файла, то это не обязательно ошибка, так как мы
		// читаем буфер целиком. А вот если не конец и мы прочитали не весь
		// буфер, то что-то с файлом не то
		//
		if (!xf_eof (_xf))
		{
			say_syserror ("%s: can't read header with state:%"PRIu16, __func__, xf_state (_xf));
			return NULL;
		}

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
		say_syserror ("%s: can't set file pos:%zd", __func__, off + slen);
		return NULL;
	}

	//
	// Возвращаем указатель на начало буфера
	//
	return _buf;
}
@end

@class XDir;

/**
 * @brief Базовый класс для реализации журналов для записи данных в файл
 *
 * Данная реализация всегда работает в синхронном режиме.
 */
@interface XLog : Object
	{
		/**
		 * @brief Каталог, в котором находится файл
		 *
		 * @a note Может быть NULL.
		 */
		XDir* m_dir;

		/**
		 * @brief Файл с данными
		 */
		XFile* m_fd;

		/**
		 * @brief Лимит на скорость обмена данными с диском при работе с данным
		 *        файлом
		 */
		double m_iorl;

		/**
		 * @brief Имя файла снапшота/журнала
		 */
		char* m_filename;

		/**
		 * @brief Тип файла снапшота/журнала
		 *
		 * Должен быть либо @a g_snap_mark либо @a g_xlog_mark.
		 */
		const char* m_filetype;

		/**
		 * @brief @a lsn первой записи, сохранённой в данном файле
		 */
		u64 m_lsn;

		/**
		 * @brief @a lsn последней записи, которая сохранена в файле журнала или
		 *        прочитана из него
		 *
		 * При открытии журнала @a m_lsn_last всегда равен @a m_lsn - 1, если
		 * @a m_lsn > 0. После чтения или записи в файл @a m_lsn_last увеличивается
		 * так, чтобы соответствовать @a lsn последней прочитанной/сохранённой
		 * записи. @a m_lsn при этом не меняется.
		 */
		u64 m_lsn_last;

		/**
		 * @brief Имеет ли файл в данный момент расширение .inprogress
		 */
		bool m_inprogress;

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
		 * @brief Число подтверждённых записей, сохранённых в файле или число
		 *        прочитанных из файла записей
		 */
		size_t m_rows;

		/**
		 * @brief Использовать ли механизм подтверждения сохранения записей в
		 *        файле
		 *
		 * Данный признак устанавливается в @a true только при записи снапшотов,
		 * так как там не может быть частичной записи, снапшот либо должен быть
		 * записан полностью, либо не записан вообще. Установка данного признака
		 * в @a true позволяет сэкономить при записи снапшота память на хранении
		 * массива смещений неподтверждённых записей @a m_wet_rows_offset.
		 */
		bool m_no_wet;

		/**
		 * @brief Число неподтверждённых записей, сохранённых в файле
		 *
		 * Записи переходят в разряд подтверждённых только при успешном сбросе
		 * данных на диск
		 */
		size_t m_wet_rows;

		/**
		 * @brief Буфер, в котором хранятся смещения от начала файла до конца
		 *        каждой из неподтверждённых записей
		 */
		off_t* m_wet_rows_offset;

		/**
		 * @brief Размер буфера для хранения смещений неподтверждённых записей
		 */
		size_t m_wet_rows_offset_size;

		/**
		 * @brief Структура для реализации наблюдения за добавлением в файл
		 *        новых записей
		 */
		ev_stat m_stat;

		/**
		 * @brief Объём прочитанных/сохранённых данных по периодам
		 *
		 * Храним историю за предыдущие несколько периодов для того, чтобы
		 * скорость чтения/записи росла или сбрасывалась не очень резко.
		 */
		size_t m_bytess[5];

		/**
		 * @brief Время начала накопления объема прочитанных/сохранённых
		 *        байт соответствующего периода
		 *
		 * Размер данного массива должен быть равен размеру массива @a m_bytess.
		 * Если размеры массивов не равны, то в принципе ничего не произойдёт,
		 * просто часть большего массива не будет использоваться.
		 */
		ev_tstamp m_bytest[5];

		/**
		 * @brief Число актуальных предыдущих периодов чтения/сохранения данных
		 */
		int m_bytesn;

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
	 */
	-(const mark_t*) row_mark;

	/**
	 * @brief Маркер конца файла
	 */
	-(const mark_t*) eof_mark;

	/**
	 * @brief Загрузить данные из заголовка файла
	 *
	 * @param[in] _scns буфер для сохранения данных из заголовка. Если NULL, то
	 *                  просто проверить и пропустить заголовок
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
 * @brief Реализация загрузки журнала версии 12
 *
 * @a append_row не реализуем, так как записи в данном формате никогда не
 * сохраняются данной версией octopus.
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
		 * @brief @a ssn, назначенный последней загруженной из снапшота записи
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
 * @brief Реализация загрузки/сохранения снапшота версии 14
 */
@interface XSnap14 : XLog14
	{
		/**
		 * @brief Время завершения предыдущей синхронизации данных с диском
		 */
		ev_tstamp m_flush_ts;
	}

	-(const struct row_v14*) append_row:(struct row_v14*)_row data:(const void*)_data;
@end

/**
 * @brief Каталог журналов/снапшотов octopus
 *
 * В принципе здесь класс не нужен, так как все функции невиртуальные, но
 * оставим, так как со структурой несколько больше хлопот.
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
		char* m_dirname;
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
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);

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
		if (xf_gets (m_fd, buf, sizeof (buf), 0.0) == NULL)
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
		if (sscanf (buf, "SCN: %"PRIu64, &scn) == 1)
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
				say_error ("%s: skip out of range shard id:%"PRIu16" [0, %i]", __func__, sid, MAX_SHARDS - 1);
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
xlog_init (XLog* _xlog, XDir* _xdir, XFile* _fd, double _iorl,
		   const char* _filename, const char* _filetype, u64 _lsn,
		   bool _inprogress, bool _no_wet)
{
	assert (_xlog && _fd && _filename && _filetype);
	assert (!_xdir || (_filetype == _xdir_filetype (_xdir)));
	assert ((_filetype == g_snap_mark) || (_filetype == g_xlog_mark));

	[_xlog init];

	_xlog->m_dir        = _xdir;
	_xlog->m_fd         = _fd;
	_xlog->m_iorl       = _iorl;
	_xlog->m_filename   = xstrdup (_filename);
	_xlog->m_filetype   = _filetype;
	_xlog->m_lsn        = _lsn;
	_xlog->m_lsn_last   = (_lsn > 0) ? _lsn - 1 : 0;
	_xlog->m_inprogress = _inprogress;

	_xlog->m_offset  = xf_tell (_xlog->m_fd);
	_xlog->m_alloced = 0;

	_xlog->m_rows                 = 0;
	_xlog->m_no_wet               = _no_wet;
	_xlog->m_wet_rows             = 0;
	_xlog->m_wet_rows_offset      = NULL;
	_xlog->m_wet_rows_offset_size = 0;
	if (!_xlog->m_no_wet)
	{
		_xlog->m_wet_rows_offset_size = 16;
		_xlog->m_wet_rows_offset      = xmalloc (_xlog->m_wet_rows_offset_size*sizeof (*_xlog->m_wet_rows_offset));
	}

	return _xlog;
}

XLog*
xlog_open_for_read (XDir* _xdir, u16 _mode, double _iorl, const char* _filename, u64* _scns)
{
	assert (_filename);
	assert ((_mode&XLOG_OPEN_MASK) == 0);

	//
	// Преобразуем имя файла в его @a lsn
	//
	u64 lsn = 0;
	{
		const char* s = strrchr (_filename, '/');
		s = s ? (s + 1) : _filename;
		lsn = strtoull (s, NULL, 10);
	}

	//
	// Если @a lsn определить не удалось, то файл не открываем
	//
	if (lsn == 0)
	{
		say_error ("%s: can't determine lsn of file:%s", __func__, _filename);
		return nil;
	}

	//
	// Если файл открыть не удалось, то просто выходим, нет необходимости
	// что-то чистить
	//
	// Сообщение об ошибке не выводим, оставляем это взывающей процедуре, так
	// как здесь не ясно ошибка это или нет (например при ожидании появления
	// нового файла журнала в каталоге мы периодически можем пытаться открыть
	// файл с определённым @a lsn и его отсутствие в данном случае ошибкой не
	// является)
	//
	XFile* fd = xf_open (_filename, _mode|XLOG_OPEN_READ);
	if (!fd)
		return nil;

	//
	// Читаем тип и версию файла
	//
	char ftype[32];
	char ver[32];
	if ((xf_gets (fd, ftype, sizeof (ftype), 0.0) == NULL) || (xf_gets (fd, ver, sizeof (ver), 0.0) == NULL))
	{
		if (xf_eof (fd))
			say_error ("%s: unexpected EOF reading '%s'", __func__, _filename);
		else
			say_syserror ("%s: can't read header of '%s' with state:%"PRIu16,
						  __func__, _filename, xf_state (fd));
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
		say_error ("%s: unknown file type:%s", __func__, ftype);
		goto error;
	}

	//
	// Сверяем тип файла и тип каталога, в котором он хранится
	//
	if (_xdir && (ftype_mark != _xdir_filetype (_xdir)))
	{
		say_error ("%s: filetype mismatch of %s (%s != %s)", __func__, _filename,
				   ftype_mark, _xdir_filetype (_xdir));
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

	//
	// Если дескриптор файла не создан
	//
	if (!xlog)
	{
		say_error ("%s: bad version '%s' of '%s'", __func__, ver, _filename);
		goto error;
	}

	//
	// Инициализируем дескриптор и читаем заголовок
	//
	xlog_init (xlog, _xdir, fd, _iorl, _filename, ftype_mark, lsn, 0, false);
	if ([xlog head_read:_scns] < 0)
	{
		if (xlog_eof (xlog))
			say_error ("%s: unexpected EOF reading %s", __func__, _filename);
		else
			say_syserror ("%s: can't read header of %s", __func__, _filename);

		//
		// Аккуратно чистим при ошибке. Дескриптор сам закроет файл, так что
		// переходить к error: не нужно
		//
		xlog_free (xlog);
		return nil;
	}

	return xlog;

error:
	xf_close (fd);
	return nil;
}

/**
 * @brief Тип файла во внутреннем формате
 */
static const char*
_xlog_filetype (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_filetype;
}

/**
 * @brief Функция ожидания при превышении заданного ограничения на
 *        чтение/запись
 */
static int
xlog_sleep (XLog* _xlog, ev_tstamp _timeout)
{
	assert (_xlog);

	//
	// Если данная функция вызвана не в рамках основной нити программы и
	// включён режим асинхронного чтения/записи, то используем fiber_sleep
	//
	if ((fiber != sched) && ((xf_mode (_xlog->m_fd)&XLOG_MODE_MASK) == XLOG_MODE_ASYNC))
	{
		if (fiber_sleep (_timeout) < 0)
			return -1;
	}
	//
	// Иначе используем usleep, которая не переключает нити
	//
	else
	{
		if (usleep (_timeout*1e6) < 0)
			panic_syserror ("%s: usleep error", __func__);
	}

	return 0;
}

/**
 * @brief Учёт ограничений на скорость обмена данными с диском
 *
 * @return @a _row, если можно продолжить чтение/запись данных дальше и NULL,
 *         если необходимо прервать работу из-за ошибки или прерывания
 *         ожидания
 */
static struct row_v14*
xlog_io_rate_limit (XLog* _xlog, struct row_v14* _row)
{
	assert (_xlog);
	assert (_row);

	//
	// Если ограничения на скорость не заданы
	//
	if (_xlog->m_iorl <= 0.0)
		return _row;

	//
	// Общий размер прочитанных/сохранённых данных в текущем периоде учёта
	// ограничений
	//
	_xlog->m_bytess[0] += sizeof (*_row) + _row->len;

	//
	// Начинаем период расчёта показателей средней скорости чтения/записи
	// данных
	//
	if (xlog_rows (_xlog) == 0)
	{
		memset (_xlog->m_bytess, 0, sizeof (_xlog->m_bytess));
		memset (_xlog->m_bytest, 0, sizeof (_xlog->m_bytest));
		_xlog->m_bytest[0] = ev_now ();
		_xlog->m_bytesn    = 1;

		return _row;
	}

	//
	// Пока число прочитанных/записанных строк не кратно 8, больше ничего
	// не делаем, чтобы не каждый раз делать учёт лимита скорости обмена
	// данными с диском
	//
	if ((xlog_rows (_xlog)%8) != 0)
		return _row;

	//
	// Ограничение на скорость обмена данными с диском задано в мегабайтах
	// в секунду, пересчитываем в байты в секунду
	//
	const double io_rate_limit = _xlog->m_iorl*1024.0*1024.0;

	//
	// Поскольку сохранение записей может происходить в синхронном режиме,
	// например при записи снапшота, то вручную обновляем текущее время
	//
	ev_now_update ();

	//
	// Интервал времени, прошедший с начала имеющейся истории расчёта
	// средней скорости чтения/сохранения данных
	//
	double dtime = ev_now () - _xlog->m_bytest[_xlog->m_bytesn - 1];
	//
	// Если прошло слишком мало времени, то ничего не считаем
	//
	if (dtime < BACKEND_MINTIME)
		return _row;

	//
	// Считаем среднюю скорость сохранения данных на диск за весь период
	// истории
	//
	double bps = 0.0;
	{
		size_t bytes = _xlog->m_bytess[0];
		for (int i = 1; i < _xlog->m_bytesn; ++i)
			bytes += _xlog->m_bytess[i];
		bps = bytes/dtime;
	}

	//
	// Если средняя скорость больше заданного ограничения
	//
	if (bps > io_rate_limit)
	{
		//
		// Рассчитываем интервал времени (в секундах), которое нужно
		// подождать, чтобы средняя скорость обмена данными с диском
		// снизилась до заданного значения
		//
		double wtime = dtime*(bps - io_rate_limit)/io_rate_limit;

		//
		// Рассчитанное время ожидания будет зависеть от того, какое
		// количество записей мы пропускаем прежде чем перейти к расчёту
		// ограничений. Для того, чтобы не дёргать функцию слипа со
		// слишком маленьким значением ограничиваем время ожидания снизу
		//
		if (wtime < BACKEND_MINTIME)
			return _row;

		//
		// Если задержка больше одной секунды, то ограничиваем её в одну
		// секунду иначе могут быть ошибки usleep, при которых программа
		// завершится
		//
		if (wtime > 1.0)
			wtime = 1.0;

		//
		// Выдерживаем рассчитанное время
		//
		say_debug ("%s: bps = %0.3f iorl = %0.3f delta = %0.3f sec = %0.3f",
				   __func__, bps, io_rate_limit, dtime, wtime);
		if (xlog_sleep (_xlog, wtime) < 0)
			return NULL;
	}

	//
	// Поскольку в качестве функции задержки может использоваться usleep,
	// то вручную подновляем время
	//
	ev_now_update ();

	//
	// Если период расчёта средней скорости сохранения данных превысил
	// заданное время, то переходим к следующему периоду
	//
	if ((_xlog->m_bytest[0] + 0.2) < ev_now ())
	{
		memmove (_xlog->m_bytess + 1, _xlog->m_bytess, sizeof (_xlog->m_bytess) - sizeof (_xlog->m_bytess[0]));
		memmove (_xlog->m_bytest + 1, _xlog->m_bytest, sizeof (_xlog->m_bytest) - sizeof (_xlog->m_bytest[0]));

		_xlog->m_bytess[0] = 0;
		_xlog->m_bytest[0] = ev_now ();

		_xlog->m_bytesn = MIN (_xlog->m_bytesn + 1, MIN (nelem (_xlog->m_bytess), nelem (_xlog->m_bytest)));
	}

	return _row;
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
	assert (_xlog->m_fd);

	return xf_eof (_xlog->m_fd);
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
 * @brief Следующий @a lsn, который должен быть назначен сохраняемой записи
 */
static u64
xlog_lsn_next (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_lsn > 0);

	//
	// Для снапшота всегда возвращается один и тот же @a lsn, равный @a lsn
	// самого снапшота
	//
	if (_xlog_filetype (_xlog) == g_snap_mark)
		return _xlog->m_lsn;

	//
	// Для журналов возвращается следующий @a lsn по порядку сохранения записей
	// в журнале. При этом когда файл только открыт вызвращается @a lsn файла
	// журнала, так как он должен соответствовать @a lsn первой записи, которая
	// в нём должна быть сохранена. Это получается автоматически, так как
	// изначально @a m_lsn_last равен @a m_lsn - 1, а @a m_wet_rows равен 0
	//
	return _xlog->m_lsn_last + _xlog->m_wet_rows + 1;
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
	assert (_xlog);
	assert (_xlog->m_fd);

	//
	// Если текущий размер дисковой памяти для файла меньше чем текущее смещение
	// плюс 512Кб
	//
	// Системный вызов fallocate блокируется, поэтому данный функционал
	// работает, только в режиме синхронной записи данных на диск
	//
	if (_xlog->m_alloced < (_xlog->m_offset + _reserved))
	{
		//
		// Текущее распределённое место для файла
		//
		off_t old_alloced = _xlog->m_alloced;

		//
		// Вычисляем новое место так, чтобы оно превышало заданный лимит и было
		// кратно 512Кб
		//
		while (_xlog->m_alloced < (_xlog->m_offset + _reserved))
			_xlog->m_alloced += _reserved;

		//
		// Резервируем дополнительное место для файла журнала, но без изменения
		// размера файла
		//
		if (xf_allocate (_xlog->m_fd, FALLOC_FL_KEEP_SIZE, old_alloced, _xlog->m_alloced - old_alloced) < 0)
			say_syserror ("%s: can't prealloc additional disk space %"PRIofft" of %s",
						  __func__, _xlog->m_alloced - old_alloced, _xlog->m_filename);
	}
}

int
xlog_flush (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);

	return xf_flush (_xlog->m_fd);
}

int
xlog_close (XLog* _xlog)
{
	assert (_xlog);

	if (xf_close (_xlog->m_fd) < 0)
		say_syserror ("%s: can't close file '%s'", __func__, xlog_filename (_xlog));
	_xlog->m_fd = nil;

	return 0;
}

id
xlog_free (XLog* _xlog)
{
	if (!_xlog)
		return nil;

	ev_stat_stop (&_xlog->m_stat);

	//
	// Если файл ещё не был закрыт
	//
	if (_xlog->m_fd)
	{
		//
		// Для находившихся в режиме записи файлов пишем завершающий маркер
		//
		if ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE)
			xlog_write_eof_mark (_xlog);

		//
		// Закрываем файл
		//
		xlog_close (_xlog);
	}

	//
	// Зачищаем все захваченные ресурсы
	//
	free (_xlog->m_wet_rows_offset);
	free (_xlog->m_filename);

	return [_xlog free];
}

int
xlog_write_eof_mark (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	const mark_t* eof_mark = [_xlog eof_mark];
	if ((eof_mark->size > 0) && (xf_write (_xlog->m_fd, eof_mark->mark, eof_mark->size, 0.0) != eof_mark->size))
	{
		say_syserror ("%s: can't write eof mark", __func__);
		return -1;
	}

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
	// Копируем текущее имя файла на стек (чтобы не заморачиваться с
	// освобождением памяти)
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
	_xlog->m_inprogress = false;

	//
	// Отрезаем суффикс уже у имени файла, который лежит в описателе журнала
	// (поскольку имена изначально представляют собой копии друг друга, то
	// можно просто вычислить положение, а не искать снова)
	//
	*(_xlog->m_filename + (suffix - filename)) = '\0';

	//
	// Гарантируем, что изменённое имя файла сохранено на диске
	//
	// FIXME: надо ли откатывать переименование при ошибке?
	//
	return xdir_sync (_xlog->m_dir);
}

/**
 * @brief Поиск заданного маркера в файле начиная с текущей позиции
 *
 * Если макер найден, то позиция в файле будет установлена после него и в
 * качестве результата будет возвращано @a true. Если маркер не найден, то
 * позиция в файле будет перемотана в конец файле и в качестве результата
 * будет возвращено @a false.
 *
 * Если @a _seek равен @a true, то ищем маркер по всему остатку файла пока
 * не надём или не пройдём весь файл. Если @a _seek равен @a false, то
 * проверяем наличие макера только начиная с текущей позиции.
 */
static bool
xlog_mark_find (XLog* _xlog, const mark_t* _m, bool _seek, ev_tstamp _timeout)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);
	assert (!(xf_state (_xlog->m_fd)&(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT)));
	assert (_m && (_m->size > 0));

	//
	// Буфер для поиска маркера
	//
	u8 buf[_m->size];

	//
	// Смещение в буфере
	//
	off_t off = 0;

	//
	// Ищем маркер пока не найдём или не упрёмся в проблемы с файлом
	//
	do
	{
		//
		// Грузим очередной блок данных, размером либо в полный маркер, либо
		// догружаем часть после найденной
		//
		// Если упёрлись в конец файла, то перед выходом очищаем флаги
		//
		if (xf_read (_xlog->m_fd, buf + off, _m->size - off, _timeout) != (_m->size - off))
		{
			if (xf_eof (_xlog->m_fd))
				xf_clear (_xlog->m_fd);
			return false;
		}

		//
		// Ищем в рамках загруженых данных полный маркер или его часть
		//
		off = 0;
		for (; (off < _m->size) && (memcmp (buf + off, _m->mark, _m->size - off) != 0); ++off)
		{
			//
			// Если @a _seek равен @a false, то можно не искать маркер, если
			// он не найден с самого начала буфера
			//
			if (!_seek)
				return false;
		}

		//
		// Если найден полный маркер, то завершаем поиск
		//
		if (off == 0)
			return true;

		//
		// Если вообще не нашли ничего похожего на маркер, то грузим полный
		// блок
		//
		if (off == _m->size)
			off = 0;

		//
		// Если нашли часть маркера, то смещаем её в начало буфера
		//
		if (off > 0)
			memmove (buf, buf + off, _m->size - off);
	}
	while (xf_state (_xlog->m_fd) == 0);

	//
	// Здесь мы оказываемся, либо если задан @a _seek равный @a true и макер
	// не найден в начальной позиции, либо в процессе загрузки данных мы
	// упёрлись в конец файла или с ним возникли проблемы. Во всех этих
	// случаях маркер не найден
	//
	return false;
}

struct row_v14*
xlog_fetch_row (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);
	assert (!(xf_state (_xlog->m_fd)&(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT)));

	//
	// Маркер начала записи
	//
	const mark_t* row_mark = [_xlog row_mark];

	//
	// Маркер конца файла
	//
	const mark_t* eof_mark = [_xlog eof_mark];

	//
	// Запоминаем текущую позицию. Начиная с неё при правильном формате файла
	// должен находится либо маркер начала записи (и следующая за ним запись),
	// либо маркер конца файла
	//
	off_t good_offt = xf_tell (_xlog->m_fd);

	//
	// Смещение до найденного маркера начала записи. В идеальном случае должен
	// оказаться равным @a goog_offt
	//
	off_t row_mark_offt = 0;

	//
	// Начинаем поиск начала записи и её загрузку
	//
	for (;;)
	{
		//
		// Если ранее был найден маркер начала записи, но запись прочитать не
		// удалось и конец файла не достигнут, то это значит, что в файле есть
		// какие-то проблемы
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
		// последовательности записей на уровне шарда, однако может быть
		// полезно при попытках вытащить из файла хоть какие-то данные
		//
		if (row_mark_offt > 0)
		{
			if (xf_set (_xlog->m_fd, row_mark_offt + 1) < 0)
				return NULL;
		}

		//
		// Ищем маркер начала записи начиная с текущей позиции
		//
		if ((row_mark->size > 0) && !xlog_mark_find (_xlog, row_mark, true, 0.0))
		{
			if (xf_state (_xlog->m_fd)&(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT))
				return NULL;
			break;
		}

		//
		// Здесь мы успешно нашли маркер начала записи (не факт, что это именно
		// он, может так совпали байты)
		//
		// Запоминаем позицию его начала, чтобы если что-то пойдёт не так, то
		// продолжить поиск следующего маркера с него
		//
		row_mark_offt = xf_tell (_xlog->m_fd) - row_mark->size;

		//
		// Если так оказалось, что маркер начала записи мы нашли не с начала
		// анализируемой части файла (то есть кусок файла почему-то порушен),
		// то выводим предупреждение об этом
		//
		if (good_offt != row_mark_offt)
			say_warn ("%s: skipped %"PRIofft" bytes after %08"PRIofft" offset", __func__,
					  row_mark_offt - good_offt, good_offt);
		say_debug3 ("%s: row mark found at %08"PRIofft, __func__, row_mark_offt);

		//
		// Читаем запись после маркера
		//
		struct row_v14* row = [_xlog read_row];
		//
		// Если прочесть запись не удалось или нить чтения была прервана
		//
		if (!row)
		{
			//
			// Если нить прервана, то больше ничего не проверяем
			//
			if (fiber_is_cancelled (fiber))
				return NULL;

			//
			// Если файл при чтении закончился, то это может означать, что
			// запись в нём сохранена не полностью. Это не ошибка, просто
			// возможно ещё не все данные дописаны, поэтому идём на проверку
			// завершения файла предварительно очистив флаги
			//
			if (xf_eof (_xlog->m_fd))
			{
				xf_clear (_xlog->m_fd);
				break;
			}

			//
			// Если возникли какие-то другие проблемы с файлом, то просто
			// выходим
			//
			if (xf_state (_xlog->m_fd)&(XLOG_STATE_FAIL|XLOG_STATE_TIMEOUT))
				return NULL;

			//
			// Если конец файла не достигнут и никаких проблем с ним так же нет,
			// а запись прочитать не удалось, то это значит, что нарушен формат
			// записи. Предупреждаем об этом и идём на поиск следующего маркера
			// начала записи, может с ним всё получится
			//
			say_warn ("%s: failed to read row", __func__);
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
	// Здесь мы оказываемся, если в процессе чтения так или иначе добрались
	// до конца файла
	//
	off_t eof_offt = xf_tell (_xlog->m_fd);

	//
	// Если размер от начального смещения до конца файла равен размеру маркера
	// конца файла
	//
	if (eof_offt == (good_offt + eof_mark->size))
	{
		//
		// Если данный формат файла не имеет маркера конца, то считаем, что
		// файл нормально прочитан
		//
		if (eof_mark->size == 0)
		{
			xf_toeof (_xlog->m_fd);
			return NULL;
		}

		//
		// Смещаемся в точку начала данного шага анализа файла
		//
		if (xf_set (_xlog->m_fd, good_offt) < 0)
			return NULL;

		//
		// Проверяем, что начиная с данной позиции находится маркер конца
		// файла. Если макер не найден, то возвращаем позицию к началу
		// анализа и выходим. При этом в отличии от поиска маркера записи
		// проверяем только текущую позицию
		//
		if (!xlog_mark_find (_xlog, eof_mark, false, 0.0))
		{
			xf_set (_xlog->m_fd, good_offt);
			return NULL;
		}

		//
		// Найден маркер конца файла. В любом случае записей в нём больше
		// не будет
		//
		xf_toeof (_xlog->m_fd);
		return NULL;
	}

	//
	// Здесь мы оказываемся, если достигнут конец файла, но при этом блок файла
	// от good_offt до его конца не заполнен корректными данными
	//
	// Это абсолютно нормальная ситуация, если в файл ещё не дописано ни одной
	// полной записи с предыдущего чтения и файл не закрыт
	//
	// Восстанавливаем исходное состояние файла и выходим
	//
	if (eof_offt != good_offt)
		xf_set (_xlog->m_fd, good_offt);

	return NULL;
}

void
xlog_follow (XLog* _xlog, follow_cb* _cb, void* _data)
{
	assert (_xlog);

	//
	// Если в качестве обратного вызова задан NULL, то останавливаем слежение за
	// файлом журнала
	//
	if (_cb == NULL)
	{
		ev_stat_stop (&_xlog->m_stat);
		return;
	}

	//
	// Если слежение за статусом файла уже активно, то ничего не делаем
	//
	if (ev_is_active (&_xlog->m_stat))
		return;

	//
	// Устанавливаем запуск заданного обратного вызова на каждое изменение
	// статуса файла
	//
	ev_stat_init (&_xlog->m_stat, _cb, _xlog->m_filename, cfg.wal_rescan_interval);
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
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	assert_row (_row);
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_filetype (_xlog));

	//
	// Не указываем реализации, какую функцию использовать для ожидания,
	// она должна выбрать её сама
	//
	return [_xlog append_row:_row data:_data];
}

const struct row_v14*
xlog_append (XLog* _xlog, u16 _sid, u64 _scn, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	assert (_xlog);

	//
	// Используем под заголовок записи буфер в XLog, так как нам нужно вернуть
	// заголовок на память, которая будет валидна после вызова, а память лишний
	// раз аллочить не хочется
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
static void
xlog_append_successful (XLog* _xlog, size_t _bytes)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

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
	// Запоминаем значение смещения в файле для конца новой неподтверждённой
	// записи
	//
	_xlog->m_wet_rows_offset[_xlog->m_wet_rows] = prev_offt + _bytes;
	//
	// Увеличиваем счётчик неподверждённых записей
	//
	++_xlog->m_wet_rows;
}

u64
xlog_confirm (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (_xlog->m_lsn_last > 0);

	//
	// Если есть неподтверждённые записи
	//
	if (_xlog->m_wet_rows > 0)
	{
		//
		// Сохранённый "хвост" файла
		//
		off_t tail;

		//
		// Пытаемся сбросить добавленные в журнал данные на диск. Если не удалось
		// сбросить всё, то пытаемся обрезать файл по размеру успешно сохранённых
		// записей с выяснением @a lsn последней
		//
		if (xf_flush (_xlog->m_fd) < 0)
		{
			//
			// Предполагаем, что после вызова xlog_slush, xlog_tell возвращает
			// текущее место в файле, до которого данные гарантировано сохранены
			//
			tail = xf_tell (_xlog->m_fd);

			//
			// Смещение до конца гарантированно сохранённых записей
			//
			off_t confirmed_offset = 0;

			//
			// Проверяем какие записи были полностью сохранены
			//
			for (size_t i = 0; i < _xlog->m_wet_rows; ++i)
			{
				//
				// Если нашли запись, которая уже не полностью сохранена
				//
				if (tail < _xlog->m_wet_rows_offset[i])
				{
					say_error ("%s: failed to sync %"PRIu64" rows", __func__,
							   _xlog->m_wet_rows - i);

					//
					// Если на диск всё же была сброшена часть записей, то
					// обрезаем файл по их размеру
					//
					if (confirmed_offset > 0)
					{
						if (xf_set (_xlog->m_fd, confirmed_offset) < 0)
							say_syserror ("%s: set failed", __func__);
						else if (xf_truncate (_xlog->m_fd, confirmed_offset) < 0)
							say_syserror ("%s: truncate failed", __func__);
					}

					break;
				}

				//
				// Если очередная запись находится до точки подтверждения
				//
				confirmed_offset = _xlog->m_wet_rows_offset[i];
				++_xlog->m_lsn_last;
				++_xlog->m_rows;
			}
		}
		//
		// Если все данные успешно сброшены на диск, то просто фиксируем
		// новые значения счётчиков
		//
		else
		{
			tail               = _xlog->m_wet_rows_offset[_xlog->m_wet_rows - 1];
			_xlog->m_lsn_last += _xlog->m_wet_rows;
			_xlog->m_rows     += _xlog->m_wet_rows;
		}

		_xlog->m_offset   = tail;
		_xlog->m_wet_rows = 0;
	}

	//
	// Возвращаем @a lsn последней успешно сохранённой в файле записи
	//
	return _xlog->m_lsn_last;
}
@end

@implementation XLog12
-(u32)
version
{
	return g_version_12;
}

-(struct row_v14*)
read_row
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);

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
	if (xf_read (m_fd, b.ptr, sizeof (struct row_v12), 0.0) != sizeof (struct row_v12))
	{
		if (!xf_eof (m_fd))
			say_error ("%s: row header read error with state:%"PRIu16, __func__, xf_state (m_fd));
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
		say_error ("%s: header crc32c mismatch", __func__);
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v12 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (xf_read (m_fd, _row_v12 (&b)->data, _row_v12 (&b)->len, 0.0) != _row_v12 (&b)->len)
	{
		if (!xf_eof (m_fd))
			say_error ("%s: row data read error with state:%"PRIu16, __func__, xf_state (m_fd));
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
		say_error ("%s: data crc32c mismatch", __func__);
		return NULL;
	}

	//
	// В зависимости от типа файла возвращаем преобразованную версию записи
	//
	say_debug2 ("%s: lsn:%"PRIi64, __func__, _row_v12 (&b)->lsn);
	return xlog_io_rate_limit (self, convert_row_v12_to_v14 (&b, xlog_filetype (self)));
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
	return g_version_14;
}

-(int)
head_write:(const u64*)_scns
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	//
	// Буфер для формирования заголовка
	//
	struct tbuf b = TBUF (NULL, 0, fiber->pool);

	//
	// Формируем базовый заголовок файла
	//
	tbuf_append_lit (&b, _xlog_filetype (self));
	tbuf_append_lit (&b, g_v14);
	tbuf_append_lit (&b, "Created-by: octopus\n");
	if (cfg.log_io_octopus_version > 0)
		tbuf_printf (&b, "Octopus-version: %s\n", octopus_version ());

	//
	// Если задан список состояний шардов
	//
	if (_scns)
	{
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if (_scns[i] != 0)
			{
				if (i == 0)
					tbuf_printf (&b, "SCN: %"PRIu64"\n", _scns[i]);
				else
					tbuf_printf (&b, "SCN-%i: %"PRIu64"\n", i, _scns[i]);
			}
		}
	}

	//
	// Завершающая строка заголовка
	//
	tbuf_append_lit (&b, "\n");

	//
	// Пишем сформированный заголовок в файл
	//
	if (xf_write (m_fd, b.ptr, tbuf_len (&b), 0.0) != tbuf_len (&b))
		return -1;

	//
	// Запоминаем текущее смещение
	//
	// FIXME: надо ли предварительно флушить данные заголовка?
	//
	off_t off = xf_tell (m_fd);
	if (off < 0)
		return -1;

	m_offset = off;
	return 0;
}

-(struct row_v14*)
read_row
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);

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
	if (xf_read (m_fd, b.ptr, sizeof (struct row_v14), 0.0) != sizeof (struct row_v14))
	{
		if (!xf_eof (m_fd))
			say_syserror ("%s: row header read error with state:%"PRIu16, __func__,
						  xf_state (m_fd));
		return NULL;
	}

	//
	// Считаем CRC32 заголовка
	//
	u32 head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));
	//
	// ... и проверяем корректность заголовка
	//
	if (_row_v14 (&b)->head_crc != head_crc)
	{
		say_error ("%s: header crc32c mismatch", __func__);
		return NULL;
	}

	//
	// Резервируем в буфере место под данные записи
	//
	tbuf_append (&b, NULL, _row_v14 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (xf_read (m_fd, _row_v14 (&b)->data, _row_v14 (&b)->len, 0.0) != _row_v14 (&b)->len)
	{
		if (!xf_eof (m_fd))
			say_syserror ("%s: row data read error with state:%"PRIu16, __func__,
						  xf_state (m_fd));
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
		say_error ("%s: data crc32c mismatch", __func__);
		return NULL;
	}

	say_debug2 ("%s: lsn:%"PRIu64" shard:%"PRIu16" scn:%"PRIu64" ssn:%"PRIu64" tag:%s",
				__func__, _row_v14 (&b)->lsn, _row_v14 (&b)->shard_id, _row_v14 (&b)->scn,
				_row_v14 (&b)->ssn, xlog_tag_to_a (_row_v14 (&b)->tag, NULL));
	return xlog_io_rate_limit (self, _row_v14 (&b));
}

-(const struct row_v14*)
append_row:(struct row_v14*)_row data:(const void*)_data
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);
	assert (_row);
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_filetype (self));
	assert (_row->len > 0);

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
	_row->head_crc = crc32c (0, (void*)_row + sizeof (_row->head_crc), sizeof (*_row) - sizeof (_row->head_crc));

	//
	// Размер данных для записи
	//
	ssize_t wsz = row_mark->size + sizeof (*_row) + _row->len;

	//
	// Пишем в файл маркер записи, заголовок записи и пользовательские
	// данные
	//
	{
		struct iovec iov[] =
			{
				{(void*)row_mark->mark, row_mark->size },
				{_row                 , sizeof (*_row) },
				{(void*)_data         , _row->len      }
			};

		if (xf_writev (m_fd, iov, nelem (iov), 0.0) != wsz)
		{
			say_syserror ("%s: row write failed with state:%"PRIu16, __func__, xf_state (m_fd));
			return NULL;
		}
	}

	//
	// Фиксируем добавление в файл новой записи
	//
	xlog_append_successful (self, wsz);

	return xlog_io_rate_limit (self, _row);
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

	//
	// Если с момента завершения предыдущего сброса данных на диск прошло
	// больше 0.1 секунды, то снова сбрасываем данные на диск
	//
	// Данный сброс делается не для гарантии сохранения данных (в отличии от
	// log_io_wlog), так как снапшот может быть сохранён только целиком, а
	// для того, чтобы подсказать операционке, что можно выбросить из памяти
	// часть данных, так как файлы снапшотов могут быть очень большими
	//
	if (row && ((ev_now () - m_flush_ts) > 0.1))
	{
		//
		// Сбрасываем данные на диск (если это не первая запись)
		//
		if ((m_flush_ts > 0.0) && (xlog_flush (self) < 0))
			return NULL;

		//
		// Обновляем время завершения фиксации данных, так как сброс данных
		// на диск может составлять ощутимое время
		//
		ev_now_update ();
		m_flush_ts = ev_now ();
	}

	return row;
}
@end

/**
 * @brief Сравнение двух беззнаковых 64-х битных целых для сортировки с
 *        использованием qsort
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
 *
 * При инициализации имени каталога нужно обязательно делать копию строки,
 * так как здесь может быть указана строка конфигурации, которая при её
 * перезагрузке может быть удалена.
 */
static XDir*
xdir_init (XDir* _xdir, const char* _dirname, Class _xlog_class)
{
	assert (_xdir);
	assert (_dirname);

	[_xdir init];

	_xdir->m_dirname = xstrdup (_dirname);
	_xdir->m_fd      = open (_xdir->m_dirname, O_DIRECTORY|O_RDONLY);
	if (_xdir->m_fd < 0)
		panic_syserror ("%s: can't open directory:'%s'", __func__, _xdir->m_dirname);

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

	int r = fsync (_xdir->m_fd);
	if (r < 0)
		say_syserror ("%s: failed", __func__);
	return r;
}

id
xdir_free (XDir* _xdir)
{
	assert (_xdir);

	close (_xdir->m_fd);
	free (_xdir->m_dirname);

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
	// Распределяем память под имя файла статически, так как нам нужно будет
	// вернуть на него валидный указатель
	//
	// Поскольку далее имя файла будет strdup'иться, то можно не париться с
	// защитой от перезаписи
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
xdir_open_for_read (XDir* _xdir, u16 _mode, double _iorl, u64 _lsn, u64* _scns)
{
	assert (_xdir);

	//
	// Если @a _lsn не определён, то ничего не открываем. Это может быть, если
	// в каталоге ничего нет
	//
	if (_lsn == 0)
		return nil;

	return xlog_open_for_read (_xdir, _mode, _iorl, xdir_format_filename (_xdir, _lsn), _scns);
}

XLog*
xdir_open_for_write (XDir* _xdir, u16 _mode, double _iorl, u64 _lsn, const u64* _scns)
{
	assert (_xdir && (_lsn > 0));
	assert ((_mode&XLOG_OPEN_MASK) == 0);

	//
	// Объявляем здесь, чтобы нормально обработать ошибки
	//
	XFile* fd   = NULL;
	XLog*  xlog = NULL;

	//
	// Финальное имя файлп
	//
	const char* filename = xdir_format_filename (_xdir, _lsn);

	//
	// Если перезапись файлов снапшотов (!!!) не разрешена и при этом файл уже
	// существует, то выходим по ошибке
	//
	if (((xdir_filetype (_xdir) != TAG_SNAP) || (g_allow_snap_overwrite == 0)) && (access (filename, F_OK) == 0))
	{
		errno = EEXIST;
		say_error ("%s: failed to create '%s': file already exists", __func__, filename);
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
	fd = xf_open (filename, _mode|XLOG_OPEN_WRITE);
	if (!fd)
	{
		say_syserror ("%s: open of %s for writing failed", __func__, filename);
		goto error;
	}

	//
	// Создаём описатель файла журнала, тип которого задан в описателе каталога
	//
	// Для снапшотов отключаем режим сохранения черновых записей с последующим
	// подтверждением успешно сброшенных на диск. Снапшот может быть сохранён
	// только целиком
	//
	xlog = xlog_init ([_xdir->m_xlog_class alloc], _xdir, fd, _iorl, filename,
					  _xdir_filetype (_xdir), _lsn, true,
					  (_xdir_filetype (_xdir) == g_snap_mark));

	//
	// Если всё ок, то сбрасываем локальные переменные, чтобы они не
	// освобождались на следующей ошибке, так как здесь они уже привязаны
	// к xlog
	//
	fd = NULL;

	if ([xlog head_write:_scns] < 0)
	{
		say_syserror ("%s: failed to write header", __func__);
		goto error;
	}

	return xlog;

error:
	xf_close (fd);
	xlog_free (xlog);

	return NULL;
}

/**
 * @brief Просканировать каталог файлов снапшотов/журналов для сбора массива
 *        @a lsn, которые в нём есть
 *
 * Журнал разбит на множество файлов журнала, каждый из которых именуется
 * @a lsn с которого начинаются записи в этом журнале. Для того, чтобы всё
 * это работало, нужно чтобы @lsn записей, сохраняемых в этом журнале,
 * нумеровались с помощью монотонно возрастающей последовательности.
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
	// Сканируем каталог выбирая из него все файлы и преобразуя их имена в
	// значения @a lsn
	//
	errno = 0;
	struct dirent* dent = NULL;
	while ((dent = readdir (dh)))
	{
		//
		// Каталоги . и .. пропускаем
		//
		if ((strcmp (dent->d_name, ".") == 0) || (strcmp (dent->d_name, "..") == 0))
			continue;

		//
		// Пытаемся выделить lsn из имени файла
		//
		char* psuffix = dent->d_name;
		u64 lsn = strtoull (dent->d_name, &psuffix, 10);

		//
		// Проверяем, что это нужный файл (по расширению файлов в каталоге и
		// без .inprogress)
		//
		if ((dent->d_name == psuffix) || (strcmp (psuffix, _xdir->m_suffix) != 0))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Проверяем валидность значения @a lsn
		//
		if ((lsn == 0) || (lsn == UINT64_MAX))
		{
			say_warn ("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		//
		// Запоминаем извлечённый из имени файла @a lsn
		//
		lsns[count++] = lsn;

		//
		// Если достигли конца ранее распределённого под результат массива, то
		// перераспределяем его с увеличением размера в два раза от текущего
		//
		if (count == size)
		{
			lsns = prealloc (fiber->pool, lsns, sizeof (u64)*size, sizeof (u64)*size*2);
			if (!lsns)
			{
				say_error ("%s: can't allocate %"PRIu64"Kb memory block", __func__,
						   sizeof (u64)*size/1024);
				closedir (dh);
				return 0;
			}

			size = size*2;
		}
	}

	//
	// Закрываем каталог
	//
	closedir (dh);

	//
	// Сортируем массив @a lsn по возрастанию значений и возвращаем успешный
	// результат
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

u64
xdir_find_with_lsn (XDir* _xdir, u64 _lsn)
{
	assert (_xdir);

	//
	// Загружаем отсортированный список @a lsn для всех файлов в каталоге
	// журналов
	//
	u64* lsns;
	size_t count = xdir_scan (_xdir, &lsns);

	//
	// Если файлов в каталоге нет
	//
	if (count == 0)
		return 0;

	//
	// Сразу проверяем крайний случай, когда заданный @a lsn меньше наименьшего
	// @a lsn в каталоге
	//
	if (_lsn < *lsns)
	{
		say_warn ("%s: requested lsn:%"PRIu64" is missing", __func__, _lsn);
		return 0;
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
	return *lsns;
}

XLog*
xdir_find_with_scns (XDir* _xdir, u16 _mode, double _iorl, u64 _lsn, const u64* _scns)
{
	assert (_xdir);
	assert (_scns);

	//
	// Загружаем отсортированный список @a lsn для всех файлов в заданном
	// каталоге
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
	// Список @a scn шардов из заголовка файла. Здесь список можно не
	// инициализировать, всё равно будет полностью перезаписываться при
	// открытии каждого файла журнала
	//
	// Паллочим, чтобы уменьшить нагрузку на стек. Следует следить, чтобы
	// в процессе работы данной фукции прямо или косвенно не вызывался
	// fiber_gc. Если это будет необходимо, то можно будет распределить
	// данную память на стеке. Сейчас это 32КБайта, в принципе не так уж
	// много
	//
	u64* scns = palloc (fiber->pool, sizeof (u64)*MAX_SHARDS);

	//
	// Пока в каталоге ещё есть непросмотренные файлы
	//
	while (count > 0)
	{
		//
		// Если ограничение на @a lsn не задано или файл удовлетворяет заданному
		// ограничению
		//
		if ((_lsn == 0) || (*lsns <= _lsn))
		{
			//
			// Открываем файл журнала, на который указывает @a lsn и загружаем
			// из его заголовка данные по @a scn шардов
			//
			XLog* xlog = xdir_open_for_read (_xdir, _mode, _iorl, *lsns, scns);
			if (!xlog)
			{
				say_error ("%s: can't open xlog with lsn:%"PRIu64" in '%s'", __func__, *lsns, xdir_dirname (_xdir));
				return nil;
			}

			//
			// Проверяем условия по всем шардам
			//
			u16 i = 0;
			for (; i < MAX_SHARDS; ++i)
			{
				//
				// Если в качестве @a _scns[i] задано @a UINT64_MAX, то нам данный
				// файл подходит в любом случае, так как записи данного шарда
				// вызывающей процедуре в принципе не интересны
				//
				if (_scns[i] < UINT64_MAX)
				{
					//
					// Если заданый @a _scns[i] шарда определён
					//
					if (_scns[i] > 0)
					{
						//
						// Если у нас ещё остались в каталоге файлы журнала кроме
						// данного
						//
						if (count > 1)
						{
							//
							// То данный файл журнала нам НЕ подходит если
							// заданный @a scn меньше или равен @a scn из его
							// заголовка так как если он меньше, то в предыдущих
							// файлах журнала должны быть нужные нам записи, а
							// если они равны, то в предыдущих файлах журнала
							// могут(!) быть нужные нам записи
							//
							if (_scns[i] <= scns[i])
								break;
						}
						//
						// Если это последний файл журнала и перед ним больше
						// файлов нет
						//
						else
						{
							//
							// То данный файл журнала нам НЕ подходит только если
							// заданный @a scn строго меньше @a scn из его заголовка
							// так как в этом случае в предыдущих файлах журнала
							// должны быть нужные нам записи а так как таких файлов
							// нет, то журнал порушен
							//
							// В случае равенства @a scn полагаем, что раз файлов
							// больше нет, то и записей с таким @a scn больше нет.
							// Это особый случай, когда octopus запустился только
							// со снапшота и создал новый файл журнала, в который
							// скинул текущие @a scn шардов. Если здесь блокировать
							// загрузку журналов с равными @a scn, то с такого
							// журнала octopus никогда не запустится
							//
							if (_scns[i] < scns[i])
								break;
						}
					}
					//
					// Если заданный @a _scns[i] шарда не определён
					//
					else
					{
						//
						// Нам подходят только файлы, в которых для данного шарда
						// @a scn так же не определён
						//
						if (scns[i] > 0)
							break;
					}
				}
			}

			//
			// Если мы НЕ нашли шард, который НЕ удовлетворял бы заданным
			// условиям, то этот файл нам и нужен
			//
			if (i == MAX_SHARDS)
				return xlog;

			//
			// Закрываем не подошедший файл
			//
			xlog_free (xlog);
		}

		//
		// Переходим к предыдущему файлу журнала
		//
		--lsns;
		--count;
	}

	say_warn ("%s: requested scns are missing", __func__);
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

static const char* g_module_depend_on[] = {"?onlineconf", NULL};
static struct tnt_module g_xlog_module =
{
	.depend_on = g_module_depend_on,
};

register_module (g_xlog_module)
register_source ()
