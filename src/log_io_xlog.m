/**
 * @file
 * @brief Модуль работы с файлами и каталогами журналов и снапшотов
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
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
#include <linux/falloc.h>

#include <third_party/crc32.h>

#include <util.h>
#include <fiber.h>
#include <palloc.h>
#include <say.h>
#include <vbuf.h>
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
 * @brief Преобразование маркера в тип
 */
static u16
xlog_mark2type (const char* _mark)
{
	if (strcmp (_mark, g_snap_mark) == 0)
		return TAG_TYPE_SNAP;

	if (strcmp (_mark, g_xlog_mark) == 0)
		return TAG_TYPE_XLOG;

	return TAG_TYPE_INVALID;
}

/**
 * @brief Преобразование типа в маркер
 */
static const char*
xlog_type2mark (u16 _type)
{
	if (_type == TAG_TYPE_SNAP)
		return g_snap_mark;

	if (_type == TAG_TYPE_XLOG)
		return g_xlog_mark;

	return "UNKNOWN";
}

/**
 * @brief Гарантировать, что тэг журнала/снапшота соответствует версии 14
 *
 * @param[in] _tag тэг записи из журнала/снапшота любой версии
 * @param[in] _type тип записи, соответствущий источнику (TAG_TYPE_SNAP для
 *                  снапшотов и TAG_XLOG для журналов)
 */
static u16
fix_tag (u16 _tag, u16 _type)
{
	assert ((_type == TAG_TYPE_SNAP) || (_type == TAG_TYPE_XLOG));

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
			if (_type != TAG_TYPE_SNAP)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_TYPE_SNAP;

		//
		// Тэги, которые могут появляться только в журналах
		//
		case nop:
		case xlog_data:
		case run_crc:
		case shard_alter:
		case shard_vote:
			if (_type != TAG_TYPE_XLOG)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|TAG_TYPE_XLOG;

		//
		// Тэги, которые могут быть только управляющими командами
		//
		case shard_state:
		case wlog_cut:
		case wlog_scn:
			return tag|TAG_TYPE_SYS;

		//
		// Универсальные тэги для снашотов и журналов
		//
		case shard_create:
		case tlv:
		default:
			if (_type == TAG_TYPE_SYS)
				panic ("%s: mismatch tag type 0x%"PRIx16" and tag %"PRIu16, __func__, _type, tag);
			return tag|_type;
	}

	assert (false);
	return 0;
}

struct row_v14*
convert_row_v12_to_v14 (struct vbuf* _b, u16 _type)
{
	assert ((_type == TAG_TYPE_SNAP) || (_type == TAG_TYPE_XLOG));

	//
	// Читаем запись версии 12
	//
	struct row_v12* v12 = vbuf_read_bytes (_b, sizeof (struct row_v12) + _row_v12 (_b)->len);

	//
	// Буфер под новую версию записи
	//
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);

	//
	// Сразу резервируем место под сконвертированную запись, чтобы избежать
	// перераспределения и перерасхода памяти в большинстве случаев (но не
	// во всех!)
	//
	if (_type == TAG_TYPE_SNAP)
		vbuf_ensure (&b, sizeof (struct row_v14) + v12->len + 1);
	else
		vbuf_ensure (&b, sizeof (struct row_v14) + 2*sizeof (u64)/*prev_term, term*/ + v12->len + 1);

	//
	// Добавляем заголовок записи в буфер
	//
	vbuf_append (&b, NULL, sizeof (struct row_v14));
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
			case snap_initial|TAG_TYPE_SNAP:
			case snap_final|TAG_TYPE_SNAP:
			case wlog_cut|TAG_TYPE_SYS:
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
			case snap_initial|TAG_TYPE_SNAP:
			case snap_final|TAG_TYPE_SNAP:
				v14->scn = v14->ssn = 0;
				break;

			default:
				//
				// Заполняем поля @a ssn и @a scn
				//
				// Поскольку версия 12 поддерживала только режим синхронизации
				// POR, то все записи делаем самоподтверждаемыми
				//
				// Для снапшота ssn будет в дальнейшем перенумерован, так что
				// здесь не заморачиваемся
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
		case shard_create|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_XLOG:
			break;

		default:
			if (_type == TAG_TYPE_XLOG)
			{
				vbuf_write_u64 (&b, 1); // prev_term = 1
				vbuf_write_u64 (&b, 1); // term = 1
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
		case snap_initial|TAG_TYPE_SNAP:
			vbuf_write_u8 (&b, 1); // version = 1
			break;

		//
		// Для финальной записи снапшота данные исходной записи игнорируем
		//
		case snap_final|TAG_TYPE_SNAP:
			vbuf_append (&b, &NO_DATA, sizeof (NO_DATA));
			break;

		//
		// Преобразование ShardOp из версии 0 в версию 1 для тэгов
		// shard_create/shard_alter
		//
		case shard_create|TAG_TYPE_SNAP:
		case shard_create|TAG_TYPE_XLOG:
		case shard_alter|TAG_TYPE_XLOG:
		{
			//
			// Исходная конфигурация
			//
			struct shard_op_v12* sop_v12 = (struct shard_op_v12*)v12->data;

			//
			// Пишем в буфер заголовок новой конфигурации и заполяем его
			//
			vbuf_append (&b, NULL, sizeof (struct ShardOp));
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
			vbuf_write_u8cstring (&b, sop_v12->mod_name);

			//
			// Число инстансов в конфигурации шарда
			//
			u8 n = 0;
			for (; (n < nelem (sop_v12->peer)) && (*sop_v12->peer[n] != '\0'); ++n)
				;
			vbuf_write_u8 (&b, n);

			//
			// Имена инстансов
			//
			for (u8 i = 0; i < n; ++i)
				vbuf_write_u8cstring (&b, sop_v12->peer[i]);

			//
			// Длина блока данных переменной длины в конфигурации
			//
			((struct ShardOp*)_row_v14 (&b)->data)->data_len =
					vbuf_len (&b) - sizeof (struct row_v14) - sizeof (struct ShardOp);
			break;
		}

		//
		// Для финальной записи шарда данные исходной записи игнорируем
		//
		case shard_final|TAG_TYPE_SNAP:
			vbuf_append (&b, &NO_DATA, sizeof (NO_DATA));
			break;

		//
		// В остальных случаях переписываем данные как есть
		//
		default:
			vbuf_append (&b, v12->data, v12->len);
			break;
	}

	//
	// Вычисляем размер записи по итоговому размеру буфера
	//
	_row_v14 (&b)->len = vbuf_len (&b) - sizeof (struct row_v14);

	//
	// Считаем контрольную сумму данных
	//
	_row_v14 (&b)->data_crc = crc32c (0, _row_v14 (&b)->data, _row_v14 (&b)->len);

	//
	// Считаем контрольную сумму заголовка записи (вместе с контрольной суммой
	// данных)
	//
	_row_v14 (&b)->head_crc = crc32c (0, b.ptr + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));

	return _row_v14 (&b);
}

/**
 * @name Флаги открытие файла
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
		 * @brief При предыдущем чтении был найден маркер конца файла
		 *
		 * Это признак именно нахождения маркера, а не просто отсутствия
		 * данных в файле. Файл может не иметь новых данных и без маркера
		 * он считается не закончившимся. Данный признак нужен, чтобы
		 * понимать нужно ли ождать появления новых данных в этом файле
		 * или можно переходить к следующему.
		 */
		bool m_meof;

		/**
		 * @brief Лимит на скорость обмена данными с диском при работе
		 *        с данным файлом
		 */
		double m_iorl;

		/**
		 * @brief Имя файла
		 */
		char* m_filename;

		/**
		 * @brief Тип файла (снапшот/лог)
		 */
		u16 m_type;

		/**
		 * @brief @a lsn журнала на момент создания данного файла
		 */
		u64 m_lsn;

		/**
		 * @brief @a lsn последней записи, которая сохранена в файле или
		 *        прочитана из него
		 */
		u64 m_lsn_last;

		/**
		 * @brief Имеет ли имя файла дополнительный суффикс
		 */
		const char* m_suffix;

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
		int m_rows;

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
		int m_wet_rows;

		/**
		 * @brief Буфер, в котором хранятся смещения от начала файла до конца
		 *        каждой из неподтверждённых записей
		 */
		off_t* m_wet_rows_offset;

		/**
		 * @brief Размер буфера для хранения смещений неподтверждённых записей
		 */
		int m_wet_rows_offset_size;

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
	 * @param[in] _wstate буфер для сохранения данных из заголовка. Если NULL, то
	 *                    просто проверить и пропустить заголовок
	 */
	-(int) head_read:(struct wlog_state*)_wstate;

	/**
	 * @brief Записать заголовок файла
	 */
	-(int) head_write:(const struct wlog_state*)_wstate;

	/**
	 * @brief Прочитать следующую запись из файла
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
		u64 m_snap_ssn;
	}

	-(XLog*) init;
	-(struct row_v14*) read_row;
@end

/**
 * @brief Реализация загрузки/записи журнала версии 14
 */
@interface XLog14 : XLog
	-(u32) version;
	-(int) head_write:(const struct wlog_state*)_wstate;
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
		ev_tstamp m_ts_sync;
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
		u16 m_type;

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
head_read:(struct wlog_state*)_wstate
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);

	static const char created_by[] = "Created-by:";
	static const char octopus_vr[] = "Octopus-version:";

	//
	// ВНИМАНИЕ!!! Буфер должен быть достаточной длины, чтобы вместить все
	//             заголовки, самый длинный из которых Octopus-version,
	//             в котором перечислены все вкомпилированные модули,
	//             которые собираются из отдельных веток вместе с их
	//             версиями, генерируемыми из данных репозитория
	//
	char buf[PATH_MAX];
	u16 sid;
	u64 scn;

	//
	// Гарантируем известное начальное состояние
	//
	if (_wstate)
		memset (_wstate, 0, sizeof (*_wstate));

	//
	// Построчно сканируем заголовок файла журнала
	//
	for (;;)
	{
		//
		// Загружаем новую строку из файла в буфер
		//
		if (!xf_gets (m_fd, buf, sizeof (buf), 0.0))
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
		// Пытаемся загрузить из строки scn для нулевого шарда
		//
		if (sscanf (buf, "SCN: %"PRIu64, &scn) == 1)
		{
			if (_wstate)
				_wstate->scn[0] = scn;
		}
		//
		// Пытаемся загрузить из строки scn для ненулевого шарда
		//
		else if (sscanf (buf, "SCN-%hu: %"PRIu64, &sid, &scn) == 2)
		{
			if (sid >= MAX_SHARDS)
			{
				say_error ("%s: sid:%"PRIu16" out of range [0, %i]", __func__, sid, MAX_SHARDS - 1);
				continue;
			}

			if (_wstate)
				_wstate->scn[sid] = scn;
		}
		//
		// Непонятная строка заголовка
		//
		else
		{
			say_error ("%s: unknown header record '%s' of file '%s'", __func__, buf, xlog_filename (self));
		}
	}

	return 0;
}

-(int)
head_write:(const struct wlog_state*)_wstate
{
	(void)_wstate;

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
 */
static XLog*
xlog_init (XLog* _xlog, XDir* _xdir, XFile* _fd, double _iorl, const char* _filename,
		   u16 _type, u64 _lsn, const char* _suffix, bool _no_wet)
{
	assert (_xlog && _fd && _filename);
	assert ((_type == TAG_TYPE_SNAP) || (_type == TAG_TYPE_XLOG));
	assert (!_xdir || (_type == xdir_type (_xdir)));
	assert (!_xlog->m_dir || (_xlog->m_dir == _xdir));
	assert (!_xlog->m_fd || (_xlog->m_fd == _fd));
	assert (_xlog->m_filename || _filename);
	assert ((_xlog->m_lsn == 0) || (_xlog->m_lsn == _lsn));
	assert (_lsn > 0);

	[_xlog init];

	_xlog->m_dir  = _xdir;
	_xlog->m_fd   = _fd;
	_xlog->m_meof = false;
	_xlog->m_iorl = _iorl;
	if (!_xlog->m_filename)
		_xlog->m_filename = xstrdup (_filename);
	_xlog->m_type     = _type;
	_xlog->m_lsn      = _lsn;
	_xlog->m_lsn_last = _lsn;
	_xlog->m_suffix   = _suffix;

	//
	// Начальное смещение до конца успешно записанных данных изначально
	// равно смещению после записанного заголовка
	//
	_xlog->m_offset = 0;
	_xlog->m_offset = xf_tell (_xlog->m_fd);
	//
	// Считаем, что при открытии файла у нас нет преаллоцированного места
	// на диске, что заставит при записи первым же вызовом xlog_prealloc
	// зарезервировать 1 Мб
	//
	_xlog->m_alloced = 0;

	_xlog->m_rows                 = 0;
	_xlog->m_no_wet               = _no_wet;
	_xlog->m_wet_rows             = 0;
	_xlog->m_wet_rows_offset      = NULL;
	_xlog->m_wet_rows_offset_size = 0;

	return _xlog;
}

XLog*
xlog_open_for_read (XDir* _xdir, u16 _mode, double _iorl, const char* _filename,
					struct wlog_state* _wstate)
{
	assert (_filename);
	assert ((_mode&XLOG_OPEN_MASK) == 0);

	//
	// Преобразуем имя файла в lsn
	//
	u64 lsn = 0;
	{
		const char* s = strrchr (_filename, '/');
		s = s ? (s + 1) : _filename;
		lsn = strtoull (s, NULL, 10);
	}

	//
	// Если lsn определить не удалось, то файл не открываем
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
	// Сообщение об ошибке не выводим, оставляем это вызывающей процедуре, так
	// как здесь не ясно ошибка это или нет (например при ожидании появления
	// нового файла лога в каталоге мы периодически можем пытаться открыть
	// файл с определённым lsn и его отсутствие в данном случае ошибкой не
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
	if (!xf_gets (fd, ftype, sizeof (ftype), 0.0) || !xf_gets (fd, ver, sizeof (ver), 0.0))
	{
		if (xf_state (fd) != 0)
		{
			if (xf_eof (fd))
				say_error ("%s: unexpected EOF reading '%s'", __func__, _filename);
			else
				say_syserror ("%s: can't read header of '%s' with state:%"PRIu16,
							  __func__, _filename, xf_state (fd));
		}

		goto error;
	}

	//
	// Проверяем тип файла
	//
	u16 type = xlog_mark2type (ftype);
	if (type == TAG_TYPE_INVALID)
	{
		say_error ("%s: unknown file type:%s", __func__, ftype);
		goto error;
	}

	//
	// Сверяем тип файла и тип каталога, в котором он хранится
	//
	if (_xdir && (type != xdir_type (_xdir)))
	{
		say_error ("%s: type of file %s mismatch directory type (%s != %s)", __func__,
				   _filename, xlog_type2mark (type), xlog_type2mark (xdir_type (_xdir)));
		goto error;
	}

	//
	// Создаём класс для работы с файлом соответствующей версии и типа
	//
	XLog* xlog = nil;
	if ((type == TAG_TYPE_SNAP) && (strcmp (ver, g_v14) == 0))
		xlog = [[XSnap14 alloc] init];
	else if ((type == TAG_TYPE_XLOG) && (strcmp (ver, g_v14) == 0))
		xlog = [[XLog14 alloc] init];
	else if ((type == TAG_TYPE_SNAP) && (strcmp (ver, g_v12) == 0))
		xlog = [[XSnap12 alloc] init];
	else if ((type == TAG_TYPE_XLOG) && (strcmp (ver, g_v12) == 0))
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
	// Учитываем, что для файлов лога lsn состояния журнала на момент создания
	// файла на единицу меньше lsn, извлечённого из его имени
	//
	if (type == TAG_TYPE_XLOG)
		--lsn;

	//
	// Инициализируем файл
	//
	xlog_init (xlog, _xdir, fd, _iorl, _filename, type, lsn, NULL, false);

	//
	// Читаем заголовок
	//
	if ([xlog head_read:_wstate] < 0)
	{
		if (xf_state (xlog->m_fd) != 0)
		{
			if (xf_eof (xlog->m_fd))
				say_error ("%s: unexpected EOF reading %s", __func__, _filename);
			else
				say_syserror ("%s: can't read header of %s", __func__, _filename);
		}

		//
		// Аккуратно чистим при ошибке. Дескриптор сам закроет файл, так что
		// переходить к error: не нужно
		//
		xlog_free (xlog);
		return nil;
	}

	//
	// Сохраняем lsn журнала на момент создания открытого файла
	//
	if (_wstate)
		_wstate->lsn = lsn;
	return xlog;

error:
	xf_close (fd);
	return nil;
}

XLog*
xlog_reopen_for_read (XLog* _xlog, struct wlog_state* _wstate)
{
	assert (_xlog && _xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_READ);

	//
	// Перематываем файл в самое начало
	//
	xf_set (_xlog->m_fd, 0);

	//
	// Пропускаем тип и версию файла. С предыдущего раза ничего не
	// должно было поменяться
	//
	char ftype[32];
	char ver[32];
	if (!xf_gets (_xlog->m_fd, ftype, sizeof (ftype), 0.0) ||
		!xf_gets (_xlog->m_fd, ver, sizeof (ver), 0.0))
	{
		if (xf_state (_xlog->m_fd) != 0)
		{
			if (xf_eof (_xlog->m_fd))
				say_error ("%s: unexpected EOF reading '%s'", __func__, _xlog->m_filename);
			else
				say_syserror ("%s: can't read header of '%s' with state:%"PRIu16,
							  __func__, _xlog->m_filename, xf_state (_xlog->m_fd));
		}

		//
		// Чистим при ошибке
		//
		xlog_free (_xlog);
		return nil;
	}

	//
	// Повторно инициализируем файл теми же значениями, чтобы сбросить в
	// начальное состояние все внутренние переменные
	//
	xlog_init (_xlog, _xlog->m_dir, _xlog->m_fd, _xlog->m_iorl, _xlog->m_filename,
			   _xlog->m_type, _xlog->m_lsn, _xlog->m_suffix, _xlog->m_no_wet);

	//
	// Снова читаем заголовок
	//
	if ([_xlog head_read:_wstate] < 0)
	{
		if (xf_state (_xlog->m_fd) != 0)
		{
			if (xf_eof (_xlog->m_fd))
				say_error ("%s: unexpected EOF reading %s", __func__, _xlog->m_filename);
			else
				say_syserror ("%s: can't read header of %s", __func__, _xlog->m_filename);
		}

		//
		// Чистим при ошибке
		//
		xlog_free (_xlog);
		return nil;
	}

	if (_wstate)
		_wstate->lsn = _xlog->m_lsn;
	return _xlog;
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
	assert (_xlog->m_fd);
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
		_xlog->m_bytest[0] = xf_now (_xlog->m_fd);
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
	// Интервал времени, прошедший с начала имеющейся истории расчёта
	// средней скорости чтения/сохранения данных. Поскольку запись/чтение
	// могут выполняться синхронно, то используем ev_time
	//
	double dtime = xf_now (_xlog->m_fd) - _xlog->m_bytest[_xlog->m_bytesn - 1];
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
	// Ограничение на скорость обмена данными с диском задано в мегабайтах
	// в секунду, пересчитываем в байты в секунду
	//
	const double io_rate_limit = _xlog->m_iorl*1024.0*1024.0;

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
	// Поскольку чтение/запись могут выполняться синхронно, то используем
	// ev_time
	//
	ev_tstamp now = xf_now (_xlog->m_fd);

	//
	// Если период расчёта средней скорости сохранения данных превысил
	// 0.2 секунды, то переходим к следующему периоду
	//
	if ((_xlog->m_bytest[0] + 0.2) < now)
	{
		memmove (_xlog->m_bytess + 1, _xlog->m_bytess, sizeof (_xlog->m_bytess) - sizeof (_xlog->m_bytess[0]));
		memmove (_xlog->m_bytest + 1, _xlog->m_bytest, sizeof (_xlog->m_bytest) - sizeof (_xlog->m_bytest[0]));

		_xlog->m_bytess[0] = 0;
		_xlog->m_bytest[0] = now;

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
xlog_type (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_type;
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

	return _xlog->m_meof;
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
	assert (_xlog->m_lsn_last > 0);

	//
	// Для снапшота всегда возвращается один и тот же lsn, равный lsn самого
	// снапшота
	//
	if (xlog_type (_xlog) == TAG_TYPE_SNAP)
		return _xlog->m_lsn_last;

	//
	// Для файлов логов возвращается lsn для следующей за сохранённой в логе
	// записи
	//
	return _xlog->m_lsn_last + _xlog->m_wet_rows + 1;
}

int
xlog_rows (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_rows + _xlog->m_wet_rows;
}

int
xlog_wet_rows (XLog* _xlog)
{
	assert (_xlog);

	return _xlog->m_wet_rows;
}

bool
xlog_inprogress (XLog* _xlog)
{
	assert (_xlog);

	return !!_xlog->m_suffix;
}

void
xlog_prealloc (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	//
	// Если осталось зарезервированной памяти для файла меньше, чем текущий
	// размер записанных данных + защитный блок в размере 512КБайт
	//
	if (_xlog->m_alloced < (_xlog->m_offset + 512*1024))
	{
		//
		// Текущее распределённое место для файла
		//
		off_t old_alloced = _xlog->m_alloced;

		//
		// Вычисляем новое место так, чтобы оно превышало заданное и
		// было кратно 1Мбайту
		//
		while (_xlog->m_alloced < (_xlog->m_offset + 512*1024))
			_xlog->m_alloced += 1*1024*1024;

		//
		// Резервируем дополнительное место для файла журнала, но без изменения
		// размера файла
		//
		if (old_alloced < _xlog->m_alloced)
		{
#ifdef FALLOC_FL_KEEP_SIZE
			if (xf_allocate (_xlog->m_fd, FALLOC_FL_KEEP_SIZE, old_alloced, _xlog->m_alloced - old_alloced) < 0)
				say_syserror ("%s: can't prealloc additional disk space %"PRIofft" of %s",
							  __func__, _xlog->m_alloced - old_alloced, _xlog->m_filename);
#else
#error "FALLOC_FL_KEEP_SIZE is not defined"
#endif
		}
	}
}

bool
xlog_fatal (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);

	return xf_fatal (_xlog->m_fd);
}

int
xlog_sync (XLog* _xlog)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	return xf_flush (_xlog->m_fd, true);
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
	if (!_xlog->m_suffix)
		return 0;

	//
	// Копируем текущее имя файла во временный пул, чтобы в случае ошибки
	// не возиться с явным освобождением памяти. Стек не используем, так
	// как нельзя гарантировать, что имя файла, которое может достигать
	// PATH_MAX, не переполнит относительно небольшой стек fiber
	//
	char* filename = palloc (fiber->pool, strlen (_xlog->m_filename) + 1);
	strcpy (filename, _xlog->m_filename);

	//
	// Ищем правую точку в имени файла, после которой должен следовать
	// обязательный суффикс
	//
	char* suffix = strrchr (filename, '.');
	assert (strcmp (suffix, _xlog->m_suffix) == 0);
	//
	// Отрезаем суффикс
	//
	*suffix = '\0';

	//
	// Переименовываем файл
	//
	if (rename (_xlog->m_filename, filename) != 0)
	{
		say_syserror ("%s: can't rename '%s' to '%s'", __func__, _xlog->m_filename,
					  filename);
		return -1;
	}

	//
	// Файл журнала больше не временный
	//
	_xlog->m_suffix = NULL;

	//
	// Отрезаем суффикс уже у имени файла, который лежит в описателе журнала
	// (поскольку имена изначально представляют собой копии друг друга, то
	// можно просто вычислить положение, а не искать снова)
	//
	*(_xlog->m_filename + (suffix - filename)) = '\0';

	//
	// Гарантируем, что изменённое имя файла сохранено на диске
	//
	return xdir_sync (_xlog->m_dir);
}

/**
 * @brief Поиск заданного маркера в файле начиная с текущей позиции
 *
 * Если макер найден, то позиция в файле будет установлена после него и в
 * качестве результата будет возвращано @a true. Если маркер не найден, то
 * позиция в файле будет перемотана в конец файла и в качестве результата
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
	// Если был найден маркер конца файла, то больше ничего не читаем
	// сколько бы вызовов не было
	//
	if (_xlog->m_meof)
		return NULL;

	//
	// Маркер начала записи
	//
	const mark_t* row_mark = [_xlog row_mark];
	assert (row_mark && (row_mark->size > 0));

	//
	// Маркер конца файла
	//
	const mark_t* eof_mark = [_xlog eof_mark];
	assert (eof_mark && (eof_mark->size > 0));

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
		if (!xlog_mark_find (_xlog, row_mark, true, 0.0))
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
		// Если прочесть запись не удалось или fiber чтения был прерван
		//
		if (!row)
		{
			//
			// Если fiber прерван, то больше ничего не проверяем и возвращаем
			// указатель на место последней успешно прочитанной записи
			//
			if (fiber_is_cancelled (fiber))
			{
				xf_set (_xlog->m_fd, good_offt);
				return NULL;
			}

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
	// Если размер от смещения, с которого мы начали чтение и до конца файла
	// равен размеру маркера конца файла
	//
	if (eof_offt == (good_offt + eof_mark->size))
	{
		//
		// Смещаемся в точку начала данного шага анализа файла
		//
		if (xf_set (_xlog->m_fd, good_offt) < 0)
			return NULL;

		//
		// Проверяем, что начиная с данной позиции находится маркер конца
		// файла. Если макер не найден, то в любом случае в данном файле
		// записей больше не будет
		//
		if (xlog_mark_find (_xlog, eof_mark, false, 0.0))
		{
			_xlog->m_meof = true;
			return NULL;
		}
	}

	//
	// Здесь мы оказываемся, если достигнут конец файла, но при этом блок файла
	// от good_offt до его конца не заполнен понятными данными
	//
	// Это абсолютно нормальная ситуация, если в файл ещё не дописано ни одной
	// полной записи с предыдущего чтения и файл не закрыт или если не записан
	// маркер конца файла
	//
	// Восстанавливаем исходную позицию чтения и выходим
	//
	xf_set (_xlog->m_fd, good_offt);
	return NULL;
}

const struct row_v14*
xlog_append_row (XLog* _xlog, struct row_v14* _row, const void* _data)
{
	assert (_xlog);
	assert (_xlog->m_fd);
	assert ((xf_mode (_xlog->m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	assert_row (_row);
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_type (_xlog));

	return [_xlog append_row:_row data:_data];
}

const struct row_v14*
xlog_append (XLog* _xlog, u16 _sid, u64 _scn, u64 _ssn, u16 _tag, u32 _len, const void* _data)
{
	assert (_xlog);

	//
	// Используем под заголовок записи буфер в XLog, так как нам нужно вернуть
	// заголовок на память, которая будет валидна после возврата, а лишний
	// раз аллочить память не хочется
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
	// Если упёрлись в конец буфера неподтверждённых данных, то увеличиваем
	// его на число обработчиков запросов. Больше нет смысла
	//
	if (_xlog->m_wet_rows_offset_size == _xlog->m_wet_rows)
	{
		_xlog->m_wet_rows_offset_size += cfg.wal_writer_inbox_size;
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
	// Если есть записи, сохранение которых в файле ещё не подтверждено
	//
	if (_xlog->m_wet_rows > 0)
	{
		//
		// Позиция, до которой данные удалось сохранить в файле
		//
		off_t tail;

		//
		// Пытаемся сохранить буферизированные данные в файл, но без
		// синхронизации с диском
		//
		if (xf_flush (_xlog->m_fd, false) < 0)
		{
			say_syserror ("%s: flush failed with state:%"PRIu16, __func__,
						  xf_state (_xlog->m_fd));

			//
			// При фатальной ошибке завершаем работу ничего больше не трогая
			//
			if (xf_fatal (_xlog->m_fd))
				return 0;

			//
			// Если ошибка не фатальная, то xf_tell указывает позицию, до
			// которой удалось сохранить данные в файле
			//
			tail = xf_tell (_xlog->m_fd);

			//
			// Смещение до конца гарантировано сохранённых в файле данных
			//
			off_t confirmed_offset = 0;

			//
			// Проверяем какие записи были полностью сохранены
			//
			for (int i = 0; i < _xlog->m_wet_rows; ++i)
			{
				//
				// Если нашли запись, которая уже не полностью сохранена
				//
				if (tail < _xlog->m_wet_rows_offset[i])
				{
					say_error ("%s: failed to sync %i rows", __func__,
							   _xlog->m_wet_rows - i);

					//
					// Если в файле была сохранена часть записей, то обрезаем
					// файл по концу последней успешно сохранённой записи
					//
					if (confirmed_offset > 0)
					{
						if (xf_truncate (_xlog->m_fd, confirmed_offset) < 0)
						{
							say_syserror ("%s: truncate failed with state:%"PRIu16,
										  __func__, xf_state (_xlog->m_fd));
							if (xf_fatal (_xlog->m_fd))
								return 0;
						}

						//
						// Корректируем и проверяем позицию конца файла. Если
						// обрезать файл по нужную позицию не удалось, то
						// выставляем фатальную ошибку и больше ничего не
						// трогаем
						//
						tail = xf_tell (_xlog->m_fd);
						if (tail != confirmed_offset)
						{
							xf_add (_xlog->m_fd, XLOG_STATE_FATAL);
							return 0;
						}
					}

					break;
				}

				//
				// Очередная запись полностью сохранена в файле
				//
				confirmed_offset = _xlog->m_wet_rows_offset[i];
				++_xlog->m_lsn_last;
				++_xlog->m_rows;
			}
		}
		//
		// Если все записи успешно сохранены в файле
		//
		else
		{
			tail               = _xlog->m_wet_rows_offset[_xlog->m_wet_rows - 1];
			_xlog->m_lsn_last += _xlog->m_wet_rows;
			_xlog->m_rows     += _xlog->m_wet_rows;
		}

		//
		// Итоговая позиция сохранённых записей
		//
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
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	vbuf_append (&b, NULL, sizeof (struct row_v12));
	//
	// Читаем заголовок из файла
	//
	if (xf_read (m_fd, b.ptr, sizeof (struct row_v12), 0.0) != sizeof (struct row_v12))
	{
		if ((xf_state (m_fd) != 0) && !xf_eof (m_fd))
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
	vbuf_append (&b, NULL, _row_v12 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (xf_read (m_fd, _row_v12 (&b)->data, _row_v12 (&b)->len, 0.0) != _row_v12 (&b)->len)
	{
		if ((xf_state (m_fd) != 0) && !xf_eof (m_fd))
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
	return xlog_io_rate_limit (self, convert_row_v12_to_v14 (&b, xlog_type (self)));
}
@end

@implementation XSnap12
-(XLog*)
init
{
	[super init];

	m_snap_ssn = 0;

	return self;
}

-(struct row_v14*)
read_row
{
	struct row_v14* row = [super read_row];
	if (row)
		row->ssn = ++m_snap_ssn;

	//
	// Здесь надо пересчитать контрольную сумму заголовка записи, так как
	// если эти данные будут передаваться на другой инстанс через feeder,
	// то у него не сойдутся контрольные суммы заголовка из-за изменения
	// ssn относительно того ssn для которого была посчитана изначальная
	// контрольная сумма (для локальной работы с этими данными это не важно,
	// так как далее мы уже в рамках данного процесса контрольные суммы не
	// сверяем, так как считаем, что они уже были проверены при загрузке)
	//
	row->head_crc = crc32c (0, (void*)row + sizeof (u32), sizeof (struct row_v14) - sizeof (u32));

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
head_write:(const struct wlog_state*)_wstate
{
	assert (m_fd);
	assert ((xf_mode (m_fd)&XLOG_OPEN_MASK) == XLOG_OPEN_WRITE);

	//
	// Буфер для формирования заголовка
	//
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);

	//
	// Формируем базовый заголовок файла
	//
	vbuf_append_lit (&b, xlog_type2mark (m_type));
	vbuf_append_lit (&b, g_v14);
	vbuf_append_lit (&b, "Created-by: octopus\n");
	if (cfg.log_io_octopus_version > 0)
		vbuf_printf (&b, "Octopus-version: %s\n", octopus_version ());

	//
	// Если задано состояние журнала
	//
	if (_wstate)
	{
		for (u16 i = 0; i < MAX_SHARDS; ++i)
		{
			if ((_wstate->scn[i] > 0) && (_wstate->scn[i] < UINT64_MAX))
			{
				if (i == 0)
					vbuf_printf (&b, "SCN: %"PRIu64"\n", _wstate->scn[i]);
				else
					vbuf_printf (&b, "SCN-%"PRIu16": %"PRIu64"\n", i, _wstate->scn[i]);
			}
		}
	}

	//
	// Завершающая строка заголовка
	//
	vbuf_append_lit (&b, "\n");

	//
	// Пишем сформированный заголовок в файл
	//
	if (xf_write (m_fd, b.ptr, vbuf_len (&b), 0.0) != vbuf_len (&b))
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
	struct vbuf b;
	vbuf_rwpool (&b, fiber->pool);

	//
	// Резервируем место в буфере под заголовок записи
	//
	vbuf_append (&b, NULL, sizeof (struct row_v14));
	//
	// Читаем заголовок из файла
	//
	if (xf_read (m_fd, b.ptr, sizeof (struct row_v14), 0.0) != sizeof (struct row_v14))
	{
		if ((xf_state (m_fd) != 0) && !xf_eof (m_fd))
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
	vbuf_append (&b, NULL, _row_v14 (&b)->len);
	//
	// Читаем данные из файла
	//
	if (xf_read (m_fd, _row_v14 (&b)->data, _row_v14 (&b)->len, 0.0) != _row_v14 (&b)->len)
	{
		if ((xf_state (m_fd) != 0) && !xf_eof (m_fd))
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
	assert ((_row->tag&TAG_TYPE_MASK) == xlog_type (self));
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
	_row->head_crc = crc32c (0, (void*)_row + sizeof (u32), sizeof (*_row) - sizeof (u32));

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
	// Если с момента завершения предыдущего сброса данных на диск прошло больше
	// чем cfg.wal_fsync_delay секунды, то фиксируем данные на диске и говорим
	// ядру, что часть данных по позицию записи нам больше не нужна
	//
	// Это безопасно и эффективно, так как пока снапшот полностью не запишется,
	// он не будет никем использоваться. А когда снапшот запишется, то он будет
	// использоваться только при довольно ограниченном числе ситуаций, которые
	// при нормальной работе возникают не часто
	//
	// Так как запись может выполняться синхронно, то используем ev_time
	//
	if (row && ((xf_now (m_fd) - m_ts_sync) > cfg.wal_fsync_delay))
	{
		//
		// Если это не первая запись
		//
		if (m_ts_sync > 0.0)
		{
			if (xlog_sync (self) < 0)
				return NULL;
			xf_fadvise (m_fd, xf_tell (m_fd));
		}

		//
		// Обновляем время завершения фиксации данных
		//
		m_ts_sync = xf_now (m_fd);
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

	_xdir->m_type    = TAG_TYPE_INVALID;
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

u16
xdir_type (XDir* _xdir)
{
	assert (_xdir);

	return _xdir->m_type;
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
		say_syserror ("%s: failed sync directory '%s'", __func__,
					  _xdir->m_dirname);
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
	assert (_lsn > 0);

	//
	// Для файла лога его имя соответствует первой записанной в него записи,
	// что на единицу больше состояния журнала на момент его создания
	//
	if (xdir_type (_xdir) == TAG_TYPE_XLOG)
		++_lsn;

	//
	// Распределяем память под имя файла статически, так как нам нужно будет
	// вернуть на него валидный указатель
	//
	// Поскольку далее имя файла будет strdup'иться, то можно не париться с
	// защитой от перезаписи
	//
	static char filename[PATH_MAX + 1];
	snprintf (filename, sizeof (filename), "%s%s/%020"PRIu64"%s%s", _prefix,
			  _xdir->m_dirname, _lsn, _xdir->m_suffix, _suffix);

	return filename;
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename_suffix (XDir* _xdir, u64 _lsn, const char* _suffix)
{
	assert (_xdir);
	assert (_lsn > 0);

	return xdir_format_filename_full (_xdir, _lsn, "", _suffix);
}

/**
 * @brief Форматируем имя файла
 */
static const char*
xdir_format_filename (XDir* _xdir, u64 _lsn)
{
	assert (_xdir);
	assert (_lsn > 0);

	return xdir_format_filename_full (_xdir, _lsn, "", "");
}

XLog*
xdir_open_for_read (XDir* _xdir, u16 _mode, double _iorl, u64 _lsn, struct wlog_state* _wstate)
{
	assert (_xdir);
	assert (_lsn > 0);

	return xlog_open_for_read (_xdir, _mode, _iorl, xdir_format_filename (_xdir, _lsn), _wstate);
}

XLog*
xdir_open_for_write (XDir* _xdir, u16 _mode, double _iorl, const struct wlog_state* _wstate)
{
	assert (_xdir);
	assert ((_mode&XLOG_OPEN_MASK) == 0);
	assert (_wstate && (_wstate->lsn > 0));

	//
	// Объявляем здесь, чтобы нормально обработать ошибки
	//
	XFile* fd   = NULL;
	XLog*  xlog = NULL;

	//
	// Финальное имя файла
	//
	const char* filename = xdir_format_filename (_xdir, _wstate->lsn);

	//
	// Если перезапись файлов снапшотов (!!!) не разрешена и при этом файл уже
	// существует, то выходим по ошибке. Перезапись файлов логов запрещена
	// всегда
	//
	if (((xdir_type (_xdir) != TAG_TYPE_SNAP) || (g_allow_snap_overwrite == 0)) && (access (filename, F_OK) == 0))
	{
		errno = EEXIST;
		say_error ("%s: failed to create '%s': file already exists", __func__, filename);
		goto error;
	}

	//
	// Имя файла для файла, в который будет вестись запись изначально (добавляем
	// расширение .inprogress)
	//
	filename = xdir_format_filename_suffix (_xdir, _wstate->lsn, g_inprogress_suffix);

	//
	// .inprogress файл не является в полной мере файлом журнала (это гарантируется
	// логикой, реализованной в WLog), поэтому перезаписываем его без дополнительных
	// проверок
	//
	fd = xf_open (filename, _mode|XLOG_OPEN_WRITE);
	if (!fd)
	{
		say_syserror ("%s: open of '%s' for writing failed", __func__, filename);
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
					  _xdir->m_type, _wstate->lsn, g_inprogress_suffix,
					  (_xdir->m_type == TAG_TYPE_SNAP));

	//
	// Если всё ок, то сбрасываем локальные переменные, чтобы они не
	// освобождались на следующей ошибке, так как здесь они уже привязаны
	// к xlog и пищем состояние журнала в открытый файл
	//
	fd = NULL;
	if ([xlog head_write:_wstate] < 0)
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
 * @brief Просканировать каталог снапшотов/лога для сбора массива @a lsn файлов,
 *        которые в нём есть
 *
 * @return число найденных @a lsn
 */
static size_t
xdir_scan (XDir* _xdir, u64** _lsns)
{
	assert (_xdir);

	//
	// Результат сканирования каталога
	//
	size_t lsns_count = 0;
	size_t lsns_size  = 0;
	u64*   lsns       = NULL;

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
	// Сканируем каталог выбирая из него все файлы и преобразуя
	// их имена в значения @a lsn
	//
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
		// Проверяем, что это нужный файл (по расширению файлов в каталоге
		// и без .inprogress)
		//
		if ((dent->d_name == psuffix) || (strcmp (psuffix, _xdir->m_suffix) != 0))
		{
			say_warn ("%s: '%s' is not xlog, skipping", __func__, dent->d_name);
			continue;
		}

		//
		// Проверяем валидность значения @a lsn
		//
		if ((lsn == 0) || (lsn == UINT64_MAX))
		{
			say_warn ("%s: '%s' is not xlog, skipping", __func__, dent->d_name);
			continue;
		}

		//
		// Если нет памяти под сохранение @a lsn, то выделяем новую с
		// переносом всех предыдущих значений
		//
		if (lsns_count == lsns_size)
		{
			lsns = prealloc (fiber->pool, lsns, sizeof (u64)*lsns_size, sizeof (u64)*(lsns_size + 256));
			lsns_size += 256;
		}

		//
		// Запоминаем извлечённый из имени файла lsn. Учитываем, что для
		// файлов лога lsn из имени файла соответствует не состоянию журнала
		// на момент создания файла, а lsn первой записи в файле
		//
		lsns[lsns_count] = lsn;
		if (xdir_type (_xdir) == TAG_TYPE_XLOG)
			--lsns[lsns_count];
		++lsns_count;
	}

	//
	// Закрываем каталог
	//
	closedir (dh);

	//
	// Если необходимо, то сортируем массив @a lsn по возрастанию значений
	//
	if (lsns_count > 1)
		qsort (lsns, lsns_count, sizeof (u64), cmp_u64);

	if (lsns_count > 0)
		*_lsns = lsns;
	return lsns_count;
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
		say_error ("%s: requested lsn:%"PRIu64" is missing", __func__, _lsn);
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
		// Если lsn, соответствующий файлу меньше или равен заданному lsn,
		// то нужный нам файл найден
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
	// Нужный файл найден (он должен быть обязательно найден, так как ранее
	// мы проверили единственный случай при котором он мог быть не найден)
	//
	assert ((count > 0) && "xlog that is contained required LSN not found");
	return *lsns;
}

XLog*
xdir_find_with_wstate (XDir* _xdir, u16 _mode, double _iorl, const struct wlog_state* _wstate)
{
	assert (_xdir);
	assert (_wstate);

	//
	// Для каталога снапшотов для ускорения загрузки мы используем хитрость, когда
	// для неопределённого значения lsn ищем максимально свежий снапшот а не тот,
	// который соответствует всем переданным состояниям шардов (имеет все scn
	// меньше или равные заданным, если scn определён)
	//
	// Это прокатывает, поскольку для уже загруженных шардов снапшот в принципе
	// игнорируется а переход на файлы логов в дальнейшем будет делаться с учётом
	// состояния всех шардов и это не обязательно файл лога, который максимально
	// близок к прочитанному снапшоту
	//
	// FIXME: проблема здесь одна, что при поиске соответствующего файла лога
	//        lsn снапшота учитывается только в том плане, чтобы лог был открыт
	//        на файле с lsn не позднее чем lsn снапшота. При создании и удалении
	//        одного и того же шарда теоретически может сложиться ситуация, когда
	//        мы получив свежее состояние одного из шардов при переключении на
	//        лог откатимся настолько далеко назад, что будем читать его записи,
	//        которые соответствуют одному из предыдущих его "воплощений". Однако
	//        мы эту ситуацию всё равно обнаружим из-за разъезда ssn и/или CRC32
	//        контрольных сумм и шард уйдёт в невалидное состояние. Таким образом
	//        незаметного искажения данных не будет. Подобная ситуация настолько
	//        нестандартная для реальной жизни, что решил с ней не бороться
	//
	if (xdir_type (_xdir) == TAG_TYPE_SNAP)
	{
		//
		// Определяем lsn нужного файла снапшота
		//
		u64 lsn = (_wstate->lsn > 0) ? xdir_find_with_lsn (_xdir, _wstate->lsn) :
									   xdir_greatest_lsn (_xdir);

		//
		// Если lsn снапшота определить не удалось, то это значит, что либо
		// это пустой журнал, либо нас попросили открыть журнал в позиции,
		// которой уже больше нет
		//
		if (lsn == 0)
			return nil;

		//
		// Открываем и возвращаем найденный файл
		//
		return xdir_open_for_read (_xdir, _mode, _iorl, lsn, NULL);
	}

	//
	// Если грузим из каталога логов, то сначала загружаем отсортированный
	// список lsn для всех файлов в заданном каталоге
	//
	u64* lsns;
	size_t count = xdir_scan (_xdir, &lsns);
	if (count == 0)
		return nil;
	//
	// Сразу проверяем крайний случай, когда следующий за заданным lsn меньше
	// наименьшего lsn в каталоге
	//
	if ((_wstate->lsn > 0) && (_wstate->lsn < *lsns))
	{
		say_error ("%s: requested xlog is missed for given lsn:%"PRIu64" in '%s'",
				   __func__, _wstate->lsn, xdir_dirname (_xdir));
		return nil;
	}

	//
	// Ищем с конца списка
	//
	lsns += count - 1;

	//
	// Место под извлечение состояния журнала на момент создания файла из
	// него
	//
	// Распределяем в памяти чтобы уменьшить нагрузку на стек. Следует следить,
	// чтобы в процессе работы данной фукции прямо или косвенно не вызывался
	// fiber_gc. Распределить на стеке не получится так как для уменьшения
	// потребления памяти стеки у на очень маленькие (32 Кб) и их не хватит
	//
	struct wlog_state* ws = palloc (fiber->pool, sizeof (*ws));

	//
	// Пока в каталоге ещё есть непросмотренные файлы
	//
	while (count > 0)
	{
		//
		// Если ограничение на lsn не задано или файл удовлетворяет заданному
		// ограничению
		//
		if ((_wstate->lsn == 0) || (*lsns <= _wstate->lsn))
		{
			//
			// Открываем файл журнала, на который указывает lsn и загружаем
			// из его заголовка данные по scn шардов
			//
			XLog* xlog = xdir_open_for_read (_xdir, _mode, _iorl, *lsns, ws);
			if (!xlog)
			{
				if (!fiber_is_cancelled (fiber))
					say_error ("%s: can't open xlog with lsn:%"PRIu64" in '%s'",
							   __func__, *lsns, xdir_dirname (_xdir));
				return nil;
			}

			//
			// Проверяем условия по всем шардам
			//
			u16 i = 0;
			for (; i < MAX_SHARDS; ++i)
			{
				//
				// Если в качестве _wstate->scns[i] задано UINT64_MAX, то нам
				// данный файл подходит в любом случае, так как записи данного
				// шарда вызывающей процедуре в принципе не интересны
				//
				if (_wstate->scn[i] < UINT64_MAX)
				{
					//
					// Если заданый _scns[i] шарда определён
					//
					if (_wstate->scn[i] > 0)
					{
						//
						// Если у нас ещё остались в каталоге файлы журнала кроме
						// данного
						//
						if (count > 1)
						{
							//
							// То данный файл журнала нам НЕ подходит если
							// заданный scn меньше или равен scn из его заголовка
							// так как если он меньше, то в предыдущих файлах
							// журнала должны быть нужные нам записи, а если они
							// равны, то в предыдущих файлах журнала могут(!)
							// быть нужные нам записи
							//
							if (_wstate->scn[i] <= ws->scn[i])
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
							// заданный scn строго меньше scn из его заголовка
							// так как в этом случае в предыдущих файлах журнала
							// должны быть нужные нам записи а так как таких файлов
							// нет, то журнал порушен
							//
							// В случае равенства scn полагаем, что раз файлов
							// больше нет, то и записей с таким scn больше не было.
							// Это особый случай, когда octopus запустился только
							// со снапшота и создал новый файл журнала, в который
							// скинул текущие scn шардов. Если здесь блокировать
							// загрузку журналов с равными scn, то с такого
							// журнала octopus никогда не запустится
							//
							// Ещё одним особым случаем является загрузка с данных
							// octopus3, у которого реплики шардов сильно отстали
							// от лидера и не могут с ним синхронизироваться. В
							// этом случае octopus3 пришет в заголовки файлов не
							// текущий SCN шардов, а SCN + 1. Это конечно лажа,
							// так как открытие нового файла журнала вовсе не означает
							// что для всех шардов в нём будут сохранены новые записи
							// (что было бы верно для единственного шарда в режиме
							// POR, так как файл журнала создаётся только когда
							// в нём сохраняется первая запись), но таких данных
							// у нас уже очень много и что-то здесь поменять уже
							// нет возможности. Проверяем такой случай только для
							// последнего файла журнала, так как в общем случае
							// такая проверка неверна
							//
							u32 v = [xlog version];
							if (v == g_version_14)
							{
								if ((_wstate->scn[i] < ws->scn[i]))
									break;
							}
							else
							{
								if (_wstate->scn[i] < (ws->scn[i] - 1))
									break;
							}
						}
					}
					//
					// Если заданный _wstate->scn[i] шарда не определён
					//
					else
					{
						//
						// Нам подходят только файлы, в которых для данного шарда
						// scn так же не определён
						//
						if (ws->scn[i] > 0)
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
		// Переходим к предыдущему файлу лога
		//
		--lsns;
		--count;
	}

	say_error ("%s: requested xlog is missed for given lsn:%"PRIu64" in '%s'",
			   __func__, _wstate->lsn, xdir_dirname (_xdir));
	return nil;
}

XDir*
xdir_wlog_new (const char* _dirname)
{
	XDir* xdir = xdir_init ([XDir alloc], _dirname, [XLog14 class]);
	if (xdir)
	{
		xdir->m_type   = TAG_TYPE_XLOG;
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
		xdir->m_type   = TAG_TYPE_SNAP;
		xdir->m_suffix = ".snap";
	}

	return xdir;
}
@end

register_source ()
