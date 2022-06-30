/**
 * @file
 * @brief Модуль работы с файлами и каталогами журналов и снапшотов
 * @author Yura Sokolov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * Все методы в данном модуле реализованы как синхронные, асинхронная
 * работа с журналами реализована в log_io_writers.m
 */
#ifndef __LOG_IO_XLOG_H
#define __LOG_IO_XLOG_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

/* despite having type encoding tag must be unique */
enum row_tag {
	snap_initial = 1,
	snap_data,
	wal_data,
	snap_final,
	wal_final,
	run_crc,
	nop,
	raft_append,
	raft_vote,
	unused,
	shard_create,
	shard_alter,
	shard_final,
	tlv,

	user_tag = 32
};

/**
 * @name Тип тэга для записей журнала хранится в двух старших
 *       битах тэга
 *
 * Определены следующие типы тэгов:
 *     01 - невалидный тэг;
 *     01 - снапшот;
 *     10 - пользовательские данные журнала;
 *     11 - системные данные журнала.
 */
/** @{*/
/**
 * @brief Маска для разделения тэга и его типа
 */
static const u16 TAG_MASK = 0x3fff;
/**
 * @brief Размер тэга в битах
 */
static const u16 TAG_SIZE = 14;
/**
 * @brief Запись снапшота
 */
static const u16 TAG_SNAP = 0x4000;
/**
 * @brief Пользовательские записи журнала
 */
static const u16 TAG_WAL = 0x8000;
/**
 * @brief Системные записи журнала
 */
static const u16 TAG_SYS = 0xc000;
/**@}*/

/**
 * @brief Максиамльное количество шардов в системе
 */
#define MAX_SHARD 4096

/**
 * @brief Файл журнала/снапшота
 */
@class XLog;

/**
 * @brief Каталог файлов журналов/снапшотов
 */
@class XLogDir;

/**
 * @brief Версия журнала/снапшота для журналов/снапшотов в формате
 *        версии 11
 */
extern const u32 g_version_11;

/**
 * @brief Версия журнала/снапшота по умолчанию (версия 12)
 */
extern const u32 g_default_version;

/**
 * @brief Глобальный каталог снапшотов
 */
extern XLogDir* g_snap_dir;

/**
 * @brief Глобальный каталог журналов
 */
extern XLogDir* g_wal_dir;

/**
 * @brief Разрешить перезапись файлов снапшотов
 */
extern int g_allow_snap_overwrite;

/**
 * @brief Заголовок записи журнала версии 11
 */
struct _row_v11
{
	u32 header_crc32c;
	i64 lsn;
	double tm;
	u32 len;
	u32 data_crc32c;
	u8 data[];
} __attribute__((packed));

/**
 * @brief Получить указатель на заголовок записи из буфера
 */
static inline struct _row_v11* row_v11 (const struct tbuf* _tbuf)
{
	return (struct _row_v11*)_tbuf->ptr;
}

/**
 * @brief Заголовок записи журнала версии 12 (с мультишардингом)
 *
 * @warning Скобка должна следовать за объявлением типа, иначе скрипт
 *          генерации объявлений для LUA src-lua/gen_cdef.sh не сможет
 *          его найти. Это баг скрипта, однако решили пока его не
 *          исправлять, лень возиться.
 */
struct row_v12 {
	/**
	 * @brief Контрольная сумма заголовка
	 *
	 * Контрольная сумма считается по всем полям, начиная с @a lsn и до
	 * @a data.
	 */
	u32 header_crc32c;

	/**
	 * @brief Локальный счётчик записей
	 *
	 * Всегда начинается с 1 и продолжается "бесконечно" без разрывов по всем
	 * записям, сохранённым в локальном журнале. В снапшоте все записи имеют
	 * один и тот же LSN, соответствующий последней сделанной в журнал записи.
	 * Точной расшифровки не знаю, но предполагаю, что это (L)ocal (S)erial
	 * (N)umber. Данный счётчик позволяет связать снапшоты и журналы при
	 * загрузке данных.
	 */
	i64 lsn;

	/**
	 * @brief Локальный счётчик записей шарда
	 *
	 * Общая идея: для каждого шарда счетчик записей меняется в зависимости
	 * от логики работы реализации типа шарда. В снапшоте все записи шарда
	 * имеют один и тот же SCN, соответствующий записи, применённой к его
	 * состоянию и восстанавливается вместе с ним. На него ориентируется
	 * реализация шарда, когда пытается загрузить данные с удалённого инстанса.
	 * Данный счётчик анализируется в рамках каждого шарда отдельно и позволяет
	 * гарантировать, что данные загружены корректно и полно.
	 *
	 * В рамках реализации журнала версии 12 данный параметр записи сохраняется
	 * "как есть" без модификации. Для предыдущих версий реализация зависит от
	 * особенностей версии.
	 *
	 * Точной расшифровки аббревиатуры не знаю, но предполагаю, что это что-то
	 * вроде (S)hard (C)ou(N)ter.
	 */
	i64 scn;

	/**
	 * @brief Набор флагов записи
	 */
	u16 tag;

	/**
	 * @brief Идентификатор шарда, к которому относится запись
	 */
	u16 shard_id;

	/**
	 * @brief Счётчик записей шарда на мастере, который ведётся на "частичной"
	 *        реплике
	 *
	 * При создании "частичных" реплик счётчики записей шарда на мастере и
	 * локально могут отличаться за счёт того, что данные могут фильтроваться
	 * или/и локально могут встречаться команды управления "частичной"
	 * репликой. Данный счётчик не обязательно должен быть непрерывным, но
	 * должен обязательно быть неубывающим. Так же несколько записей могут
	 * иметь один и тот же remote_scn за счёт локальных команд конфигурирования
	 * реплики. В снапшоте все записи имеют один и тот же Remote SCN,
	 * соответствующий последней записи, полученной с мастера. Данный счётчик
	 * используется для запроса новых записей с мастера.
	 *
	 * FIXME: посмотреть, как меняется данный счётчик при сохранении локальных
	 *        для "частичной" реплики команд.
	 *
	 * FIXME: почему данный счётчик имеет размер 6 байт, а не 8 (sizeof (int64))?
	 *
	 * FIXME: возможно с новыми реализациями PART-шарда данное поле больше не
	 *        понадобится.
	 */
	u8 remote_scn[6];

	/**
	 * @brief Время создания записи
	 */
	double tm;

	/**
	 * @brief Размер пользовательских данных (начиная с data)
	 */
	u32 len;

	/**
	 * @brief Контрольная сумма пользовательских данных
	 */
	u32 data_crc32c;

	/**
	 * @brief Пользовательские данные
	 */
	u8 data[0];
} __attribute__((packed));

/**
 * @brief Получить указатель на заголовок записи из буфера
 */
static inline struct row_v12* row_v12 (const struct tbuf* _tbuf)
{
	return (struct row_v12*)_tbuf->ptr;
}
/**
 * @brief Печать области памяти для отладки
 */
const char* buf_to_hex (const u8* _data, size_t _len);

/**
 * @brief Скорректировать данные записи
 */
void fixup_row_v12 (struct row_v12* _row);

/**
 * @brief Преобразование записи в формате 11 в формат 12
 */
struct tbuf* convert_row_v11_to_v12 (struct tbuf* _v11);

/**
 * @brief Тип функции обратного вызова для наблюдения за добавлением
 *        записей в файл журнала
 *
 * Наблюдение выполняется на уровне файла, поэтому не обязательно
 * наблюдатель должен быть реализован в том же процессе, что и
 * процесс - добавляющий записи в файл.
 */
typedef void (follow_cb) (ev_stat* _w, int events);

/**
 * @brief Открыть файл журнала на чтение
 */
XLog* xlog_open_for_read (const char* _filename, XLogDir* _dir);

/**
 * @brief Версия файла журнала
 */
u32 xlog_version (XLog* _xlog);

/**
 * @brief Имя файла журнала
 */
const char* xlog_filename (XLog* _xlog);

/**
 * @brief Каталог, в котором находится данный файл журнала
 */
XLogDir* xlog_dir (XLog* _xlog);

/**
 * @brief Достигнут конец файла журнала
 */
bool xlog_eof (XLog* _xlog);

/**
 * @brief @a lsn файла журнала/снапшота
 */
i64 xlog_lsn (XLog* _xlog);

/**
 * @brief @a lsn последней прочитанной из файла журнала записи
 */
i64 xlog_last_read_lsn (XLog* _xlog);

/**
 * @brief Число прочитанных/записанных в файл журнала записей
 *
 * В случае записи данных это число включает так же число неподтверждённых
 * записей (неподтверждённых в смысле фиксации данных на диске).
 */
size_t xlog_rows (XLog* _xlog);

/**
 * @brief Находится ли журнал в режиме добавления записей
 */
bool xlog_inprogress (XLog* _xlog);

/**
 * @brief Зарезервировать дополнительное место на диске для
 *        сохранения данных в памяти
 */
void xlog_prealloc (XLog* _xlog, off_t _reserved);

/**
 * @brief Зафиксировать данные файла журнала на диске
 */
int xlog_flush (XLog* _xlog);

/**
 * @brief Закрыть файл журнала
 */
int xlog_close (XLog* _xlog);

/**
 * @brief Очистить ресурсы, распределённые для работы с файлом журнала
 *
 * Файл журнала при этом будет закрыт при необходимости.
 */
id xlog_free (XLog* _xlog);

/**
 * @brief Записать маркер конца файла журнала
 */
int xlog_write_eof_mark (XLog* _xlog);

/**
 * @brief Зафиксировать файл журнала, в который завершена запись
 */
int xlog_inprogress_rename (XLog* _xlog);

/**
 * @brief Загрузить следующую строку из файла журнала
 */
struct row_v12* xlog_fetch_row (XLog* _xlog);

/**
 * @brief Установить обратный вызов для слежения за добавлением данных
 *        в файл журнала
 */
void xlog_follow (XLog* _xlog, follow_cb* _cb, void* _data);

/**
 * @brief Следующий @a lsn, который должен быть назначен сохраняемой
 *        записи
 *
 * FIXME: надо проверить, может этот метод можно сделать приватным
 */
i64 xlog_next_lsn (XLog* _xlog);

/**
 * @brief Добавить запись в файл журнала
 */
const struct row_v12* xlog_append_row (XLog* _xlog, struct row_v12* _row, const void* _data);

/**
 * @brief Добавить запись в файл журнал, сформированную из переданных данных
 */
const struct row_v12* xlog_append_data (XLog* _xlog, i64 _scn, u16 _tag, u32 _len, const void* _data);

/**
 * @brief Добавить запись в файл журнал, сформированную из переданных данных
 *        для заданного шарда
 */
const struct row_v12* xlog_append_shard_data (XLog* _xlog, i64 _shard_id, i64 _shard_scn, u16 _tag, u32 _len, const void* _data);

/**
 * @brief Сообщить о количестве успешно сохранённых в журнале записей
 */
void xlog_append_successful (XLog* _xlog, size_t _bytes);

/**
 * @brief Подтвердить запись данных в журнал
 */
i64 xlog_confirm_write (XLog* _xlog);

/**
 * @brief Тип файлов журналов, для хранения которых предназначен каталог
 */
const char* xdir_filetype (XLogDir* _xdir);

/**
 * @brief Имя каталога файлов журналов
 */
const char* xdir_dirname (XLogDir* _xdir);

/**
 * @brief Файловый дескриптор, связанный с каталогом
 */
int xdir_fd (XLogDir* _xdir);

/**
 * @brief Зафиксировать изменения в каталоге
 */
int xdir_sync (XLogDir* _xdir);

/**
 * @brief Освободить ресурсы для обработки каталога
 */
id xdir_free (XLogDir* _xdir);

/**
 * @brief Заблокировать каталог
 */
int xdir_lock (XLogDir* _xdir);

/**
 * @brief Метаданные каталога
 */
int xdir_stat (XLogDir* _xdir, struct stat* _buf);

/**
 * @brief Открыть файл журнала с заданным @a _lsn для чтения данных
 */
XLog* xdir_open_for_read (XLogDir* _xdir, i64 _lsn);

/**
 * @brief Открыть файл журнала с заданным @a _lsn для записи данных
 */
XLog* xdir_open_for_write (XLogDir* _xdir, i64 _lsn, const i64* _shard_scn_map);

/**
 * @brief Максимальный @a lsn в каталоге
 */
i64 xdir_greatest_lsn (XLogDir* _xdir);

/**
 * @brief Возвращаем файл журнала, который содержит запись с
 *        заданным @a _lsn
 */
XLog* xdir_xlog_containg_lsn (XLogDir* _xdir, i64 _lsn);

/**
 * @brief Найти и открыть для чтения файл журнала, который содержит
 *        заданный @a _lsn
 */
XLog* xdir_find_with_lsn (XLogDir* _xdir, i64 _lsn);

/**
 * @brief Найти и открыть для чтения файл журнала, который содержит
 *        заданный @a _scn для заданного шарда
 */
XLog* xdir_find_with_scn (XLogDir* _xdir, i64 _scn, int _shard_id);

/**
 * @brief Открыть каталог для записи/чтения файлов журналов
 */
XLogDir* xdir_wal_new (const char* _dirname);

/**
 * @brief Открыть каталог для записи/чтения файлов снапшотов
 */
XLogDir* xdir_snap_new (const char* _dirname);

#endif
