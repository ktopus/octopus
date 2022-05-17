/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Yuriy Vostrikov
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

#ifndef LOG_IO_H
#define LOG_IO_H

#include <util.h>
#include <net_io.h>
#include <objc.h>
#import <spawn_child.h>
#import <mbox.h>
#import <shard.h>
#import <run_crc.h>

#include <stdio.h>
#include <limits.h>


#define RECOVER_READONLY 1
#define WAL_PACK_MAX 1024

/* despite having type encoding tag must be unique */

enum row_tag {
	snap_initial = 1,
	snap_data,
	wal_data,
	snap_final,
	wal_final,
	run_crc,
	nop,
	paxos_promise,
	paxos_accept,
	paxos_nop,
	shard_create,
	shard_alter,
	shard_final,
	tlv,

	user_tag = 32
};


/* two highest bit in tag encode tag type:
   00 - invalid
   01 - snap
   10 - wal
   11 - system wal */

#define TAG_MASK 0x3fff
#define TAG_SIZE 14
#define TAG_SNAP 0x4000
#define TAG_WAL 0x8000
#define TAG_SYS 0xc000

/**
 * @brief Запись изменяет SCN шарда
 */
static inline bool
scn_changer (int _tag)
{
	//
	// Тип тэга
	//
	int tag_type = _tag&~TAG_MASK;

	//
	// Значение тэга
	//
	int tag = _tag&TAG_MASK;

	return
		(tag_type == TAG_WAL) || // все записи из журнала изменяют SCN шарда
		(tag == nop)          || // любая запись Not OPeration изменяет SCN шарда
		(tag == run_crc)      || // любая запись промежуточной контрольной суммы изменяет SCN шарда
		(tag == shard_create) || // любая запись о создании шарда изменяет SCN шарда
		(tag == shard_alter)  || // любая запись об изменении конфигурации шарда изменяет SCN шарда
		(tag == snap_final);     // запись о завершении снапшота изменяет SCN шарда
}

/**
 * @brief Тэг "пустой" записи
 */
static inline bool
dummy_tag (int _tag)
{
	return (_tag&TAG_MASK) == wal_final;
}


extern const u32 default_version;
extern const u32 version_11;
extern const u32 marker;
extern const u32 eof_marker;
extern const char* inprogress_suffix;

const char *xlog_tag_to_a(u16 tag);

@class XLog;
@class XLogWriter;
@class Recovery;
@protocol Shard;
@class Shard;

extern Recovery* recovery;

/**
 * @brief Интерфейс загрузки данных
 *
 * Используется для загрузки как данных, расположенных локально, так и
 * данных, размещённых на других инстансах.
 */
@protocol XLogPuller
	-(struct row_v12*) fetch_row;
	-(u32) version;
	-(bool) eof;
	-(int) close;
@end

/**
 * @brief Интерфейс асинхронной загрузки данных с мастера
 */
@protocol XLogPullerAsync<XLogPuller>
	-(ssize_t) recv;

	/**
	 * @brief Асинхронная остановка recv
	 */
	-(void) abort_recv;

	-(ssize_t)recv_row;
@end

typedef void (follow_cb)(ev_stat *w, int events);

/**
 * @brief Работа с каталогом данных octopus
 */
@interface XLogDir: Object
	{
		Class xlog_class;

	@public
		int fd;
		const char* filetype;
		const char* suffix;
		const char* dirname;
	};

	-(id) init_dirname:(const char*)_dirname;
	-(XLog*) open_for_read:(i64)_lsn;
	-(XLog*) open_for_write:(i64)_lsn scn:(const i64*)_shard_scn_map;
	-(XLog*) find_with_lsn:(i64)_lsn;
	-(XLog*) find_with_scn:(i64)_scn shard:(int)_shard_id;
	-(i64) greatest_lsn;
	-(int) lock;
	-(int) stat:(struct stat*)_buf;
	-(int) sync;
@end

/**
 * @brief Каталог снапшотов
 */
@interface SnapDir: XLogDir
@end

/**
 * @brief Каталог журналов
 */
@interface WALDir: XLogDir
@end

/**
 * @brief Глобальный каталог журналов
 */
extern XLogDir* wal_dir;

/**
 * @brief Глобальный каталог снапшотов
 */
extern XLogDir* snap_dir;

struct _row_v04 {
	i64 lsn;
	u16 type;
	u32 len;
	u8 data[];
} __attribute__((packed));

struct _row_v11 {
	u32 header_crc32c;
	i64 lsn;
	double tm;
	u32 len;
	u32 data_crc32c;
	u8 data[];
} __attribute__((packed));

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
	 * Всегда начинается с 1 и продолжается "бесконечно" без разрывов по всем
	 * записям шарда. В снапшоте все записи конкретного шарда имеют один и тот
	 * же SCN, соответствующий последней записи шарда. Точной расшифровки не
	 * знаю, но предполагаю, что это что-то вроде (S)hard (C)ou(N)ter. Данный
	 * счётчик позволяет гарантировать, что данные загружены корректно и полно.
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
	 * @brief Счётчик записей шарда на мастере, который ведётся на
	 *        "частичой" реплике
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
 * @brief Создать пустую запись с заданными параметрами
 *
 * Память под запись распределяется в пуле потока.
 */
struct row_v12* dummy_row (i64 _lsn, i64 _scn, u16 _tag);

typedef struct marker_desc
{
	u64 marker;
	u64 eof;

	off_t size;
	off_t eof_size;
} marker_desc_t;

@interface XLog: Object<XLogPuller>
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

		off_t alloced;

		/**
		 * @brief Буфер, в котором хранятся смещения от начала файла до конца каждой из
		 *        неподтверждённых записей
		 */
		off_t* wet_rows_offset;
	}

	+(XLog*) open_for_read_filename:(const char*)_filename dir:(XLogDir*)_dir;
	+(void) register_version11:(Class)_xlog;
	+(void) register_version4:(Class)_xlog;
	+(void) register_version3:(Class)_xlog;

	-(void) follow:(follow_cb*)_cb data:(void*)_data;
	-(int) inprogress_rename;
	-(int) read_header;
	-(int) write_header:(i64*)_shard_scn_map;
	-(int) flush;
	-(void) fadvise_dont_need;
	-(size_t) rows;
	-(i64) last_read_lsn;
	-(const struct row_v12*) append_row:(const void*)_data len:(u32)_data_len scn:(i64)_scn tag:(u16)_tag;
	-(const struct row_v12*) append_row:(const void*)_data len:(u32)_data_len shard:(Shard*)_shard tag:(u16)_tag;
	-(const struct row_v12*) append_row:(struct row_v12*)_row data:(const void*)_data;

	-(i64) confirm_write;
	-(void) append_successful:(size_t)bytes;
	-(int) fileno;
	-(int) write_eof_marker;
	-(marker_desc_t) marker_desc;
@end

struct tbuf* convert_row_v11_to_v12(struct tbuf* _orig);
void fixup_row_v12 (struct row_v12* _row);
u16 fix_tag_v2 (u16 _tag);

@interface XLog04: XLog
@end

@interface XLog03Template: XLog
@end

@interface XLog11: XLog
@end

@interface XLog12: XLog
@end

struct wal_pack
{
	struct netmsg_head* netmsg;
	struct row_v12* row;
	struct wal_request* request;
	TAILQ_ENTRY(wal_pack) link;
	struct Fiber* fiber;
	i64 epoch;
	i64 seq;
};

struct wal_request
{
	u32 packet_len;
	u32 row_count;
	u32 magic;
	i64 seq;
	i64 epoch;
} __attribute__((packed));

struct wal_reply
{
	u32 packet_len;
	u32 row_count;
	u32 crc_count;
	i64 seq;
	i64 epoch;
	i64 lsn;
	i64 scn;

	struct run_crc_hist row_crc[];
} __attribute__((packed));

void wal_pack_prepare (XLogWriter* _w, struct wal_pack*_pack);
u32 wal_pack_append_row (struct wal_pack* _pack, struct row_v12* _row);
void wal_pack_append_data (struct wal_pack* _pack, const void* _data, size_t _len);

struct shard_op_aux
{
	i64 current_scn;
};

struct shard_op
{
	u8 ver;
	u8 type;
	u32 row_count;
	u32 run_crc_log;
	char mod_name[16];
	char peer[5][16];
	struct shard_op_aux aux[0];
} __attribute__((packed));

/**
 * @brief Определяем, является ли данный инстанс octopus одним из пиров
 *        для заданной конфигурации шарда
 */
bool our_shard (const struct shard_op* _sop);

/**
 * @brief Проверяем, является ли заданный инстанс octopus мастером
 *        для заданной конфигурации шарда
 */
bool master_of_sop (const struct shard_op* _sop, const char* _name);

@protocol Executor
	-(id) init;
	-(void) set_shard:(Shard<Shard>*)_obj;
	-(void) apply:(struct tbuf*)_data tag:(u16)_tag;
	-(void) wal_final_row;
	-(void) status_changed;
	-(void) print:(const struct row_v12*)_row into:(struct tbuf*)_buf;
	-(u32) snapshot_estimate;
	-(int) snapshot_write_rows:(XLog*)_snap;
@end

@protocol RecoveryState
	-(i64) lsn;
	-(Shard<Shard>*) shard:(unsigned)_shard_id;
@end

@protocol RecoverRow
	-(void) recover_row:(struct row_v12*)_row;
@end

@interface XLogReader : Object
	{
		i64 lsn;
		id<RecoverRow> recovery;
		ev_timer wal_timer;

	@public
		XLog* current_wal;
	}

	-(id) init_recovery:(id<RecoverRow>)recovery;
	-(i64) lsn;

	-(void) recover_row_stream:(XLog*)_stream;
	-(i64) recover_snap:(XLog*)_snap;
	-(void) close_current_wal;
	-(XLog*)open_next_wal;

	-(i64) load_full:(XLog*)_preferred_snap;
	-(i64) load_incr:(XLog*)_initial_xlog;
	-(void) hot_standby;

	-(void) recover_follow:(ev_tstamp)_wal_dir_rescan_delay;
	-(i64) recover_snap;
	-(void) recover_remaining_wals;
	-(i64) recover_finalize;
@end

@interface SnapWriter: Object
	{
		id<RecoveryState> state;
	}

	-(id) init_state:(id<RecoveryState>)_state;
	-(int) snapshot_write;
@end

@protocol XLogWriter
	-(i64) lsn;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id rscn:(i64)_rscn;
	-(struct wal_reply*) wal_pack_submit;
@end

@interface XLogWriter: Object<XLogWriter>
	{
		i64 lsn;
		id<RecoveryState> state;
		struct child wal_writer;
		struct netmsg_io* io;
		ev_prepare prepare;
		struct netmsg_pool_ctx ctx;

	@public
		i64 epoch;
		i64 seq;

		TAILQ_HEAD(wal_pack_tailq, wal_pack) wal_queue;
	}

	-(id) init_lsn:(i64)_lsn state:(id<RecoveryState>)_state;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id rscn:(i64)_rscn;
	-(struct wal_reply*) wal_pack_submit;

	-(const struct child*) wal_writer;
@end

@interface DummyXLogWriter: Object
	{
		i64 lsn;
	}

	-(id) init_lsn:(i64)_lsn;
	-(void) incr_lsn:(int)_diff;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id;
	-(struct wal_reply*) submit:(const void*)_data len:(u32)_len tag:(u16)_tag shard_id:(u16)_id rscn:(i64)_rscn;
@end

@interface XLogPuller: Object<XLogPuller, XLogPullerAsync>
	{
		/**
		 * @brief Дескриптор соединения с мастером
		 */
		int fd;

		/**
		 * @brief Буфер для обмена данными с мастером
		 */
		struct tbuf rbuf;

		/**
		 * @brief Версия протокола
		 */
		u32 version;

		/**
		 * @brief
		 */
		bool abort;

		/**
		 * @brief Корутина, в которой выполняется приём данных
		 */
		struct Fiber* in_recv;

		/**
		 * @brief Параметры соединения с мастером
		 */
		struct feeder_param* feeder;

		/**
		 * @brief Буфер для формирования сообщения об ошибке
		 */
		char errbuf[64];
	}

	-(ssize_t) recv;
	-(void) abort_recv;

	-(id) init;
	-(id) init:(struct feeder_param*)_feeder;

	-(void) feeder_param:(struct feeder_param*)_feeder;

	/**
	 * @brief Запуск установления связи с мастером с заданными параметрами
	 *
	 * @return -1 если связь установить не удалось. Загрузчик будет зарыт.
	 */
	-(int) handshake:(i64)_scn;

	-(const char*)error;
@end

/**
 * @brief Максимальный размер имени фильтра
 */
#define REPLICATION_FILTER_NAME_LEN 32

/**
 * @brief Базовый набор полей для протокола установления связи
 *        для репликации данных с мастера
 */
#define replication_handshake_base_fields \
	u32 ver; \
	i64 scn; \
	char filter[REPLICATION_FILTER_NAME_LEN]

/**
 * @brief Фиксированный заголовок протокола
 *
 * Используется для контроля размера принятых данных.
 */
struct replication_handshake_base
{
	replication_handshake_base_fields;
} __attribute__((packed));

/**
 * @brief Первая версия протокола установления связи
 */
#define replication_handshake_v1 replication_handshake_base

/**
 * @brief Вторая версия протокола установления связи
 *
 * Дополнительно передаются тип фильтра и его аргументы.
 */
struct replication_handshake_v2
{
	replication_handshake_base_fields;
	u32 filter_type;
	u32 filter_arglen;
	char filter_arg[];
} __attribute__((packed));

/**
 * @brief Параметры соединения с мастером для репликации данных
 */
struct feeder_param
{
	/**
	 * @brief Адрес и порт для соединения с мастером
	 */
	struct sockaddr_in addr;

	/**
	 * @brief Версия протокола репликации
	 */
	u32 ver;

	/**
	 * @brief Параметры для фильтрации данных на мастере
	 */
	struct feeder_filter
	{
		/**
		 * @brief Тип фильтра
		 */
		u32 type;

		/**
		 * @brief Размер строки аргументов
		 */
		u32 arglen;

		/**
		 * @brief Имя фильтра
		 */
		char* name;

		/**
		 * @brief Строка аргументов
		 */
		void* arg;
	} filter;
};

/**
 * @brief Сравнение двух наборов параметров репликации
 */
bool feeder_param_eq (struct feeder_param* _this, struct feeder_param* _that);

/**
 * @brief Установить адрес мастера из строки
 */
bool feeder_param_set_addr (struct feeder_param* _param, const char* _addr);

/**
 * @brief Результат загрузки параметров соединения с мастером
 */
enum feeder_cfg_e
{
	/**
	 * @brief Параметры соединения с мастером загружены успешно
	 */
	FEEDER_CFG_OK = 0,

	/**
	 * @brief Некорректно задан адрес мастера
	 */
	FEEDER_CFG_BAD_ADDR = 1,

	/**
	 * @brief Некорректно задан фильтр
	 */
	FEEDER_CFG_BAD_FILTER = 2,

	/**
	 * @brief Неверная версия протокола
	 */
	FEEDER_CFG_BAD_VERSION = 4,
};

/**
 * @brief Загрузить параметры соединения с мастером из конфигурации
 */
enum feeder_cfg_e feeder_param_fill_from_cfg (struct feeder_param* _param, struct octopus_cfg* _cfg);

/**
 * @brief Типы фильтров
 */
enum feeder_filter_type
{
	/**
	 * @brief Фильтр задан с помощью идентификатора
	 */
	FILTER_TYPE_ID = 0,

	/**
	 * @brief Фильтр реализован в виде LUA-процедуры и идентифицируется
	 *        именем процедуры
	 */
	FILTER_TYPE_LUA = 1,

	/**
	 * @brief Фильтр реализован в виде C-процедуры и идентифицируется именем
	 *        в таблице
	 */
	FILTER_TYPE_C   = 2,

	/**
	 * @brief Количество типов фильтров
	 */
	FILTER_TYPE_MAX = 3
};

/**
 * @brief Загрузчик записей журнала с заданного мастера
 *
 * Загружает все записи журнала за один раз и завершает работу. Не
 * выполняется запись в локальный журнал.
 */
@interface XLogRemoteReader : Object
	{
		/**
		 * @brief Реализация протокола RecoverRow для обработки загруженных
		 *        данных
		 */
		id<RecoverRow> m_recovery;
	}

	/**
	 * @brief Инициализация интерфейса обработки загруженных записей
	 */
	-(id) init_recovery:(id<RecoverRow>)_recovery;

	/**
	 * @brief Основной цикл загрузки записей журнала с мастера
	 */
	-(int) recover_row_stream:(id<XLogPullerAsync>)_puller;

	/**
	 * @brief Запуск процедуры загрузки записей журнала с мастера
	 *
	 * При сбое может быть выброшено исключение.
	 */
	-(int) load_from_remote:(struct feeder_param*)_remote;
@end

/**
 * @brief Репликатор записей журнала с мастера
 *
 * Загружает все записи журнала с мастера и затем переходит в
 * режим постоянного опроса мастера на предмет появления новых
 * записей.
 *
 * Все загруженные записи сохраняются в локальном журнале.
 */
@interface XLogReplica : Object
	{
		/**
		 * @brief Параметры соединения с мастером
		 */
		struct feeder_param m_feeder;

		/**
		 * @brief Движок для загрузки записей журнала с мастера
		 */
		XLogPuller* m_puller;

		/**
		 * @brief Сигнализатор изменения параметров соединения с мастером
		 */
		struct mbox_void_ptr m_mbox;

	@public
		/**
		 * @brief Шард, для которого загружаются данные с мастера
		 */
		Shard<Shard>* m_shard;
	}

	/**
	 * @brief Инициализация репликатора
	 */
	-(id) init_shard:(id<Shard>)_shard;

	/**
	 * @brief Останов и высвобождение ресурсов репликатора
	 */
	-(id) free;

	/**
	 * @brief Изменить текущий статус репликатора с сообщением
	 *        причины изменения статуса
	 */
	-(void) status:(const char*)_status reason:(const char*)_reason;

	/**
	 * @brief Установить новые параметры соединения с мастером
	 */
	-(void) set_feeder:(struct feeder_param*)_feeder;

	/**
	 * @brief Проверить валидность параметров соединения с мастером
	 */
	-(bool) feeder_addr_configured;

	/**
	 * @brief Реализация загрузки и обработки записей с мастера
	 */
	-(int) replicate_row_stream:(id<XLogPullerAsync>)_puller;

	/**
	 * @brief Основной цикл загрузки и обработки записей с мастера
	 *
	 * В рамках данного цикла вызывается replicate_row_stream для
	 * непосредственной загрузки и обработки записей журнала с
	 * мастера.
	 *
	 * При выходе из этого цикла данный объект автоматически удаляется.
	 */
	-(void) connect_loop;

	/**
	 * @brief Запуск цикла загрузки и обработки записей журнала с
	 *        мастера
	 */
	-(void) hot_standby:(struct feeder_param*)_feeder;

	/**
	 * @brief Прервать цикл обработки записей журнала с мастера и
	 *        удалить данный объект
	 */
	-(void) abort_and_free;
@end

@protocol Shard<RecoverRow>
	-(int) id;
	-(i64) scn;
	-(id<Executor>) executor;
	-(ev_tstamp) last_update_tstamp;
	-(ev_tstamp) lag;

	-(const char*) run_crc_status;
	-(int) submit_run_crc;
	-(ev_tstamp) run_crc_lag;
	-(u32) run_crc_log;

	-(void) load_from_remote;

	-(int) submit:(const void*)_data len:(u32)_len tag:(u16)_tag;

	-(const char*) status;
	-(void) status_update:(const char*)_fmt, ...;
	-(bool) is_replica;

	-(void) adjust_route;
	-(struct shard_op*)snapshot_header;
	-(struct row_v12*)snapshot_write_header:(XLog*)_snap;
@end

/**
 * @brief Шард с "ручной" настройкой репликации по командам пользователя
 *
 * Данный класс реализует два типа шардов: шард с набором мастер/реплики,
 * каждый инстанс в котором содержит полную копию данных шарда и шард
 * состоящий из одной реплики, которая содержит неполный и/или преобразованный
 * набор данных мастера, который для данного шарда указывается, но только
 * как источник данных. Причём "частичная" реплика создаётся в том же слоте,
 * что и оригинальный шард, но на инстансе, который не входит в список
 * пиров оригинального шарда.
 */
@interface POR: Shard<Shard, RecoverRow>
	{
		/**
		 * @brief Движок для загрузки данных с мастера шарда
		 */
		XLogReplica* m_remote;

		/**
		 * @brief Признак является ли данный шард полной или частичной
		 *        репликой данных мастера
		 */
		bool m_partial_replica;

		/**
		 * @brief Признак выполнения начальной загрузки данных с мастера
		 *        для частичной реплики
		 */
		bool m_partial_replica_loading;

		/**
		 * @brief Значение счётчика записей, загруженных с мастера
		 *
		 * @a m_remote_scn может как опережать собственный SCN шарда, так
		 * и опережать его (если частичная реплика предназначена для хранения
		 * преобразованных, а не отфильтрованных записей и в них проскакивают
		 * записи управления самой частичной репликой)
		 */
		i64 m_remote_scn;

		/**
		 * @brief Параметры подключения к мастеру
		 */
		struct feeder_param m_feeder;

		/**
		 * @brief Дополнительный аргумент для подключения к мастеру
		 */
		char m_feeder_param_arg[32];
	}

	/**
	 * @name Реализация методов суперкласса Shard<Shard>
	 */
	/** @{*/
	-(id) init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop;
	-(const char*) name;
	-(bool) master;
	-(bool) master_of_shard:(const char*)_name;
	-(bool) is_replica;
	-(i64) handshake_scn;
	-(const struct row_v12*) snapshot_write_header:(XLog*)_snap;
	-(int) prepare_remote_row:(struct row_v12*)_row offt:(int)_offt;
	-(void) recover_row:(struct row_v12*)_row;
	-(int) submit:(const void*)_data len:(u32)_len tag:(u16)_tag;
	-(void) fill_feeder_param:(struct feeder_param*)_param peer:(int)_i;
	-(void) adjust_route;
	-(void) enable_local_writes;
	/** @}*/

	/**
	 * @brief Установить счётчик записей в значение, полученное
	 *        из заданной записи
	 */
	-(void) set_remote_scn:(const struct row_v12*)_row;

	/**
	 * @brief Задать параметры репликации
	 *
	 * Отключает репликацию, если задать @a _new с адресом AF_UNSPEC.
	 * Используется в remote_not_standby для настройки параметров
	 * репликации.
	 */
	-(void) set_feeder:(struct feeder_param*)_new;

	/**
	 * @brief Включить репликацию
	 *
	 * Работает только для реплик, на мастере будет падать на assert,
	 * поэтому перед вызовом надо делать соответствующую проверку.
	 */
	-(void) remote_hot_standby;

	/**
	 * @brief Выключить репликацию
	 *
	 * Если репликация не была включена, то ничего не делается, так что
	 * этот метод можно безопасно вызывать в любом случае.
	 */
	-(void) remote_hot_stop;

	/**
	 * @brief Деаллокация шарда
	 */
	-(id) free;
@end

@interface Recovery: Object<RecoveryState, RecoverRow>
	{
		XLogReader* reader;
		bool initial_snap;
		bool remote_loading;

		SnapWriter* snap_writer;
		ev_timer snapshot_timer;

	@public
		id<XLogWriter> writer;
		bool snapshot_running;
		struct rwlock snapshot_lock;
		i64 last_snapshot_lsn;
		struct mbox_void_ptr run_crc_mbox;
		struct mbox_void_ptr rt_notify_mbox;
		Class default_exec_class;
	}

	-(id) init;
	-(Shard<Shard>*) shard:(unsigned)_shard_id;
	-(i64) lsn;
	-(id<XLogWriter>)writer;

	-(Shard<Shard>*) shard_alloc:(char)_type;

	/**
	 * @brief Создаёт шард заданного типа в памяти, запись в журнал не выполняется
	 */
	-(Shard<Shard>*) shard_create:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop;

	-(Shard<Shard>*) shard_create_dummy:(const struct row_v12*)_row;
	-(void) shard_alter_type:(Shard<Shard>**)_shard sop:(struct shard_op*)_sop;
	-(void) shard_op_create:(int)_shard_id sop:(struct shard_op*)_sop;
	-(void) shard_op_alter_peer:(Shard<Shard>*)_shard sop:(struct shard_op*)_sop;
	-(void)	shard_op_alter_type:(Shard<Shard>*)_shard type:(char)_type;
	-(void) recover_row:(struct row_v12*)_r;
	-(i64) load_from_local; /* load from local snap+wal */
	-(int) load_from_remote;

	-(void) simple:(struct iproto_service*)_service;
	-(void) lock; /* lock wal_dir & snap_dir */

	-(void) enable_local_writes;
	-(void) configure_wal_writer:(i64)_lsn;

	-(int) write_initial_state;
	-(void) request_snapshot;
	-(int) fork_and_snapshot;

	-(const char*) status;
	-(void) shard_info:(struct tbuf*)_buf;
@end

/**
 * @brief Запустить сброс данных на диск
 */
void fork_and_snapshot (va_list _ap);

/* this method were exported for non-sharded configuration
 * (ie when only dummy shard #0)
 * It should be called in [executor wal_final_row] to setup
 * iproto_service for primary port, so some management
 * service commands will be registered */
void set_recovery_service (struct iproto_service* _service);

@interface Recovery (Deprecated)
- (void) apply:(struct tbuf *)op tag:(u16)tag;
@end

@interface Recovery (Fold)
- (int) snapshot_fold;
@end
extern i64 fold_scn;

static inline struct _row_v04 *_row_v04(const struct tbuf *t)
{
	return (struct _row_v04 *)t->ptr;
}

static inline struct _row_v11 *_row_v11(const struct tbuf *t)
{
	return (struct _row_v11 *)t->ptr;
}

static inline struct row_v12 *row_v12(const struct tbuf *t)
{
	return (struct row_v12 *)t->ptr;
}

/**
 * @brief Печать заданного снапшота/журнала на стандартный вывод
 *
 * Не использовать слишком часто! Эта процедура блокирует работу всего octopus.
 */
int read_log (const char* _filename, void (*_handler) (struct tbuf* _out, u16 _tag, struct tbuf* _row));

/**
 * @brief Вывод строки снапшота/журнала в заданный буфер с использованием @a _handler
 *        для расшифровки пользовательских данных
 */
void print_row (struct tbuf* _out, const struct row_v12* _row, void (*_handler) (struct tbuf* _out, u16 _tag, struct tbuf* _row));

/**
 * @brief Получить конфигурацию заданного пира по его имени
 */
struct octopus_cfg_peer* cfg_peer_by_name (const char* _name);

@interface DefaultExecutor : Object<Executor> {
@public
	Shard<Shard> *shard;
}
- (id) init;
- (void) set_shard:(Shard<Shard> *)shard_;
- (void) apply:(struct tbuf *)data tag:(u16)tag;
- (void) wal_final_row;
- (void) status_changed;
- (void) print:(const struct row_v12 *)row into:(struct tbuf *)buf;
- (u32) snapshot_estimate;
- (void) snapshot_write_rows:(XLog*)snap;
@end

@interface DefaultExecutor (SnapFinal)
- (void)snap_final_row;
@end

#endif
