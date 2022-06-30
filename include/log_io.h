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
#ifndef __LOG_IO_H
#define __LOG_IO_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <spawn_child.h>
#import <mbox.h>

#import <log_io_run_crc.h>
#import <log_io_xlog.h>
#import <log_io_writers.h>

#define RECOVER_READONLY 1

/**
 * @brief Преобразовать численное значение тэга в строковое
 *        представление
 */
const char* xlog_tag_to_a (u16 _tag);

/**
 * @brief Создать пустую запись с заданными параметрами
 *
 * Память под запись распределяется в пуле потока.
 */
struct row_v12* dummy_row (i64 _lsn, i64 _scn, u16 _tag);

/**
 * @brief Конфигурация шарда
 *
 * В текущий момент ещё нет версий с мультишардингом в продакшене, так что
 * можно менять данную структуру произвольно.
 */
struct shard_op
{
	/**
	 * @brief Версия конфигурации
	 */
	u8 ver;

	/**
	 * Тип конфигурации
	 */
	u8 type;

	/**
	 * @brief Количество записей шарда
	 */
	u32 row_count;

	/**
	 * @brief Накопленная контрольная сумма шарда
	 */
	u32 run_crc_log;

	/**
	 * @brief Имя модуля, который используется для управления состоянием шарда
	 */
	char mod_name[16];

	/**
	 * @brief Список пиров, которые входят в кластер шарда
	 */
	char peer[5][16];

	/**
	 * @brief Размер дополнительных данных конфигурации
	 */
	u16 aux_len;

	/**
	 * @brief Дополнительные конфигурационные данные для шарда
	 *
	 * Шард должен сам понимать что именно он сохраняет в этих
	 * данных.
	 */
	u8 aux[0];
} __attribute__((packed));

/**
 * @brief Общий размер структуры shard_op
 *
 * Передаём как void*, чтобы не заниматься приведением типов при работе
 * с буфером или указателем на struct shard_op.
 */
size_t sopsz (void* _sop);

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

/**
 * @brief Протокол синхронной загрузки данных
 *
 * Используется для загрузки как данных, расположенных локально, так и
 * данных, размещённых на других инстансах.
 */
@protocol XLogPuller
	-(u32) version;
	-(struct row_v12*) fetch_row;
	-(bool) eof;
	-(int) close;
@end

/**
 * @brief Протокол асинхронной загрузки данных
 *
 * Реализующие этот протокол классы должны так же реализовать протокол
 * синхронной загрузки данных
 */
@protocol XLogPullerAsync<XLogPuller>
	/**
	 * @brief FIXME: описание
	 */
	-(ssize_t) recv;

	/**
	 * @brief FIXME: описание
	 */
	-(ssize_t) recv_row;

	/**
	 * @brief Прервать загрузку
	 */
	-(void) abort_recv;
@end

//
// Предварительное объявление протоколов
//
@protocol Executor;

/**
 * @brief Протокол обработки записей из журнала
 *
 * Добавить сюда prepare_remote_row
 */
@protocol RecoverRow
	/**
	 * @brief Применить загруженную запись к шарду
	 */
	-(void) recover_row:(struct row_v12*)_row;
@end

/**
 * @brief Протокол взаимодействия с шардом
 *
 * @warning Поскольку в Objective-C все методы протокола или класса являются
 *          виртуальными (в отличии от C++) и, следовательно, вызываются через
 *          таблицу виртуальный функций (которая в Objective-C даже сложнее и
 *          медленнее чем в C++), то желательно все невиртуальные функции,
 *          работающие с интерфейсами и/или классами обявлять как обычные
 *          C-функции, принимающие в качестве первого параметры указатель на
 *          объект класса или интерфейс.
 */
@protocol Shard<RecoverRow>
	/**
	 * @brief Идентификатор шарда
	 */
	-(int) id;

	/**
	 * @brief Номер последней записи, применённой к шарду
	 *
	 * Для POR-шарда или PART-шарда, подключённого к POR-шарду - это номер
	 * последней записи, сохранённой в локальном журнале, для RAFT-шарда или
	 * PART-шарда, подключённого к RAFT-шарду - это номер последней "закоммиченной"
	 * записи.
	 */
	-(i64) scn;

	/**
	 * @brief Данный шард представляет собой заглушку для эмуляции поведения
	 *        предыдущих версий octopus
	 */
	-(bool) is_dummy;

	/**
	 * @brief Шард находится в режиме начальной загрузки данных
	 */
	-(bool) is_loading;

	/**
	 * @brief Движок управления внутренним состоянием шарда
	 */
	-(id<Executor>) executor;

	/**
	 * @brief Время последнего обновления внутреннего состояния шарда
	 *
	 * FIXME: уточнить, может это время создания последней записи, сохранённой
	 *        в журнале.
	 */
	-(ev_tstamp) last_update_tstamp;

	/**
	 * @brief Задержка между созданием записи на мастере шарда и её приходом
	 *        на реплику
	 */
	-(ev_tstamp) lag;

	/**
	 * @brief Проверить, надо ли применять данную запись к шарду
	 *
	 * Данный вызов применяется только при загрузке данных с мастера
	 * для проверки необходимости сохранять данную запись в локальном
	 * журнале.
	 */
	-(int) prepare_remote_row:(struct row_v12*)_row offt:(int)_offt;

	/**
	 * @brief Статус сверки накопленных контрольных сумм в текстовом
	 *        представлении
	 */
	-(const char*) run_crc_status;

	/**
	 * @brief Запустить сохранение накопленной контрольной суммы в журнале
	 */
	-(int) submit_run_crc;

	/**
	 * @brief Время, прошедшее с момента последней сверки накопленной
	 *        контрольной суммы шарда с мастером
	 */
	-(ev_tstamp) run_crc_lag;

	/**
	 * @brief Текущая накопленная контрольная сумма
	 */
	-(u32) run_crc_log;

	/**
	 * @brief Загрузить данные с мастера шарда
	 */
	-(int) load_from_remote;

	/**
	 * @brief Добавить новую запись в шард
	 */
	-(int) submit:(const void*)_data len:(u32)_len tag:(u16)_tag;

	/**
	 * @brief Текущий статус шарда
	 */
	-(const char*) status;

	/**
	 * @brief Обновить текущий статус шарда
	 */
	-(void) status_update:(const char*)_fmt, ...;

	/**
	 * @brief Является ли данный инстанс мастером шарда
	 */
	-(bool) master;

	/**
	 * @brief Является ли данный шард репликой
	 *
	 * FIXME: посмотреть необходимость данного метода. Может можно обойтись одним
	 *        методом - master или сделать данный метод невиртуальным.
	 */
	-(bool) is_replica;

	/**
	 * @brief Перенастроить шард в соответствии с его конфигурацией
	 */
	-(void) adjust_route;

	/**
	 * @brief Текущая конфигурация шарда
	 *
	 * Для RAFT-шарда соответствует текущему закоммиченому состоянию шарда.
	 */
	-(struct shard_op*) snapshot_header;

	/**
	 * @brief Сохранить текущую конфигурацию шарда в снапшоте
	 *
	 * FIXME: посмотреть, нельзя ли сделать данный метод невиртуальным.
	 */
	-(struct row_v12*) snapshot_write_header:(XLog*)_snap;

	/**
	 * @brief Сообщить шарду, что загружена последняя на текущий момент
	 *        запись журнала и ему можно настроится
	 */
	-(void) wal_final_row;
@end

/**
 * @brief FIXME: описание
 */
@protocol RecoveryState
	/**
	 * @brief FIXME: описание
	 */
	-(i64) lsn;

	/**
	 * @brief Запросить интерфейс шарда с заданным идентификатором
	 */
	-(id<Shard>) shard:(unsigned)_id;
@end

/**
 * @brief FIXME: описание
 */
@protocol Executor
	-(id) init;
	/**
	 * @brief Установить для объекта, управляющего состоянием шарда,
	 *        шард, который им управляет
	 *
	 * FIXME: в качестве параметра протокол должен принимать не конкретный
	 *        класс, реализующий протокол, а неопределённых класс, реализующий
	 *        протокол - id<Shard>.
	 */
	-(void) set_shard:(Shard<Shard>*)_obj;
	-(void) apply:(struct tbuf*)_data tag:(u16)_tag;
	-(void) wal_final_row;
	-(void) status_changed;
	-(void) print:(const struct row_v12*)_row into:(struct tbuf*)_buf;
	-(u32) snapshot_estimate;
	-(int) snapshot_write_rows:(XLog*)_snap;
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

@interface XLogPuller : Object<XLogPuller, XLogPullerAsync>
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

@interface SnapWriter: Object
	{
		id<RecoveryState> state;
	}

	-(id) init_state:(id<RecoveryState>)_state;
	-(int) snapshot_write;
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
	 * При ошибке возвращает -1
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

@interface Recovery : Object<RecoveryState, RecoverRow>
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

	/**
	 * @brief Реализация интерфейса RecoveryState
	 */
	/** @{*/
	-(i64) lsn;
	-(id<Shard>) shard:(unsigned)_shard_id;
	/** @}*/

	/**
	 * @brief Журнал для сохранения записей
	 */
	-(id<XLogWriter>) writer;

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

//@class Recovery;

extern Recovery* recovery;

/**
 * @brief Вывод строки снапшота/журнала в заданный буфер с использованием @a _handler
 *        для расшифровки пользовательских данных
 */
void print_row (struct tbuf* _out, const struct row_v12* _row, void (*_handler) (struct tbuf* _out, u16 _tag, struct tbuf* _row));

/**
 * @brief Печать заданного снапшота/журнала на стандартный вывод
 *
 * @warning Не использовать слишком часто! Эта процедура блокирует работу
 *          всего octopus.
 */
int read_log (const char* _filename, void (*_handler) (struct tbuf* _out, u16 _tag, struct tbuf* _row));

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
