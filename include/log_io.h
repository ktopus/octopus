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

#import <log_io_xlog.h>

enum port_type
{
	PORT_PRIMARY,
	PORT_REPLICATION
};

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
 * FIXME: может перенести сюда prepare_remote_row из Shard?
 */
@protocol RecoverRow
	/**
	 * @brief Применить запись к объекту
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
	 * @brief @a scn записи, начиная с которого нужно получить записи
	 *        с мастера
	 */
	-(i64) handshake_scn;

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
 * @brief Протокол, который должен реализовать модуль управления состоянием
 *        шарда
 */
@protocol Executor
	/**
	 * @brief Шард, с которым связан данный модуль
	 */
	-(id<Shard>) shard;

	/**
	 * @brief Связать модуль с шардом, частью которого он является
	 */
	-(void) set_shard:(id<Shard>)_obj;

	/**
	 * @brief Изменить состояние модуля в соответствии с переданными данными
	 */
	-(void) apply:(struct tbuf*)_data tag:(u16)_tag;

	/**
	 * @brief Вывести заданную записи в текстовом предаставлении в буфер
	 */
	-(void) print:(const struct row_v12*)_row into:(struct tbuf*)_buf;

	/**
	 * @brief Шард закончил загрузку данных из журнала и модуль может выполнить
	 *        отложенные операции
	 */
	-(void) wal_final_row;

	/**
	 * @brief Шард закончил загрузку данных из снапшота и модуль может выполнить
	 *        отложенные операции
	 */
	-(void) snap_final_row;

	/**
	 * @brief Статус шарда изменён
	 */
	-(void) status_changed;

	/**
	 * @brief Запросить модуль о количестве записей, которые будут сохранены в
	 *        снапшоте при вызове snapshot_write_rows:
	 */
	-(u32) snapshot_estimate;

	/**
	 * @brief Сохранить состояние модуля в виде записей в заданном снапшоте
	 */
	-(int) snapshot_write_rows:(XLog*)_snap;

	/**
	 * @brief FIXME: разобраться что это и зачем нужно
	 */
	-(int) snapshot_fold;
@end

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
 * @brief Общий размер структуры shard_op
 *
 * Передаём как void*, чтобы не заниматься приведением типов при работе
 * с буфером или указателем на struct shard_op.
 */
size_t sopsz (void* _sop);

/**
 * @brief Индекс пира в данной конфигурации шарда
 */
int peer_idx (const struct shard_op* _sop, const char* _peer);

/**
 * @brief Поменять местами два пира в заданной конфигурации
 */
void swap (struct shard_op* _sop, int _i, int _j);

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

/**
 * @brief Преобразовать заданное имя пира в адрес
 */
const struct sockaddr_in* peer_addr (const char* _name, enum port_type _port_type);

#endif
