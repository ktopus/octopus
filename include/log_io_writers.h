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
#ifndef __LOG_IO_WRITERS_H
#define __LOG_IO_WRITERS_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io_xlog.h>

#define WAL_PACK_MAX 1024

/**
 * @brief Заголовок пакета данных для сохранения записей в журнале
 */
struct wal_request
{
	/**
	 * @brief Общий размер пакета данных
	 */
	u32 packet_len;

	/**
	 * @brief Число записей в пакете
	 */
	u32 row_count;

	/**
	 * @brief Номер пакета в очереди на сохранение
	 */
	i64 seq;

	/**
	 * @brief Эпоха, в которой был сформирован пакет
	 */
	i64 epoch;
} __attribute__((packed));

/**
 * @brief Пакет данных для сохранения записей в журнал
 *
 * Поля @a seq и @a epoch дублируются в пакете и запросе, так как
 * непосредственно ппосле успешной отправки запроса его память может
 * быть удалена из буфера, а нам нужно проверить корректность ответа.
 */
struct wal_pack
{
	TAILQ_ENTRY(wal_pack) link;

	/**
	 * @brief Заголовок пакета
	 */
	struct wal_request* request;

	/**
	 * @brief Номер пакета в очереди на сохранение
	 */
	i64 seq;

	/**
	 * @brief Эпоха, в которой был сформирован пакет
	 */
	i64 epoch;

	/**
	 * @brief Нить, для которой формируется пакет и которой надо будет
	 *        передать результат сохранения пакета в журнале
	 */
	struct Fiber* fiber;

	/**
	 * @brief Последняя добавленная в пакет запись
	 *
	 * Это указатель на заголовок записи в пакете, а не переданный в
	 * wal_pack_append_row! Он нужен, чтобы корректно исправить размер
	 * записи при добавлении данных с помощью wal_pack_append:data:len.
	 */
	struct row_v12* row;
};

/**
 * @brief Результат сохранения записей в журнале
 */
struct wal_reply
{
	/**
	 * @brief Общий размер результата
	 *
	 * Уже не актуально, так как результат всегда имеет один и тот же размер,
	 * однако для контроля обмена данными оставим.
	 */
	u32 packet_len;

	/**
	 * @brief Число успешно сохранённых в журнале записей
	 */
	u32 row_count;

	/**
	 * @brief Номер пакета в очереди, к которому относится данный результат
	 */
	i64 seq;

	/**
	 * @brief Эпоха, в которой сформирован данный результат
	 */
	i64 epoch;

	/**
	 * @brief @a lsn последней успешно сохранённой записи в журнале для
	 *        пакета
	 *
	 * Используется для упрощения внешнего кода и проверок.
	 */
	i64 lsn;

	/**
	 * @brief @a scn последней успешно сохранённой записи в журнале для
	 *        пакета
	 *
	 * Используется для упрощения внешнего кода и проверок.
	 */
	i64 scn;
} __attribute__((packed));

/**
 * @brief Протокол записи в журнал
 *
 * Реализации данного протокола никак не модифицируют @a scn записей, переданных
 * для сохранения, за это отвечает внешний код.
 *
 * Следует учитывать, что нулевое значение @a scn используется для указания на
 * то, что шард, который соответствует данной записи больше не присутствует на
 * данном инстансе и его состояние можно сбросить. Такая запись не сохраняется
 * в журнале и играет чисто управляющую роль. Кроме идентификатора шарда поля
 * tag и len такой записи должны быть установлены в 0 (это используется для
 * внутреннего контроля правильности написания внешнего кода).
 */
@protocol XLogWriter
	/**
	 * @brief @a lsn последней сохранённой в журнале записи
	 */
	-(i64) lsn;

	/**
	 * @brief Начать формирование пакета записей для сохранения в журнале
	 */
	-(void) wal_pack_prepare:(struct wal_pack*)_pack;

	/**
	 * @brief Добавить новую запись в пакет
	 *
	 * @return количество записей, которые ещё можно добавить в пакет
	 */
	-(u32) wal_pack_append:(struct wal_pack*)_pack row:(struct row_v12*)_row;

	/**
	 * @brief Добавить дополнительные данные к предыдущей записи в пакете
	 */
	-(void) wal_pack_append:(struct wal_pack*)_pack data:(const void*)_data len:(size_t)_len;

	/**
	 * @brief Запустить сохранение сформированного пакета записей в журнале
	 *        с ожиданием подтверждения
	 *
	 * Журнал может сохранить не все заданные в пакете записи, но при этом
	 * сохраняет все записи в пакете только целиком и строго в порядке их
	 * добавления в пакет. Поэтому если данные метод вернул reply->row_count
	 * больше нуля, то это значит, что из пакета сохранены все записи с
	 * индексами в диапазоне [0, reply->row_count[.
	 *
	 * Если при сохранении пакета возникли ошибки, то все последующие пакеты
	 * в данной эпохе так же не будут сохранены и для ждущих их сохранение
	 * нитей придёт отказ (reply->row_count == 0).
	 */
	-(const struct wal_reply*) wal_pack_submit:(struct wal_pack*)_pack;
@end

/**
 * @brief Протокол, который позволяет при открытии журнала инициализировать
 *        его начальное состояние
 */
@protocol RecoveryState
	/**
	 * @brief Текущий @a lsn, которым закончилась запись в предыдущем
	 *        сеансе работы программы
	 *
	 * Инициализируется при загрузке данных программы из снапшота и
	 * следующих за ним журналов.
	 */
	-(i64) lsn;

	/**
	 * @brief Запросить @a scn шарда с заданным идентификатором
	 */
	-(i64) scn:(unsigned)_id;
@end

/**
 * @brief Создать объект для сохранения записей в журнал без реальной
 *        записи только с подсчётом числа записей
 */
id<XLogWriter> xlog_writer_dummy (i64 _lsn);

/**
 * @brief Создать объект для сохранения записей в журнал с начальным
 *        состоянием журнала и шардов
 */
id<XLogWriter> xlog_writer_xlog (i64 _lsn, id<RecoveryState> _state);

/**
 * @brief Запустить сохранение снапшота
 *
 * Данная функция работает в синхронном режиме с периодическим засыпанием
 * и блокировкой всего процесса, чтобы дать поработать с диском другим
 * процессам (не нитям!).
 *
 * Перед запуском сохранения снапшота следует форкнуть текущий процесс,
 * чтобы зафиксировать состояние шардов и дать основному процессу
 * продолжить нормальную обработку запросов.
 */
int snap_write ();

#endif
