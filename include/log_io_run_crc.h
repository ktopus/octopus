/*
 * Copyright (C) 2015 Mail.RU
 * Copyright (C) 2015 Yuriy Vostrikov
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
#ifndef __LOG_IO_RUN_CRC_H
#define __LOG_IO_RUN_CRC_H

#include <config.h>
#include <iproto.h>

/**
 * @brief Запись в истории расчёта контрольных сумм
 */
struct run_crc_entry
{
	/**
	 * @brief SCN до которого рассчитана данная контрольная сумма
	 */
	i64 scn;

	/**
	 * @brief Значение контрольной суммы
	 */
	u32 value;
} __attribute__((packed));

/**
 * @brief История расчёта/сверки контрольных сумм
 */
struct run_crc
{
	/**
	 * @brief Кольцевой буфер для хранения расчитанных контрольных сумм
	 *
	 * Размер буфера должен быть больше чем cfg.wal_writer_inbox_size
	 */
	struct run_crc_entry hist[512];

	/**
	 * @brief Общий счётчик сохранённых в буфере контрольных сумм
	 */
	int i;

	/**
	 * @brief Признак того, что при сверке контрольных сумм возникло
	 *        расхождение
	 */
	bool mismatch;

	/**
	 * @brief Время последней сверки контрольных сумм
	 */
	ev_tstamp verify_tstamp;
};

/**
 * @brief Добавить к ранее расчитанной контрольной сумме новые данные
 *
 * @param[inout] _crc указатель на контрольную сумму
 * @param[in] _tag тэг записи
 * @param[in] _data данные по которым считается контрольная сумма
 * @param[in] _len размер данных
 */
void run_crc_calc (u32* _crc, u16 _tag, const void* _data, int _len);

/**
 * @brief Сохранить запись в истории расчёта/сверки контрольных сумм
 *
 * @param[inout] _run_crc история расчёта/сверки контрольных сумм
 * @param[in] _entry новая запись, которую надо сохранить в истории
 */
void run_crc_record (struct run_crc* _run_crc, struct run_crc_entry _entry);

/**
 * @brief Выполнить проверку контрольной суммы, сохранённой в журнале по
 *        заданной истории расчёта/сверки
 *
 * @param[inout] _run_crc история расчёта/сверки контрольных сумм
 * @param[in] _buf запись о контрольной сумме их журнала
 */
void run_crc_verify (struct run_crc* _run_crc, struct tbuf* _buf);

/**
 * @brief Время, прошедшее с момента последней сверки накопленной
 *        контрольной суммы
 */
ev_tstamp run_crc_lag (struct run_crc* _run_crc);

/**
 * @brief Статус сверки накопленных контрольных сумм в текстовом
 *        представлении
 */
const char* run_crc_status (struct run_crc* _run_crc);

#endif
