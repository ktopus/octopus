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
#ifndef __LOG_IO_REMOTE_H
#define __LOG_IO_REMOTE_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io.h>
#import <log_io_puller.h>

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
		id<Shard> m_shard;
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

#endif
