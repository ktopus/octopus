/*
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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
#ifndef __LOG_IO_POR_H
#define __LOG_IO_POR_H

#import <log_io_remote.h>
#import <log_io_shard.h>

/**
 * @brief Шард с асинхронной репликацией по командам пользователя
 *
 * Данный класс реализует два типа шардов: шард с набором мастер/реплики,
 * каждый инстанс в котором содержит полную копию данных шарда и шард
 * состоящий из одной реплики, которая содержит неполный и/или преобразованный
 * набор данных мастера, который для данного шарда указывается, но только
 * как источник данных. Причём "частичная" реплика создаётся в том же слоте,
 * что и оригинальный шард, но на инстансе, который не входит в список
 * пиров оригинального шарда.
 *
 * FIXME: надо отделить реализацию PART в отдельный класс. PART должен
 *        работать как с POR, так и с RAFT шардами реализуя логику обработки
 *        записей RAFT по его логике (с отложенным коммитом). Поскольку
 *        для обработки записей RAFT нельзя пропускать записи в журнале
 *        PART-шард должен полностью реплицировать данные шарда с мастера
 *        и реализовывать фильтрацию записей только перед их пременением
 *        к шарду вызовом LUA-функции фильтрации на том инстансе, где
 *        размещён PART-шард. Так же необходимо дать возможность настраивать
 *        данную функцию при создании шарда. Это гораздо гибче, чем текущая
 *        схема с одной единственной функцией, которая к тому же должна быть
 *        расположена на мастер POR-шарда, к которому подключён PART-шард.
 */
@interface POR : Shard<Shard>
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
		 * @brief Номер, присвоенный последней созданной, но возможно ещё
		 *        сохранённой записи
		 *
		 * Все новые записи получают следующий номер, основываясь на
		 * приращении данного счётчика, чтобы гарантировать что @a scn
		 * записей будут представлять собой монотонно возрастающую
		 * последовательность.
		 *
		 * Счётчик @a scn шарда будет корректироваться по мере получения
		 * подтверждения о сохранении записей в журнале по их @a scn.
		 */
		i64 wet_scn;

		/**
		 * @brief Значение счётчика записей, загруженных с мастера
		 *
		 * @a m_remote_scn может как опережать собственный SCN шарда, так
		 * и отставать от него (если частичная реплика предназначена для
		 * хранения преобразованных, а не отфильтрованных записей и в них
		 * проскакивают записи управления самой частичной репликой)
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
	-(id) init_id:(int)_shard_id scn:(i64)_scn sop:(const struct shard_op*)_sop dummy:(bool)_dummy;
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

#endif
