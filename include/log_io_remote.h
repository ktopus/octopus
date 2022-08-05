/*
 * FIXME: данный файл будет удалён, пока используется для референса
 */
#ifndef LOG_IO_REMOTE_H
#define LOG_IO_REMOTE_H

#include <config.h>

#include <stdio.h>
#include <limits.h>

#include <objc.h>
#include <util.h>
#include <net_io.h>
#include <iproto.h>

#import <log_io.h>
#import <log_io_puller.h>

//
// Здесь нам нужна реализация двух загрузчиков:
//     1. реализующий загрузку начального состояния с заданного сервера
//

/**
 * @brief Загрузчик записей журнала с заданного инстанса
 *
 * Загружает все записи журнала за один раз и завершает работу. Не
 * выполняется запись в локальный журнал.
 */
@interface XLogRemoteReader : Object
	{
		/**
		 * @brief Обработчик загруженных записей
		 */
		id<RecoveryRow> m_recovr;
	}

	/**
	 * @brief Инициализация интерфейса обработки загруженных записей
	 */
	-(id) init_recovery:(id<RecoveryRow>)_recovr;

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
		WLogPuller* m_puller;

		/**
		 * @brief Сигнализатор изменения параметров соединения с мастером
		 */
		struct mbox_void_ptr m_mbox;

	@public
		/**
		 * @brief Шард, для которого загружаются данные с мастера
		 */
		id<RecoveryRow> m_recovr;
	}

	/**
	 * @brief Инициализация репликатора
	 */
	-(id) init_recovery:(id<RecoveryRow>)_recovr;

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
