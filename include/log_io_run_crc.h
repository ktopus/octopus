/**
 * @file
 * @brief Модуль расчёта и проверки накопительных контрольных сумм
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#ifndef LOG_IO_RUN_CRC_H
#define LOG_IO_RUN_CRC_H

#include <config.h>

#include <octopus_ev.h>

/**
 * @brief Запись в истории расчёта контрольных сумм
 */
struct run_crc_entry
{
	/**
	 * @brief @a ssn до которого рассчитана данная контрольная сумма
	 */
	u64 ssn;

	/**
	 * @brief Значение накопленной контрольной суммы
	 */
	u32 value;
} __attribute__((packed));

/**
 * @brief История расчёта/сверки контрольных сумм
 */
struct run_crc_log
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
	 * @brief Признак того, что при сверке контрольных сумм возникло расхождение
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
 * @param[inout] _crc указатель на накопленную контрольную сумму
 * @param[in] _len размер данных
 * @param[in] _data данные по которым считается контрольная сумма
 */
void run_crc_calc (u32* _crc, u32 _len, const void* _data);

/**
 * @brief Сохранить запись в истории расчёта/сверки контрольных сумм
 *
 * @param[inout] _run_crc история расчёта/сверки контрольных сумм
 * @param[in] _entry новая запись, которую надо сохранить в истории
 */
void run_crc_record (struct run_crc_log* _run_crc_log, struct run_crc_entry* _entry);

/**
 * @brief Выполнить проверку заданной контрольной суммы
 */
void run_crc_verify (struct run_crc_log* _run_crc_log, u64 _ssn, u32 _run_crc, u32 _run_crc_mod);

/**
 * @brief Выполнить проверку контрольной суммы, сохранённой в журнале по
 *        заданной истории расчёта/сверки
 *
 * @param[inout] _run_crc история расчёта/сверки контрольных сумм
 * @param[in] _buf запись о контрольной сумме из журнала
 */
void run_crc_verify_by_data (struct run_crc_log* _run_crc_log, u32 _len, const void* _data);

/**
 * @brief Время, прошедшее с момента последней сверки накопленной контрольной
 *        суммы
 *
 * FIXME: добавить в статистику по шарду?
 */
ev_tstamp run_crc_lag (struct run_crc_log* _run_crc_log);

/**
 * @brief Статус сверки накопленных контрольных сумм в текстовом представлении
 */
const char* run_crc_status (struct run_crc_log* _run_crc_log);

#endif
