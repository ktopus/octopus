/**
 * @file
 * @brief Синхронизатор/параллелизатор загрузки данных в шарды
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __LOG_IO_SLOCKER_H
#define __LOG_IO_SLOCKER_H

#include <config.h>

#include <log_io.h>

/**
 * @brief Синхронизатор/параллелизатор загрузки данных через recover_row
 *        в шарды
 *
 * В процессе обработки записей если recover_row шарда вернул NULL, то загрузка
 * данных для этого шарда в источнике будет остановлена. В этом случае
 * данная функция вернёт NULL и в вызывающей процедуре загрузки нужно проверить
 * не все ли шарды в источнике оказались отфильтрованными и может нужно вообще
 * прекратить грузить данные через этот источник.
 *
 * По сути данный модуль является частью реализации пула загрузчиков и больше
 * нигде не используется.
 */
const struct row_v14* slocker_recover_row (u16 _sid, const struct row_v14* _row, id<WLogReaderState> _source);

#endif
