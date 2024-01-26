/**
 * @file
 * @brief Реализация выполнения операций над структурой данных
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#ifndef __BOX_META_OP_H
#define __BOX_META_OP_H

#import <index.h>

#import <mod/box/common.h>
#import <mod/box/box.h>

/**
 * @brief Удалить заданный список таблиц
 */
void box_meta_drop_osps (struct object_space** _osps, int _count, u32 _blimit);

/**
 * @brief Удаляем заданный список таблиц в отдельной нити
 */
void box_meta_drop_osps_fb (va_list _ap);

/**
 * @brief Функция-диспетчер для подготовки изменений структуры БД
 *
 * Модифицировать здесь что либо нельзя, так как потом невозможно будет
 * откатить изменения. Поэтому в prepare делаем только анализ возможности
 * выполнения изменения и запоминаем необходимые параметры (возможно с
 * предварительным созданием заготовки объекта).
 */
void box_meta_prepare (struct box_meta_txn* _txn, struct tbuf* _data, struct iproto* _request);

/**
 * @brief Подтвердить изменения в структуре
 */
void box_meta_commit (struct box_meta_txn* _txn);

/**
 * @brief Откатить изменения в структуре
 */
void box_meta_rollback (struct box_meta_txn* _txn);

/**
 * @brief Обработчик команд изменения мета-информации
 */
void box_meta_cb (struct netmsg_head* _wbuf, struct iproto* _request);

/**
 * @brief Удалить все данные из заданной таблицы заданного шарда
 *
 * Данная функция является частью OCTOPUS/BOX LUA API, однако должна
 * выполняться вне транзакции модификации данных.
 *
 * @param[in] _id идентификатор шарда, для которого вызвана процедура
 * @param[in] _n идентификатор таблицы
 *
 * @return -1 - команда запущена из LUA-процедуры внутри транзакции;
 *         -2 - идентификатор шарда вне диапазона;
 *         -3 - идентификатор таблицы вне диапазона;
 *         -4 - шарда с заданным идентификатором не существует;
 *         -5 - с заданным шардом не связан никакой модуль;
 *         -6 - заданой таблицы не существует;
 *         -7 - шард является репликой;
 *         -8 - команду выполнить не удалось (смотри лог);
 *          0 - очистка таблицы выполнена успешно.
 */
int box_meta_truncate (u16 _sid, int _n);

#endif // __BOX_META_OP_H
