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
 * @brief Удаляем заданный список таблиц в отдельной нити
 *
 * @warning Используется только внутри модуля Box при удалении самого
 *          модуля.
 */
void box_meta_drop_osps_fb (va_list _ap);

/**
 * @brief Функция-диспетчер для подготовки изменений структуры БД
 *
 * Модифицировать здесь что либо нельзя, так как потом невозможно будет
 * откатить изменения. Поэтому в prepare делаем только анализ возможности
 * выполнения изменения и запоминаем необходимые параметры (возможно с
 * предварительным созданием заготовки объекта).
 *
 * @warning Используется только внутри модуля Box. Не использовать из
 *          LUA-скриптов.
 */
void box_meta_prepare (struct box_meta_txn* _txn, struct vbuf* _data, const struct iproto* _request);

/**
 * @brief Подтвердить изменения в структуре
 *
 * @warning Используется только внутри модуля Box. Не использовать из
 *          LUA-скриптов.
 */
void box_meta_commit (struct box_meta_txn* _txn);

/**
 * @brief Откатить изменения в структуре
 *
 * @warning Используется только внутри модуля Box. Не использовать из
 *          LUA-скриптов.
 */
void box_meta_rollback (struct box_meta_txn* _txn);

/**
 * @brief Обработчик команд изменения мета-информации
 */
void box_meta_cb (struct net_wbuf* _wbuf, const struct iproto* _request, void* _data);

#endif // __BOX_META_OP_H
