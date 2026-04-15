/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016, 2017 Mail.RU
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
#ifndef __BOX_TUPLE_H
#define __BOX_TUPLE_H

#include <third_party/queue.h>

#include <index.h>
#include <fiber.h>
#include <net_io.h>
#include <octopus_ev.h>
#include <octopus.h>

//
// Предварительное объявление структуры, чтобы можно было объявлять
// указатели на неё. Эти указатели используются только для отладки
//
struct box_op;

/**
 * @brief Коды типов объектов
 */
enum object_type
{
	/**
	 * @brief Обычный объект, размер блока данных которого больше 255 байт
	 */
	BOX_TUPLE = 1,

	/**
	 * @brief Компактный объект, размер блока данных которого меньше 256 байт
	 *
	 * Экономия на каждом объекте по сравнению с BOX_TUPLE составляет 6 байт.
	 */
	BOX_SMALL_TUPLE = 2,

	/**
	 * @brief Список изменений объекта
	 */
	BOX_PHI = 3
};

/**
 * @brief Объект, размер данных которого больше 255 байт
 */
struct box_tuple
{
	/**
	 * @brief Размер блока данных, который начинается с @a data
	 */
	u32 bsize;

	/**
	 * @brief Реальное количество полей объекта
	 */
	u32 cardinality;

	/**
	 * @brief Начало блока данных
	 */
	u8 data[0];
} __attribute__((packed));

/**
 * @brief Указатель на объект, извлекаемый из tnt_object
 *
 * @param[in] obj указатель на tnt_object
 */
#define box_tuple(_obj) ((struct box_tuple*)((_obj) + 1))

/**
 * @brief Полный размер заголовка для обычной записи объекта
 */
#define box_tuple_overhead (sizeof (struct tnt_object) + sizeof (struct box_tuple))

/**
 * @brief Объект, размер данных которого меньше 256 байт
 */
struct box_small_tuple
{
	/**
	 * @brief Размер блока данных, который начинается с @a data
	 */
	u8 bsize;

	/**
	 * @brief Реальное количество полей объекта
	 */
	u8 cardinality;

	/**
	 * @brief Начало блока данных
	 */
	u8 data[0];
} __attribute__((packed));

/**
 * @brief Указатель на объект, извлекаемый из tnt_object
 *
 * @param[in] obj указатель на tnt_object
 */
#define box_small_tuple(_obj) ((struct box_small_tuple*)((_obj) + 1))

/**
 * @brief Полный размер заголовка для компактной записи объекта
 */
#define box_small_tuple_overhead (sizeof (struct tnt_object) + sizeof (struct box_small_tuple))

/**
 * @brief Объявляем список (phi_cells), который предназначен для
 *        связывания box_phi_cell
 */
TAILQ_HEAD(phi_cells, box_phi_cell);

/**
 * @brief Список версий объекта, который замещает соответвующий объект
 *        в индексе
 */
struct box_phi
{
	/**
	 * @brief Заголовок, который позволяет подставлять в индекс список версий
	 *        вместо реального объекта
	 */
	struct tnt_object header;

	/**
	 * @brief Указатель на версию объекта, которая была актуальна перед началом
	 *        всей цепочки транзакций
	 *
	 * Данный объект возвращается в индекс при откате цепочки транзакции. При
	 * коммите транзакции в цепочке данный объект заменяется на последний
	 * подтверждённый.
	 */
	struct tnt_object* obj;

	/**
	 * @brief Список всех версий объекта в рамках данного индекса
	 *
	 * Этот список содержит указатели на box_phi_cell, однако ими не владеет.
	 * box_phi_cell'ы являются собственностью box_op'ов. При этом самим box_phi
	 * владеет индекс, в который он добавлен, так как он симулирует обычный
	 * объект как структурой, так и поведением.
	 */
	struct phi_cells cells;

	/**
	 * @brief Указатель на первую операцию, которая изменила данный индекс
	 */
	struct box_op* bop;

	/**
	 * @brief Индекс, в котором находится данный список изменений
	 */
	Index<BasicIndex>* index;
};

/**
 * @brief Получить указатель на структуру box_phi по указателю на её заголовок
 */
#define box_phi(_obj) container_of (_obj, struct box_phi, header)

/**
 * @brief Запись о версии объекта в индексе
 */
struct box_phi_cell
{
	/**
	 * @brief Указатель на версию объекта, которая внесена в индекс в результате
	 *        данной операции
	 */
	struct tnt_object* obj;

	/**
	 * @brief Указатель на список версий объекта в индексе
	 */
	struct box_phi* phi;

	/**
	 * @brief Операция, которая привела к появлению данной версии объекта
	 */
	struct box_op* bop;

	/**
	 * @brief Поле для связывания в список всех версий одного объекта в рамках
	 *        индекса
	 */
	TAILQ_ENTRY(box_phi_cell) phi_link;

	/**
	 * @brief Поле для связывания в список всех версий объекта для всех
	 *        изменений индексов, которые были сделаны одной операцией
	 */
	TAILQ_ENTRY(box_phi_cell) bop_link;
};

/**
 * @brief Выбросить исключение о неверном типе объекта
 */
void __attribute__((noreturn)) bad_object_type (void);

/**
 * @brief Распределить память для объекта с заданным числом полей
 *
 * @param[in] _cardinality число полей
 * @param[in] _size общий размер данных
 *
 * Следует обратить внимание, что памятью обычного объекта управляем с
 * помощью подсчёта ссылок, а памятью компактного объекта --- без этого
 * механизма. Это сделано для того, чтобы ещё на 4 байта уменьшить размер
 * памяти, занимаемой компактным объектом.
 *
 * Использование подсчёта ссылок для управления памятью для больших объектов
 * позволяет уменьшить нагрузку на память при отправке записей через net_buf,
 * записывая в буфер не копию записи а только ссылку на неё (см. net_wbuf_add_tuple).
 * Эта ссылка будет удалена сразу после отправки, соответственно будет удалена
 * и сама запись если на неё не останется больше ссылок.
 */
struct tnt_object* tuple_alloc (unsigned _cardinality, unsigned _size);

/**
 * @brief Удалить объект из памяти
 */
void tuple_free (struct tnt_object* _obj);

/**
 * @brief Проверка объекта на валидность
 *
 * Объект считается валидным, если его размер, записанный в соответствующем поле
 * совпадает с размером, посчитанным по его полям.
 */
int tuple_valid (struct tnt_object* _obj);

/**
 * @brief Размер объекта
 *
 * Работает только для реальных объектов, для списков версий (box_phi) не
 * работает.
 */
int tuple_bsize (struct tnt_object* _obj);

/**
 * @brief Количество полей объекта
 *
 * Для box_phi возвращает количество полей первой версии объекта (это может быть
 * либо объект от предыдущего коммита, либо первый добавленный объект, если объекта
 * на момент завершения предыдущего коммита не существовало).
 */
int tuple_cardinality (struct tnt_object* _obj);

/**
 * @brief Данные объекта
 *
 * Для box_phi возвращает данные первой версии объекта (это может быть либо объект
 * от предыдущего коммита, либо первый добавленный объект, если объекта на момент
 * завершения предыдущего коммита не существовало).
 */
void* tuple_data (struct tnt_object* _obj);

/**
 * @brief Получить указатель на начало следующего поля объекта
 */
const void* next_field (const void* _f);

/**
 * @brief Общий размер объекта, посчитанный по включённым в него полям
 */
ssize_t fields_bsize (u32 _cardinality, const void* _data, u32 _len);

/**
 * @brief Поле объекта по заданному индексу (начиная с 0)
 *
 * @param[in] _obj объект
 * @param[in] _i индекс поля
 */
const void* tuple_field (struct tnt_object* _obj, int _i);

/**
 * @brief Добавить объект в буфер вывода
 */
const void* net_wbuf_add_tuple (struct net_wbuf* _wbuf, struct tnt_object* _obj);

/**
 * @brief Создать структуру box_phi для заданных индекса, объекта и операции
 */
struct box_phi* phi_alloc (Index<BasicIndex>* _index, struct tnt_object* _obj, struct box_op* _bop);

/**
 * @brief Создать новую версию объекта и включить её в список версий в индексе
 *
 * В список изменений, сделанных операцией данная версия не включается, это
 * нужно делать отдельно.
 */
struct box_phi_cell* phi_cell_alloc (struct box_phi* _phi, struct tnt_object* _obj, struct box_op* _bop);

/**
 * @brief Удалить заданный список версий
 *
 * Удаляет только заголовок списка версий, сами версии не удаляет, так как
 * они входят в состав операции, а не списка версий.
 */
void phi_free (struct box_phi* _phi);

/**
 * @brief Удалить заданную версию
 */
void phi_cell_free (struct box_phi_cell* _cell);

/**
 * @brief Первый актуальный объект для данного объекта в списке версий
 *
 * Возвращается либо объект до начала изменений, либо первый актуальный объект
 * в рамках сделанных изменений. Нужно учитывать, что при частичном коммите
 * списка изменений данный объект будет меняться.
 */
struct tnt_object* phi_obj (struct tnt_object* _obj);

/**
 * @brief Первая версия объекта индекса в рамках данной транзакции
 *
 * Может вернуть NULL, если объекта до начала выполнения операции не
 * существовало.
 */
struct tnt_object* phi_left (struct tnt_object* _obj);

/**
 * @brief Последняя версия объекта индекса в рамках данной транзакции
 *
 * Может вернуть NULL, если в результате выполнения операции он был
 * удалён.
 */
struct tnt_object* phi_right (struct tnt_object* _obj);

/**
 * @brief Альтернативное название функции phi_left
 */
struct tnt_object* tuple_visible_left (struct tnt_object* _obj);

/**
 * @brief Альтернативное название функции phi_right
 */
struct tnt_object* tuple_visible_right (struct tnt_object* _obj);

/**
 * @brief Проверка соответствия объекта индексу
 *
 * Применимо только к реальным объектам, не к спискам версий.
 */
bool tuple_match (const struct index_conf* _ic, struct tnt_object* _obj);

/**
 * @brief Инициализация аллокатора памяти для структур box_phi и box_phi_cell
 */
void phi_cache_init (void);

#endif // __BOX_TUPLE_H
