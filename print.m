/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2016 Yuriy Vostrikov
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
#include <util.h>
#include <vbuf.h>
#include <log_io.h>
#include <fiber.h>
#include <say.h>

#include <log_io.h>
#include <log_io_reader.h>

#include <mod/box/common.h>
#include <mod/box/op.h>
#include <mod/box/box.h>
#include <mod/box/print.h>

#include <sysexits.h>

/**
 * @brief Формат по умочанию
 */
static const char* g_fmt_ini = "@";

/**
 * @brief Вспомогательная переменная для анализа формата
 */
static const char* g_fmt;

/**
 * @brief Проверка необходимости экранирования символа при печати
 */
static int
quote (int _c)
{
	return !((0x20 <= _c) && (_c < 0x7f) && !((_c == '"') || (_c == '\\')));
}

/**
 * @brief Вывести в буфер заданное поле {длина, значение} в соответствии
 *        с форматом
 */
static void
field_print (struct vbuf* _out, const void* _f, bool _sep)
{
	//
	// Размер поля для вывода с одновременной перемоткой указателя поля
	// на начало данных
	//
	uint32_t size = 0;
	_f = varint32_load (_f, &size);

	//
	// Символ формата
	//
	char c = *g_fmt;
	//
	// Если строка формата не полностью обработана, то сдвигаемся к
	// следующему символу, иначе последний символ формата будет работать
	// для всех выводимых далее полей
	//
	if (*(g_fmt + 1) != '\0')
		++g_fmt;

	//
	// Если в качестве формата печати поля задан пробел, то данное поле не выводим
	//
	if (c == ' ')
		return;

	//
	// Выводим разделитель если задано
	//
	if (_sep)
		vbuf_append_lit (_out, ", ");

	//
	// В зависимости от формата вывода поля
	//
	switch (c)
	{
		//
		// Вывод целого со знаком
		//
		case 'i':
			//
			// В зависимости от битности числа
			//
			switch (size)
			{
				case 1: // 8 бит
					vbuf_puti (_out, *(i8*)_f);
					break;

				case 2: // 16 бит
					vbuf_puti (_out, *(i16*)_f);
					break;

				case 4: // 32 бита
					vbuf_puti (_out, *(i32*)_f);
					break;

				case 8: // 64 бита
					vbuf_putl (_out, *(i64*)_f);
					break;

				default:
					vbuf_printf (_out, "<invalid int size>");
					break;
			};
			break;

		//
		// Вывод целого без знака
		//
		case 'u':
			//
			// В зависимости от битности числа
			//
			switch (size)
			{
				case 1: // 8 бит
					vbuf_putu (_out, *(u8*)_f);
					break;

				case 2: // 16 бит
					vbuf_putu (_out, *(u16*)_f);
					break;

				case 4: // 32 бита
					vbuf_putu (_out, *(u32*)_f);
					break;

				case 8: // 64 бита
					vbuf_putul (_out, *(u64*)_f);
					break;

				default:
					vbuf_printf (_out, "<invalid int size>");
					break;
			};
			break;

		//
		// Вывод строки с экранированием символов
		//
		case 's':
			vbuf_putc (_out, '"');
			while (size-- > 0)
			{
				if (quote (*(u8*)_f))
				{
					vbuf_append_lit (_out, "\\x");
					vbuf_putx (_out, *(char*)_f++);
				}
				else
				{
					vbuf_putc (_out, *(char*)_f++);
				}
			}
			vbuf_putc (_out, '"');
			break;

		//
		// Вывод данных в шестнадцатеричном представлении
		//
		case 'x':
			vbuf_putxs (_out, _f, size);
			break;

		//
		// Вывод беззнакового 16 или 32 разрядного целого в формате:
		//    <значение числа>:<память под значение в виде строки с экранированием символов>
		//
		// Поля других размеров выводятся как текст с экранированием символов
		//
		case '@':
			if (size == 2)
			{
				vbuf_putu (_out, *(u16*)_f);
				vbuf_putc (_out, ':');
			}
			else if (size == 4)
			{
				vbuf_putu (_out, *(u32*)_f);
				vbuf_putc (_out, ':');
			}

			vbuf_putc (_out, '"');
			while (size-- > 0)
			{
				if (quote (*(u8*)_f))
				{
					vbuf_append_lit (_out, "\\x");
					vbuf_putx (_out, *(char*)_f++);
				}
				else
				{
					vbuf_putc (_out, *(char*)_f++);
				}
			}
			vbuf_putc (_out, '"');
			break;

		default:
			vbuf_printf (_out, "<invalid format symbol '%c'>", (int)c);
			break;
	}
}

/**
 * @brief Вывод полей записи в буфер в соответствии с форматом
 *
 * @param[out] _b буфер для вывода
 * @param[in]  _c количество полей
 * @param[in]  _f указатель на первое поле
 */
static void
tuple_data_print (struct vbuf* _b, u32 _c, const void* _f)
{
	g_fmt = g_fmt_ini;
	for (size_t i = 0; i < _c; _f = next_field (_f), ++i)
		field_print (_b, _f, i > 0);
}

void*
tuple_print(struct vbuf* _out, u32 _c, void* _f)
{
	assert (_out);

	vbuf_putc (_out, '<');
	tuple_data_print (_out, _c, _f);
	vbuf_putc (_out, '>');

	return _out->ptr;
}

/**
 * @brief Печать в буфер записи из xlog
 */
static void*
xlog_print (struct vbuf* _out, u16 _op, struct vbuf* _b)
{
	assert (_out);

	//
	// Флаги операции. Вынесены отдельно для того, чтобы можно было
	// использовать в операциях DELETE, DELETE_1_3
	//
	u32 flags = 0;

	//
	// Код таблицы
	//
	u32 n = vbuf_read_u32 (_b);

	switch (_op)
	{
		case INSERT:
		{
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			flags           = vbuf_read_u32(_b);
			u32 cardinality = vbuf_read_u32(_b);
			u32 data_len    = vbuf_len(_b);
			void* data      = vbuf_read_bytes (_b, data_len);

			vbuf_printf (_out, "flags:%08X ", flags);
			if (fields_bsize (cardinality, data, data_len) == data_len)
				tuple_print (_out, cardinality, data);
			else
				vbuf_printf (_out, "<CORRUPT TUPLE>");
			break;
		}

		case DELETE:
			flags = vbuf_read_u32 (_b);
		case DELETE_1_3:
		{
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			u32 key_cardinality = vbuf_read_u32 (_b);
			u32 key_bsize       = vbuf_len (_b);
			void* key           = vbuf_read_bytes (_b, key_bsize);

			if (fields_bsize (key_cardinality, key, key_bsize) != key_bsize)
			{
				vbuf_printf(_out, "<CORRUPT KEY>");
				break;
			}

			if (_op == DELETE)
				vbuf_printf (_out, "flags:%08X ", flags);
			tuple_print (_out, key_cardinality, key);
			break;
		}

		case UPDATE_FIELDS:
		{
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			flags               = vbuf_read_u32 (_b);
			u32 key_cardinality = vbuf_read_u32 (_b);
			u32 key_bsize       = fields_bsize (key_cardinality, _b->ptr, vbuf_len (_b));
			void* key           = vbuf_read_bytes (_b, key_bsize);
			u32 op_cnt          = vbuf_read_u32 (_b);

			vbuf_printf (_out, "flags:%08X ", flags);
			tuple_print (_out, key_cardinality, key);

			while (op_cnt-- > 0)
			{
				u32 field_no = vbuf_read_u32 (_b);
				u8 op        = vbuf_read_u8 (_b);
				void* arg    = vbuf_read_f (_b);

				vbuf_printf (_out, " [field_no:%i op:", field_no);
				switch (op)
				{
					case 0:
						vbuf_printf (_out, "set ");
						break;

					case 1:
						vbuf_printf (_out, "add ");
						break;

					case 2:
						vbuf_printf (_out, "and ");
						break;

					case 3:
						vbuf_printf (_out, "xor ");
						break;

					case 4:
						vbuf_printf (_out, "or ");
						break;

					case 5:
						vbuf_printf (_out, "splice ");
						break;

					case 6:
						vbuf_printf (_out, "delete ");
						break;

					case 7:
						vbuf_printf (_out, "insert ");
						break;

					default:
						vbuf_printf (_out, "CORRUPT_OP:%i", op);
						break;
				}
				tuple_print (_out, 1, arg);
				vbuf_printf (_out, "] ");
			}
			break;
		}

		case NOP:
			vbuf_printf (_out, "NOP n:%i", n);
			break;

		case CREATE_OBJECT_SPACE:
		{
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			struct index_conf ic = {.n = 0};

			flags           = vbuf_read_u32 (_b);
			u32 cardinality = vbuf_read_i8 (_b);
			index_conf_read (_b, &ic);

			vbuf_printf (_out, "flags:%08X ", flags);
			vbuf_printf (_out, "cardinalty:%i ", cardinality);
			vbuf_printf (_out, "PK: ");
			index_conf_print (_out, &ic);
			break;
		}

		case CREATE_INDEX:
		{
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			struct index_conf ic = {.n = 0};

			flags = vbuf_read_u32 (_b);
			ic.n  = vbuf_read_i8 (_b);
			index_conf_read (_b, &ic);

			vbuf_printf (_out, "flags:%08X ", flags);
			index_conf_print (_out, &ic);
			break;
		}

		case DROP_OBJECT_SPACE:
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			flags = vbuf_read_u32 (_b);
			vbuf_printf (_out, "flags:%08X ", flags);
			break;

		case DROP_INDEX:
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			flags   = vbuf_read_u32 (_b);
			u32 idx = vbuf_read_i8 (_b);

			vbuf_printf (_out, "flags:%08X ", flags);
			vbuf_printf (_out, "index:%i", idx);
			break;

		case TRUNCATE:
			vbuf_printf (_out, "%s n:%i ", box_op_name (_op), n);

			flags = vbuf_read_u32(_b);
			break;

		default:
			vbuf_printf (_out, "unknown wlog op %" PRIi32, _op);
	}

	//
	// Если в буфере остались данные, то выводим их в шестнадцатеричном
	// представлении
	//
	if (vbuf_len (_b) > 0)
		vbuf_printf (_out, ", %i bytes unparsed %s", vbuf_len (_b),
					 vbuf2hex (_b, fiber->pool));

	return _out->ptr;
}

/**
 * @brief Вывод в буфер строки снапшота
 */
static void*
snap_print (struct vbuf* _out, struct vbuf* _row)
{
	assert (_out);

	//
	// Заголовок записи снапшота
	//
	struct box_snap_row* snap = box_snap_row (_row);

	//
	// Выводим данные записи снапшота
	//
	vbuf_printf (_out, "n:%i ", snap->object_space);
	tuple_print (_out, snap->tuple_size, snap->data);

	//
	// Убираем из буфера данные записи, функции печати этого не делают
	//
	vbuf_read_bytes (_row, sizeof (struct box_snap_row));
	vbuf_read_bytes (_row, snap->data_size);

	//
	// Если в буфере остались данные, то выводим их в шестнадцатеричном
	// представлении
	//
	if (vbuf_len (_row) > 0)
		vbuf_printf (_out, ", %i bytes unparsed %s", vbuf_len (_row),
					 vbuf2hex (_row, fiber->pool));

	return _out->ptr;
}

/**
 * @brief Вывод в буфер Tag/Len/Value структуры
 */
static void*
tlv_print (struct vbuf* _out, struct tlv* _tlv)
{
	assert (_out);
	assert (_tlv);

	switch (_tlv->tag)
	{
		//
		// В случае если это последовательность команд, то данные
		// представляют собой последовательность tlv структур
		//
		case BOX_MULTI_OP:
		{
			//
			// Начало и конец блока данных
			//
			const u8* val = _tlv->val;
			const u8* vnd = _tlv->val + _tlv->len;

			//
			// Префикс мульти-операции
			//
			vbuf_printf (_out, "BOX_MULTY { ");

			//
			// Пока не все вложенные tlv-структуры обработаны
			//
			// ВНИМАНИЕ: используем проверку на <, а не на !=, так как
			//           возможен приход невалидных данных, а способа их
			//           распознать нет
			//
			while (val < vnd)
			{
				//
				// Начало вложенной tlv-структуры
				//
				struct tlv* nested = (struct tlv*)val;

				//
				// Рекурсивно вызываем сами себя для обработки вложенной tlv-структуры
				//
				tlv_print (_out, nested);
				//
				// Выводим разделитель tlv-структур
				//
				vbuf_printf (_out, "; ");

				//
				// Переходим к следующей tlv-структуре
				//
				val += sizeof (*nested) + nested->len;
			}

			//
			// Суффикс мульти-операции
			//
			vbuf_printf (_out, " }");
			break;
		}

		//
		// В случае, если tlv-структура содержит одну команду
		//
		case BOX_OP:
			{
				struct vbuf tlv;
				vbuf_ro (&tlv, _tlv->val + 2, _tlv->len - 2);
				xlog_print (_out, *(u16*)_tlv->val, &tlv);
			}
			break;

		default:
			vbuf_printf (_out, "unknown tlv %i", _tlv->tag);
			break;
	}

	return _out->ptr;
}

void*
box_print_row (struct vbuf* _out, u16 _tag, struct vbuf* _data)
{
	assert (_out);
	assert (_data);

	int tag_type = _tag&TAG_TYPE_MASK;
	int tag      = _tag&TAG_MASK;

	if (tag == xlog_data)
	{
		u16 op = vbuf_read_u16 (_data);

		xlog_print (_out, op, _data);
	}

	else if (tag == tlv)
	{
		while (vbuf_len (_data) > 0)
		{
			//
			// Читаем из буфера заголовок tlv-структуры
			//
			struct tlv* tlv = vbuf_read_bytes (_data, sizeof (*tlv));
			//
			// Переходим к данным tlv-структуры
			//
			vbuf_ltrim (_data, tlv->len);

			assert (vbuf_len (_data) >= 0);
			tlv_print (_out, tlv);
		}
	}

	else if (tag_type == TAG_TYPE_XLOG)
	{
		u16 op = tag>>5;

		xlog_print (_out, op, _data);
	}

	else if (tag_type == TAG_TYPE_SNAP)
	{
		if (tag == snap_data)
		{
			snap_print (_out, _data);
		}
		else
		{
			u16 op = tag>>5;

			xlog_print (_out, op, _data);
		}
	}

	return _out->ptr;
}

const char*
box_row_to_a (u16 _tag, void* _data, int _len)
{
	@try
	{
		struct vbuf data;
		vbuf_ro (&data, _data, _len);

		struct vbuf buf;
		vbuf_rwpool (&buf, fiber->pool);

		return box_print_row (&buf, _tag, &data);
	}
	@catch (...)
	{
		struct vbuf data;
		vbuf_ro (&data, _data, _len);

		return vbuf2hex (&data, fiber->pool);
	}
}

void
box_print_init ()
{
	//
	// Загружаем формат вывода записей
	//
	const char* fmt_ini = getenv ("BOX_CAT_FMT");
	if (fmt_ini)
		g_fmt_ini = fmt_ini;
}

register_source ()
