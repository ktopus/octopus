/*
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2015, 2016 Mail.RU
 * Copyright (C) 2010, 2011, 2012, 2013, 2014, 2015, 2016 Yuriy Vostrikov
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
#include <config.h>

#include <sys/file.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <third_party/crc32.h>

#import <util.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <pickle.h>
#import <tbuf.h>
#import <log_io.h>
#import <log_io_recovery.h>

/**
 * @brief Преобразование тэга в строковое представление
 */
const char*
xlog_tag_to_a (u16 _tag)
{
	static char buf[32];

	//
	// Выделяем тип тэга
	//
	u16 tag_type = _tag & ~TAG_MASK;
	//
	// И отдельно код тэга
	//
	u16 tag = _tag&TAG_MASK;

	//
	// Если это пустой тэг (таким тэгом могут метиться всякие
	// служебные сообщения)
	//
	if (tag == 0)
		return "nil";

	char* p = buf;

	//
	// Декодируем тип тэга
	//
	switch (tag_type)
	{
		case TAG_SNAP:
			p += sprintf (p, "snap/");
			break;

		case TAG_WAL:
			p += sprintf (p, "wal/");
			break;

		case TAG_SYS:
			p += sprintf (p, "sys/");
			break;

		default:
			p += sprintf (p, "%i/", tag_type >> TAG_SIZE);
			break;
	}

	//
	// Декодируем сам тэг
	//
	switch (tag)
	{
		case snap_initial:
			strcat (p, "snap_initial");
			break;

		case snap_data:
			strcat (p, "snap_data");
			break;

		case snap_final:
			strcat (p, "snap_final");
			break;

		case wal_data:
			strcat (p, "wal_data");
			break;

		case wal_final:
			strcat (p, "wal_final");
			break;

		case shard_create:
			strcat (p, "shard_create");
			break;

		case shard_alter:
			strcat (p, "shard_alter");
			break;

		case shard_final:
			strcat (p, "shard_final");
			break;

		case run_crc:
			strcat (p, "run_crc");
			break;

		case nop:
			strcat (p, "nop");
			break;

		case raft_append:
			strcat (p, "raft_append");
			break;

		case raft_vote:
			strcat (p, "raft_vote");
			break;

		case tlv:
			strcat (p, "tlv");
			break;

		default:
			if (tag < user_tag)
				sprintf (p, "sys%i", tag);
			else
				sprintf (p, "usr%i", tag >> 5);
			break;
	}

	return buf;
}

struct row_v12*
dummy_row (i64 lsn, i64 scn, u16 tag)
{
	struct row_v12* r = palloc (fiber->pool, sizeof (struct row_v12));

	r->lsn = lsn;
	r->scn = scn;
	r->tm  = ev_now();
	r->tag = tag;
	r->len = 0;
	r->data_crc32c = crc32c (0, (unsigned char*)"", 0);
	r->header_crc32c = crc32c (0, (unsigned char*)r + sizeof (r->header_crc32c), sizeof (*r) - sizeof (r->header_crc32c));

	return r;
}

size_t
sopsz (void* _sop)
{
	return sizeof (struct shard_op) + ((struct shard_op*)_sop)->aux_len;
}

int
peer_idx (const struct shard_op* _sop, const char* _peer)
{
	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strncmp (_sop->peer[i], _peer, sizeof (_sop->peer[i])) == 0)
			return i;
	}

	return -1;
}

void
swap (struct shard_op* _sop, int _i, int _j)
{
	assert ((_i > -1) && (_j > -1));

	if (_i != _j)
	{
		char tmp[sizeof (_sop->peer[_i])];
		strncpy (tmp, _sop->peer[_i], sizeof (tmp));
		strncpy (_sop->peer[_i], _sop->peer[_j], sizeof (_sop->peer[_i]));
		strncpy (_sop->peer[_j], tmp, sizeof (tmp));
	}
}

bool
our_shard (const struct shard_op* _sop)
{
	for (int i = 0; i < nelem (_sop->peer); ++i)
	{
		if (strncmp (_sop->peer[i], cfg.hostname, sizeof (_sop->peer[i])) == 0)
			return true;
	}

	return false;
}

bool
master_of_sop (const struct shard_op* _sop, const char* _name)
{
	return (strncmp (_sop->peer[0], _name, sizeof (_sop->peer[0])) == 0);
}

/**
 * @brief Вывод данных записи в виде шестнадцатеричного дампа
 */
static void
hexdump (struct tbuf* _out, u16 _tag __attribute__((unused)), struct tbuf* _row_data)
{
	tbuf_printf (_out, "[%s]", buf_to_hex (_row_data->ptr, tbuf_len (_row_data)));
}

void
print_row (struct tbuf* _buf, const struct row_v12* _row, void (*_handler) (struct tbuf*, u16, struct tbuf*))
{
	//
	// Нужна ли печать заголовка
	//
	// Инициализируем один раз при первом вызове
	//
	static int print_header = -1;
	if (print_header == -1)
	{
		if (getenv ("OCTOPUS_CAT_ROW_HEADER"))
			print_header = atoi (getenv ("OCTOPUS_CAT_ROW_HEADER"));
		else
			print_header = 1;
	}

	int tag      = _row->tag&TAG_MASK;
	int tag_type = _row->tag&~TAG_MASK;

	//
	// Буфер для разбора дополнительной части данных
	//
	struct tbuf row_data = TBUF (_row->data, _row->len, fiber->pool);

	//
	// Если задан вывод заголовка
	//
	if (print_header == 1)
	{
		tbuf_append_lit (_buf, "lsn:");
		tbuf_putl       (_buf, _row->lsn);
		if (_row->scn != -1)
		{
			tbuf_append_lit (_buf, " shard:");
			tbuf_putu       (_buf, _row->shard_id);

			i64 rem_scn = 0;
			memcpy (&rem_scn, _row->remote_scn, 6);
			if (rem_scn != 0)
			{
				tbuf_append_lit (_buf, " rem_scn:");
				tbuf_putl       (_buf, rem_scn);
			}
		}

		tbuf_append_lit (_buf, " scn:");
		tbuf_putl       (_buf, _row->scn);

		tbuf_append_lit (_buf, " tm:");
		tbuf_putl       (_buf, _row->tm);
		tbuf_putc       (_buf, '.');
		tbuf_putl       (_buf, (long)((_row->tm - (long)_row->tm)*1000));

		tbuf_append_lit (_buf, " t:");
		tbuf_append_lit (_buf, xlog_tag_to_a (_row->tag));

		tbuf_putc (_buf, ' ');
	}

	//
	// Если не задана функция вывода пользовательской части записи, то
	// выводим её в виде блока памяти в шестнадцатиричном виде
	//
	if (!_handler)
		_handler = hexdump;

	//
	// Если это не запись в системном журнале, то печатаем блок данных с
	// помощью заданной функции и выходим
	//
	if (tag_type != TAG_SYS)
	{
		_handler (_buf, _row->tag, &row_data);
		return;
	}

	//
	// Если не задана печать, то больше ничего не выводим
	//
	if (print_header == 0)
		return;

	//
	// Выводим содержимое записи в системном журнале в зависимости
	// от тэга
	//
	switch (tag)
	{
		case snap_initial:
			if (tbuf_len (&row_data) == sizeof (u32)*3)
			{
				u32 count = read_u32 (&row_data);
				u32 log   = read_u32 (&row_data);
				u32 mod   = read_u32 (&row_data);

				tbuf_printf (_buf, "count:%u run_crc_log:0x%08x run_crc_mod:0x%08x", count, log, mod);
			}
			else if (_row->scn == -1)
			{
				u8  ver   = read_u8  (&row_data);
				u32 count = read_u32 (&row_data);
				u32 flags = read_u32 (&row_data);

				tbuf_printf (_buf, "ver:%i count:%u flags:0x%08x", ver, count, flags);
			}
			else
			{
				tbuf_printf (_buf, "unknow format");
			}

			break;

		case run_crc:
		{
			i64 scn = -1;
			if (tbuf_len (&row_data) == sizeof (i64) + 2*sizeof (u32))
				scn = read_u64 (&row_data);
			u32 log = read_u32 (&row_data);
			(void)read_u32 (&row_data); /* игнорируем run_crc_mod */

			tbuf_printf (_buf, "SCN:%"PRIi64 " log:0x%08x", scn, log);
			break;
		}

		case shard_alter:
		case shard_create:
		{
			struct shard_op* sop = read_bytes (&row_data, sizeof (struct shard_op));

			tbuf_printf (_buf, "sop:%"PRIu8, sop->ver);
			switch (sop->type)
			{
				case SHARD_TYPE_RAFT:
					tbuf_printf (_buf, " type:RAFT");
					break;

				case SHARD_TYPE_POR:
					tbuf_printf (_buf, " type:POR");
					break;

				case SHARD_TYPE_PART:
					tbuf_printf (_buf, " type:PART");
					break;

				default:
					tbuf_printf (_buf, " type:UNKNOWN(%"PRIu8")", sop->type);
					break;
			}

			tbuf_printf (_buf, " mod:%s", sop->mod_name);
			tbuf_printf (_buf, " count:%i run_crc:0x%08x", sop->row_count, sop->run_crc_log);
			tbuf_printf (_buf, " master:%s", sop->peer[0]);
			for (int i = 1; i < nelem (sop->peer); ++i)
			{
				if (strlen (sop->peer[i]) > 0)
					tbuf_printf (_buf, " repl:%s", sop->peer[i]);
			}

			if (sop->aux_len > 0)
				tbuf_printf (_buf, "aux:[%s]", buf_to_hex (read_bytes (&row_data, sop->aux_len), sop->aux_len));

			break;
		}

		case shard_final:
		case snap_final:
		case nop:
			break;

		case raft_append:
		{
			i64 leader_commit   = read_i64 (&row_data);
			i64 prev_entry_term = read_i64 (&row_data);
			i64 entry_term      = read_i64 (&row_data);
			u16 inner_tag       = read_u16 (&row_data);

			tbuf_printf (_buf, "leader_commit:%"PRIi64", prev_entry_term:%"PRIi64", entry_term:%"PRIi64", inner_tag:%s",
						 leader_commit, prev_entry_term, entry_term, xlog_tag_to_a (inner_tag));

			switch (inner_tag&TAG_MASK)
			{
				case run_crc:
				{
					i64 scn = read_u64 (&row_data);
					u32 log = read_u32 (&row_data);
					(void)read_u32 (&row_data); /* игнорируем run_crc_mod */
					tbuf_printf (_buf, "SCN:%"PRIi64 " log:0x%08x", scn, log);
					break;
				}

				case nop:
					break;

				default:
					_handler (_buf, inner_tag, &row_data);
					break;
			}

			break;
		}

		case raft_vote:
		{
			i64 term         = read_i64 (&row_data);
			u8  vote_peer_id = read_u8  (&row_data);

			tbuf_printf (_buf, "term:%"PRIi64", vote_for:%"PRIu8, term, vote_peer_id);
			break;
		}

		default:
			_handler (_buf, _row->tag, &row_data);
	}
}

int
read_log (const char* _filename, void (*_handler)(struct tbuf* _out, u16 _tag, struct tbuf* _row))
{
	//
	// Открываем заданный журнал для чтения
	//
	XLog* log = xlog_open_for_read (_filename, NULL);
	if (!log)
	{
		say_syserror ("unable to open filename `%s'", _filename);
		return -1;
	}

	//
	// Регистрируем точку, начиная с которой удалим всю распределённую память
	// при завершении функции
	//
	palloc_register_cut_point (fiber->pool);

	//
	// Читаем все данные файла журнала
	//
	int row_count = 0;
	const struct row_v12* row = NULL;
	while ((row = xlog_fetch_row (log)))
	{
		//
		// Печатаем строку в заданный буфер
		//
		struct tbuf out = TBUF (NULL, 0, fiber->pool);
		print_row (&out, row, _handler);

		//
		// Если есть что выводить
		//
		if (tbuf_len (&out) > 0)
		{
			//
			// Закрываем строку переводом
			//
			write_i8 (&out, '\n');

			//
			// Пишем строку на стандартный вывод
			//
			fwrite (out.ptr, 1, tbuf_len (&out), stdout);
		}

		//
		// Каждые 1024 строки сбрасываем накопленную память и заново
		// регистрируем точку отсечки
		//
		if (row_count++ > 1024)
		{
			palloc_cutoff (fiber->pool);
			palloc_register_cut_point (fiber->pool);
			row_count = 0;
		}
	}

	//
	// Освобождаем накопленную память
	//
	palloc_cutoff (fiber->pool);

	//
	// Если не удалось найти маркер конца файла журнала, то сообщаем,
	// что файл был закрыт некорректно
	//
	if (!xlog_eof (log))
	{
		say_error ("binary log `%s' wasn't correctly closed", _filename);
		return -1;
	}

	return 0;
}

const struct sockaddr_in *
peer_addr (const char* _name, enum port_type _port_type)
{
	static struct sockaddr_in sin;

	struct octopus_cfg_peer* c = cfg_peer_by_name (_name);
	if (c)
	{
		if (atosin (c->addr, &sin) == 0)
		{
			if ((_port_type == PORT_REPLICATION) && (c->replication_port > 0))
				sin.sin_port = htons (c->replication_port);

			return &sin;
		}
	}

	return NULL;
}

register_source ();
