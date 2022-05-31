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

#import <util.h>
#import <log_io.h>
#import <fiber.h>
#import <palloc.h>
#import <say.h>
#import <pickle.h>
#import <tbuf.h>
#import <shard.h>

#include <third_party/crc32.h>

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/file.h>

#if !HAVE_DECL_FDATASYNC
extern int fdatasync(int fd);
#endif

#if !HAVE_MEMRCHR
/* os x doesn't have memrchr */
static void *
memrchr(const void *s, int c, size_t n)
{
    const unsigned char *cp;

    if (n != 0) {
        cp = (unsigned char *)s + n;
        do {
            if (*(--cp) == (unsigned char)c)
                return((void *)cp);
        } while (--n != 0);
    }
    return(NULL);
}
#endif

const u64 default_cookie = 0;
const u32 default_version = 12;
const u32 version_11 = 11;
const char *v11 = "0.11\n";
const char *v12 = "0.12\n";
const char *v04 = "0.04\n";
const char *v03 = "0.03\n";
const char *snap_mark = "SNAP\n";
const char *xlog_mark = "XLOG\n";
const char *inprogress_suffix = ".inprogress";
const u32 marker = 0xba0babed;
const u32 eof_marker = 0x10adab1e;
Class version3 = nil;
Class version4 = nil;
Class version11 = nil;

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

const char *
xlog_tag_to_a(u16 tag)
{
	static char buf[32];
	char *p = buf;
	u16 tag_type = tag & ~TAG_MASK;
	tag &= TAG_MASK;

	if (tag == 0)
		return "nil";

	switch (tag_type) {
	case TAG_SNAP: p += sprintf(p, "snap/"); break;
	case TAG_WAL: p += sprintf(p, "wal/"); break;
	case TAG_SYS: p += sprintf(p, "sys/"); break;
	default: p += sprintf(p, "%i/", tag_type >> TAG_SIZE);
	}

	switch (tag) {
	case snap_initial:	strcat(p, "snap_initial"); break;
	case snap_data:		strcat(p, "snap_data"); break;
	case snap_final:	strcat(p, "snap_final"); break;
	case wal_data:		strcat(p, "wal_data"); break;
	case wal_final:		strcat(p, "wal_final"); break;
	case shard_create:	strcat(p, "shard_create"); break;
	case shard_alter:	strcat(p, "shard_alter"); break;
	case shard_final:	strcat(p, "shard_final"); break;
	case run_crc:		strcat(p, "run_crc"); break;
	case nop:		strcat(p, "nop"); break;
	case paxos_promise:	strcat(p, "paxos_promise"); break;
	case paxos_accept:	strcat(p, "paxos_accept"); break;
	case tlv:		strcat(p, "tlv"); break;
	default:
		if (tag < user_tag)
			sprintf(p, "sys%i", tag);
		else
			sprintf(p, "usr%i", tag >> 5);
	}
	return buf;
}

static char *
set_file_buf(FILE *fd, const int bufsize)
{
	char	*vbuf;

	vbuf = xmalloc(bufsize);
	setvbuf(fd, vbuf, _IOFBF, bufsize);

	return vbuf;
}

@implementation XLog
-(bool)
eof
{
	return eof;
}

-(u32)
version
{
	return 0;
}

-(i64)
last_read_lsn
{
	return last_read_lsn;
}

-(XLog*)
init_filename:(const char*)_filename fd:(FILE *)_fd dir:(XLogDir*)_dir vbuf:(char*)_vbuf
{
	[super init];

	filename = strdup (_filename);
	fd       = _fd;
	mode     = LOG_READ;
	dir      = _dir;
	vbuf     = _vbuf;

	offset = ftello (fd);

	wet_rows_offset_size = 16;
	wet_rows_offset = xmalloc (wet_rows_offset_size*sizeof (*wet_rows_offset));

	return self;
}

+(XLog*)
open_for_read_filename:(const char*)_filename dir:(XLogDir*)_dir
{
	char ftype[32];
	char ver[32];
	XLog* log = nil;
	FILE* fd;
	char* fbuf;

	//
	//  no cleanup needed
	//
	if ((fd = fopen (_filename, "r")) == NULL)
		return nil;

	//
	// libc will try prepread sizeof(vbuf) bytes on every fseeko,
	// so no reason to make vbuf particulary large
	//
	fbuf = set_file_buf (fd, 64*1024);

	if ((fgets (ftype, sizeof (ftype), fd) == NULL) || (fgets (ver, sizeof (ver), fd) == NULL))
	{
		if (feof (fd))
			say_error ("unexpected EOF reading %s", _filename);
		else
			say_syserror ("can't read header of %s", _filename);
		goto error;
	}

	if ((_dir != NULL) && (strncmp (_dir->filetype, ftype, sizeof (ftype)) != 0))
	{
		say_error ("filetype mismatch of %s", _filename);
		goto error;
	}

	if (strcmp (ver, v11) == 0)
		log = (version11 != nil) ? [version11 alloc] : [XLog11 alloc];
	else if (strcmp (ver, v12) == 0)
		log = [XLog12 alloc];
	else if (strcmp (ver, v04) == 0)
		log = (version4 != nil) ? [version4 alloc] : [XLog04 alloc];
	else if (strcmp (ver, v03) == 0)
		log = (version3 != nil) ? [version3 alloc] : nil;

	if (log == nil)
	{
		say_error ("bad version `%s' of %s", ver, _filename);
		goto error;
	}

	[log init_filename:_filename fd:fd dir:_dir vbuf:fbuf];
	if ([log read_header] < 0)
	{
		if (feof (fd))
			say_error ("unexpected EOF reading %s", _filename);
		else
			say_syserror ("can't read header of %s", _filename);

		//
		// will do correct cleanup
		//
		[log free];
		return nil;
	}

	return log;

error:
	fclose (fd);
	free (fbuf);
	return nil;
}

+(void)
register_version3:(Class)_xlog
{
	version3 = _xlog;
}

+(void)
register_version4:(Class)_xlog
{
	version4 = _xlog;
}

+(void)
register_version11:(Class)_xlog
{
	version11 = _xlog;
}

-(id)
free
{
	ev_stat_stop (&stat);

	if ((mode == LOG_READ) && (rows == 0) && (access (filename, F_OK) == 0))
	{
		bool legacy_snap = ![self isMemberOf:[XLog12 class]] && [dir isMemberOf:[SnapDir class]];
		if (!legacy_snap)
			panic ("no valid rows were read");
	}

	if (fd)
	{
		if (mode == LOG_WRITE)
			[self write_eof_marker];
		[self close];
	}

	free (wet_rows_offset);
	free (filename);
	free (vbuf);

	return [super free];
}

-(size_t)
rows
{
	return rows + wet_rows;
}

-(int)
inprogress_rename
{
	int result = 0;

	char* final_filename = strdup (filename);
	char* suffix = strrchr (final_filename, '.');
	assert (strcmp (suffix, inprogress_suffix) == 0);
	*suffix = '\0';

	if (rename (filename, final_filename) != 0)
	{
		say_syserror ("can't rename %s to %s", filename, final_filename);
		result = -1;
	}
	else
	{
		assert (inprogress);
		inprogress = 0;
		*(strrchr(filename, '.')) = 0;
	}

	free (final_filename);
	if (result >= 0)
	{
		result = [dir sync];
		if (result < 0)
			say_syserror ("can't fsync dir");
	}

	return result;
}

-(int)
close
{
	if (fd == NULL)
		return 0;

#if HAVE_POSIX_FADVISE
	if ([dir isMemberOf:[SnapDir class]])
		posix_fadvise (fileno (fd), 0, ftello (fd), POSIX_FADV_DONTNEED);
#endif

	if (fclose (fd) < 0)
	{
		say_syserror ("can't close");
		return -1;
	}

	fd = NULL;
	return 0;
}

-(int)
write_eof_marker
{
	assert (mode == LOG_WRITE);
	assert (fd != NULL);

	if (fwrite (&eof_marker, sizeof (eof_marker), 1, fd) != 1)
	{
		say_syserror ("can't write eof_marker");
		return -1;
	}

	if ([self flush] == -1)
		return -1;

	if ([self close] == -1)
		return -1;

	return 0;
}

-(int)
flush
{
	if (fflush (fd) < 0)
	{
		say_syserror ("fflush");
		//
		// prevent silent drop of wet rows.
		// it's required to call [confirm_write] in case of wet file
		//
		assert (wet_rows == 0);
		return -1;
	}

#if HAVE_FDATASYNC
	if (fdatasync (fileno (fd)) < 0)
	{
		say_syserror ("fdatasync");
		return -1;
	}
#else
	if (fsync (fileno (fd)) < 0)
	{
		say_syserror ("fsync");
		return -1;
	}
#endif

	return 0;
}

-(void)
fadvise_dont_need
{
#if HAVE_POSIX_FADVISE
	off_t end = ftello (fd);
	//
	// на всякий случай :-)
	//
	if (end < 128*1024 + 4096)
		return;
	end -= 128*1024 + end%4096;
	posix_fadvise (fileno (fd), 0, end, POSIX_FADV_DONTNEED);
#endif
}

-(int)
write_header:(const i64*)_shard_scn_map
{
	(void)_shard_scn_map;

	assert (false);
	return 0;
}

-(int)
read_header
{
	char buf[256];
	char* r;
	for (;;)
	{
		r = fgets (buf, sizeof (buf), fd);
		if (r == NULL)
		{
			say_syserror ("fgets");
			return -1;
		}

		if ((strcmp (r, "\n") == 0) || (strcmp (r, "\r\n") == 0))
			break;
	}

	return 0;
}

-(struct row_v12*)
read_row
{
	return NULL;
}

-(marker_desc_t)
marker_desc
{
	return (marker_desc_t) {
		.marker = (u64)marker,
		.eof = (u64)eof_marker,
		.size = 4,
		.eof_size = 4
	};
}

-(struct row_v12*)
fetch_row
{
	struct row_v12* row;
	u64 magic;
	u64 magic_shift;
	off_t marker_offset = 0;
	off_t good_offset;
	off_t eof_offset;

	marker_desc_t mdesc = [self marker_desc];

	magic = 0;
	magic_shift = (mdesc.size - 1) * 8;
	good_offset = ftello(fd);

restart:

	//
	// reset stream status if we reached eof before,
	// subsequent fread() call could cache (at least on
	// FreeBSD) eof cache status
	//
	if (feof (fd))
		clearerr (fd);

	if (marker_offset > 0)
		fseeko (fd, marker_offset + 1, SEEK_SET);

	say_debug3 ("%s: start offt %08" PRIofft, __func__, ftello(fd));
	if (fread (&magic, mdesc.size, 1, fd) != 1)
		goto eof;

	while (magic != mdesc.marker)
	{
		int c = fgetc (fd);
		if (c == EOF)
			goto eof;

		magic >>= 8;
		magic |= ((u64)c & 0xff) << magic_shift;
	}

	marker_offset = ftello (fd) - mdesc.size;
	if (good_offset != marker_offset)
		say_warn ("skipped %" PRIofft " bytes after %08" PRIofft " offset", marker_offset - good_offset, good_offset);
	say_debug3 ("    magic found at %08" PRIofft, marker_offset);

	row = [self read_row];

	if (row == NULL)
	{
		if (feof (fd))
			goto eof;

		say_warn ("failed to read row");
		clearerr (fd);
		goto restart;
	}

	++rows;
	last_read_lsn = row->lsn;
	return row;

eof:
	eof_offset = ftello(fd);
	if (eof_offset == good_offset + mdesc.eof_size)
	{
		if (mdesc.eof_size == 0)
		{
			eof = 1;
			return NULL;
		}

		fseeko (fd, good_offset, SEEK_SET);

		magic = 0;
		//
		// reset stream status if we reached eof before
		//
		if (feof (fd))
			clearerr (fd);

		if (fread (&magic, mdesc.eof_size, 1, fd) != 1)
		{
			fseeko (fd, good_offset, SEEK_SET);
			return NULL;
		}

		if (magic != mdesc.eof)
		{
			fseeko (fd, good_offset, SEEK_SET);
			return NULL;
		}

		eof = 1;
		return NULL;
	}

	//
	// libc will try prepread sizeof(vbuf) bytes on fseeko,
	// and this behavior will trash system on continous log follow mode
	// since every fetch_row will result in seek + read(sizeof(vbuf))
	//
	if (eof_offset != good_offset)
		fseeko (fd, good_offset, SEEK_SET);

	return NULL;
}

- (void)
follow:(follow_cb *)cb data:(void *)data
{
	if (ev_is_active(&stat))
		return;

	if (cb == NULL) {
		ev_stat_stop(&stat);
		return;
	}

	ev_stat_init(&stat, cb, filename, 0.);
	stat.interval = (ev_tstamp)cfg.wal_dir_rescan_delay / 10;
	stat.data = data;
	ev_stat_start(&stat);
}

- (i64)
next_lsn
{
	assert (next_lsn != 0);

	//
	// Для снапшота всегда возвращается один и тот же LSN
	//
	if ([dir isKindOf:[SnapDir class]])
		return next_lsn;

	//
	// Для журналов возвращается следующий LSN по порядку
	// сохранения записей в журнале
	//
	return next_lsn + wet_rows;
}

-(void)
append_successful:(size_t)_bytes
{
	if (no_wet)
	{
		++rows;
		return;
	}

	//
	// Если превышен размер буфера неподтверждённых данных, то увеличиваем его
	// в два раза
	//
	if (wet_rows_offset_size == wet_rows)
	{
		wet_rows_offset_size *= 2;
		wet_rows_offset = xrealloc (wet_rows_offset, wet_rows_offset_size*sizeof (*wet_rows_offset));
	}

	//
	// Значение смещения для предыдущей неподтверждённой записи
	//
	off_t prev_offt = (wet_rows == 0) ? offset : wet_rows_offset[wet_rows - 1];
	//
	// Запоминаем значение смещения в файле для новой неподтверждённой записи
	//
	wet_rows_offset[wet_rows] = prev_offt + _bytes;
	//
	// Увеличиваем счётчик неподверждённых записей
	//
	++wet_rows;
}

static void
assert_row (const struct row_v12* _row)
{
	//
	// На случай сборки с NDEBUG, чтобы не выдавало предупреждения
	//
	(void)_row;

	assert (_row->tag & ~TAG_MASK);
	assert (_row->len > 0); /* fwrite() has funny behavior if size == 0 */
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row data:(const void*)_data
{
	(void)_row;
	(void)_data;

	panic ("%s: virtual", __func__);
	return _row;
}

-(const struct row_v12*)
append_row:(const void*)_data len:(u32)_len scn:(i64)_scn tag:(u16)_tag
{
	//
	// Распределяем память под заголовок строки статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	static struct row_v12 row;

	memset (&row, 0, sizeof (row));
	row.scn = _scn;
	row.tm  = ev_now ();
	row.tag = _tag;
	row.len = _len;

	return [self append_row:&row data:_data];
}

-(const struct row_v12*)
append_row:(const void*)_data len:(u32)_len shard:(Shard*)_shard tag:(u16)_tag
{
	//
	// Распределяем память под заголовок строки статически, так как нам
	// нужно будет вернуть на него валидный указатель
	//
	static struct row_v12 row;

	memset (&row, 0, sizeof (row));
	row.scn      = _shard->scn;
	row.tm       = ev_now ();
	row.tag      = _tag;
	row.shard_id = _shard->id;
	row.len      = _len;

	return [self append_row:&row data:_data];
}

-(i64)
confirm_write
{
	assert (next_lsn != 0);
	assert (mode == LOG_WRITE);

	//
	// Если нет неподтверждённых записей, то здесь делать нечего
	//
	if (wet_rows == 0)
		goto exit;

	off_t tail;

	//
	// При ошибке сброса данных на диск
	//
	if (fflush (fd) < 0)
	{
		say_syserror ("fflush");

		//
		// Текущее место в файле, до которого данные успешно сброшены
		//
		tail = ftello (fd);

		say_debug3 ("%s offset:%llu tail:%lli", __func__, (long long)offset, (long long)tail);

		//
		// Смещение до конца записей, успешно сброшенных на диск
		//
		off_t confirmed_offset = 0;

		//
		// Проверяем какие записи были успешно сброшены на диск
		//
		for (int i = 0; i < wet_rows; ++i)
		{
			//
			// Если нашли запись, которая уже не полностью сброшена на диск
			//
			if (wet_rows_offset[i] > tail)
			{
				say_error ("failed to sync %lli rows", (long long)(wet_rows - i));
				//
				// Если на диск всё же была сброшена часть записей, то обрезаем файл по
				// размеру успешно сброшенных записей
				//
				if (confirmed_offset > 0)
				{
					if (fseeko (fd, confirmed_offset, SEEK_SET) == -1)
						say_syserror ("fseeko");
					if (ftruncate (fileno(fd), confirmed_offset) == -1)
						say_syserror ("ftruncate");
				}

				break;
			}

			//
			// Подтверждаем успешность сброса на диск очередной записи
			//
			confirmed_offset = wet_rows_offset[i];

			say_debug3 ("confirmed offset %lli", (long long)confirmed_offset);

			//
			// Корректируем счётчики с учётом подтверждённых записей
			//
			++next_lsn;
			++rows;
		}
	}
	//
	// Если все данные успешно сброшены на диск, то просто фиксируем новые
	// значения счётчиков
	//
	else
	{
		tail = wet_rows_offset[wet_rows - 1];
		next_lsn += wet_rows;
		rows += wet_rows;
	}

#if HAVE_SYNC_FILE_RANGE
	sync_bytes += tail - offset;
	if (unlikely (sync_bytes > 32*4096))
	{
		sync_file_range (fileno (fd), sync_offset, 0, SYNC_FILE_RANGE_WRITE);
		sync_offset += sync_bytes;
		sync_bytes = 0;
	}
#endif

	bytes_written += tail - offset;
	offset = tail;
	wet_rows = 0;

exit:
	//
	// Возвращаем LSN последней сохранённой в файле записи
	//
	return next_lsn - 1;
}

-(int)
fileno
{
	return fileno (fd);
}
@end

@implementation XLog04
- (u32) version { return 4; }

- (marker_desc_t)
marker_desc
{
	return (marker_desc_t){
		.marker = (u64)-1,
		.eof = (u64)0,
		.size = 8,
		.eof_size = 8
	};
}

- (int)
read_header
{
	char buf[256];
	char *r;
	int n, year, mon, day, hour, min, sec;
	r = fgets(buf, sizeof(buf), fd);
	if (r == NULL)
		return -1;
	n = sscanf(r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6) {
		return -1;
	}
	return 0;
}

struct tbuf *
convert_row_v04_to_v12(struct tbuf *m)
{
	struct tbuf *n = tbuf_alloc(m->pool);
	tbuf_append(n, NULL, sizeof(struct row_v12));
	row_v12(n)->scn = row_v12(n)->lsn = _row_v04(m)->lsn;
	row_v12(n)->tm = 0;
	row_v12(n)->len = _row_v04(m)->len + sizeof(u16); /* tag */
	row_v12(n)->tag = wal_data | TAG_WAL;

	tbuf_add_dup(n, &_row_v04(m)->type);
	tbuf_ltrim(m, sizeof(struct _row_v04));
	tbuf_append(n, m->ptr, row_v12(n)->len - sizeof(u16));

	row_v12(n)->data_crc32c = crc32c(0, row_v12(n)->data, row_v12(n)->len);
	row_v12(n)->header_crc32c = crc32c(0, n->ptr + field_sizeof(struct row_v12, header_crc32c),
					   sizeof(struct row_v12) - field_sizeof(struct row_v12, header_crc32c));

	return n;
}

- (struct row_v12 *)
read_row
{
	struct tbuf *m = tbuf_alloc(fiber->pool);

	u32 row_crc, calc_crc;
	tbuf_append(m, NULL, sizeof(struct _row_v04));
	if (fread(m->ptr, sizeof(struct _row_v04), 1, fd) != 1) {
		if (ferror(fd))
			say_error("fread error");
		return NULL;
	}

	tbuf_append(m, NULL, _row_v04(m)->len);
	if (fread(_row_v04(m)->data, _row_v04(m)->len, 1, fd) != 1) {
		if (ferror(fd))
			say_error("fread error");
		return NULL;
	}

	if (fread(&row_crc, sizeof(row_crc), 1, fd) != 1) {
		if (ferror(fd))
			say_error("fread error");
		return NULL;
	}

	calc_crc = crc32(m->ptr, tbuf_len(m));
	if (row_crc != calc_crc) {
		say_error("data crc32c mismatch %x %x", row_crc, calc_crc);
		return NULL;
	}

	say_debug2("%s: LSN:%"PRIu64, __func__, _row_v04(m)->lsn);

	return convert_row_v04_to_v12(m)->ptr;
}

@end

@implementation XLog03Template
- (u32) version { return 3; }

- (int)
read_header
{
	char buf[256];
	char *r;
	int n, year, mon, day, hour, min, sec;
	r = fgets(buf, sizeof(buf), fd);
	if (r == NULL)
		return -1;
	n = sscanf(r, "%d %d %d %d:%d:%d\n", &year, &mon, &day, &hour, &min, &sec);
	if (n != 6) {
		return -1;
	}
	return 0;
}

- (marker_desc_t)
marker_desc
{
	return (marker_desc_t){
		.marker = (u64)0xffffffff,
		.size = 4,
		.eof_size = 0
	};
}
@end

@implementation XLog11
- (u32) version { return 11; }

struct tbuf*
convert_row_v11_to_v12 (struct tbuf* _v11)
{
	struct tbuf* v12 = tbuf_alloc (_v11->pool);

	//
	// Смещаем указатель в буфера за заголовок
	//
	tbuf_append (v12, NULL, sizeof (struct row_v12));
	//
	// Очищаем данные заголовка
	//
	bzero (row_v12 (v12), sizeof (struct row_v12));

	row_v12 (v12)->scn = _row_v11 (_v11)->lsn;
	row_v12 (v12)->lsn = _row_v11 (_v11)->lsn;
	row_v12 (v12)->tm  = _row_v11 (_v11)->tm;
	row_v12 (v12)->len = _row_v11 (_v11)->len - sizeof (u16) - sizeof (u64); /* tag & cookie */

	//
	// Переходим к данным в исходном буфере
	//
	tbuf_ltrim (_v11, sizeof (struct _row_v11));

	//
	// Восстанавливаем тэг записи
	//
	u16 tag = read_u16 (_v11);
	if (tag == (u16)-1)
	{
		row_v12 (v12)->tag = snap_data|TAG_SNAP;
	}
	else if (tag == (u16)-2)
	{
		row_v12 (v12)->tag = wal_data|TAG_WAL;
	}
	else
	{
		say_error ("unknown tag %i", (int)tag);
		return NULL;
	}

	//
	// Пропускаем куку
	//
	(void)read_u64 (_v11);

	//
	// Оставшиеся данные переписываем в итоговый буфер
	//
	tbuf_append (v12, _v11->ptr, row_v12 (v12)->len);

	//
	// CRC32 блока данных
	//
	row_v12(v12)->data_crc32c = crc32c (0, _v11->ptr, row_v12 (v12)->len);

	//
	// CRC32 заголовка
	//
	row_v12(v12)->header_crc32c = crc32c (0, v12->ptr + field_sizeof (struct row_v12, header_crc32c),
											 sizeof (struct row_v12) - field_sizeof (struct row_v12, header_crc32c));

	return v12;
}

- (int)
write_header:(const i64 *)shard_scn_map
{
	assert(shard_scn_map == NULL);
	fwrite(dir->filetype, strlen(dir->filetype), 1, fd);
	fwrite(v11, strlen(v11), 1, fd);
	fwrite("\n", 1, 1, fd);
	if ((offset = ftello(fd)) < 0 || ferror(fd))
		return -1;
	return 0;
}

-(struct row_v12*)
read_row
{
	struct tbuf* v11 = tbuf_alloc (fiber->pool);

	//
	// Аллоцируем память под заголовок записи
	//
	tbuf_ensure (v11, sizeof (struct _row_v11));
	//
	// Читаем заголовок записи из файла
	//
	if (fread (v11->ptr, sizeof (struct _row_v11), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}
	//
	// Проматываем указатель буфера для добавления данных на область
	// данных записи
	//
	tbuf_append (v11, NULL, offsetof (struct _row_v11, data));

	//
	// Считаем CRC32 загруженного заголовка по полям <lsn, tm, len, data_crc32c>
	//
	u32 header_crc = crc32c (0, v11->ptr + offsetof (struct _row_v11, lsn), sizeof (struct _row_v11) - offsetof (struct _row_v11, lsn));
	//
	// ... и проверяем корректность загрузки заголовка
	//
	if (_row_v11(v11)->header_crc32c != header_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Добавляем в буфер память под данные записи
	//
	tbuf_ensure (v11, tbuf_len (v11) + _row_v11 (v11)->len);
	//
	// Читаем данные записи из файла
	//
	if (fread (_row_v11 (v11)->data, _row_v11 (v11)->len, 1, fd) != 1)
	{
		if (ferror (fd))
			say_error ("fread error");
		return NULL;
	}

	//
	// Проматываем указатель буфера для добавления данных за область записи
	//
	tbuf_append (v11, NULL, _row_v11 (v11)->len);

	//
	// Считаем CRC32 данных записи
	//
	u32 data_crc = crc32c (0, _row_v11 (v11)->data, _row_v11 (v11)->len);
	//
	// ... и проверяем корректность загрузки данных
	//
	if (_row_v11 (v11)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	//
	// Если длина загруженной записи меньше чем заголовок и обязательный тэг,
	// то запись прочитана не полностью
	//
	if (tbuf_len (v11) < (sizeof (struct _row_v11) + sizeof (u16)))
	{
		say_error ("row is too short");
		return NULL;
	}

	say_debug2 ("%s: LSN:%" PRIi64, __func__, _row_v11 (v11)->lsn);

	//
	// Конвертируем запись версии 0.11 в запись версии 0.12
	//
	struct row_v12* v12 = convert_row_v11_to_v12 (v11)->ptr;

	//
	// Некоторые старые версии снапшотов Tarantool'а содержат все
	// записи с lsn == 0, то есть использование lsn из записи сбросит
	// lsn, установленный snap_initial_tag в 0. Так же снапшоты версии 0.11
	// подразумевают, что scn == lsn, поэтому scn тоже корректируем
	//
	if ((v12->lsn == 0) && ((v12->tag&TAG_SNAP) == TAG_SNAP))
		v12->scn = v12->lsn = self->lsn;

	return v12;
}

- (const struct row_v12 *)
append_row:(struct row_v12 *)row12 data:(const void *)data
{
	assert_row(row12);
	struct _row_v11 row;
	u16 tag = row12->tag & TAG_MASK;
	u32 data_len = row12->len;
	u64 cookie = 0;

	if (tag == snap_data) {
		tag = (u16)-1;
	} else if (tag == wal_data) {
		tag = (u16)-2;
	} else if (tag == snap_initial ||
		   tag == snap_final ||
		   tag == wal_final)
	{
		/* SEGV value non equal to NULL */
		return (const struct row_v12 *)(intptr_t)1;
	} else {
		say_error("unknown tag %i", (int)tag);
		errno = EINVAL;
		return NULL;
	}


	row12->lsn = row.lsn = [self next_lsn];
	if (row12->scn == 0)
		row12->scn = row.lsn;

	/* When running remote recovery of octopus (read: we'r replica) remote rows
	   come in v12 format with SCN != 0.
	   If cfg.io_compat enabled, ensure invariant LSN == SCN, since in this mode
	   rows doesn't have distinct SCN field. */

	if (row12->scn != row12->lsn) {
		say_error("io_compat mode doesn't support SCN tagged rows");
		errno = EINVAL;
		return NULL;
	}


	row.tm = ev_now();
	row.len = sizeof(tag) + sizeof(cookie) + data_len;

	row.data_crc32c = crc32c(0, (void *)&tag, sizeof(tag));
	row.data_crc32c = crc32c(row.data_crc32c, (void *)&cookie, sizeof(cookie));
	row.data_crc32c = crc32c(row.data_crc32c, data, data_len);

	row.header_crc32c = crc32c(0, (unsigned char *)&row + sizeof(row.header_crc32c),
				   sizeof(row) - sizeof(row.header_crc32c));

	if (fwrite(&marker, sizeof(marker), 1, fd) != 1 ||
	    fwrite(&row, sizeof(row), 1, fd) != 1 ||
	    fwrite(&tag, sizeof(tag), 1, fd) != 1 ||
	    fwrite(&cookie, sizeof(cookie), 1, fd) != 1 ||
	    fwrite(data, data_len, 1, fd) != 1)
	{
		say_syserror("fwrite");
		return NULL;
	}

	[self append_successful:sizeof(marker) + sizeof(row) +
				sizeof(tag) + sizeof(cookie) +
	                        data_len];
	return row12;
}
@end

u16
fix_tag_v2 (u16 _tag)
{
	switch (_tag)
	{
		case snap_initial:
			return _tag|TAG_SNAP;

		case snap_data:
			return _tag|TAG_SNAP;

		case wal_data:
			return _tag|TAG_WAL;

		case snap_final:
			return _tag|TAG_SNAP;

		case wal_final:
			return _tag|TAG_WAL;

		case run_crc:
			return _tag|TAG_WAL;

		case nop:
			return _tag|TAG_WAL;

		case paxos_promise:
			return _tag|TAG_SYS;

		case paxos_accept:
			return _tag|TAG_SYS;

		case paxos_nop:
			return _tag|TAG_SYS;

		default:
			abort ();
	}
}

static u16
fix_tag_v3 (u16 _tag)
{
	switch (_tag)
	{
		case snap_data:
			return _tag|TAG_SNAP;

		case wal_data:
			return _tag|TAG_WAL;

		case snap_initial:
		case snap_final:
		case wal_final:
		case run_crc:
		case nop:
		case paxos_promise:
		case paxos_accept:
		case paxos_nop:
			return _tag|TAG_SYS;

		default:
			abort ();
	}
}

void
fixup_row_v12 (struct row_v12* _row)
{
	if (cfg.io12_hack && (_row->scn == 0))
		_row->scn = _row->lsn;

	int tag = _row->tag & TAG_MASK;
	int tag_type = _row->tag & ~TAG_MASK;

	/* compat: fix tags in old style row */
	if ((tag_type == 0) ||
		((tag_type == TAG_WAL) && (tag != wal_data) && (tag != tlv) && (tag < user_tag)) ||
		((tag_type == TAG_SNAP) && (tag == snap_initial)))
		_row->tag = fix_tag_v3 (tag);
}

@implementation XLog12
-(u32)
version
{
	return 12;
}

-(int)
read_header
{
	char buf[256];
	for (;;)
	{
		char* r = fgets (buf, sizeof (buf), fd);
		if (r == NULL)
			return -1;

		if ((strcmp (r, "\n") == 0) || (strcmp (r, "\r\n") == 0))
			break;
	}

	return 0;
}

-(int)
write_header:(const i64*)_shard_scn_map
{
	fwrite (dir->filetype, strlen (dir->filetype), 1, fd);
	fwrite (v12, strlen (v12), 1, fd);
	fprintf (fd, "Created-by: octopus\n");
	if (cfg.log_io_octopus_version > 0)
		fprintf (fd, "Octopus-version: %s\n", octopus_version ());

	if (_shard_scn_map)
	{
		for (int i = 0; i < MAX_SHARD; ++i)
		{
			if (_shard_scn_map[i] == 0)
				continue;

			if (i == 0)
				fprintf (fd, "SCN: %"PRIi64"\n", _shard_scn_map[i]);
			else
				fprintf (fd, "SCN-%i: %"PRIi64"\n", i, _shard_scn_map[i]);
		}
	}

	fprintf (fd, "\n");
	if (((offset = ftello (fd)) < 0) || ferror (fd))
		return -1;

	return 0;
}

-(struct row_v12*)
read_row
{
	//
	// Распределяем буфер для чтения в пуле текущего потока управления
	//
	struct tbuf* m = tbuf_alloc (fiber->pool);

	//
	// Резервируем достаточно памяти в буфере для загрузки заголовка
	// записи
	//
	tbuf_ensure (m, sizeof (struct row_v12));
	//
	// Читаем заголовок записи непосредственно в буфер
	//
	if (fread (m->ptr, sizeof(struct row_v12), 1, fd) != 1)
	{
		if (ferror (fd))
			say_error("fread error");
		return NULL;
	}
	//
	// Корректируем размер буфера с учётом прочитанных данных
	//
	tbuf_append (m, NULL, offsetof (struct row_v12, data));

	//
	// Считаем контрольную сумму заголовка записи
	//
	u32 header_crc = crc32c (0, m->ptr + offsetof (struct row_v12, lsn), sizeof (struct row_v12) - offsetof (struct row_v12, lsn));
	//
	// Проверяем корректность загрузки данных
	//
	if (row_v12 (m)->header_crc32c != header_crc)
	{
		say_error ("header crc32c mismatch");
		return NULL;
	}

	//
	// Резервируем в буфере достаточно места для загрузки пользовательских
	// данных записи
	//
	tbuf_ensure (m, tbuf_len (m) + row_v12 (m)->len);
	//
	// Читаем пользовательские данные непосредственно в буфер
	//
	if (fread (row_v12(m)->data, row_v12 (m)->len, 1, fd) != 1)
	{
		if (ferror (fd))
			say_error("fread error");
		return NULL;
	}
	//
	// Корректируем размер буфера с учётом прочитанных данных
	//
	tbuf_append (m, NULL, row_v12 (m)->len);

	//
	// Считаем контрольную сумму пользовательских данных
	//
	u32 data_crc = crc32c (0, row_v12 (m)->data, row_v12 (m)->len);
	//
	// Проверяем корректность загрузки данных
	//
	if (row_v12 (m)->data_crc32c != data_crc)
	{
		say_error ("data crc32c mismatch");
		return NULL;
	}

	//
	// Проверяем минимальный размер загруженных данных
	//
	// Странная проверка, так как её прохождение гарантируется схемой
	// загрузки заголовка. Однако пусть будет, ни на что она особо не
	// влияет
	//
	if (tbuf_len (m) < sizeof (struct row_v12))
	{
		say_error ("row is too short");
		return NULL;
	}

	//
	// Корректируем тэги для записей, сохранённых в стиле предыдущих
	// версий
	//
	fixup_row_v12 (row_v12 (m));

	say_debug2 ("%s: LSN:%" PRIi64, __func__, row_v12 (m)->lsn);
	return m->ptr;
}

-(const struct row_v12*)
append_row:(struct row_v12*)_row data:(const void*)_data
{
	assert_row (_row);

	//
	// Устанавливаем LSN записи по счётчику LSN файла
	//
	_row->lsn = [self next_lsn];
	//
	// SCN записи должен либо задаваться явно, либо совпадать с LSN
	//
	_row->scn = _row->scn ?: _row->lsn;
	//
	// Считаем контрольную сумму пользовательских данных
	//
	_row->data_crc32c = crc32c (0, _data, _row->len);
	//
	// Считаем контрольную сумму заголовка записи (вместе с _row->data_src32c,
	// поэтому контрольную сумму заголовка считаем ПОСЛЕ контрольной суммы
	// пользовательских данных)
	//
	_row->header_crc32c = crc32c (0, (unsigned char*)_row + sizeof (_row->header_crc32c), sizeof (*_row) - sizeof (_row->header_crc32c));

#if LOG_IO_ERROR_INJECT
	const void* ptr = _data;
	int len = _row->len;
	while ((ptr = memmem (ptr, len, "sleep", 5)))
	{
		sleep (3);
		ptr += 5;
		len = _row->len - (ptr - _data);
	}
	if (memmem (_data, _row->len, "error", 5))
		return NULL;
#endif

	//
	// Пишем в файл маркер записи, заголовок записи и пользовательские данные
	//
	if ((fwrite (&marker, sizeof (marker), 1, fd) != 1) || (fwrite (_row, sizeof (*_row), 1, fd) != 1) || (fwrite (_data, _row->len, 1, fd) != 1))
	{
		say_syserror ("fwrite");
		return NULL;
	}

	//
	// Фиксируем добавление в файл нового объёма данных
	//
	[self append_successful:sizeof (marker) + sizeof (*_row) + _row->len];
	return _row;
}
@end

@implementation XLogDir
- (id)
init_dirname:(const char *)dirname_
{
        dirname = dirname_;
	fd = open(dirname, O_RDONLY);
	if (fd < 0)
		panic("can't open dir: %s: %s", dirname, strerror_o(errno));
	xlog_class = [XLog12 class];
        return self;
}

- (int)
sync
{
	return fsync(fd);
}

- (id)
free
{
	close(fd);
	return [super free];
}

- (int)
lock
{
	return flock(fd, LOCK_EX|LOCK_NB);
}

- (int)
stat:(struct stat *)buf
{
	return fstat(fd, buf);
}

static int
cmp_i64(const void *_a, const void *_b)
{
	const i64 *a = _a, *b = _b;
	if (*a == *b)
		return 0;
	return (*a > *b) ? 1 : -1;
}

- (ssize_t)
scan_dir:(i64 **)ret_lsn
{
	DIR *dh = NULL;
	struct dirent *dent;
	i64 *lsn;
	size_t i = 0, size = 1024;
	char *parse_suffix;
	ssize_t result = -1;

	dh = opendir(dirname);
	if (dh == NULL)
		goto out;

	lsn = palloc(fiber->pool, sizeof(i64) * size);
	if (lsn == NULL)
		goto out;

	errno = 0;
	while ((dent = readdir(dh)) != NULL) {
		char *file_suffix = strrchr(dent->d_name, '.');

		if (file_suffix == NULL)
			continue;

		bool valid_suffix = strcmp(file_suffix, suffix) == 0;
		if (!valid_suffix)
			continue;

		lsn[i] = strtoll(dent->d_name, &parse_suffix, 10);
		if (strncmp(parse_suffix, suffix, strlen(suffix)) != 0) {
			/* d_name doesn't parse entirely, ignore it */
			say_warn("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		if (lsn[i] == LLONG_MAX || lsn[i] == LLONG_MIN) {
			say_warn("can't parse `%s', skipping", dent->d_name);
			continue;
		}

		i++;
		if (i == size) {
			i64 *n = palloc(fiber->pool, sizeof(i64) * size * 2);
			if (n == NULL)
				goto out;
			memcpy(n, lsn, sizeof(i64) * size);
			lsn = n;
			size = size * 2;
		}
	}

	qsort(lsn, i, sizeof(i64), cmp_i64);

	*ret_lsn = lsn;
	result = i;
      out:
	if (errno != 0)
		say_syserror("error reading directory `%s'", dirname);

	if (dh != NULL)
		closedir(dh);
	return result;
}

- (i64)
greatest_lsn
{
	i64 *lsn;
	ssize_t count = [self scan_dir:&lsn];

	if (count <= 0)
		return count;

	return lsn[count - 1];
}

- (XLog *)
containg_lsn:(i64)target_lsn
{
	i64 *lsn;
	ssize_t count = [self scan_dir:&lsn];

	if (count <= 0)
		return nil;

	if (target_lsn < *lsn) {
		say_warn("%s: requested LSN:%"PRIi64" is missing", __func__, target_lsn);
		return nil;
	}

	while (count > 1) {
		if (*lsn <= target_lsn && target_lsn < *(lsn + 1))
			goto out;
		lsn++;
		count--;
	}

	/*
	 * we can't check here for sure will or will not last file
	 * contain record with desired lsn since number of rows in file
	 * is not known beforehand. so, we simply return the last one.
	 */
out:
	say_debug2("%s: target_lsn:%"PRIi64 " file_lsn:%"PRIi64, __func__, target_lsn, *lsn);
	return [self open_for_read:*lsn];
}


- (const char *)
format_filename:(i64)lsn prefix:(const char *)prefix suffix:(const char *)extra_suffix
{
	static char filename[PATH_MAX + 1];
	snprintf(filename, sizeof(filename),
		 "%s%s/%020" PRIi64 "%s%s",
		 prefix, dirname, lsn, suffix, extra_suffix);
	return filename;
}

- (const char *)
format_filename:(i64)lsn suffix:(const char *)extra_suffix
{
	return [self format_filename:lsn prefix:"" suffix:extra_suffix];
}

- (const char *)
format_filename:(i64)lsn
{
	return [self format_filename:lsn suffix:""];
}


- (XLog *)
open_for_read:(i64)lsn
{
	const char *filename = [self format_filename:lsn];
	XLog *xlog = [XLog open_for_read_filename:filename dir:self];
	if (xlog)
		xlog->lsn = lsn;
	return xlog;
}

int allow_snap_overwrite = 0;
- (XLog *)
open_for_write:(i64)lsn scn:(i64 *)shard_scn_map
{
        XLog *l = nil;
        FILE *file = NULL;
        assert(lsn > 0);
	char *fbuf = NULL;

	const char *final_filename = [self format_filename:lsn];
	if (!allow_snap_overwrite && access(final_filename, F_OK) == 0) {
		errno = EEXIST;
		say_error("failed to create '%s': file already exists", final_filename);
		goto error;
	}

	const char *filename = [self format_filename:lsn suffix:inprogress_suffix];

	/* .inprogress file can't contain confirmed records, overwrite it silently */
	file = fopen(filename, "w");
	if (file == NULL) {
		say_syserror("fopen of %s for writing failed", filename);
		goto error;
	}
	fbuf = set_file_buf(file, 1024 * 1024);

	l = [[xlog_class alloc] init_filename:filename fd:file dir:self vbuf:fbuf];

	/* reset local variables: they are included in l */
	fbuf = NULL;
	file = NULL;

	l->next_lsn = lsn;
	l->mode = LOG_WRITE;
	l->inprogress = 1;

	if ([l write_header:shard_scn_map] < 0) {
		say_syserror("failed to write header");
		goto error;
	}

	return l;
      error:
        if (file != NULL)
                fclose(file);
	free(fbuf);
        [l free];
	return NULL;
}


static i64
find(int count, const char *type, i64 needle, i64 *haystack, i64 *lsn)
{
	haystack += count - 1;
	lsn += count - 1;

	while (count) {
		if (*haystack < 0) /* error */
			return -1;
		/* if *haystack == 0 то вернуть последний файл, потому что мы не знаем заранее ,
		 есть ли в этом файле нужная запись или нет */
		if (*haystack <= needle) {
			say_debug2("%s: %s:%"PRIi64 " file_lsn:%"PRIi64, __func__, type, needle, *lsn);
			return *lsn;
		}

		haystack--;
		lsn--;
		count --;
	}

	say_warn("%s: requested %s:%"PRIi64" is missing", __func__, type, needle);
	return -1;
}

- (i64 *)
scan_scn_shard:(int)target_shard_id lsn:(i64 *)lsn count:(int)count
{
	i64 *scn = p0alloc(fiber->pool, sizeof(i64) * count);

	/* scn[i] == -1 if error,
	              0 if not present
		      b otherwise */

	for (int i = 0; i < count; i++) {
		const char *filename = [self format_filename:lsn[i]];
		FILE *file = fopen(filename, "r");
		if (file == NULL) {
			say_syserror("fopen of %s for reading failed", filename);
			scn[i] = -1;
			continue;
		}

		for (;;) {
			i64 tmp;
			int shard_id;
			char buf[256];

			if (fgets(buf, sizeof(buf), file) == NULL) {
				say_syserror("fgets");
				scn[i] = -1;
				break;
			}

			if (strcmp(buf, "\n") == 0 || strcmp(buf, "\r\n") == 0)
				break;

			if (sscanf(buf, "SCN-%i: %"PRIi64, &shard_id, &tmp) == 2) {
				if (target_shard_id == shard_id) {
					scn[i] = tmp;
					break;
				}
			}
		}
	}
	return scn;
}

- (XLog *)
find_with_lsn:(i64)lsn
{
	i64 *dir_lsn;
	ssize_t count = [self scan_dir:&dir_lsn];

	i64 file_lsn = find(count, "LSN", lsn, dir_lsn, dir_lsn);
	if (file_lsn <= 0)
		return nil;
	return [self open_for_read:file_lsn];
}

- (XLog *)
find_with_scn:(i64)scn shard:(int)shard_id
{
	i64 *dir_lsn, *dir_scn;
	ssize_t count = [self scan_dir:&dir_lsn];
	dir_scn = [self scan_scn_shard:shard_id lsn:dir_lsn count:count];

	i64 file_lsn = find(count, "SCN", scn, dir_scn, dir_lsn);
	if (file_lsn <= 0)
		return nil;
	return [self open_for_read:file_lsn];
}

@end

@implementation WALDir
- (XLogDir *)
init_dirname:(const char *)dirname_
{
        if ((self = [super init_dirname:dirname_])) {
		filetype = xlog_mark;
		suffix = ".xlog";
	}
	return self;
}
@end

@interface Snap12 : XLog12 {
	size_t bytes;
	ev_tstamp step_ts, last_ts;
}@end

@implementation Snap12
- (const struct row_v12 *)
append_row:(struct row_v12 *)row12 data:(const void *)data
{
	const struct row_v12 *ret = [super append_row:row12 data:data];
	if (ret == NULL)
		return NULL;

	bytes += sizeof(*row12) + row12->len;

	if (rows & 31)
		return ret;

	ev_now_update();
	if (last_ts == 0) {
		last_ts = ev_now();
		step_ts = ev_now();
	}

	const int io_rate_limit = cfg.snap_io_rate_limit * 1024 * 1024;
	if (io_rate_limit <= 0) {
		if (ev_now() - step_ts > 0.1) {
			if ([self flush] < 0)
				return NULL;
			if (cfg.snap_fadvise_dont_need)
				[self fadvise_dont_need];
			ev_now_update();
			step_ts = ev_now();
		}
		return ret;
	}

	if (ev_now() - step_ts > 0.02) {
		double delta = ev_now() - last_ts;
		size_t bps = bytes / delta;

		if (bps > io_rate_limit) {
			if ([self flush] < 0)
				return NULL;
			if (cfg.snap_fadvise_dont_need)
				[self fadvise_dont_need];
			ev_now_update();
			delta = ev_now() - last_ts;
			bps = bytes / delta;
		}

		if (bps > io_rate_limit) {
			double sec = delta * (bps - io_rate_limit) / io_rate_limit;
			usleep(sec * 1e6);
			ev_now_update();
		}
		step_ts = ev_now();
	}

	if (ev_now() > last_ts + 1) {
		bytes = 0;
		last_ts = step_ts = ev_now();
	}

	return ret;
}
@end


@implementation SnapDir
- (id)
init_dirname:(const char *)dirname_
{
        if ((self = [super init_dirname:dirname_])) {
		filetype = snap_mark;
		suffix = ".snap";
	}
	// rate limiting only v12 snapshots
	if (xlog_class == [XLog12 class])
		xlog_class = [Snap12 class];
        return self;
}
@end

/**
 * @brief Вывод данных записи в виде шестнадцатеричного дампа
 */
static void
hexdump (struct tbuf* _out, u16 _tag __attribute__((unused)), struct tbuf* _row_data)
{
	tbuf_printf (_out, "%s", tbuf_to_hex (_row_data));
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

		tbuf_putc(_buf, ' ');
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
			int ver = read_u8(&row_data);
			if (ver != 0)
			{
				tbuf_printf (_buf, "unknow version: %i", ver);
				break;
			}

			u8 type                 = read_u8    (&row_data);
			u32 estimated_row_count = read_u32   (&row_data);
			u32 run_crc             = read_u32   (&row_data);
			const char* mod_name    = read_bytes (&row_data, 16);

			switch (tag & TAG_MASK)
			{
				case shard_create:
					tbuf_printf (_buf, "SHARD_CREATE");
					break;

				case shard_alter:
					tbuf_printf (_buf, "SHARD_ALTER");
					break;

				default:
					assert (false);
			}

			tbuf_printf (_buf, " shard_id:%i", _row->shard_id);

			switch (type)
			{
				case SHARD_TYPE_PAXOS:
					tbuf_printf (_buf, " PAXOS");
					break;

				case SHARD_TYPE_POR:
					tbuf_printf (_buf, " POR");
					break;

				case SHARD_TYPE_PART:
					tbuf_printf (_buf, " PART");
					break;

				default:
					assert (false);
			}

			tbuf_printf (_buf, " %s", mod_name);
			tbuf_printf (_buf, " count:%i run_crc:0x%08x", estimated_row_count, run_crc);
			tbuf_printf (_buf, " master:%s", (const char *)read_bytes (&row_data, 16));
			while (tbuf_len (&row_data) > 0)
			{
				const char* s = read_bytes (&row_data, 16);
				if (strlen (s))
					tbuf_printf (_buf, " repl:%s", s);
			}

			break;
		}

		case shard_final:
		case snap_final:
		case nop:
			break;

		case paxos_promise:
		case paxos_nop:
		{
			u64 ballot = read_u64 (&row_data);
			tbuf_printf (_buf, "ballot:%"PRIx64, ballot);
			break;
		}

		case paxos_accept:
		{
			u64 ballot    = read_u64 (&row_data);
			u16 inner_tag = read_u16 (&row_data);
			u32 value_len = read_u32 (&row_data);
			(void)value_len; // чтобы не ругалось при сборке без assert
			assert (value_len == tbuf_len (&row_data));

			tbuf_printf (_buf, "ballot:%"PRIx64" it:%s ", ballot, xlog_tag_to_a(inner_tag));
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

		default:
			_handler (_buf, _row->tag, &row_data);
	}
}

register_source();
