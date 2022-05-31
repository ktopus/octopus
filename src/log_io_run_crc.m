/*
 * Copyright (C) 2014, 2016 Mail.RU
 * Copyright (C) 2014, 2016 Yuriy Vostrikov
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
#import <pickle.h>
#import <log_io.h>
#import <say.h>

#include <third_party/crc32.h>

void
run_crc_calc (u32* _crc, u16 _tag, const void* _data, int _len)
{
	int tag_type = _tag & ~TAG_MASK;
	int tag      = _tag & TAG_MASK;

	//
	// Учитываем при расчёте CRC32 только команды журнала, пользовательские
	// данные и команды изменения конфигурации шарда
	//
	if (((tag_type == TAG_WAL) && ((tag == wal_data) || (tag >= user_tag))) || (tag == shard_alter))
		*_crc = crc32c (*_crc, _data, _len);
}

void
run_crc_record (struct run_crc* _run_crc, struct run_crc_hist _entry)
{
	say_debug ("save crc_hist SCN:%"PRIi64" CRC:0x%08x", _entry.scn, _entry.value);

	_run_crc->hist[++(_run_crc->i)%nelem (_run_crc->hist)] = _entry;
}

void
run_crc_verify (struct run_crc* _run_crc, struct tbuf* _buf)
{
	//
	// Загружаем из буфера SCN записи, до которой расчитана данная
	// контрольная сумма
	//
	i64 scn = read_u64 (_buf);
	//
	// Значение контрольной суммы из лога
	//
	u32 value = read_u32 (_buf);
	//
	// Игнорируем run_crc_mod
	//
	read_u32 (_buf);

	//
	// Ищем в истории контрольных сумм сумму, соответствующую
	// данному scn
	//
	struct run_crc_hist* h = NULL;
	for (unsigned i = _run_crc->i, j = 0; j < nelem (_run_crc->hist); ++j, --i)
	{
		struct run_crc_hist* p = _run_crc->hist + (i%nelem (_run_crc->hist));
		if (p->scn == scn)
		{
			h = p;
			break;
		}
	}

	//
	// Если соотсветствующая запись не найдена, то проверка
	// невозможна
	//
	if (!h)
	{
		say_warn ("run_crc: crc history too short CRC_SCN:%"PRIi64, scn);
		return;
	}

	//
	// Проверяем контрольную сумму. Если она не совпала хотя
	// бы один раз, то это значит что целостность журнала
	// безвозвратно нарушена
	//
	_run_crc->mismatch |= (h->value != value);
	//
	// Время последней сверки контрольных сумм
	//
	_run_crc->verify_tstamp = ev_now ();

	//
	// Сообщаем результат сверки в лог
	//
	if (h->value != value)
		say_error ("run_crc: error SCN:%"PRIi64" saved:0x%08x computed:0x%08x", scn, value, h->value);
	else
		say_info ("run_crc: ok SCN:%"PRIi64, h->scn);
}

ev_tstamp
run_crc_lag (struct run_crc* _run_crc)
{
	return ev_now () - _run_crc->verify_tstamp;
}

const char*
run_crc_status (struct run_crc* _run_crc)
{
	if (_run_crc->mismatch)
		return "LOG_CRC_MISMATCH";
	return "ok";
}

register_source();
