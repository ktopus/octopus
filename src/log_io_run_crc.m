/**
 * @file
 * @brief Модуль расчёта и проверки накопительных контрольных сумм
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <stddef.h>
#include <third_party/crc32.h>

#include <vbuf.h>
#include <say.h>
#include <log_io_xlog.h>

#include "log_io_run_crc.h"

void
run_crc_calc (u32* _crc, u32 _len, const void* _data)
{
	assert (_crc && (_len > 0) && _data);

	//
	// Тот, кто запускает данный расчёт должен сам отвечать за то, какие записи
	// и данные должны в нём участвовать
	//
	*_crc = crc32c (*_crc, _data, _len);
}

void
run_crc_record (struct run_crc_log *_run_crc_log, struct run_crc_entry* _entry)
{
	assert (_run_crc_log && _entry);

	say_debug ("%s: save run_crc[%"PRIu64"] = 0x%08x into history",
			   __func__, _entry->ssn, _entry->value);
	_run_crc_log->hist[++(_run_crc_log->i)%nelem (_run_crc_log->hist)] = *_entry;
}

bool
run_crc_verify (struct run_crc_log* _run_crc_log, u16 _sid, u64 _ssn, u32 _run_crc, u32 _run_crc_mod _unused_)
{
	assert (_run_crc_log);
	assert (_sid < MAX_SHARDS);
	assert (_ssn > 0);

	//
	// Ищем в истории контрольных сумм сумму, соответствующую данному @a ssn
	//
	struct run_crc_entry* h = NULL;
	for (unsigned i = _run_crc_log->i, j = 0; j < nelem (_run_crc_log->hist); ++j, --i)
	{
		struct run_crc_entry* e = _run_crc_log->hist + (i%nelem (_run_crc_log->hist));
		if (e->ssn == _ssn)
		{
			h = e;
			break;
		}
	}

	//
	// Если соотсветствующая запись не найдена, то проверка невозможна и
	// считаем её пройденной успешно
	//
	// При массовом сохранении данных в журнале это вполне реальная история
	// из-за короткой истории :-)
	//
	if (!h)
	{
		say_info ("%s: shard:%"PRIu16" crc history too short for ssn:%"PRIu64,
				  __func__, _sid, _ssn);
		return true;
	}

	//
	// Проверяем контрольную сумму. Если она не совпала хотя бы один раз, то
	// это значит что целостность журнала безвозвратно нарушена
	//
	_run_crc_log->mismatch = _run_crc_log->mismatch || (h->value != _run_crc);
	//
	// Время последней сверки контрольных сумм
	//
	_run_crc_log->verify_tstamp = ev_now ();

	//
	// Сообщаем результат сверки в лог
	//
	if (h->value != _run_crc)
		say_error ("%s: shard:%"PRIu16" run_crc[%"PRIu64"] saved:0x%08x computed:0x%08x",
				   __func__, _sid, _ssn, h->value, _run_crc);
	else
		say_info ("%s: shard:%"PRIu16" run_crc[%"PRIu64"] = 0x%08x is ok",
				  __func__, _sid, h->ssn, h->value);

	return (h->value == _run_crc);
}

void
run_crc_verify_by_data (struct run_crc_log* _run_crc_log, u16 _sid, u32 _len, const void* _data)
{
	assert (_run_crc_log);
	assert (_sid < MAX_SHARDS);

	//
	// Проверяем корректность записи контрольной суммы
	//
	if (_len != (sizeof (u64) + 2*sizeof (u32)))
	{
		say_error ("%s: shard:%"PRIu16" got wrong crc with size %d instead %d",
				   __func__, _sid, _len, (int)(sizeof (u64) + 2*sizeof (u32)));
		return;
	}

	//
	// Читать будем из буфера, так удобнее
	//
	struct vbuf b;
	vbuf_ro (&b, _data, _len);

	//
	// Загружаем из буфера @a scn записи, до которой расчитана данная
	// контрольная сумма
	//
	u64 ssn = vbuf_read_u64 (&b);
	//
	// Значение контрольной суммы из лога
	//
	u32 run_crc = vbuf_read_u32 (&b);
	//
	// Игнорируем run_crc_mod
	//
	u32 run_crc_mod = vbuf_read_u32 (&b);

	//
	// Выполняем сверку
	//
	run_crc_verify (_run_crc_log, _sid, ssn, run_crc, run_crc_mod);
}

ev_tstamp
run_crc_lag (struct run_crc_log *_run_crc_log)
{
	return ev_now () - _run_crc_log->verify_tstamp;
}

const char*
run_crc_status (struct run_crc_log *_run_crc_log)
{
	if (_run_crc_log->mismatch)
		return "LOG_CRC_MISMATCH";
	return "ok";
}

register_source ()
