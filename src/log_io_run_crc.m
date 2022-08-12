/**
 * @file
 * @brief Модуль расчёта и проверки накопительных контрольных сумм
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <pickle.h>
#import <say.h>

#include <third_party/crc32.h>

#import <log_io_run_crc.h>

void
run_crc_calc (u32* _crc, u32 _len, const void* _data)
{
	//
	// Тот, кто запускает данный расчёт должен сам отвечать за то, какие
	// записи и данные должны в нём участвовать
	//
	*_crc = crc32c (*_crc, _data, _len);
}

void
run_crc_record (struct run_crc_log *_run_crc_log, struct run_crc_entry _entry)
{
	say_debug ("save crc_hist SCN:%"PRIi64" CRC:0x%08x", _entry.ssn, _entry.value);

	_run_crc_log->hist[++(_run_crc_log->i)%nelem (_run_crc_log->hist)] = _entry;
}

void
run_crc_verify (struct run_crc_log *_run_crc_log, u32 _len, const void *_data)
{
	assert (_run_crc_log);

	//
	// Проверяем корректность записи контрольной суммы
	//
	if (_len != (sizeof (i64) + 2*sizeof (u32)))
	{
		say_error ("got wrong crc with size %d instead %d", _len, (int)(sizeof (i64) + 2*sizeof (u32)));
		return;
	}

	//
	// Читать будем из буфера, так удобнее
	//
	struct tbuf b = TBUF (_data, _len, NULL);

	//
	// Загружаем из буфера @a scn записи, до которой расчитана данная
	// контрольная сумма
	//
	u64 ssn = read_u64 (&b);
	//
	// Значение контрольной суммы из лога
	//
	u32 value = read_u32 (&b);
	//
	// Игнорируем run_crc_mod
	//
	read_u32 (&b);

	//
	// Ищем в истории контрольных сумм сумму, соответствующую
	// данному @a scn
	//
	struct run_crc_entry* h = NULL;
	for (unsigned i = _run_crc_log->i, j = 0; j < nelem (_run_crc_log->hist); ++j, --i)
	{
		struct run_crc_entry* e = _run_crc_log->hist + (i%nelem (_run_crc_log->hist));
		if (e->ssn == ssn)
		{
			h = e;
			break;
		}
	}

	//
	// Если соотсветствующая запись не найдена, то проверка
	// невозможна
	//
	if (!h)
	{
		say_warn ("run_crc: crc history too short CRC_SCN:%"PRIi64, ssn);
		return;
	}

	//
	// Проверяем контрольную сумму. Если она не совпала хотя бы один раз, то
	// это значит что целостность журнала безвозвратно нарушена
	//
	_run_crc_log->mismatch = _run_crc_log->mismatch || (h->value != value);
	//
	// Время последней сверки контрольных сумм
	//
	_run_crc_log->verify_tstamp = ev_now ();

	//
	// Сообщаем результат сверки в лог
	//
	if (h->value != value)
		say_error ("run_crc: error SCN:%"PRIi64" saved:0x%08x computed:0x%08x", ssn, value, h->value);
	else
		say_info ("run_crc: ok SCN:%"PRIi64, h->ssn);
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
