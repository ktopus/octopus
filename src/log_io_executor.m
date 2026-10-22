/**
 * @file
 * @brief Базовая реализация объекта состояния шарда
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <util.h>
#include <say.h>

#include <log_io_recovery.h>
#include "log_io_executor.h"

@implementation DefaultExecutor
-(id)
init_with_shard:(id<Shard>)_shard
{
	[super init];

	m_shard = _shard;
	m_state = SHARD_STATE_INITIAL_D;

	return self;
}

-(const struct tnt_module*)
module
{
	panic ("%s: must be reimplemented in subclass", __func__);
	return NULL;
}

-(id<Shard>)
shard
{
	return m_shard;
}

-(i8)
state
{
	return m_state;
}

-(u8)
opstate
{
	return 0;
}

-(bool)
needwlock:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source
{
	(void)_tag;
	(void)_len;
	(void)_data;
	(void)_source;

	//
	// По умолчанию записи исключительной блокировки не требуют
	//
	return false;
}

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data source:(u8)_source
{
	assert (_tag == (shard_state|TAG_TYPE_SYS));
	assert (_len == sizeof (i8));
	assert ((_source == SHARD_ROW_LOCAL) || (_source == SHARD_ROW_REMOTE));

	//
	// Проверяем валидность нового состояния
	//
	i8 state = *(const i8*)_data;
	switch (state)
	{
		case SHARD_STATE_VALID_D:
		case SHARD_STATE_INITIAL_D:
		case SHARD_STATE_INVALID_D:
		case SHARD_STATE_INVALID_RUN_CRC_D:
		case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
		case SHARD_STATE_LOCAL_SNAP_D:
		case SHARD_STATE_LOCAL_XLOG_D:
		case SHARD_STATE_REMOTE_SNAP_D:
		case SHARD_STATE_REMOTE_XLOG_D:
		case SHARD_STATE_DETACHED_D:
			break;

		case SHARD_STATE_RETRY_LATER_D:
			assert ("RETRY_LATER is not allowed here" && false);
			return;

		default:
			assert ("unknown state" && false);
			return;
	}

	//
	// Проверяем валидность переходов
	//
	switch (m_state)
	{
		//
		// Переход из отсоединённого состояния в любое другое заблокирован
		//
		case SHARD_STATE_DETACHED_D:
			assert (state == SHARD_STATE_DETACHED_D);
			break;

		//
		// Из невалидных состояний можно перейти только в отсоединённое
		//
		case SHARD_STATE_INVALID_D:
		case SHARD_STATE_INVALID_RUN_CRC_D:
		case SHARD_STATE_INVALID_WLOG_MISMATCH_D:
			assert (state == SHARD_STATE_DETACHED_D);
			break;

		default:
			break;
	}

	//
	// Только в нормальном режиме переход к работе откладывается до последней
	// возможности. Иначе в local hot standby, который никогда не грузит данные
	// с другого инстанса переход к работе вообще никогда не произойдёт
	//
	if ((rcvr_mode () == RCVR_MODE_STANDBY_LOCAL) || (state != SHARD_STATE_VALID_D) || (_source == SHARD_ROW_REMOTE))
		m_state = state;
}

-(void)
info:(struct tbuf*)_out ind:(u8)_ind;
{
	(void)_out;
	(void)_ind;

	panic ("%s: must be reimplemented in subclass", __func__);
}

-(u64)
snapshot:(XLog*)_snap ssn:(u64)_ssn
{
	(void)_snap;

	panic ("%s: must be reimplemented in subclass", __func__);

	return _ssn;
}

-(id)
free
{
	//
	// Проверяем что при удалении объект состояния находится в корректном
	// статусе
	//
	assert (m_state == SHARD_STATE_DETACHED_D);

	return [super free];
}

bool
executor_is_valid (DefaultExecutor* _executor)
{
	return _executor ? (_executor->m_state == SHARD_STATE_VALID_D) : false;
}
@end

register_source ()
