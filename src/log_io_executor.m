/**
 * @file
 * @brief Базовая реализация объекта состояния шарда
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#include <config.h>

#include <util.h>
#include <say.h>

#include "log_io_executor.h"

@implementation DefaultExecutor
-(DefaultExecutor*)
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

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	if ((_tag == (shard_state|TAG_SYS)) && (_len == sizeof (i8)))
		m_state = *(const i8*)_data;
}

-(void)
info:(struct tbuf*)_out pfx:(const char*)_pfx dlm:(const char*)_dlm sfx:(const char*)_sfx;
{
	(void)_out;
	(void)_pfx;
	(void)_dlm;
	(void)_sfx;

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
	return [super free];
}
@end

register_source ()
