/**
 * @file
 * @brief Базовая реализация объекта состояния шарда
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@gmail.com>
 *
 * @copyright Mail.RU
 */
#import <util.h>
#import <say.h>

#import <log_io_executor.h>

@implementation DefaultExecutor
-(DefaultExecutor*)
init_with_shard:(id<Shard>)_shard
{
	[super init];

	m_shard = _shard;
	m_state = SHARD_STATE_INITIAL;

	return self;
}

-(const char*)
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

-(void)
apply:(u16)_tag len:(u32)_len data:(const void*)_data
{
	if ((_tag == (shard_state|TAG_SYS)) && (_len == sizeof (i8)))
		m_state = *(const i8*)_data;
}

-(void)
print:(u16)_tag len:(u32)_len data:(const void*)_data into:(struct tbuf*)_buf
{
	(void)_tag;
	(void)_len;
	(void)_data;
	(void)_buf;

	panic ("%s: must be reimplemented in subclass", __func__);
}

-(int)
snapshot
{
	panic ("%s: must be reimplemented in subclass", __func__);
}

-(id)
free
{
	return [super free];
}
@end

register_source ()
