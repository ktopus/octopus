/**
 * @brief Базовые классы иерархии объектов octopus
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#import <util.h>
#import <fiber.h>
#import <objc.h>
#import <palloc.h>
#import <say.h>
#import <config.h>

#if HAVE_OBJC_RUNTIME_H
#include <objc/runtime.h>
#include <objc/message.h>
#elif HAVE_OBJC_OBJC_API_H
#include <objc/objc-api.h>
#include <objc/objc.h>
size_t
class_getInstanceSize (Class _class)
{
	return class_get_instance_size (_class);
}

Class
object_setClass (id _o, Class _class)
{
	if (!_o)
		return Nil;

	Class class = _o->class_pointer;
	_o->class_pointer = _class;
	return class;
}
#else
# error Unknown runtime
#endif

#if !HAVE_OBJC_OBJC_API_H
@implementation Object (Octopus)
+(Class)
class
{
	return self;
}

+(const char*)
name
{
	return class_getName (self);
}

+(id)
alloc
{
	Class class = (Class)self;
	id obj = xcalloc (1, class_getInstanceSize (class));
	object_setClass (obj, class);
	return obj;
}

-(id)
init
{
	return self;
}

-(id)
free
{
	free (self);
	return nil;
}

-(BOOL)
isKindOf:(Class)_kind
{
	for (Class class = object_getClass (self); class; class = class_getSuperclass (class))
	{
		if (class == _kind)
			return 1;
	}

	return 0;
}

-(BOOL)
conformsToProtocol:(Protocol*)_protocol
{
	for (Class class = object_getClass (self); class; class = class_getSuperclass (class))
	{
		if (class_conformsToProtocol (class, _protocol))
			return 1;
	}

	return 0;
}
@end
#endif

/**
 * @brief Освобождение ссылки на объект в процессе сборки мусора
 *
 * Эта функция используется только при работе fiber_gc и устанавливается
 * при вызове метода autorelease.
 */
static void
unknown_releaser (void* _o)
{
	[(id)_o release];
}

@implementation Unknown
-(id)
init
{
	assert (m_rc == 0);

	[super init];
	m_rc = 1;
	return self;
}

-(int)
refs
{
	assert (m_rc > 0);

	return m_rc;
}

-(id)
retain
{
	assert (m_rc > 0);

	++m_rc;
	return self;
}

-(id)
release
{
	assert (m_rc > 0);

	if (--m_rc == 0)
		return [self free];
	return self;
}

-(id)
autorelease
{
	assert (m_rc > 0);

	fiber_autorelease ((void*)self, unknown_releaser);
	return self;
}
@end

@implementation Error
+(id)
alloc
{
	panic ("%s should not be called, use +alloc:(size_t)_add instead", __func__);
}

+(id)
alloc:(size_t)_add
{
	Class class = (Class)self;
	Error* err = xcalloc (1, class_getInstanceSize (class) + _add);
	object_setClass (err, class);
	return err;
}

+(id)
with_reason:(const char*)_reason
{
	Class class = (Class)self;
	size_t len = strlen (_reason);
	Error* err = [[class alloc:len + 1] init];
	err->reason = (char*)err + class_getInstanceSize (class);
	memcpy (err->reason, _reason, len);
	err->reason[len] = '\0';
	return err;
}

+(id)
with_format:(const char*)_format, ...
{
	Class class = (Class)self;

	int len;
	va_list ap;
	va_start (ap, _format);
	len = vsnprintf (NULL, 0, _format, ap);
	assert (len >= 0);
	va_end (ap);

	Error* err = [[class alloc:len + 1] init];
	err->reason = (char*)err + class_getInstanceSize (class);

	va_start (ap, _format);
	vsnprintf (err->reason, len + 1, _format, ap);
	va_end (ap);
	return err;
}

+(id)
with_backtrace:(const char*)_backtrace format:(const char*)_format, ...
{
	Class class = (Class)self;

	size_t blen = strlen (_backtrace);

	int rlen;
	va_list ap;
	va_start (ap, _format);
	rlen = vsnprintf (NULL, 0, _format, ap);
	assert (rlen >= 0);
	va_end (ap);

	Error* err = [[class alloc:blen + rlen + 2] init];
	err->reason = (char*)err + class_getInstanceSize (class);
	err->backtrace = err->reason + rlen + 1;

	va_start (ap, _format);
	vsnprintf (err->reason, rlen + 1, _format, ap);
	va_end (ap);

	memcpy (err->backtrace, _backtrace, blen);
	err->backtrace[blen] = '\0';

	return err;
}

+(id)
with_backtrace:(const char*)_backtrace reason:(const char*)_reason
{
	Class class = (Class)self;

	size_t blen = strlen(_backtrace);
	size_t rlen = strlen(_reason);

	Error* err = [[class alloc:blen + rlen + 2] init];
	err->reason = (char*)err + class_getInstanceSize (class);
	err->backtrace = err->reason + rlen + 1;

	memcpy (err->reason, _reason, rlen);
	err->reason[rlen] = '\0';

	memcpy (err->backtrace, _backtrace, blen);
	err->backtrace[blen] = '\0';

	return err;
}

-(id)
init_line:(unsigned)_line file:(const char*)_file
{
	line = _line;
	file = _file;
	return self;
}

-(const char*)
reason
{
	return reason;
}

-(const char*)
backtrace
{
	return backtrace;
}

-(unsigned)
line
{
	return line;
}

-(const char*)
file
{
	return file;
}
@end

register_source ()
