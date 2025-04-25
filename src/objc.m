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
class_getInstanceSize(Class class)
{
	return class_get_instance_size(class);
}

Class
object_setClass(id obj, Class class)
{
	if (!obj)
		return Nil;

	Class old = obj->class_pointer;
	obj->class_pointer = class;
	return old;
}

void *
object_getIndexedIvars(id obj)
{
	return (u8*)obj + class_get_instance_size(obj->class_pointer);
}

const char*
sel_getName(SEL sel)
{
	return sel_get_name(sel);
}

Ivar_t
class_getInstanceVariable(void *s, const char *ivar)
{
	struct objc_class *cl = s;
	int i;
	for (i = 0; i < cl->ivars->ivar_count; i++) {
		if (strcmp(ivar, cl->ivars->ivar_list[i].ivar_name) == 0)
			return &cl->ivars->ivar_list[i];
	}
	return NULL;
}

ptrdiff_t
ivar_getOffset(Ivar_t ivar)
{
	return ivar->ivar_offset;
}
#else
# error Unknown runtime
#endif

@implementation Object (Octopus)
+(size_t)
offsetOf: (const char*)ivar
{
	return ivar_getOffset(class_getInstanceVariable(self, ivar));
}

+(Class)
class
{
	return self;
}

+(const char *)
name
{
	return class_getName(self);
}

#if !HAVE_OBJC_OBJC_API_H
+(id)
alloc
{
	Class class = (Class)self;
	id obj = calloc(1, class_getInstanceSize(class));
	object_setClass(obj, class);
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
	return class_conformsToProtocol (object_getClass (self), _protocol);
}

-(BOOL)
isMemberOf:(Class)_class
{
	Class class = object_getClass (self);
	return class == _class;
}

-(BOOL)
respondsTo:(SEL)_sel
{
	Class class = object_getClass (self);
	return class_respondsToSelector (class, _sel);
}

- (IMP)
methodFor:(SEL)aSel
{
	return objc_msg_lookup(self, aSel);
}

- (id)
perform:(SEL)selector
{
#if OBJC_GNU_RUNTIME
	return objc_msg_lookup(self, selector)(self, selector);
#elif OBJC_APPLE_RUNTIME
	return objc_msgSend(self, selector);
#else
# error Unknown runtime
#endif
}

- (id)
perform:(SEL)selector with:(id)o
{
#if OBJC_GNU_RUNTIME
	return objc_msg_lookup(self, selector)(self, selector, o);
#elif OBJC_APPLE_RUNTIME
	return objc_msgSend(self, selector, o);
#endif
}
- (id)
perform:(SEL)selector with:(id)o1 with:(id)o2
{
#if OBJC_GNU_RUNTIME
	return objc_msg_lookup(self, selector)(self, selector, o1, o2);
#elif OBJC_APPLE_RUNTIME
	return objc_msgSend(self, selector, o1, o2);
#endif
}

-(id)
subclassResponsibility:(SEL)cmd
{
	raise_fmt("[%s %s] should be overriden", [[self class] name], sel_getName(cmd));
}
#endif
@end

/**
 * @brief Освобождение ссылки на объект в процессе сборки мусора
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
	assert (rc == 0);

	[super init];
	rc = 1;
	return self;
}

-(int)
refs
{
	assert (rc > 0);

	return rc;
}

-(id)
retain
{
	assert (rc > 0);

	++rc;
	return self;
}

-(id)
release
{
	assert (rc > 0);

	if (--rc == 0)
		return [self free];
	return self;
}

-(id)
autorelease
{
	//
	// Гарантируем, что объект размещён по адресу, выровненному по двум
	// байтам
	//
	assert (((uintptr_t)self&1) == 0);
	assert (rc > 0);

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
	Error* o = calloc (1, class_getInstanceSize (class) + _add);
	object_setClass (o, class);
	return o;
}

+(id)
with_reason: (const char*) reason
{
	Class class = (Class)self;
	size_t len = strlen(reason);
	Error *err = [[class alloc: len+1] init];
	err->reason = (char*)err + class_getInstanceSize(class);
	memcpy(err->reason, reason, len);
	err->reason[len] = 0;
	return err;
}

+(id)
with_format: (const char*) format, ...
{
	Class class = (Class)self;
	int len;
	va_list ap;
	va_start(ap, format);
	len = vsnprintf(NULL, 0, format, ap);
	assert(len >= 0);
	va_end(ap);

	Error *err = [[class alloc: len+1] init];
	err->reason = (char*)err + class_getInstanceSize(class);

	va_start(ap, format);
	vsnprintf(err->reason, len+1, format, ap);
	va_end(ap);
	return err;
}

+(id)
with_backtrace: (const char *)backtrace
	format: (const char*) format, ...
{
	Class class = (Class)self;
	size_t blen = strlen(backtrace);
	int rlen;
	va_list ap;
	va_start(ap, format);
	rlen = vsnprintf(NULL, 0, format, ap);
	assert(rlen >= 0);
	va_end(ap);

	Error *err = [[class alloc: blen+rlen+2] init];
	err->reason = (char*)err + class_getInstanceSize(class);
	err->backtrace = err->reason + rlen + 1;

	va_start(ap, format);
	vsnprintf(err->reason, rlen+1, format, ap);
	va_end(ap);
	memcpy(err->backtrace, backtrace, blen);
	err->backtrace[blen] = 0;
	return err;
}

+(id)
with_backtrace: (const char *)backtrace
	reason: (const char*)reason;
{
	Class class = (Class)self;
	size_t blen = strlen(backtrace);
	size_t rlen = strlen(reason);
	Error *err = [[class alloc: blen+rlen+2] init];
	err->reason = (char*)err + class_getInstanceSize(class);
	err->backtrace = err->reason + rlen + 1;
	memcpy(err->reason, reason, rlen);
	err->reason[rlen] = 0;
	memcpy(err->backtrace, backtrace, blen);
	err->backtrace[blen] = 0;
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
