/**
 * @brief Базовые классы иерархии объектов octopus
 *
 * @author Yuriy Vostrikov
 * @author Sergey N. Yatskevich <syatskevich@mail.ru>
 */
#ifndef __OBJECT_H
#define __OBJECT_H

#include <objc/Object.h>
#include <palloc.h>
#include <util.h>

#if HAVE_OBJC_RUNTIME_H
#include <objc/runtime.h>
#elif HAVE_OBJC_OBJC_API_H
static inline Class object_getClass(id o) {
	return o->class_pointer;
}
#endif
Class object_setClass(id, Class);
size_t class_getInstanceSize(Class class);
void *object_getIndexedIvars(id);
const char* sel_getName(SEL);

#if HAVE_OBJC_RUNTIME_H
#include <objc/runtime.h>
#elif HAVE_OBJC_OBJC_API_H
#include <objc/objc-api.h>
#define	objc_lookUpClass objc_lookup_class
#endif

/**
 * @brief Расширение корневой точки всех классов иерархии octopus дополнительным
 *        функционалом
 */
@interface Object (Octopus)
	/**
	 * @brief Смещение поля класса с заданным именем
	 */
	+(size_t)offsetOf:(const char*)_ivar;
#if !HAVE_OBJC_OBJC_API_H
	/**
	 * @brief Дескриптор класса
	 */
	+(Class)class;

	/**
	 * @brief Имя класса
	 */
	+(const char*)name;

	/**
	 * @brief Распределить память для объекта класса
	 */
	+(id)alloc;

	/**
	 * @brief Инициализация объекта класса
	 */
	-(id)init;

	/**
	 * @brief Удалить объект класса
	 */
	-(id)free;

	/**
	 * @brief Является ли данный объект объектом заданного класса или одного
	 *        из его подклассов
	 *
	 * Аналог C++ dynamic_cast и может быть заменено на него при портировании.
	 */
	-(BOOL)isKindOf:(Class)_class;

	/**
	 * @brief Проверить поддержку протокола объектом
	 *
	 * Например: [object conformsToProtocol:@protocol(MyProtocol)], что тоже
	 * может быть заменено на dynamic_cast при портировании кода в C++.
	 */
	-(BOOL)conformsToProtocol:(Protocol*)_protocol;

	//
	// FIXME: Данные методы будут удалены после переработки index.lua и
	//        удаления objc.lua, так как не имеют прямых аналогов в C++
	//        и затрудняют портирование
	//
	-(BOOL)respondsTo:(SEL)aSel;
	-(BOOL)isMemberOf:(Class)class;
	-(id)perform:(SEL)aSel;
	-(id)perform:(SEL)aSel with:(id)o;
	-(id)perform:(SEL)aSel with:(id)o1 with:(id)o2;
	-(IMP)methodFor:(SEL)aSel;
	-(id)subclassResponsibility:(SEL)cmd;
#endif
@end

/**
 * @brief Протокол управления временем жизни объекта
 *
 * При создании объекта он обязан иметь единичный счётчик ссылок, так что
 * дополнительную ссылку можно не захватывать.
 *
 * Протокол вынесен отдельно для того, чтобы можно было при определении
 * других протоколов требовать поддержку данного.
 */
@protocol Unknown
	/**
	 * @brief Текущее число ссылок на объект
	 */
	-(int) refs;

	/**
	 * @brief Захватить дополнительную ссылку на объект
	 */
	-(id) retain;

	/**
	 * @brief Освободить ссылку на объект
	 *
	 * В случае, если это была последняя ссылка на объект, то он будет удалён
	 * из памяти.
	 */
	-(id) release;

	/**
	 * @brief Передать ссылку на объект сборщику мусора нити для освобождения
	 *
	 * @warning Новая ссылка при этом не захватывается!
	 */
	-(id) autorelease;
@end

/**
 * @brief Базовая реализация протокола Unknown
 */
@interface Unknown : Object<Unknown>
	{
		/**
		 * @brief Счётчик ссылок на объект
		 */
		int rc;
	}

	/**
	 * @brief Начальная инициализация счётчика ссылок
	 */
	-(id) init;

	/**
	 * @name Реализация протокола Unknown
	 */
	/** @{*/
	-(int) refs;
	-(id) retain;
	-(id) release;
	-(id) autorelease;
	/** @}*/
@end

/**
 * @brief Ошибка с привязкой дополнительной информации о причинах и месте
 *        возникновения для передачи в точку обработки
 */
@interface Error : Unknown
	{
		/**
		 * @brief Причина возникновения ошибки
		 *
		 * Распределяется как часть объекта, отдельного освобождение не требует.
		 */
		char* reason;

		/**
		 * @brief Путь к месту возникновения ошибки
		 *
		 * Распределяется как часть объекта, отдельного освобождение не требует.
		 */
		char* backtrace;

		/**
		 * @brief Строка, сгенерировавшая ошибку
		 */
		unsigned line;

		/**
		 * @brief Файл, в котором была сгенерирована ошибка
		 *
		 * Указатель на статическую строку, освобождения не требует.
		 */
		const char* file;
	}

	+(id)alloc;
	+(id)alloc: (size_t)_add;
	+(id)with_reason:(const char*)reason;
	+(id)with_format:(const char*)format, ...;
	+(id)with_backtrace:(const char*)backtrace reason:(const char*)reason;
	+(id)with_backtrace:(const char*)backtrace format:(const char*)format, ...;

	-(id)init_line:(unsigned)_line file:(const char*)_file;
	-(const char*)reason;
	-(const char*)backtrace;
	-(const char*)file;
	-(unsigned) line;
@end

#define raise_fmt(fmt, ...)						\
	do {								\
		say_debug("raise at %s:%i " fmt,			\
			  __FILE__, __LINE__, ##__VA_ARGS__);		\
		@throw [[Error with_backtrace: tnt_backtrace()          \
			      format: (fmt), ##__VA_ARGS__]		\
			   init_line: __LINE__				\
			        file: __FILE__];			\
	} while(0)

#define ERROR_NEW(cls, fmt, ...) \
		[[cls with_format: (fmt), ##__VA_ARGS__]     \
				    init_line: __LINE__	       \
					 file: __FILE__]

#define raise_fast(fmt, ...)						\
		@throw ERROR_NEW(Error, fmt, ##__VA_ARGS__)

#endif
