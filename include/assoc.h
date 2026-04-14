/*
 * Copyright (C) 2011, 2012, 2013 Mail.RU
 * Copyright (C) 2011, 2012, 2013 Yuriy Vostrikov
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

#ifndef __ASSOC_H
#define __ASSOC_H

#include <third_party/murmur_hash2.h>

#include <util.h>
#include <vbuf.h>

#include <stdlib.h>

#define mh_name _i32
#define mh_key_t i32
#define mh_val_t void*
#include <mhash.h>

#define mh_name _u32
#define mh_key_t u32
#define mh_val_t void*
#include <mhash.h>

#define mh_name _i64
#define mh_key_t i64
#define mh_val_t void*
#include <mhash.h>

#define mh_name _u64
#define mh_key_t u64
#define mh_val_t void*
#include <mhash.h>

#define mh_name _cstr
#define mh_key_t const char*
#define mh_val_t void*
#define mh_hash(_h, _key) ({ const void* __0_key = (_key); MurmurHash2 (__0_key, strlen (__0_key), 13); })
#define mh_eq(_h, _a, _b) ({ strcmp ((_a), (_b)) == 0; })
#include <mhash.h>

#endif
