/*
 * Copyright (c) 2009-2012, Redis Ltd.
 * Copyright (c) 2012, Twitter, Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 *   * Redistributions of source code must retain the above copyright notice,
 *     this list of conditions and the following disclaimer.
 *   * Redistributions in binary form must reproduce the above copyright
 *     notice, this list of conditions and the following disclaimer in the
 *     documentation and/or other materials provided with the distribution.
 *   * Neither the name of Redis nor the names of its contributors may be used
 *     to endorse or promote products derived from this software without
 *     specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

/* Test-only shim for the Valkey 9.1.2 listpack oracle.
 * The allocator below is a minimal zmalloc replacement; the verbatim util.c
 * copies (digits10, ll2string, ull2string, string2llScalar) used to live here
 * and are now provided by the verbatim util.c in the zsl oracle library.
 * Valkey is BSD-3-Clause (see the repository NOTICE). */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>
#include "util.h"
#include "zmalloc.h"

/* ---- allocator with a per-thread request trace ---- */
static _Thread_local size_t trace_buf[1 << 16];
static _Thread_local size_t trace_len;
void oracle_trace_reset(void) { trace_len = 0; }
size_t oracle_trace_len(void) { return trace_len; }
size_t oracle_trace_get(size_t i) { return trace_buf[i]; }
static void trace(size_t n) { if (trace_len < (1 << 16)) trace_buf[trace_len++] = n; }

#define HDR 16
void *zmalloc_usable(size_t size, size_t *usable) {
    trace(size);
    unsigned char *m = malloc(size + HDR);
    if (!m) return NULL;
    *(size_t *)m = size;
    if (usable) *usable = size;
    return m + HDR;
}
void *zrealloc_usable(void *ptr, size_t size, size_t *usable) {
    trace(size);
    unsigned char *m = realloc((unsigned char *)ptr - HDR, size + HDR);
    if (!m) return NULL;
    *(size_t *)m = size;
    if (usable) *usable = size;
    return m + HDR;
}
void *zmalloc(size_t size) { return zmalloc_usable(size, NULL); }
void *zcalloc(size_t size) { void *p = zmalloc(size); if (p) memset(p, 0, size); return p; }
void *ztrycalloc(size_t size) { return zcalloc(size); }
void *zrealloc(void *ptr, size_t size) { return zrealloc_usable(ptr, size, NULL); }
void *ztrymalloc(size_t size) { return zmalloc(size); }
void *ztryrealloc(void *ptr, size_t size) { return zrealloc(ptr, size); }
void *ztrymalloc_usable(size_t size, size_t *usable) { return zmalloc_usable(size, usable); }
void *ztryrealloc_usable(void *ptr, size_t size, size_t *usable) { return zrealloc_usable(ptr, size, usable); }
char *zstrdup(const char *s) { size_t l = strlen(s) + 1; char *p = zmalloc(l); memcpy(p, s, l); return p; }
void zfree(void *ptr) { if (ptr) free((unsigned char *)ptr - HDR); }
void zfree_with_size(void *ptr, size_t size) { (void)size; zfree(ptr); }
size_t zmalloc_usable_size(void *ptr) { return *(size_t *)((unsigned char *)ptr - HDR); }
size_t zmalloc_size(void *ptr) { return zmalloc_usable_size(ptr); }
void zmadvise_dontneed(void *ptr, size_t size_hint) { (void)ptr; (void)size_hint; }
void zmadvise_dontneed_range(void *ptr, size_t size) { (void)ptr; (void)size; }

/* NOTE (ADR-0012 step 1): the verbatim util.c copies (wangHash64, digits10,
 * ll2string, ull2string, string2llScalar, string2ll) used to live here; they are
 * now provided by the verbatim util.c in the zsl oracle library. */
#include <time.h>
static uint64_t oracle_monotonic_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}
uint64_t (*getMonotonicUs)(void) = oracle_monotonic_us;
/* Expiry clock for entryIsExpired (entry.c reads commandTimeSnapshot). */
long long commandTimeSnapshot = 0;
void dismissSds(char *s) { (void)s; }

/* ---- ziplist oracle (test only): thin wrappers over the verbatim valkey-9.1.2 ziplist.c ---- */
#include "ziplist.h"

typedef struct {
    unsigned char *out;
    size_t cap, len;
    int overflow;
} zl_ctx;

static void zl_put(zl_ctx *c, const void *b, size_t n) {
    if (c->len + n > c->cap) { c->overflow = 1; return; }
    memcpy(c->out + c->len, b, n);
    c->len += n;
}

/* The entry callback records what rdb.c's _listZiplistEntryConvertAndValidate would see:
 * kind 1 = string (u32 length, bytes), kind 2 = integer (i64). */
static int zl_cb(unsigned char *p, unsigned int head_count, void *u) {
    (void)head_count;
    zl_ctx *c = u;
    unsigned char *str;
    unsigned int slen;
    long long vll;
    if (!ziplistGet(p, &str, &slen, &vll)) return 0;
    if (str) {
        unsigned char k = 1;
        uint32_t l = slen;
        zl_put(c, &k, 1); zl_put(c, &l, 4); zl_put(c, str, slen);
    } else {
        unsigned char k = 2;
        int64_t v = vll;
        zl_put(c, &k, 1); zl_put(c, &v, 8);
    }
    return 1;
}

/* Returns -1 when ziplistValidateIntegrity rejects the blob, -2 when `out` was too small,
 * otherwise the number of bytes written to `out`. */
long oracle_zl_validate(unsigned char *zl, size_t size, int deep, unsigned char *out, size_t cap) {
    zl_ctx c = {out, cap, 0, 0};
    if (!ziplistValidateIntegrity(zl, size, deep, zl_cb, &c)) return -1;
    if (c.overflow) return -2;
    return (long)c.len;
}

unsigned char *oracle_zl_new(void) { return ziplistNew(); }
unsigned char *oracle_zl_push(unsigned char *zl, const unsigned char *s, size_t len, int tail) {
    return ziplistPush(zl, (unsigned char *)s, (unsigned int)len, tail ? ZIPLIST_TAIL : ZIPLIST_HEAD);
}
size_t oracle_zl_blob_len(unsigned char *zl) { return ziplistBlobLen(zl); }
void oracle_zl_free(unsigned char *zl) { zfree(zl); }
