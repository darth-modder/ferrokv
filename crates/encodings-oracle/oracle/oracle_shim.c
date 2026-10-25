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
 * The util functions below are copied verbatim from valkey-9.1.2 src/util.c
 * (digits10, ll2string, ull2string, string2llScalar); the allocator is a minimal zmalloc
 * replacement. Valkey is BSD-3-Clause (see the repository NOTICE). */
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

/* ---- hashtable/entry oracle extras ---- */
uint64_t wangHash64(uint64_t hash) {
    hash = (~hash) + (hash << 21);
    hash = hash ^ (hash >> 24);
    hash = (hash + (hash << 3)) + (hash << 8);
    hash = hash ^ (hash >> 14);
    hash = (hash + (hash << 2)) + (hash << 4);
    hash = hash ^ (hash >> 28);
    hash = hash + (hash << 31);
    return hash;
}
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

/* ---- verbatim from util.c (copyright notice at the top of this file) ---- */
uint32_t digits10(uint64_t v) {
    if (v < 10) return 1;
    if (v < 100) return 2;
    if (v < 1000) return 3;
    if (v < 1000000000000UL) {
        if (v < 100000000UL) {
            if (v < 1000000) {
                if (v < 10000) return 4;
                return 5 + (v >= 100000);
            }
            return 7 + (v >= 10000000UL);
        }
        if (v < 10000000000UL) {
            return 9 + (v >= 1000000000UL);
        }
        return 11 + (v >= 100000000000UL);
    }
    return 12 + digits10(v / 1000000000000UL);
}
int ll2string(char *dst, size_t dstlen, long long svalue) {
    unsigned long long value;
    int negative = 0;

    /* The ull2string function with 64bit unsigned integers for simplicity, so
     * we convert the number here and remember if it is negative. */
    if (svalue < 0) {
        if (svalue != LLONG_MIN) {
            value = -svalue;
        } else {
            value = ((unsigned long long)LLONG_MAX) + 1;
        }
        if (dstlen < 2) goto err;
        negative = 1;
        dst[0] = '-';
        dst++;
        dstlen--;
    } else {
        value = svalue;
    }

    /* Converts the unsigned long long value to string*/
    int length = ull2string(dst, dstlen, value);
    if (length == 0) return 0;
    return length + negative;

err:
    /* force add Null termination */
    if (dstlen > 0) dst[0] = '\0';
    return 0;
}
int ull2string(char *dst, size_t dstlen, unsigned long long value) {
    static const char digits[201] = "0001020304050607080910111213141516171819"
                                    "2021222324252627282930313233343536373839"
                                    "4041424344454647484950515253545556575859"
                                    "6061626364656667686970717273747576777879"
                                    "8081828384858687888990919293949596979899";

    /* Check length. */
    uint32_t length = digits10(value);
    if (length >= dstlen) goto err;
    ;

    /* Null term. */
    uint32_t next = length - 1;
    dst[next + 1] = '\0';
    while (value >= 100) {
        int const i = (value % 100) * 2;
        value /= 100;
        memcpy(dst + next - 1, digits + i, 2);
        next -= 2;
    }

    /* Handle last 1-2 digits. */
    if (value < 10) {
        dst[next] = '0' + (uint32_t)value;
    } else {
        int i = (uint32_t)value * 2;
        memcpy(dst + next - 1, digits + i, 2);
    }
    return length;
err:
    /* force add Null termination */
    if (dstlen > 0) dst[0] = '\0';
    return 0;
}
static int string2llScalar(const char *s, size_t slen, long long *value) {
    const char *p = s;
    size_t plen = 0;
    int negative = 0;
    unsigned long long v;

    /* A string of zero length or excessive length is not a valid number. */
    if (plen == slen || slen >= LONG_STR_SIZE) return 0;

    /* Special case: first and only digit is 0. Also handle single-digit 1-9 here. */
    if (slen == 1 && p[0] >= '0' && p[0] <= '9') {
        if (value != NULL) *value = p[0] - '0';
        return 1;
    }

    /* Handle negative numbers: just set a flag and continue like if it
     * was a positive number. Later convert into negative. */
    if (p[0] == '-') {
        negative = 1;
        p++;
        plen++;

        /* Abort on only a negative sign. */
        if (plen == slen) return 0;
    }

    /* First digit should be 1-9, otherwise the string should just be 0. */
    if (p[0] >= '1' && p[0] <= '9') {
        v = p[0] - '0';
        p++;
        plen++;
    } else {
        return 0;
    }

    /* Parse all the other digits, checking for overflow at every step. */
    while (plen < slen && p[0] >= '0' && p[0] <= '9') {
        if (v > (ULLONG_MAX / 10)) /* Overflow. */
            return 0;
        v *= 10;

        if (v > (ULLONG_MAX - (p[0] - '0'))) /* Overflow. */
            return 0;
        v += p[0] - '0';

        p++;
        plen++;
    }

    /* Return if not all bytes were used. */
    if (plen < slen) return 0;

    /* Convert to negative if needed, and do the final overflow check when
     * converting from unsigned long long to long long. */
    if (negative) {
        if (v > ((unsigned long long)(-(LLONG_MIN + 1)) + 1)) /* Overflow. */
            return 0;
        if (value != NULL) *value = -v;
    } else {
        if (v > LLONG_MAX) /* Overflow. */
            return 0;
        if (value != NULL) *value = v;
    }
    return 1;
}

int string2ll(const char *s, size_t slen, long long *value) {
    return string2llScalar(s, slen, value);
}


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
