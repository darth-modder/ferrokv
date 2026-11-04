/* Test-only shim for the Valkey 9.1.2 zset oracle (ADR-0012 step 1).
 * Supplies the server/shared globals, the zset/set hashtable types, object helpers
 * and abort-stubs for every command/client/reply symbol t_zset.c references. Only
 * the zsl* paths are ever driven; anything else aborts.
 * Valkey is BSD-3-Clause (see the repository NOTICE). */
#include "server.h"
#include "hashtable.h"
#include "sds.h"
#include "zmalloc.h"
#include "monotonic.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>

/* ---- globals ---- */

struct zsl_server server;
struct zsl_shared shared;

/* commandTimeSnapshot is defined by ht_shim.c (same test binary, other lib). */
extern mstime_t commandTimeSnapshot;

void _serverAssert(const char *estr, const char *file, int line) {
    (void)estr;
    (void)file;
    (void)line;
    abort();
}

void _serverPanic(const char *file, int line, const char *msg, ...) {
    (void)file;
    (void)line;
    (void)msg;
    abort();
}

void _serverAssertWithInfo(void *c, void *o, const char *estr, const char *file, int line) {
    (void)c;
    (void)o;
    (void)estr;
    (void)file;
    (void)line;
    abort();
}

/* ---- objects ---- */

void *objectGetVal(const robj *o) {
    return o->val_ptr;
}

void objectSetVal(robj *o, void *val) {
    o->val_ptr = val;
}

/* ---- hash types (ports of server.c: the zset/set hashtable types) ---- */

uint64_t dictSdsHash(const void *key) {
    return hashtableGenHashFunction((const char *)key, sdslen((char *)key));
}

int hashtableSdsKeyCompare(const void *key1, const void *key2) {
    const sds sds1 = (const sds)key1, sds2 = (const sds)key2;
    return sdslen(sds1) != sdslen(sds2) || sdscmp(sds1, sds2);
}

void dictSdsDestructor(void *val) {
    sdsfree(val);
}

const void *zsetHashtableGetKey(const void *element) {
    const zskiplistNode *node = element;
    return zslGetNodeElement(node);
}

hashtableType zsetHashtableType = {
    .hashFunction = dictSdsHash,
    .entryGetKey = zsetHashtableGetKey,
    .keyCompare = hashtableSdsKeyCompare,
};

hashtableType setHashtableType = {
    .hashFunction = dictSdsHash,
    .keyCompare = hashtableSdsKeyCompare,
    .entryDestructor = dictSdsDestructor,
};

/* ---- init ---- */

void zsl_oracle_init(void) {
    server.dirty = 0;
    server.lazyfree_lazy_server_del = 0;
    server.zset_max_listpack_entries = 128;
    server.zset_max_listpack_value = 64;
    shared.minstring = sdsempty();
    shared.maxstring = sdsempty();
    shared.czero = NULL;
    shared.emptyarray = NULL;
    shared.emptyscan = NULL;
    for (int i = 0; i < 4; i++) {
        shared.null[i] = NULL;
        shared.nullarray[i] = NULL;
    }
    shared.syntaxerr = NULL;
    shared.wrongtypeerr = NULL;
    shared.zpopmax = NULL;
    shared.zpopmin = NULL;
}

/* ---- RNG injection (Q2: both sides draw the same stream) ---- */

void zsl_oracle_seed(unsigned long long seed) {
    init_genrand64(seed);
}

unsigned long long zsl_oracle_mt_next(void) {
    return genrand64_int64();
}

/* ---- hashtable helpers (node-pointer dict with the zset type) ---- */

hashtable *zsl_oracle_ht_create(void) {
    return hashtableCreate(&zsetHashtableType);
}

void zsl_oracle_ht_release(hashtable *ht) {
    hashtableRelease(ht);
}

int zsl_oracle_ht_add(hashtable *ht, zskiplistNode *node) {
    return hashtableAdd(ht, node);
}

zskiplistNode *zsl_oracle_ht_find(hashtable *ht, const char *k, size_t len) {
    sds s = sdsnewlen(k, len);
    void *found = NULL;
    bool ok = hashtableFind(ht, s, &found);
    sdsfree(s);
    return ok ? found : NULL;
}

void zsl_oracle_ht_set_seed(const uint8_t seed[16]) {
    hashtableSetHashFunctionSeed(seed);
}

int zsl_oracle_ht_pop(hashtable *ht, const char *k, size_t len) {
    sds s = sdsnewlen(k, len);
    int rc = hashtablePop(ht, s, NULL);
    sdsfree(s);
    return rc;
}

/* util.c (verbatim) consults the monotonic clock type; the shim reports hardware,
 * matching Linux production behavior. Only util.c's time helpers read this. */
monotonic_clock_type monotonicGetType(void) {
    return MONOTONIC_CLOCK_HW;
}

/* ---- sscanf %lg acceptance (rdb.c:rdbLoadDoubleValue rule) ---- */

int zsl_oracle_sscanf_lg(const char *s, size_t len, double *out) {
    static char buf[1024];
    if (len >= sizeof(buf)) return 0;
    memcpy(buf, s, len);
    buf[len] = '\0';
    return sscanf(buf, "%lg", out);
}

/* ---- abort stubs ---- */

#define ABORT_VOID(name) \
    void name(void) { abort(); }
#define ABORT_RET(name, rettype) \
    rettype name(void) { abort(); }

ABORT_VOID(serverLog)
ABORT_VOID(addReply)
ABORT_VOID(addReplyArrayLen)
ABORT_VOID(addReplyBulk)
ABORT_VOID(addReplyBulkSds)
ABORT_VOID(addReplyBulkLongLong)
ABORT_VOID(addReplyBulkCBuffer)
ABORT_VOID(addReplyDouble)
ABORT_VOID(addReplyError)
ABORT_VOID(addReplyErrorObject)
ABORT_VOID(addReplyErrorFormat)
ABORT_VOID(addReplyErrorArity)
ABORT_VOID(addReplyLongLong)
ABORT_VOID(addReplyNull)
ABORT_VOID(addReplyNullArray)
ABORT_VOID(setDeferredArrayLen)
ABORT_VOID(decrRefCount)
ABORT_VOID(dbAdd)
ABORT_VOID(setKey)
ABORT_VOID(signalModifiedKey)
ABORT_VOID(notifyKeyspaceEvent)
ABORT_VOID(alsoPropagate)
ABORT_VOID(blockForKeys)
ABORT_VOID(scanGenericCommand)
ABORT_VOID(rewriteClientCommandVector)
ABORT_VOID(freeObjAsync)
ABORT_RET(addReplyDeferredLen, void *)
ABORT_RET(createStringObject, robj *)
ABORT_RET(createRawStringObject, robj *)
ABORT_RET(createStringObjectFromLongLong, robj *)
ABORT_RET(createObject, robj *)
ABORT_RET(dupStringObject, robj *)
ABORT_RET(checkType, int)
ABORT_RET(lookupKeyWrite, robj *)
ABORT_RET(lookupKeyWriteOrReply, robj *)
ABORT_RET(lookupKeyRead, robj *)
ABORT_RET(lookupKeyReadOrReply, robj *)
ABORT_RET(parseScanCursorOrReply, int)
ABORT_RET(dbDelete, int)
ABORT_RET(getLongFromObjectOrReply, int)
ABORT_RET(getRangeLongFromObjectOrReply, int)
ABORT_RET(getPositiveLongFromObjectOrReply, int)
ABORT_RET(getDoubleFromObjectOrReply, int)
ABORT_RET(getTimeoutFromObjectOrReply, int)
ABORT_RET(createZsetObject, robj *)
ABORT_RET(createZsetListpackObject, robj *)
ABORT_RET(setTypeSize, unsigned long)
ABORT_RET(setTypeIsMemberAux, int)
