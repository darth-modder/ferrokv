/* Test-only harness for the hashtable/entry differential oracle.
 * Wraps the vendored Valkey 9.1.2 hashtable.c/entry.c with a string-key test type
 * (entries own an sds key) and exposes inspection helpers for the Rust tests.
 * Valkey is BSD-3-Clause (see the repository NOTICE). */
#include "server.h"
#include "hashtable.h"
#include "entry.h"
#include "sds.h"
#include "zmalloc.h"
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* --- test entry type: entry owns an sds key --- */

typedef struct {
    sds key;
} htTestEntry;

static long ht_mem_tracked;
static long ht_rehash_started;
static long ht_rehash_completed;
static long ht_dtor_count;
static int ht_validate_on;

static const void *htEntryGetKey(const void *entry) {
    return ((const htTestEntry *)entry)->key;
}

static uint64_t htHash(const void *key) {
    const_sds s = (const_sds)key;
    return hashtableGenHashFunction(s, sdslen(s));
}

static int htCmp(const void *a, const void *b) {
    size_t la = sdslen((const_sds)a), lb = sdslen((const_sds)b);
    if (la != lb) return la < lb ? -1 : 1;
    return memcmp(a, b, la);
}

static bool htValidate(hashtable *ht, void *entry) {
    (void)ht;
    if (!ht_validate_on) return true;
    sds k = ((htTestEntry *)entry)->key;
    return !(sdslen(k) > 0 && k[0] == 'X');
}

static void htDtor(void *entry) {
    htTestEntry *t = (htTestEntry *)entry;
    ht_dtor_count++;
    sdsfree(t->key);
    zfree(t);
}

static void htTrack(hashtable *ht, ssize_t delta) {
    (void)ht;
    ht_mem_tracked += delta;
}

static void htStarted(hashtable *ht) {
    (void)ht;
    ht_rehash_started++;
}

static void htCompleted(hashtable *ht) {
    (void)ht;
    ht_rehash_completed++;
}

static hashtableType htTestType = {
    htEntryGetKey,
    htHash,
    htCmp,
    htValidate,
    htDtor,
    NULL,
    NULL,
    htStarted,
    htCompleted,
    htTrack,
    NULL,
    0,
};

/* --- lifecycle / config --- */

hashtable *ht_test_create(void) {
    return hashtableCreate(&htTestType);
}

void ht_test_destroy(hashtable *ht) {
    hashtableRelease(ht);
}

void ht_test_set_seed(const uint8_t seed[16]) {
    hashtableSetHashFunctionSeed(seed);
}

void ht_test_set_validate(int on) {
    ht_validate_on = on;
}

void ht_test_set_time(mstime_t now) {
    commandTimeSnapshot = now;
}

long ht_test_mem_tracked(void) {
    return ht_mem_tracked;
}

void ht_test_reset_counters(void) {
    ht_mem_tracked = 0;
    ht_rehash_started = 0;
    ht_rehash_completed = 0;
    ht_dtor_count = 0;
}

long ht_test_rehash_started(void) {
    return ht_rehash_started;
}

long ht_test_rehash_completed(void) {
    return ht_rehash_completed;
}

long ht_test_dtor_count(void) {
    return ht_dtor_count;
}

static long ht_empty_cb_count;

static void ht_empty_cb(hashtable *ht) {
    (void)ht;
    ht_empty_cb_count++;
}

void ht_test_empty(hashtable *ht) {
    hashtableEmpty(ht, NULL);
}

size_t ht_test_empty_count(hashtable *ht) {
    ht_empty_cb_count = 0;
    hashtableEmpty(ht, ht_empty_cb);
    return (size_t)ht_empty_cb_count;
}

/* --- entries --- */

void *ht_test_new_entry(const char *k, size_t len) {
    htTestEntry *t = (htTestEntry *)zmalloc(sizeof(*t));
    t->key = sdsnewlen(k, len);
    return t;
}

void ht_test_free_entry(void *entry) {
    htDtor(entry);
}

void *ht_test_add(hashtable *ht, const char *k, size_t len) {
    void *e = ht_test_new_entry(k, len);
    if (hashtableAdd(ht, e)) return e;
    htDtor(e);
    return NULL;
}

bool ht_test_add_or_find(hashtable *ht, const char *k, size_t len, void **existing) {
    void *e = ht_test_new_entry(k, len);
    void *found = NULL;
    if (hashtableAddOrFind(ht, e, &found)) return true;
    htDtor(e);
    if (existing) *existing = found;
    return false;
}

void *ht_test_find(hashtable *ht, const char *k, size_t len) {
    sds tmp = sdsnewlen(k, len);
    void *found = NULL;
    hashtableFind(ht, tmp, &found);
    sdsfree(tmp);
    return found;
}

int ht_test_del(hashtable *ht, const char *k, size_t len) {
    sds tmp = sdsnewlen(k, len);
    int r = hashtableDelete(ht, tmp);
    sdsfree(tmp);
    return r;
}

void *ht_test_pop(hashtable *ht, const char *k, size_t len) {
    sds tmp = sdsnewlen(k, len);
    void *popped = NULL;
    int r = hashtablePop(ht, tmp, &popped);
    sdsfree(tmp);
    return r ? popped : NULL;
}

const char *ht_test_entry_key(void *entry, size_t *len) {
    sds k = ((htTestEntry *)entry)->key;
    if (len) *len = sdslen(k);
    return k;
}

/* --- stats --- */

size_t ht_test_size(hashtable *ht) {
    return hashtableSize(ht);
}

size_t ht_test_buckets(hashtable *ht) {
    return hashtableBuckets(ht);
}

long long ht_test_rehash_idx(hashtable *ht) {
    return hashtableGetRehashingIndex(ht);
}

size_t ht_test_mem(hashtable *ht) {
    return hashtableMemUsage(ht);
}

int ht_test_is_rehashing(hashtable *ht) {
    return hashtableIsRehashing(ht);
}

size_t ht_test_used(hashtable *ht, int table) {
    char buf[4096];
    hashtableStats *st = hashtableGetStatsHt(ht, table, 0);
    hashtableGetStatsMsg(buf, sizeof(buf), st, 0);
    hashtableFreeStats(st);
    /* Message contains " number of entries: %lu\n"; parse it. */
    size_t used = 0;
    const char *p = strstr(buf, "number of entries:");
    if (p) sscanf(p + strlen("number of entries:"), "%zu", &used);
    return used;
}

size_t ht_test_stats_text(hashtable *ht, int table, char *buf, size_t cap) {
    hashtableStats *st = hashtableGetStatsHt(ht, table, 1);
    size_t n = hashtableGetStatsMsg(buf, cap, st, 1);
    hashtableFreeStats(st);
    return n;
}

size_t ht_test_child(hashtable *ht, int table) {
    return hashtableChainedBuckets(ht, table);
}

/* --- resize / rehash control --- */

int ht_test_expand(hashtable *ht, size_t size) {
    return hashtableExpand(ht, size);
}

int ht_test_expand_if_needed(hashtable *ht) {
    return hashtableExpandIfNeeded(ht);
}

int ht_test_shrink_if_needed(hashtable *ht) {
    return hashtableShrinkIfNeeded(ht);
}

int ht_test_try_expand(hashtable *ht, size_t size) {
    return hashtableTryExpand(ht, size);
}

int ht_test_shrink(hashtable *ht) {
    return hashtableShrinkIfNeeded(ht);
}

int ht_test_rightsize(hashtable *ht) {
    return hashtableRightsizeIfNeeded(ht);
}

int ht_test_rehash_us(hashtable *ht, unsigned long long us) {
    return hashtableRehashMicroseconds(ht, (uint64_t)us);
}

void ht_test_pause_shrink(hashtable *ht) {
    hashtablePauseAutoShrink(ht);
}

void ht_test_set_resize_policy(int policy) {
    hashtableSetResizePolicy((hashtableResizePolicy)policy);
}

void ht_test_set_can_abort_shrink(int on) {
    hashtableSetCanAbortShrink(on ? true : false);
}

unsigned long ht_test_longest_chain(hashtable *ht) {
    /* Debug helper, defined in hashtable.c but not declared in hashtable.h. */
    extern int hashtableLongestBucketChain(hashtable *ht);
    return (unsigned long)hashtableLongestBucketChain(ht);
}

/* Second test type with a 32-byte caller metadata area (getMetadataSize). */
static size_t htMetaSize(void) {
    return 32;
}

static hashtableType htTestTypeMeta = {
    htEntryGetKey,
    htHash,
    htCmp,
    htValidate,
    htDtor,
    NULL,
    NULL,
    htStarted,
    htCompleted,
    htTrack,
    htMetaSize,
    0,
};

hashtable *ht_test_create_meta(void) {
    return hashtableCreate(&htTestTypeMeta);
}

void *ht_test_metadata(hashtable *ht) {
    return hashtableMetadata(ht);
}

void ht_test_resume_shrink(hashtable *ht) {
    hashtableResumeAutoShrink(ht);
}

/* --- two-phase ops --- */

void **ht_test_pop_find_ref(hashtable *ht, const char *k, size_t len, hashtablePosition *pos) {
    sds tmp = sdsnewlen(k, len);
    void **r = hashtableTwoPhasePopFindRef(ht, tmp, pos);
    sdsfree(tmp);
    return r;
}

void ht_test_pop_delete(hashtable *ht, hashtablePosition *pos) {
    hashtableTwoPhasePopDelete(ht, pos);
}

int ht_test_find_pos_for_insert(hashtable *ht, const char *k, size_t len, hashtablePosition *pos, void **existing) {
    sds tmp = sdsnewlen(k, len);
    int r = hashtableFindPositionForInsert(ht, tmp, pos, existing);
    sdsfree(tmp);
    return r;
}

void ht_test_insert_at_pos(hashtable *ht, void *entry, hashtablePosition *pos) {
    hashtableInsertAtPosition(ht, entry, pos);
}

int ht_test_replace(hashtable *ht, const void *old_entry, void *new_entry) {
    return hashtableReplaceReallocatedEntry(ht, old_entry, new_entry);
}

/* --- incremental find (key copied into a static slot: single-threaded tests only) --- */

static sds ht_inc_key = NULL;

void ht_test_inc_init(hashtableIncrementalFindState *state, hashtable *ht, const char *k, size_t len) {
    if (ht_inc_key) sdsfree(ht_inc_key);
    ht_inc_key = sdsnewlen(k, len);
    hashtableIncrementalFindInit(state, ht, ht_inc_key);
}

int ht_test_inc_step(hashtableIncrementalFindState *state) {
    return hashtableIncrementalFindStep(state);
}

void *ht_test_inc_result(hashtableIncrementalFindState *state) {
    void *found = NULL;
    if (hashtableIncrementalFindGetResult(state, &found)) return found;
    return NULL;
}

/* --- scan / iteration collection (borrowed key pointers, valid until next mutation) --- */

#define HT_COLLECT_MAX 131072
static const char *ht_col_keys[HT_COLLECT_MAX];
static size_t ht_col_lens[HT_COLLECT_MAX];
static size_t ht_col_n;

static void ht_col_cb(void *privdata, void *entry) {
    (void)privdata;
    if (ht_col_n < HT_COLLECT_MAX) {
        sds k = ((htTestEntry *)entry)->key;
        ht_col_keys[ht_col_n] = k;
        ht_col_lens[ht_col_n] = sdslen(k);
        ht_col_n++;
    }
}

size_t ht_test_scan(hashtable *ht, size_t cursor) {
    ht_col_n = 0;
    return hashtableScan(ht, cursor, ht_col_cb, NULL);
}

/* M3: scan step whose callback deletes the emitted entry immediately, so the
 * scan-site compaction paths (used < usedBefore) actually run. The deleted
 * count is reported through ht_col_n; the caller's model is updated from the
 * Rust side's emitted keys (both sides emit identically from lockstep tables). */
static hashtable *ht_del_ht;
static void ht_del_cb(void *privdata, void *entry) {
    (void)privdata;
    htTestEntry *t = (htTestEntry *)entry;
    if (ht_col_n < HT_COLLECT_MAX) {
        ht_col_lens[ht_col_n] = sdslen(t->key);
        ht_col_n++;
    }
    sds k = sdsdup(t->key);
    hashtableDelete(ht_del_ht, k);
    sdsfree(k);
}

size_t ht_test_scan_del(hashtable *ht, size_t cursor) {
    ht_col_n = 0;
    ht_del_ht = ht;
    size_t nc = hashtableScan(ht, cursor, ht_del_cb, NULL);
    ht_del_ht = NULL;
    return nc;
}

size_t ht_test_iter(hashtable *ht, uint8_t flags) {
    ht_col_n = 0;
    hashtableIterator *it = hashtableCreateIterator(ht, flags);
    void *e = NULL;
    while (hashtableNext(it, &e)) {
        ht_col_cb(NULL, e);
    }
    hashtableReleaseIterator(it);
    return ht_col_n;
}

size_t ht_test_col_n(void) {
    return ht_col_n;
}

/* Stepwise safe-iterator driver (delete-while-iterating differential test). */
static hashtableIterator *ht_step_it;

void ht_test_step_iter_open(hashtable *ht, uint8_t flags) {
    if (ht_step_it) hashtableReleaseIterator(ht_step_it);
    ht_col_n = 0;
    ht_step_it = hashtableCreateIterator(ht, flags);
}

int ht_test_step_iter_next(void) {
    void *e = NULL;
    if (!ht_step_it || !hashtableNext(ht_step_it, &e)) return 0;
    ht_col_cb(NULL, e);
    return 1;
}

void ht_test_step_iter_close(void) {
    if (ht_step_it) hashtableReleaseIterator(ht_step_it);
    ht_step_it = NULL;
}

const char *ht_test_col_key(size_t i, size_t *len) {
    if (len) *len = ht_col_lens[i];
    return ht_col_keys[i];
}

/* --- random --- */

void *ht_test_random(hashtable *ht) {
    void *found = NULL;
    if (hashtableRandomEntry(ht, &found)) return found;
    return NULL;
}

void *ht_test_fair_random(hashtable *ht) {
    void *found = NULL;
    if (hashtableFairRandomEntry(ht, &found)) return found;
    return NULL;
}

unsigned ht_test_sample(hashtable *ht, void **dst, unsigned n) {
    return hashtableSampleEntries(ht, dst, n);
}

/* --- entry oracle --- */

void *ht_entry_create(const char *f, size_t fl, const char *v, size_t vl, long long expiry, int has_expiry) {
    sds field = sdsnewlen(f, fl);
    sds value = sdsnewlen(v, vl);
    entry *e = entryCreate(field, value, has_expiry ? (mstime_t)expiry : EXPIRY_NONE);
    sdsfree(field);
    return e;
}

void ht_entry_free(void *e) {
    entryFree((entry *)e);
}

void *ht_entry_update(void *e, const char *v, size_t vl, int has_value, long long expiry, int has_expiry) {
    sds value = has_value ? sdsnewlen(v, vl) : NULL;
    return entryUpdate((entry *)e, value, has_expiry ? (mstime_t)expiry : EXPIRY_NONE);
}

static char ht_ref_buf[2048];

void *ht_entry_update_ref(void *e, const char *v, size_t vl, long long expiry, int has_expiry) {
    if (vl > sizeof(ht_ref_buf)) return NULL;
    memcpy(ht_ref_buf, v, vl);
    return entryUpdateAsStringRef((entry *)e, ht_ref_buf, vl, has_expiry ? (mstime_t)expiry : EXPIRY_NONE);
}

void *ht_entry_set_expiry(void *e, long long expiry, int has_expiry) {
    return entrySetExpiry((entry *)e, has_expiry ? (mstime_t)expiry : EXPIRY_NONE);
}

int ht_entry_layout(void *e) {
    if (entryHasStringRef((entry *)e)) return 3;
    if (!entryHasEmbeddedValue((entry *)e)) return 2;
    return sdsType(entryGetField((entry *)e)) == 0 ? 0 : 1;
}

const char *ht_entry_field(void *e, size_t *len) {
    sds f = entryGetField((entry *)e);
    if (len) *len = sdslen(f);
    return f;
}

const char *ht_entry_value(void *e, size_t *len) {
    size_t l = 0;
    char *v = entryGetValue((entry *)e, &l);
    if (len) *len = l;
    return v;
}

long long ht_entry_expiry(void *e) {
    return (long long)entryGetExpiry((entry *)e);
}

size_t ht_entry_mem(void *e) {
    return entryMemUsage((entry *)e);
}

int ht_entry_is_expired(void *e) {
    return entryIsExpired((entry *)e);
}
