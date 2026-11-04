/* Test-only oracle translation unit (ADR-0012 step 1, M5). Includes t_zset.c verbatim
 * so the wrappers below can reach its static functions, then exposes the zsl* API
 * plus the static helpers the parity harness needs.
 * Valkey is BSD-3-Clause (see the repository NOTICE). */
#include "fpconv_dtoa.h"
#include "t_zset.c"

/* ---- lifecycle ---- */

zskiplist *zsl_oracle_create(void) {
    return zslCreate();
}

void zsl_oracle_free(zskiplist *zsl) {
    zslFree(zsl);
}

unsigned long zsl_oracle_len(zskiplist *zsl) {
    return zslGetLength(zsl);
}

int zsl_oracle_height(zskiplist *zsl) {
    return zslGetHeight(zsl);
}

zskiplistNode *zsl_oracle_tail(zskiplist *zsl) {
    return zslGetTail(zsl);
}

zskiplistNode *zsl_oracle_first(zskiplist *zsl) {
    return zslGetHeader(zsl)->level[0].forward;
}

zskiplistNode *zsl_oracle_next(zskiplistNode *node) {
    return node->level[0].forward;
}

zskiplistNode *zsl_oracle_prev(zskiplistNode *node) {
    return node->backward;
}

size_t zsl_oracle_alloc_size(void) {
    return zslGetAllocSize();
}

size_t zsl_oracle_node_alloc_size(int level) {
    return zslGetNodeAllocSize(level);
}

/* ---- mutation (wraps the statics) ---- */

zskiplistNode *zsl_oracle_insert(zskiplist *zsl, double score, const char *ele, size_t len) {
    sds s = sdsnewlen(ele, len);
    zskiplistNode *node = zslInsert(zsl, score, s);
    sdsfree(s);
    return node;
}

void zsl_oracle_delete(zskiplist *zsl, zskiplistNode *node) {
    zslDelete(zsl, node);
}

zskiplistNode *zsl_oracle_update_score(zskiplist *zsl, zskiplistNode *node, double newscore) {
    return zslUpdateScore(zsl, node, newscore);
}

unsigned long zsl_oracle_delete_range_by_score(zskiplist *zsl, zrangespec *range, hashtable *ht) {
    return zslDeleteRangeByScore(zsl, range, ht);
}

unsigned long zsl_oracle_delete_range_by_lex(
    zskiplist *zsl,
    zlexrangespec *range,
    hashtable *ht) {
    return zslDeleteRangeByLex(zsl, range, ht);
}

unsigned long zsl_oracle_delete_range_by_rank(
    zskiplist *zsl,
    unsigned int start,
    unsigned int end,
    hashtable *ht) {
    return zslDeleteRangeByRank(zsl, start, end, ht);
}

/* Rank truncation RED: the C side takes `unsigned int`; the wrapper takes a wide
 * rank so the test can show the truncation explicitly. */
unsigned long zsl_oracle_delete_range_by_rank_wide(
    zskiplist *zsl,
    unsigned long long start,
    unsigned long long end,
    hashtable *ht) {
    return zslDeleteRangeByRank(zsl, (unsigned int)start, (unsigned int)end, ht);
}

/* ---- readers ---- */

unsigned long zsl_oracle_rank(zskiplist *zsl, zskiplistNode *node) {
    return zslGetRank(zsl, node);
}

zskiplistNode *zsl_oracle_by_rank(zskiplist *zsl, unsigned long rank) {
    return zslGetElementByRank(zsl, rank);
}

const char *zsl_oracle_element(zskiplistNode *node, size_t *len) {
    sds s = zslGetNodeElement(node);
    *len = sdslen(s);
    return s;
}

double zsl_oracle_score(zskiplistNode *node) {
    return node->score;
}

unsigned long zsl_oracle_span_at(zskiplistNode *node, int level) {
    return zslGetNodeSpanAtLevel(node, level);
}

unsigned long zsl_oracle_node_height(zskiplistNode *node) {
    return node->level[0].span;
}

int zsl_oracle_is_in_range(zskiplist *zsl, zrangespec *range) {
    return zslIsInRange(zsl, range);
}

int zsl_oracle_is_in_lex_range(zskiplist *zsl, zlexrangespec *range) {
    return zslIsInLexRange(zsl, range);
}

zskiplistNode *zsl_oracle_nth_in_range(zskiplist *zsl, zrangespec *range, long n, long *rank) {
    return zslNthInRange(zsl, range, n, rank);
}

zskiplistNode *zsl_oracle_nth_in_lex_range(zskiplist *zsl, zlexrangespec *range, long n) {
    return zslNthInLexRange(zsl, range, n);
}

int zsl_oracle_parse_range(
    const char *min,
    size_t minlen,
    int min_is_int,
    long min_int,
    const char *max,
    size_t maxlen,
    int max_is_int,
    long max_int,
    zrangespec *spec) {
    robj rmin, rmax;
    sds smin = NULL, smax = NULL;
    if (min_is_int) {
        rmin.encoding = OBJ_ENCODING_INT;
        rmin.val_ptr = (void *)(long)min_int;
    } else {
        smin = sdsnewlen(min, minlen);
        rmin.encoding = OBJ_ENCODING_RAW;
        rmin.val_ptr = smin;
    }
    if (max_is_int) {
        rmax.encoding = OBJ_ENCODING_INT;
        rmax.val_ptr = (void *)(long)max_int;
    } else {
        smax = sdsnewlen(max, maxlen);
        rmax.encoding = OBJ_ENCODING_RAW;
        rmax.val_ptr = smax;
    }
    int rc = zslParseRange(&rmin, &rmax, spec);
    if (smin) sdsfree(smin);
    if (smax) sdsfree(smax);
    return rc;
}

int zsl_oracle_parse_lex_range(const char *min, size_t minlen, const char *max, size_t maxlen, zlexrangespec *spec) {
    robj rmin, rmax;
    sds smin = sdsnewlen(min, minlen);
    sds smax = sdsnewlen(max, maxlen);
    rmin.encoding = OBJ_ENCODING_RAW;
    rmin.val_ptr = smin;
    rmax.encoding = OBJ_ENCODING_RAW;
    rmax.val_ptr = smax;
    int rc = zsetParseLexRange(&rmin, &rmax, spec);
    /* zslParseLexRangeItem dups the items, so the inputs can go either way. On
     * success the caller owns spec and must call zsl_oracle_free_lex_range. */
    sdsfree(smin);
    sdsfree(smax);
    return rc;
}

void zsl_oracle_free_lex_range(zlexrangespec *spec) {
    zsetFreeLexRange(spec);
}

/* Parse one lex item through the static zslParseLexRangeItem. Returns 1 on success
 * with *dest set to a fresh sds (caller frees) and *ex set. */
int zsl_oracle_parse_lex_item(const char *item, size_t len, sds *dest, int *ex) {
    sds s = sdsnewlen(item, len);
    robj r;
    r.encoding = OBJ_ENCODING_RAW;
    r.val_ptr = s;
    int rc = zslParseLexRangeItem(&r, dest, ex);
    sdsfree(s);
    return rc;
}

/* ---- formatting/parsing ---- */

int zsl_oracle_fpconv_dtoa(double v, char *dest) {
    return fpconv_dtoa(v, dest);
}

int zsl_oracle_d2string(double v, char *dest, size_t len) {
    return d2string(dest, len, v);
}

int zsl_oracle_double2ll(double v, long long *out) {
    return double2ll(v, out);
}

int zsl_oracle_string2d(const char *s, size_t len, double *out) {
    return string2d(s, len, out);
}

/* ---- memory ---- */

size_t zsl_oracle_usable_size(void *ptr) {
    return zmalloc_usable_size(ptr);
}

size_t zsl_oracle_sdslen(const char *s) {
    return sdslen(s);
}

const char *zsl_oracle_minstring(void) {
    return shared.minstring;
}

const char *zsl_oracle_maxstring(void) {
    return shared.maxstring;
}
