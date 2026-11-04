/* Test-only minimal stand-in for Valkey's server.h, sufficient to compile the
 * vendored entry.c for the oracle. Only the symbols entry.c uses are declared;
 * everything else about the server is absent. Valkey is BSD-3-Clause. */
#ifndef ORACLE_SERVER_H
#define ORACLE_SERVER_H
#include <stddef.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include "sds.h"
#include "zmalloc.h"
#include "util.h"

typedef long long mstime_t;

typedef struct stringRef {
    const char *buf;
    size_t len;
} stringRef;

#define EXPIRY_NONE -1
#define EXPIRE_NONE -1

#define serverAssert(e) ((e) ? (void)0 : (abort(), (void)0))
#define debugServerAssert(e) ((e) ? (void)0 : (abort(), (void)0))
/* Verbatim shape of valkey-9.1.2 server.h:681 (noreturn via abort in the shim). */
#define serverPanic(...) (abort(), (void)0)
#define valkey_unreachable() abort()

extern mstime_t commandTimeSnapshot;
/* Verbatim port of valkey-9.1.2 expire.c:timestampIsExpired. */
static inline int timestampIsExpired(mstime_t when) {
    if (when < 0) return false; /* no expire */
    return commandTimeSnapshot > when;
}

void dismissSds(sds s);

/* ---- zset oracle section (ADR-0012 step 1) ----
 * Extended stub: the structs t_zset.c needs (layout-compatible with the real
 * server.h for the fields t_zset.c touches) plus old-style `();` declarations for
 * every command/client/reply symbol t_zset.c references. The definitions live in
 * zsl_shim.c and abort (the oracle only drives the zsl* paths). Valkey is
 * BSD-3-Clause. */
#include "listpack.h"
#include "hashtable.h"

#define C_OK 0
#define C_ERR -1

#define OBJ_STRING 0
#define OBJ_LIST 1
#define OBJ_SET 2
#define OBJ_ZSET 3

#define OBJ_ENCODING_RAW 0
#define OBJ_ENCODING_INT 1
#define OBJ_ENCODING_HASHTABLE 2
#define OBJ_ENCODING_SKIPLIST 7
#define OBJ_ENCODING_INTSET 6
#define OBJ_ENCODING_EMBSTR 8
#define OBJ_ENCODING_LISTPACK 11

#define ZSKIPLIST_MAXLEVEL 32
#define ZSKIPLIST_MAX_SEARCH 10
#define ZADD_OUT_NOP (1 << 0)
#define ZADD_OUT_NAN (1 << 1)
#define ZADD_OUT_ADDED (1 << 2)
#define ZADD_OUT_UPDATED (1 << 3)

/* Verbatim layout of the real server.h:zskiplistNode (flexible level array). */
typedef struct zskiplistNode {
    union {
        double score;
        unsigned long length;
    };
    union {
        struct zskiplistNode *backward;
        struct zskiplistNode *tail;
    };
    struct zskiplistLevel {
        struct zskiplistNode *forward;
        unsigned long span;
    } level[1];
} zskiplistNode;

typedef struct zskiplist {
    zskiplistNode header;
} zskiplist;

typedef struct zset {
    hashtable *ht;
    zskiplist *zsl;
} zset;

typedef struct {
    double min, max;
    int minex, maxex;
} zrangespec;

typedef struct {
    sds min, max;
    int minex, maxex;
} zlexrangespec;

typedef struct serverObject {
    unsigned type;
    unsigned encoding;
    int refcount;
    int hasexpire;
    int hasembkey;
    int hasembval;
    void *val_ptr;
} robj;

#define initStaticStringObject(_var, _ptr)   \
    do {                                     \
        (_var).refcount = 0;                 \
        (_var).type = OBJ_STRING;            \
        (_var).encoding = OBJ_ENCODING_RAW;  \
        (_var).hasexpire = 0;                \
        (_var).hasembkey = 0;                \
        (_var).hasembval = 0;                \
        (_var).val_ptr = (_ptr);              \
    } while (0)

typedef struct client client;
struct zsl_db {
    int id;
};
struct zsl_server_command {
    char *fullname;
    void (*proc)(client *);
};
struct zsl_client_flags {
    unsigned deny_blocking : 1;
    unsigned close_asap : 1;
};
struct client {
    robj **argv;
    int argc;
    int resp;
    struct zsl_db *db;
    struct zsl_server_command *cmd;
    struct zsl_client_flags flag;
};

/* server globals t_zset.c touches. */
struct zsl_server {
    long long dirty;
    int lazyfree_lazy_server_del;
    size_t zset_max_listpack_entries;
    size_t zset_max_listpack_value;
};
extern struct zsl_server server;

/* shared objects t_zset.c touches (minstring/maxstring are sds, verbatim). */
struct zsl_shared {
    robj *czero;
    robj *emptyarray;
    robj *emptyscan;
    sds maxstring;
    sds minstring;
    robj *null[4];
    robj *nullarray[4];
    robj *syntaxerr;
    robj *wrongtypeerr;
    robj *zpopmax;
    robj *zpopmin;
};
extern struct zsl_shared shared;

/* Verbatim forward declarations from valkey-9.1.2 server.h (t_zset.c uses some
 * before their definition). */
zskiplist *zslCreate(void);
int zslGetHeight(const zskiplist *zsl);
zskiplistNode *zslGetTail(const zskiplist *zsl);
void zslSetTail(zskiplist *zsl, zskiplistNode *tail);
unsigned long zslGetLength(const zskiplist *zsl);
zskiplistNode *zslGetHeader(zskiplist *zsl);
size_t zslGetAllocSize(void);
void zslFree(zskiplist *zsl);
zskiplistNode *zslInsert(zskiplist *zsl, double score, const_sds ele);
zskiplistNode *zslNthInRange(zskiplist *zsl, zrangespec *range, long n, long *rank);
sds zslGetNodeElement(const zskiplistNode *x);
double zzlGetScore(unsigned char *sptr);
int zzlValidateScores(unsigned char *zl);
void zzlNext(unsigned char *zl, unsigned char **eptr, unsigned char **sptr);
void zzlPrev(unsigned char *zl, unsigned char **eptr, unsigned char **sptr);
unsigned char *zzlFirstInRange(unsigned char *zl, zrangespec *range);
unsigned char *zzlLastInRange(unsigned char *zl, zrangespec *range);
unsigned long zsetLength(const robj *zobj);
void zsetConvert(robj *zobj, int encoding);
void zsetConvertToListpackIfNeeded(robj *zobj, size_t maxelelen, size_t totelelen);
int zsetScore(robj *zobj, sds member, double *score);
int zsetAdd(robj *zobj, double score, sds ele, int in_flags, int *out_flags, double *newscore);
int zsetDel(robj *zobj, sds ele);
robj *zsetDup(robj *o);
sds lpGetObject(unsigned char *sptr);
int zslValueGteMin(double value, zrangespec *spec);
int zslValueLteMax(double value, zrangespec *spec);
void zsetFreeLexRange(zlexrangespec *spec);
int zsetParseLexRange(robj *min, robj *max, zlexrangespec *spec);
unsigned char *zzlFirstInLexRange(unsigned char *zl, zlexrangespec *range);
unsigned char *zzlLastInLexRange(unsigned char *zl, zlexrangespec *range);
zskiplistNode *zslNthInLexRange(zskiplist *zsl, zlexrangespec *range, long n);
int zzlLexValueGteMin(unsigned char *p, zlexrangespec *spec);
int zzlLexValueLteMax(unsigned char *p, zlexrangespec *spec);
int zslLexValueGteMin(sds value, zlexrangespec *spec);
int zslLexValueLteMax(sds value, zlexrangespec *spec);
/* Non-static, defined after use in t_zset.c (verbatim signature). */
void zmpopCommand(client *c);

unsigned long long genrand64_int64(void);
void init_genrand64(unsigned long long seed);
void *objectGetVal(const robj *o);

/* Abort-stubs: old-style declarators with the real return type (any call compiles;
 * zsl_shim.c aborts). Names are added here as the t_zset.c build reports them. */
void serverLog();
void addReply();
void addReplyArrayLen();
void addReplyBulk();
void addReplyBulkSds();
void addReplyBulkLongLong();
void addReplyBulkCBuffer();
void addReplyDouble();
void addReplyError();
void addReplyErrorObject();
void addReplyErrorFormat();
void addReplyErrorArity();
void addReplyLongLong();
void addReplyNull();
void addReplyNullArray();
void *addReplyDeferredLen();
void setDeferredArrayLen();
robj *createStringObject();
robj *createRawStringObject();
robj *createStringObjectFromLongLong();
robj *createObject();
robj *dupStringObject();
void decrRefCount();
int checkType();
robj *lookupKeyWrite();
robj *lookupKeyWriteOrReply();
robj *lookupKeyRead();
robj *lookupKeyReadOrReply();
void dbAdd();
int dbDelete();
void setKey();
void signalModifiedKey();
void notifyKeyspaceEvent();
void alsoPropagate();
int getLongFromObjectOrReply();
int getRangeLongFromObjectOrReply();
int getPositiveLongFromObjectOrReply();
int getDoubleFromObjectOrReply();
int getTimeoutFromObjectOrReply();
void blockForKeys();
int parseScanCursorOrReply();
void scanGenericCommand();
void rewriteClientCommandVector();
void freeObjAsync();
robj *createZsetObject();
robj *createZsetListpackObject();
unsigned long setTypeSize();
int setTypeIsMemberAux();
void objectSetVal(robj *o, void *val);
void _serverAssert(const char *estr, const char *file, int line);
void _serverPanic(const char *file, int line, const char *msg, ...);
void _serverAssertWithInfo(void *c, void *o, const char *estr, const char *file, int line);
#define likely(x) (x)
#define serverAssertWithInfo(_c, _o, _e) \
    (likely(_e) ? (void)0 : (_serverAssertWithInfo(_c, _o, #_e, __FILE__, __LINE__), abort()))
#define sdsEncodedObject(objptr) \
    ((objptr)->encoding == OBJ_ENCODING_RAW || (objptr)->encoding == OBJ_ENCODING_EMBSTR)

/* Verbatim values from valkey-9.1.2 server.h. */
#define ZADD_IN_NONE 0
#define ZADD_IN_INCR (1 << 0)
#define ZADD_IN_NX (1 << 1)
#define ZADD_IN_XX (1 << 2)
#define ZADD_IN_GT (1 << 3)
#define ZADD_IN_LT (1 << 4)
#define ZSET_MIN 0
#define ZSET_MAX 1
#define SET_OP_UNION 0
#define SET_OP_DIFF 1
#define SET_OP_INTER 2
#define NOTIFY_GENERIC (1 << 2)
#define NOTIFY_ZSET (1 << 7)
#define UNIT_SECONDS 0
#define BLOCKED_ZSET 5

extern hashtableType zsetHashtableType;
extern hashtableType setHashtableType;

#endif
