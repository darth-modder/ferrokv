/* Test-only minimal stand-in for Valkey's server.h, sufficient to compile the
 * vendored entry.c for the oracle. Only the symbols entry.c uses are declared;
 * everything else about the server is absent. Valkey is BSD-3-Clause. */
#ifndef ORACLE_SERVER_H
#define ORACLE_SERVER_H
#include <stddef.h>
#include <stdbool.h>
#include <stdlib.h>
#include "sds.h"
#include "zmalloc.h"

typedef long long mstime_t;

typedef struct stringRef {
    const char *buf;
    size_t len;
} stringRef;

#define EXPIRY_NONE -1
#define EXPIRE_NONE -1

#define serverAssert(e) ((e) ? (void)0 : (abort(), (void)0))
#define debugServerAssert(e) ((e) ? (void)0 : (abort(), (void)0))

extern mstime_t commandTimeSnapshot;
/* Port of valkey-9.1.2 expire.c:timestampIsExpired: expired iff now > when;
 * a negative timestamp means no expiration (entry.c checks EXPIRY_NONE first). */
static inline int timestampIsExpired(mstime_t ts) {
    return commandTimeSnapshot > ts;
}

void dismissSds(sds s);

#endif
