/* Test-only stub of Valkey's monotonic.h for the hashtable/entry oracle.
 * Only the elapsed-time helpers used by hashtable.c are provided; the clock is
 * implemented in oracle_shim.c via clock_gettime. Valkey is BSD-3-Clause. */
#ifndef ORACLE_MONOTONIC_H
#define ORACLE_MONOTONIC_H
#include <stdint.h>
typedef uint64_t monotime;
extern monotime (*getMonotonicUs)(void);
static inline void elapsedStart(monotime *start_time) {
    *start_time = getMonotonicUs();
}
static inline uint64_t elapsedUs(monotime start_time) {
    return getMonotonicUs() - start_time;
}
#endif
