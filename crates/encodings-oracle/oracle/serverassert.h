#ifndef ORACLE_SERVERASSERT_H
#define ORACLE_SERVERASSERT_H
#include <assert.h>
#include <stdlib.h>
#define valkey_unreachable() __builtin_unreachable()
/* serverAssert must fire in release builds too (cc does not define NDEBUG). */
#define serverAssert(e) ((e) ? (void)0 : (abort(), (void)0))
#define debugServerAssert(e) ((e) ? (void)0 : (abort(), (void)0))
#endif
