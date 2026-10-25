#ifndef ORACLE_UTIL_H
#define ORACLE_UTIL_H
#include <stddef.h>
#include <stdint.h>
#define LONG_STR_SIZE 21
int string2ll(const char *s, size_t slen, long long *value);
int ll2string(char *dst, size_t dstlen, long long svalue);
int ull2string(char *dst, size_t dstlen, unsigned long long value);
uint64_t wangHash64(uint64_t hash);
#endif
