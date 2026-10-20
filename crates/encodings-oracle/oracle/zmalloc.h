/* Test-only shim for the Valkey 9.1.2 listpack oracle: exact-size allocator that records
 * every allocation request so tests can compare realloc growth with the Rust port. */
#ifndef ORACLE_ZMALLOC_H
#define ORACLE_ZMALLOC_H
#include <stddef.h>
void *zmalloc_usable(size_t size, size_t *usable);
void *zrealloc_usable(void *ptr, size_t size, size_t *usable);
void zfree(void *ptr);
void *zmalloc(size_t size);
void *zrealloc(void *ptr, size_t size);
char *zstrdup(const char *s);
size_t zmalloc_usable_size(void *ptr);
#endif
