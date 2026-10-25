/* Test-only shim for the Valkey 9.1.2 listpack oracle: exact-size allocator that records
 * every allocation request so tests can compare realloc growth with the Rust port. */
#ifndef ORACLE_ZMALLOC_H
#define ORACLE_ZMALLOC_H
#include <stddef.h>
void *zmalloc_usable(size_t size, size_t *usable);
void *zrealloc_usable(void *ptr, size_t size, size_t *usable);
void *ztrymalloc_usable(size_t size, size_t *usable);
void *ztryrealloc_usable(void *ptr, size_t size, size_t *usable);
void zfree(void *ptr);
void *zmalloc(size_t size);
void *zcalloc(size_t size);
void *ztrycalloc(size_t size);
void *zrealloc(void *ptr, size_t size);
void *ztrymalloc(size_t size);
void *ztryrealloc(void *ptr, size_t size);
char *zstrdup(const char *s);
size_t zmalloc_usable_size(void *ptr);
size_t zmalloc_size(void *ptr);
void zfree_with_size(void *ptr, size_t size);
void zmadvise_dontneed(void *ptr, size_t size_hint);
void zmadvise_dontneed_range(void *ptr, size_t size);
#endif
