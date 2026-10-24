/* Test-only shim for the Valkey 9.1.2 ziplist oracle: the test hosts are little-endian, so the
 * byte-order macros of valkey-9.1.2 src/endianconv.h (which are no-ops there) are no-ops. */
#ifndef ORACLE_ENDIANCONV_H
#define ORACLE_ENDIANCONV_H
#define intrev16ifbe(v) (v)
#define intrev32ifbe(v) (v)
#define intrev64ifbe(v) (v)
#define memrev16ifbe(p) ((void)(0))
#define memrev32ifbe(p) ((void)(0))
#define memrev64ifbe(p) ((void)(0))
#endif
