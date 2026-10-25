#ifndef ORACLE_CONFIG_H
#define ORACLE_CONFIG_H
#ifndef likely
#define likely(x) __builtin_expect(!!(x), 1)
#endif
#ifndef unlikely
#define unlikely(x) __builtin_expect(!!(x), 0)
#endif
/* Hashtable oracle: compile the SSE2 bucket search on x86-64 like production
 * Valkey (scalar fallback elsewhere); prefetch is a no-op hint. */
#if defined(__x86_64__) || defined(_M_X64)
#define HAVE_X86_SIMD 1
#define ATTRIBUTE_TARGET_SSE2 __attribute__((target("sse2")))
#else
#define HAVE_X86_SIMD 0
#define ATTRIBUTE_TARGET_SSE2
#endif
#define HAVE_ARM_NEON 0
#define valkey_prefetch(addr) __builtin_prefetch(addr)
#endif
