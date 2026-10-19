#ifndef ORACLE_CONFIG_H
#define ORACLE_CONFIG_H
#ifndef unlikely
#define unlikely(x) __builtin_expect(!!(x), 0)
#endif
#endif
