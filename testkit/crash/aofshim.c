// LD_PRELOAD shim for *.incr.aof (extends review/aofshim.c, which only injected faults).
//
// SHIM_BUFFER=1       write() to the INCR file is held in process memory; fdatasync()/fsync()
//                     commits everything written before the call to the real file after an
//                     injected latency, so kill -9 loses exactly the unsynced bytes.
// SHIM_LAT_MIN_US / SHIM_LAT_MAX_US   uniform fsync latency (default 2000..20000 us).
// SHIM_FAIL_AFTER=<bytes>  (unbuffered mode) short write then ENOSPC     [review shim]
// SHIM_FSYNC_FAIL=1        fsync/fdatasync return EIO on the INCR file  [review shim]
//
// Only files whose /proc/self/fd target contains ".incr.aof" are affected. This covers
// file-data ordering only; manifest / rename / dir-fsync cases are out of scope (design 4).
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static ssize_t (*real_write)(int, const void *, size_t);
static int (*real_fdatasync)(int);
static int (*real_fsync)(int);
static int (*real_close)(int);
static int (*real_ftruncate)(int, off_t);
static int (*real_ftruncate64)(int, off_t);
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
/* One pending-write buffer per INCR file (keyed by dev/ino): Valkey switches to a
 * new INCR file when its initial AOF rewrite finishes. */
#define NBUF 16
static struct { dev_t dev; ino_t ino; unsigned char *p; size_t len, cap; int used; } bufs[NBUF];
/* fd classification cache, validated against dev/ino because stdio's fclose()
 * releases fds without going through the interposed close(). */
static struct { dev_t dev; ino_t ino; signed char cls; } fdc[65536]; /* 0 unknown, 1 incr, 2 other */
static int buffering, lat_min = 2000, lat_max = 20000;
static long long total;
static int logfd = -2;
/* SHIM_LOG=<path>: append one line per INCR-file event (write/sync/ftruncate) and per
 * non-INCR open-ended event class. Uses the raw syscall so it is not itself interposed. */
#include <sys/syscall.h>
#include <fcntl.h>
static void slog(const char *op, int fd, size_t n, size_t pend) {
    const char *path = getenv("SHIM_LOG");
    if (!path) return;
    if (logfd == -2) logfd = (int)syscall(SYS_open, path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (logfd < 0) return;
    struct stat st; unsigned long ino = 0;
    if (fstat(fd, &st) == 0) ino = (unsigned long)st.st_ino;
    struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
    char l[200];
    int m = snprintf(l, sizeof l, "%ld.%09ld pid=%d %s fd=%d ino=%lu n=%zu pending=%zu\n",
                     (long)ts.tv_sec, ts.tv_nsec, (int)getpid(), op, fd, ino, n, pend);
    syscall(SYS_write, logfd, l, (size_t)m);
}

__attribute__((constructor)) static void init(void) {
    real_write = dlsym(RTLD_NEXT, "write");
    real_fdatasync = dlsym(RTLD_NEXT, "fdatasync");
    real_fsync = dlsym(RTLD_NEXT, "fsync");
    real_close = dlsym(RTLD_NEXT, "close");
    real_ftruncate = dlsym(RTLD_NEXT, "ftruncate");
    real_ftruncate64 = dlsym(RTLD_NEXT, "ftruncate64");
    buffering = getenv("SHIM_BUFFER") != NULL;
    if (getenv("SHIM_LAT_MIN_US")) lat_min = atoi(getenv("SHIM_LAT_MIN_US"));
    if (getenv("SHIM_LAT_MAX_US")) lat_max = atoi(getenv("SHIM_LAT_MAX_US"));
}

static int path_is_incr(int fd) {
    char p[64], t[PATH_MAX];
    snprintf(p, sizeof p, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(p, t, sizeof t - 1);
    if (n < 0) return 0;
    t[n] = 0;
    return strstr(t, ".incr.aof") != NULL;
}
static int is_incr(int fd) {
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0) return 0;
    if (fd >= 65536) return path_is_incr(fd);
    if (fdc[fd].cls && fdc[fd].dev == st.st_dev && fdc[fd].ino == st.st_ino) return fdc[fd].cls == 1;
    fdc[fd].dev = st.st_dev;
    fdc[fd].ino = st.st_ino;
    fdc[fd].cls = path_is_incr(fd) ? 1 : 2;
    return fdc[fd].cls == 1;
}
/* caller holds mu */
static int buf_for(int fd, int create) {
    struct stat st;
    if (fstat(fd, &st) != 0) return -1;
    int freeslot = -1;
    for (int i = 0; i < NBUF; i++) {
        if (bufs[i].used && bufs[i].dev == st.st_dev && bufs[i].ino == st.st_ino) return i;
        if (!bufs[i].used && freeslot < 0) freeslot = i;
    }
    if (!create || freeslot < 0) return -1;
    bufs[freeslot].used = 1;
    bufs[freeslot].dev = st.st_dev;
    bufs[freeslot].ino = st.st_ino;
    bufs[freeslot].len = 0;
    return freeslot;
}
int close(int fd) {
    if (fd >= 0 && fd < 65536) fdc[fd].cls = 0;
    return real_close(fd);
}
static void latency(void) {
    static __thread unsigned seed;
    if (!seed) seed = (unsigned)time(NULL) ^ (unsigned)(size_t)pthread_self();
    int span = lat_max > lat_min ? lat_max - lat_min : 0;
    int us = lat_min + (span ? (int)(rand_r(&seed) % (unsigned)(span + 1)) : 0);
    struct timespec ts = {us / 1000000, (long)(us % 1000000) * 1000};
    nanosleep(&ts, NULL);
}
ssize_t write(int fd, const void *b, size_t n) {
    if (buffering && is_incr(fd)) {
        pthread_mutex_lock(&mu);
        int i = buf_for(fd, 1);
        if (i >= 0) {
            if (bufs[i].len + n > bufs[i].cap) {
                bufs[i].cap = (bufs[i].len + n) * 2 + 4096;
                bufs[i].p = realloc(bufs[i].p, bufs[i].cap);
            }
            memcpy(bufs[i].p + bufs[i].len, b, n);
            bufs[i].len += n;
            slog("write", fd, n, bufs[i].len);
            pthread_mutex_unlock(&mu);
            return (ssize_t)n;
        }
        pthread_mutex_unlock(&mu);
    }
    const char *lim = getenv("SHIM_FAIL_AFTER");
    if (lim && is_incr(fd)) {
        long long L = atoll(lim);
        if (total >= L) { errno = ENOSPC; return -1; }
        if (total + (long long)n > L) n = (size_t)(L - total);
        ssize_t r = real_write(fd, b, n);
        if (r > 0) total += r;
        return r;
    }
    return real_write(fd, b, n);
}
static int commit_and_sync(int fd, int data_only) {
    if (getenv("SHIM_FSYNC_FAIL")) { errno = EIO; return -1; }
    pthread_mutex_lock(&mu);
    int i = buf_for(fd, 0);
    size_t upto = i >= 0 ? bufs[i].len : 0;
    pthread_mutex_unlock(&mu);
    slog(data_only ? "fdatasync-begin" : "fsync-begin", fd, upto, upto);
    latency(); /* the data is not durable until the "device" answers */
    pthread_mutex_lock(&mu);
    i = buf_for(fd, 0);
    if (i >= 0) {
        if (upto > bufs[i].len) upto = bufs[i].len;
        size_t off = 0;
        while (off < upto) {
            ssize_t r = real_write(fd, bufs[i].p + off, upto - off);
            if (r < 0) { if (errno == EINTR) continue; pthread_mutex_unlock(&mu); return -1; }
            off += (size_t)r;
        }
        memmove(bufs[i].p, bufs[i].p + upto, bufs[i].len - upto);
        bufs[i].len -= upto;
    }
    slog(data_only ? "fdatasync-end" : "fsync-end", fd, upto, i >= 0 ? bufs[i].len : 0);
    pthread_mutex_unlock(&mu);
    return data_only ? real_fdatasync(fd) : real_fsync(fd);
}
int fdatasync(int fd) {
    if (buffering && is_incr(fd)) return commit_and_sync(fd, 1);
    if (getenv("SHIM_FSYNC_FAIL") && is_incr(fd)) { errno = EIO; return -1; }
    return real_fdatasync(fd);
}
int fsync(int fd) {
    if (buffering && is_incr(fd)) return commit_and_sync(fd, 0);
    if (getenv("SHIM_FSYNC_FAIL") && is_incr(fd)) { errno = EIO; return -1; }
    return real_fsync(fd);
}
static int trunc_common(int fd, off_t len, int (*real)(int, off_t)) {
    if (buffering && is_incr(fd)) {
        pthread_mutex_lock(&mu);
        struct stat st;
        fstat(fd, &st);
        int i = buf_for(fd, 1);
        slog("ftruncate", fd, (size_t)len, i >= 0 ? bufs[i].len : 0);
        if (i >= 0 && len >= st.st_size) {
            size_t keep = (size_t)(len - st.st_size);
            if (keep < bufs[i].len) bufs[i].len = keep;
        } else {
            if (i >= 0) bufs[i].len = 0;
            real(fd, len);
        }
        pthread_mutex_unlock(&mu);
        return 0;
    }
    return real(fd, len);
}
int ftruncate(int fd, off_t len) { return trunc_common(fd, len, real_ftruncate); }
int ftruncate64(int fd, off_t len) { return trunc_common(fd, len, real_ftruncate64 ? real_ftruncate64 : real_ftruncate); }

/* Guard: any other write path onto an INCR file bypasses the buffer. Pass through but log
 * "BYPASS" so the campaign can flag the trial as invalid (a bypass would fake durability). */
#include <sys/uio.h>
ssize_t writev(int fd, const struct iovec *iov, int cnt) {
    static ssize_t (*rw)(int, const struct iovec *, int);
    if (!rw) rw = dlsym(RTLD_NEXT, "writev");
    if (buffering && is_incr(fd)) slog("BYPASS-writev", fd, (size_t)cnt, 0);
    return rw(fd, iov, cnt);
}
ssize_t pwrite(int fd, const void *b, size_t n, off_t off) {
    static ssize_t (*rw)(int, const void *, size_t, off_t);
    if (!rw) rw = dlsym(RTLD_NEXT, "pwrite");
    if (buffering && is_incr(fd)) slog("BYPASS-pwrite", fd, n, 0);
    return rw(fd, b, n, off);
}
ssize_t pwrite64(int fd, const void *b, size_t n, off_t off) {
    static ssize_t (*rw)(int, const void *, size_t, off_t);
    if (!rw) rw = dlsym(RTLD_NEXT, "pwrite64");
    if (buffering && is_incr(fd)) slog("BYPASS-pwrite64", fd, n, 0);
    return rw(fd, b, n, off);
}
