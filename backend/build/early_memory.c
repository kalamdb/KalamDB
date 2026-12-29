#if defined(__linux__) || defined(__ANDROID__) || defined(__APPLE__)
#if defined(__linux__) || defined(__ANDROID__)
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <sys/prctl.h>
#ifndef PR_SET_THP_DISABLE
#define PR_SET_THP_DISABLE 41
#endif
#endif

#include <stdlib.h>

/* Runs before mimalloc's process constructor (clang uses priority 101; gcc
 * default is 65535). On Linux, hosts with transparent_hugepage=always collapse
 * mimalloc arenas into 2MiB pages, so idle purge cannot return RSS to the OS.
 * Disable THP on Linux and install reclaim-friendly mimalloc defaults before
 * mi_process_init() on both Linux and macOS unless the operator already set them.
 *
 * This must be a global symbol. The object is archived, and a static function
 * is left out of the archive index: ranlib reports an empty table of contents
 * and the linker drops the member, so the constructor never runs. Rust
 * references this symbol to pull the member in. */
__attribute__((constructor(100))) void kalamdb_early_memory_policy(void) {
    (void)setenv("MIMALLOC_ALLOW_THP", "0", 0);
    /* mimalloc 3.x defaults to purge_delay=1000ms; 0ms causes severe hot-loop
     * madvise churn (25-40% slower writes/reads), while 10ms matches mimalloc
     * 2.x reclaim latency without stalling steady-state throughput. */
    (void)setenv("MIMALLOC_PURGE_DELAY", "10", 0);
    (void)setenv("MIMALLOC_PURGE_DECOMMITS", "1", 0);
    (void)setenv("MIMALLOC_ARENA_EAGER_COMMIT", "0", 0);
#if defined(__linux__) || defined(__ANDROID__)
    (void)prctl(PR_SET_THP_DISABLE, 1L, 0L, 0L, 0L);
#endif
}
#endif
