#include "sysinfo.h"
#include <unistd.h>

#if defined(__APPLE__)
#  include <sys/sysctl.h>
#  include <sys/types.h>
#endif

long sys_online_cores(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    return (n >= 1) ? n : 1;
}

uint64_t sys_total_ram_mb(void) {
#if defined(__APPLE__)
    /* macOS: sysctl HW_MEMSIZE gives total bytes. */
    int mib[2] = { CTL_HW, HW_MEMSIZE };
    uint64_t bytes = 0;
    size_t len = sizeof bytes;
    if (sysctl(mib, 2, &bytes, &len, NULL, 0) != 0) return 0;
    return bytes / (1024ULL * 1024ULL);
#else
    /* Linux (and other POSIX): phys pages * page size. */
    long pages = sysconf(_SC_PHYS_PAGES);
    long pgsz  = sysconf(_SC_PAGESIZE);
    if (pages <= 0 || pgsz <= 0) return 0;
    return ((uint64_t)pages * (uint64_t)pgsz) / (1024ULL * 1024ULL);
#endif
}
