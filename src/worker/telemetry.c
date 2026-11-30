#include "telemetry.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#if defined(__APPLE__)
#  include <libproc.h>

int telem_sample(pid_t pid, uint64_t *rss_kb, double *cpu_sec, unsigned long *faults) {
    struct proc_taskinfo ti;
    int r = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof ti);
    if (r < (int)sizeof ti) return -1;
    if (rss_kb)*rss_kb  = (uint64_t)ti.pti_resident_size / 1024ULL;
    if (cpu_sec)*cpu_sec = (double)(ti.pti_total_user + ti.pti_total_system) / 1e9;
    if (faults)*faults  = (unsigned long)ti.pti_faults;
    return 0;
}

#else  // linux

int telem_sample(pid_t pid, uint64_t *rss_kb, double *cpu_sec, unsigned long *faults) {
    char path[64];
    int ok = -1;

    uint64_t rss = 0;
    snprintf(path, sizeof path, "/proc/%d/statm", (int)pid);
    FILE *fm = fopen(path, "r");
    if (fm) {
        unsigned long size = 0, resident = 0;
        if (fscanf(fm, "%lu %lu", &size, &resident) == 2) {
            long pg = sysconf(_SC_PAGESIZE);
            if (pg > 0) rss = (uint64_t)resident * (uint64_t)pg / 1024ULL;
            ok = 0;
        }
        fclose(fm);
    }
    
    double cpu = 0.0;
    unsigned long fl = 0;
    snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
    FILE *fs = fopen(path, "r");
    if (fs) {
        char buf[1024];
        if (fgets(buf, sizeof buf, fs)) {
            char *rp = strrchr(buf, ')');
            if (rp) {
                unsigned long v[24];
                int nv = 0;
                char *save = NULL;
                for (char *tok = strtok_r(rp + 1, " ", &save); tok && nv < 24; tok = strtok_r(NULL, " ", &save)) {
                    v[nv++] = strtoul(tok, NULL, 10);
                }
                if (nv > 12) {
                    unsigned long minflt = v[7], majflt = v[9];
                    unsigned long ut = v[11], st = v[12];
                    long hz = sysconf(_SC_CLK_TCK);
                    if (hz <= 0) hz = 100;
                    cpu = (double)(ut + st) / (double)hz;
                    fl = minflt + majflt;
                    ok = 0;
                }
            }
        }
        fclose(fs);
    }

    if (rss_kb)  *rss_kb  = rss;
    if (cpu_sec) *cpu_sec = cpu;
    if (faults)  *faults  = fl;
    return ok;
}

#endif

double telem_load_pct(void) {
    double la[3];
    long nc = sysconf(_SC_NPROCESSORS_ONLN);
    if (nc < 1) nc = 1;
    if (getloadavg(la, 1) == 1) {
        double pct = la[0] / (double)nc * 100.0;
        if (pct > 100.0) pct = 100.0;
        if (pct < 0.0) pct = 0.0;
        return pct;
    }
    return 0.0;
}
