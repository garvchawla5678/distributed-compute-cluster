#ifndef WORKER_TELEMETRY_H
#define WORKER_TELEMETRY_H

#include <stdint.h>
#include <sys/types.h>

int telem_sample(pid_t pid, uint64_t *rss_kb, double *cpu_sec, unsigned long *faults);
double telem_load_pct(void);

#endif
