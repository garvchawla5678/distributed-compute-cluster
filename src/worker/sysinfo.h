#ifndef WORKER_SYSINFO_H
#define WORKER_SYSINFO_H

#include <stdint.h>

long sys_online_cores(void);
uint64_t sys_total_ram_mb(void);

#endif 
