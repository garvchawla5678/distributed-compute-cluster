#ifndef WORKER_WLINK_H
#define WORKER_WLINK_H

#include <stdint.h>
#include <sys/types.h>

/*
 wlink — the worker's thread-safe link to the scheduler plus a small
 "currently running job" registry.

 Two worker threads write to the same scheduler socket: the main thread
 (job output + final result, from jobrun.c) and the heartbeat thread
 (MSG_HEARTBEAT, from worker.c). wlink_send() serialises every send behind a
 mutex so framed messages never interleave on the wire.
 */

void wlink_init(void);
void wlink_set_fd(int fd);               
int  wlink_send(uint32_t type, const void *payload, uint32_t len); 

/* Current-job registry (one job at a time). */
void wlink_job_start(int64_t job_id, pid_t pid, uint64_t ram_limit_mb);
void wlink_job_update(uint64_t rss_kb, double cpu_sec, unsigned long faults);
void wlink_job_end(void);

int  wlink_job_snapshot(int64_t *job_id, pid_t *pid, uint64_t *ram_limit_mb, uint64_t *rss_kb, uint64_t *peak_kb, double *cpu_sec, unsigned long *faults);
int wlink_job_cancel_requested(int64_t job_id);
void wlink_job_request_cancel(int64_t job_id);

#endif
