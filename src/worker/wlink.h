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

#define MAX_WORKER_JOBS 64

typedef struct {
    int64_t       job_id;
    uint64_t      rss_kb;
    uint64_t      peak_kb;
    double        cpu_sec;
    unsigned long faults;
} wjob_snap_t;

void wlink_init(void);
void wlink_set_fd(int fd);               
int wlink_send(uint32_t type, const void *payload, uint32_t len); 

/* Current-job registry (one job at a time). */
void wlink_job_start(int64_t job_id, pid_t pid, uint64_t ram_limit_mb);
void wlink_job_update(int64_t job_id, uint64_t rss_kb, double cpu_sec, unsigned long faults);
uint64_t wlink_job_peak(int64_t job_id);   
void wlink_job_end(int64_t job_id); 

/* Cancellation (Section 5C). wlink_job_request_kill() flags the job as
 cancelled and SIGKILLs its process; returns 1 if the job was found & killed,
 0 otherwise. The job's own thread observes wlink_job_cancel_requested() and
 reports the job as CANCELLED. */
int wlink_job_request_kill(int64_t job_id);
int wlink_job_cancel_requested(int64_t job_id);

int wlink_jobs_snapshot(wjob_snap_t out[], int max);

/* Jobs accepted and not yet finished (wlink_job_accepted(+1) before the job
 thread starts, (-1) when it ends). Drain waits for this to reach 0. */
void wlink_job_accepted(int delta);
int wlink_running_count(void);
void wlink_kill_all(void);  // SIGKILL every running job (used when the scheduler connection drops).

#endif
