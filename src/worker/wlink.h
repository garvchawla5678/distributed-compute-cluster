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

typedef enum {
    WJOB_KILL_NONE = 0,
    WJOB_KILL_CANCEL = 1,
    WJOB_KILL_PREEMPT = 2,
    WJOB_KILL_MIGRATE = 3   // SIGTERM first; jobrun SIGKILLs after MIGRATE_GRACE_SEC (Section 14)
} wjob_kill_reason_t;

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
void wlink_job_prepare(int64_t job_id, uint64_t ram_limit_mb);
void wlink_job_start(int64_t job_id, pid_t pid, uint64_t ram_limit_mb);
void wlink_job_update(int64_t job_id, uint64_t rss_kb, double cpu_sec, unsigned long faults);
uint64_t wlink_job_peak(int64_t job_id);
void wlink_job_end(int64_t job_id); 

/* Cancellation & preemption (Sections 5C & 10).
 wlink_job_request_kill() records the kill reason and SIGKILLs the job's
 process group + pid if already forked. Returns:
   1 if running process was SIGKILLed,
   2 if flagged while job was still staging before fork(),
   0 if job_id was not found. */
int wlink_job_request_kill(int64_t job_id, wjob_kill_reason_t reason);
wjob_kill_reason_t wlink_job_kill_reason(int64_t job_id);

int wlink_jobs_snapshot(wjob_snap_t out[], int max);

/* ms since a migrate's SIGTERM was sent, or -1 if none (jobrun SIGKILLs after the grace). */
long long wlink_job_migrate_age_ms(int64_t job_id);
/* Section 5D: send the job's last telemetry sample (heartbeat format) before its result. */
void wlink_job_flush_telemetry(int64_t job_id);

/* Jobs accepted and not yet finished (wlink_job_accepted(+1) before the job
 thread starts, (-1) when it ends). Drain waits for this to reach 0. */
void wlink_job_accepted(int delta);
int wlink_running_count(void);
void wlink_kill_all(void);  // SIGKILL every running job (used when the scheduler connection drops).

#endif
