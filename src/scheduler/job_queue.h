#ifndef JOB_QUEUE_H
#define JOB_QUEUE_H

#include <limits.h>
#include <stdint.h>
#include <stddef.h>
#include <time.h>
#include "../common/protocol.h"

#define JOB_LOG_BUF_CAP (64 * 1024)
#define JOB_MAX_ATTEMPTS 3

typedef struct {
    uint64_t job_id;
    uint64_t submit_seq;
    int worker_id;
    int cores;
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int last_logged_eff_prio;
    int gpu;
    int transfer;
    char username[MAX_NAME];
    char src_path[PATH_MAX];
    char cmd[MAX_CMD];
    job_state_t state;
    struct timespec submitted_at;
    struct timespec queued_at;
    int attempt;
    int max_attempts;
    char diagnosis[256];

    char *log_buf;
    size_t log_len;
    size_t log_cap;
} sched_job_t;

void jq_init(void);
void jq_destroy(void);

/* Submit a new job from a client. Enforces QUEUE_CAPACITY on QUEUED jobs.
 * Caller must NOT hold g_state_mutex.
 * On SUBMIT_OK, *out_job_id is set to the assigned job ID. */
submit_result_t jq_submit(int cores, uint64_t ram_mb, int time_sec, int prio,
                          int gpu, int transfer, const char *username,
                          const char *src_path, const char *cmd,
                          uint64_t *out_job_id);

/* Re-queue an existing job internally (never dropped even if queue is full).
 * Caller MUST hold g_state_mutex. */
int jq_requeue_locked(uint64_t job_id);

/* Lookup job pointer by job_id. Caller MUST hold g_state_mutex. */
sched_job_t *jq_find_locked(uint64_t job_id);

/* Compute effective priority under PRIORITY scheduling with 10s aging. */
int jq_effective_prio(const sched_job_t *j, struct timespec now);

/* Sort the queued job list according to algo. Caller MUST hold g_state_mutex. */
void jq_sort_queued_locked(sched_algo_t algo, struct timespec now);

/* Queued array accessors (caller MUST hold g_state_mutex). */
size_t jq_queued_count_locked(void);
uint64_t jq_queued_id_at_locked(size_t idx);
void jq_remove_queued_at_locked(size_t idx);

/* Append output bytes to a job's rolling 64 KiB log buffer (locks g_state_mutex). */
void jq_append_log(uint64_t job_id, const char *data, size_t len);

/* Snapshot job status fields for MSG_STATUS_RESP. Returns 0 if found, -1 if not. */
int jq_get_status(uint64_t job_id, job_state_t *state, int *worker_id,
                  char *username, size_t user_sz);

/* Snapshot job logs for MSG_LOGS_REQ. Returns 0 if found, -1 if not.
 * Caller must free(*out_buf). */
int jq_get_logs_snapshot(uint64_t job_id, char **out_buf, size_t *out_len,
                         job_state_t *out_state);

/* Cancel a job and remove it from the queue when applicable. Caller holds g_state_mutex. */
int jq_cancel_locked(uint64_t job_id, job_state_t *old_state);

#endif
