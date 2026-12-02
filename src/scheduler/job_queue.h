#ifndef JOB_QUEUE_H
#define JOB_QUEUE_H

#include <limits.h>
#include <stdint.h>
#include <stddef.h>
#include <time.h>
#include "../common/protocol.h"
#include "../common/hash.h"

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
    int has_hash;
    char binary_hash[HASH_HEX_LEN + 1];
    int preemptible;             /* 1 if submitted with preempt=1 (Section 10) */
    int preempt_pending;         /* 1 while kill PREEMPT sent, waiting for result */
    uint64_t preempt_hold_for;   /* non-zero: hold until this Priority-1 job starts */
    int preempt_target_worker;   /* on P1 job: worker_id with pending preemptions */
    char username[MAX_NAME];
    char src_path[PATH_MAX];
    char cmd[MAX_CMD];
    job_state_t state;
    struct timespec submitted_at;
    struct timespec queued_at;
    int attempt;
    int max_attempts;
    char diagnosis[256];

    /* 5C: set when a RUNNING job was cancelled and MSG_KILL_JOB was sent.
     * Its cores/RAM/GPU stay reserved on worker_id until the worker confirms
     * the SIGKILL+waitpid with a MSG_JOB_RESULT, then they are released. */
    int release_pending;

    /* Section 8: dependencies and groups. */
    int group_id;          /* -group <id>; 0 = not in a group */
<<<<<<< HEAD
=======
    int preemptible;       /* -preemptible (Section 10 uses it) */
>>>>>>> 9825a4baa288f8536ce599bb0e51cab15e860ed6
    uint64_t *deps;        /* job ids this job waits for (g<id> already expanded) */
    int ndeps;

    char *log_buf;
    size_t log_len;
    size_t log_cap;
} sched_job_t;

void jq_init(void);

/* Section 8: everything a submit can carry. */
typedef struct {
    int cores;
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int gpu;
    int transfer;
    const char *username;
    const char *src_path;
    const char *cmd;
    int group_id;              /* 0 = none */
    int preemptible;
    const char *depends_on;    /* raw "1,2,g3" from -depends-on, or NULL */
} submit_spec_t;

/* Submit a job (Section 8 deps/groups). Caller must NOT hold g_state_mutex.
 * Enforces QUEUE_CAPACITY on QUEUED jobs; transfer=1 binaries are hashed (Section 13).
 * On SUBMIT_OK: *out_state is QUEUED, WAITING or CANCELLED (a dependency had
 * already failed) and `info` holds the dep list / cancel reason.
 * On SUBMIT_BAD_REQUEST: `info` holds a human-readable reason. */
submit_result_t jq_submit_ex(const submit_spec_t *spec, uint64_t *out_job_id,
                             job_state_t *out_state, char *info, size_t info_sz);

/* Number of jobs ever created (ids are 1..count). Caller MUST hold g_state_mutex. */
size_t jq_job_count_locked(void);

/* Section 8: 1 = every dependency COMPLETED, 0 = still waiting,
 * -1 = a dependency FAILED / FAILED_PERMANENT / CANCELLED (*bad_id set).
 * Caller MUST hold g_state_mutex. */
int jq_dep_verdict_locked(const sched_job_t *job, uint64_t *bad_id);

/* Extra "key: value" lines for `status` (deps, group, reason). Locks g_state_mutex.
 * Returns bytes written (0 if the job doesn't exist). */
size_t jq_status_extra(uint64_t job_id, char *buf, size_t sz);

/* Section 8: everything a submit can carry. */
typedef struct {
    int cores;
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int gpu;
    int transfer;
    const char *username;
    const char *src_path;
    const char *cmd;
    int group_id;              /* 0 = none */
    int preemptible;
    const char *depends_on;    /* raw "1,2,g3" from -depends-on, or NULL */
} submit_spec_t;

/* Like jq_submit, plus groups/dependencies. Caller must NOT hold g_state_mutex.
 * On SUBMIT_OK: *out_state is QUEUED, WAITING or CANCELLED (a dependency had
 * already failed) and `info` holds the dep list / cancel reason.
 * On SUBMIT_BAD_REQUEST: `info` holds a human-readable reason. */
submit_result_t jq_submit_ex(const submit_spec_t *spec, uint64_t *out_job_id,
                             job_state_t *out_state, char *info, size_t info_sz);

/* Number of jobs ever created (ids are 1..count). Caller MUST hold g_state_mutex. */
size_t jq_job_count_locked(void);

/* Section 8: 1 = every dependency COMPLETED, 0 = still waiting,
 * -1 = a dependency FAILED / FAILED_PERMANENT / CANCELLED (*bad_id set).
 * Caller MUST hold g_state_mutex. */
int jq_dep_verdict_locked(const sched_job_t *job, uint64_t *bad_id);

/* Extra "key: value" lines for `status` (deps, group, reason). Locks g_state_mutex.
 * Returns bytes written (0 if the job doesn't exist). */
size_t jq_status_extra(uint64_t job_id, char *buf, size_t sz);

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

/* Remove job_id from the QUEUED list if present (5C cancel). Caller MUST hold g_state_mutex. */
void jq_remove_queued_id_locked(uint64_t job_id);

/* Sum of cores held by `username`'s currently RUNNING jobs (Section 11).
 * Caller MUST hold g_state_mutex. */
int jq_user_running_cores_locked(const char *username);

int jq_quota_should_skip_locked(size_t idx, int cluster_cores,
                                uint64_t *out_rival_id,
                                char *out_rival_user, size_t rsz);

/* Append to a job's rolling 64 KiB log buffer; caller MUST hold g_state_mutex. */
void jq_append_log_locked(uint64_t job_id, const char *data, size_t len);

/* 1 if the state is final (no more output / no follow). */
int jq_state_is_terminal(job_state_t s);

/* Release preemption holds tied to Priority-1 `p1_job_id` (Section 10).
 * _locked requires g_state_mutex held; unlocked variant acquires it and wakes scheduler. */
int jq_release_preemption_hold_locked(uint64_t p1_job_id);
int jq_release_preemption_hold(uint64_t p1_job_id);

/* i-th job ever created (0-based; count = jq_job_count_locked()). Caller MUST hold g_state_mutex. */
sched_job_t *jq_at_locked(size_t i);

/* Snapshot job status fields for MSG_STATUS_RESP. Returns 0 if found, -1 if not. */
int jq_get_status(uint64_t job_id, job_state_t *state, int *worker_id,
                  char *username, size_t user_sz);

<<<<<<< HEAD
=======
/* Snapshot job logs for MSG_LOGS_REQ. Returns 0 if found, -1 if not.
 * Caller must free(*out_buf). */
int jq_get_logs_snapshot(uint64_t job_id, char **out_buf, size_t *out_len,
                         job_state_t *out_state);

>>>>>>> 9825a4baa288f8536ce599bb0e51cab15e860ed6
#endif