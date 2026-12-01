#ifndef WORKER_TABLE_H
#define WORKER_TABLE_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include "../common/protocol.h"
#include "../common/hash.h"

#define MAX_WORKERS 256
#define HB_INTERVAL_SEC    2.0
#define HB_FIRST_MISS_SEC  2.5
#define HB_DEAD_MISSES     3

typedef struct {
    int in_use;
    int ready;               /* 1 once MSG_WORKER_REGISTERED has been sent */
    int worker_id;
    int fd;
    pthread_mutex_t send_mutex;
    worker_state_t state;
    int total_cores;
    int free_cores;
    uint64_t total_ram_mb;
    uint64_t free_ram_mb;
    int total_gpu;
    int free_gpu;
    int running_jobs;
    double cpu_load;
    int missed_heartbeats;
    struct timespec last_heartbeat;
    char (*cached_hashes)[HASH_HEX_LEN + 1];
    size_t cached_count;
    size_t cached_cap;
} sched_worker_t;

void wt_init(void);
void wt_destroy(void);

/* Find best ALIVE worker with enough free resources (considering active preemption
 * reservations for other jobs) using Step 3 tiebreak order:
 *   idle > binary cached (if binary_hash non-empty) > lowest CPU load > fewest running jobs.
 * Caller MUST hold g_state_mutex. Returns slot index >= 0, or -1 if none qualifies. */
int wt_find_best_worker_locked(int cores, uint64_t ram_mb, int gpu,
                               uint64_t for_job_id, const char *binary_hash,
                               char *reason, size_t rsz);

/* Per-worker executable cache helpers (Section 13). Caller MUST hold g_state_mutex. */
int wt_worker_has_hash_locked(int slot_idx, const char *hash);
int wt_worker_add_hash_locked(int slot_idx, const char *hash);
int wt_worker_remove_hash_locked(int slot_idx, const char *hash);
int wt_worker_remove_hash_by_id_locked(int worker_id, const char *hash);
int wt_worker_replace_hashes_locked(int slot_idx, const char *const *hashes, size_t count);

/* Reserve/release resources on worker slot. Caller MUST hold g_state_mutex. */
sched_worker_t *wt_get_slot_locked(int slot_idx);

/* Sum of total_cores across all non-DEAD, ready workers (Section 11 quota base).
 * Caller MUST hold g_state_mutex. */
int wt_total_live_cores_locked(void);

/* Send MSG_ASSIGN_JOB (and MSG_BINARY_CHUNK if bin != NULL) safely using slot's send_mutex.
 * Caller must NOT hold g_state_mutex. Returns 0 on success, -1 on failure. */
int wt_send_job(int slot_idx, int worker_id, const char *assign_msg,
                size_t assign_len, uint64_t job_id,
                const unsigned char *bin, size_t bin_len);

/* 5C / 10: send MSG_KILL_JOB "<job_id>[ PREEMPT]\n" to worker `worker_id`.
 * Caller must NOT hold g_state_mutex. Returns 0 on success, -1 if the worker is gone. */
int wt_send_kill(int worker_id, uint64_t job_id);
int wt_send_preempt(int worker_id, uint64_t job_id);

/* Section 10: check if Priority-1 job `p1_job_id` can preempt running preemptible jobs on
 * some ALIVE worker. If so, marks selected victims `preempt_pending=1` and
 * `preempt_hold_for=p1_job_id`, sets `p1->preempt_target_worker`, fills out params,
 * and returns 1. Otherwise returns 0. Caller MUST hold g_state_mutex. */
int wt_prepare_preemption_locked(uint64_t p1_job_id, int cores, uint64_t ram_mb,
                                 int gpu, int p1_preemptible,
                                 int *out_worker_id,
                                 uint64_t *out_victim_ids,
                                 int *out_victim_prios,
                                 int *out_nvictims,
                                 int max_victims);

/* Format MSG_NODES_RESP payload. Caller must NOT hold g_state_mutex.
 * Caller must free(*out_buf). */
int wt_format_nodes(char **out_buf, uint32_t *out_len);

/* Check all workers for missed heartbeats, transition ALIVE -> SUSPECTED -> DEAD,
 * rescue jobs from DEAD workers, and notify owners. Caller must NOT hold g_state_mutex. */
void wt_check_heartbeats(void);

/* Run the worker message loop after receiving MSG_WORKER_REGISTER.
 * Closes fd before returning. */
void handle_worker_session(int fd, int cores, uint64_t ram_mb, int gpu);

#endif