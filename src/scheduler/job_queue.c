#include "job_queue.h"
#include "sched_state.h"
#include "../common/log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    sched_job_t **jobs;
    size_t job_count;
    size_t job_cap;

    uint64_t *queued_ids;
    size_t queued_count;
    size_t queued_cap;

    uint64_t next_job_id;
    uint64_t next_submit_seq;
} job_registry_t;

static job_registry_t g_jq;

static void timespec_now(struct timespec *ts) {
    clock_gettime(CLOCK_MONOTONIC, ts);
}

void jq_init(void) {
    memset(&g_jq, 0, sizeof g_jq);
    g_jq.job_cap = 256;
    g_jq.jobs = calloc(g_jq.job_cap, sizeof(sched_job_t *));
    g_jq.queued_cap = QUEUE_CAPACITY + 64;
    g_jq.queued_ids = calloc(g_jq.queued_cap, sizeof(uint64_t));
    g_jq.next_job_id = 1;
    g_jq.next_submit_seq = 1;
}

void jq_destroy(void) {
    for (size_t i = 0; i < g_jq.job_count; i++) {
        if (g_jq.jobs[i]) {
            free(g_jq.jobs[i]->log_buf);
            free(g_jq.jobs[i]);
        }
    }
    free(g_jq.jobs);
    free(g_jq.queued_ids);
    memset(&g_jq, 0, sizeof g_jq);
}

sched_job_t *jq_find_locked(uint64_t job_id) {
    if (job_id == 0 || job_id > g_jq.job_count) return NULL;
    return g_jq.jobs[job_id - 1];
}

static int push_queued_id_locked(uint64_t job_id) {
    if (g_jq.queued_count >= g_jq.queued_cap) {
        size_t new_cap = g_jq.queued_cap * 2;
        uint64_t *tmp = realloc(g_jq.queued_ids, new_cap * sizeof(uint64_t));
        if (!tmp) return -1;
        g_jq.queued_ids = tmp;
        g_jq.queued_cap = new_cap;
    }
    g_jq.queued_ids[g_jq.queued_count++] = job_id;
    return 0;
}

submit_result_t jq_submit_ex(int cores, uint64_t ram_mb, int time_sec, int prio,
                             int gpu, int transfer, int preemptible,
                             const char *username, const char *src_path,
                             const char *cmd, uint64_t *out_job_id) {
    sched_job_t *job = calloc(1, sizeof(sched_job_t));
    if (!job) return SUBMIT_QUEUE_FULL;

    struct timespec now;
    timespec_now(&now);

    job->worker_id = -1;
    job->cores = cores;
    job->ram_mb = ram_mb;
    job->time_sec = time_sec;
    job->prio = prio;
    job->last_logged_eff_prio = prio;
    job->gpu = gpu;
    job->transfer = transfer;
    job->preemptible = preemptible ? 1 : 0;
    if (transfer && src_path && *src_path) {
        if (hash_file_hex(src_path, job->binary_hash, NULL) != 0) {
            free(job);
            return SUBMIT_BAD_REQUEST;
        }
        job->has_hash = 1;
    }
    snprintf(job->username, sizeof job->username, "%s", username ? username : "unknown");
    if (src_path) snprintf(job->src_path, sizeof job->src_path, "%s", src_path);
    snprintf(job->cmd, sizeof job->cmd, "%s", cmd ? cmd : "");
    job->state = JOB_QUEUED;
    job->submitted_at = now;
    job->queued_at = now;
    job->attempt = 1;
    job->max_attempts = JOB_MAX_ATTEMPTS;

    pthread_mutex_lock(&g_state_mutex);

    if (g_jq.queued_count >= QUEUE_CAPACITY) {
        pthread_mutex_unlock(&g_state_mutex);
        free(job);
        return SUBMIT_QUEUE_FULL;
    }

    if (g_jq.job_count >= g_jq.job_cap) {
        size_t new_cap = g_jq.job_cap * 2;
        sched_job_t **tmp = realloc(g_jq.jobs, new_cap * sizeof(sched_job_t *));
        if (!tmp) {
            pthread_mutex_unlock(&g_state_mutex);
            free(job);
            return SUBMIT_QUEUE_FULL;
        }
        g_jq.jobs = tmp;
        g_jq.job_cap = new_cap;
    }

    job->job_id = g_jq.next_job_id++;
    job->submit_seq = g_jq.next_submit_seq++;

    if (push_queued_id_locked(job->job_id) != 0) {
        g_jq.next_job_id--;
        g_jq.next_submit_seq--;
        pthread_mutex_unlock(&g_state_mutex);
        free(job);
        return SUBMIT_QUEUE_FULL;
    }

    g_jq.jobs[g_jq.job_count++] = job;
    if (out_job_id) *out_job_id = job->job_id;

    pthread_mutex_unlock(&g_state_mutex);

    return SUBMIT_OK;
}

submit_result_t jq_submit(int cores, uint64_t ram_mb, int time_sec, int prio,
                          int gpu, int transfer, const char *username,
                          const char *src_path, const char *cmd,
                          uint64_t *out_job_id) {
    return jq_submit_ex(cores, ram_mb, time_sec, prio, gpu, transfer, 0,
                        username, src_path, cmd, out_job_id);
}

int jq_requeue_locked(uint64_t job_id) {
    sched_job_t *job = jq_find_locked(job_id);
    if (!job) return -1;
    timespec_now(&job->queued_at);
    job->last_logged_eff_prio = job->prio;
    job->worker_id = -1;
    job->state = JOB_QUEUED;
    for (size_t i = 0; i < g_jq.queued_count; i++) {
        if (g_jq.queued_ids[i] == job_id) return 0;
    }
    return push_queued_id_locked(job_id);
}

int jq_effective_prio(const sched_job_t *j, struct timespec now) {
    double elapsed = (double)(now.tv_sec - j->queued_at.tv_sec)
                   + (double)(now.tv_nsec - j->queued_at.tv_nsec) / 1e9;
    if (elapsed < 0.0) elapsed = 0.0;
    int boost = (int)(elapsed / 10.0);
    int eff = j->prio - boost;
    return eff < 1 ? 1 : eff;
}

static sched_algo_t g_sort_algo;
static struct timespec g_sort_now;

static int cmp_queued_ids(const void *a, const void *b) {
    uint64_t ida = *(const uint64_t *)a;
    uint64_t idb = *(const uint64_t *)b;
    const sched_job_t *ja = jq_find_locked(ida);
    const sched_job_t *jb = jq_find_locked(idb);
    if (!ja || !jb) return (ja ? -1 : (jb ? 1 : 0));

    if (g_sort_algo == OSN_SCHED_PRIORITY) {
        int pa = jq_effective_prio(ja, g_sort_now);
        int pb = jq_effective_prio(jb, g_sort_now);
        if (pa != pb) return (pa < pb) ? -1 : 1;
    }
    if (ja->submit_seq != jb->submit_seq) {
        return (ja->submit_seq < jb->submit_seq) ? -1 : 1;
    }
    return 0;
}

void jq_sort_queued_locked(sched_algo_t algo, struct timespec now) {
    if (g_jq.queued_count == 0) return;

    if (algo == OSN_SCHED_PRIORITY) {
        for (size_t i = 0; i < g_jq.queued_count; i++) {
            sched_job_t *j = jq_find_locked(g_jq.queued_ids[i]);
            if (j) {
                int eff = jq_effective_prio(j, now);
                if (eff < j->last_logged_eff_prio) {
                    log_line("SCHEDULER", "Job %llu aged: effective priority %d -> %d",
                             (unsigned long long)j->job_id,
                             j->last_logged_eff_prio, eff);
                    j->last_logged_eff_prio = eff;
                }
            }
        }
    }

    g_sort_algo = algo;
    g_sort_now = now;
    qsort(g_jq.queued_ids, g_jq.queued_count, sizeof(uint64_t), cmp_queued_ids);
}

size_t jq_queued_count_locked(void) {
    return g_jq.queued_count;
}

uint64_t jq_queued_id_at_locked(size_t idx) {
    return g_jq.queued_ids[idx];
}

void jq_remove_queued_at_locked(size_t idx) {
    if (idx >= g_jq.queued_count) return;
    if (idx + 1 < g_jq.queued_count) {
        memmove(&g_jq.queued_ids[idx], &g_jq.queued_ids[idx + 1],
                (g_jq.queued_count - idx - 1) * sizeof(uint64_t));
    }
    g_jq.queued_count--;
}

void jq_remove_queued_id_locked(uint64_t job_id) {
    for (size_t i = 0; i < g_jq.queued_count; i++) {
        if (g_jq.queued_ids[i] == job_id) {
            jq_remove_queued_at_locked(i);
            return;
        }
    }
}

int jq_user_running_cores_locked(const char *username) {
    if (!username || !*username) return 0;
    int cores = 0;
    for (size_t i = 0; i < g_jq.job_count; i++) {
        const sched_job_t *j = g_jq.jobs[i];
        if (j && j->state == JOB_RUNNING && strcmp(j->username, username) == 0) {
            cores += j->cores;
        }
    }
    return cores;
}

static int check_rival_at(size_t k, const char *skip_user, int cluster_cores,
                          char seen[][MAX_NAME], int *nseen, int seen_cap,
                          uint64_t *out_rival_id, char *out_rival_user, size_t rsz) {
    const sched_job_t *other = jq_find_locked(g_jq.queued_ids[k]);
    if (!other || other->state != JOB_QUEUED) return 0;
    if (strcmp(other->username, skip_user) == 0) return 0;

    for (int s = 0; s < *nseen; s++) {
        if (strcmp(seen[s], other->username) == 0) return 0;
    }

    int ocores = jq_user_running_cores_locked(other->username);
    if (ocores * 2 <= cluster_cores) {
        if (out_rival_id) *out_rival_id = other->job_id;
        if (out_rival_user && rsz > 0) snprintf(out_rival_user, rsz, "%s", other->username);
        return 1;
    }

    if (*nseen < seen_cap) {
        snprintf(seen[(*nseen)++], MAX_NAME, "%s", other->username);
    }
    return 0;
}

int jq_quota_should_skip_locked(size_t idx, int cluster_cores,
                                uint64_t *out_rival_id,
                                char *out_rival_user, size_t rsz) {
    if (cluster_cores <= 0 || idx >= g_jq.queued_count) return 0;
    const sched_job_t *job = jq_find_locked(g_jq.queued_ids[idx]);
    if (!job || job->state != JOB_QUEUED) return 0;

    int ucores = jq_user_running_cores_locked(job->username);
    if (ucores * 2 <= cluster_cores) return 0; /* <= 50% is within quota */

    char seen[32][MAX_NAME];
    int nseen = 0;

    for (size_t k = idx + 1; k < g_jq.queued_count; k++) {
        if (check_rival_at(k, job->username, cluster_cores,
                           seen, &nseen, 32, out_rival_id, out_rival_user, rsz)) {
            return 1;
        }
    }
    for (size_t k = 0; k < idx; k++) {
        if (check_rival_at(k, job->username, cluster_cores,
                           seen, &nseen, 32, out_rival_id, out_rival_user, rsz)) {
            return 1;
        }
    }
    return 0;
}

int jq_state_is_terminal(job_state_t s) {
    return s == JOB_COMPLETED || s == JOB_FAILED ||
           s == JOB_CANCELLED || s == JOB_FAILED_PERMANENT;
}

void jq_append_log(uint64_t job_id, const char *data, size_t len) {
    pthread_mutex_lock(&g_state_mutex);
    jq_append_log_locked(job_id, data, len);
    pthread_mutex_unlock(&g_state_mutex);
}

/* Keeps the LAST JOB_LOG_BUF_CAP (64 KiB) bytes of each job's output (Section 6). */
void jq_append_log_locked(uint64_t job_id, const char *data, size_t len) {
    if (!data || len == 0) return;

    sched_job_t *job = jq_find_locked(job_id);
    if (!job) return;

    /* Only the tail matters if a single chunk is bigger than the whole buffer. */
    if (len > JOB_LOG_BUF_CAP) {
        data += len - JOB_LOG_BUF_CAP;
        len = JOB_LOG_BUF_CAP;
    }

    size_t needed = job->log_len + len;

    /* Grow (doubling, capped at 64 KiB) until it fits or we hit the cap. */
    if (needed > job->log_cap && job->log_cap < JOB_LOG_BUF_CAP) {
        size_t new_cap = job->log_cap ? job->log_cap : 4096;
        while (new_cap < needed && new_cap < JOB_LOG_BUF_CAP) new_cap *= 2;
        if (new_cap > JOB_LOG_BUF_CAP) new_cap = JOB_LOG_BUF_CAP;
        char *nb = realloc(job->log_buf, new_cap);
        if (!nb) return;                     /* out of memory: drop this chunk */
        job->log_buf = nb;
        job->log_cap = new_cap;
    }

    /* Still too big -> buffer is at the 64 KiB cap: drop the oldest bytes. */
    if (needed > job->log_cap) {
        size_t drop = needed - job->log_cap;       /* drop <= log_len here */
        memmove(job->log_buf, job->log_buf + drop, job->log_len - drop);
        job->log_len -= drop;
    }

    memcpy(job->log_buf + job->log_len, data, len);
    job->log_len += len;
}

int jq_release_preemption_hold_locked(uint64_t p1_job_id) {
    if (p1_job_id == 0) return 0;
    int released = 0;
    sched_job_t *p1 = jq_find_locked(p1_job_id);
    if (p1) p1->preempt_target_worker = 0;
    for (size_t i = 0; i < g_jq.job_count; i++) {
        sched_job_t *j = g_jq.jobs[i];
        if (!j) continue;
        if (j->preempt_hold_for == p1_job_id) {
            j->preempt_hold_for = 0;
            if (j->state == JOB_QUEUED) released++;
        }
    }
    return released;
}

int jq_release_preemption_hold(uint64_t p1_job_id) {
    pthread_mutex_lock(&g_state_mutex);
    int released = jq_release_preemption_hold_locked(p1_job_id);
    if (released > 0) pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);
    return released;
}

size_t jq_total_count_locked(void) {
    return g_jq.job_count;
}

sched_job_t *jq_at_locked(size_t i) {
    if (i >= g_jq.job_count) return NULL;
    return g_jq.jobs[i];
}

int jq_get_status(uint64_t job_id, job_state_t *state, int *worker_id,
                  char *username, size_t user_sz) {
    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked(job_id);
    if (!job) {
        pthread_mutex_unlock(&g_state_mutex);
        return -1;
    }
    if (state) *state = job->state;
    if (worker_id) *worker_id = job->worker_id;
    if (username && user_sz > 0) snprintf(username, user_sz, "%s", job->username);
    pthread_mutex_unlock(&g_state_mutex);
    return 0;
}

int jq_get_logs_snapshot(uint64_t job_id, char **out_buf, size_t *out_len,
                         job_state_t *out_state) {
    *out_buf = NULL;
    *out_len = 0;
    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked(job_id);
    if (!job) {
        pthread_mutex_unlock(&g_state_mutex);
        return -1;
    }
    if (out_state) *out_state = job->state;
    if (job->log_len > 0 && job->log_buf) {
        char *copy = malloc(job->log_len);
        if (copy) {
            memcpy(copy, job->log_buf, job->log_len);
            *out_buf = copy;
            *out_len = job->log_len;
        }
    }
    pthread_mutex_unlock(&g_state_mutex);
    return 0;
}
