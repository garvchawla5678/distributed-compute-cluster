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

submit_result_t jq_submit(int cores, uint64_t ram_mb, int time_sec, int prio,
                          int gpu, int transfer, const char *username,
                          const char *src_path, const char *cmd,
                          uint64_t *out_job_id) {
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

int jq_cancel_locked(uint64_t job_id, job_state_t *old_state) {
    sched_job_t *job = jq_find_locked(job_id);
    if (!job || (job->state != JOB_QUEUED && job->state != JOB_RUNNING &&
                 job->state != JOB_WAITING)) return -1;
    if (old_state) *old_state = job->state;
    if (job->state == JOB_QUEUED) {
        for (size_t i = 0; i < g_jq.queued_count; i++) {
            if (g_jq.queued_ids[i] == job_id) {
                jq_remove_queued_at_locked(i);
                break;
            }
        }
    }
    job->state = JOB_CANCELLED;
    if (!old_state || *old_state != JOB_RUNNING) job->worker_id = -1;
    snprintf(job->diagnosis, sizeof job->diagnosis, "Cancelled by user");
    return 0;
}

void jq_append_log(uint64_t job_id, const char *data, size_t len) {
    if (!data || len == 0) return;

    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked(job_id);
    if (!job) {
        pthread_mutex_unlock(&g_state_mutex);
        return;
    }

    if (len >= JOB_LOG_BUF_CAP) {
        /* Keep only the last JOB_LOG_BUF_CAP bytes. */
        if (!job->log_buf) {
            job->log_buf = malloc(JOB_LOG_BUF_CAP);
            job->log_cap = job->log_buf ? JOB_LOG_BUF_CAP : 0;
        }
        if (job->log_buf) {
            memcpy(job->log_buf, data + (len - JOB_LOG_BUF_CAP), JOB_LOG_BUF_CAP);
            job->log_len = JOB_LOG_BUF_CAP;
        }
        pthread_mutex_unlock(&g_state_mutex);
        return;
    }

    size_t needed = job->log_len + len;
    if (needed > JOB_LOG_BUF_CAP) {
        if (!job->log_buf) {
            job->log_buf = malloc(JOB_LOG_BUF_CAP);
            job->log_cap = job->log_buf ? JOB_LOG_BUF_CAP : 0;
        }
        if (job->log_buf) {
            if (job->log_cap < JOB_LOG_BUF_CAP) {
                char *nb = realloc(job->log_buf, JOB_LOG_BUF_CAP);
                if (nb) {
                    job->log_buf = nb;
                    job->log_cap = JOB_LOG_BUF_CAP;
                }
            }
            size_t keep = JOB_LOG_BUF_CAP - len;
            if (keep > 0 && job->log_len > keep) {
                memmove(job->log_buf, job->log_buf + (job->log_len - keep), keep);
                job->log_len = keep;
            }
            memcpy(job->log_buf + job->log_len, data, len);
            job->log_len += len;
        }
    } else {
        if (needed > job->log_cap) {
            size_t new_cap = job->log_cap ? job->log_cap * 2 : 4096;
            while (new_cap < needed) new_cap *= 2;
            if (new_cap > JOB_LOG_BUF_CAP) new_cap = JOB_LOG_BUF_CAP;
            char *nb = realloc(job->log_buf, new_cap);
            if (nb) {
                job->log_buf = nb;
                job->log_cap = new_cap;
            }
        }
        if (job->log_buf && job->log_len + len <= job->log_cap) {
            memcpy(job->log_buf + job->log_len, data, len);
            job->log_len += len;
        }
    }

    pthread_mutex_unlock(&g_state_mutex);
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
