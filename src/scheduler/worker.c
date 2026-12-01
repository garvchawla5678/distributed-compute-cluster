#include "worker_table.h"
#include "job_queue.h"
#include "client_table.h"
#include "deps.h"
#include "sched_state.h"
#include "../common/log.h"
#include "../common/net.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static sched_worker_t g_workers[MAX_WORKERS];
static int g_next_worker_id = 1001;

void wt_init(void) {
    memset(g_workers, 0, sizeof g_workers);
    for (int i = 0; i < MAX_WORKERS; i++) {
        g_workers[i].fd = -1;
        pthread_mutex_init(&g_workers[i].send_mutex, NULL);
    }
    g_next_worker_id = 1001;
}

void wt_destroy(void) {
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (g_workers[i].fd >= 0) {
            close(g_workers[i].fd);
            g_workers[i].fd = -1;
        }
        pthread_mutex_destroy(&g_workers[i].send_mutex);
    }
}

sched_worker_t *wt_get_slot_locked(int slot_idx) {
    if (slot_idx < 0 || slot_idx >= MAX_WORKERS) return NULL;
    if (!g_workers[slot_idx].in_use) return NULL;
    return &g_workers[slot_idx];
}

static int wt_alloc_slot_locked(void) {
    int dead_slot = -1;
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!g_workers[i].in_use) return i;
        if (g_workers[i].state == WORKER_DEAD && dead_slot < 0) dead_slot = i;
    }
    return dead_slot; /* reuse a DEAD slot only if table is full */
}

/* Returns non-zero if `cand` is strictly preferred over `curr` per
 * Section 4D and Order of Scheduling Decisions step 4:
 *   (a) Idle (0 running jobs) over busy
 *   (b) Lowest CPU load (Section 4D)
 *   (c) Fewest running jobs (Section 4D)
 *   (d) Most free cores, then lowest worker_id (deterministic tiebreak) */
static int is_better_worker(const sched_worker_t *cand, const sched_worker_t *curr) {
    int cand_idle = (cand->running_jobs == 0);
    int curr_idle = (curr->running_jobs == 0);
    if (cand_idle != curr_idle) return cand_idle;

    if (cand->cpu_load != curr->cpu_load) {
        return cand->cpu_load < curr->cpu_load;
    }
    if (cand->running_jobs != curr->running_jobs) {
        return cand->running_jobs < curr->running_jobs;
    }
    if (cand->free_cores != curr->free_cores) {
        return cand->free_cores > curr->free_cores;
    }
    return cand->worker_id < curr->worker_id;
}

int wt_find_best_worker_locked(int cores, uint64_t ram_mb, int gpu,
                               char *reason, size_t rsz) {
    int best = -1;
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (!w->in_use || !w->ready || w->state != WORKER_ALIVE) continue;
        if (w->free_cores < cores || w->free_ram_mb < ram_mb || w->free_gpu < gpu) {
            continue;
        }
        if (best < 0 || is_better_worker(w, &g_workers[best])) {
            best = i;
        }
    }

    if (best >= 0 && reason && rsz > 0) {
        int runner_up = -1;
        for (int i = 0; i < MAX_WORKERS; i++) {
            if (i == best) continue;
            sched_worker_t *w = &g_workers[i];
            if (!w->in_use || !w->ready || w->state != WORKER_ALIVE) continue;
            if (w->free_cores < cores || w->free_ram_mb < ram_mb || w->free_gpu < gpu) {
                continue;
            }
            if (runner_up < 0 || is_better_worker(w, &g_workers[runner_up])) {
                runner_up = i;
            }
        }

        sched_worker_t *bw = &g_workers[best];
        if (runner_up >= 0) {
            sched_worker_t *ru = &g_workers[runner_up];
            if (bw->running_jobs == 0 && ru->running_jobs > 0) {
                snprintf(reason, rsz,
                         "chosen over %d: idle vs %d jobs, CPU %.0f%% vs %.0f%%",
                         ru->worker_id, ru->running_jobs, bw->cpu_load, ru->cpu_load);
            } else if (bw->cpu_load != ru->cpu_load) {
                if ((int)(bw->cpu_load + 0.5) != (int)(ru->cpu_load + 0.5)) {
                    snprintf(reason, rsz, "chosen over %d: CPU %.0f%% vs %.0f%%",
                             ru->worker_id, bw->cpu_load, ru->cpu_load);
                } else {
                    snprintf(reason, rsz, "chosen over %d: CPU %.1f%% vs %.1f%%",
                             ru->worker_id, bw->cpu_load, ru->cpu_load);
                }
            } else if (bw->running_jobs != ru->running_jobs) {
                snprintf(reason, rsz,
                         "chosen over %d: %d jobs vs %d jobs, CPU %.0f%%",
                         ru->worker_id, bw->running_jobs, ru->running_jobs, bw->cpu_load);
            } else {
                snprintf(reason, rsz,
                         "chosen over %d: CPU %.0f%% vs %.0f%%, %d jobs",
                         ru->worker_id, bw->cpu_load, ru->cpu_load, bw->running_jobs);
            }
        } else {
            snprintf(reason, rsz,
                     "only qualifying worker, CPU %.0f%%, %d running, free %dc/%lluMB/%dg",
                     bw->cpu_load, bw->running_jobs, bw->free_cores,
                     (unsigned long long)bw->free_ram_mb, bw->free_gpu);
        }
    }
    return best;
}

int wt_send_job(int slot_idx, int worker_id, const char *assign_msg,
                size_t assign_len, uint64_t job_id,
                const unsigned char *bin, size_t bin_len) {
    if (slot_idx < 0 || slot_idx >= MAX_WORKERS) return -1;
    sched_worker_t *w = &g_workers[slot_idx];

    pthread_mutex_lock(&w->send_mutex);
    if (!w->in_use || w->worker_id != worker_id || w->fd < 0) {
        pthread_mutex_unlock(&w->send_mutex);
        return -1;
    }

    int rc = send_msg(w->fd, MSG_ASSIGN_JOB, assign_msg, (uint32_t)assign_len);
    if (rc == 0 && bin != NULL) {
        char hdr[32];
        int hlen = snprintf(hdr, sizeof hdr, "%llu\n", (unsigned long long)job_id);
        size_t total = (size_t)hlen + bin_len;
        unsigned char *chunk = malloc(total ? total : 1);
        if (!chunk) {
            rc = -1;
        } else {
            memcpy(chunk, hdr, (size_t)hlen);
            if (bin_len > 0) memcpy(chunk + hlen, bin, bin_len);
            rc = send_msg(w->fd, MSG_BINARY_CHUNK, chunk, (uint32_t)total);
            free(chunk);
        }
    }

    pthread_mutex_unlock(&w->send_mutex);
    return rc;
}

int wt_send_kill(int worker_id, uint64_t job_id) {
    int slot = -1;
    pthread_mutex_lock(&g_state_mutex);
    for (int i = 0; i < MAX_WORKERS; i++)
        if (g_workers[i].in_use && g_workers[i].worker_id == worker_id) { slot = i; break; }
    pthread_mutex_unlock(&g_state_mutex);
    if (slot < 0) return -1;

    char msg[32];
    int n = snprintf(msg, sizeof msg, "%llu\n", (unsigned long long)job_id);

    sched_worker_t *w = &g_workers[slot];
    int rc = -1;
    pthread_mutex_lock(&w->send_mutex);
    if (w->in_use && w->worker_id == worker_id && w->fd >= 0) {
        rc = send_msg(w->fd, MSG_KILL_JOB, msg, (uint32_t)n);
    }
    pthread_mutex_unlock(&w->send_mutex);
    return rc;
}

/* Give a job's cores/RAM/GPU back to its worker. Caller MUST hold g_state_mutex. */
static void release_job_resources_locked(sched_worker_t *w, const sched_job_t *job) {
    if (!w) return;
    w->free_cores += job->cores;
    if (w->free_cores > w->total_cores) w->free_cores = w->total_cores;
    w->free_ram_mb += job->ram_mb;
    if (w->free_ram_mb > w->total_ram_mb) w->free_ram_mb = w->total_ram_mb;
    w->free_gpu += job->gpu;
    if (w->free_gpu > w->total_gpu) w->free_gpu = w->total_gpu;
    if (w->running_jobs > 0) w->running_jobs--;
}

int wt_format_nodes(char **out_buf, uint32_t *out_len) {
    typedef struct {
        int worker_id;
        worker_state_t state;
        int free_cores, total_cores;
        uint64_t free_ram_mb, total_ram_mb;
        int free_gpu, total_gpu;
        int running_jobs;
    } node_snap_t;

    node_snap_t snaps[MAX_WORKERS];
    int count = 0;

    pthread_mutex_lock(&g_state_mutex);
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (!w->in_use || !w->ready) continue;
        snaps[count].worker_id = w->worker_id;
        snaps[count].state = w->state;
        snaps[count].free_cores = w->free_cores;
        snaps[count].total_cores = w->total_cores;
        snaps[count].free_ram_mb = w->free_ram_mb;
        snaps[count].total_ram_mb = w->total_ram_mb;
        snaps[count].free_gpu = w->free_gpu;
        snaps[count].total_gpu = w->total_gpu;
        snaps[count].running_jobs = w->running_jobs;
        count++;
    }
    pthread_mutex_unlock(&g_state_mutex);

    size_t cap = 64 + (size_t)count * 96;
    char *buf = malloc(cap);
    if (!buf) return -1;

    size_t off = (size_t)snprintf(buf, cap, "%d\n", count);
    for (int i = 0; i < count; i++) {
        int n = snprintf(buf + off, cap - off,
                         "%d %s %d/%d %llu/%llu %d/%d %d\n",
                         snaps[i].worker_id,
                         osn_worker_state_name(snaps[i].state),
                         snaps[i].free_cores, snaps[i].total_cores,
                         (unsigned long long)snaps[i].free_ram_mb,
                         (unsigned long long)snaps[i].total_ram_mb,
                         snaps[i].free_gpu, snaps[i].total_gpu,
                         snaps[i].running_jobs);
        if (n > 0 && off + (size_t)n < cap) off += (size_t)n;
    }

    *out_buf = buf;
    *out_len = (uint32_t)off;
    return 0;
}

static void handle_job_output_msg(const char *payload, uint32_t len) {
    if (!payload || len == 0) return;
    const char *nl = memchr(payload, '\n', len);
    if (!nl) return;

    size_t hlen = (size_t)(nl - payload);
    char hbuf[32];
    if (hlen == 0 || hlen >= sizeof hbuf) return;
    memcpy(hbuf, payload, hlen);
    hbuf[hlen] = '\0';

    uint64_t job_id = strtoull(hbuf, NULL, 10);
    if (job_id == 0) return;

    size_t dlen = len - (hlen + 1);
    if (dlen > 0) {
        /* Section 6: store in the 64 KiB ring buffer AND push to live followers
         * atomically, so a client starting `logs -f` never misses/duplicates bytes. */
        ct_append_and_forward(job_id, payload, len);
    }
}

static void handle_job_result_msg(int slot_idx, int worker_id,
                                  const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return;
    buf[strcspn(buf, "\r\n")] = '\0';

    unsigned long long jid = 0;
    char outcome_str[32] = "";
    int code = 0;
    int offset = 0;
    if (sscanf(buf, "%llu %31s %d%n", &jid, outcome_str, &code, &offset) < 3 || jid == 0) {
        free(buf);
        return;
    }

    const char *diag = buf + offset;
    while (*diag == ' ' || *diag == '\t') diag++;

    int completed = (strcmp(outcome_str, "COMPLETED") == 0);
    job_state_t new_state = completed ? JOB_COMPLETED : JOB_FAILED;

    int cancelled_by_worker = (strcmp(outcome_str, "CANCELLED") == 0);

    char owner[MAX_NAME] = "";
    int valid_transition = 0;
    int cancel_confirmed = 0;
    int freed_cores = 0;
    unsigned long long freed_ram = 0;

    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked((uint64_t)jid);
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (w && w->worker_id != worker_id) w = NULL;

    if (job) {
        snprintf(owner, sizeof owner, "%s", job->username);
        if (job->state == JOB_CANCELLED && job->release_pending &&
            job->worker_id == worker_id) {
            /* 5C: worker has SIGKILLed + reaped the cancelled job (or it
             * finished on its own just before the kill arrived). Either way
             * the job stays CANCELLED; now its resources go back to the pool. */
            release_job_resources_locked(w, job);
            job->release_pending = 0;
            freed_cores = job->cores;
            freed_ram = (unsigned long long)job->ram_mb;
            cancel_confirmed = 1;
        } else if (job->state == JOB_RUNNING && job->worker_id == worker_id) {
            release_job_resources_locked(w, job);
            if (cancelled_by_worker) new_state = JOB_CANCELLED;
            job->state = new_state;
            snprintf(job->diagnosis, sizeof job->diagnosis, "%s", diag);
            valid_transition = 1;
        }
    }
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    if (cancel_confirmed) {
        log_line("SCHEDULER", "Job %llu kill confirmed by Worker %d (%s); freed %d cores, %lluMB",
                 jid, worker_id, *diag ? diag : outcome_str, freed_cores, freed_ram);
    } else if (valid_transition && new_state == JOB_CANCELLED) {
        /* Worker reported a cancel we didn't initiate (shouldn't normally happen). */
        log_line("SCHEDULER", "Job %llu RUNNING -> CANCELLED on Worker %d (%s)",
                 jid, worker_id, *diag ? diag : "cancelled");
        char ev[256];
        snprintf(ev, sizeof ev, "[Event] Job %llu RUNNING -> CANCELLED.\n", jid);
        ct_send_event(owner, ev);
        ct_finish_log_followers((uint64_t)jid);
    } else if (valid_transition) {
        if (completed) {
            log_line("SCHEDULER", "Job %llu RUNNING -> COMPLETED on Worker %d (%s)",
                     jid, worker_id, *diag ? diag : "exit 0");
            char ev[256];
            snprintf(ev, sizeof ev, "[Event] Job %llu COMPLETED successfully.\n", jid);
            ct_send_event(owner, ev);
        } else {
            log_line("SCHEDULER", "Job %llu RUNNING -> FAILED on Worker %d (%s)",
                     jid, worker_id, *diag ? diag : "failed");
            char ev[384];
            snprintf(ev, sizeof ev, "[Event] Job %llu FAILED. Reason: %s\n",
                     jid, *diag ? diag : "unknown");
            ct_send_event(owner, ev);
        }
        ct_finish_log_followers((uint64_t)jid);
    }

    /* Section 8: a finished job may release (or cancel) jobs waiting on it.
     * Called here, after the COMPLETED/FAILED event, so the owner sees
     * "Job 1 COMPLETED" before "Job 2 moved from WAITING to QUEUED". */
    if (valid_transition || cancel_confirmed) deps_resolve();

    free(buf);
}

typedef struct {
    uint64_t job_id;
    char owner[MAX_NAME];
    int failed_attempt;
    int requeued;
} rescued_job_t;

static void add_unique_owner(char owners[][MAX_NAME], int *nowners, int cap, const char *name) {
    if (!name || !*name || *nowners >= cap) return;
    for (int i = 0; i < *nowners; i++) {
        if (strcmp(owners[i], name) == 0) return;
    }
    snprintf(owners[*nowners], MAX_NAME, "%s", name);
    (*nowners)++;
}

static void collect_running_owners_locked(int worker_id, char owners[][MAX_NAME],
                                          int *nowners, int cap) {
    *nowners = 0;
    for (uint64_t jid = 1; ; jid++) {
        sched_job_t *job = jq_find_locked(jid);
        if (!job) break;
        if (job->state == JOB_RUNNING && job->worker_id == worker_id) {
            add_unique_owner(owners, nowners, cap, job->username);
        }
    }
}

/* Mark worker DEAD, rescue all RUNNING jobs on it, and collect unique owners.
 * Caller MUST hold g_state_mutex. Caller must free(*out_rescued). */
static void mark_worker_dead_locked(sched_worker_t *w, const char *reason,
                                    rescued_job_t **out_rescued, int *out_nrescued,
                                    char owners[][MAX_NAME], int *out_nowners, int owner_cap) {
    w->state = WORKER_DEAD;
    w->free_cores = 0;
    w->free_ram_mb = 0;
    w->free_gpu = 0;
    w->running_jobs = 0;

    *out_rescued = NULL;
    *out_nrescued = 0;
    *out_nowners = 0;
    int cap = 0;

    for (uint64_t jid = 1; ; jid++) {
        sched_job_t *job = jq_find_locked(jid);
        if (!job) break;
        /* 5C: a cancelled job whose kill was never confirmed -- the worker is
         * gone, so there is nothing left to release. */
        if (job->state == JOB_CANCELLED && job->release_pending &&
            job->worker_id == w->worker_id) {
            job->release_pending = 0;
        }
        if (job->state != JOB_RUNNING || job->worker_id != w->worker_id) continue;

        add_unique_owner(owners, out_nowners, owner_cap, job->username);

        if (*out_nrescued >= cap) {
            int ncap = cap ? cap * 2 : 16;
            rescued_job_t *tmp = realloc(*out_rescued, (size_t)ncap * sizeof(rescued_job_t));
            if (!tmp) continue;
            *out_rescued = tmp;
            cap = ncap;
        }

        rescued_job_t *r = &(*out_rescued)[(*out_nrescued)++];
        r->job_id = job->job_id;
        snprintf(r->owner, sizeof r->owner, "%s", job->username);
        r->failed_attempt = job->attempt;

        if (job->attempt < job->max_attempts) {
            job->attempt++;
            jq_requeue_locked(job->job_id);
            r->requeued = 1;
        } else {
            job->state = JOB_FAILED_PERMANENT;
            job->worker_id = -1;
            snprintf(job->diagnosis, sizeof job->diagnosis,
                     "Exceeded retry limit after worker %d %s", w->worker_id, reason);
            r->requeued = 0;
        }
    }
}

static void emit_dead_worker_notifications(int worker_id, const char *reason,
                                           rescued_job_t *rescued, int nrescued,
                                           char owners[][MAX_NAME], int nowners) {
    log_line("SCHEDULER", "Worker %d -> DEAD (%s)", worker_id, reason);

    char warn[128];
    snprintf(warn, sizeof warn, "[Event] WARNING: Worker %d DEAD.\n", worker_id);
    for (int i = 0; i < nowners; i++) {
        ct_send_event(owners[i], warn);
    }

    for (int i = 0; i < nrescued; i++) {
        if (rescued[i].requeued) {
            log_line("SCHEDULER", "Job %llu RUNNING -> LOST -> QUEUED (rescued from Worker %d)",
                     (unsigned long long)rescued[i].job_id, worker_id);
            char ev[256];
            snprintf(ev, sizeof ev,
                     "[Event] Job %llu (attempt %d) moved back to QUEUED.\n",
                     (unsigned long long)rescued[i].job_id, rescued[i].failed_attempt);
            ct_send_event(rescued[i].owner, ev);
        } else {
            log_line("SCHEDULER", "Job %llu RUNNING -> LOST -> FAILED_PERMANENT (Worker %d %s)",
                     (unsigned long long)rescued[i].job_id, worker_id, reason);
            char ev[256];
            snprintf(ev, sizeof ev,
                     "[Event] Job %llu FAILED_PERMANENT (worker %d %s, retry limit exceeded).\n",
                     (unsigned long long)rescued[i].job_id, worker_id, reason);
            ct_send_event(rescued[i].owner, ev);
            ct_finish_log_followers(rescued[i].job_id);
        }
    }
    free(rescued);

    /* Section 8: a job that just went FAILED_PERMANENT breaks everything
     * waiting on it. Covers both a disconnect and a heartbeat timeout. */
    if (nrescued > 0) deps_resolve();
}

void wt_check_heartbeats(void) {
    typedef struct {
        int slot_idx;
        int worker_id;
        int dead;
        int misses;
        char owners[64][MAX_NAME];
        int nowners;
        rescued_job_t *rescued;
        int nrescued;
    } hb_event_t;

    static hb_event_t events[MAX_WORKERS];  /* ~1 MB: too big for a macOS thread stack */
    int nev = 0;
    int any_state_change = 0;

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    pthread_mutex_lock(&g_state_mutex);
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (!w->in_use || !w->ready || w->state == WORKER_DEAD) continue;

        double elapsed = (double)(now.tv_sec - w->last_heartbeat.tv_sec)
                       + (double)(now.tv_nsec - w->last_heartbeat.tv_nsec) / 1e9;
        int target_misses = 0;
        if (elapsed >= HB_FIRST_MISS_SEC) {
            target_misses = 1 + (int)((elapsed - HB_FIRST_MISS_SEC) / HB_INTERVAL_SEC);
        }
        if (target_misses <= w->missed_heartbeats) continue;

        w->missed_heartbeats = target_misses;

        if (target_misses >= HB_DEAD_MISSES) {
            hb_event_t *ev = &events[nev++];
            memset(ev, 0, sizeof *ev);
            ev->slot_idx = i;
            ev->worker_id = w->worker_id;
            ev->dead = 1;
            ev->misses = target_misses;
            mark_worker_dead_locked(w, "3 missed heartbeats",
                                    &ev->rescued, &ev->nrescued,
                                    ev->owners, &ev->nowners, 64);
            any_state_change = 1;
        } else if (w->state == WORKER_ALIVE) {
            w->state = WORKER_SUSPECTED;
            hb_event_t *ev = &events[nev++];
            memset(ev, 0, sizeof *ev);
            ev->slot_idx = i;
            ev->worker_id = w->worker_id;
            ev->dead = 0;
            ev->misses = target_misses;
            collect_running_owners_locked(w->worker_id, ev->owners, &ev->nowners, 64);
            any_state_change = 1;
        }
    }
    if (any_state_change) {
        pthread_cond_signal(&g_sched_cond);
    }
    pthread_mutex_unlock(&g_state_mutex);

    for (int i = 0; i < nev; i++) {
        hb_event_t *ev = &events[i];
        if (!ev->dead) {
            log_line("SCHEDULER", "Worker %d -> SUSPECTED (missed heartbeat)", ev->worker_id);
            char msg[160];
            snprintf(msg, sizeof msg,
                     "[Event] WARNING: Worker %d SUSPECTED (missed heartbeat).\n",
                     ev->worker_id);
            for (int j = 0; j < ev->nowners; j++) {
                ct_send_event(ev->owners[j], msg);
            }
        } else {
            sched_worker_t *w = &g_workers[ev->slot_idx];
            pthread_mutex_lock(&w->send_mutex);
            if (w->in_use && w->worker_id == ev->worker_id && w->fd >= 0) {
                shutdown(w->fd, SHUT_RDWR);
            }
            pthread_mutex_unlock(&w->send_mutex);

            emit_dead_worker_notifications(ev->worker_id, "3 missed heartbeats",
                                           ev->rescued, ev->nrescued,
                                           ev->owners, ev->nowners);
        }
    }
}

static void handle_worker_disconnect(int slot_idx, int worker_id) {
    rescued_job_t *rescued = NULL;
    int nrescued = 0;
    char owners[64][MAX_NAME];
    int nowners = 0;
    int transition = 0;

    pthread_mutex_lock(&g_state_mutex);
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (w && w->worker_id == worker_id && w->state == WORKER_DRAINING) {
        /* Section 9: a DRAINING worker that leaves with nothing running is a
         * graceful exit, not a failure -> remove it, rescue nothing. */
        int running_here = 0;
        for (uint64_t jid = 1; ; jid++) {
            sched_job_t *job = jq_find_locked(jid);
            if (!job) break;
            if (job->state == JOB_RUNNING && job->worker_id == worker_id) running_here++;
        }
        if (running_here == 0) {
            w->in_use = 0;
            w->ready = 0;
            pthread_cond_signal(&g_sched_cond);
            pthread_mutex_unlock(&g_state_mutex);
            log_line("SCHEDULER", "Worker %d drained and disconnected gracefully (DRAINING -> removed, nothing to rescue)",
                     worker_id);
            return;
        }
    }
    if (w && w->worker_id == worker_id && w->state != WORKER_DEAD) {
        mark_worker_dead_locked(w, "disconnected",
                                &rescued, &nrescued,
                                owners, &nowners, 64);
        pthread_cond_signal(&g_sched_cond);
        transition = 1;
    }
    pthread_mutex_unlock(&g_state_mutex);

    if (transition) {
        emit_dead_worker_notifications(worker_id, "disconnected",
                                       rescued, nrescued, owners, nowners);
    }
}

void handle_worker_session(int fd, int cores, uint64_t ram_mb, int gpu) {
    pthread_mutex_lock(&g_state_mutex);
    int slot_idx = wt_alloc_slot_locked();
    if (slot_idx < 0) {
        pthread_mutex_unlock(&g_state_mutex);
        log_line("SCHEDULER", "Rejecting worker: worker table full.");
        close(fd);
        return;
    }

    int worker_id = g_next_worker_id++;
    sched_worker_t *w = &g_workers[slot_idx];
    w->in_use = 1;
    w->ready = 0;
    w->worker_id = worker_id;
    w->fd = fd;
    w->state = WORKER_ALIVE;
    w->total_cores = cores;
    w->free_cores = cores;
    w->total_ram_mb = ram_mb;
    w->free_ram_mb = ram_mb;
    w->total_gpu = gpu;
    w->free_gpu = gpu;
    w->running_jobs = 0;
    w->cpu_load = 0.0;
    w->missed_heartbeats = 0;
    clock_gettime(CLOCK_MONOTONIC, &w->last_heartbeat);
    pthread_mutex_unlock(&g_state_mutex);

    char reg_ack[32];
    int n = snprintf(reg_ack, sizeof reg_ack, "%d\n", worker_id);
    pthread_mutex_lock(&w->send_mutex);
    int ack_rc = send_msg(fd, MSG_WORKER_REGISTERED, reg_ack, (uint32_t)n);
    pthread_mutex_unlock(&w->send_mutex);

    if (ack_rc != 0) {
        pthread_mutex_lock(&g_state_mutex);
        w->in_use = 0;
        w->fd = -1;
        pthread_mutex_unlock(&g_state_mutex);
        close(fd);
        return;
    }

    pthread_mutex_lock(&g_state_mutex);
    w->ready = 1;
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    log_line("SCHEDULER", "Worker %d connected (ALIVE). Cores: %d, RAM: %lluMB, GPU: %d",
             worker_id, cores, (unsigned long long)ram_mb, gpu);

    for (;;) {
        uint32_t type = 0, len = 0;
        void *payload = NULL;
        int r = recv_msg(fd, &type, &payload, &len);
        if (r != 0) {
            free(payload);
            break;
        }

        switch (type) {
            case MSG_JOB_OUTPUT:
                handle_job_output_msg((const char *)payload, len);
                break;
            case MSG_JOB_RESULT:
                handle_job_result_msg(slot_idx, worker_id, (const char *)payload, len);
                break;
            case MSG_WORKER_DRAIN: {
                /* Section 9: stop matching this worker; it finishes what it has. */
                worker_state_t prev = WORKER_DEAD;
                int active = 0;
                pthread_mutex_lock(&g_state_mutex);
                sched_worker_t *dw = wt_get_slot_locked(slot_idx);
                if (dw && dw->worker_id == worker_id && dw->state != WORKER_DEAD) {
                    prev = dw->state;
                    dw->state = WORKER_DRAINING;
                    active = dw->running_jobs;
                }
                pthread_mutex_unlock(&g_state_mutex);
                if (prev != WORKER_DEAD && prev != WORKER_DRAINING) {
                    log_line("SCHEDULER", "Worker %d %s -> DRAINING (%d active job%s, no new jobs will be assigned)",
                             worker_id, osn_worker_state_name(prev), active,
                             active == 1 ? "" : "s");
                }
                break;
            }
            case MSG_HEARTBEAT: {
                double parsed_load = -1.0;
                if (payload && len > 0) {
                    char *hb = strndup((const char *)payload, len);
                    if (hb) {
                        char *endp = NULL;
                        double v = strtod(hb, &endp);
                        if (endp != hb) {
                            if (v < 0.0) v = 0.0;
                            if (v > 100.0) v = 100.0;
                            parsed_load = v;
                        }
                        free(hb);
                    }
                }

                int recovered = 0;
                char owners[64][MAX_NAME];
                int nowners = 0;

                pthread_mutex_lock(&g_state_mutex);
                sched_worker_t *wk = wt_get_slot_locked(slot_idx);
                if (wk && wk->worker_id == worker_id && wk->state != WORKER_DEAD) {
                    clock_gettime(CLOCK_MONOTONIC, &wk->last_heartbeat);
                    wk->missed_heartbeats = 0;
                    if (parsed_load >= 0.0) {
                        wk->cpu_load = parsed_load;
                    }
                    if (wk->state == WORKER_SUSPECTED) {
                        wk->state = WORKER_ALIVE;
                        recovered = 1;
                        collect_running_owners_locked(worker_id, owners, &nowners, 64);
                    }
                    if (recovered || jq_queued_count_locked() > 0) {
                        pthread_cond_signal(&g_sched_cond);
                    }
                }
                pthread_mutex_unlock(&g_state_mutex);

                if (recovered) {
                    log_line("SCHEDULER", "Worker %d SUSPECTED -> ALIVE (heartbeat received)",
                             worker_id);
                    char ev[128];
                    snprintf(ev, sizeof ev, "[Event] Worker %d recovered (ALIVE).\n", worker_id);
                    for (int i = 0; i < nowners; i++) {
                        ct_send_event(owners[i], ev);
                    }
                }
                break;
            }
            default:
                break;
        }
        free(payload);
    }

    pthread_mutex_lock(&w->send_mutex);
    if (w->fd >= 0) {
        close(w->fd);
        w->fd = -1;
    }
    pthread_mutex_unlock(&w->send_mutex);

    handle_worker_disconnect(slot_idx, worker_id);
}