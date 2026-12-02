<<<<<<< HEAD
#include "worker_table.h"
#include "job_queue.h"
#include "client_table.h"
#include "deps.h"
#include "sched_state.h"
#include "../common/log.h"
#include "../common/net.h"

#include <ctype.h>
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

static void wt_clear_cache_locked(sched_worker_t *w) {
    free(w->cached_hashes);
    w->cached_hashes = NULL;
    w->cached_count = 0;
    w->cached_cap = 0;
}

sched_worker_t *wt_get_slot_locked(int slot_idx) {
    if (slot_idx < 0 || slot_idx >= MAX_WORKERS) return NULL;
    if (!g_workers[slot_idx].in_use) return NULL;
    return &g_workers[slot_idx];
}

int wt_total_live_cores_locked(void) {
    int total = 0;
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (w->in_use && w->ready && w->state != WORKER_DEAD) {
            total += w->total_cores;
        }
    }
    return total;
}

static int wt_alloc_slot_locked(void) {
    int dead_slot = -1;
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (!g_workers[i].in_use) return i;
        if (g_workers[i].state == WORKER_DEAD && dead_slot < 0) dead_slot = i;
    }
    return dead_slot; /* reuse a DEAD slot only if table is full */
}

static int normalize_hash_hex(const char *src, char out[HASH_HEX_LEN + 1]) {
    if (!src) return -1;
    size_t i = 0;
    for (; i < HASH_HEX_LEN && src[i] != '\0'; i++) {
        unsigned char c = (unsigned char)src[i];
        if (!isxdigit(c)) return -1;
        out[i] = (char)tolower(c);
    }
    if (i != HASH_HEX_LEN || src[i] != '\0') return -1;
    out[HASH_HEX_LEN] = '\0';
    return 0;
}

int wt_worker_has_hash_locked(int slot_idx, const char *hash) {
    char norm[HASH_HEX_LEN + 1];
    if (normalize_hash_hex(hash, norm) != 0) return 0;
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (!w) return 0;
    for (size_t i = 0; i < w->cached_count; i++) {
        if (strcmp(w->cached_hashes[i], norm) == 0) return 1;
    }
    return 0;
}

int wt_worker_add_hash_locked(int slot_idx, const char *hash) {
    char norm[HASH_HEX_LEN + 1];
    if (normalize_hash_hex(hash, norm) != 0) return -1;
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (!w) return -1;
    for (size_t i = 0; i < w->cached_count; i++) {
        if (strcmp(w->cached_hashes[i], norm) == 0) return 0;
    }
    if (w->cached_count >= w->cached_cap) {
        size_t ncap = w->cached_cap ? w->cached_cap * 2 : 16;
        char (*tmp)[HASH_HEX_LEN + 1] = realloc(w->cached_hashes, ncap * sizeof *tmp);
        if (!tmp) return -1;
        w->cached_hashes = tmp;
        w->cached_cap = ncap;
    }
    memcpy(w->cached_hashes[w->cached_count], norm, HASH_HEX_LEN + 1);
    w->cached_count++;
    return 0;
}

int wt_worker_remove_hash_locked(int slot_idx, const char *hash) {
    char norm[HASH_HEX_LEN + 1];
    if (normalize_hash_hex(hash, norm) != 0) return -1;
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (!w) return -1;
    for (size_t i = 0; i < w->cached_count; i++) {
        if (strcmp(w->cached_hashes[i], norm) == 0) {
            if (i + 1 < w->cached_count) {
                memcpy(w->cached_hashes[i], w->cached_hashes[w->cached_count - 1],
                       HASH_HEX_LEN + 1);
            }
            w->cached_count--;
            return 0;
        }
    }
    return -1;
}

int wt_worker_replace_hashes_locked(int slot_idx, const char *const *hashes, size_t count) {
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (!w) return -1;
    w->cached_count = 0;
    for (size_t i = 0; i < count; i++) {
        if (hashes && hashes[i]) {
            wt_worker_add_hash_locked(slot_idx, hashes[i]);
        }
    }
    return 0;
}

/* Compute free resources on `w` visible to `for_job_id`, subtracting resources
 * reserved by other QUEUED Priority-1 jobs actively preempting on `w`. */
static void wt_effective_free_locked(const sched_worker_t *w, uint64_t for_job_id,
                                     int *out_c, uint64_t *out_r, int *out_g) {
    int c = w->free_cores;
    uint64_t r = w->free_ram_mb;
    int g = w->free_gpu;

    size_t total = jq_job_count_locked();
    for (size_t i = 0; i < total; i++) {
        const sched_job_t *p = jq_at_locked(i);
        if (!p || p->job_id == for_job_id || p->state != JOB_QUEUED) continue;
        if (p->preempt_target_worker != w->worker_id) continue;

        /* Sum victim resources still pending return on this worker for `p`. */
        int pend_c = 0, pend_g = 0;
        uint64_t pend_r = 0;
        int has_link = 0;
        for (size_t k = 0; k < total; k++) {
            const sched_job_t *v = jq_at_locked(k);
            if (!v || v->preempt_hold_for != p->job_id) continue;
            if (v->state == JOB_RUNNING && v->preempt_pending && v->worker_id == w->worker_id) {
                pend_c += v->cores;
                pend_r += v->ram_mb;
                pend_g += v->gpu;
                has_link = 1;
            } else if (v->state == JOB_QUEUED) {
                has_link = 1;
            }
        }
        if (!has_link) continue;

        int need_c = (p->cores > pend_c) ? (p->cores - pend_c) : 0;
        uint64_t need_r = (p->ram_mb > pend_r) ? (p->ram_mb - pend_r) : 0;
        int need_g = (p->gpu > pend_g) ? (p->gpu - pend_g) : 0;

        c = (c > need_c) ? (c - need_c) : 0;
        r = (r > need_r) ? (r - need_r) : 0;
        g = (g > need_g) ? (g - need_g) : 0;
    }

    if (out_c) *out_c = c;
    if (out_r) *out_r = r;
    if (out_g) *out_g = g;
}

/* Returns non-zero if `cand` is strictly preferred over `curr` per
 * Section 13 + 4D + Order of Scheduling Decisions step 4:
 *   (a) Idle (0 running jobs) over busy
 *   (b) Binary already cached over not cached (within idle/busy group)
 *   (c) Lowest CPU load (Section 4D)
 *   (d) Fewest running jobs (Section 4D)
 *   (e) Most free cores, then lowest worker_id (deterministic tiebreak) */
static int is_better_worker(const sched_worker_t *cand, const sched_worker_t *curr,
                            int cand_cached, int curr_cached) {
    int cand_idle = (cand->running_jobs == 0);
    int curr_idle = (curr->running_jobs == 0);
    if (cand_idle != curr_idle) return cand_idle;

    if (cand_cached != curr_cached) return cand_cached;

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
                               uint64_t for_job_id, const char *binary_hash,
                               char *reason, size_t rsz) {
    char norm_hash[HASH_HEX_LEN + 1];
    const char *hash_key = (normalize_hash_hex(binary_hash, norm_hash) == 0) ? norm_hash : NULL;

    int best = -1;
    int best_cached = 0;
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (!w->in_use || !w->ready || w->state != WORKER_ALIVE) continue;
        int eff_c = 0, eff_g = 0;
        uint64_t eff_r = 0;
        wt_effective_free_locked(w, for_job_id, &eff_c, &eff_r, &eff_g);
        if (eff_c < cores || eff_r < ram_mb || eff_g < gpu) {
            continue;
        }
        int w_cached = hash_key ? wt_worker_has_hash_locked(i, hash_key) : 0;
        if (best < 0 || is_better_worker(w, &g_workers[best], w_cached, best_cached)) {
            best = i;
            best_cached = w_cached;
        }
    }

    if (best >= 0 && reason && rsz > 0) {
        int runner_up = -1;
        int ru_cached = 0;
        for (int i = 0; i < MAX_WORKERS; i++) {
            if (i == best) continue;
            sched_worker_t *w = &g_workers[i];
            if (!w->in_use || !w->ready || w->state != WORKER_ALIVE) continue;
            int eff_c = 0, eff_g = 0;
            uint64_t eff_r = 0;
            wt_effective_free_locked(w, for_job_id, &eff_c, &eff_r, &eff_g);
            if (eff_c < cores || eff_r < ram_mb || eff_g < gpu) {
                continue;
            }
            int w_cached = hash_key ? wt_worker_has_hash_locked(i, hash_key) : 0;
            if (runner_up < 0 || is_better_worker(w, &g_workers[runner_up], w_cached, ru_cached)) {
                runner_up = i;
                ru_cached = w_cached;
            }
        }

        sched_worker_t *bw = &g_workers[best];
        if (runner_up >= 0) {
            sched_worker_t *ru = &g_workers[runner_up];
            if (bw->running_jobs == 0 && ru->running_jobs > 0) {
                snprintf(reason, rsz, "chosen over %d: idle vs busy", ru->worker_id);
            } else if (best_cached != ru_cached) {
                snprintf(reason, rsz,
                         "chosen over %d: binary cached vs not cached, both %s",
                         ru->worker_id, (bw->running_jobs == 0) ? "idle" : "busy");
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
                     "only qualifying worker, %sCPU %.0f%%, %d running, free %dc/%lluMB/%dg",
                     best_cached ? "binary cached, " : "",
                     bw->cpu_load, bw->running_jobs, bw->free_cores,
                     (unsigned long long)bw->free_ram_mb, bw->free_gpu);
        }
    }
    return best;
}

typedef struct {
    uint64_t job_id;
    int prio;
    uint64_t submit_seq;
    int cores;
    uint64_t ram_mb;
    int gpu;
} preempt_cand_t;

static int cmp_preempt_cand(const void *a, const void *b) {
    const preempt_cand_t *ca = (const preempt_cand_t *)a;
    const preempt_cand_t *cb = (const preempt_cand_t *)b;
    /* Lowest priority (highest prio number) first; among equals, most recently submitted first. */
    if (ca->prio != cb->prio) return (ca->prio > cb->prio) ? -1 : 1;
    if (ca->submit_seq != cb->submit_seq) return (ca->submit_seq > cb->submit_seq) ? -1 : 1;
    return 0;
}

int wt_prepare_preemption_locked(uint64_t p1_job_id, int cores, uint64_t ram_mb,
                                 int gpu, int p1_preemptible,
                                 int *out_worker_id,
                                 uint64_t *out_victim_ids,
                                 int *out_victim_prios,
                                 int *out_nvictims,
                                 int max_victims) {
    sched_job_t *p1 = jq_find_locked(p1_job_id);
    if (!p1 || p1->state != JOB_QUEUED || p1->prio != 1 || max_victims < 1) return 0;

    size_t total_jobs = jq_job_count_locked();

    /* Guard: if p1 already has kills in flight on an ALIVE worker, wait for them
     * rather than preempting additional victims. */
    for (size_t k = 0; k < total_jobs; k++) {
        const sched_job_t *j = jq_at_locked(k);
        if (!j || j->state != JOB_RUNNING || !j->preempt_pending ||
            j->preempt_hold_for != p1_job_id) {
            continue;
        }
        for (int wi = 0; wi < MAX_WORKERS; wi++) {
            const sched_worker_t *w = &g_workers[wi];
            if (w->in_use && w->ready && w->state == WORKER_ALIVE &&
                w->worker_id == j->worker_id) {
                return 0;
            }
        }
    }

    int best_slot = -1;
    int best_wid = -1;
    int best_min_prio = -1;
    int best_count = 0;
    uint64_t *best_ids = NULL;
    int *best_prios = NULL;

    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *w = &g_workers[i];
        if (!w->in_use || !w->ready || w->state != WORKER_ALIVE) continue;
        if (w->total_cores < cores || w->total_ram_mb < ram_mb || w->total_gpu < gpu) {
            continue;
        }

        int eff_c = 0, eff_g = 0;
        uint64_t eff_r = 0;
        wt_effective_free_locked(w, p1_job_id, &eff_c, &eff_r, &eff_g);

        size_t cap = 16, ncands = 0;
        preempt_cand_t *list = malloc(cap * sizeof *list);
        if (!list) continue;

        for (size_t k = 0; k < total_jobs; k++) {
            const sched_job_t *v = jq_at_locked(k);
            if (!v || v->state != JOB_RUNNING || v->worker_id != w->worker_id) continue;
            if (!v->preemptible || v->preempt_pending || v->release_pending) continue;
            if (v->prio <= 1 && p1_preemptible) continue; /* avoid equal-prio ping-pong */

            if (ncands >= cap) {
                size_t ncap = cap * 2;
                preempt_cand_t *tmp = realloc(list, ncap * sizeof *tmp);
                if (!tmp) break;
                list = tmp;
                cap = ncap;
            }
            list[ncands].job_id = v->job_id;
            list[ncands].prio = v->prio;
            list[ncands].submit_seq = v->submit_seq;
            list[ncands].cores = v->cores;
            list[ncands].ram_mb = v->ram_mb;
            list[ncands].gpu = v->gpu;
            ncands++;
        }

        if (ncands == 0) {
            free(list);
            continue;
        }

        qsort(list, ncands, sizeof *list, cmp_preempt_cand);

        int cur_c = eff_c, cur_g = eff_g;
        uint64_t cur_r = eff_r;
        int picked = 0;
        int satisfied = (cur_c >= cores && cur_r >= ram_mb && cur_g >= gpu);
        while (!satisfied && (size_t)picked < ncands && picked < max_victims) {
            cur_c += list[picked].cores;
            cur_r += list[picked].ram_mb;
            cur_g += list[picked].gpu;
            picked++;
            if (cur_c >= cores && cur_r >= ram_mb && cur_g >= gpu) {
                satisfied = 1;
            }
        }

        if (!satisfied || picked == 0) {
            free(list);
            continue;
        }

        int min_prio = list[picked - 1].prio; /* sorted DESC -> last picked is highest importance touched */
        int better = 0;
        if (best_slot < 0) better = 1;
        else if (min_prio != best_min_prio) better = (min_prio > best_min_prio);
        else if (picked != best_count) better = (picked < best_count);
        else better = (w->worker_id < best_wid);

        if (better) {
            uint64_t *nids = malloc((size_t)picked * sizeof *nids);
            int *nprios = malloc((size_t)picked * sizeof *nprios);
            if (nids && nprios) {
                for (int m = 0; m < picked; m++) {
                    nids[m] = list[m].job_id;
                    nprios[m] = list[m].prio;
                }
                free(best_ids);
                free(best_prios);
                best_ids = nids;
                best_prios = nprios;
                best_slot = i;
                best_wid = w->worker_id;
                best_min_prio = min_prio;
                best_count = picked;
            } else {
                free(nids);
                free(nprios);
            }
        }
        free(list);
    }

    if (best_slot < 0 || best_count <= 0) {
        free(best_ids);
        free(best_prios);
        return 0;
    }

    p1->preempt_target_worker = best_wid;
    for (int m = 0; m < best_count; m++) {
        sched_job_t *v = jq_find_locked(best_ids[m]);
        if (v) {
            v->preempt_pending = 1;
            v->preempt_hold_for = p1_job_id;
        }
        out_victim_ids[m] = best_ids[m];
        out_victim_prios[m] = best_prios[m];
    }
    *out_worker_id = best_wid;
    *out_nvictims = best_count;

    free(best_ids);
    free(best_prios);
    return 1;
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

static int send_kill_internal(int worker_id, uint64_t job_id, int reason_preempt) {
    int slot = -1;
    pthread_mutex_lock(&g_state_mutex);
    for (int i = 0; i < MAX_WORKERS; i++)
        if (g_workers[i].in_use && g_workers[i].worker_id == worker_id) { slot = i; break; }
    pthread_mutex_unlock(&g_state_mutex);
    if (slot < 0) return -1;

    char msg[48];
    int n = snprintf(msg, sizeof msg, "%llu%s\n",
                     (unsigned long long)job_id,
                     reason_preempt ? " PREEMPT" : "");

    sched_worker_t *w = &g_workers[slot];
    int rc = -1;
    pthread_mutex_lock(&w->send_mutex);
    if (w->in_use && w->worker_id == worker_id && w->fd >= 0) {
        rc = send_msg(w->fd, MSG_KILL_JOB, msg, (uint32_t)n);
    }
    pthread_mutex_unlock(&w->send_mutex);
    return rc;
}

int wt_send_kill(int worker_id, uint64_t job_id) {
    return send_kill_internal(worker_id, job_id, 0);
}

int wt_send_preempt(int worker_id, uint64_t job_id) {
    return send_kill_internal(worker_id, job_id, 1);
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
    int preempted_by_worker = (strcmp(outcome_str, "PREEMPTED") == 0);

    char owner[MAX_NAME] = "";
    int valid_transition = 0;
    int preempt_requeued = 0;
    int cancel_confirmed = 0;
    int freed_cores = 0;
    unsigned long long freed_ram = 0;
    uint64_t preempt_holder_id = 0;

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
            job->preempt_pending = 0;
            job->preempt_hold_for = 0;
            freed_cores = job->cores;
            freed_ram = (unsigned long long)job->ram_mb;
            cancel_confirmed = 1;
        } else if (job->state == JOB_RUNNING && job->worker_id == worker_id) {
            release_job_resources_locked(w, job);
            job->preempt_pending = 0;
            if (preempted_by_worker) {
                /* Section 10: preemption is NOT a failure/attempt; preserve attempt
                 * and hold victim until its Priority-1 holder starts or disappears. */
                preempt_holder_id = job->preempt_hold_for;
                sched_job_t *holder = preempt_holder_id ? jq_find_locked(preempt_holder_id) : NULL;
                if (!holder || holder->state != JOB_QUEUED) {
                    job->preempt_hold_for = 0;
                }
                jq_requeue_locked(job->job_id);
                preempt_requeued = 1;
            } else {
                job->preempt_hold_for = 0;
                if (cancelled_by_worker) new_state = JOB_CANCELLED;
                job->state = new_state;
                snprintf(job->diagnosis, sizeof job->diagnosis, "%s", diag);
                valid_transition = 1;
            }
        }
    }
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    if (cancel_confirmed) {
        log_line("SCHEDULER", "Job %llu kill confirmed by Worker %d (%s); freed %d cores, %lluMB",
                 jid, worker_id, *diag ? diag : outcome_str, freed_cores, freed_ram);
    } else if (preempt_requeued) {
        log_line("SCHEDULER", "Job %llu RUNNING -> QUEUED (preempted on Worker %d for Job %llu)",
                 jid, worker_id, (unsigned long long)preempt_holder_id);
        char ev[256];
        snprintf(ev, sizeof ev,
                 "[Event] Job %llu preempted on Worker %d and moved back to QUEUED.\n",
                 jid, worker_id);
        ct_send_event(owner, ev);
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
     * Called after the COMPLETED/FAILED event, so the owner sees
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

static void handle_cache_inventory_msg(int slot_idx, int worker_id,
                                       const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return;

    char *save = NULL;
    char *line1 = strtok_r(buf, "\r\n", &save);
    if (!line1) {
        free(buf);
        return;
    }
    char *endp = NULL;
    long expected = strtol(line1, &endp, 10);
    while (endp && (*endp == ' ' || *endp == '\t')) endp++;
    if (expected < 0 || !endp || *endp != '\0') {
        free(buf);
        return;
    }

    size_t cap = (expected > 0 && expected < 4096) ? (size_t)expected : 16;
    char **hashes = malloc(cap * sizeof *hashes);
    if (!hashes) {
        free(buf);
        return;
    }
    size_t nhashes = 0;

    for (char *ln = strtok_r(NULL, "\r\n", &save); ln; ln = strtok_r(NULL, "\r\n", &save)) {
        while (*ln == ' ' || *ln == '\t') ln++;
        char *e = ln + strlen(ln);
        while (e > ln && (e[-1] == ' ' || e[-1] == '\t')) *--e = '\0';
        if (*ln == '\0') continue;

        char norm[HASH_HEX_LEN + 1];
        if (normalize_hash_hex(ln, norm) != 0) continue;

        if (nhashes >= cap) {
            size_t ncap = cap * 2;
            char **tmp = realloc(hashes, ncap * sizeof *tmp);
            if (!tmp) break;
            hashes = tmp;
            cap = ncap;
        }
        hashes[nhashes++] = ln; /* buf stays alive until unlock */
    }

    int updated = 0;
    pthread_mutex_lock(&g_state_mutex);
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (w && w->worker_id == worker_id && w->state != WORKER_DEAD) {
        wt_worker_replace_hashes_locked(slot_idx, (const char *const *)hashes, nhashes);
        updated = 1;
        if (jq_queued_count_locked() > 0) {
            pthread_cond_signal(&g_sched_cond);
        }
    }
    pthread_mutex_unlock(&g_state_mutex);

    if (updated) {
        log_line("SCHEDULER", "Worker %d cache inventory synced (%zu binary hash%s)",
                 worker_id, nhashes, nhashes == 1 ? "" : "es");
    }

    free(hashes);
    free(buf);
}

static void handle_cache_miss_msg(int slot_idx, int worker_id,
                                  const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return;
    buf[strcspn(buf, "\r\n")] = '\0';

    unsigned long long jid = 0;
    char htok[128] = "";
    if (sscanf(buf, "%llu %127s", &jid, htok) < 2) {
        free(buf);
        return;
    }
    free(buf);

    char norm[HASH_HEX_LEN + 1];
    if (normalize_hash_hex(htok, norm) != 0) return;

    int requeued = 0;
    int cancel_freed = 0;
    char owner[MAX_NAME] = "";

    pthread_mutex_lock(&g_state_mutex);
    sched_worker_t *w = wt_get_slot_locked(slot_idx);
    if (w && w->worker_id == worker_id && w->state != WORKER_DEAD) {
        wt_worker_remove_hash_locked(slot_idx, norm);
    } else {
        w = NULL;
    }

    sched_job_t *job = (jid > 0) ? jq_find_locked((uint64_t)jid) : NULL;
    if (job && job->worker_id == worker_id) {
        if (job->state == JOB_CANCELLED && job->release_pending) {
            release_job_resources_locked(w, job);
            job->release_pending = 0;
            job->preempt_pending = 0;
            cancel_freed = 1;
        } else if (job->state == JOB_RUNNING) {
            release_job_resources_locked(w, job);
            job->preempt_pending = 0;
            /* Section 13: missing cache triggers full resend, NOT a failed attempt. */
            jq_requeue_locked(job->job_id);
            snprintf(owner, sizeof owner, "%s", job->username);
            requeued = 1;
        }
    }
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    if (requeued) {
        log_line("SCHEDULER",
                 "Job %llu cache miss (sha256 %.8s...) on Worker %d -> dropped hash, moved back to QUEUED",
                 jid, norm, worker_id);
        char ev[160];
        snprintf(ev, sizeof ev, "[Event] Job %llu moved back to QUEUED (cached binary missing on Worker %d, re-sending).\n",
                 jid, worker_id);
        ct_send_event(owner, ev);
    } else if (cancel_freed) {
        log_line("SCHEDULER",
                 "Job %llu cache miss on Worker %d while cancelled -> resources freed",
                 jid, worker_id);
    } else {
        log_line("SCHEDULER",
                 "Worker %d reported missing cached file (sha256 %.8s...)",
                 worker_id, norm);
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
    wt_clear_cache_locked(w);

    *out_rescued = NULL;
    *out_nrescued = 0;
    *out_nowners = 0;
    int cap = 0;

    for (uint64_t jid = 1; ; jid++) {
        sched_job_t *job = jq_find_locked(jid);
        if (!job) break;
        /* If a QUEUED Priority-1 job targeted this dead worker for preemption,
         * release its holds so it and its victims can schedule elsewhere. */
        if (job->state == JOB_QUEUED && job->preempt_target_worker == w->worker_id) {
            jq_release_preemption_hold_locked(job->job_id);
        }
        /* 5C: a cancelled job whose kill was never confirmed -- the worker is
         * gone, so there is nothing left to release. */
        if (job->state == JOB_CANCELLED && job->release_pending &&
            job->worker_id == w->worker_id) {
            job->release_pending = 0;
            job->preempt_pending = 0;
        }
        if (job->state != JOB_RUNNING || job->worker_id != w->worker_id) continue;

        job->preempt_pending = 0;
        job->preempt_hold_for = 0;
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

    /* Section 8: a job that just went FAILED_PERMANENT breaks everything waiting on it. */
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
            wt_clear_cache_locked(w);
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
    wt_clear_cache_locked(w);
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
            case MSG_CACHE_INVENTORY:
                handle_cache_inventory_msg(slot_idx, worker_id, (const char *)payload, len);
                break;
            case MSG_CACHE_MISS:
                handle_cache_miss_msg(slot_idx, worker_id, (const char *)payload, len);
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
                    /* Release holds for any P1 job that targeted this draining worker. */
                    size_t tot = jq_job_count_locked();
                    for (size_t k = 0; k < tot; k++) {
                        sched_job_t *pj = jq_at_locked(k);
                        if (pj && pj->state == JOB_QUEUED &&
                            pj->preempt_target_worker == worker_id) {
                            jq_release_preemption_hold_locked(pj->job_id);
                        }
                    }
                    pthread_cond_signal(&g_sched_cond);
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
=======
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
>>>>>>> 9825a4baa288f8536ce599bb0e51cab15e860ed6
}