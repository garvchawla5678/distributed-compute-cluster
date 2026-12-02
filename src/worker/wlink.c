#include "wlink.h"
#include "../common/log.h"
#include "../common/net.h"
#include "../common/protocol.h"

#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

static pthread_mutex_t g_send_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_fd = -1;

typedef struct {
    int active;
    int64_t job_id;
    pid_t pid;
    uint64_t ram_limit_mb;
    uint64_t rss_kb;
    uint64_t peak_kb;
    double cpu_sec;
    unsigned long faults;
    wjob_kill_reason_t kill_reason;
    long long term_at_ms;   // Section 14: when SIGTERM was sent for a migrate (0 = not yet) 
} wjob_t;

static long long mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int signal_job_locked(wjob_t *j) {
    int sig = (j->kill_reason == WJOB_KILL_MIGRATE) ? SIGTERM : SIGKILL;
    kill(-j->pid, sig);
    kill(j->pid, sig);
    if (sig == SIGTERM && !j->term_at_ms) j->term_at_ms = mono_ms();
    return sig;
}

static pthread_mutex_t g_jobs_lock = PTHREAD_MUTEX_INITIALIZER;
static wjob_t g_jobs[MAX_WORKER_JOBS];

void wlink_init(void) {
    pthread_mutex_lock(&g_jobs_lock);
    memset(g_jobs, 0, sizeof g_jobs);
    pthread_mutex_unlock(&g_jobs_lock);
    pthread_mutex_lock(&g_send_lock);
    g_fd = -1;
    pthread_mutex_unlock(&g_send_lock);
}

void wlink_set_fd(int fd) {
    pthread_mutex_lock(&g_send_lock);
    g_fd = fd;
    pthread_mutex_unlock(&g_send_lock);
}

int wlink_send(uint32_t type, const void *payload, uint32_t len) {
    pthread_mutex_lock(&g_send_lock);
    int fd = g_fd;
    int rc = (fd >= 0) ? send_msg(fd, type, payload, len) : -1;
    pthread_mutex_unlock(&g_send_lock);
    return rc;
}

// Find the slot holding job_id (caller holds g_jobs_lock). -1 if absent.
static int find_slot_locked(int64_t job_id) {
    for (int i = 0; i < MAX_WORKER_JOBS; i++)
        if (g_jobs[i].active && g_jobs[i].job_id == job_id) return i;
    return -1;
}

static int alloc_slot_locked(void) {
    for (int i = 0; i < MAX_WORKER_JOBS; i++) {
        if (!g_jobs[i].active) return i;
    }
    return -1;
}

void wlink_job_prepare(int64_t job_id, uint64_t ram_limit_mb) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    if (slot < 0) slot = alloc_slot_locked();
    if (slot >= 0) {
        wjob_t *j = &g_jobs[slot];
        memset(j, 0, sizeof *j);
        j->active = 1;
        j->job_id = job_id;
        j->pid = 0;
        j->ram_limit_mb = ram_limit_mb;
        j->kill_reason = WJOB_KILL_NONE;
    }
    pthread_mutex_unlock(&g_jobs_lock);
}

void wlink_job_start(int64_t job_id, pid_t pid, uint64_t ram_limit_mb) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    if (slot >= 0) {
        wjob_t *j = &g_jobs[slot];
        j->pid = pid;
        j->ram_limit_mb = ram_limit_mb;
        if (j->kill_reason != WJOB_KILL_NONE && pid > 0) {
            // Kill arrived right during fork(): act on it now (migrate = SIGTERM, jobrun enforces the grace).
            int sig = signal_job_locked(j);
            log_line("WORKER", "Job %lld sent %s (kill arrived during fork).", (long long)job_id, sig == SIGTERM ? "SIGTERM" : "SIGKILL");
        }
    } else {
        slot = alloc_slot_locked();
        if (slot >= 0) {
            wjob_t *j = &g_jobs[slot];
            memset(j, 0, sizeof *j);
            j->active = 1;
            j->job_id = job_id;
            j->pid = pid;
            j->ram_limit_mb = ram_limit_mb;
            j->kill_reason = WJOB_KILL_NONE;
        }
    }
    pthread_mutex_unlock(&g_jobs_lock);
}

void wlink_job_update(int64_t job_id, uint64_t rss_kb, double cpu_sec, unsigned long faults) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    if (slot >= 0) {
        wjob_t *j = &g_jobs[slot];
        j->rss_kb = rss_kb;
        if (rss_kb > j->peak_kb) j->peak_kb = rss_kb;
        j->cpu_sec = cpu_sec;
        j->faults = faults;
    }
    pthread_mutex_unlock(&g_jobs_lock);
}

uint64_t wlink_job_peak(int64_t job_id) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    uint64_t peak = (slot >= 0) ? g_jobs[slot].peak_kb : 0;
    pthread_mutex_unlock(&g_jobs_lock);
    return peak;
}

void wlink_job_end(int64_t job_id) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    if (slot >= 0) g_jobs[slot].active = 0;
    pthread_mutex_unlock(&g_jobs_lock);
}

int wlink_job_request_kill(int64_t job_id, wjob_kill_reason_t reason) {
    if (reason == WJOB_KILL_NONE) reason = WJOB_KILL_CANCEL;
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    int rc = 0;
    if (slot >= 0) {
        if (g_jobs[slot].kill_reason == WJOB_KILL_NONE || g_jobs[slot].kill_reason == WJOB_KILL_MIGRATE) {
            g_jobs[slot].kill_reason = reason;
        }
        if (g_jobs[slot].pid > 0) {
            signal_job_locked(&g_jobs[slot]);
            rc = 1;
        } else {
            rc = 2; 
        }
    }
    pthread_mutex_unlock(&g_jobs_lock);
    return rc;
}

void wlink_job_flush_telemetry(int64_t job_id) {
    char buf[160];
    int n = 0;
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    if (slot >= 0 && g_jobs[slot].pid > 0)     /* "<load> <n>\n<id> <rss> <peak> <cpu_ms> <faults>\n"; load -1 = n/a */
        n = snprintf(buf, sizeof buf, "-1 1\n%lld %llu %llu %ld %lu\n", (long long)job_id, (unsigned long long)g_jobs[slot].rss_kb, (unsigned long long)g_jobs[slot].peak_kb, (long)(g_jobs[slot].cpu_sec * 1000.0), g_jobs[slot].faults);
    pthread_mutex_unlock(&g_jobs_lock);
    if (n > 0) wlink_send(MSG_HEARTBEAT, buf, (uint32_t)n);
}

long long wlink_job_migrate_age_ms(int64_t job_id) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    long long age = (slot >= 0 && g_jobs[slot].kill_reason == WJOB_KILL_MIGRATE && g_jobs[slot].term_at_ms) ? mono_ms() - g_jobs[slot].term_at_ms : -1;
    pthread_mutex_unlock(&g_jobs_lock);
    return age;
}

wjob_kill_reason_t wlink_job_kill_reason(int64_t job_id) {
    pthread_mutex_lock(&g_jobs_lock);
    int slot = find_slot_locked(job_id);
    wjob_kill_reason_t reason = (slot >= 0) ? g_jobs[slot].kill_reason : WJOB_KILL_NONE;
    pthread_mutex_unlock(&g_jobs_lock);
    return reason;
}

int wlink_jobs_snapshot(wjob_snap_t out[], int max) {
    int n = 0;
    pthread_mutex_lock(&g_jobs_lock);
    for (int i = 0; i < MAX_WORKER_JOBS && n < max; i++) {
        if (!g_jobs[i].active || g_jobs[i].pid <= 0) continue;
        out[n].job_id  = g_jobs[i].job_id;
        out[n].rss_kb  = g_jobs[i].rss_kb;
        out[n].peak_kb = g_jobs[i].peak_kb;
        out[n].cpu_sec = g_jobs[i].cpu_sec;
        out[n].faults  = g_jobs[i].faults;
        n++;
    }
    pthread_mutex_unlock(&g_jobs_lock);
    return n;
}

static int g_accepted = 0;

void wlink_job_accepted(int delta) {
    pthread_mutex_lock(&g_jobs_lock);
    g_accepted += delta;
    pthread_mutex_unlock(&g_jobs_lock);
}

int wlink_running_count(void) {
    pthread_mutex_lock(&g_jobs_lock);
    int n = g_accepted;
    pthread_mutex_unlock(&g_jobs_lock);
    return n;
}

void wlink_kill_all(void) {
    int64_t killed_ids[MAX_WORKER_JOBS];
    int nkilled = 0;

    pthread_mutex_lock(&g_jobs_lock);
    for (int i = 0; i < MAX_WORKER_JOBS; i++) {
        if (g_jobs[i].active) {
            if (g_jobs[i].kill_reason == WJOB_KILL_NONE)
                g_jobs[i].kill_reason = WJOB_KILL_CANCEL;
            if (g_jobs[i].pid > 0) {
                kill(-g_jobs[i].pid, SIGKILL);
                kill(g_jobs[i].pid, SIGKILL);
                killed_ids[nkilled++] = g_jobs[i].job_id;
            }
        }
    }
    pthread_mutex_unlock(&g_jobs_lock);

    for (int i = 0; i < nkilled; i++) {
        log_line("WORKER", "Job %lld killed with SIGKILL (scheduler connection lost).", (long long)killed_ids[i]);
    }
}
