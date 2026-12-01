#include "cron.h"
#include "client_table.h"
#include "sched_state.h"
#include "../common/log.h"

#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

typedef struct {
    uint64_t tid;
    int every_sec;
    int cancelled;
    uint64_t runs;              /* copies actually injected so far */
    struct timespec next_due;   /* CLOCK_MONOTONIC */

    /* what each copy is submitted with */
    int cores;
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int gpu;
    int transfer;
    int group_id;
    int preemptible;
    char username[MAX_NAME];
    char src_path[PATH_MAX];
    char cmd[MAX_CMD];
} cron_tmpl_t;

static pthread_mutex_t g_cron_mutex = PTHREAD_MUTEX_INITIALIZER;
static cron_tmpl_t *g_tmpl = NULL;
static size_t g_ntmpl = 0, g_cap = 0;
static uint64_t g_next_tid = 1;

/* Serialises cron_tick() so two callers can't both inject the same run. */
static pthread_mutex_t g_tick_mutex = PTHREAD_MUTEX_INITIALIZER;

static void now_mono(struct timespec *ts) { clock_gettime(CLOCK_MONOTONIC, ts); }

static int ts_ge(const struct timespec *a, const struct timespec *b) {
    return a->tv_sec > b->tv_sec || (a->tv_sec == b->tv_sec && a->tv_nsec >= b->tv_nsec);
}

int cron_register(const submit_spec_t *sp, int every_sec,
                  uint64_t *out_tid, char *err, size_t err_sz) {
    if (every_sec < 1) {
        snprintf(err, err_sz, "-every needs a positive number of seconds.");
        return -1;
    }
    if (sp->depends_on && *sp->depends_on) {
        snprintf(err, err_sz, "-every can't be combined with -depends-on.");
        return -1;
    }

    pthread_mutex_lock(&g_cron_mutex);
    if (g_ntmpl >= g_cap) {
        size_t nc = g_cap ? g_cap * 2 : 8;
        cron_tmpl_t *t = realloc(g_tmpl, nc * sizeof *t);
        if (!t) {
            pthread_mutex_unlock(&g_cron_mutex);
            snprintf(err, err_sz, "Out of memory.");
            return -1;
        }
        g_tmpl = t;
        g_cap = nc;
    }
    cron_tmpl_t *c = &g_tmpl[g_ntmpl++];
    memset(c, 0, sizeof *c);
    c->tid = g_next_tid++;
    c->every_sec = every_sec;
    c->cores = sp->cores;
    c->ram_mb = sp->ram_mb;
    c->time_sec = sp->time_sec;
    c->prio = sp->prio;
    c->gpu = sp->gpu;
    c->transfer = sp->transfer;
    c->group_id = sp->group_id;
    c->preemptible = sp->preemptible;
    snprintf(c->username, sizeof c->username, "%s", sp->username ? sp->username : "unknown");
    snprintf(c->src_path, sizeof c->src_path, "%s", sp->src_path ? sp->src_path : "");
    snprintf(c->cmd, sizeof c->cmd, "%s", sp->cmd ? sp->cmd : "");
    now_mono(&c->next_due);                  /* first copy: immediately */
    uint64_t tid = c->tid;
    pthread_mutex_unlock(&g_cron_mutex);

    *out_tid = tid;
    log_line("SCHEDULER", "Cron %llu registered by %s: every %ds, '%s'",
             (unsigned long long)tid, sp->username ? sp->username : "?", every_sec,
             sp->cmd ? sp->cmd : "");
    return 0;
}

typedef struct {
    uint64_t tid;
    uint64_t run;               /* run number if injected */
    submit_spec_t spec;
    char username[MAX_NAME];
    char src_path[PATH_MAX];
    char cmd[MAX_CMD];
} due_t;

void cron_tick(void) {
    pthread_mutex_lock(&g_tick_mutex);

    /* 1. Under the cron lock: find due templates, copy what we need, and move
     *    their next_due forward BEFORE submitting (no double injection). */
    due_t *due = NULL;
    size_t ndue = 0, cap = 0;
    struct timespec now;
    now_mono(&now);

    pthread_mutex_lock(&g_cron_mutex);
    for (size_t i = 0; i < g_ntmpl; i++) {
        cron_tmpl_t *c = &g_tmpl[i];
        if (c->cancelled || !ts_ge(&now, &c->next_due)) continue;

        if (ndue >= cap) {
            size_t nc = cap ? cap * 2 : 8;
            due_t *t = realloc(due, nc * sizeof *t);
            if (!t) break;                       /* try again next tick */
            due = t;
            cap = nc;
        }
        due_t *d = &due[ndue++];
        memset(d, 0, sizeof *d);
        d->tid = c->tid;
        snprintf(d->username, sizeof d->username, "%s", c->username);
        snprintf(d->src_path, sizeof d->src_path, "%s", c->src_path);
        snprintf(d->cmd, sizeof d->cmd, "%s", c->cmd);
        d->spec.cores = c->cores;
        d->spec.ram_mb = c->ram_mb;
        d->spec.time_sec = c->time_sec;
        d->spec.prio = c->prio;
        d->spec.gpu = c->gpu;
        d->spec.transfer = c->transfer;
        d->spec.group_id = c->group_id;
        d->spec.preemptible = c->preemptible;

        /* Next run: one interval later. If we fell far behind (e.g. a long
         * stall), don't fire a burst of catch-up copies -- resume from now. */
        c->next_due.tv_sec += c->every_sec;
        if (ts_ge(&now, &c->next_due)) {
            c->next_due = now;
            c->next_due.tv_sec += c->every_sec;
        }
    }
    pthread_mutex_unlock(&g_cron_mutex);

    /* 2. Submit outside the cron lock (jq_submit_ex takes g_state_mutex). */
    for (size_t i = 0; i < ndue; i++) {
        due_t *d = &due[i];
        d->spec.username = d->username;
        d->spec.src_path = d->src_path;
        d->spec.cmd = d->cmd;

        uint64_t job_id = 0;
        job_state_t st = JOB_QUEUED;
        char info[256];
        submit_result_t r = jq_submit_ex(&d->spec, &job_id, &st, info, sizeof info);

        if (r != SUBMIT_OK) {
            /* Queue full: skip this run (it isn't counted), try next interval. */
            log_line("SCHEDULER", "Cron %llu: run skipped (%s), next try in its next interval",
                     (unsigned long long)d->tid,
                     r == SUBMIT_QUEUE_FULL ? "QUEUE_FULL" : (info[0] ? info : "rejected"));
            continue;
        }

        uint64_t run = 0;
        pthread_mutex_lock(&g_cron_mutex);
        for (size_t k = 0; k < g_ntmpl; k++) {
            if (g_tmpl[k].tid == d->tid) { run = ++g_tmpl[k].runs; break; }
        }
        pthread_mutex_unlock(&g_cron_mutex);

        log_line("SCHEDULER", "Cron %llu injected Job %llu (run #%llu, user %s)",
                 (unsigned long long)d->tid, (unsigned long long)job_id,
                 (unsigned long long)run, d->username);
        char ev[160];
        snprintf(ev, sizeof ev, "[Event] Cron %llu injected Job %llu (run #%llu).\n",
                 (unsigned long long)d->tid, (unsigned long long)job_id,
                 (unsigned long long)run);
        ct_send_event(d->username, ev);
    }
    if (ndue > 0) sched_wakeup();

    free(due);
    pthread_mutex_unlock(&g_tick_mutex);
}

int cron_format_list(char **out, uint32_t *out_len) {
    pthread_mutex_lock(&g_cron_mutex);
    size_t cap = 64 + g_ntmpl * (MAX_CMD + MAX_NAME + 96);
    char *buf = malloc(cap);
    if (!buf) {
        pthread_mutex_unlock(&g_cron_mutex);
        return -1;
    }
    size_t off = 0;
    buf[0] = '\0';
    for (size_t i = 0; i < g_ntmpl; i++) {
        const cron_tmpl_t *c = &g_tmpl[i];
        int w = snprintf(buf + off, cap - off, "%llu %d %llu %s %s %s\n",
                         (unsigned long long)c->tid, c->every_sec,
                         (unsigned long long)c->runs, c->username,
                         c->cancelled ? "CANCELLED" : "ACTIVE", c->cmd);
        if (w > 0 && (size_t)w < cap - off) off += (size_t)w;
    }
    pthread_mutex_unlock(&g_cron_mutex);
    *out = buf;
    *out_len = (uint32_t)off;
    return 0;
}

int cron_cancel(uint64_t tid, const char *by_user, char *msg, size_t msg_sz) {
    int found = 0, already = 0;
    uint64_t runs = 0;
    pthread_mutex_lock(&g_cron_mutex);
    for (size_t i = 0; i < g_ntmpl; i++) {
        if (g_tmpl[i].tid != tid) continue;
        found = 1;
        if (g_tmpl[i].cancelled) already = 1;
        else g_tmpl[i].cancelled = 1;
        runs = g_tmpl[i].runs;
        break;
    }
    pthread_mutex_unlock(&g_cron_mutex);

    if (!found) {
        snprintf(msg, msg_sz, "Cron template %llu does not exist.", (unsigned long long)tid);
        return -1;
    }
    if (already) {
        snprintf(msg, msg_sz, "Cron template %llu is already cancelled.", (unsigned long long)tid);
        return -1;
    }
    log_line("SCHEDULER", "Cron %llu cancelled by %s after %llu run%s (existing copies left alone)",
             (unsigned long long)tid, by_user, (unsigned long long)runs, runs == 1 ? "" : "s");
    snprintf(msg, msg_sz,
             "Cron %llu cancelled after %llu run%s. Copies already queued or running are left alone.",
             (unsigned long long)tid, (unsigned long long)runs, runs == 1 ? "" : "s");
    return 0;
}