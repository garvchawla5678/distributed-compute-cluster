#include "deps.h"
#include "job_queue.h"
#include "client_table.h"
#include "sched_state.h"
#include "../common/log.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
    uint64_t job_id;
    int queued;                 /* 1 = WAITING -> QUEUED, 0 = WAITING -> CANCELLED */
    uint64_t bad_id;            /* the dependency that broke it */
    job_state_t bad_state;
    char owner[MAX_NAME];
} dep_event_t;

/* One resolver at a time, so events from two callers never interleave. */
static pthread_mutex_t g_deps_mutex = PTHREAD_MUTEX_INITIALIZER;

void deps_resolve(void) {
    dep_event_t *ev = NULL;
    size_t n = 0, cap = 0;

    pthread_mutex_lock(&g_deps_mutex);
    pthread_mutex_lock(&g_state_mutex);

    /* Dependencies always point at OLDER job ids, so one ascending pass already
     * cascades (a cancelled job is seen as broken by its children later in the
     * same pass). The outer loop is just belt-and-braces. */
    int changed;
    do {
        changed = 0;
        size_t count = jq_job_count_locked();
        for (uint64_t id = 1; id <= count; id++) {
            sched_job_t *job = jq_find_locked(id);
            if (!job || job->state != JOB_WAITING) continue;

            uint64_t bad = 0;
            int v = jq_dep_verdict_locked(job, &bad);
            if (v == 0) continue;

            if (n >= cap) {
                size_t nc = cap ? cap * 2 : 16;
                dep_event_t *t = realloc(ev, nc * sizeof *ev);
                if (!t) goto out;             /* retry on the next tick */
                ev = t;
                cap = nc;
            }
            dep_event_t *e = &ev[n++];
            memset(e, 0, sizeof *e);
            e->job_id = id;
            snprintf(e->owner, sizeof e->owner, "%s", job->username);

            if (v > 0) {
                jq_requeue_locked(id);        /* -> QUEUED, never dropped even if full */
                e->queued = 1;
            } else {
                const sched_job_t *bj = jq_find_locked(bad);
                e->bad_id = bad;
                e->bad_state = bj ? bj->state : JOB_FAILED;
                job->state = JOB_CANCELLED;
                snprintf(job->diagnosis, sizeof job->diagnosis, "dependency Job %llu %s",
                         (unsigned long long)bad, osn_job_state_name(e->bad_state));
            }
            changed = 1;
        }
    } while (changed);

out:
    if (n > 0) pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    for (size_t i = 0; i < n; i++) {
        char line[256];
        unsigned long long jid = (unsigned long long)ev[i].job_id;
        if (ev[i].queued) {
            log_line("SCHEDULER", "Job %llu WAITING -> QUEUED (dependencies satisfied)", jid);
            snprintf(line, sizeof line,
                     "[Event] Job %llu moved from WAITING to QUEUED (dependency satisfied).\n", jid);
        } else {
            const char *bs = osn_job_state_name(ev[i].bad_state);
            log_line("SCHEDULER", "Job %llu WAITING -> CANCELLED (dependency Job %llu %s)",
                     jid, (unsigned long long)ev[i].bad_id, bs);
            snprintf(line, sizeof line,
                     "[Event] Job %llu WAITING -> CANCELLED (dependency Job %llu %s).\n",
                     jid, (unsigned long long)ev[i].bad_id, bs);
        }
        ct_send_event(ev[i].owner, line);
        if (!ev[i].queued) ct_finish_log_followers(ev[i].job_id);
    }
    pthread_mutex_unlock(&g_deps_mutex);
    free(ev);
}