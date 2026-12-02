#include "client_table.h"
#include "job_queue.h"
#include "worker_table.h"
#include "deps.h"
#include "cron.h"
#include "sched_state.h"
#include "../common/log.h"
#include "../common/net.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

typedef struct {
    int in_use;
    int client_id;
    int fd;
    char username[MAX_NAME];
    uint64_t following_job_id;
    pthread_mutex_t send_mutex;
} sched_client_t;

static sched_client_t g_clients[MAX_CLIENTS];
static pthread_mutex_t g_clients_mutex = PTHREAD_MUTEX_INITIALIZER;
static int g_next_client_id = 1;

void ct_init(void) {
    pthread_mutex_lock(&g_clients_mutex);
    memset(g_clients, 0, sizeof g_clients);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        g_clients[i].fd = -1;
        pthread_mutex_init(&g_clients[i].send_mutex, NULL);
    }
    g_next_client_id = 1;
    pthread_mutex_unlock(&g_clients_mutex);
}

static int send_to_slot(int slot, int client_id, uint32_t type, const void *payload, uint32_t len) {
    if (slot < 0 || slot >= MAX_CLIENTS) return -1;
    sched_client_t *c = &g_clients[slot];
    pthread_mutex_lock(&c->send_mutex);
    int rc = -1;
    if (c->in_use && c->client_id == client_id && c->fd >= 0) {
        rc = send_msg(c->fd, type, payload, len);
    }
    pthread_mutex_unlock(&c->send_mutex);
    return rc;
}

void ct_send_event(const char *username, const char *event_line) {
    if (!username || !event_line) return;
    int slots[MAX_CLIENTS];
    int cids[MAX_CLIENTS];
    int count = 0;

    pthread_mutex_lock(&g_clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].in_use && strcmp(g_clients[i].username, username) == 0) {
            slots[count] = i;
            cids[count] = g_clients[i].client_id;
            count++;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);

    uint32_t len = (uint32_t)strlen(event_line);
    for (int i = 0; i < count; i++) {
        send_to_slot(slots[i], cids[i], MSG_EVENT, event_line, len);
    }
}

void ct_append_and_forward(uint64_t job_id, const char *payload, uint32_t len) {
    if (!payload || len == 0) return;
    const char *nl = memchr(payload, '\n', len);
    if (!nl) return;
    const char *data = nl + 1;
    size_t dlen = len - (size_t)(data - payload);
    if (dlen == 0) return;

    int slots[MAX_CLIENTS];
    int cids[MAX_CLIENTS];
    int count = 0;

    /* Lock order everywhere: g_state_mutex -> g_clients_mutex -> client send_mutex. */
    pthread_mutex_lock(&g_state_mutex);
    jq_append_log_locked(job_id, data, dlen);
    pthread_mutex_lock(&g_clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].in_use && g_clients[i].following_job_id == job_id) {
            slots[count] = i;
            cids[count] = g_clients[i].client_id;
            count++;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);
    pthread_mutex_unlock(&g_state_mutex);

    for (int i = 0; i < count; i++) {
        send_to_slot(slots[i], cids[i], MSG_LOGS_CHUNK, payload, len);
    }
}

void ct_finish_log_followers(uint64_t job_id) {
    int slots[MAX_CLIENTS];
    int cids[MAX_CLIENTS];
    int count = 0;

    job_state_t st = JOB_COMPLETED;
    jq_get_status(job_id, &st, NULL, NULL, 0);
    char endmsg[64];
    int elen = snprintf(endmsg, sizeof endmsg, "%llu %s\n",
                        (unsigned long long)job_id, osn_job_state_name(st));

    pthread_mutex_lock(&g_clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].in_use && g_clients[i].following_job_id == job_id) {
            g_clients[i].following_job_id = 0;
            slots[count] = i;
            cids[count] = g_clients[i].client_id;
            count++;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);

    for (int i = 0; i < count; i++) {
        send_to_slot(slots[i], cids[i], MSG_LOGS_END, endmsg, (uint32_t)elen);
    }
}

/* Section 8 (and later 10/12): optional "key=value" fields after the six
 * Milestone-1 numbers on the header line:
 *   deps=1,2,g3   group=<id>   preempt=1   every=<sec>
 * Unknown keys are rejected so typos don't silently do nothing. */
static int parse_submit_extras(const char *rest, char *deps, size_t deps_sz,
                               int *group, int *preempt, int *every,
                               char *err, size_t err_sz) {
    deps[0] = '\0';
    *group = 0;
    *preempt = 0;
    *every = 0;
    char tmp[512];
    snprintf(tmp, sizeof tmp, "%s", rest ? rest : "");
    char *save = NULL;
    for (char *t = strtok_r(tmp, " \t", &save); t; t = strtok_r(NULL, " \t", &save)) {
        char *eq = strchr(t, '=');
        if (!eq) { snprintf(err, err_sz, "Malformed submit field '%s'.", t); return -1; }
        *eq = '\0';
        const char *k = t, *v = eq + 1;
        if (!strcmp(k, "deps")) {
            if (!*v || strlen(v) >= deps_sz) { snprintf(err, err_sz, "Bad -depends-on value."); return -1; }
            snprintf(deps, deps_sz, "%s", v);
        } else if (!strcmp(k, "group")) {
            char *end = NULL;
            long g = strtol(v, &end, 10);
            if (!*v || *end || g < 1 || g > 1000000000L) {
                snprintf(err, err_sz, "-group needs a positive integer.");
                return -1;
            }
            *group = (int)g;
        } else if (!strcmp(k, "preempt")) {
            *preempt = (strcmp(v, "0") != 0);
        } else if (!strcmp(k, "every")) {          /* Section 12 */
            char *end = NULL;
            long e = strtol(v, &end, 10);
            if (!*v || *end || e < 1 || e > 31536000L) {
                snprintf(err, err_sz, "-every needs a positive number of seconds.");
                return -1;
            }
            *every = (int)e;
        } else {
            snprintf(err, err_sz, "Unknown submit option '%s'.", k);
            return -1;
        }
    }
    return 0;
}

static int parse_and_submit(const char *username, const char *payload, uint32_t len,
                            uint64_t *out_job_id, submit_result_t *out_res,
                            job_state_t *out_state, char *info, size_t info_sz,
                            uint64_t *out_cron_tid, int *out_every) {
    *out_cron_tid = 0;
    *out_every = 0;
    *out_job_id = 0;
    *out_res = SUBMIT_BAD_REQUEST;
    *out_state = JOB_QUEUED;
    info[0] = '\0';

    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return -1;

    char *nl = strchr(buf, '\n');
    if (!nl) { free(buf); return -1; }
    *nl = '\0';
    char *cmdline = nl + 1;

    int cores = -1, tsec = -1, prio = -1, gpu = 0, transfer = 0;
    long ram = -1;
    int consumed = 0;
    if (sscanf(buf, "%d %ld %d %d %d %d%n", &cores, &ram, &tsec, &prio, &gpu, &transfer,
               &consumed) != 6) {
        free(buf);
        return -1;
    }

    char deps[400];
    int group = 0, preempt = 0, every = 0;
    if (parse_submit_extras(buf + consumed, deps, sizeof deps, &group, &preempt, &every,
                            info, info_sz) != 0) {
        free(buf);
        return -1;
    }

    if (cores < 1 || ram < 1 || tsec < 1 || prio < 1 || prio > 3 || gpu < 0 ||
        (transfer != 0 && transfer != 1)) {
        free(buf);
        return -1;
    }

    /* Strip trailing newline/whitespace from cmdline. */
    cmdline[strcspn(cmdline, "\r\n")] = '\0';
    while (*cmdline == ' ' || *cmdline == '\t') cmdline++;
    if (*cmdline == '\0' || strlen(cmdline) >= MAX_CMD) {
        free(buf);
        return -1;
    }

    /* Split token0 and remaining args. */
    char *sp = cmdline;
    while (*sp && *sp != ' ' && *sp != '\t') sp++;
    size_t tok0_len = (size_t)(sp - cmdline);
    if (tok0_len == 0 || tok0_len >= PATH_MAX) {
        free(buf);
        return -1;
    }

    char src_path[PATH_MAX];
    memcpy(src_path, cmdline, tok0_len);
    src_path[tok0_len] = '\0';

    while (*sp == ' ' || *sp == '\t') sp++; /* remaining args */

    char worker_cmd[MAX_CMD];
    if (transfer == 1) {
        struct stat st;
        if (stat(src_path, &st) != 0 || !S_ISREG(st.st_mode) ||
            access(src_path, R_OK) != 0) {
            log_line("SCHEDULER", "Submit rejected from '%s': unreadable binary '%s'",
                     username, src_path);
            free(buf);
            return -1;
        }
        if (st.st_size < 0 || (uint64_t)st.st_size > (uint64_t)(MAX_MSG - 64)) {
            log_line("SCHEDULER", "Submit rejected from '%s': binary '%s' exceeds max message size",
                     username, src_path);
            free(buf);
            return -1;
        }
        const char *slash = strrchr(src_path, '/');
        const char *base = slash ? slash + 1 : src_path;
        if (*base == '\0') {
            free(buf);
            return -1;
        }
        int wn = snprintf(worker_cmd, sizeof worker_cmd, "%s%s%s",
                          base, *sp ? " " : "", sp);
        if (wn <= 0 || (size_t)wn >= sizeof worker_cmd) {
            free(buf);
            return -1;
        }
    } else {
        src_path[0] = '\0';
        snprintf(worker_cmd, sizeof worker_cmd, "%s", cmdline);
    }

    submit_spec_t spec;
    memset(&spec, 0, sizeof spec);
    spec.cores = cores;
    spec.ram_mb = (uint64_t)ram;
    spec.time_sec = tsec;
    spec.prio = prio;
    spec.gpu = gpu;
    spec.transfer = transfer;
    spec.username = username;
    spec.src_path = src_path;
    spec.cmd = worker_cmd;
    spec.group_id = group;
    spec.preemptible = preempt;
    spec.depends_on = deps[0] ? deps : NULL;

    if (every > 0) {
        /* Section 12: register a template instead of a job. */
        uint64_t tid = 0;
        if (cron_register(&spec, every, &tid, info, info_sz) != 0) {
            *out_res = SUBMIT_BAD_REQUEST;
        } else {
            *out_res = SUBMIT_OK;
            *out_cron_tid = tid;
            *out_every = every;
        }
        free(buf);
        return 0;
    }

    *out_res = jq_submit_ex(&spec, out_job_id, out_state, info, info_sz);
    free(buf);
    return 0;
}

/* Send while the caller ALREADY holds g_clients[slot].send_mutex. */
static int send_to_slot_held(int slot, int client_id, uint32_t type,
                             const void *payload, uint32_t len) {
    sched_client_t *c = &g_clients[slot];
    if (!c->in_use || c->client_id != client_id || c->fd < 0) return -1;
    return send_msg(c->fd, type, payload, len);
}

/* Section 6.  Payload "<job_id> <mode>\n": 0 = print what exists, 1 = follow (-f),
 * 2 = stop following (client pressed Ctrl+C). */
static void handle_logs_request(int slot, int client_id, const char *username, const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return;
    unsigned long long jid = 0;
    int mode = 0;
    if (sscanf(buf, "%llu %d", &jid, &mode) < 1 || jid == 0) {
        free(buf);
        const char *err = "Invalid logs request.\n";
        send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)strlen(err));
        return;
    }
    free(buf);

    if (mode == 2) {
        pthread_mutex_lock(&g_clients_mutex);
        if (g_clients[slot].in_use && g_clients[slot].client_id == client_id) {
            g_clients[slot].following_job_id = 0;
        }
        pthread_mutex_unlock(&g_clients_mutex);
        log_line("SCHEDULER", "Client '%s' stopped following Job %llu logs", username, jid);
        return;
    }
    int follow = (mode == 1);

    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked((uint64_t)jid);
    if (!job) {
        pthread_mutex_unlock(&g_state_mutex);
        char err[96];
        int en = snprintf(err, sizeof err, "Job %llu not found.\n", jid);
        send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)en);
        return;
    }
    job_state_t jstate = job->state;
    int terminal = jq_state_is_terminal(jstate);

    char hdr[32];
    int hlen = snprintf(hdr, sizeof hdr, "%llu\n", jid);
    char *chunk = NULL;
    size_t chunk_len = 0;
    if (job->log_len > 0 && job->log_buf) {
        chunk_len = (size_t)hlen + job->log_len;     /* <= 64 KiB + hdr < MAX_MSG */
        chunk = malloc(chunk_len);
        if (chunk) {
            memcpy(chunk, hdr, (size_t)hlen);
            memcpy(chunk + hlen, job->log_buf, job->log_len);
        }
    }

    if (follow && !terminal) {
        pthread_mutex_lock(&g_clients_mutex);
        if (g_clients[slot].in_use && g_clients[slot].client_id == client_id) {
            g_clients[slot].following_job_id = (uint64_t)jid;
        }
        pthread_mutex_unlock(&g_clients_mutex);
    }

    pthread_mutex_lock(&g_clients[slot].send_mutex);
    pthread_mutex_unlock(&g_state_mutex);

    if (follow) {
        log_line("SCHEDULER", "Client '%s' following Job %llu logs", username, jid);
    } else {
        log_line("SCHEDULER", "Client '%s' requested Job %llu logs", username, jid);
    }

    if (chunk) {
        send_to_slot_held(slot, client_id, MSG_LOGS_CHUNK, chunk, (uint32_t)chunk_len);
        free(chunk);
    }
    if (!follow || terminal) {
        char endmsg[64];
        int elen = snprintf(endmsg, sizeof endmsg, "%llu %s\n",
                            jid, osn_job_state_name(jstate));
        send_to_slot_held(slot, client_id, MSG_LOGS_END, endmsg, (uint32_t)elen);
    }
    pthread_mutex_unlock(&g_clients[slot].send_mutex);
}

/* Section 5C.  Payload "<job_id>\n".
 *   QUEUED / WAITING -> removed from the queue, CANCELLED.
 *   RUNNING          -> CANCELLED now, MSG_KILL_JOB sent to the worker; the
 *                       worker SIGKILLs + waitpid()s, then replies with
 *                       MSG_JOB_RESULT and only then are cores/RAM freed.
 *   final states     -> error, nothing to cancel. */
static void handle_cancel_request(int slot, int client_id, const char *username, const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    unsigned long long jid = buf ? strtoull(buf, NULL, 10) : 0;
    free(buf);

    char msg[192];
    int mn;
    if (jid == 0) {
        mn = snprintf(msg, sizeof msg, "Usage: cancel <job_id>\n");
        send_to_slot(slot, client_id, MSG_ERROR, msg, (uint32_t)mn);
        return;
    }

    job_state_t prev = JOB_QUEUED;
    int found = 0, cancelled = 0, need_kill = 0, worker_id = -1, released_holds = 0;
    char owner[MAX_NAME] = "";

    pthread_mutex_lock(&g_state_mutex);
    sched_job_t *job = jq_find_locked((uint64_t)jid);
    if (job) {
        found = 1;
        prev = job->state;
        snprintf(owner, sizeof owner, "%s", job->username);
        switch (job->state) {
            case JOB_QUEUED:
            case JOB_WAITING:
            case JOB_LOST:
                jq_remove_queued_id_locked(job->job_id);
                job->state = JOB_CANCELLED;
                job->worker_id = -1;
                job->preempt_hold_for = 0;
                job->preempt_pending = 0;
                cancelled = 1;
                break;
            case JOB_RUNNING:
                job->state = JOB_CANCELLED;
                job->release_pending = 1;     /* freed when worker confirms */
                job->preempt_pending = 0;
                job->preempt_hold_for = 0;
                worker_id = job->worker_id;   /* kept so the confirm matches */
                need_kill = 1;
                cancelled = 1;
                break;
            default:
                break;                        /* already final */
        }
        if (cancelled) {
            released_holds = jq_release_preemption_hold_locked(job->job_id);
            snprintf(job->diagnosis, sizeof job->diagnosis,
                     "Cancelled by %.60s", username);
        }
    }
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);

    if (released_holds > 0) {
        log_line("SCHEDULER", "Released %d preemption hold(s) after Job %llu cancelled",
                 released_holds, jid);
    }

    if (!found) {
        mn = snprintf(msg, sizeof msg, "Job %llu not found.\n", jid);
        send_to_slot(slot, client_id, MSG_ERROR, msg, (uint32_t)mn);
        return;
    }
    if (!cancelled) {
        mn = snprintf(msg, sizeof msg, "Job %llu is already %s; nothing to cancel.\n",
                      jid, osn_job_state_name(prev));
        send_to_slot(slot, client_id, MSG_ERROR, msg, (uint32_t)mn);
        return;
    }

    const char *prev_name = (prev == JOB_RUNNING) ? "RUNNING" : osn_job_state_name(prev);
    if (need_kill) {
        int krc = wt_send_kill(worker_id, (uint64_t)jid);
        log_line("SCHEDULER", "Job %llu RUNNING -> CANCELLED (kill %s Worker %d, requested by %s)",
                 jid, krc == 0 ? "sent to" : "could not reach", worker_id, username);
    } else {
        log_line("SCHEDULER", "Job %llu %s -> CANCELLED (removed from queue, requested by %s)",
                 jid, prev_name, username);
    }

    char ev[192];
    snprintf(ev, sizeof ev, "[Event] Job %llu %s -> CANCELLED (requested by %s).\n",
             jid, prev_name, username);
    ct_send_event(owner, ev);                 /* events go to the job's owner */

    mn = snprintf(msg, sizeof msg, "Job %llu cancelled.\n", jid);
    send_to_slot(slot, client_id, MSG_OK, msg, (uint32_t)mn);

    ct_finish_log_followers((uint64_t)jid);   /* ends any `logs -f` with the footer */

    deps_resolve();                           /* Section 8: cancel cascades to dependents */
}

/* ---- Section 14: migrate <job_id> (Part C glue) ----
 *
 * Part A (job_queue / scheduler) owns the job-side bookkeeping and exports:
 *   int sched_begin_migrate_locked(uint64_t jid, int *worker_id, uint32_t *seq,
 *                                  char *err, size_t errsz);
 * Caller holds g_state_mutex. Returns 0 if the job exists, is RUNNING and is not
 * already migrating (it then sets migrate_pending and fills *worker_id and *seq =
 * the scheduler's checkpoint count for the job), or -1 with a one-line reason in
 * err ("Job 9 does not exist." / "Job 9 is not RUNNING (state QUEUED)."). */
int sched_begin_migrate_locked(uint64_t jid, int *worker_id, uint32_t *seq,
                               char *err, size_t errsz);

/* Placeholder so the tree links before Part A merges. It is a WEAK symbol: once
 * Part A's real sched_begin_migrate_locked() is compiled in, the linker uses that
 * one and ignores this. Delete this block after Part A has merged. */
__attribute__((weak))
int sched_begin_migrate_locked(uint64_t jid, int *worker_id, uint32_t *seq,
                               char *err, size_t errsz) {
    (void)worker_id; (void)seq;
    snprintf(err, errsz, "migrate is not available yet for Job %llu (scheduler part not merged).",
             (unsigned long long)jid);
    return -1;
}

/* MSG_KILL_JOB "<job_id> MIGRATE\n" to worker `worker_id`, same locking as
 * wt_send_kill(): find the slot under g_state_mutex, send under its send_mutex.
 * Caller must NOT hold g_state_mutex. Returns 0 on success, -1 if the worker is gone. */
static int send_migrate_kill(int worker_id, uint64_t job_id) {
    sched_worker_t *w = NULL;
    pthread_mutex_lock(&g_state_mutex);
    for (int i = 0; i < MAX_WORKERS; i++) {
        sched_worker_t *c = wt_get_slot_locked(i);
        if (c && c->worker_id == worker_id) { w = c; break; }
    }
    pthread_mutex_unlock(&g_state_mutex);
    if (!w) return -1;

    char msg[48];
    int n = snprintf(msg, sizeof msg, "%llu MIGRATE\n", (unsigned long long)job_id);
    int rc = -1;
    pthread_mutex_lock(&w->send_mutex);
    if (w->in_use && w->worker_id == worker_id && w->fd >= 0)
        rc = send_msg(w->fd, MSG_KILL_JOB, msg, (uint32_t)n);
    pthread_mutex_unlock(&w->send_mutex);
    return rc;
}

/* Payload "<job_id>\n". Reply MSG_OK "Migrating Job ..." (the client prefixes
 * "[Client] ") or MSG_ERROR "<reason>". The reply goes out BEFORE the kill, so the
 * client always prints its line before the "[Event] Job N stopped ..." event. */
static void handle_migrate_request(int slot, int client_id, const char *username,
                                   const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    char *end = NULL;
    unsigned long long jid = buf ? strtoull(buf, &end, 10) : 0;
    int ok_id = buf && end != buf && (*end == '\0' || *end == '\n') && jid > 0;
    free(buf);

    char msg[256];
    int mn;
    if (!ok_id) {
        mn = snprintf(msg, sizeof msg, "Usage: migrate <job_id>\n");
        send_to_slot(slot, client_id, MSG_ERROR, msg, (uint32_t)mn);
        return;
    }

    int worker_id = -1;
    uint32_t seq = 0;
    char err[160] = "";
    pthread_mutex_lock(&g_state_mutex);
    int rc = sched_begin_migrate_locked((uint64_t)jid, &worker_id, &seq, err, sizeof err);
    pthread_mutex_unlock(&g_state_mutex);

    if (rc != 0) {
        size_t el = strlen(err);
        while (el > 0 && err[el - 1] == '\n') err[--el] = '\0';
        if (el == 0) snprintf(err, sizeof err, "Job %llu cannot be migrated.", jid);
        log_line("SCHEDULER", "Migrate of Job %llu by %s rejected: %s", jid, username, err);
        mn = snprintf(msg, sizeof msg, "%s\n", err);
        send_to_slot(slot, client_id, MSG_ERROR, msg, (uint32_t)mn);
        return;
    }

    if (seq > 0)
        mn = snprintf(msg, sizeof msg,
                      "Migrating Job %llu off Worker %d. It will resume from checkpoint #%u.\n",
                      jid, worker_id, (unsigned)seq);
    else
        mn = snprintf(msg, sizeof msg,
                      "Migrating Job %llu off Worker %d. It will restart from the beginning (no checkpoint yet).\n",
                      jid, worker_id);
    send_to_slot(slot, client_id, MSG_OK, msg, (uint32_t)mn);

    int krc = send_migrate_kill(worker_id, (uint64_t)jid);
    if (krc == 0) {
        log_line("SCHEDULER", "Job %llu migrate requested by %s (Worker %d, checkpoint #%u)",
                 jid, username, worker_id, (unsigned)seq);
    } else {
        /* Worker unreachable: the dead-worker path (4C) will rescue the job and the
         * checkpoint is re-sent on its next start, so the user still gets a move. */
        log_line("SCHEDULER", "Job %llu migrate requested by %s, but Worker %d could not be reached "
                 "(it will be rescued when the worker is declared DEAD)", jid, username, worker_id);
    }
}

void handle_client_session(int fd, const char *username) {
    pthread_mutex_lock(&g_clients_mutex);
    int slot = -1;
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!g_clients[i].in_use) { slot = i; break; }
    }
    if (slot < 0) {
        pthread_mutex_unlock(&g_clients_mutex);
        log_line("SCHEDULER", "Rejecting client '%s': client table full.", username);
        close(fd);
        return;
    }

    int client_id = g_next_client_id++;
    g_clients[slot].in_use = 1;
    g_clients[slot].client_id = client_id;
    g_clients[slot].fd = fd;
    snprintf(g_clients[slot].username, sizeof g_clients[slot].username, "%s", username);
    g_clients[slot].following_job_id = 0;
    pthread_mutex_unlock(&g_clients_mutex);

    log_line("SCHEDULER", "Client '%s' connected.", username);

    for (;;) {
        uint32_t type = 0, len = 0;
        void *payload = NULL;
        int r = recv_msg(fd, &type, &payload, &len);
        if (r != 0) {
            free(payload);
            break;
        }

        switch (type) {
            case MSG_NODES_REQ: {
                char *nbuf = NULL;
                uint32_t nlen = 0;
                if (wt_format_nodes(&nbuf, &nlen) == 0) {
                    send_to_slot(slot, client_id, MSG_NODES_RESP, nbuf, nlen);
                    free(nbuf);
                }
                break;
            }
            case MSG_STATUS_REQ: {
                char *sbuf = strndup(payload ? (const char *)payload : "", len);
                unsigned long long jid = sbuf ? strtoull(sbuf, NULL, 10) : 0;
                free(sbuf);

                job_state_t jstate;
                int wid = -1;
                char owner[MAX_NAME];
                int status_found = 0;
                if (jid > 0) {
                    pthread_mutex_lock(&g_state_mutex);
                    sched_job_t *sj = jq_find_locked((uint64_t)jid);
                    if (sj) {
                        status_found = 1;
                        jstate = sj->state;
                        wid = sj->worker_id;
                        snprintf(owner, sizeof owner, "%s", sj->username);
                    }
                    pthread_mutex_unlock(&g_state_mutex);
                }
                if (status_found) {
                    char wstr[32];
                    if (wid >= 0) snprintf(wstr, sizeof wstr, "%d", wid);
                    else snprintf(wstr, sizeof wstr, "None");

                    char resp[2048];
                    int rn = snprintf(resp, sizeof resp, "%llu %s %s %s\n",
                                      jid, osn_job_state_name(jstate), wstr, owner);
                    /* Extra "key: value" lines (deps, group, reason); the client
                     * prints every line after the first as-is. */
                    if (rn > 0 && (size_t)rn < sizeof resp)
                        rn += (int)jq_status_extra((uint64_t)jid, resp + rn, sizeof resp - (size_t)rn);
                    send_to_slot(slot, client_id, MSG_STATUS_RESP, resp, (uint32_t)rn);
                } else {
                    char err[96];
                    int en = snprintf(err, sizeof err, "Job %llu not found.\n", jid);
                    send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)en);
                }
                break;
            }
            case MSG_SUBMIT: {
                uint64_t job_id = 0;
                submit_result_t sres = SUBMIT_BAD_REQUEST;
                job_state_t jst = JOB_QUEUED;
                char info[512];
                uint64_t cron_tid = 0;
                int every = 0;
                parse_and_submit(username, (const char *)payload, len, &job_id, &sres,
                                 &jst, info, sizeof info, &cron_tid, &every);

                if (sres == SUBMIT_OK && cron_tid > 0) {
                    /* Section 12 ack: "0 0 CRON <tid> <every>", then the first copy. */
                    char cack[96];
                    int cn = snprintf(cack, sizeof cack, "%d 0 CRON %llu %d\n", (int)SUBMIT_OK,
                                      (unsigned long long)cron_tid, every);
                    send_to_slot(slot, client_id, MSG_SUBMIT_ACK, cack, (uint32_t)cn);
                    cron_tick();                       /* first copy goes in immediately */
                    break;
                }

                /* Ack: "<result> <job_id> <STATE|ERR> [info]\n"
                 *   0 7 QUEUED
                 *   0 8 WAITING 1,3,5          (info = dependency ids)
                 *   0 9 CANCELLED dependency Job 4 FAILED
                 *   2 0 ERR Job 99 does not exist.
                 * Older clients only read the first two numbers. */
                char ack[640];
                int an = snprintf(ack, sizeof ack, "%d %llu %s%s%s\n", (int)sres,
                                  (unsigned long long)job_id,
                                  sres == SUBMIT_OK ? osn_job_state_name(jst) : "ERR",
                                  info[0] ? " " : "", info);
                send_to_slot(slot, client_id, MSG_SUBMIT_ACK, ack, (uint32_t)an);

                if (sres == SUBMIT_OK) {
                    if (jst == JOB_WAITING)
                        log_line("SCHEDULER", "Job %llu SUBMITTED by %s (WAITING on %s)",
                                 (unsigned long long)job_id, username, info);
                    else if (jst == JOB_CANCELLED)
                        log_line("SCHEDULER", "Job %llu SUBMITTED by %s -> CANCELLED (%s)",
                                 (unsigned long long)job_id, username, info);
                    else
                        log_line("SCHEDULER", "Job %llu SUBMITTED by %s",
                                 (unsigned long long)job_id, username);
                    sched_wakeup();
                } else if (sres == SUBMIT_QUEUE_FULL) {
                    log_line("SCHEDULER", "Submit from '%s' rejected: QUEUE_FULL", username);
                } else {
                    log_line("SCHEDULER", "Submit from '%s' rejected: %s", username,
                             info[0] ? info : "BAD_REQUEST");
                }
                break;
            }
            case MSG_LOGS_REQ:
                handle_logs_request(slot, client_id, username, (const char *)payload, len);
                break;
            case MSG_CANCEL:
                handle_cancel_request(slot, client_id, username, (const char *)payload, len);
                break;
            case MSG_MIGRATE:                           /* Section 14 */
                handle_migrate_request(slot, client_id, username, (const char *)payload, len);
                break;
            case MSG_CRONS_REQ: {                       /* Section 12 */
                char *cbuf = NULL;
                uint32_t clen = 0;
                if (cron_format_list(&cbuf, &clen) == 0) {
                    send_to_slot(slot, client_id, MSG_CRONS_RESP, cbuf, clen);
                    free(cbuf);
                }
                break;
            }
            case MSG_CANCEL_CRON: {                     /* Section 12 */
                char *cb = strndup(payload ? (const char *)payload : "", len);
                char *end = NULL;
                unsigned long long tid = cb ? strtoull(cb, &end, 10) : 0;
                int ok_id = cb && end != cb && (*end == '\0' || *end == '\n') && tid > 0;
                free(cb);
                char m[256];
                int rc = -1;
                if (!ok_id) snprintf(m, sizeof m, "Usage: cancel-cron <template_id>");
                else rc = cron_cancel((uint64_t)tid, username, m, sizeof m);
                size_t ml = strlen(m);
                if (ml + 1 < sizeof m) { m[ml++] = '\n'; m[ml] = '\0'; }
                send_to_slot(slot, client_id, rc == 0 ? MSG_OK : MSG_ERROR, m, (uint32_t)ml);
                break;
            }
            default:
                break;
        }
        free(payload);
    }

    pthread_mutex_lock(&g_clients[slot].send_mutex);
    if (g_clients[slot].fd >= 0) {
        close(g_clients[slot].fd);
        g_clients[slot].fd = -1;
    }
    pthread_mutex_unlock(&g_clients[slot].send_mutex);

    pthread_mutex_lock(&g_clients_mutex);
    g_clients[slot].in_use = 0;
    g_clients[slot].following_job_id = 0;
    pthread_mutex_unlock(&g_clients_mutex);

    log_line("SCHEDULER", "Client '%s' disconnected.", username);
}