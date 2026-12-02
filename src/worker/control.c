#include "control.h"
#include "wlink.h"
#include "../common/log.h"
#include "../common/net.h"
#include "../common/protocol.h"

#include <errno.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

// State
static volatile sig_atomic_t g_sigint = 0;

static int g_fd = -1;
static int g_worker_id = 0;
static int g_draining = 0;
static int g_conn_lost = 0;
static int g_stdin_open = 1;


static char   g_line[512];
static size_t g_line_len = 0;

/* Deferred scheduler messages (FIFO). */
typedef struct pend {
    uint32_t type;
    uint32_t len;
    void *payload;
    struct pend *next;
} pend_t;
static pend_t *g_head = NULL, *g_tail = NULL;

static void tag(char *out, size_t n) {
    if (g_worker_id > 0) snprintf(out, n, "WORKER %d", g_worker_id);
    else snprintf(out, n, "WORKER");
}

static void on_sigint(int signo) {
    (void)signo;
    g_sigint = 1;
}

void ctl_init(void) {
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;               /* no SA_RESTART: poll() wakes up with EINTR */
    sigaction(SIGINT, &sa, NULL);

    /* A backgrounded worker (./worker ... &) reading the terminal would get
     * stopped by SIGTTIN; ignoring it makes read() fail with EIO instead. */
    signal(SIGTTIN, SIG_IGN);
}

static void pend_clear(void) {
    while (g_head) {
        pend_t *n = g_head->next;
        free(g_head->payload);
        free(g_head);
        g_head = n;
    }
    g_tail = NULL;
}

static void pend_push(uint32_t type, void *payload, uint32_t len) {
    pend_t *p = malloc(sizeof *p);
    if (!p) { free(payload); return; }
    p->type = type; p->len = len; p->payload = payload; p->next = NULL;
    if (g_tail) g_tail->next = p; else g_head = p;
    g_tail = p;
}

static void stash_drop(int64_t job_id);

void ctl_set_connection(int sched_fd, int worker_id) {
    pend_clear();
    stash_drop(-1);
    g_fd = sched_fd;
    g_worker_id = worker_id;
    g_conn_lost = 0;
}

int ctl_send(uint32_t type, const void *payload, uint32_t len) {
    return wlink_send(type, payload, len);
}

int  ctl_draining(void)    { return g_draining; }
int  ctl_conn_lost(void)   { return g_conn_lost; }
int  ctl_has_pending(void) { return g_head != NULL; }

static int pending_assigns(void) {
    int n = 0;
    for (pend_t *p = g_head; p; p = p->next)
        if (p->type == MSG_ASSIGN_JOB) n++;
    return n;
}

// Draining

static void begin_drain(const char *how) {
    char t[32];
    tag(t, sizeof t);
    int active = wlink_running_count() + pending_assigns();

    if (g_draining) {
        log_line(t, "Already draining (%d active job%s). Waiting for %s to finish.", active, active == 1 ? "" : "s", active == 1 ? "it" : "them");
        return;
    }
    g_draining = 1;
    log_line(t, "Draining initiated %s.", how);
    if (ctl_send(MSG_WORKER_DRAIN, NULL, 0) != 0) {
        log_line(t, "Could not notify scheduler of drain (not connected).");
    }
    if (active > 0) {
        log_line(t, "Finishing %d active job%s; no new jobs will be accepted.", active, active == 1 ? "" : "s");
    }
}

static void handle_stdin_line(char *line) {
    line[strcspn(line, "\r\n")] = '\0';
    char *s = line;
    while (*s == ' ' || *s == '\t') s++;
    char *e = s + strlen(s);
    while (e > s && (e[-1] == ' ' || e[-1] == '\t')) *--e = '\0';
    if (*s == '\0') return;

    if (strcmp(s, "drain") == 0) {
        begin_drain("locally");
    } else {
        char t[32];
        tag(t, sizeof t);
        log_line(t, "Unknown command '%s' (supported: drain).", s);
    }
}

static void read_stdin(void) {
    char buf[256];
    ssize_t r = read(STDIN_FILENO, buf, sizeof buf);
    if (r < 0) {
        if (errno == EINTR || errno == EAGAIN) return;
        g_stdin_open = 0;                  /* EIO (background) etc. */
        return;
    }
    if (r == 0) {                          /* EOF, e.g. stdin is /dev/null */
        g_stdin_open = 0;
        return;
    }
    for (ssize_t i = 0; i < r; i++) {
        char c = buf[i];
        if (c == '\n') {
            g_line[g_line_len] = '\0';
            handle_stdin_line(g_line);
            g_line_len = 0;
        } else if (g_line_len + 1 < sizeof g_line) {
            g_line[g_line_len++] = c;
        }
    }
}

void ctl_service(void) {
    if (g_sigint) {
        g_sigint = 0;
        begin_drain("by Ctrl+C (SIGINT)");
    }
}

// Section 14: checkpoints the scheduler sent ahead of a job's MSG_ASSIGN_JOB.
// Only the main thread touches this (serve + ctl_wait), so no lock.
#define STASH_SLOTS 8
static struct { int64_t job_id; unsigned char *buf; size_t len; } g_stash[STASH_SLOTS];
static int g_stash_next = 0;

static void stash_drop(int64_t job_id) {
    for (int i = 0; i < STASH_SLOTS; i++) {
        if (g_stash[i].buf && (job_id < 0 || g_stash[i].job_id == job_id)) {
            free(g_stash[i].buf);
            g_stash[i].buf = NULL;
        }
    }
}

void ctl_stash_checkpoint(const void *payload, uint32_t len) {
    char t[32];
    tag(t, sizeof t);
    const char *p = payload;
    const char *nl = p ? memchr(p, '\n', len) : NULL;
    long long jid = 0;
    unsigned seq = 0;
    size_t clen = 0;
    if (!nl || sscanf(p, "%lld %u %zu", &jid, &seq, &clen) != 3 || jid <= 0 ||
        clen != len - (size_t)(nl + 1 - p) || clen > CHECKPOINT_MAX_BYTES) {
        log_line(t, "Malformed checkpoint from scheduler; ignored.");
        return;
    }
    unsigned char *copy = malloc(clen ? clen : 1);
    if (!copy) return;
    memcpy(copy, nl + 1, clen);
    stash_drop(jid);                        /* a newer one replaces the older */
    int slot = -1;
    for (int i = 0; i < STASH_SLOTS && slot < 0; i++) if (!g_stash[i].buf) slot = i;
    if (slot < 0) {                         /* full: evict round-robin (job never assigned) */
        slot = g_stash_next;
        g_stash_next = (g_stash_next + 1) % STASH_SLOTS;
        free(g_stash[slot].buf);
    }
    g_stash[slot].job_id = jid;
    g_stash[slot].buf = copy;
    g_stash[slot].len = clen;
}

int ctl_take_checkpoint(int64_t job_id, unsigned char **buf, size_t *len) {
    for (int i = 0; i < STASH_SLOTS; i++) {
        if (g_stash[i].buf && g_stash[i].job_id == job_id) {
            *buf = g_stash[i].buf;
            *len = g_stash[i].len;
            g_stash[i].buf = NULL;
            return 1;
        }
    }
    return 0;
}

// kill while busy

static int64_t assign_job_id(const pend_t *p, int *transfer) {
    long long jid = -1;
    int c, t, pr, g, tr = 0;
    unsigned long long ram;
    char hdr[160];
    size_t n = p->len < sizeof hdr - 1 ? p->len : sizeof hdr - 1;
    memcpy(hdr, p->payload, n);
    hdr[n] = '\0';
    if (sscanf(hdr, "%lld %d %llu %d %d %d %d", &jid, &c, &ram, &t, &pr, &g, &tr) != 7)
        return -1;
    if (transfer) *transfer = tr;
    return (int64_t)jid;
}

static int cancel_pending_job(int64_t job_id, wjob_kill_reason_t reason, const char *t) {
    pend_t *prev = NULL;
    for (pend_t *p = g_head; p; prev = p, p = p->next) {
        if (p->type != MSG_ASSIGN_JOB) continue;
        int transfer = 0;
        if (assign_job_id(p, &transfer) != job_id) continue;

        pend_t *after = p->next;
        if (transfer == 1 && after && after->type == MSG_BINARY_CHUNK &&
            strtoll((const char *)after->payload, NULL, 10) == job_id) {
            pend_t *nx = after->next;
            free(after->payload);
            free(after);
            after = nx;
        }
        if (prev) prev->next = after; else g_head = after;
        free(p->payload);
        free(p);
        g_tail = NULL;                        
        for (pend_t *q = g_head; q; q = q->next) g_tail = q;

        stash_drop(job_id);                   /* its checkpoint (if any) won't be used here */
        for (pend_t **pp = &g_head; *pp; ) {  /* nor one still waiting in the queue */
            pend_t *q = *pp;
            if (q->type == MSG_CHECKPOINT && strtoll((const char *)q->payload, NULL, 10) == job_id) {
                *pp = q->next;
                free(q->payload);
                free(q);
            } else {
                pp = &q->next;
            }
        }
        g_tail = NULL;
        for (pend_t *q = g_head; q; q = q->next) g_tail = q;

        static const char *const why[] = { "", "Cancelled before start", "Preempted by higher-priority job", "Migrated before start" };
        static const job_result_t res_of[] = { RESULT_CANCELLED, RESULT_CANCELLED, RESULT_PREEMPTED, RESULT_MIGRATED };
        char res[160];
        int rn = snprintf(res, sizeof res, "%lld %s -1 %s\n", (long long)job_id, osn_result_name(res_of[reason]), why[reason]);
        log_line(t, "Job %lld %s before it started (removed from local queue).", (long long)job_id, osn_result_name(res_of[reason]));
        if (rn > 0) ctl_send(MSG_JOB_RESULT, res, (uint32_t)rn);
        return 1;
    }
    return 0;
}

static int handle_incoming(uint32_t type, void *payload, uint32_t len) {
    if (type != MSG_KILL_JOB) {
        pend_push(type, payload, len);    
        return CTL_EV_NONE;
    }

    char t[32];
    tag(t, sizeof t);
    char kbuf[64] = "";
    size_t n = len < sizeof kbuf - 1 ? len : sizeof kbuf - 1;
    if (payload && n > 0) memcpy(kbuf, payload, n);
    kbuf[n] = '\0';
    free(payload);

    long long jid_ll = 0;
    char reason_str[32] = "";
    int parsed = sscanf(kbuf, "%lld %31s", &jid_ll, reason_str);
    int64_t jid = (parsed >= 1) ? (int64_t)jid_ll : 0;
    wjob_kill_reason_t reason = WJOB_KILL_CANCEL;
    if (parsed >= 2 && strcmp(reason_str, "PREEMPT") == 0) reason = WJOB_KILL_PREEMPT;
    if (parsed >= 2 && strcmp(reason_str, "MIGRATE") == 0) reason = WJOB_KILL_MIGRATE;

    if (jid > 0) {
        if (wlink_job_request_kill(jid, reason) > 0) {
            if (reason == WJOB_KILL_MIGRATE)
                log_line(t, "Job %lld stopping for migration (SIGTERM; SIGKILL in %ds if still running).", (long long)jid, MIGRATE_GRACE_SEC);
            else
                log_line(t, "Job %lld killed with SIGKILL (%s).", (long long)jid, reason == WJOB_KILL_PREEMPT ? "preempted by higher-priority job" : "cancel requested by scheduler");
            return CTL_EV_NONE;
        }
        if (cancel_pending_job(jid, reason, t)) return CTL_EV_NONE;
    }
    log_line(t, "KILL_JOB for job %lld ignored (not running here; already finished?).", (long long)jid);
    return CTL_EV_NONE;
}

int ctl_wait(int timeout_ms) {
    ctl_service();
    if (g_conn_lost) return CTL_EV_CONN_LOST;

    struct pollfd pfd[2];
    int nfds = 0;
    pfd[nfds].fd = g_fd; pfd[nfds].events = POLLIN; nfds++;
    if (g_stdin_open) {
        pfd[nfds].fd = STDIN_FILENO; pfd[nfds].events = POLLIN; nfds++;
    }

    int pr = poll(pfd, (nfds_t)nfds, timeout_ms);
    if (pr < 0) {
        if (errno == EINTR) ctl_service();
        return CTL_EV_NONE;
    }
    if (pr == 0) return CTL_EV_NONE;

    if (nfds > 1 && (pfd[1].revents & (POLLIN | POLLHUP | POLLERR))) {
        read_stdin();
    }

    if (pfd[0].revents & (POLLIN | POLLHUP | POLLERR)) {
        uint32_t type = 0, len = 0;
        void *payload = NULL;
        if (recv_msg(g_fd, &type, &payload, &len) != 0) {
            free(payload);
            g_conn_lost = 1;
            return CTL_EV_CONN_LOST;
        }
        return handle_incoming(type, payload, len);
    }
    return CTL_EV_NONE;
}

int ctl_next_msg(uint32_t *type, void **payload, uint32_t *len) {
    if (g_head) {
        pend_t *p = g_head;
        g_head = p->next;
        if (!g_head) g_tail = NULL;
        *type = p->type;
        *payload = p->payload;
        *len = p->len;
        free(p);
        return 0;
    }
    int r = recv_msg(g_fd, type, payload, len);
    if (r != 0) g_conn_lost = 1;
    return r;
}