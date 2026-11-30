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

/* ---------------- state ---------------- */

static volatile sig_atomic_t g_sigint = 0;

static int     g_fd = -1;
static int     g_worker_id = 0;
static int     g_draining = 0;
static int     g_conn_lost = 0;
static int64_t g_running_job = -1;
static int     g_stdin_open = 1;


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

void ctl_set_connection(int sched_fd, int worker_id) {
    pend_clear();
    g_fd = sched_fd;
    g_worker_id = worker_id;
    g_conn_lost = 0;
    g_running_job = -1;
}

/* All writes go through MDot's wlink so they never interleave with the
 * heartbeat thread's MSG_HEARTBEAT frames on the same socket. */
int ctl_send(uint32_t type, const void *payload, uint32_t len) {
    return wlink_send(type, payload, len);
}

void ctl_set_running(int64_t job_id) { g_running_job = job_id; }
int  ctl_draining(void)    { return g_draining; }
int  ctl_conn_lost(void)   { return g_conn_lost; }
int  ctl_has_pending(void) { return g_head != NULL; }

static int pending_assigns(void) {
    int n = 0;
    for (pend_t *p = g_head; p; p = p->next)
        if (p->type == MSG_ASSIGN_JOB) n++;
    return n;
}

/* ---------------- Section 9: draining ---------------- */

static void begin_drain(const char *how) {
    char t[32];
    tag(t, sizeof t);
    int active = (g_running_job >= 0 ? 1 : 0) + pending_assigns();

    if (g_draining) {
        log_line(t, "Already draining (%d active job%s). Waiting for %s to finish.",
                 active, active == 1 ? "" : "s", active == 1 ? "it" : "them");
        return;
    }
    g_draining = 1;
    log_line(t, "Draining initiated %s.", how);
    if (ctl_send(MSG_WORKER_DRAIN, NULL, 0) != 0) {
        log_line(t, "Could not notify scheduler of drain (not connected).");
    }
    if (active > 0) {
        log_line(t, "Finishing %d active job%s; no new jobs will be accepted.",
                 active, active == 1 ? "" : "s");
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

/* ---------------- Section 5C: kill while busy ---------------- */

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

/* A kill for a job we were sent but haven't started: drop it (and its binary)
 * from the queue and report it as cancelled. Returns 1 if found. */
static int cancel_pending_job(int64_t job_id) {
    pend_t *prev = NULL;
    for (pend_t *p = g_head; p; prev = p, p = p->next) {
        if (p->type != MSG_ASSIGN_JOB) continue;
        int transfer = 0;
        if (assign_job_id(p, &transfer) != job_id) continue;

        pend_t *after = p->next;
        if (transfer && after && after->type == MSG_BINARY_CHUNK &&
            strtoll((const char *)after->payload, NULL, 10) == job_id) {
            pend_t *nx = after->next;
            free(after->payload);
            free(after);
            after = nx;
        }
        if (prev) prev->next = after; else g_head = after;
        free(p->payload);
        free(p);
        g_tail = NULL;                         /* recompute tail */
        for (pend_t *q = g_head; q; q = q->next) g_tail = q;
        return 1;
    }
    return 0;
}

static int handle_incoming(uint32_t type, void *payload, uint32_t len,
                           int64_t running_job_id) {
    if (type != MSG_KILL_JOB) {
        pend_push(type, payload, len);     /* handle later, in order */
        return CTL_EV_NONE;
    }

    char t[32];
    tag(t, sizeof t);
    char idbuf[32] = "";
    size_t n = len < sizeof idbuf - 1 ? len : sizeof idbuf - 1;
    if (payload) memcpy(idbuf, payload, n);
    idbuf[n] = '\0';
    free(payload);
    int64_t jid = strtoll(idbuf, NULL, 10);

    if (jid > 0 && jid == running_job_id) {
        return CTL_EV_KILL_RUNNING;
    }
    if (jid > 0 && cancel_pending_job(jid)) {
        log_line(t, "Job %lld cancelled before it started (removed from local queue).",
                 (long long)jid);
        char res[128];
        int rn = snprintf(res, sizeof res, "%lld CANCELLED -1 Cancelled before start\n",
                          (long long)jid);
        ctl_send(MSG_JOB_RESULT, res, (uint32_t)rn);
        return CTL_EV_NONE;
    }
    log_line(t, "KILL_JOB for job %lld ignored (not running here; already finished?).",
             (long long)jid);
    return CTL_EV_NONE;
}

int ctl_wait(int64_t running_job_id, int timeout_ms) {
    ctl_service();
    if (g_conn_lost) return CTL_EV_CONN_LOST;

    struct pollfd pfd[2];
    int nfds = 0;
    pfd[nfds].fd = g_fd;          pfd[nfds].events = POLLIN; nfds++;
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
        return handle_incoming(type, payload, len, running_job_id);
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