#include "client_table.h"
#include "job_queue.h"
#include "worker_table.h"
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

void ct_destroy(void) {
    pthread_mutex_lock(&g_clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].fd >= 0) {
            close(g_clients[i].fd);
            g_clients[i].fd = -1;
        }
        pthread_mutex_destroy(&g_clients[i].send_mutex);
    }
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

void ct_forward_log_chunk(uint64_t job_id, const char *payload, uint32_t len) {
    if (!payload || len == 0) return;
    int slots[MAX_CLIENTS];
    int cids[MAX_CLIENTS];
    int count = 0;

    pthread_mutex_lock(&g_clients_mutex);
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].in_use && g_clients[i].following_job_id == job_id) {
            slots[count] = i;
            cids[count] = g_clients[i].client_id;
            count++;
        }
    }
    pthread_mutex_unlock(&g_clients_mutex);

    for (int i = 0; i < count; i++) {
        send_to_slot(slots[i], cids[i], MSG_LOGS_CHUNK, payload, len);
    }
}

void ct_finish_log_followers(uint64_t job_id) {
    int slots[MAX_CLIENTS];
    int cids[MAX_CLIENTS];
    int count = 0;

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
        send_to_slot(slots[i], cids[i], MSG_LOGS_END, NULL, 0);
    }
}

static int parse_and_submit(const char *username, const char *payload, uint32_t len, uint64_t *out_job_id, submit_result_t *out_res) {
    *out_job_id = 0;
    *out_res = SUBMIT_BAD_REQUEST;

    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return -1;

    char *nl = strchr(buf, '\n');
    if (!nl) { free(buf); return -1; }
    *nl = '\0';
    char *cmdline = nl + 1;

    int cores = -1, tsec = -1, prio = -1, gpu = 0, transfer = 0;
    long ram = -1;
    if (sscanf(buf, "%d %ld %d %d %d %d", &cores, &ram, &tsec, &prio, &gpu, &transfer) != 6) {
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

    *out_res = jq_submit(cores, (uint64_t)ram, tsec, prio, gpu, transfer,
                         username, src_path, worker_cmd, out_job_id);
    free(buf);
    return 0;
}

static void handle_logs_request(int slot, int client_id, const char *username,
                                const char *payload, uint32_t len) {
    char *buf = strndup(payload ? payload : "", len);
    if (!buf) return;
    unsigned long long jid = 0;
    int follow = 0;
    if (sscanf(buf, "%llu %d", &jid, &follow) < 1 || jid == 0) {
        free(buf);
        const char *err = "Invalid logs request.\n";
        send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)strlen(err));
        return;
    }
    free(buf);

    if (follow == 2) {
        pthread_mutex_lock(&g_clients_mutex);
        if (g_clients[slot].in_use && g_clients[slot].client_id == client_id) {
            g_clients[slot].following_job_id = 0;
        }
        pthread_mutex_unlock(&g_clients_mutex);
        return;
    }

    log_line("SCHEDULER", "Client '%s' requesting job %llu logs%s",
             username, jid, follow ? " (-f)" : "");

    char *snap = NULL;
    size_t snap_len = 0;
    job_state_t jstate = JOB_QUEUED;
    if (jq_get_logs_snapshot((uint64_t)jid, &snap, &snap_len, &jstate) != 0) {
        char err[96];
        int en = snprintf(err, sizeof err, "Job %llu not found.\n", jid);
        send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)en);
        return;
    }

    if (snap_len > 0 && snap) {
        char hdr[32];
        int hlen = snprintf(hdr, sizeof hdr, "%llu\n", jid);
        size_t off = 0;
        size_t max_chunk = (size_t)MAX_MSG - (size_t)hlen - 16;
        while (off < snap_len) {
            size_t part = snap_len - off;
            if (part > max_chunk) part = max_chunk;
            char *chunk = malloc((size_t)hlen + part);
            if (chunk) {
                memcpy(chunk, hdr, (size_t)hlen);
                memcpy(chunk + hlen, snap + off, part);
                send_to_slot(slot, client_id, MSG_LOGS_CHUNK, chunk, (uint32_t)((size_t)hlen + part));
                free(chunk);
            }
            off += part;
        }
    }
    free(snap);

    int terminal = (jstate == JOB_COMPLETED || jstate == JOB_FAILED ||
                    jstate == JOB_CANCELLED || jstate == JOB_FAILED_PERMANENT);
    if (!follow || terminal) {
        send_to_slot(slot, client_id, MSG_LOGS_END, NULL, 0);
        return;
    }

    pthread_mutex_lock(&g_clients_mutex);
    if (g_clients[slot].in_use && g_clients[slot].client_id == client_id) {
        g_clients[slot].following_job_id = (uint64_t)jid;
    }
    pthread_mutex_unlock(&g_clients_mutex);

    /* Re-check in case job finished while we were registering follower. */
    if (jq_get_status((uint64_t)jid, &jstate, NULL, NULL, 0) == 0) {
        if (jstate == JOB_COMPLETED || jstate == JOB_FAILED ||
            jstate == JOB_CANCELLED || jstate == JOB_FAILED_PERMANENT) {
            pthread_mutex_lock(&g_clients_mutex);
            if (g_clients[slot].in_use && g_clients[slot].client_id == client_id &&
                g_clients[slot].following_job_id == (uint64_t)jid) {
                g_clients[slot].following_job_id = 0;
            }
            pthread_mutex_unlock(&g_clients_mutex);
            send_to_slot(slot, client_id, MSG_LOGS_END, NULL, 0);
        }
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
                if (jid > 0 && jq_get_status((uint64_t)jid, &jstate, &wid, owner, sizeof owner) == 0) {
                    char wstr[32];
                    if (wid >= 0) snprintf(wstr, sizeof wstr, "%d", wid);
                    else snprintf(wstr, sizeof wstr, "None");

                    char resp[192];
                    int rn = snprintf(resp, sizeof resp, "%llu %s %s %s\n",
                                      jid, osn_job_state_name(jstate), wstr, owner);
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
                parse_and_submit(username, (const char *)payload, len, &job_id, &sres);

                char ack[64];
                int an = snprintf(ack, sizeof ack, "%d %llu\n",
                                  (int)sres, (unsigned long long)job_id);
                send_to_slot(slot, client_id, MSG_SUBMIT_ACK, ack, (uint32_t)an);

                if (sres == SUBMIT_OK) {
                    log_line("SCHEDULER", "Job %llu SUBMITTED by %s",
                             (unsigned long long)job_id, username);
                    sched_wakeup();
                } else if (sres == SUBMIT_QUEUE_FULL) {
                    log_line("SCHEDULER", "Submit from '%s' rejected: QUEUE_FULL", username);
                } else {
                    log_line("SCHEDULER", "Submit from '%s' rejected: BAD_REQUEST", username);
                }
                break;
            }
            case MSG_LOGS_REQ:
                handle_logs_request(slot, client_id, username, (const char *)payload, len);
                break;
            case MSG_CANCEL: {
                char *req = strndup(payload ? (const char *)payload : "", len);
                char *end = NULL;
                unsigned long long jid = req ? strtoull(req, &end, 10) : 0;
                while (end && (*end == ' ' || *end == '\t' || *end == '\r' || *end == '\n')) end++;
                if (!req || jid == 0 || !end || *end != '\0') {
                    const char *err = "Invalid cancel request.\n";
                    send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)strlen(err));
                    free(req);
                    break;
                }
                free(req);
                job_state_t previous = JOB_QUEUED;
                int worker_id = -1, cancelled = 0, forbidden = 0;
                char owner[MAX_NAME] = "";
                pthread_mutex_lock(&g_state_mutex);
                sched_job_t *job = jq_find_locked((uint64_t)jid);
                if (job && strcmp(job->username, username) != 0) forbidden = 1;
                else if (job && (worker_id = job->worker_id, jq_cancel_locked((uint64_t)jid, &previous) == 0)) {
                    snprintf(owner, sizeof owner, "%s", job->username);
                    cancelled = 1;
                    pthread_cond_signal(&g_sched_cond);
                }
                pthread_mutex_unlock(&g_state_mutex);
                if (!cancelled) {
                    char err[128];
                    int en = snprintf(err, sizeof err, forbidden ? "You may only cancel your own jobs.\n" : "Job %llu cannot be cancelled.\n", jid);
                    send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)en);
                    break;
                }
                if (previous == JOB_RUNNING && wt_kill_job(worker_id, (uint64_t)jid) != 0) {
                    pthread_mutex_lock(&g_state_mutex);
                    sched_job_t *job = jq_find_locked((uint64_t)jid);
                    if (job && job->state == JOB_CANCELLED) job->state = JOB_RUNNING;
                    pthread_mutex_unlock(&g_state_mutex);
                    const char *err = "Could not send cancellation to the worker.\n";
                    send_to_slot(slot, client_id, MSG_ERROR, err, (uint32_t)strlen(err));
                    log_line("SCHEDULER", "Failed to send cancellation for job %llu to worker %d", jid, worker_id);
                    break;
                }
                char ev[192];
                snprintf(ev, sizeof ev, "[Event] Job %llu %s -> CANCELLED (requested by %s).\n",
                         jid, osn_job_state_name(previous), username);
                ct_send_event(owner, ev);
                ct_finish_log_followers((uint64_t)jid);
                sched_wakeup();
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
