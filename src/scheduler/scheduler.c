#include "sched_state.h"
#include "job_queue.h"
#include "worker_table.h"
#include "client_table.h"
#include "deps.h"
#include "cron.h"
#include "../common/log.h"
#include "../common/net.h"
#include "../common/protocol.h"
#include "../common/hash.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>

pthread_mutex_t g_state_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t  g_sched_cond;
sched_algo_t    g_sched_algo = OSN_SCHED_FIFO;
volatile int    g_running = 1;

typedef struct {
    uint16_t sched_port;
    uint16_t discovery_port;
    sched_algo_t algo;
} sched_cfg_t;

void sched_wakeup(void) {
    pthread_mutex_lock(&g_state_mutex);
    pthread_cond_signal(&g_sched_cond);
    pthread_mutex_unlock(&g_state_mutex);
}

static void usage(const char *prog) {
    fprintf(stderr, "Usage: %s <port> <FIFO|PRIORITY> [-discovery-port <port>]\n", prog);
}

static int parse_port(const char *s, uint16_t *out) {
    char *end = NULL;
    long v = strtol(s, &end, 10);
    if (!s || *s == '\0' || (end && *end != '\0') || v < 1 || v > 65535) {
        return -1;
    }
    *out = (uint16_t)v;
    return 0;
}

static int parse_args(int argc, char **argv, sched_cfg_t *cfg) {
    if (argc < 3) return -1;

    memset(cfg, 0, sizeof *cfg);
    cfg->discovery_port = DEFAULT_DISCOVERY_PORT;

    if (parse_port(argv[1], &cfg->sched_port) != 0) {
        fprintf(stderr, "error: invalid port '%s'\n", argv[1]);
        return -1;
    }

    if (strcmp(argv[2], "FIFO") == 0) {
        cfg->algo = OSN_SCHED_FIFO;
    } else if (strcmp(argv[2], "PRIORITY") == 0) {
        cfg->algo = OSN_SCHED_PRIORITY;
    } else {
        fprintf(stderr, "error: scheduling algorithm must be FIFO or PRIORITY (got '%s')\n", argv[2]);
        return -1;
    }

    for (int i = 3; i < argc; i++) {
        if (strcmp(argv[i], "-discovery-port") == 0 && i + 1 < argc) {
            if (parse_port(argv[++i], &cfg->discovery_port) != 0) {
                fprintf(stderr, "error: invalid discovery port '%s'\n", argv[i]);
                return -1;
            }
        } else {
            fprintf(stderr, "error: unknown/incomplete arg '%s'\n", argv[i]);
            return -1;
        }
    }
    return 0;
}

static void *discovery_thread(void *arg) {
    const sched_cfg_t *cfg = (const sched_cfg_t *)arg;

    int udp_fd = udp_socket(cfg->discovery_port, 0);
    if (udp_fd < 0) {
        log_line("SCHEDULER", "Discovery UDP bind(%u) failed: %s",
                 (unsigned)cfg->discovery_port, strerror(errno));
        return NULL;
    }

    log_line("SCHEDULER", "Discovery responder listening on UDP port %u.",
             (unsigned)cfg->discovery_port);

    char buf[256];
    while (g_running) {
        struct sockaddr_in peer;
        socklen_t peer_len = sizeof peer;
        ssize_t n = recvfrom(udp_fd, buf, sizeof(buf) - 1, 0,
                             (struct sockaddr *)&peer, &peer_len);
        if (n < 0) {
            if (errno == EINTR) continue;
            log_line("SCHEDULER", "Discovery recvfrom failed: %s", strerror(errno));
            continue;
        }
        buf[n] = '\0';

        if (strncmp(buf, "DISCOVER", 8) == 0) {
            char peer_ip[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &peer.sin_addr, peer_ip, sizeof peer_ip);

            char reply[128];
            int rlen = snprintf(reply, sizeof reply, "OSN %u\n",
                                (unsigned)cfg->sched_port);

            if (sendto(udp_fd, reply, (size_t)rlen, 0,
                       (struct sockaddr *)&peer, peer_len) < 0) {
                log_line("SCHEDULER", "Discovery sendto(%s:%u) failed: %s",
                         peer_ip, ntohs(peer.sin_port), strerror(errno));
            } else {
                log_line("SCHEDULER", "Discovery reply to %s:%u -> port %u",
                         peer_ip, ntohs(peer.sin_port), (unsigned)cfg->sched_port);
            }
        }
    }

    close(udp_fd);
    return NULL;
}

static int read_binary_file(const char *path, unsigned char **out_buf, size_t *out_len) {
    *out_buf = NULL;
    *out_len = 0;

    int fd = open(path, O_RDONLY);
    if (fd < 0) return -1;

    struct stat st;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
        (uint64_t)st.st_size > (uint64_t)(MAX_MSG - 64)) {
        close(fd);
        return -1;
    }

    size_t sz = (size_t)st.st_size;
    unsigned char *buf = malloc(sz ? sz : 1);
    if (!buf) {
        close(fd);
        return -1;
    }

    size_t off = 0;
    while (off < sz) {
        ssize_t r = read(fd, buf + off, sz - off);
        if (r < 0) {
            if (errno == EINTR) continue;
            free(buf);
            close(fd);
            return -1;
        }
        if (r == 0) break;
        off += (size_t)r;
    }
    close(fd);

    if (off != sz) {
        free(buf);
        return -1;
    }

    *out_buf = buf;
    *out_len = sz;
    return 0;
}

typedef struct {
    uint64_t job_id;
    int cores;
    uint64_t ram_mb;
    int time_sec;
    int prio;
    int eff_prio;
    int gpu;
    int wire_transfer;
    int attempt;
    int has_hash;
    char binary_hash[HASH_HEX_LEN + 1];
    char username[MAX_NAME];
    char src_path[PATH_MAX];
    char cmd[MAX_CMD];
    int worker_slot;
    int worker_id;
    char reason[128];
    char *ckpt;
    size_t ckpt_len;
    uint32_t ckpt_seq;
} dispatch_plan_t;

typedef struct {
    uint64_t skipped_id;
    uint64_t rival_id;
} quota_skip_pair_t;

typedef struct {
    quota_skip_pair_t *items;
    size_t count;
    size_t cap;
} quota_skip_log_t;

static void prune_quota_skips_locked(quota_skip_log_t *ql, int cluster_cores) {
    size_t w = 0;
    for (size_t i = 0; i < ql->count; i++) {
        const sched_job_t *sj = jq_find_locked(ql->items[i].skipped_id);
        const sched_job_t *rj = jq_find_locked(ql->items[i].rival_id);
        if (!sj || sj->state != JOB_QUEUED) continue;
        if (!rj || rj->state != JOB_QUEUED) continue;
        if (cluster_cores <= 0 ||
            jq_user_running_cores_locked(sj->username) * 2 <= cluster_cores) {
            continue;
        }
        ql->items[w++] = ql->items[i];
    }
    ql->count = w;
}

static int record_quota_skip_locked(quota_skip_log_t *ql,
                                    uint64_t skipped_id, uint64_t rival_id) {
    for (size_t i = 0; i < ql->count; i++) {
        if (ql->items[i].skipped_id == skipped_id &&
            ql->items[i].rival_id == rival_id) {
            return 0; /* already logged */
        }
    }
    if (ql->count >= ql->cap) {
        size_t ncap = ql->cap ? ql->cap * 2 : 32;
        quota_skip_pair_t *tmp = realloc(ql->items, ncap * sizeof *tmp);
        if (!tmp) return 1; /* still allow logging if OOM */
        ql->items = tmp;
        ql->cap = ncap;
    }
    ql->items[ql->count].skipped_id = skipped_id;
    ql->items[ql->count].rival_id = rival_id;
    ql->count++;
    return 1;
}

static void *scheduler_loop_thread(void *arg) {
    (void)arg;
    quota_skip_log_t qlog = { NULL, 0, 0 };

    pthread_mutex_lock(&g_state_mutex);
    while (g_running) {
        pthread_mutex_unlock(&g_state_mutex);
        deps_resolve();
        cron_tick();          /* Section 12: inject due cron copies (~once a second) */
        pthread_mutex_lock(&g_state_mutex);

        struct timespec now;
        clock_gettime(CLOCK_MONOTONIC, &now);

        /*  Order QUEUED jobs according to scheduling algorithm. */
        jq_sort_queued_locked(g_sched_algo, now);
        int cluster_cores = wt_total_live_cores_locked();
        prune_quota_skips_locked(&qlog, cluster_cores);

        size_t idx = 0;
        while (idx < jq_queued_count_locked()) {
            uint64_t jid = jq_queued_id_at_locked(idx);
            sched_job_t *job = jq_find_locked(jid);
            if (!job || job->state != JOB_QUEUED) {
                if (job && jq_state_is_terminal(job->state) && !job->release_pending) {
                    jq_free_ckpt_locked(job);
                }
                jq_remove_queued_at_locked(idx);
                continue;
            }

            /* Order of Scheduling Decisions step 1: Preempted-job hold (Section 10). */
            if (job->preempt_hold_for != 0) {
                const sched_job_t *holder = jq_find_locked(job->preempt_hold_for);
                if (holder && holder->state == JOB_QUEUED) {
                    idx++;
                    continue;
                }
                job->preempt_hold_for = 0;
            }

            /* Order of Scheduling Decisions step 2: Fair-share user quota (Section 11). */
            uint64_t rival_id = 0;
            char rival_user[MAX_NAME] = "";
            if (jq_quota_should_skip_locked(idx, cluster_cores, &rival_id,
                                            rival_user, sizeof rival_user)) {
                if (job->preempt_target_worker != 0) {
                    jq_release_preemption_hold_locked(job->job_id);
                }
                if (record_quota_skip_locked(&qlog, job->job_id, rival_id)) {
                    log_line("SCHEDULER",
                             "Skipping Job %llu (user %s, quota exceeded) in favor of Job %llu (user %s)",
                             (unsigned long long)job->job_id, job->username,
                             (unsigned long long)rival_id, rival_user);
                }
                idx++;
                continue;
            }

            /* Order of Scheduling Decisions steps 3-4: Match & choose ALIVE worker. */
            char reason[128];
            int wslot = wt_find_best_worker_locked(job->cores, job->ram_mb,
                                                   job->gpu, job->job_id,
                                                   job->has_hash ? job->binary_hash : NULL,
                                                   reason, sizeof reason);
            if (wslot < 0) {
                /* Order of Scheduling Decisions step 5(a): Priority-1 job tries preemption. */
                if (job->prio == 1) {
                    uint64_t victim_ids[MAX_WORKERS];
                    int victim_prios[MAX_WORKERS];
                    int nvictims = 0;
                    int target_wid = -1;
                    uint64_t p1_jid = job->job_id;
                    if (wt_prepare_preemption_locked(p1_jid, job->cores, job->ram_mb,
                                                     job->gpu, job->preemptible,
                                                     &target_wid, victim_ids,
                                                     victim_prios, &nvictims,
                                                     MAX_WORKERS)) {
                        pthread_mutex_unlock(&g_state_mutex);

                        int failed_kills = 0;
                        for (int m = 0; m < nvictims; m++) {
                            log_line("SCHEDULER",
                                     "Preempting Job %llu (prio %d) on Worker %d for Priority-1 Job %llu",
                                     (unsigned long long)victim_ids[m], victim_prios[m],
                                     target_wid, (unsigned long long)p1_jid);
                            if (wt_send_preempt(target_wid, victim_ids[m]) != 0) {
                                pthread_mutex_lock(&g_state_mutex);
                                sched_job_t *vj = jq_find_locked(victim_ids[m]);
                                if (vj && vj->state == JOB_RUNNING &&
                                    vj->preempt_hold_for == p1_jid) {
                                    vj->preempt_pending = 0;
                                    vj->preempt_hold_for = 0;
                                }
                                pthread_mutex_unlock(&g_state_mutex);
                                failed_kills++;
                            }
                        }
                        if (failed_kills == nvictims) {
                            jq_release_preemption_hold(p1_jid);
                        }

                        pthread_mutex_lock(&g_state_mutex);
                        cluster_cores = wt_total_live_cores_locked();
                        prune_quota_skips_locked(&qlog, cluster_cores);
                        if (g_sched_algo == OSN_SCHED_FIFO) {
                            break;
                        }
                        idx++;
                        continue;
                    }
                }

                if (g_sched_algo == OSN_SCHED_FIFO) {
                    break; /* Oldest job blocks everything behind it under FIFO. */
                }
                idx++; /* Under PRIORITY, move on to next job. */
                continue;
            }

            sched_worker_t *w = wt_get_slot_locked(wslot);
            if (!w) {
                idx++;
                continue;
            }

            /* Copy checkpoint bytes before mutating job/worker state so OOM never
             * drops a checkpoint or dispatches a job without its saved state. */
            char *ckpt_copy = NULL;
            size_t ckpt_len_copy = 0;
            uint32_t ckpt_seq_copy = 0;
            if (job->ckpt && job->ckpt_len > 0) {
                ckpt_copy = malloc(job->ckpt_len);
                if (!ckpt_copy) {
                    idx++;
                    continue;
                }
                memcpy(ckpt_copy, job->ckpt, job->ckpt_len);
                ckpt_len_copy = job->ckpt_len;
                ckpt_seq_copy = job->ckpt_seq;
            }

            /* Determine whether we need a full binary transfer (1), cache hit (2), or none (0). */
            int wire_transfer = 0;
            if (job->transfer) {
                if (job->has_hash && wt_worker_has_hash_locked(wslot, job->binary_hash)) {
                    wire_transfer = 2;
                } else {
                    wire_transfer = 1;
                }
            }

            /* Atomically reserve worker resources and transition job to RUNNING. */
            w->free_cores -= job->cores;
            w->free_ram_mb -= job->ram_mb;
            w->free_gpu -= job->gpu;
            w->running_jobs++;

            jq_remove_queued_at_locked(idx);
            job->state = JOB_RUNNING;
            job->worker_id = w->worker_id;

            dispatch_plan_t plan;
            memset(&plan, 0, sizeof plan);
            plan.job_id = job->job_id;
            plan.cores = job->cores;
            plan.ram_mb = job->ram_mb;
            plan.time_sec = job->time_sec;
            plan.prio = job->prio;
            plan.eff_prio = jq_effective_prio(job, now);
            plan.gpu = job->gpu;
            plan.wire_transfer = wire_transfer;
            plan.attempt = job->attempt;
            plan.has_hash = job->has_hash;
            if (job->has_hash) {
                memcpy(plan.binary_hash, job->binary_hash, sizeof plan.binary_hash);
            }
            snprintf(plan.username, sizeof plan.username, "%s", job->username);
            snprintf(plan.src_path, sizeof plan.src_path, "%s", job->src_path);
            snprintf(plan.cmd, sizeof plan.cmd, "%s", job->cmd);
            plan.worker_slot = wslot;
            plan.worker_id = w->worker_id;
            snprintf(plan.reason, sizeof plan.reason, "%s", reason);
            plan.ckpt = ckpt_copy;
            plan.ckpt_len = ckpt_len_copy;
            plan.ckpt_seq = ckpt_seq_copy;

            /* Release g_state_mutex before disk/network I/O so status/nodes never block. */
            pthread_mutex_unlock(&g_state_mutex);

            unsigned char *bin = NULL;
            size_t bin_len = 0;
            if (plan.wire_transfer == 1) {
                if (read_binary_file(plan.src_path, &bin, &bin_len) != 0) {
                    free(plan.ckpt);
                    plan.ckpt = NULL;
                    pthread_mutex_lock(&g_state_mutex);
                    sched_job_t *j2 = jq_find_locked(plan.job_id);
                    sched_worker_t *w2 = wt_get_slot_locked(plan.worker_slot);
                    if (w2 && w2->worker_id == plan.worker_id && w2->state != WORKER_DEAD) {
                        w2->free_cores += plan.cores;
                        w2->free_ram_mb += plan.ram_mb;
                        w2->free_gpu += plan.gpu;
                        if (w2->running_jobs > 0) w2->running_jobs--;
                    }
                    int failed = 0;
                    if (j2 && j2->state == JOB_RUNNING && j2->worker_id == plan.worker_id) {
                        j2->state = JOB_FAILED;
                        j2->worker_id = -1;
                        j2->migrated_from = 0;
                        snprintf(j2->diagnosis, sizeof j2->diagnosis,
                                 "Scheduler could not read binary '%.180s'", plan.src_path);
                        jq_free_ckpt_locked(j2);
                        failed = 1;
                    } else if (j2 && j2->state == JOB_CANCELLED && j2->release_pending &&
                               j2->worker_id == plan.worker_id) {
                        j2->release_pending = 0;   /* cancelled meanwhile; worker never got it */
                        j2->migrated_from = 0;
                        jq_free_ckpt_locked(j2);
                    }
                    if (jq_release_preemption_hold_locked(plan.job_id) > 0) {
                        pthread_cond_signal(&g_sched_cond);
                    }
                    pthread_mutex_unlock(&g_state_mutex);

                    if (failed) {
                        log_line("SCHEDULER", "Job %llu RUNNING -> FAILED (unreadable binary '%s')",
                                 (unsigned long long)plan.job_id, plan.src_path);
                        char ev[256];
                        snprintf(ev, sizeof ev,
                                 "[Event] Job %llu FAILED. Reason: Could not read binary.\n",
                                 (unsigned long long)plan.job_id);
                        ct_send_event(plan.username, ev);
                        ct_finish_log_followers(plan.job_id);  /* end any `logs -f` */
                        deps_resolve();                         /* Section 8 */
                    }

                    pthread_mutex_lock(&g_state_mutex);
                    cluster_cores = wt_total_live_cores_locked();
                    prune_quota_skips_locked(&qlog, cluster_cores);
                    idx = 0;
                    continue;
                }
                if (hash_bytes_hex(bin, bin_len, plan.binary_hash) == 0) {
                    plan.has_hash = 1;
                }
            }

            if (g_sched_algo == OSN_SCHED_PRIORITY) {
                log_line("SCHEDULER", "Job %llu (prio %d, eff %d) -> Worker %d (%s)",
                         (unsigned long long)plan.job_id, plan.prio, plan.eff_prio,
                         plan.worker_id, plan.reason);
            } else {
                log_line("SCHEDULER", "Job %llu -> Worker %d (%s)",
                         (unsigned long long)plan.job_id, plan.worker_id, plan.reason);
            }
            log_line("SCHEDULER", "Job %llu QUEUED -> RUNNING on Worker %d",
                     (unsigned long long)plan.job_id, plan.worker_id);

            /* Push RUNNING event before sending MSG_ASSIGN_JOB so it never arrives after COMPLETED. */
            char run_ev[160];
            if (plan.attempt > 1) {
                snprintf(run_ev, sizeof run_ev,
                         "[Event] Job %llu (attempt %d) RUNNING on Worker %d.\n",
                         (unsigned long long)plan.job_id, plan.attempt, plan.worker_id);
            } else {
                snprintf(run_ev, sizeof run_ev,
                         "[Event] Job %llu RUNNING on Worker %d.\n",
                         (unsigned long long)plan.job_id, plan.worker_id);
            }
            ct_send_event(plan.username, run_ev);

            char assign[MAX_CMD + 256];
            int an;
            if (plan.wire_transfer > 0 && plan.has_hash) {
                an = snprintf(assign, sizeof assign,
                              "%llu %d %llu %d %d %d %d %s\n%s\n",
                              (unsigned long long)plan.job_id,
                              plan.cores,
                              (unsigned long long)plan.ram_mb,
                              plan.time_sec,
                              plan.prio,
                              plan.gpu,
                              plan.wire_transfer,
                              plan.binary_hash,
                              plan.cmd);
            } else {
                an = snprintf(assign, sizeof assign,
                              "%llu %d %llu %d %d %d %d\n%s\n",
                              (unsigned long long)plan.job_id,
                              plan.cores,
                              (unsigned long long)plan.ram_mb,
                              plan.time_sec,
                              plan.prio,
                              plan.gpu,
                              plan.wire_transfer,
                              plan.cmd);
            }

            int send_rc = -1;
            if (an > 0 && (size_t)an < sizeof assign) {
                send_rc = wt_send_job(plan.worker_slot, plan.worker_id,
                                      assign, (size_t)an, plan.job_id,
                                      bin, bin_len,
                                      plan.ckpt, plan.ckpt_len, plan.ckpt_seq);
            }
            free(bin);
            free(plan.ckpt);
            plan.ckpt = NULL;

            if (send_rc == 0) {
                int rekill = 0;
                pthread_mutex_lock(&g_state_mutex);
                sched_job_t *jc = jq_find_locked(plan.job_id);
                if (jc) {
                    jc->migrated_from = 0;
                }
                if (jc && plan.has_hash) {
                    memcpy(jc->binary_hash, plan.binary_hash, sizeof jc->binary_hash);
                    jc->has_hash = 1;
                }
                if (plan.wire_transfer == 1 && plan.has_hash) {
                    sched_worker_t *wk = wt_get_slot_locked(plan.worker_slot);
                    if (wk && wk->worker_id == plan.worker_id && wk->state != WORKER_DEAD) {
                        wt_worker_add_hash_locked(plan.worker_slot, plan.binary_hash);
                    }
                }
                if (jq_release_preemption_hold_locked(plan.job_id) > 0) {
                    pthread_cond_signal(&g_sched_cond);
                }
                if (jc && jc->state == JOB_CANCELLED && jc->release_pending &&
                    jc->worker_id == plan.worker_id) {
                    rekill = 1;
                }
                pthread_mutex_unlock(&g_state_mutex);

                if (plan.ckpt_len > 0) {
                    log_line("SCHEDULER",
                             "Job %llu: sent checkpoint #%u (%zu bytes) -> Worker %d",
                             (unsigned long long)plan.job_id, plan.ckpt_seq,
                             plan.ckpt_len, plan.worker_id);
                }

                if (plan.wire_transfer == 1 && plan.has_hash) {
                    log_line("SCHEDULER",
                             "Job %llu: sent %s (%zu bytes, sha256 %.8s...) -> Worker %d",
                             (unsigned long long)plan.job_id, plan.src_path, bin_len,
                             plan.binary_hash, plan.worker_id);
                } else if (plan.wire_transfer == 2 && plan.has_hash) {
                    log_line("SCHEDULER",
                             "Job %llu: %s already cached (sha256 %.8s...) on Worker %d, not sending",
                             (unsigned long long)plan.job_id, plan.src_path,
                             plan.binary_hash, plan.worker_id);
                }
                if (rekill) wt_send_kill(plan.worker_id, plan.job_id);
            }

            if (send_rc != 0) {
                pthread_mutex_lock(&g_state_mutex);
                sched_job_t *j2 = jq_find_locked(plan.job_id);
                sched_worker_t *w2 = wt_get_slot_locked(plan.worker_slot);
                if (w2 && w2->worker_id == plan.worker_id && w2->state != WORKER_DEAD) {
                    w2->free_cores += plan.cores;
                    w2->free_ram_mb += plan.ram_mb;
                    w2->free_gpu += plan.gpu;
                    if (w2->running_jobs > 0) w2->running_jobs--;
                }
                if (j2 && j2->state == JOB_RUNNING && j2->worker_id == plan.worker_id) {
                    jq_requeue_locked(plan.job_id);
                }
                /* Cancelled meanwhile: resources were just returned above and the
                 * worker never got the job, so no confirmation will come. */
                if (j2 && j2->state == JOB_CANCELLED && j2->release_pending &&
                    j2->worker_id == plan.worker_id) {
                    j2->release_pending = 0;
                    j2->migrate_pending = 0;
                    jq_free_ckpt_locked(j2);
                }
                if (jq_release_preemption_hold_locked(plan.job_id) > 0) {
                    pthread_cond_signal(&g_sched_cond);
                }
                pthread_mutex_unlock(&g_state_mutex);

                log_line("SCHEDULER", "Job %llu dispatch to Worker %d failed -> moved back to QUEUED",
                         (unsigned long long)plan.job_id, plan.worker_id);
                char ev[160];
                snprintf(ev, sizeof ev,
                         "[Event] Job %llu dispatch to Worker %d failed, moved back to QUEUED.\n",
                         (unsigned long long)plan.job_id, plan.worker_id);
                ct_send_event(plan.username, ev);
            }

            pthread_mutex_lock(&g_state_mutex);
            cluster_cores = wt_total_live_cores_locked();
            prune_quota_skips_locked(&qlog, cluster_cores);
            idx = 0; /* Re-scan from top after unlocking. */
        }

        if (!g_running) break;

        struct timespec wake;
#ifdef __APPLE__
        clock_gettime(CLOCK_REALTIME, &wake);   
#else
        clock_gettime(CLOCK_MONOTONIC, &wake);
#endif
        wake.tv_sec += 1;
        pthread_cond_timedwait(&g_sched_cond, &g_state_mutex, &wake);
    }
    pthread_mutex_unlock(&g_state_mutex);
    free(qlog.items);
    return NULL;
}

static void *heartbeat_checker_thread(void *arg) {
    (void)arg;
    while (g_running) {
        struct timespec ts = { 0, 500 * 1000 * 1000L };
        nanosleep(&ts, NULL);
        if (!g_running) break;
        wt_check_heartbeats();
    }
    return NULL;
}

static int valid_username(const char *s) {
    size_t n = strlen(s);
    if (n < 1 || n > 31) return 0;
    for (size_t i = 0; i < n; i++) {
        char ch = s[i];
        if (!(isalnum((unsigned char)ch) || ch == '_' || ch == '-' || ch == '.')) {
            return 0;
        }
    }
    return 1;
}

static void *handle_connection(void *arg) {
    pthread_detach(pthread_self());
    int fd = *(int *)arg;
    free(arg);

    uint32_t type = 0, len = 0;
    void *payload = NULL;
    if (recv_msg(fd, &type, &payload, &len) != 0) {
        free(payload);
        close(fd);
        return NULL;
    }

    if (type == MSG_CLIENT_LOGIN) {
        char *ubuf = strndup(payload ? (const char *)payload : "", len);
        free(payload);
        if (!ubuf) { close(fd); return NULL; }
        ubuf[strcspn(ubuf, "\r\n")] = '\0';
        if (!valid_username(ubuf)) {
            log_line("SCHEDULER", "Rejected client with invalid username.");
            const char *err = "Invalid username.\n";
            send_msg(fd, MSG_ERROR, err, (uint32_t)strlen(err));
            free(ubuf);
            close(fd);
            return NULL;
        }
        char username[MAX_NAME];
        snprintf(username, sizeof username, "%s", ubuf);
        free(ubuf);
        handle_client_session(fd, username);
    } else if (type == MSG_WORKER_REGISTER) {
        char *rbuf = strndup(payload ? (const char *)payload : "", len);
        free(payload);
        if (!rbuf) { close(fd); return NULL; }
        int cores = -1, gpu = 0;
        unsigned long long ram_mb = 0;
        if (sscanf(rbuf, "%d %llu %d", &cores, &ram_mb, &gpu) < 2 ||
            cores < 1 || ram_mb == 0 || gpu < 0) {
            log_line("SCHEDULER", "Rejected worker with invalid registration '%s'.", rbuf);
            free(rbuf);
            close(fd);
            return NULL;
        }
        free(rbuf);
        handle_worker_session(fd, cores, (uint64_t)ram_mb, gpu);
    } else {
        log_line("SCHEDULER", "Unexpected initial message type %u on fd %d; closing.",
                 (unsigned)type, fd);
        free(payload);
        close(fd);
    }

    return NULL;
}

int main(int argc, char **argv) {
    sched_cfg_t cfg;
    if (parse_args(argc, argv, &cfg) != 0) {
        usage(argv[0]);
        return 2;
    }

    signal(SIGPIPE, SIG_IGN);

    g_sched_algo = cfg.algo;

    pthread_condattr_t cattr;
    pthread_condattr_init(&cattr);
#ifndef __APPLE__
    pthread_condattr_setclock(&cattr, CLOCK_MONOTONIC);   /* not available on macOS */
#endif
    pthread_cond_init(&g_sched_cond, &cattr);
    pthread_condattr_destroy(&cattr);

    jq_init();
    wt_init();
    ct_init();

    log_line("SCHEDULER", "Started on port %u. Algorithm: %s",
             (unsigned)cfg.sched_port,
             cfg.algo == OSN_SCHED_FIFO ? "FIFO" : "PRIORITY");

    int listen_fd = tcp_listen(cfg.sched_port, 64);
    if (listen_fd < 0) {
        log_line("SCHEDULER", "tcp_listen(%u) failed: %s",
                 (unsigned)cfg.sched_port, strerror(errno));
        return 1;
    }

    pthread_t disc_tid;
    if (pthread_create(&disc_tid, NULL, discovery_thread, &cfg) != 0) {
        log_line("SCHEDULER", "Failed to start discovery thread: %s", strerror(errno));
        close(listen_fd);
        return 1;
    }
    pthread_detach(disc_tid);

    pthread_t sched_tid;
    if (pthread_create(&sched_tid, NULL, scheduler_loop_thread, NULL) != 0) {
        log_line("SCHEDULER", "Failed to start scheduler loop thread: %s", strerror(errno));
        close(listen_fd);
        return 1;
    }
    pthread_detach(sched_tid);

    pthread_t hb_tid;
    if (pthread_create(&hb_tid, NULL, heartbeat_checker_thread, NULL) != 0) {
        log_line("SCHEDULER", "Failed to start heartbeat checker thread: %s", strerror(errno));
        close(listen_fd);
        return 1;
    }
    pthread_detach(hb_tid);

    log_line("SCHEDULER", "Listening for incoming connections...");

    for (;;) {
        struct sockaddr_in peer;
        socklen_t plen = sizeof peer;
        int new_fd = accept(listen_fd, (struct sockaddr *)&peer, &plen);
        if (new_fd < 0) {
            if (errno == EINTR) continue;
            log_line("SCHEDULER", "accept() failed: %s", strerror(errno));
            continue;
        }

        int *fd_ptr = malloc(sizeof(int));
        if (!fd_ptr) {
            close(new_fd);
            continue;
        }
        *fd_ptr = new_fd;

        pthread_t tid;
        if (pthread_create(&tid, NULL, handle_connection, fd_ptr) != 0) {
            log_line("SCHEDULER", "pthread_create() failed: %s", strerror(errno));
            free(fd_ptr);
            close(new_fd);
        }
    }

    return 0;
}