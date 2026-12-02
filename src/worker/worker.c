#include "../common/hash.h"
#include "../common/log.h"
#include "../common/net.h"
#include "../common/protocol.h"
#include "cache.h"
#include "discovery.h"
#include "sysinfo.h"
#include "jobrun.h"
#include "wlink.h"
#include "telemetry.h"
#include "control.h"
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* CLI Configuration */
typedef struct {
    int have_fallback;
    char fb_ip[64];
    uint16_t fb_port;
    uint16_t discovery_port;
    int cores;
    uint64_t ram_mb;
    int gpu;
} worker_cfg_t;

static void usage(const char *prog) {
    fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] -cores <n> -ram <MB> [-gpu <n>] [-discovery-port <port>]\n", prog);
}

static int parse_args(int argc, char **argv, worker_cfg_t *c) {
    memset(c, 0, sizeof *c);
    c->discovery_port = DEFAULT_DISCOVERY_PORT;
    c->cores = -1;
    c->ram_mb = 0;

    int i = 1;
    if (i < argc && argv[i][0] != '-') {
        snprintf(c->fb_ip, sizeof c->fb_ip, "%s", argv[i]);
        i++;
        if (i < argc && argv[i][0] != '-') {
            c->fb_port = (uint16_t)atoi(argv[i]);
            c->have_fallback = (c->fb_port != 0);
            i++;
        } else {
            fprintf(stderr, "error: scheduler_ip given without a port\n");
            return -1;
        }
    }

    for (; i < argc; i++) {
        if (!strcmp(argv[i], "-cores") && i + 1 < argc) {
            c->cores = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "-ram") && i + 1 < argc) {
            c->ram_mb = strtoull(argv[++i], NULL, 10);
        } else if (!strcmp(argv[i], "-gpu") && i + 1 < argc) {
            c->gpu = atoi(argv[++i]);
        } else if (!strcmp(argv[i], "-discovery-port") && i + 1 < argc) {
            c->discovery_port = (uint16_t)atoi(argv[++i]);
        } else {
            fprintf(stderr, "error: unknown/incomplete arg '%s'\n", argv[i]);
            return -1;
        }
    }

    if (c->cores < 1 || c->ram_mb == 0) {
        fprintf(stderr, "error: -cores and -ram are required\n");
        return -1;
    }
    return 0;
}

static void clamp_resources(worker_cfg_t *c) {
    long real_cores = sys_online_cores();
    if (c->cores > real_cores) {
        log_line("WORKER", "Clamping cores %d -> %ld (real online CPUs).", c->cores, real_cores);
        c->cores = (int)real_cores;
    }
    uint64_t real_ram = sys_total_ram_mb();
    if (real_ram > 0 && c->ram_mb > real_ram) {
        log_line("WORKER", "Clamping RAM %lluMB -> %lluMB (real physical RAM).", (unsigned long long)c->ram_mb, (unsigned long long)real_ram);
        c->ram_mb = real_ram;
    }
}

static int connect_and_register(const worker_cfg_t *c, int *worker_id) {
    char ip[64];
    uint16_t port;

    if (discover_scheduler(c->discovery_port, ip, sizeof ip, &port) != 0) {
        if (c->have_fallback) {
            snprintf(ip, sizeof ip, "%s", c->fb_ip);
            port = c->fb_port;
            log_line("WORKER", "No discovery reply, using fallback %s:%u", ip, (unsigned)port);
        } else {
            log_line("WORKER", "Discovery failed and no fallback address given. Exiting.");
            return -1;
        }
    }

    int fd = tcp_connect(ip, port);
    if (fd < 0) {
        log_line("WORKER", "Could not connect to scheduler %s:%u: %s", ip, (unsigned)port, strerror(errno));
        return -1;
    }

    char reg[64];
    int n = snprintf(reg, sizeof reg, "%d %llu %d\n", c->cores, (unsigned long long)c->ram_mb, c->gpu);
    if (send_msg(fd, MSG_WORKER_REGISTER, reg, (uint32_t)n) != 0) {
        log_line("WORKER", "Failed to send registration.");
        close(fd);
        return -1;
    }

    /* Expect MSG_WORKER_REGISTERED "<worker_id>\n". */
    uint32_t type, len;
    void *payload = NULL;
    int r = recv_msg(fd, &type, &payload, &len);
    if (r != 0 || type != MSG_WORKER_REGISTERED) {
        log_line("WORKER", "Did not receive a registration ack.");
        free(payload);
        close(fd);
        return -1;
    }
    *worker_id = atoi((char *)payload);
    free(payload);

    log_line("WORKER", "Registered with scheduler as Worker %d (advertised cores:%d ram:%lluMB gpu:%d).", *worker_id, c->cores, (unsigned long long)c->ram_mb, c->gpu);
    return fd;
}

static int parse_hex64(const char *s, char out[HASH_HEX_LEN + 1]) {
    if (!s) return -1;
    for (int i = 0; i < HASH_HEX_LEN; i++) {
        unsigned char c = (unsigned char)s[i];
        if (c >= '0' && c <= '9') out[i] = (char)c;
        else if (c >= 'a' && c <= 'f') out[i] = (char)c;
        else if (c >= 'A' && c <= 'F') out[i] = (char)(c - 'A' + 'a');
        else return -1;
    }
    if (s[HASH_HEX_LEN] != '\0') return -1;
    out[HASH_HEX_LEN] = '\0';
    return 0;
}

static int parse_assign(const char *payload, uint32_t len, job_spec_t *js) {
    memset(js, 0, sizeof *js);
    char *buf = strndup(payload, len);
    if (!buf) return -1;

    char *nl = strchr(buf, '\n');
    if (!nl) { free(buf); return -1; }
    *nl = '\0';
    char *cmdline = nl + 1;

    long long jid; int cores, tsec, prio, gpu, transfer; unsigned long long ram;
    int off = 0;
    if (sscanf(buf, "%lld %d %llu %d %d %d %d%n", &jid, &cores, &ram, &tsec, &prio, &gpu, &transfer, &off) != 7) {
        free(buf);
        return -1;
    }
    if (transfer < 0 || transfer > 2) {
        free(buf);
        return -1;
    }
    js->job_id = jid; js->cores = cores; js->ram_mb = ram;
    js->time_sec = tsec; js->prio = prio; js->gpu = gpu; js->transfer = transfer;

    const char *rest = buf + off;
    while (*rest == ' ' || *rest == '\t') rest++;
    if (*rest != '\0') {
        char htok[128];
        int hlen = 0;
        while (rest[hlen] && rest[hlen] != ' ' && rest[hlen] != '\t' && hlen < (int)sizeof htok - 1) {
            htok[hlen] = rest[hlen];
            hlen++;
        }
        htok[hlen] = '\0';
        if (parse_hex64(htok, js->hash) == 0) {
            js->has_hash = 1;
        }
    }
    if (js->transfer == 2 && !js->has_hash) {
        free(buf);
        return -1;
    }

    /* Second line: whitespace-separated argv. */
    char *cnl = strchr(cmdline, '\n');
    if (cnl) *cnl = '\0';

    int cap = 8;
    js->argv = calloc((size_t)cap, sizeof(char *));
    if (!js->argv) { free(buf); return -1; }
    js->argc = 0;
    char *save = NULL;
    for (char *tok = strtok_r(cmdline, " \t", &save); tok; tok = strtok_r(NULL, " \t", &save)) {
        if (js->argc + 1 >= cap) {
            cap *= 2;
            char **tmp = realloc(js->argv, (size_t)cap * sizeof(char *));
            if (!tmp) {
                jobrun_free_argv(js);
                free(buf);
                return -1;
            }
            js->argv = tmp;
        }
        js->argv[js->argc++] = strdup(tok);
    }
    js->argv[js->argc] = NULL;
    free(buf);
    if (js->argc == 0) {
        jobrun_free_argv(js);
        return -1;
    }
    return 0;
}

/* Context handed to a per-job thread. */
typedef struct {
    job_spec_t js;
    unsigned char *bin;
    size_t binlen;
    int is_root;
    int worker_id;
    int cache_pinned;
    char cache_hash[HASH_HEX_LEN + 1];
    char cached_path[PATH_MAX];
} job_ctx_t;

static void *job_thread(void *arg) {
    job_ctx_t *ctx = (job_ctx_t *)arg;
    int rc = jobrun_execute(&ctx->js, ctx->bin, ctx->binlen, ctx->cached_path[0] ? ctx->cached_path : NULL, ctx->is_root, ctx->worker_id);
    if (rc == -2 && ctx->js.transfer == 2 && ctx->cache_pinned) {
        cache_report_miss(ctx->worker_id, ctx->js.job_id, ctx->cache_hash);
    } else if (ctx->cache_pinned) {
        cache_release(ctx->worker_id, ctx->cache_hash);
    }
    wlink_job_end(ctx->js.job_id);
    wlink_job_accepted(-1);
    jobrun_free_argv(&ctx->js);
    free(ctx->bin);
    free(ctx);
    return NULL;
}

enum { SERVE_LOST = 0, SERVE_DRAINED = 1 };

static int serve(int fd, int worker_id, int is_root) {
    char tag[32];
    snprintf(tag, sizeof tag, "WORKER %d", worker_id);
    ctl_set_connection(fd, worker_id);

    for (;;) {
        ctl_service();
        if (ctl_conn_lost()) {
            log_line(tag, "Lost connection to scheduler.");
            return SERVE_LOST;
        }
        if (!ctl_has_pending()) {
            if (ctl_draining() && wlink_running_count() == 0 &&
                ctl_wait(OUTPUT_POLL_MS) == CTL_EV_NONE &&
                !ctl_has_pending() && wlink_running_count() == 0) {
                log_line(tag, "Drain complete (0 active jobs). Exiting gracefully.");
                return SERVE_DRAINED;
            }
            ctl_wait(OUTPUT_POLL_MS);
            continue;
        }

        uint32_t type, len;
        void *payload = NULL;
        if (ctl_next_msg(&type, &payload, &len) != 0) {
            free(payload);
            continue;                       /* conn_lost is now set */
        }

        switch (type) {
            case MSG_ASSIGN_JOB: {
                job_spec_t js;
                if (parse_assign((char *)payload, len, &js) != 0) {
                    log_line(tag, "Malformed job assignment.");
                    free(payload);
                    break;
                }
                free(payload);
                ctl_take_checkpoint(js.job_id, &js.ckpt, &js.ckpt_len);

                unsigned char *bin = NULL;
                size_t binlen = 0;
                if (js.transfer == 1) {
                    uint32_t t2, l2;
                    void *p2 = NULL;
                    if (ctl_next_msg(&t2, &p2, &l2) != 0 || t2 != MSG_BINARY_CHUNK) {
                        log_line(tag, "Expected binary for job %lld, connection error.", (long long)js.job_id);
                        free(p2);
                        jobrun_free_argv(&js);
                        if (ctl_conn_lost()) return SERVE_LOST;
                        break;
                    }

                    char *hdr_end = memchr(p2, '\n', l2);
                    if (!hdr_end) {
                        log_line(tag, "Malformed binary chunk for job %lld.", (long long)js.job_id);
                        free(p2);
                        jobrun_free_argv(&js);
                        break;
                    }
                    size_t off = (size_t)(hdr_end - (char *)p2) + 1;
                    binlen = l2 - off;
                    bin = malloc(binlen ? binlen : 1);
                    if (!bin) {
                        free(p2);
                        jobrun_free_argv(&js);
                        break;
                    }
                    if (binlen > 0) memcpy(bin, (char *)p2 + off, binlen);
                    free(p2);
                }

                wlink_job_accepted(+1);

                int cache_pinned = 0;
                char cache_hash[HASH_HEX_LEN + 1] = "";
                char cached_path[PATH_MAX] = "";

                if (js.transfer == 1) {
                    if (cache_store(worker_id, js.argv[0], js.has_hash ? js.hash : NULL, bin, binlen, cache_hash, sizeof cache_hash, cached_path, sizeof cached_path) == 0) {
                        cache_pinned = 1;
                    }
                } else if (js.transfer == 2) {
                    if (cache_acquire(worker_id, js.job_id, js.hash, cached_path, sizeof cached_path) != 0) {
                        wlink_job_accepted(-1);
                        jobrun_free_argv(&js);
                        break;
                    }
                    snprintf(cache_hash, sizeof cache_hash, "%s", js.hash);
                    cache_pinned = 1;
                }

                job_ctx_t *ctx = calloc(1, sizeof *ctx);
                if (!ctx) {
                    if (cache_pinned) cache_release(worker_id, cache_hash);
                    wlink_job_accepted(-1);
                    free(bin);
                    jobrun_free_argv(&js);
                    break;
                }
                ctx->js = js;
                ctx->bin = bin;
                ctx->binlen = binlen;
                ctx->is_root = is_root;
                ctx->worker_id = worker_id;
                ctx->cache_pinned = cache_pinned;
                snprintf(ctx->cache_hash, sizeof ctx->cache_hash, "%s", cache_hash);
                snprintf(ctx->cached_path, sizeof ctx->cached_path, "%s", cached_path);

                wlink_job_prepare(js.job_id, js.ram_mb);
                pthread_t jt;
                if (pthread_create(&jt, NULL, job_thread, ctx) == 0) {
                    pthread_detach(jt);
                } else {
                    wlink_job_end(js.job_id);
                    if (cache_pinned) cache_release(worker_id, cache_hash);
                    wlink_job_accepted(-1);
                    log_line(tag, "Could not start job thread.");
                    jobrun_free_argv(&js);
                    free(bin);
                    free(ctx);
                }
                break;
            }
            case MSG_CHECKPOINT:            // arrives right before its job's MSG_ASSIGN_JOB 
                ctl_stash_checkpoint(payload, len);
                free(payload);
                break;
            default:
                free(payload);
                break;
        }
    }
}

static _Atomic int g_hb_run = 0;   // atomic: read by the heartbeat thread, written by main 

static void *heartbeat_thread(void *arg) {
    (void)arg;
    while (g_hb_run) {
        double load = telem_load_pct();
        wjob_snap_t snaps[MAX_WORKER_JOBS];
        int count = wlink_jobs_snapshot(snaps, MAX_WORKER_JOBS);

        char buf[4096];
        int n = snprintf(buf, sizeof buf, "%.1f %d\n", load, count);
        for (int i = 0; i < count && n > 0 && n < (int)sizeof buf; i++) {
            n += snprintf(buf + n, sizeof buf - (size_t)n, "%lld %llu %llu %ld %lu\n", (long long)snaps[i].job_id, (unsigned long long)snaps[i].rss_kb, (unsigned long long)snaps[i].peak_kb, (long)(snaps[i].cpu_sec * 1000.0), snaps[i].faults);
        }
        if (n > 0) wlink_send(MSG_HEARTBEAT, buf, (uint32_t)n);

        for (int i = 0; i < 10 && g_hb_run; i++) usleep(200 * 1000);
    }
    return NULL;
}

int main(int argc, char **argv) {
    worker_cfg_t cfg;
    if (parse_args(argc, argv, &cfg) != 0) {
        usage(argv[0]);
        return 2;
    }

    // A broken scheduler socket must not kill the worker with SIGPIPE. 
    signal(SIGPIPE, SIG_IGN);
    wlink_init();

    int is_root = (geteuid() == 0);
    if (!is_root) {
        log_line("WORKER", "WARNING: not running as root (sudo). Jobs will run WITHOUT privilege-dropping. Strict-TA tests with sudo.");
    }

    clamp_resources(&cfg);
    log_line("WORKER", "Starting. cores:%d ram:%lluMB gpu:%d discovery UDP:%u", cfg.cores, (unsigned long long)cfg.ram_mb, cfg.gpu, (unsigned)cfg.discovery_port);

    ctl_init();   

    for (;;) {
        ctl_service();
        if (ctl_draining()) {
            log_line("WORKER", "Drain requested while not connected; nothing to finish. Exiting.");
            cache_shutdown();
            return 0;
        }

        int worker_id = 0;
        int fd = connect_and_register(&cfg, &worker_id);
        if (fd < 0) {
            if (!cfg.have_fallback) {
                cache_shutdown();
                return 1;   
            }
            log_line("WORKER", "Retrying connection in 2s...");
            sleep(2);
            continue;
        }

        wlink_set_fd(fd);
        cache_on_connect(worker_id);

        g_hb_run = 1;
        pthread_t hb;
        int hb_ok = (pthread_create(&hb, NULL, heartbeat_thread, NULL) == 0);

        int rc = serve(fd, worker_id, is_root);

        g_hb_run = 0;                
        if (hb_ok) pthread_join(hb, NULL);
        wlink_kill_all();
        wlink_set_fd(-1);
        ctl_set_connection(-1, worker_id);
        close(fd);

        if (rc == SERVE_DRAINED) {
            cache_shutdown();
            return 0;
        }
        if (ctl_draining()) {
            log_line("WORKER", "Connection lost while draining. Exiting.");
            cache_shutdown();
            return 0;
        }

        // Give killed job threads a brief window to reap children & release cache pins. 
        for (int w = 0; w < 50 && wlink_running_count() > 0; w++) {
            usleep(20 * 1000);
        }

        log_line("WORKER", "Disconnected. Killing running jobs and re-registering as a new worker...");
        sleep(1);
    }
}
