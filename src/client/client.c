#include "../common/protocol.h"
#include "../common/log.h"
#include "../common/net.h"

#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>

// Global state
static volatile sig_atomic_t g_sigint = 0;  
static int  g_following_job = -1;  // job id being followed (-f)   
static int  g_logs_job = -1;       // job id of a pending plain `logs` (no -f)
static size_t g_logs_bytes = 0;    // bytes printed for the current logs request
static int  g_logs_last_nl = 1;    // did the last printed log byte end a line?
static char g_user[MAX_NAME];

static void on_sigint(int signo) { 
    (void)signo; 
    g_sigint = 1; 
}

// CLI configuration
typedef struct {
    int have_fallback;
    char fb_ip[64];
    uint16_t fb_port;
    uint16_t discovery_port;
    int have_user;
    char user[MAX_NAME];
} client_cfg_t;

static void usage(const char *prog) {
    fprintf(stderr, "Usage: %s [<scheduler_ip> <scheduler_port>] [-user <name>] [-discovery-port <port>]\n", prog);
}

static int parse_args(int argc, char **argv, client_cfg_t *c) {
    memset(c, 0, sizeof *c);
    c->discovery_port = DEFAULT_DISCOVERY_PORT;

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
        if (!strcmp(argv[i], "-user") && i + 1 < argc) {
            snprintf(c->user, sizeof c->user, "%s", argv[++i]);
            c->have_user = 1;
        } else if (!strcmp(argv[i], "-discovery-port") && i + 1 < argc) {
            c->discovery_port = (uint16_t)atoi(argv[++i]);
        } else {
            fprintf(stderr, "error: unknown/incomplete arg '%s'\n", argv[i]);
            return -1;
        }
    }
    return 0;
}

// Username validation
static int valid_username(const char *s) {
    size_t n = strlen(s);
    if (n < 1 || n > 31) return 0;
    for (size_t i = 0; i < n; i++) {
        char ch = s[i];
        if (!(isalnum((unsigned char)ch) || ch == '_' || ch == '-' || ch == '.'))
            return 0;
    }
    return 1;
}

static int prompt_username(char *out, size_t outsz) {
    char line[MAX_NAME];
    for (;;) {
        fputs("Enter username: ", stdout);
        fflush(stdout);
        if (!fgets(line, sizeof line, stdin)) return -1;   
        line[strcspn(line, "\r\n")] = '\0';
        if (valid_username(line)) {
            snprintf(out, outsz, "%s", line);
            return 0;
        }
        fprintf(stderr, "Invalid username. Use 1-31 of letters, digits, '_', '-', '.'\n");
    }
}

// UDP Discovery
static int client_discover(uint16_t discovery_port, char *out_ip, size_t out_ip_sz, uint16_t *out_port) {
    return net_discover(discovery_port, "CLIENT", out_ip, out_ip_sz, out_port);
}

static int connect_and_login(const client_cfg_t *c) {
    char ip[64];
    uint16_t port;

    if (client_discover(c->discovery_port, ip, sizeof ip, &port) != 0) {
        if (c->have_fallback) {
            snprintf(ip, sizeof ip, "%s", c->fb_ip);
            port = c->fb_port;
            log_line("CLIENT", "No discovery reply, using fallback %s:%u", ip, (unsigned)port);
        } else {
            log_line("CLIENT", "Discovery failed and no fallback address given.");
            return -1;
        }
    }

    int fd = tcp_connect(ip, port);
    if (fd < 0) {
        log_line("CLIENT", "Could not connect to scheduler %s:%u: %s", ip, (unsigned)port, strerror(errno));
        return -1;
    }

    // Username is the FIRST message.
    char msg[MAX_NAME + 2];
    int n = snprintf(msg, sizeof msg, "%s\n", g_user);
    if (send_msg(fd, MSG_CLIENT_LOGIN, msg, (uint32_t)n) != 0) {
        log_line("CLIENT", "Failed to send login.");
        close(fd);
        return -1;
    }
    log_line("CLIENT", "Connected to %s:%u, logged in as '%s'.", ip, (unsigned)port, g_user);
    return fd;
}

static int g_at_prompt = 0;   // last thing printed was "client> "
// While following logs (-f) the screen belongs to the log stream: no prompt.
static void prompt(void) {
    if (g_following_job >= 0) return;
    fputs("client> ", stdout);
    fflush(stdout);
    g_at_prompt = 1;
}

static int parse_job_id(const char *s) {
    if (!s || !*s) return -1;
    char *end = NULL;
    long v = strtol(s, &end, 10);
    if (*end != '\0' || v < 1 || v > 2147483647L) return -1;
    return (int)v;
}
// Move off the current prompt line before printing async output.
static void async_nl(void) { fputc('\n', stdout); g_at_prompt = 0; }

// Rendering scheduler responses
static void render_nodes(const char *p, uint32_t len) {
    char *buf = strndup(p, len);
    if (!buf) return;
    char *save = NULL;
    char *line = strtok_r(buf, "\n", &save);
    if (!line) { free(buf); return; }
    int n = atoi(line);
    if (n <= 0) {
        printf("No workers are registered.\n");
        free(buf);
        return;
    }
    printf("%-6s %-10s %-12s %-16s %-10s %s\n", "ID", "STATE", "CORES(f/t)", "RAM MB(f/t)", "GPU(f/t)", "JOBS");
    for (int i = 0; i < n; i++) {
        line = strtok_r(NULL, "\n", &save);
        if (!line) break;
        int id = 0, running = 0;
        char state[24] = "?", cores[24] = "?", ram[32] = "?", gpu[24] = "?";
        if (sscanf(line, "%d %23s %23s %31s %23s %d", &id, state, cores, ram, gpu, &running) >= 5) {
            printf("%-6d %-10s %-12s %-16s %-10s %d\n", id, state, cores, ram, gpu, running);
        } else {
            printf("%s\n", line);  // print raw if it doesn't parse 
        }
    }
    free(buf);
}

static void render_status(const char *p, uint32_t len) {
    char *buf = strndup(p, len);
    if (!buf) return;
    char *rest = strchr(buf, '\n');          // line 1 = "<id> <STATE> <worker|None> <user>"
    if (rest) *rest++ = '\0';
    int id = 0;
    char state[32] = "?", worker[32] = "-", user[MAX_NAME] = "-";
    if (sscanf(buf, "%d %31s %31s %63s", &id, state, worker, user) >= 2) {
        printf("Job %d [%s]   User: %s\n", id, state, user);
    } else {
        printf("%s\n", buf);
    }
    // Any further lines (e.g. telemetry "Current RAM: ..." from 5D) are shown as-is.
    if (rest) {
        char *save = NULL;
        for (char *ln = strtok_r(rest, "\n", &save); ln; ln = strtok_r(NULL, "\n", &save)) {
            if (*ln) printf("  - %s\n", ln);
        }
    }
    if (id > 0) printf("[Job %d] Assigned to: %s%s\n", id, strcmp(worker, "None") ? "Worker " : "", worker);
    free(buf);
}

// Section 12: "<tid> <every> <runs> <user> <ACTIVE|CANCELLED> <command...>" per line
static void render_crons(const char *p, uint32_t len) {
    char *buf = strndup(p ? p : "", len);
    if (!buf) return;
    printf("--- Cron Templates ---\n");
    printf("%-4s %-8s %-6s %-12s %-10s %s\n", "ID", "Every", "Runs", "User", "Status", "Command");
    int rows = 0;
    char *save = NULL;
    for (char *ln = strtok_r(buf, "\n", &save); ln; ln = strtok_r(NULL, "\n", &save)) {
        unsigned long long tid = 0, runs = 0;
        int every = 0, n = 0;
        char user[MAX_NAME] = "", st[16] = "";
        if (sscanf(ln, "%llu %d %llu %63s %15s %n", &tid, &every, &runs, user, st, &n) < 5) continue;
        char evs[16];
        snprintf(evs, sizeof evs, "%ds", every);
        printf("%-4llu %-8s %-6llu %-12s %-10s %s\n", tid, evs, runs, user, st, ln + n);
        rows++;
    }
    if (rows == 0) printf("(no cron templates)\n");
    free(buf);
}

// Ack: "<result> <job_id> <STATE|ERR> [info]"  (see protocol.h)
static void render_submit_ack(const char *p, uint32_t len) {
    char *buf = strndup(p, len);
    if (!buf) return;
    buf[strcspn(buf, "\r\n")] = '\0';
    int code = -1, job = 0, n = 0;
    char state[32] = "";
    sscanf(buf, "%d %d %31s %n", &code, &job, state, &n);
    const char *info = (n > 0 && (size_t)n <= strlen(buf)) ? buf + n : "";

    switch (code) {
        case SUBMIT_OK:
            if (!strcmp(state, "CRON")) {           // Section 12: "0 0 CRON <tid> <every>"
                unsigned long long tid = 0;
                long ev = 0;
                sscanf(info, "%llu %ld", &tid, &ev);
                printf("[Client] Recurring job registered (every %lds).\n", ev);
                printf("[Client] Template ID assigned: %llu\n", tid);
                break;
            }
            if (!strcmp(state, "WAITING")) {
                // "1,3,5" -> "Job 1" / "Jobs 1, 3, 5"
                char list[600] = "";
                size_t lo = 0;
                int count = 0;
                char tmp[512];
                snprintf(tmp, sizeof tmp, "%s", info);
                char *save = NULL;
                for (char *t = strtok_r(tmp, ",", &save); t; t = strtok_r(NULL, ",", &save)) {
                    int w = snprintf(list + lo, sizeof list - lo, "%s%s", count ? ", " : "", t);
                    if (w > 0 && (size_t)w < sizeof list - lo) lo += (size_t)w;
                    count++;
                }
                printf("[Client] Job submitted (WAITING on Job%s %s).", count == 1 ? "" : "s", list);
            } else if (!strcmp(state, "CANCELLED")) {
                printf("[Client] Job submitted, but CANCELLED immediately (%s).", info);
            } else {
                printf("[Client] Job submitted.");
            }
            printf(" Job id = %d\n", job);   /* M1/M2 scripts parse "Job id = N" */
            break;
        case SUBMIT_QUEUE_FULL:
            printf("Submit rejected: the scheduler queue is FULL (try again later).\n");
            break;
        case SUBMIT_BAD_REQUEST:
            if (*info) printf("Submit rejected: %s\n", info);
            else printf("Submit rejected: bad request (check flags / binary path).\n");
            break;
        default:
            printf("Submit response: %s\n", buf);
            break;
    }
    free(buf);
}

static void render_log_chunk(const char *p, uint32_t len) {
    const char *nl = memchr(p, '\n', len);
    if (!nl) return;
    int jid = atoi(p);
    // Drop chunks for a job we're no longer showing (e.g. arrived just after Ctrl+C).
    if (jid != g_following_job && jid != g_logs_job) return;
    size_t off = (size_t)(nl - p) + 1;
    if (len > off) {
        if (g_at_prompt) { fputc('\n', stdout); g_at_prompt = 0; }
        fwrite(p + off, 1, len - off, stdout);
        fflush(stdout);
        g_logs_bytes += len - off;
        g_logs_last_nl = (p[len - 1] == '\n');
    }
}

// MSG_LOGS_END payload: "<job_id> <STATE>\n"  (Section 6)
static void render_logs_end(const char *p, uint32_t len) {
    char buf[64];
    size_t n = len < sizeof buf - 1 ? len : sizeof buf - 1;
    memcpy(buf, p ? p : "", n);
    buf[n] = '\0';
    int jid = -1;
    char state[32] = "";
    sscanf(buf, "%d %31s", &jid, state);
    if (jid < 0 && len == 0) jid = (g_following_job >= 0) ? g_following_job : g_logs_job;  // old scheduler

    if (!g_logs_last_nl || g_at_prompt) fputc('\n', stdout);
    g_at_prompt = 0;
    if (jid >= 0 && jid == g_following_job) {
        printf("-- Job %d finished --\n", jid);
        g_following_job = -1;
    } else if (jid >= 0 && jid == g_logs_job) {
        if (g_logs_bytes == 0) printf("(Job %d has no output yet)\n", jid);
        g_logs_job = -1;
    } else {
        return;   
    }
    g_logs_bytes = 0;
    g_logs_last_nl = 1;
    prompt();
}

static void handle_message(uint32_t type, const char *p, uint32_t len) {
    switch (type) {
        case MSG_EVENT:
            async_nl();
            fwrite(p, 1, len, stdout);
            if (len == 0 || p[len - 1] != '\n') fputc('\n', stdout);
            prompt();
            break;
        case MSG_SUBMIT_ACK:
            async_nl();
            render_submit_ack(p, len);
            prompt();
            break;
        case MSG_STATUS_RESP:
            async_nl();
            render_status(p, len);
            prompt();
            break;
        case MSG_NODES_RESP:
            async_nl();
            render_nodes(p, len);
            prompt();
            break;
        case MSG_LOGS_CHUNK:
            render_log_chunk(p, len);
            break;
        case MSG_LOGS_END:
            render_logs_end(p, len);
            break;
        case MSG_CRONS_RESP:
            async_nl();
            render_crons(p, len);
            prompt();
            break;
        case MSG_OK:
            if (len > 0) {
                async_nl();
                // Section 14: the scheduler's migrate reply gets the spec's "[Client] " prefix.
                if (len >= 10 && !memcmp(p, "Migrating ", 10)) printf("[Client] ");
                printf("%.*s", (int)len, p);
                if (p[len - 1] != '\n') fputc('\n', stdout);
                prompt();
            }
            break;
        case MSG_ERROR:
            async_nl();
            printf("Error: %.*s", (int)len, p);
            if (len == 0 || p[len - 1] != '\n') fputc('\n', stdout);
            prompt();
            break;
        default:
            break;
    }
}

// Section 8: "1,2,g3" -> each entry a positive job id or g<positive group id>.
static int valid_dep_list(const char *v) {
    if (!v || !*v) return 0;
    const char *p = v;
    while (*p) {
        if (*p == 'g' || *p == 'G') p++;
        if (!isdigit((unsigned char)*p)) return 0;
        unsigned long long n = 0;
        while (isdigit((unsigned char)*p)) {
            n = n * 10 + (unsigned long long)(*p - '0');
            if (n > 4000000000ULL) return 0;
            p++;
        }
        if (n == 0) return 0;
        if (*p == ',') {
            p++;
            if (!*p) return 0;          // trailing comma
        } else if (*p) {
            return 0;
        }
    }
    return 1;
}

static int parse_pos_int(const char *s, long max, long *out) {
    if (!s || !*s) return 0;
    char *end = NULL;
    long v = strtol(s, &end, 10);
    if (*end || v < 1 || v > max) return 0;
    *out = v;
    return 1;
}

static void do_submit(int fd, char **tok, int ntok) {
    if (ntok < 2) {
        printf("usage: submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>]\n"
               "              [-depends-on <id,id,g<group>,...>] [-group <id>] [-preemptible] [-every <sec>]\n");
        prompt();
        return;
    }

    const char *binary = tok[1];
    int cores = -1, tsec = -1, prio = -1, gpu = 0;
    long ram = -1;
    const char *deps = NULL;     // Section 8
    long group = 0;              // Section 8
    int preemptible = 0;         // Section 10 (scheduler side is Part A)
    long every = 0;              // Section 12

    // argv for the program: token 0 is the binary; non-flag tokens are args.
    char argbuf[MAX_CMD];
    size_t argoff = 0;
    argbuf[0] = '\0';

    for (int i = 2; i < ntok; i++) {
        if (!strcmp(tok[i], "-cores") && i + 1 < ntok) {
            cores = atoi(tok[++i]);
        } else if (!strcmp(tok[i], "-ram") && i + 1 < ntok) {
            ram = atol(tok[++i]);
        } else if (!strcmp(tok[i], "-time") && i + 1 < ntok) {
            tsec = atoi(tok[++i]);
        } else if (!strcmp(tok[i], "-prio") && i + 1 < ntok) {
            prio = atoi(tok[++i]);
        } else if (!strcmp(tok[i], "-gpu") && i + 1 < ntok) {
            gpu = atoi(tok[++i]);
        } else if (!strcmp(tok[i], "-depends-on")) {
            if (i + 1 >= ntok || !valid_dep_list(tok[i + 1])) {
                printf("submit error: -depends-on needs a list like 1,2,g3 "
                       "(job ids, or g<group id>; no spaces).\n");
                prompt();
                return;
            }
            deps = tok[++i];
        } else if (!strcmp(tok[i], "-group")) {
            if (i + 1 >= ntok || !parse_pos_int(tok[i + 1], 1000000000L, &group)) {
                printf("submit error: -group needs a positive integer.\n");
                prompt();
                return;
            }
            i++;
        } else if (!strcmp(tok[i], "-preemptible")) {
            preemptible = 1;
        } else if (!strcmp(tok[i], "-every")) {
            if (i + 1 >= ntok || !parse_pos_int(tok[i + 1], 31536000L, &every)) {
                printf("submit error: -every needs a positive number of seconds.\n");
                prompt();
                return;
            }
            i++;
        } else {
            // Treating as an argument to the submitted program.
            int w = snprintf(argbuf + argoff, sizeof argbuf - argoff, "%s%s", argoff ? " " : "", tok[i]);
            if (w > 0 && (size_t)w < sizeof argbuf - argoff) argoff += (size_t)w;
        }
    }

    if (every > 0 && deps) {
        printf("submit error: -every can't be combined with -depends-on.\n");
        prompt();
        return;
    }

    if (cores < 1 || ram < 1 || tsec < 1 || prio < 1 || prio > 3) {
        printf("submit error: -cores, -ram, -time (all >=1) and -prio (1-3) are required.\n");
        prompt();
        return;
    }

    int transfer = 0;
    char token0[PATH_MAX];
    snprintf(token0, sizeof token0, "%s", binary);

    int looks_like_path = (strchr(binary, '/') != NULL || strchr(binary, '\\') != NULL);
    struct stat st;
    char resolved[PATH_MAX];

    if (looks_like_path) {
        if (strchr(binary, '\\') != NULL) {
            printf("submit error: '%s' looks like a Windows path; inside WSL/Linux use '/mnt/c/...' or './...'.\n", binary);
            prompt();
            return;
        }
        if (stat(binary, &st) != 0 || !S_ISREG(st.st_mode) ||
            access(binary, R_OK) != 0 || !realpath(binary, resolved)) {
            printf("submit error: binary file '%s' is not readable or does not exist: %s\n", binary, strerror(errno));
            prompt();
            return;
        }
        transfer = 1;
        snprintf(token0, sizeof token0, "%s", resolved);
    }

    /* Payload: line1 header (+ optional key=value fields), line2 "<path_or_cmd> <args...>". */
    char extras[512] = "";
    size_t eo = 0;
    if (deps)        eo += (size_t)snprintf(extras + eo, sizeof extras - eo, " deps=%s", deps);
    if (group > 0)   eo += (size_t)snprintf(extras + eo, sizeof extras - eo, " group=%ld", group);
    if (preemptible) eo += (size_t)snprintf(extras + eo, sizeof extras - eo, " preempt=1");
    if (every > 0)   eo += (size_t)snprintf(extras + eo, sizeof extras - eo, " every=%ld", every);
    if (eo >= sizeof extras) {
        printf("submit error: -depends-on list too long.\n");
        prompt();
        return;
    }

    char payload[MAX_CMD + 768];
    int pl = snprintf(payload, sizeof payload, "%d %ld %d %d %d %d%s\n%s%s%s\n", cores, ram, tsec, prio, gpu, transfer, extras, token0, argoff ? " " : "", argbuf);
    if (pl <= 0 || (size_t)pl >= sizeof payload) {
        printf("submit error: command line too long.\n");
        prompt();
        return;
    }

    if (send_msg(fd, MSG_SUBMIT, payload, (uint32_t)pl) != 0) {
        printf("submit error: failed to send to scheduler.\n");
        prompt();
        return;
    }
    log_line("CLIENT", "submit sent (%s, transfer=%d) -> awaiting job id", token0, transfer);
}

static int handle_command(int fd, char *line) {
    char *tok[64];
    int ntok = 0;
    char *save = NULL;
    for (char *t = strtok_r(line, " \t", &save); t && ntok < 64; t = strtok_r(NULL, " \t", &save))
        tok[ntok++] = t;

    if (ntok == 0) { prompt(); return 0; }

    if (!strcmp(tok[0], "quit") || !strcmp(tok[0], "exit")) {
        return 1;
    } else if (!strcmp(tok[0], "nodes")) {
        if (send_msg(fd, MSG_NODES_REQ, NULL, 0) != 0)
            printf("nodes: failed to send request.\n");
    } else if (!strcmp(tok[0], "status")) {
        if (ntok < 2) { printf("usage: status <job_id>\n"); prompt(); }
        else {
            char req[32];
            int n = snprintf(req, sizeof req, "%d\n", atoi(tok[1]));
            send_msg(fd, MSG_STATUS_REQ, req, (uint32_t)n);
        }
    } else if (!strcmp(tok[0], "logs")) {
        int job = (ntok >= 2) ? parse_job_id(tok[1]) : -1;
        int follow = (ntok >= 3 && !strcmp(tok[2], "-f")) ? 1 : 0;
        if (job < 0 || (ntok >= 3 && !follow) || ntok > 3) {
            printf("usage: logs <job_id> [-f]\n");
            prompt();
        } else {
            // Starting a new view replaces any current one.
            if (g_following_job >= 0) {
                char stop[48];
                int sn = snprintf(stop, sizeof stop, "%d 2\n", g_following_job);
                send_msg(fd, MSG_LOGS_REQ, stop, (uint32_t)sn);
            }
            g_following_job = -1;
            g_logs_job = -1;
            g_logs_bytes = 0;
            g_logs_last_nl = 1;

            char req[48];
            int n = snprintf(req, sizeof req, "%d %d\n", job, follow);
            if (send_msg(fd, MSG_LOGS_REQ, req, (uint32_t)n) == 0) {
                if (follow) {
                    g_following_job = job;
                    printf("Following logs for job %d (Ctrl+C to stop)...\n", job);
                    fflush(stdout);
                } else {
                    g_logs_job = job;
                }
            } else {
                printf("logs: failed to send request.\n");
                prompt();
            }
        }
    } else if (!strcmp(tok[0], "submit")) {
        do_submit(fd, tok, ntok);
    } else if (!strcmp(tok[0], "cancel")) {
        int job = (ntok == 2) ? parse_job_id(tok[1]) : -1;
        if (job < 0) { printf("usage: cancel <job_id>\n"); prompt(); }
        else {
            char req[32];
            int n = snprintf(req, sizeof req, "%d\n", job);
            if (send_msg(fd, MSG_CANCEL, req, (uint32_t)n) != 0) {
                printf("cancel: failed to send request.\n");
                prompt();
            }
            // Reply (MSG_OK / MSG_ERROR) and the [Event] arrive asynchronously.
        }
    } else if (!strcmp(tok[0], "crons")) {           // Section 12
        if (send_msg(fd, MSG_CRONS_REQ, NULL, 0) != 0) {
            printf("crons: failed to send request.\n");
            prompt();
        }
    } else if (!strcmp(tok[0], "migrate")) {         // Section 14
        int job = (ntok == 2) ? parse_job_id(tok[1]) : -1;
        if (job < 0) { printf("usage: migrate <job_id>\n"); prompt(); }
        else {
            char req[32];
            int n = snprintf(req, sizeof req, "%d\n", job);
            if (send_msg(fd, MSG_MIGRATE, req, (uint32_t)n) != 0) {
                printf("migrate: failed to send request.\n");
                prompt();
            }
            // Reply (MSG_OK / MSG_ERROR) and the [Event] lines arrive asynchronously.
        }
    } else if (!strcmp(tok[0], "cancel-cron")) {     // Section 12
        int tid = (ntok == 2) ? parse_job_id(tok[1]) : -1;
        if (tid < 0) { printf("usage: cancel-cron <template_id>\n"); prompt(); }
        else {
            char req[32];
            int n = snprintf(req, sizeof req, "%d\n", tid);
            if (send_msg(fd, MSG_CANCEL_CRON, req, (uint32_t)n) != 0) {
                printf("cancel-cron: failed to send request.\n");
                prompt();
            }
        }
    } else if (!strcmp(tok[0], "help")) {
        printf("Commands:\n"
               "  nodes                          list workers\n"
               "  submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>] [args...]\n"
               "         [-depends-on 1,2,g3]  wait for jobs / every job now in group 3\n"
               "         [-group <id>]         put the job in a group\n"
               "         [-preemptible]        may be killed to make room for a priority-1 job\n"
               "         [-every <sec>]        recurring: register a template, a new copy every <sec>\n"
               "  status <job_id>                job state, worker, live usage, latest checkpoint\n"
               "  migrate <job_id>               move a RUNNING job to another worker (resumes from its checkpoint)\n"
               "  logs <job_id> [-f]             print output (-f: follow live, Ctrl+C to stop)\n"
               "  cancel <job_id>                cancel a queued or running job\n"
               "  crons                          list recurring-job templates\n"
               "  cancel-cron <template_id>      stop future copies of a template\n"
               "  quit                           exit\n");
        prompt();
    } else {
        printf("Unknown command '%s'. Type 'help'.\n", tok[0]);
        prompt();
    }
    return 0;
}

                                  
// 0 -> user asked to quit (or stdin EOF): stop the client
// 1 -> the connection dropped: caller should reconnect             
static int session(int fd) {
    char inbuf[8192];
    size_t inlen = 0;
    int stdin_open = 1;
    int draining = 0;           
    prompt();
    for (;;) {
        if (g_sigint) {
            g_sigint = 0;
            if (g_following_job >= 0) {
                // Stop following, return to prompt, do NOT exit. 
                char req[48];
                int n = snprintf(req, sizeof req, "%d 2\n", g_following_job);
                send_msg(fd, MSG_LOGS_REQ, req, (uint32_t)n);
                g_following_job = -1;
                g_logs_bytes = 0;
                if (!g_logs_last_nl) fputc('\n', stdout);
                g_logs_last_nl = 1;
                printf("\n(stopped following logs)\n");
                prompt();
            } else {
                async_nl();
                printf("(type 'quit' or Ctrl+D to exit)\n");
                prompt();
            }
        }

        struct pollfd pfds[2];
        pfds[0].fd = (stdin_open && !draining) ? STDIN_FILENO : -1;
        pfds[0].events = POLLIN;
        pfds[1].fd = fd;
        pfds[1].events = POLLIN;

        int timeout = draining ? 400 : 300;
        int pr = poll(pfds, 2, timeout);
        if (pr < 0) {
            if (errno == EINTR) continue;      
            log_line("CLIENT", "poll error: %s", strerror(errno));
            return 1;
        }
        if (pr == 0) {
            if (draining) return 0;            // finished draining -> quit  
            continue;
        }

        if (pfds[1].revents & (POLLIN | POLLHUP | POLLERR)) {
            uint32_t type, len;
            void *payload = NULL;
            int r = recv_msg(fd, &type, &payload, &len);
            if (r != 0) {
                free(payload);
                if (draining) return 0;
                async_nl();
                log_line("CLIENT", "Lost connection to scheduler.");
                return 1;
            }
            handle_message(type, (char *)payload, len);
            free(payload);
        }

        if (pfds[0].fd >= 0 && (pfds[0].revents & (POLLIN | POLLHUP))) {
            ssize_t r = read(STDIN_FILENO, inbuf + inlen, sizeof inbuf - inlen - 1);
            if (r < 0) {
                if (errno == EINTR) continue;
                log_line("CLIENT", "stdin read error: %s", strerror(errno));
                return 0;
            }
            if (r == 0) {
                stdin_open = 0;
                draining = 1;
                continue;
            }
            inlen += (size_t)r;
            inbuf[inlen] = '\0';

            // Extracting and processing each complete line. 
            size_t start = 0;
            for (size_t i = 0; i < inlen; i++) {
                if (inbuf[i] == '\n') {
                    inbuf[i] = '\0';
                    char *line = inbuf + start;
                    line[strcspn(line, "\r")] = '\0';
                    g_at_prompt = 0;   // user pressed Enter: cursor is on a fresh line
                    if (handle_command(fd, line)) return 0;  
                    start = i + 1;
                }
            }
            /* Shift any partial trailing line to the front. */
            if (start > 0) {
                memmove(inbuf, inbuf + start, inlen - start);
                inlen -= start;
            } else if (inlen >= sizeof inbuf - 1) {
                inlen = 0; 
            }
        }
    }
}

int main(int argc, char **argv) {
    client_cfg_t cfg;
    if (parse_args(argc, argv, &cfg) != 0) {
        usage(argv[0]);
        return 2;
    }

    // A broken scheduler socket must not kill us with SIGPIPE. 
    signal(SIGPIPE, SIG_IGN);

    if (cfg.have_user) {
        if (!valid_username(cfg.user)) {
            fprintf(stderr, "error: invalid -user '%s' (1-31 of [A-Za-z0-9_.-]).\n", cfg.user);
            return 2;
        }
        snprintf(g_user, sizeof g_user, "%s", cfg.user);
    } else {
        if (prompt_username(g_user, sizeof g_user) != 0) {
            fprintf(stderr, "No username provided. Exiting.\n");
            return 2;
        }
    }

    // Ctrl+C returns to the prompt (does not exit).
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigint;     
    sigaction(SIGINT, &sa, NULL);

    log_line("CLIENT", "Starting as '%s'. discovery UDP:%u%s%s", g_user, (unsigned)cfg.discovery_port, cfg.have_fallback ? ", fallback " : "", cfg.have_fallback ? cfg.fb_ip : "");

    // Reconnect loop
    for (;;) {
        int fd = connect_and_login(&cfg);
        if (fd < 0) {
            if (!cfg.have_fallback) return 1;  
            log_line("CLIENT", "Retrying connection in 2s...");
            sleep(2);
            continue;
        }

        int rc = session(fd);
        close(fd);
        g_following_job = -1;
        g_logs_job = -1;

        if (rc == 0) {
            log_line("CLIENT", "Bye.");
            return 0;
        }
        log_line("CLIENT", "Reconnecting (will re-send login as '%s')...", g_user);
        sleep(1);
    }
}