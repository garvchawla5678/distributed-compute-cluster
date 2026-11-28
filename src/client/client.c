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
    int fd = udp_socket(0, 1);
    if (fd < 0) {
        log_line("CLIENT", "Discovery socket error: %s", strerror(errno));
        return -1;
    }

    struct timeval tv = { .tv_sec = DISCOVERY_TIMEOUT_SEC, .tv_usec = 0 };
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    struct sockaddr_in bcast;
    memset(&bcast, 0, sizeof bcast);
    bcast.sin_family = AF_INET;
    bcast.sin_port = htons(discovery_port);
    bcast.sin_addr.s_addr = htonl(INADDR_BROADCAST);

    char req[64];
    int reqlen = snprintf(req, sizeof req, "DISCOVER %d\n", 1);

    for (int attempt = 1; attempt <= DISCOVERY_RETRIES; attempt++) {
        if (sendto(fd, req, (size_t)reqlen, 0, (struct sockaddr *)&bcast, sizeof bcast) < 0) {
            log_line("CLIENT", "Discovery attempt %d: broadcast failed: %s", attempt, strerror(errno));
            continue;
        }
        char buf[128];
        struct sockaddr_in from;
        socklen_t fromlen = sizeof from;
        ssize_t n = recvfrom(fd, buf, sizeof buf - 1, 0, (struct sockaddr *)&from, &fromlen);
        if (n < 0) {
            log_line("CLIENT", "Discovery attempt %d/%d: no reply within %ds.", attempt, DISCOVERY_RETRIES, DISCOVERY_TIMEOUT_SEC);
            continue;
        }
        buf[n] = '\0';
        char ip[64];
        unsigned port = 0;
        if (sscanf(buf, "OSN %63s %u", ip, &port) == 2 && port > 0 && port <= 65535) {
            snprintf(out_ip, out_ip_sz, "%s", ip);
            *out_port = (uint16_t)port;
            log_line("CLIENT", "Discovery found scheduler at %s:%u (attempt %d).", ip, port, attempt);
            close(fd);
            return 0;
        }
        log_line("CLIENT", "Discovery attempt %d: malformed reply '%s'.", attempt, buf);
    }
    close(fd);
    return -1;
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

static void prompt(void) { fputs("client> ", stdout); fflush(stdout); }
// Move off the current prompt line before printing async output.
static void async_nl(void) { fputc('\n', stdout); }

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
    buf[strcspn(buf, "\r\n")] = '\0';
    int id = 0;
    char state[32] = "?", worker[32] = "-", user[MAX_NAME] = "-";
    if (sscanf(buf, "%d %31s %31s %63s", &id, state, worker, user) >= 2) {
        printf("Job %d: %s   Worker: %s   User: %s\n", id, state, worker, user);
    } else {
        printf("%s\n", buf);
    }
    free(buf);
}

static void render_submit_ack(const char *p, uint32_t len) {
    char *buf = strndup(p, len);
    if (!buf) return;
    int code = -1, job = 0;
    sscanf(buf, "%d %d", &code, &job);
    switch (code) {
        case SUBMIT_OK:
            printf("Job submitted. Job id = %d\n", job);
            break;
        case SUBMIT_QUEUE_FULL:
            printf("Submit rejected: the scheduler queue is FULL (try again "
                "later).\n");
            break;
        case SUBMIT_BAD_REQUEST:
            printf("Submit rejected: bad request (check flags / binary path).\n");
            break;
        default:
            printf("Submit response: %s\n", buf);
            break;
    }
    free(buf);
}

static void render_log_chunk(const char *p, uint32_t len) {
    const char *nl = memchr(p, '\n', len);
    size_t off = nl ? (size_t)(nl - p) + 1 : 0;
    if (len > off) {
        fwrite(p + off, 1, len - off, stdout);
        fflush(stdout);
    }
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
            if (g_following_job >= 0) g_following_job = -1;
            async_nl();
            printf("--- end of logs ---\n");
            prompt();
            break;
        case MSG_OK:
            if (len > 0) {
                async_nl();
                printf("[server] %.*s", (int)len, p);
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

static void do_submit(int fd, char **tok, int ntok) {
    if (ntok < 2) {
        printf("usage: submit <binary> -cores <n> -ram <MB> -time <sec> -prio <1-3> [-gpu <n>]\n");
        prompt();
        return;
    }

    const char *binary = tok[1];
    int cores = -1, tsec = -1, prio = -1, gpu = 0;
    long ram = -1;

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
        } else {
            // Treating as an argument to the submitted program. 
            int w = snprintf(argbuf + argoff, sizeof argbuf - argoff, "%s%s", argoff ? " " : "", tok[i]);
            if (w > 0 && (size_t)w < sizeof argbuf - argoff) argoff += (size_t)w;
        }
    }

    if (cores < 1 || ram < 1 || tsec < 1 || prio < 1 || prio > 3) {
        printf("submit error: -cores, -ram, -time (all >=1) and -prio (1-3) are required.\n");
        prompt();
        return;
    }

    int transfer = 0;
    char token0[PATH_MAX];
    snprintf(token0, sizeof token0, "%s", binary);

    struct stat st;
    char resolved[PATH_MAX];
    if (stat(binary, &st) == 0 && S_ISREG(st.st_mode) &&
        access(binary, R_OK) == 0 && realpath(binary, resolved)) {
        transfer = 1;
        snprintf(token0, sizeof token0, "%s", resolved);
    }

    /* Payload: line1 header, line2 "<path_or_cmd> <args...>". */
    char payload[MAX_CMD + 128];
    int pl = snprintf(payload, sizeof payload, "%d %ld %d %d %d %d\n%s%s%s\n", cores, ram, tsec, prio, gpu, transfer, token0, argoff ? " " : "", argbuf);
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
        if (ntok < 2) { printf("usage: logs <job_id> [-f]\n"); prompt(); }
        else {
            int job = atoi(tok[1]);
            int follow = (ntok >= 3 && !strcmp(tok[2], "-f")) ? 1 : 0;
            char req[48];
            int n = snprintf(req, sizeof req, "%d %d\n", job, follow);
            if (send_msg(fd, MSG_LOGS_REQ, req, (uint32_t)n) == 0) {
                if (follow) {
                    g_following_job = job;
                    printf("Following logs for job %d (Ctrl+C to stop)...\n", job);
                    fflush(stdout);
                }
            } else {
                printf("logs: failed to send request.\n");
                prompt();
            }
        }
    } else if (!strcmp(tok[0], "submit")) {
        do_submit(fd, tok, ntok);
    } else if (!strcmp(tok[0], "cancel")) {
        if (ntok < 2) { printf("usage: cancel <job_id>\n"); prompt(); }
        else {
            char req[32];
            int n = snprintf(req, sizeof req, "%d\n", atoi(tok[1]));
            send_msg(fd, MSG_CANCEL, req, (uint32_t)n);
        }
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
                async_nl();
                printf("(stopped following logs)\n");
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

        if (rc == 0) {
            log_line("CLIENT", "Bye.");
            return 0;
        }
        log_line("CLIENT", "Reconnecting (will re-send login as '%s')...", g_user);
        sleep(1);
    }
}
