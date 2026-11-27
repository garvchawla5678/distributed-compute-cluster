#include "jobrun.h"
#include "../common/net.h"
#include "../common/log.h"
#include "../common/protocol.h"
#include <errno.h>
#include <fcntl.h>
#include <pwd.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>

#if defined(__APPLE__)
#  include <libproc.h>
#endif

void jobrun_free_argv(job_spec_t *js) {
    if (!js || !js->argv) return;
    for (int i = 0; i < js->argc; i++) free(js->argv[i]);
    free(js->argv);
    js->argv = NULL;
    js->argc = 0;
}

// Sends the MSG_JOB_OUTPUT frame: "<job_id>\n" header + raw bytes.
static void send_output(int sched_fd, int64_t job_id, const char *data, size_t len) {
    if (len == 0) return;
    char hdr[32];
    int hlen = snprintf(hdr, sizeof hdr, "%lld\n", (long long)job_id);
    size_t total = (size_t)hlen + len;
    char *buf = malloc(total);
    if (!buf) return;
    memcpy(buf, hdr, (size_t)hlen);
    memcpy(buf + hlen, data, len);
    send_msg(sched_fd, MSG_JOB_OUTPUT, buf, (uint32_t)total);
    free(buf);
}

// Sends the final MSG_JOB_RESULT line. 
static void send_result(int sched_fd, int64_t job_id, job_result_t outcome, int code_or_sig, const char *diagnosis) {
    char buf[512];
    int n = snprintf(buf, sizeof buf, "%lld %s %d %s\n", (long long)job_id, outcome == RESULT_COMPLETED ? "COMPLETED" : "FAILED", code_or_sig, diagnosis ? diagnosis : "");
    if (n > 0) send_msg(sched_fd, MSG_JOB_RESULT, buf, (uint32_t)n);
}

// Read any new bytes from fd at offset *pos and stream them. Updates *pos. 
static void drain_output(int sched_fd, int64_t job_id, int logfd, off_t *pos) {
    char chunk[4096];
    for (;;) {
        ssize_t r = pread(logfd, chunk, sizeof chunk, *pos);
        if (r <= 0) break;
        send_output(sched_fd, job_id, chunk, (size_t)r);
        *pos += r;
    }
}

/* macOS resident memory (bytes) of pid, or 0 on error. */
#if defined(__APPLE__)
static uint64_t rss_bytes(pid_t pid) {
    struct proc_taskinfo ti;
    int r = proc_pidinfo(pid, PROC_PIDTASKINFO, 0, &ti, sizeof ti);
    if (r < (int)sizeof ti) return 0;
    return ti.pti_resident_size;
}
#endif

static const char *signal_phrase(int sig) {
    switch (sig) {
        case SIGSEGV: return "SIGSEGV - Segmentation Fault";
        case SIGFPE:  return "SIGFPE - Floating Point Exception";
        case SIGILL:  return "SIGILL - Illegal Instruction";
        case SIGBUS:  return "SIGBUS - Bus Error";
        case SIGABRT: return "SIGABRT - Aborted";
        case SIGKILL: return "SIGKILL - Killed";
        case SIGTERM: return "SIGTERM - Terminated";
        case SIGXCPU: return "SIGXCPU - CPU time limit exceeded";
        case SIGPIPE: return "SIGPIPE - Broken Pipe";
        default:      return "signal";
    }
}

int jobrun_execute(int sched_fd, const job_spec_t *js, const unsigned char *binary_bytes, size_t binary_len, int is_root, int worker_id) {
    char tag[32];
    snprintf(tag, sizeof tag, "WORKER %d", worker_id);

    char jobdir[64];
    snprintf(jobdir, sizeof jobdir, "/tmp/osn_job_%lld", (long long)js->job_id);
    mkdir(jobdir, 0777);  

    char logpath[128];
    snprintf(logpath, sizeof logpath, "%s/output.log", jobdir);

    char binpath[160];
    if (js->transfer) {
        snprintf(binpath, sizeof binpath, "%s/%s", jobdir, js->argv[0]);
        int bfd = open(binpath, O_WRONLY | O_CREAT | O_TRUNC, 0755);
        if (bfd < 0 || write_n(bfd, binary_bytes, binary_len) != (ssize_t)binary_len) {
            if (bfd >= 0) close(bfd);
            send_result(sched_fd, js->job_id, RESULT_FAILED, 127, "Worker could not stage the executable");
            return -1;
        }
        close(bfd);
        chmod(binpath, 0755);
    }

    struct passwd *nobody = NULL;
    if (is_root) {
        nobody = getpwnam("nobody");
        if (nobody) {
            if (chown(jobdir, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(jobdir) failed: %s", (long long)js->job_id, strerror(errno));
            if (js->transfer && chown(binpath, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(binary) failed: %s", (long long)js->job_id, strerror(errno));
        } else {
            log_line(tag, "Job %lld: user 'nobody' not found; cannot drop privileges, NOT running job.", (long long)js->job_id);
            send_result(sched_fd, js->job_id, RESULT_FAILED, 1, "Privilege drop failed (no 'nobody' user)");
            return -1;
        }
    } else {
        log_line(tag, "WARNING: worker not running as root; job %lld runs WITHOUT privilege-dropping.", (long long)js->job_id);
    }

    log_line(tag, "Job %lld ASSIGNED, forking...", (long long)js->job_id);

    pid_t pid = fork();
    if (pid < 0) {
        send_result(sched_fd, js->job_id, RESULT_FAILED, 1, "Worker fork() failed");
        return -1;
    }

    if (pid == 0) {
        // Step 1: working directory (already created); chdir into it.
        if (chdir(jobdir) != 0) _exit(127);

        int out = open("output.log", O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (out < 0) _exit(127);
        dup2(out, STDOUT_FILENO);
        dup2(out, STDERR_FILENO);
        if (out > STDERR_FILENO) close(out);

        // Step 2: drop privileges
        if (is_root && nobody) {
            if (setgid(nobody->pw_gid) != 0) _exit(126);
            if (setuid(nobody->pw_uid) != 0) _exit(126);
        }

        // Step 3: CPU time limit 
        struct rlimit rl;
        rl.rlim_cur = rl.rlim_max = (rlim_t)js->time_sec;
        setrlimit(RLIMIT_CPU, &rl);

        // Step 4 
        if (js->ram_mb > 0) {
            rlim_t bytes = (rlim_t)(js->ram_mb * 1024ULL * 1024ULL);
            rl.rlim_cur = rl.rlim_max = bytes;
            setrlimit(RLIMIT_AS, &rl);
        }

        // Step 5: fork-bomb guard.
        rl.rlim_cur = rl.rlim_max = 64;
        setrlimit(RLIMIT_NPROC, &rl);

        /* Build the final argv for execvp. For a shipped binary run it by its
         * path inside the job dir; for a PATH command use argv[0] as-is. */
        char **argv = js->argv;
        char *saved0 = argv[0];
        if (js->transfer) {
            static char selfpath[160];
            snprintf(selfpath, sizeof selfpath, "./%s", saved0);
            argv[0] = selfpath;
        }
        execvp(js->transfer ? argv[0] : saved0, argv);
        _exit(127);
    }

    int logfd = open(logpath, O_RDONLY | O_CREAT, 0644);
    off_t pos = 0;

    time_t start = time(NULL);
    int killed_by_us = 0;
    const char *kill_reason = NULL;

    for (;;) {
        int status;
        pid_t w = waitpid(pid, &status, WNOHANG);
        if (w == pid) {
            // Final flush of output. 
            if (logfd >= 0) drain_output(sched_fd, js->job_id, logfd, &pos);

            job_result_t outcome = RESULT_FAILED;
            int code = 1;
            char diag[256];

            if (killed_by_us) {
                snprintf(diag, sizeof diag, "%s", kill_reason);
                code = -1;
            } else if (WIFEXITED(status)) {
                code = WEXITSTATUS(status);
                if (code == 0) {
                    outcome = RESULT_COMPLETED;
                    snprintf(diag, sizeof diag, "Exited with code 0");
                } else if (code == 127) {
                    snprintf(diag, sizeof diag, "Exited with code 127 (command not found)");
                } else {
                    snprintf(diag, sizeof diag, "Exited with code %d", code);
                }
            } else if (WIFSIGNALED(status)) {
                int sig = WTERMSIG(status);
                code = sig;
                if (sig == SIGXCPU) {
                    snprintf(diag, sizeof diag, "Wall-clock timeout exceeded (%ds limit)", js->time_sec);
                } else {
                    snprintf(diag, sizeof diag, "Terminated by signal %d (%s)", sig, signal_phrase(sig));
                }
            } else {
                snprintf(diag, sizeof diag, "Terminated abnormally");
            }

            if (outcome == RESULT_COMPLETED)
                log_line(tag, "Job %lld COMPLETED. %s", (long long)js->job_id, diag);
            else
                log_line(tag, "Job %lld FAILED. Diagnosis: %s", (long long)js->job_id, diag);

            send_result(sched_fd, js->job_id, outcome, code, diag);
            break;
        }

        if (logfd >= 0) drain_output(sched_fd, js->job_id, logfd, &pos);

        /* Wall-clock deadline (RLIMIT_CPU won't catch a sleeping job). */
        if (!killed_by_us && (time(NULL) - start) >= js->time_sec) {
            kill(pid, SIGKILL);
            killed_by_us = 1;
            kill_reason = "Wall-clock timeout exceeded";
            static char tr[64];
            snprintf(tr, sizeof tr, "Wall-clock timeout exceeded (%ds limit)", js->time_sec);
            kill_reason = tr;
        }

#if defined(__APPLE__)
        // macOS memory enforcement via RSS polling.
        if (!killed_by_us && js->ram_mb > 0) {
            uint64_t rss = rss_bytes(pid);
            if (rss > js->ram_mb * 1024ULL * 1024ULL) {
                kill(pid, SIGKILL);
                killed_by_us = 1;
                kill_reason = "Memory limit exceeded";
            }
        }
#endif

        usleep(OUTPUT_POLL_MS * 1000);  
    }

    if (logfd >= 0) close(logfd);

    unlink(logpath);
    if (js->transfer) unlink(binpath);
    rmdir(jobdir);
    return 0;
}
