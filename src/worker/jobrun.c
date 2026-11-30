#include "jobrun.h"
#include "../common/net.h"
#include "../common/log.h"
#include "../common/protocol.h"
#include "wlink.h"
#include "telemetry.h"
#include "control.h"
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
#include <limits.h>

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
static void send_output(int64_t job_id, const char *data, size_t len) {
    if (len == 0) return;
    char hdr[32];
    int hlen = snprintf(hdr, sizeof hdr, "%lld\n", (long long)job_id);
    size_t total = (size_t)hlen + len;
    char *buf = malloc(total);
    if (!buf) return;
    memcpy(buf, hdr, (size_t)hlen);
    memcpy(buf + hlen, data, len);
    wlink_send(MSG_JOB_OUTPUT, buf, (uint32_t)total);
    free(buf);
}

// Sends the final MSG_JOB_RESULT line. 
static void send_result(int64_t job_id, job_result_t outcome, int code_or_sig, const char *diagnosis) {
    char buf[512];
    const char *word = outcome == RESULT_COMPLETED ? "COMPLETED"
                     : outcome == RESULT_CANCELLED ? "CANCELLED" : "FAILED";
    int n = snprintf(buf, sizeof buf, "%lld %s %d %s\n", (long long)job_id, word, code_or_sig, diagnosis ? diagnosis : "");
    if (n > 0) wlink_send(MSG_JOB_RESULT, buf, (uint32_t)n);
}

// Read any new bytes from fd at offset *pos and stream them. Updates *pos. 
static void drain_output(int64_t job_id, int logfd, off_t *pos) {
    char chunk[4096];
    for (;;) {
        ssize_t r = pread(logfd, chunk, sizeof chunk, *pos);
        if (r <= 0) break;
        send_output(job_id, chunk, (size_t)r);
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

int jobrun_execute(const job_spec_t *js, const unsigned char *binary_bytes, size_t binary_len, int is_root, int worker_id) {
    char tag[32];
    snprintf(tag, sizeof tag, "WORKER %d", worker_id);

    char jobdir[64];
    snprintf(jobdir, sizeof jobdir, "/tmp/osn_job_%lld", (long long)js->job_id);
    mkdir(jobdir, 0777);  

    char logpath[128];
    snprintf(logpath, sizeof logpath, "%s/output.log", jobdir);

    char binpath[PATH_MAX];
    if (js->transfer) {
        if (!js->argv || js->argc < 1 || !js->argv[0] || js->argv[0][0] == '\0') {
            send_result(js->job_id, RESULT_FAILED, 127, "Worker received empty binary name");
            return -1;
        }
        int bp = snprintf(binpath, sizeof binpath, "%s/%s", jobdir, js->argv[0]);
        if (bp <= 0 || (size_t)bp >= sizeof binpath) {
            send_result(js->job_id, RESULT_FAILED, 127, "Staged binary path too long");
            return -1;
        }
        int bfd = open(binpath, O_WRONLY | O_CREAT | O_TRUNC, 0755);
        if (bfd < 0 || write_n(bfd, binary_bytes, binary_len) != (ssize_t)binary_len) {
            if (bfd >= 0) close(bfd);
            send_result(js->job_id, RESULT_FAILED, 127, "Worker could not stage the executable");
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
            send_result(js->job_id, RESULT_FAILED, 1, "Privilege drop failed (no 'nobody' user)");
            return -1;
        }
    } else {
        log_line(tag, "WARNING: worker not running as root; job %lld runs WITHOUT privilege-dropping.", (long long)js->job_id);
    }

    log_line(tag, "Job %lld ASSIGNED, forking...", (long long)js->job_id);

    pid_t pid = fork();
    if (pid < 0) {
        send_result(js->job_id, RESULT_FAILED, 1, "Worker fork() failed");
        return -1;
    }

    if (pid == 0) {
        /* Part C (5C/9): own process group, so Ctrl+C on the worker's terminal
         * (which now means "drain") is NOT delivered to the job, and a cancel
         * can kill the job's whole process tree with kill(-pid, ...). */
        setpgid(0, 0);
        signal(SIGINT, SIG_DFL);
        signal(SIGPIPE, SIG_DFL);   /* worker ignores these; don't leak that into the job */
        signal(SIGTTIN, SIG_DFL);
        int devnull = open("/dev/null", O_RDONLY);   /* job must not read the worker's terminal */
        if (devnull >= 0) { dup2(devnull, STDIN_FILENO); if (devnull > STDIN_FILENO) close(devnull); }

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
        fprintf(stderr, "execvp(%s) failed: %s\n", argv[0], strerror(errno));
        fflush(stderr);
        _exit(127);
    }

    setpgid(pid, pid);              /* same as the child does; avoids a race */
    wlink_job_start(js->job_id, pid, js->ram_mb);
    ctl_set_running(js->job_id);

    int logfd = open(logpath, O_RDONLY | O_CREAT, 0644);
    off_t pos = 0;

    time_t start = time(NULL);
    int killed_by_us = 0;
    const char *kill_reason = NULL;
    int cancelled = 0;              /* 5C: killed because the scheduler sent MSG_KILL_JOB */
    int conn_lost = 0;              /* scheduler went away: kill the job, report nothing */

    for (;;) {
        int status;
        pid_t w = waitpid(pid, &status, WNOHANG);
        if (w == pid) {
            // Final flush of output. 
            if (logfd >= 0) drain_output(js->job_id, logfd, &pos);

            job_result_t outcome = RESULT_FAILED;
            int code = 1;
            char diag[256];

            if (cancelled) {
                outcome = RESULT_CANCELLED;
                snprintf(diag, sizeof diag, "%s", kill_reason);
                code = -1;
            } else if (killed_by_us) {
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
            else if (outcome == RESULT_CANCELLED)
                log_line(tag, "Job %lld CANCELLED (killed and reaped; resources freed).", (long long)js->job_id);
            else
                log_line(tag, "Job %lld FAILED. Diagnosis: %s", (long long)js->job_id, diag);

            if (!conn_lost) send_result(js->job_id, outcome, code, diag);
            {
                uint64_t peak_kb = 0;
                if (wlink_job_snapshot(NULL, NULL, NULL, NULL, &peak_kb, NULL, NULL))
                    log_line(tag, "Job %lld peak RAM %lluKB.", (long long)js->job_id, (unsigned long long)peak_kb);
            }
            wlink_job_end();
            break;
        }

        if (logfd >= 0) drain_output(js->job_id, logfd, &pos);

        uint64_t rss_kb = 0; double cpu_sec = 0.0; unsigned long faults = 0;
        if (telem_sample(pid, &rss_kb, &cpu_sec, &faults) == 0)
            wlink_job_update(rss_kb, cpu_sec, faults);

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

        /* Was: usleep(OUTPUT_POLL_MS * 1000).  Same ~500 ms cadence, but we
         * also watch the scheduler socket (MSG_KILL_JOB) and stdin (drain). */
        int ev = ctl_wait(js->job_id, OUTPUT_POLL_MS);
        if (ev == CTL_EV_KILL_RUNNING && !cancelled) {
            kill(-pid, SIGKILL);      /* whole process group ... */
            kill(pid, SIGKILL);       /* ... and the child itself, in case setpgid lost a race */
            cancelled = 1;
            killed_by_us = 1;
            kill_reason = "Cancelled by user (killed by worker)";
            log_line(tag, "[OSN_KILLED] Job %lld killed with SIGKILL (cancel requested by scheduler).",
                     (long long)js->job_id);
        } else if (ev == CTL_EV_CONN_LOST && !conn_lost) {
            kill(-pid, SIGKILL);
            kill(pid, SIGKILL);
            conn_lost = 1;
            killed_by_us = 1;
            kill_reason = "Worker lost connection to scheduler";
            log_line(tag, "[OSN_KILLED] Job %lld killed: lost connection to scheduler.",
                     (long long)js->job_id);
        } else if (ev == CTL_EV_CONN_LOST) {
            usleep(50 * 1000);        /* socket is dead; just wait for the reap */
        }
    }

    ctl_set_running(-1);
    if (logfd >= 0) close(logfd);

    unlink(logpath);
    if (js->transfer) unlink(binpath);
    rmdir(jobdir);
    return 0;
}