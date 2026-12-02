#include "jobrun.h"
#include "cache.h"
#include "../common/net.h"
#include "../common/log.h"
#include "../common/protocol.h"
#include "wlink.h"
#include "telemetry.h"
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
#include <dirent.h>

#if defined(__APPLE__)
#  include <libproc.h>
#endif

void jobrun_free_argv(job_spec_t *js) {
    if (!js) return;
    free(js->ckpt);
    js->ckpt = NULL;
    js->ckpt_len = 0;
    if (!js->argv) return;
    for (int i = 0; i < js->argc; i++) free(js->argv[i]);
    free(js->argv);
    js->argv = NULL;
    js->argc = 0;
}

/* Sends the MSG_JOB_OUTPUT frame: "<job_id>\n" header + raw bytes. */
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

/* Sends the final MSG_JOB_RESULT line. */
static void send_result(int64_t job_id, job_result_t outcome, int code_or_sig, const char *diagnosis) {
    char buf[512];
    const char *word = osn_result_name(outcome);
    int n = snprintf(buf, sizeof buf, "%lld %s %d %s\n", (long long)job_id, word, code_or_sig, diagnosis ? diagnosis : "");
    if (n > 0) wlink_send(MSG_JOB_RESULT, buf, (uint32_t)n);
}

/* Read any new bytes from fd at offset *pos and stream them. Updates *pos. */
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

static int copy_file_to(const char *src_path, const char *dst_path, int *missing_src) {
    if (missing_src) *missing_src = 0;
    int sfd = open(src_path, O_RDONLY | O_CLOEXEC);
    if (sfd < 0) {
        if (missing_src && (errno == ENOENT || errno == EACCES || errno == ENOTDIR))
            *missing_src = 1;
        return -1;
    }

    int dfd = open(dst_path, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0755);   /* no leak into a concurrent fork: ETXTBSY */
    if (dfd < 0) {
        close(sfd);
        return -1;
    }

    char buf[16384];
    for (;;) {
        ssize_t r = read(sfd, buf, sizeof buf);
        if (r > 0) {
            if (write_n(dfd, buf, (size_t)r) != r) {
                close(sfd);
                close(dfd);
                unlink(dst_path);
                return -1;
            }
        } else if (r == 0) {
            break;
        } else {
            if (errno == EINTR) continue;
            close(sfd);
            close(dfd);
            unlink(dst_path);
            return -1;
        }
    }

    close(sfd);
    if (close(dfd) != 0) {
        unlink(dst_path);
        return -1;
    }
    return 0;
}

static const char *kill_text(wjob_kill_reason_t wk) {
    return wk == WJOB_KILL_PREEMPT ? "Preempted by higher-priority job" : wk == WJOB_KILL_MIGRATE ? "Migrated by request" : "Cancelled by user (killed by worker)";
}

static job_result_t kill_result(wjob_kill_reason_t wk) {
    return wk == WJOB_KILL_PREEMPT ? RESULT_PREEMPTED : wk == WJOB_KILL_MIGRATE ? RESULT_MIGRATED : RESULT_CANCELLED;
}

// Section 14: checkpoints 

typedef struct {        // what the watcher last saw of checkpoint/state
    ino_t ino;
    off_t size;
    time_t mtime_s;
    long mtime_ns;
    unsigned seq;       // checkpoints sent for this run 
} ckpt_watch_t;

#if defined(__APPLE__)
#  define ST_MTIME_NS(st) ((st).st_mtimespec.tv_nsec)
#else
#  define ST_MTIME_NS(st) ((st).st_mtim.tv_nsec)
#endif

// Delete every file in the checkpoint dir, then the dir itself
static void remove_ckpt_dir(const char *ckdir) {
    int dfd = open(ckdir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    DIR *d = dfd >= 0 ? fdopendir(dfd) : NULL;
    if (!d) {
        if (dfd >= 0) close(dfd);
        unlink(ckdir);
        return;
    }
    struct dirent *e;
    while ((e = readdir(d)) != NULL) {
        if (!strcmp(e->d_name, ".") || !strcmp(e->d_name, "..")) continue;
        unlinkat(dfd, e->d_name, 0);        /* relative to the opened dir: no path games */
    }
    closedir(d);
    rmdir(ckdir);
}

static void remove_job_dir(const char *jobdir) {
    char ckdir[PATH_MAX];
    snprintf(ckdir, sizeof ckdir, "%s/checkpoint", jobdir);
    remove_ckpt_dir(ckdir);
    rmdir(jobdir);
}

// Remember the current state file so the watcher only reports NEW checkpoints. 
static void ckpt_note(const struct stat *st, ckpt_watch_t *cw) {
    cw->ino = st->st_ino;
    cw->size = st->st_size;
    cw->mtime_s = st->st_mtime;
    cw->mtime_ns = ST_MTIME_NS(*st);
}

static void ckpt_setup(const job_spec_t *js, const char *tag, const char *ckdir, ckpt_watch_t *cw) {
    memset(cw, 0, sizeof *cw);
    remove_ckpt_dir(ckdir);                 
    if (mkdir(ckdir, 0755) != 0) {
        log_line(tag, "Job %lld: cannot create %s: %s", (long long)js->job_id, ckdir, strerror(errno));
        return;
    }
    if (!js->ckpt) return;

    char tmp[PATH_MAX], dst[PATH_MAX];
    snprintf(tmp, sizeof tmp, "%s/" CHECKPOINT_FILE ".restore", ckdir);
    snprintf(dst, sizeof dst, "%s/" CHECKPOINT_FILE, ckdir);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0 || write_n(fd, js->ckpt, js->ckpt_len) != (ssize_t)js->ckpt_len || close(fd) != 0 ||
        rename(tmp, dst) != 0) {
        if (fd >= 0) close(fd);
        unlink(tmp);
        log_line(tag, "Job %lld: could not restore checkpoint: %s (job starts from scratch)",
                 (long long)js->job_id, strerror(errno));
        return;
    }
    struct stat st;
    if (stat(dst, &st) == 0) ckpt_note(&st, cw);
    log_line(tag, "Job %lld restored checkpoint (%zu bytes)", (long long)js->job_id, js->ckpt_len);
}

/* Called every poll (~500 ms) and once after the job exits: if "state" changed,
 send it to the scheduler as MSG_CHECKPOINT. */
static void ckpt_poll(int64_t job_id, const char *tag, const char *ckdir, ckpt_watch_t *cw) {
    char path[PATH_MAX];
    snprintf(path, sizeof path, "%s/" CHECKPOINT_FILE, ckdir);
    struct stat st;
    if (lstat(path, &st) != 0 || !S_ISREG(st.st_mode)) return;   /* ignore symlinks etc. */
    if (st.st_ino == cw->ino && st.st_size == cw->size &&
        st.st_mtime == cw->mtime_s && ST_MTIME_NS(st) == cw->mtime_ns) return;
    ckpt_note(&st, cw);                     
    if (st.st_size > CHECKPOINT_MAX_BYTES) {
        log_line(tag, "Job %lld checkpoint too large (%lld bytes > %d); ignored.", (long long)job_id, (long long)st.st_size, CHECKPOINT_MAX_BYTES);
        return;
    }
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);   /* swapped for a link after lstat? refuse */
    struct stat fst;
    if (fd < 0) return;
    if (fstat(fd, &fst) != 0 || !S_ISREG(fst.st_mode)) { close(fd); return; }
    char hdr[64];
    char *buf = malloc(sizeof hdr + CHECKPOINT_MAX_BYTES + 1);
    if (!buf) { close(fd); return; }
    char *data = buf + sizeof hdr;
    size_t len = 0;
    ssize_t r;
    while (len <= CHECKPOINT_MAX_BYTES && (r = read(fd, data + len, CHECKPOINT_MAX_BYTES + 1 - len)) > 0) len += (size_t)r;
    close(fd);
    if (len > CHECKPOINT_MAX_BYTES) { free(buf); return; }   // grew while reading 

    cw->seq++;
    int hl = snprintf(hdr, sizeof hdr, "%lld %u %zu\n", (long long)job_id, cw->seq, len);
    char *msg = data - hl;                  
    memcpy(msg, hdr, (size_t)hl);
    wlink_send(MSG_CHECKPOINT, msg, (uint32_t)(hl + (int)len));
    free(buf);
    log_line(tag, "Job %lld checkpoint #%u sent (%zu bytes)", (long long)job_id, cw->seq, len);
}

static int handle_pre_fork_kill(const job_spec_t *js, const char *tag, const char *jobdir, const char *binpath, int has_bin) {
    wjob_kill_reason_t wk = wlink_job_kill_reason(js->job_id);
    if (wk == WJOB_KILL_NONE) return 0;

    job_result_t res = kill_result(wk);
    log_line(tag, "Job %lld %s (before fork; resources freed).", (long long)js->job_id, osn_result_name(res));
    send_result(js->job_id, res, -1, kill_text(wk));
    wlink_job_end(js->job_id);
    if (has_bin && binpath[0] != '\0') unlink(binpath);
    remove_job_dir(jobdir);
    return 1;
}


int jobrun_execute(const job_spec_t *js, const unsigned char *binary_bytes, size_t binary_len, const char *cached_path, int is_root, int worker_id) {
    char tag[32];
    snprintf(tag, sizeof tag, "WORKER %d", worker_id);

    char jobdir[64];
    snprintf(jobdir, sizeof jobdir, "/tmp/osn_job_%lld", (long long)js->job_id);
    mkdir(jobdir, 0777);

    char logpath[128];
    snprintf(logpath, sizeof logpath, "%s/output.log", jobdir);
    unlink(logpath);

    char exec_name[256] = "";
    char binpath[PATH_MAX] = "";
    if (handle_pre_fork_kill(js, tag, jobdir, binpath, 0)) return 0;

    if (js->transfer != 0) {
        if (!js->argv || js->argc < 1 || !js->argv[0] || js->argv[0][0] == '\0') {
            send_result(js->job_id, RESULT_FAILED, 127, "Worker received empty binary name");
            wlink_job_end(js->job_id);
            rmdir(jobdir);
            return -1;
        }
        cache_sanitize_basename(js->argv[0], exec_name, sizeof exec_name);
        int bp = snprintf(binpath, sizeof binpath, "%s/%s", jobdir, exec_name);
        if (bp <= 0 || (size_t)bp >= sizeof binpath) {
            send_result(js->job_id, RESULT_FAILED, 127, "Staged binary path too long");
            wlink_job_end(js->job_id);
            rmdir(jobdir);
            return -1;
        }
        unlink(binpath);

        if (binary_bytes != NULL) {
            int bfd = open(binpath, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0755);  
            if (bfd < 0 || (binary_len > 0 && write_n(bfd, binary_bytes, binary_len) != (ssize_t)binary_len)) {
                if (bfd >= 0) close(bfd);
                unlink(binpath);
                send_result(js->job_id, RESULT_FAILED, 127, "Worker could not stage the executable");
                wlink_job_end(js->job_id);
                rmdir(jobdir);
                return -1;
            }
            close(bfd);
        } else if (cached_path && cached_path[0] != '\0') {
            int missing_src = 0;
            if (copy_file_to(cached_path, binpath, &missing_src) != 0) {
                wlink_job_end(js->job_id);
                rmdir(jobdir);
                if (missing_src && js->transfer == 2) {
                    return -2;
                }
                send_result(js->job_id, RESULT_FAILED, 127, "Worker could not stage cached executable");
                return -1;
            }
        } else {
            send_result(js->job_id, RESULT_FAILED, 127, "Worker missing binary payload");
            wlink_job_end(js->job_id);
            rmdir(jobdir);
            return -1;
        }
        chmod(binpath, 0755);
    }
    char ckdir[96];                 /* jobdir is < 64 bytes */
    snprintf(ckdir, sizeof ckdir, "%s/checkpoint", jobdir);
    ckpt_watch_t cw;
    ckpt_setup(js, tag, ckdir, &cw);

    struct passwd pwd_buf;
    struct passwd *nobody = NULL;
    char pw_str[4096];
    if (is_root) {
        if (getpwnam_r("nobody", &pwd_buf, pw_str, sizeof pw_str, &nobody) != 0) {
            nobody = NULL;
        }
        if (nobody) {
            if (chown(jobdir, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(jobdir) failed: %s", (long long)js->job_id, strerror(errno));
            if (js->transfer != 0 && chown(binpath, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(binary) failed: %s", (long long)js->job_id, strerror(errno));
            /* the job (as nobody) must be able to write + rename inside its checkpoint dir */
            char ckstate[PATH_MAX];
            snprintf(ckstate, sizeof ckstate, "%s/" CHECKPOINT_FILE, ckdir);
            if (chown(ckdir, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(checkpoint dir) failed: %s", (long long)js->job_id, strerror(errno));
            if (js->ckpt && chown(ckstate, nobody->pw_uid, nobody->pw_gid) != 0)
                log_line(tag, "Job %lld: chown(checkpoint) failed: %s", (long long)js->job_id, strerror(errno));
        } else {
            log_line(tag, "Job %lld: user 'nobody' not found; cannot drop privileges, NOT running job.", (long long)js->job_id);
            send_result(js->job_id, RESULT_FAILED, 1, "Privilege drop failed (no 'nobody' user)");
            wlink_job_end(js->job_id);
            if (js->transfer != 0) unlink(binpath);
            remove_job_dir(jobdir);
            return -1;
        }
    } else {
        log_line(tag, "WARNING: worker not running as root; job %lld runs WITHOUT privilege-dropping.", (long long)js->job_id);
    }

    if (handle_pre_fork_kill(js, tag, jobdir, binpath, js->transfer != 0)) return 0;

    log_line(tag, "Job %lld ASSIGNED, forking...", (long long)js->job_id);

    pid_t pid = fork();
    if (pid < 0) {
        send_result(js->job_id, RESULT_FAILED, 1, "Worker fork() failed");
        wlink_job_end(js->job_id);
        if (js->transfer != 0) unlink(binpath);
        remove_job_dir(jobdir);
        return -1;
    }

    if (pid == 0) {
        char selfpath[PATH_MAX];
        setpgid(0, 0);
        signal(SIGINT, SIG_DFL);
        signal(SIGPIPE, SIG_DFL);   /* worker ignores these; don't leak that into the job */
        signal(SIGTTIN, SIG_DFL);
        int devnull = open("/dev/null", O_RDONLY);   /* job must not read the worker's terminal */
        if (devnull >= 0) { dup2(devnull, STDIN_FILENO); if (devnull > STDIN_FILENO) close(devnull); }

        /* Step 1: working directory (already created); chdir into it. */
        if (chdir(jobdir) != 0) _exit(127);
        setenv(CHECKPOINT_ENV, ckdir, 1);

        int out = open("output.log", O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (out < 0) _exit(127);
        dup2(out, STDOUT_FILENO);
        dup2(out, STDERR_FILENO);
        if (out > STDERR_FILENO) close(out);

        /* Step 2: drop privileges */
        if (is_root && nobody) {
            if (setgid(nobody->pw_gid) != 0) _exit(126);
            if (setuid(nobody->pw_uid) != 0) _exit(126);
        }

        /* Step 3: CPU time limit */
        struct rlimit rl;
        rl.rlim_cur = (rlim_t)js->time_sec;      /* SIGXCPU at the limit (reported as timeout); */
        rl.rlim_max = (rlim_t)js->time_sec + 1;  /* hard = soft would make the kernel SIGKILL */
        setrlimit(RLIMIT_CPU, &rl);

        /* Step 4: memory limit */
        if (js->ram_mb > 0) {
            rlim_t bytes = (rlim_t)(js->ram_mb * 1024ULL * 1024ULL);
            rl.rlim_cur = rl.rlim_max = bytes;
            setrlimit(RLIMIT_AS, &rl);
        }

        /* Step 5: fork-bomb guard */
        rl.rlim_cur = rl.rlim_max = 64;
        setrlimit(RLIMIT_NPROC, &rl);

        /* Build the final argv for execvp. For a shipped/cached binary run it
         * by ./<exec_name> inside the job dir; for a PATH command use argv[0]. */
        char **argv = js->argv;
        char *saved0 = argv[0];
        if (js->transfer != 0) {
            snprintf(selfpath, sizeof selfpath, "./%s", exec_name);
            argv[0] = selfpath;
        }
        /* ETXTBSY: another job thread's fork may briefly still hold our staged binary
         * open for writing (until that child execs). Retry for up to ~0.5 s. */
        for (int tries = 0; tries < 50; tries++) {
            execvp(js->transfer != 0 ? argv[0] : saved0, argv);
            if (errno != ETXTBSY) break;
            usleep(10000);
        }
        fprintf(stderr, "execvp(%s) failed: %s\n", argv[0], strerror(errno));
        fflush(stderr);
        _exit(127);
    }

    setpgid(pid, pid);              /* same as the child does; avoids a race */
    wlink_job_start(js->job_id, pid, js->ram_mb);

    int logfd = -1;
    off_t pos = 0;

    time_t start = time(NULL);
    int killed_by_us = 0;
    wjob_kill_reason_t req_kill = WJOB_KILL_NONE;
    const char *kill_reason = NULL;
    char timeout_reason[64];        /* per-thread: several jobs run at once */

    for (;;) {
        int status;
        pid_t w = waitpid(pid, &status, WNOHANG);
        if (w == pid) {
            /* Final flush of output. */
            if (logfd < 0) logfd = open(logpath, O_RDONLY | O_CLOEXEC);
            if (logfd >= 0) drain_output(js->job_id, logfd, &pos);
            ckpt_poll(js->job_id, tag, ckdir, &cw);

            job_result_t outcome = RESULT_FAILED;
            int code = 1;
            char diag[256];

            /* control.c may have SIGKILLed it between two of our polls. */
            if (!killed_by_us && (req_kill = wlink_job_kill_reason(js->job_id)) != WJOB_KILL_NONE)
                kill_reason = kill_text(req_kill);

            if (req_kill != WJOB_KILL_NONE || killed_by_us) {
                outcome = req_kill != WJOB_KILL_NONE ? kill_result(req_kill) : RESULT_FAILED;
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
                if (sig == SIGXCPU || (sig == SIGKILL && time(NULL) - start >= js->time_sec)) {
                    snprintf(diag, sizeof diag, "Wall-clock timeout exceeded (%ds limit)", js->time_sec);
                } else {
                    snprintf(diag, sizeof diag, "Terminated by signal %d (%s)", sig, signal_phrase(sig));
                }
            } else {
                snprintf(diag, sizeof diag, "Terminated abnormally");
            }

            if (outcome == RESULT_COMPLETED)
                log_line(tag, "Job %lld COMPLETED. %s", (long long)js->job_id, diag);
            else if (outcome != RESULT_FAILED)      /* CANCELLED / PREEMPTED / MIGRATED */
                log_line(tag, "Job %lld %s (%s and reaped; resources freed).", (long long)js->job_id, osn_result_name(outcome), outcome == RESULT_MIGRATED ? "stopped" : "killed");
            else
                log_line(tag, "Job %lld FAILED. Diagnosis: %s", (long long)js->job_id, diag);

            wlink_job_flush_telemetry(js->job_id);         /* Section 5D: final sample -> Peak RAM */
            send_result(js->job_id, outcome, code, diag);   /* no-op if the scheduler link is gone */
            {
                uint64_t peak_kb = wlink_job_peak(js->job_id);
                log_line(tag, "Job %lld peak RAM %lluKB.", (long long)js->job_id, (unsigned long long)peak_kb);
            }
            wlink_job_end(js->job_id);
            break;
        }

        if (logfd < 0) logfd = open(logpath, O_RDONLY | O_CLOEXEC);
        if (logfd >= 0) drain_output(js->job_id, logfd, &pos);
        ckpt_poll(js->job_id, tag, ckdir, &cw);

        uint64_t rss_kb = 0; double cpu_sec = 0.0; unsigned long faults = 0;
        if (telem_sample(pid, &rss_kb, &cpu_sec, &faults) == 0)
            wlink_job_update(js->job_id, rss_kb, cpu_sec, faults);

        if (!killed_by_us) {
            wjob_kill_reason_t wk = wlink_job_kill_reason(js->job_id);
            if (wk == WJOB_KILL_MIGRATE) {
                if (wlink_job_migrate_age_ms(js->job_id) >= MIGRATE_GRACE_SEC * 1000LL) {
                    kill(-pid, SIGKILL);
                    kill(pid, SIGKILL);
                    killed_by_us = 1;
                    req_kill = wk;
                    kill_reason = kill_text(wk);
                    log_line(tag, "Job %lld still running: SIGKILL after %ds migration grace.", (long long)js->job_id, MIGRATE_GRACE_SEC);
                }
            } else if (wk != WJOB_KILL_NONE) {
                kill(-pid, SIGKILL);
                kill(pid, SIGKILL);
                killed_by_us = 1;
                req_kill = wk;
                kill_reason = kill_text(wk);
            }
        }

        /* Wall-clock deadline (RLIMIT_CPU won't catch a sleeping job). */
        if (!killed_by_us && (time(NULL) - start) >= js->time_sec) {
            kill(-pid, SIGKILL);
            kill(pid, SIGKILL);
            killed_by_us = 1;
            snprintf(timeout_reason, sizeof timeout_reason, "Wall-clock timeout exceeded (%ds limit)", js->time_sec);
            kill_reason = timeout_reason;
            log_line(tag, "Job %lld: %s", (long long)js->job_id, timeout_reason);
        }

#if defined(__APPLE__)
        /* macOS memory enforcement via RSS polling. */
        if (!killed_by_us && js->ram_mb > 0) {
            uint64_t rss = rss_bytes(pid);
            if (rss > js->ram_mb * 1024ULL * 1024ULL) {
                kill(-pid, SIGKILL);
                kill(pid, SIGKILL);
                killed_by_us = 1;
                kill_reason = "Memory limit exceeded";
                log_line(tag, "Job %lld: %s", (long long)js->job_id, kill_reason);
            }
        }
#endif

        usleep(OUTPUT_POLL_MS * 1000);
    }

    if (logfd >= 0) close(logfd);

    unlink(logpath);
    if (js->transfer != 0) unlink(binpath);
    remove_job_dir(jobdir);
    return 0;
}