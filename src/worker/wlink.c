#include "wlink.h"
#include "../common/net.h"

#include <fcntl.h>
#include <pthread.h>
#include <string.h>

static pthread_mutex_t g_send_lock = PTHREAD_MUTEX_INITIALIZER;
static int g_fd = -1;

static pthread_mutex_t g_job_lock = PTHREAD_MUTEX_INITIALIZER;
static struct {
    int active;
    int64_t job_id;
    pid_t pid;
    uint64_t ram_limit_mb;
    uint64_t rss_kb;
    uint64_t peak_kb;
    double cpu_sec;
    unsigned long faults;
    int cancel_requested;
} g_job;

void wlink_init(void) {
    pthread_mutex_lock(&g_job_lock);
    memset(&g_job, 0, sizeof g_job);
    pthread_mutex_unlock(&g_job_lock);
    pthread_mutex_lock(&g_send_lock);
    g_fd = -1;
    pthread_mutex_unlock(&g_send_lock);
}

void wlink_set_fd(int fd) {
    if (fd >= 0) {
        int flags = fcntl(fd, F_GETFD);
        if (flags >= 0) fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
    }
    pthread_mutex_lock(&g_send_lock);
    g_fd = fd;
    pthread_mutex_unlock(&g_send_lock);
}

int wlink_send(uint32_t type, const void *payload, uint32_t len) {
    pthread_mutex_lock(&g_send_lock);
    int fd = g_fd;
    int rc = (fd >= 0) ? send_msg(fd, type, payload, len) : -1;
    pthread_mutex_unlock(&g_send_lock);
    return rc;
}

void wlink_job_start(int64_t job_id, pid_t pid, uint64_t ram_limit_mb) {
    pthread_mutex_lock(&g_job_lock);
    g_job.active = 1;
    g_job.job_id = job_id;
    g_job.pid = pid;
    g_job.ram_limit_mb = ram_limit_mb;
    g_job.rss_kb = 0;
    g_job.peak_kb = 0;
    g_job.cpu_sec = 0.0;
    g_job.faults = 0;
    pthread_mutex_unlock(&g_job_lock);
}

void wlink_job_update(uint64_t rss_kb, double cpu_sec, unsigned long faults) {
    pthread_mutex_lock(&g_job_lock);
    if (g_job.active) {
        g_job.rss_kb  = rss_kb;
        if (rss_kb > g_job.peak_kb) g_job.peak_kb = rss_kb;
        g_job.cpu_sec = cpu_sec;
        g_job.faults  = faults;
    }
    pthread_mutex_unlock(&g_job_lock);
}

void wlink_job_end(void) {
    pthread_mutex_lock(&g_job_lock);
    g_job.active = 0;
    g_job.cancel_requested = 0;
    pthread_mutex_unlock(&g_job_lock);
}

int wlink_job_cancel_requested(int64_t job_id) {
    pthread_mutex_lock(&g_job_lock);
    int requested = g_job.active && g_job.job_id == job_id && g_job.cancel_requested;
    pthread_mutex_unlock(&g_job_lock);
    return requested;
}

void wlink_job_request_cancel(int64_t job_id) {
    pthread_mutex_lock(&g_job_lock);
    if (g_job.active && g_job.job_id == job_id) g_job.cancel_requested = 1;
    pthread_mutex_unlock(&g_job_lock);
}

int wlink_job_snapshot(int64_t *job_id, pid_t *pid, uint64_t *ram_limit_mb, uint64_t *rss_kb, uint64_t *peak_kb, double *cpu_sec, unsigned long *faults) {
    pthread_mutex_lock(&g_job_lock);
    int active = g_job.active;
    if (active) {
        if (job_id)*job_id = g_job.job_id;
        if (pid)*pid = g_job.pid;
        if (ram_limit_mb) *ram_limit_mb = g_job.ram_limit_mb;
        if (rss_kb)*rss_kb = g_job.rss_kb;
        if (peak_kb)*peak_kb = g_job.peak_kb;
        if (cpu_sec)*cpu_sec = g_job.cpu_sec;
        if (faults)*faults = g_job.faults;
    }
    pthread_mutex_unlock(&g_job_lock);
    return active;
}
