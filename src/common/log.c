#include "log.h"
#include "protocol.h"
#include <stdio.h>
#include <stdarg.h>
#include <time.h>
#include <pthread.h>

static pthread_mutex_t g_log_mutex = PTHREAD_MUTEX_INITIALIZER;

static void write_timestamp(FILE *out) {
    time_t now = time(NULL);
    struct tm tmv;
    localtime_r(&now, &tmv);
    char buf[16];
    strftime(buf, sizeof buf, "%H:%M:%S", &tmv);
    fprintf(out, "[%s] ", buf);
}

void log_line(const char *tag, const char *fmt, ...) {
    pthread_mutex_lock(&g_log_mutex);

    write_timestamp(stdout);
    fprintf(stdout, "[%s] ", tag ? tag : "?");

    va_list ap;
    va_start(ap, fmt);
    vfprintf(stdout, fmt, ap);
    va_end(ap);

    fputc('\n', stdout);
    fflush(stdout);

    pthread_mutex_unlock(&g_log_mutex);
}
