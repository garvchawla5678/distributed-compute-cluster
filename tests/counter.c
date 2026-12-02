// Section 14 test job: a counter that checkpoints its progress.
//
//   usage: counter [TARGET=60] [STEP_MS=300] [SAVE=1]
//
// - On start it reads $OSN_CHECKPOINT_DIR/state. If it holds a number N it prints
//   "start N" and continues from N; otherwise it prints "start 0".
// - Every STEP_MS it prints "count N" and (if SAVE=1) writes N+1 to state.tmp,
//   then rename()s it to state, so nobody ever reads a half-written checkpoint.
// - On SIGTERM (what `migrate` sends first) it writes one last checkpoint,
//   prints "sigterm at N" and exits with status 143.
// - SAVE=0 makes a job that never writes state (it must restart from scratch).
// - When it reaches TARGET it prints "done TARGET" and exits 0.
#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

static volatile sig_atomic_t g_term = 0;
static void on_term(int s) { (void)s; g_term = 1; }

static char g_state[4096], g_tmp[4096];

static void save(long next) {
    if (!g_state[0]) return;
    FILE *f = fopen(g_tmp, "w");
    if (!f) { fprintf(stderr, "counter: cannot write %s: %s\n", g_tmp, strerror(errno)); return; }
    fprintf(f, "%ld\n", next);
    fflush(f);
    fsync(fileno(f));
    fclose(f);
    if (rename(g_tmp, g_state) != 0)
        fprintf(stderr, "counter: rename failed: %s\n", strerror(errno));
}

int main(int argc, char **argv) {
    long target = argc > 1 ? atol(argv[1]) : 60;
    long step   = argc > 2 ? atol(argv[2]) : 300;
    int  dosave = argc > 3 ? atoi(argv[3]) : 1;
    if (step < 1) step = 1;

    const char *dir = getenv("OSN_CHECKPOINT_DIR");
    if (dir && *dir) {
        snprintf(g_state, sizeof g_state, "%s/state", dir);
        snprintf(g_tmp, sizeof g_tmp, "%s/state.tmp", dir);
    }

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_term;
    sigaction(SIGTERM, &sa, NULL);

    long n = 0;
    if (g_state[0]) {
        FILE *f = fopen(g_state, "r");
        if (f) {
            if (fscanf(f, "%ld", &n) != 1 || n < 0) n = 0;
            fclose(f);
        }
    }
    printf("start %ld\n", n);
    fflush(stdout);

    struct timespec ts = { step / 1000, (step % 1000) * 1000000L };
    while (n < target) {
        if (g_term) {
            if (dosave) save(n);
            printf("sigterm at %ld\n", n);
            fflush(stdout);
            return 143;
        }
        printf("count %ld\n", n);
        fflush(stdout);
        nanosleep(&ts, NULL);               // EINTR on SIGTERM is fine: loop re-checks
        n++;
        if (dosave) save(n);
    }
    printf("done %ld\n", target);
    fflush(stdout);
    return 0;
}