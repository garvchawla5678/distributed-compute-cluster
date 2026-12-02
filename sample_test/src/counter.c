// counts 1..60, one step per second, and saves its progress every 5 steps.
// After a migrate (or a retry on another worker) it must continue from the saved step, not from 1.
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(void) {
    const char *dir = getenv("OSN_CHECKPOINT_DIR");
    char path[600], tmp[600];
    int i = 1;  // default: start from the beginning
    if (dir) {
        snprintf(path, sizeof(path), "%s/state", dir);
        snprintf(tmp, sizeof(tmp), "%s/state.tmp", dir);
        FILE *f = fopen(path, "r");
        if (f) {
            if (fscanf(f, "%d", &i) != 1) {
                i = 1;
            }
            fclose(f);
            printf("RESUMED from saved step %d\n", i);
            fflush(stdout);
        }
    }
    for (; i <= 60; i++) {
        printf("step %d\n", i);
        fflush(stdout);
        sleep(1);
        if (dir && i % 5 == 0) {
            FILE *f = fopen(tmp, "w");  // write a temp file, then rename: never a half-written state
            if (f) {
                fprintf(f, "%d\n", i);
                fclose(f);
                rename(tmp, path);
            }
        }
    }
    return 0;
}
