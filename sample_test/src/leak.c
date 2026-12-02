// Allocates and touches 10 MB every second. Submit with -ram 100: it must be killed for memory,
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int main(void) {
    for (;;) {
        char *p = malloc(10 << 20);
        if (p) {
            memset(p, 1, 10 << 20);
        }
        sleep(1);
    }
}
