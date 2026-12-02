// Takes 4 seconds, then finishes.
#include <stdio.h>
#include <unistd.h>

int main(void) {
    for (int i = 1; i <= 4; i++) {
        printf("medium: second %d of 4\n", i);
        fflush(stdout); 
        sleep(1);
    }
    printf("medium: done\n");
    return 0;
}
