// Takes 8 seconds, then finishes.
#include <stdio.h>
#include <unistd.h>

int main(void) {
    for (int i = 1; i <= 8; i++) {
        printf("long: second %d of 8\n", i);
        fflush(stdout); 
        sleep(1);
    }
    printf("long: done\n");
    return 0;
}
