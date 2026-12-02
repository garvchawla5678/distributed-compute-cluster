// Takes 2 seconds, then finishes.
#include <stdio.h>
#include <unistd.h>

int main(void) {
    for (int i = 1; i <= 2; i++) {
        printf("quick: second %d of 2\n", i);
        fflush(stdout); 
        sleep(1);
    }
    printf("quick: done\n");
    return 0;
}
