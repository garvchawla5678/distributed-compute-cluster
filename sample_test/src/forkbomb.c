// Forks as many children as it can (each one just sleeps for a few seconds). With a process limit
// It stops at 1000 children even if no limit applies, so it cannot take the machine down.
#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

int main(void) {
    int children = 0;
    while (children < 1000) 
    {
        pid_t pid = fork();
        if (pid == 0) 
        {
            sleep(5);
            return 0;
        }
        if (pid < 0) {
            printf("forkbomb: fork() failed after %d children (%s)\n", children, strerror(errno));
            return 1;
        }
        children++;
    }
    printf("forkbomb: no limit hit, stopped at %d children\n", children);
    return 0;
}
