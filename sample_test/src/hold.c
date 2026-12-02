// Takes 14 seconds, then finishes. Long enough for a queued job to age.
#include <stdio.h>
#include <unistd.h>

int main(void) 
{
    for (int i = 1; i <= 14; i++) 
    {
        printf("hold: second %d of 14\n", i);
        fflush(stdout);  // send the line out now, so `logs -f` can show it live
        sleep(1);
    }
    printf("hold: done\n");
    return 0;
}
