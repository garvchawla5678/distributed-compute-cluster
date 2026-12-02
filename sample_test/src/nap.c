// Sleeps for 100 s without using CPU. Submit with -time 3: only a wall-clock timer can stop it
#include <unistd.h>
int main(void) {
    sleep(100);
    return 0;
}
