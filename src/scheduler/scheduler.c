#include "../common/log.h"
#include "../common/protocol.h"

#include <stdio.h>

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    log_line("SCHEDULER", "build OK (queue cap %d, discovery UDP %d)" , QUEUE_CAPACITY, DEFAULT_DISCOVERY_PORT);
    return 0;
}
