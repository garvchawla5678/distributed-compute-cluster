#include "../common/log.h"
#include "../common/protocol.h"

#include <stdio.h>

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    log_line("WORKER", "build OK");
    return 0;
}
