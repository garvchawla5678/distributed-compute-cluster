#include "../common/protocol.h"
#include "../common/log.h"

#include <stdio.h>

int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    log_line("CLIENT", "build OK");
    return 0;
}
