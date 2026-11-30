#include "discovery.h"
#include "../common/net.h"

int discover_scheduler(uint16_t discovery_port, char *out_ip, size_t out_ip_sz, uint16_t *out_port) {
    return net_discover(discovery_port, "WORKER", out_ip, out_ip_sz, out_port);
}
