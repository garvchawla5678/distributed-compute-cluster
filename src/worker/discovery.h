#ifndef WORKER_DISCOVERY_H
#define WORKER_DISCOVERY_H

#include <stddef.h>   
#include <stdint.h>

int discover_scheduler(uint16_t discovery_port, char *out_ip, size_t out_ip_sz, uint16_t *out_port);

#endif 
