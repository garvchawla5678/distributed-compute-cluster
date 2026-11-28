#include "discovery.h"
#include "../common/net.h"
#include "../common/log.h"
#include "../common/protocol.h"
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

int discover_scheduler(uint16_t discovery_port, char *out_ip, size_t out_ip_sz, uint16_t *out_port) {
    int fd = udp_socket(0, 1);
    if (fd < 0) {
        log_line("WORKER", "Discovery socket error: %s", strerror(errno));
        return -1;
    }

    struct timeval tv;
    tv.tv_sec = DISCOVERY_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    struct sockaddr_in bcast;
    memset(&bcast, 0, sizeof bcast);
    bcast.sin_family = AF_INET;
    bcast.sin_port = htons(discovery_port);
    bcast.sin_addr.s_addr = htonl(INADDR_BROADCAST);  // 255.255.255.255 

    char req[64];
    int reqlen = snprintf(req, sizeof req, "DISCOVER\n");

    for (int attempt = 1; attempt <= DISCOVERY_RETRIES; attempt++) {
        if (sendto(fd, req, (size_t)reqlen, 0, (struct sockaddr *)&bcast, sizeof bcast) < 0) {
            log_line("WORKER", "Discovery attempt %d: broadcast failed: %s", attempt, strerror(errno));
            continue;
        }

        char buf[128];
        struct sockaddr_in from;
        socklen_t fromlen = sizeof from;
        ssize_t n = recvfrom(fd, buf, sizeof buf - 1, 0, (struct sockaddr *)&from, &fromlen);
        if (n < 0) {
            log_line("WORKER", "Discovery attempt %d/%d: no reply within %ds.", attempt, DISCOVERY_RETRIES, DISCOVERY_TIMEOUT_SEC);
            continue;
        }
        buf[n] = '\0';

        // Expect "OSN <ip> <port>" 
        char ip[64];
        unsigned port = 0;
        if (sscanf(buf, "OSN %63s %u", ip, &port) == 2 && port > 0 && port <= 65535) {
            snprintf(out_ip, out_ip_sz, "%s", ip);
            *out_port = (uint16_t)port;
            log_line("WORKER", "Discovery found scheduler at %s:%u (attempt %d).", ip, port, attempt);
            close(fd);
            return 0;
        }
        log_line("WORKER", "Discovery attempt %d: malformed reply '%s'.", attempt, buf);
    }

    close(fd);
    return -1;
}
