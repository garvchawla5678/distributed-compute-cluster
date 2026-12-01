#include "net.h"
#include "protocol.h"
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/time.h>
#include <ifaddrs.h>
#include <net/if.h>
#include "log.h"

int tcp_listen(uint16_t port, int backlog) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);// create a TCP socket
    if (fd < 0) return -1;

    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        int e = errno; close(fd); errno = e; return -1;
    }
    if (listen(fd, backlog) < 0) {
        int e = errno; close(fd); errno = e; return -1;
    }
    return fd;
}

int tcp_connect(const char *host, uint16_t port) {
    char portstr[16];
    snprintf(portstr, sizeof portstr, "%u", (unsigned)port);

    struct addrinfo hints, *res = NULL, *ai;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, portstr, &hints, &res) != 0) return -1;

    int fd = -1;
    for (ai = res; ai; ai = ai->ai_next) {
        fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) continue;
        if (connect(fd, ai->ai_addr, ai->ai_addrlen) == 0) break;
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

int udp_socket(uint16_t port, int enable_broadcast) { //gives fd of a UDP socket bound to the given port, optionally enabling broadcast
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;

    int yes = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &yes, sizeof yes);
#endif
    if (enable_broadcast) {
        setsockopt(fd, SOL_SOCKET, SO_BROADCAST, &yes, sizeof yes);
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) < 0) {
        int e = errno; close(fd); errno = e; return -1;
    }
    return fd;
}

ssize_t read_n(int fd, void *buf, size_t n) {
    size_t got = 0;
    char *p = buf;
    while (got < n) {
        ssize_t r = read(fd, p + got, n - got);
        if (r < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (r == 0) return 0;          
        got += (size_t)r;
    }
    return (ssize_t)got;
}

ssize_t write_n(int fd, const void *buf, size_t n) 
{
    size_t sent = 0;
    const char *p = buf;
    while (sent < n) {
        ssize_t w = write(fd, p + sent, n - sent);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        sent += (size_t)w;
    }
    return (ssize_t)sent;
}

int send_msg(int fd, uint32_t type, const void *payload, uint32_t len) {
    if (len > MAX_MSG) { errno = EMSGSIZE; return -1; }

    uint32_t hdr[2];
    hdr[0] = htonl(len);
    hdr[1] = htonl(type);

    if (write_n(fd, hdr, sizeof hdr) != (ssize_t)sizeof hdr) return -1;
    if (len > 0 && write_n(fd, payload, len) != (ssize_t)len) return -1;
    return 0;
}

int recv_msg(int fd, uint32_t *type, void **payload, uint32_t *len) {
    uint32_t hdr[2];
    ssize_t r = read_n(fd, hdr, sizeof hdr);
    if (r == 0) return 1;             
    if (r < 0)  return -1;

    uint32_t plen = ntohl(hdr[0]);
    uint32_t ptype = ntohl(hdr[1]);
    if (plen > MAX_MSG) { errno = EMSGSIZE; return -1; }

    void *buf = NULL;
    if (plen > 0) {
        buf = malloc(plen);
        if (!buf) return -1;
        ssize_t rr = read_n(fd, buf, plen);
        if (rr <= 0) { free(buf); return rr == 0 ? 1 : -1; }
    }

    *type = ptype;
    *len = plen;
    *payload = buf;
    return 0;
}

int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int net_broadcast_discover(int fd, uint16_t port, const void *req, size_t reqlen) {
    struct sockaddr_in dst;
    memset(&dst, 0, sizeof dst);
    dst.sin_family = AF_INET;
    dst.sin_port = htons(port);

    int sent = 0;
    dst.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    if (sendto(fd, req, reqlen, 0, (struct sockaddr *)&dst, sizeof dst) >= 0) sent++;

    struct ifaddrs *ifaces = NULL;
    if (getifaddrs(&ifaces) == 0) {
        for (struct ifaddrs *ifa = ifaces; ifa; ifa = ifa->ifa_next) {
            if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET) continue;
            if (!(ifa->ifa_flags & IFF_UP)) continue;
            if (!(ifa->ifa_flags & IFF_BROADCAST)) continue;
            if (ifa->ifa_flags & IFF_LOOPBACK) continue;
            struct sockaddr_in *b = (struct sockaddr_in *)ifa->ifa_broadaddr;
            if (!b || b->sin_addr.s_addr == 0) continue;
            dst.sin_addr = b->sin_addr;
            if (sendto(fd, req, reqlen, 0, (struct sockaddr *)&dst, sizeof dst) >= 0) sent++;
        }
        freeifaddrs(ifaces);
    }
    return sent;
}

int net_discover(uint16_t discovery_port, const char *log_tag, char *out_ip, size_t out_ip_sz, uint16_t *out_port) {
    const char *tag = log_tag ? log_tag : "DISCOVERY";
    int fd = udp_socket(0, 1); 
    if (fd < 0) {
        log_line(tag, "Discovery socket error: %s", strerror(errno));
        return -1;
    }

    struct timeval tv;
    tv.tv_sec = DISCOVERY_TIMEOUT_SEC;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    char req[64];
    int reqlen = snprintf(req, sizeof req, "DISCOVER\n");

    for (int attempt = 1; attempt <= DISCOVERY_RETRIES; attempt++) {
        if (net_broadcast_discover(fd, discovery_port, req, (size_t)reqlen) == 0) {
            log_line(tag, "Discovery attempt %d: broadcast failed: %s", attempt, strerror(errno));
            continue;
        }
        for (;;) {
            char buf[128];
            struct sockaddr_in from;
            socklen_t fromlen = sizeof from;
            ssize_t n = recvfrom(fd, buf, sizeof(buf) - 1, 0, (struct sockaddr *)&from, &fromlen);
            if (n < 0) {
                log_line(tag, "Discovery attempt %d/%d: no reply within %ds.", attempt, DISCOVERY_RETRIES, DISCOVERY_TIMEOUT_SEC);
                break;
            }
            buf[n] = 0;

            unsigned port = 0;
            if (sscanf(buf, "OSN %u", &port) == 1 && port > 0 && port <= 65535) {
                char sip[INET_ADDRSTRLEN];
                inet_ntop(AF_INET, &from.sin_addr, sip, sizeof sip);
                snprintf(out_ip, out_ip_sz, "%s", sip);
                *out_port = (uint16_t)port;
                log_line(tag, "Discovery found scheduler at %s:%u (attempt %d).", sip, port, attempt);
                close(fd);
                return 0;
            }
            log_line(tag, "Discovery attempt %d: ignoring malformed reply: %s", attempt, buf);
        }
    }
    close(fd);
    return -1;
}