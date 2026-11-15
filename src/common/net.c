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

int tcp_listen(uint16_t port, int backlog) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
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

int udp_socket(uint16_t port, int enable_broadcast) {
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

ssize_t write_n(int fd, const void *buf, size_t n) {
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
