#ifndef NET_H
#define NET_H

#include <stddef.h>
#include <stdint.h>
#include <sys/types.h> 

// TCP
int tcp_listen(uint16_t port, int backlog);
int tcp_connect(const char *host, uint16_t port);

// UDP
int udp_socket(uint16_t port, int enable_broadcast);

int net_discover(uint16_t discovery_port, const char *log_tag, char *out_ip, size_t out_ip_sz, uint16_t *out_port);

ssize_t read_n(int fd, void *buf, size_t n);
ssize_t write_n(int fd, const void *buf, size_t n);

// framed messages (framing: [len][type][payload]) 
int send_msg(int fd, uint32_t type, const void *payload, uint32_t len);
int recv_msg(int fd, uint32_t *type, void **payload, uint32_t *len);


int set_nonblocking(int fd);

#endif 
