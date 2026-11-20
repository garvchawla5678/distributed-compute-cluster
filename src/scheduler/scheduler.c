#include "../common/log.h"
#include "../common/protocol.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>
#include "job_queue.h"



static struct Queue job_queue;


void *handle_client(void *arg) {
    pthread_detach(pthread_self());



    int client_fd = *(int *)arg;
    free(arg); // Free the allocated memory for the file descriptor

    // Handle the client connection here
    printf("Handling client on fd %d\n", client_fd);
    // For demonstration, we'll just log and close the connection
    log_line("SCHEDULER", "Accepted connection on fd %d", client_fd);

    // Simulate some work with the client
    while(1)
    {
         
        char buffer[512];
        size_t total_received = 0;
        while(total_received < sizeof(struct Job)) {
            ssize_t bytes_received = recv(client_fd, buffer + total_received, sizeof(struct Job) - total_received, 0);
            if (bytes_received == 0) {
                log_line("SCHEDULER", "Client on fd %d closed the connection", client_fd);
                close(client_fd);
                return NULL;
            }
            if (bytes_received < 0) {
                log_line("SCHEDULER", "recv() failed or connection closed: %s", strerror(errno));
                close(client_fd);
                pthread_detach(pthread_self());
                return NULL;
            }
            total_received += bytes_received;
        }

        struct Job *job = (struct Job *)malloc(sizeof(struct Job));
        job->job_id = ((struct Job *)buffer)->job_id;
        strncpy(job->job_data, ((struct Job *)buffer)->job_data, sizeof(job->job_data) - 1);
        job->job_data[sizeof(job->job_data) - 1] = '\0'; // Ensure null-termination
        
        log_line("SCHEDULER", "Received job with ID %d and data: %s", job->job_id, job->job_data);

        if(enqueue(&job_queue, job) == 0) {
            log_line("SCHEDULER", "Job with ID %d added to the queue", job->job_id);
        } else {
            free(job); // Free the job if it couldn't be added to the queue 
            log_line("SCHEDULER", "Queue is full. Job with ID %d could not be added", job->job_id);
        }
        
    }

    log_line("SCHEDULER", "Closing connection on fd %d", client_fd);
    close(client_fd);
    pthread_detach(pthread_self()); // Detach the thread to reclaim resources when it finishes
    return NULL;
}

void *server_discovery(void *arg) {
    (void)arg;

    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_fd < 0) {
        log_line("SCHEDULER", "UDP socket() failed: %s", strerror(errno));
        return NULL;
    }

    int opt = 1;
    setsockopt(udp_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in udp_addr;
    memset(&udp_addr, 0, sizeof(udp_addr));
    udp_addr.sin_family = AF_INET;
    udp_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    udp_addr.sin_port = htons(DEFAULT_DISCOVERY_PORT);

    if (bind(udp_fd, (struct sockaddr *)&udp_addr, sizeof(udp_addr)) < 0) {
        log_line("SCHEDULER", "UDP bind() failed: %s", strerror(errno));
        close(udp_fd);
        return NULL;
    }

    log_line("SCHEDULER", "Listening for UDP discovery requests on port %d", DEFAULT_DISCOVERY_PORT);

    char buf[256];
    char reply[128];
    snprintf(reply, sizeof(reply), "DISCOVER_RESP:%d", DEFAULT_DISCOVERY_PORT);

    while (1) {
        struct sockaddr_in peer_addr;
        socklen_t peer_len = sizeof(peer_addr);

        ssize_t n = recvfrom(udp_fd, buf, sizeof(buf) - 1, 0,
                             (struct sockaddr *)&peer_addr, &peer_len);
        if (n < 0) {
            if (errno == EINTR) continue;
            log_line("SCHEDULER", "recvfrom() failed: %s", strerror(errno));
            continue;
        }
        buf[n] = '\0';

        // Check if it's a valid discovery request 
        if (strncmp(buf, "DISCOVER_REQ", 12) == 0) {
            char peer_ip[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &peer_addr.sin_addr, peer_ip, sizeof(peer_ip));

            if (sendto(udp_fd, reply, strlen(reply), 0,
                       (struct sockaddr *)&peer_addr, peer_len) < 0) {
                log_line("SCHEDULER", "sendto() failed: %s", strerror(errno));
            } else {
                log_line("SCHEDULER", "Replied to discovery from %s:%d",
                         peer_ip, ntohs(peer_addr.sin_port));
            }
        }
    }

    close(udp_fd);
    return NULL;
}



int main(int argc, char **argv) {
    (void)argc;
    (void)argv;

    log_line("SCHEDULER", "build OK (queue cap %d, discovery UDP %d)" , QUEUE_CAPACITY, DEFAULT_DISCOVERY_PORT);

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        log_line("SCHEDULER", "socket() failed: %s", strerror(errno));
        return 1;
    }


    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &(int){1}, sizeof(int));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(DEFAULT_DISCOVERY_PORT);


    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        log_line("SCHEDULER", "bind() failed: %s", strerror(errno));
        close(fd);
        return 1;
    }

    if (listen(fd, 5) < 0) {
        log_line("SCHEDULER", "listen() failed: %s", strerror(errno));
        close(fd);
        return 1;
    }
    pthread_t discovery_thread;
    if (pthread_create(&discovery_thread,NULL, server_discovery, NULL) != 0) {
        log_line("SCHEDULER", "pthread_create() failed: %s", strerror(errno));
        close(fd);
        return 1;
    }

    initQueue(&job_queue, QUEUE_CAPACITY);

    while (1) {
        struct sockaddr_in client_addr;
        socklen_t addr_len = sizeof(client_addr);
        printf("Waiting for incoming connections...\n");
        int new_fd = accept(fd, (struct sockaddr *)&client_addr, &addr_len);
        if (new_fd < 0) {
            perror("accept failed");
            continue;
        }

        // Allocate heap memory for the descriptor so threads don't overwrite each other
        int *client_fd_ptr = malloc(sizeof(int));
        if (client_fd_ptr == NULL) {
            perror("malloc failed");
            close(new_fd);
            continue;
        }
        *client_fd_ptr = new_fd;

        // 3. Create the thread and run handle_client()
        pthread_t thread_id;
        if (pthread_create(&thread_id, NULL, handle_client, client_fd_ptr) != 0) {
            perror("pthread_create failed");
            free(client_fd_ptr);
            close(new_fd);
        }
    }





    pthread_join(discovery_thread, NULL);
    return 0;
}
