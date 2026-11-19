#include "../common/log.h"
#include "../common/protocol.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <pthread.h>

void *handle_client(void *arg) {
    int client_fd = *(int *)arg;
    free(arg); // Free the allocated memory for the file descriptor

    // Handle the client connection here
    printf("Handling client on fd %d\n", client_fd);
    // For demonstration, we'll just log and close the connection
    log_line("SCHEDULER", "Accepted connection on fd %d", client_fd);

    // Simulate some work with the client
    sleep(1);

    log_line("SCHEDULER", "Closing connection on fd %d", client_fd);
    close(client_fd);
    pthread_detach(pthread_self()); // Detach the thread to reclaim resources when it finishes
    return NULL;
}



void *server_discovery(void *arg)
{
    arg = arg; // Unused parameter
    int udp_fd = socket(AF_INET, SOCK_DGRAM, 0);

    if (udp_fd < 0) {
        log_line("SCHEDULER", "socket() failed: %s", strerror(errno));
        return NULL;
    }

    setsockopt(udp_fd, SOL_SOCKET, SO_REUSEADDR, &(int){1}, sizeof(int));

    int broadacast = 1;
    if (setsockopt(udp_fd, SOL_SOCKET, SO_BROADCAST, &broadacast, sizeof(broadacast)) < 0) {
        log_line("SCHEDULER", "setsockopt() failed: %s", strerror(errno));
        close(udp_fd);
        return NULL;
    }

    struct sockaddr_in udp_addr;

    memset(&udp_addr, 0, sizeof(udp_addr));
    udp_addr.sin_family = AF_INET;
    udp_addr.sin_addr.s_addr = htonl(INADDR_BROADCAST);
    udp_addr.sin_port = htons(DEFAULT_DISCOVERY_PORT);

    char message[256];
    snprintf(message, 256, "SCHEDULER HERE: %d", DEFAULT_DISCOVERY_PORT);

    while(1)
    {
        if(sendto(udp_fd, message, strlen(message), 0, (struct sockaddr *)&udp_addr, sizeof(udp_addr)) < 0)
        {
            log_line("SCHEDULER", "sendto() failed: %s", strerror(errno));
        }
        else
        {
            log_line("SCHEDULER", "Discovery message sent: %s", message);
        }
        sleep(DISCOVERY_TIMEOUT_SEC);
    }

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
