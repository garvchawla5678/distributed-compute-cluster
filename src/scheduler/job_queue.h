#ifndef QUEUE_H
#define QUEUE_H

#include <pthread.h>
#include "protocol.h" // Where `struct Job` is defined

struct Queue {
    int front, rear, size;
    unsigned capacity;
    struct Job **array;
    pthread_mutex_t lock; // Protects concurrent access from threads
};

void initQueue(struct Queue *queue, unsigned capacity);
int  enqueue(struct Queue *queue, struct Job *job);
int  dequeue(struct Queue *queue, struct Job **job);
void destroyQueue(struct Queue *queue);

#endif