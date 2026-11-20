#include<stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "job_queue.h"

struct Queue{
    int front, rear, size;
    unsigned capacity;
    struct Job** array;
};

void initQueue(struct Queue* queue, unsigned capacity) {
    queue->capacity = capacity;
    queue->front = queue->size = 0;
    queue->rear = -1; // This is important, see the enqueue
    queue->array = (struct Job**)malloc(queue->capacity * sizeof(struct Job*));
}

int enqueue(struct Queue* queue, struct Job* job) {
    if (queue->size == queue->capacity) {
        return -1; // Queue is full
    }
    queue->rear = (queue->rear + 1) % queue->capacity;
    queue->array[queue->rear] = job;
    queue->size++;
    return 0; // Success
}

int dequeue(struct Queue* queue, struct Job** job) {
    if (queue->size == 0) {
        return -1; // Queue is empty
    }
    *job = queue->array[queue->front];
    queue->front = (queue->front + 1) % queue->capacity;
    queue->size--;
    return 0; // Success
}