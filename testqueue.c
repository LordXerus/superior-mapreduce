#define _POSIX_C_SOURCE 200112L

#include <stdio.h>
#include <pthread.h>
#include <semaphore.h>
#include <stdlib.h>
#include "threadpool.c"

// simple dummy job
typedef struct {
    int id;
    int cost;
} DummyJob;

static void dummy_func(void* arg) {
    DummyJob* job = (DummyJob*)arg;
    printf("Running job %d (cost %d)\n", job->id, job->cost);
}

// blocking pop: waits until a job is available
int ThreadPool_job_queue_pop(ThreadPool_job_queue_t *queue, ThreadPool_job_t *job_out)
{
    if (!queue || !job_out)
        return -1;

    // wait until a job is available
    if (sem_wait(&queue->sem_full) != 0)
        return -2;

    if (pthread_mutex_lock(&queue->mutex) != 0) {
        sem_post(&queue->sem_full);
        return -3;
    }

    // get the job at the root
    *job_out = queue->heap[0];

    // move last element to root
    queue->heap[0] = queue->heap[queue->size - 1];
    queue->size--;

    ThreadPool_job_queue_heapify_down(queue, 0);

    pthread_mutex_unlock(&queue->mutex);

    sem_post(&queue->sem_empty_slots); // signal a slot is now free

    return 0;
}


int main(void) {
    ThreadPool_job_queue_t queue;

    // Initialize with capacity 5
    if (ThreadPool_job_queue_init(&queue, 5) != 0) {
        fprintf(stderr, "Queue init failed\n");
        return 1;
    }

    // Push a few jobs
    for (int i = 0; i < 5; ++i) {
        ThreadPool_job_t job;
        job.func = dummy_func;
        DummyJob* dj = malloc(sizeof(DummyJob));
        dj->id = i;
        dj->cost = 5 - i; // reverse order to test heap
        job.arg = dj;
        job.job_size = dj->cost;

        if (ThreadPool_job_queue_push(&queue, job) != 0) {
            fprintf(stderr, "Push failed at %d\n", i);
            return 1;
        }
    }

    // Pop all jobs (should be in ascending job_size order)
    printf("Popping jobs:\n");
    for (int i = 0; i < 5; ++i) {
        ThreadPool_job_t job;
        if (ThreadPool_job_queue_pop(&queue, &job) != 0) {
            fprintf(stderr, "Pop failed at %d\n", i);
            return 1;
        }

        DummyJob* dj = (DummyJob*)job.arg;
        printf("Got job %d with cost %d\n", dj->id, dj->cost);
        free(dj);
    }

    ThreadPool_job_queue_destroy(&queue);
    printf("All tests passed.\n");
    return 0;
}
