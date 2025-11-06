#define _POSIX_C_SOURCE 200112L

#include <stddef.h>
#include <stdlib.h>
#include <semaphore.h>
#include <stdbool.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>

#include <stdio.h>

#include "threadpool.h"

#define MAX_QUEUE_SIZE 1048576 // 2^20
#define INITIAL_QUEUE_CAPACITY 16

// Note:
// tp->mutex should be locked when accessing tp->state and tp->busy_threads
// tp->jobs.mutex should be locked when accessing tp->jobs.size and tp->jobs.heap
// tp->new_thread_idle should be waited on when checking for idle threads
//
// tp->mutex must be locked before tp->jobs.mutex to avoid deadlocks

static void swap_jobs(ThreadPool_job_t *a, ThreadPool_job_t *b)
{
    ThreadPool_job_t tmp = *a;
    *a = *b;
    *b = tmp;
}

typedef enum
{
    JQ_CLEAN_NONE,
    JQ_CLEAN_HEAP,
    JQ_CLEAN_MUTEX,
    JQ_CLEAN_SEM_EMPTY,
    JQ_CLEAN_ALL,
} cleanup_level_t;

static inline void ThreadPool_job_queue_destroy_partial(ThreadPool_job_queue_t *queue, cleanup_level_t level)
{
    if (!queue)
        return;

    switch (level)
    {
    case JQ_CLEAN_ALL:
        sem_destroy(&queue->sem_full);
        /* fallthrough */
    case JQ_CLEAN_SEM_EMPTY:
        sem_destroy(&queue->sem_empty_slots);
        /* fallthrough */
    case JQ_CLEAN_MUTEX:
        pthread_mutex_destroy(&queue->mutex);
        /* fallthrough */
    case JQ_CLEAN_HEAP:
        free(queue->heap);
        /* fallthrough */
    case JQ_CLEAN_NONE:
        return;
    }
}

int ThreadPool_job_queue_init(ThreadPool_job_queue_t *queue, size_t initial_capacity)
{
    if (!queue)
        return -1; // handle allocation failure

    queue->size = 0;
    queue->capacity = initial_capacity;

    queue->heap = malloc(initial_capacity * sizeof(ThreadPool_job_t));
    if (!queue->heap)
    {
        ThreadPool_job_queue_destroy_partial(queue, JQ_CLEAN_NONE);
        return -1; // handle allocation failure
    }

    if (pthread_mutex_init(&queue->mutex, NULL) != 0)
    {
        ThreadPool_job_queue_destroy_partial(queue, JQ_CLEAN_HEAP);
        return -2; // handle allocation failure
    }

    if (sem_init(&queue->sem_empty_slots, 0, initial_capacity) != 0)
    {
        ThreadPool_job_queue_destroy_partial(queue, JQ_CLEAN_MUTEX);
        return -3; // handle allocation failure
    }

    if (sem_init(&queue->sem_full, 0, 0) != 0)
    {
        ThreadPool_job_queue_destroy_partial(queue, JQ_CLEAN_SEM_EMPTY);
        return -4; // handle allocation failure
    }

    return 0;
}

void ThreadPool_job_queue_destroy(ThreadPool_job_queue_t *queue)
{
    ThreadPool_job_queue_destroy_partial(queue, JQ_CLEAN_ALL);
    return;
}

// Bubble up the newly inserted item until the heap property is restored
static void ThreadPool_job_queue_heapify_up(ThreadPool_job_queue_t *queue, size_t index)
{
    while (index > 0)
    {
        size_t parent_index = (index - 1) / 2;

        // If heap property is satisfied, stop early
        if (queue->heap[index].job_size >= queue->heap[parent_index].job_size)
            break;

        swap_jobs(&queue->heap[index], &queue->heap[parent_index]);
        index = parent_index;
    }
}

// Bubble down the item at index until the heap property is restored
static void ThreadPool_job_queue_heapify_down(ThreadPool_job_queue_t *queue, size_t index)
{
    size_t left_child, right_child, smallest;

    while (true)
    {
        left_child = 2 * index + 1;
        right_child = 2 * index + 2;
        smallest = index;

        // check child is within bounds and smaller than current
        if (left_child < queue->size && queue->heap[left_child].job_size < queue->heap[smallest].job_size)
        {
            smallest = left_child;
        }
        if (right_child < queue->size && queue->heap[right_child].job_size < queue->heap[smallest].job_size)
        {
            smallest = right_child;
        }

        // neither conditions are true
        if (smallest == index)
        {
            break; // Heap property is satisfied
        }

        swap_jobs(&queue->heap[index], &queue->heap[smallest]);
        index = smallest;
    }
}

// push is always blocking, because inserting a job is complicated
// but to be fair, it's only blocking a significant time if the MAX_QUEUE_SIZE is reached
static int ThreadPool_job_queue_push(ThreadPool_job_queue_t *queue, ThreadPool_job_t job)
{
    pthread_mutex_lock(&queue->mutex); // lock the queue during insertion

    // if there is no slot for the new job...
    if (sem_trywait(&queue->sem_empty_slots) != 0)
    {
        // and we can't expand queue anymore...
        if (queue->capacity == MAX_QUEUE_SIZE)
        {
            pthread_mutex_unlock(&queue->mutex); // unlock the queue to allow pop
            sem_wait(&queue->sem_empty_slots);   // wait for a pop
            pthread_mutex_lock(&queue->mutex);   // wait for the pop to finish
        }
        else
        {
            // expand queue
            size_t new_capacity = queue->capacity * 2;

            // if bounded or overflow
            if (new_capacity > MAX_QUEUE_SIZE || new_capacity < queue->capacity)
            {
                new_capacity = MAX_QUEUE_SIZE;
            }

            ThreadPool_job_t *new_heap = realloc(queue->heap, new_capacity * sizeof(ThreadPool_job_t));
            if (!new_heap)
            {
                pthread_mutex_unlock(&queue->mutex); // unlock the queue
                return -1;                           // realloc failed
            }

            queue->heap = new_heap;
            size_t added = new_capacity - queue->capacity;
            queue->capacity = new_capacity;

            // signal the added empty slots... reserving one for the new job
            for (size_t i = 0; i < added - 1; i++)
            {
                sem_post(&queue->sem_empty_slots);
            }

            // so even though trywait failed, we have a slot now
        }
    }
    // we have a sem waited slot, now we can insert the job

    // insert job at the end
    queue->heap[queue->size] = job;
    queue->size++;
    ThreadPool_job_queue_heapify_up(queue, queue->size - 1);

    pthread_mutex_unlock(&queue->mutex); // unlock the queue
    sem_post(&queue->sem_full);          // signal that a new job is available

    return 0;
}

bool ThreadPool_add_job(ThreadPool_t *tp, thread_func_t func, void *arg, size_t job_size)
{
    if (!tp)
    {
        return false;
    }

    // if the threadpool is planning to exit soon, do not accept new jobs
    pthread_mutex_lock(&tp->mutex);
    bool exiting = tp->state == TP_EXITING;
    pthread_mutex_unlock(&tp->mutex);
    if (exiting)
    {
        return false; // no new jobs allowed
    }

    ThreadPool_job_t job;
    job.func = func;
    job.arg = arg;
    job.job_size = job_size;

    return ThreadPool_job_queue_push(&tp->jobs, job) == 0;
}

static int ThreadPool_job_queue_timed_pop(ThreadPool_job_queue_t *queue, ThreadPool_job_t *job_out, struct timespec *abstime)
{
    if (sem_timedwait(&queue->sem_full, abstime) != 0)
    {
        return -1; // was timeout before any job was available
    }
    if (pthread_mutex_timedlock(&queue->mutex, abstime) != 0)
    {
        sem_post(&queue->sem_full); // give back the job availability
        return -2;                  // timeout
    }

    // get the job at the root of the heap
    *job_out = queue->heap[0];

    // replace root with the last item
    queue->heap[0] = queue->heap[queue->size - 1];
    queue->size--;

    ThreadPool_job_queue_heapify_down(queue, 0);

    pthread_mutex_unlock(&queue->mutex); // unlock the queue
    sem_post(&queue->sem_empty_slots);   // signal that a slot is available

    return 0;
}

ThreadPool_job_t *ThreadPool_get_job(ThreadPool_t *tp)
{
    ThreadPool_job_t *job = malloc(sizeof(ThreadPool_job_t));
    if (!job)
        return NULL; // handle allocation failure

    struct timespec abstime;
    clock_gettime(CLOCK_MONOTONIC, &abstime);

    // 0.2 seconds timeout
    abstime.tv_nsec += 200000000L;
    if (abstime.tv_nsec >= 1000000000L)
    {
        abstime.tv_sec += abstime.tv_nsec / 1000000000L;
        abstime.tv_nsec = abstime.tv_nsec % 1000000000L;
    }

    int ret = ThreadPool_job_queue_timed_pop(&tp->jobs, job, &abstime);
    if (ret != 0)
    {
        free(job);
        return NULL; // no job available or timeout
    }

    return job;
}

void *ThreadPool_worker(void *arg)
{
    ThreadPool_t *tp = (ThreadPool_t *)arg;

    while (true)
    {
        pthread_mutex_lock(&tp->mutex);
        while (tp->state == TP_PAUSED)
        {
#ifdef DEBUG
            printf("paused thread");
#endif
            // wait until unpaused
            pthread_cond_wait(&tp->unpause_time, &tp->mutex);
        }
        pthread_mutex_unlock(&tp->mutex);

        // use tries to catch stray jobs that were pushed during destroy
        int tries = 0;
        for (; tries < 5; tries++)
        {
            ThreadPool_job_t *job = ThreadPool_get_job(tp);
            if (job)
            {
                pthread_mutex_lock(&tp->mutex);
                tp->busy_threads++;
                pthread_mutex_unlock(&tp->mutex);

                job->func(job->arg); // execute the job
                free(job);           // free the job structure

                pthread_mutex_lock(&tp->mutex);
                tp->busy_threads--;
                pthread_cond_broadcast(&tp->new_thread_idle); // signal that a thread is now idle
                pthread_mutex_unlock(&tp->mutex);

                break; // job executed, go back to the beginning
            }
        }

        // if no break happened
        if (tries == 5)
        {
            // no job available, check if we should exit
            pthread_mutex_lock(&tp->mutex);
            bool exiting = tp->state == TP_EXITING;
            pthread_mutex_unlock(&tp->mutex);

            if (exiting)
            {
                pthread_mutex_lock(&tp->jobs.mutex);
                bool no_jobs_left = tp->jobs.size == 0;
                pthread_mutex_unlock(&tp->jobs.mutex);

                if (no_jobs_left)
                {
                    break; // exit signal received and no jobs left
                }
            }
        }
    }

    return NULL;
}

int ThreadPool_run(ThreadPool_t *tp)
{
    pthread_mutex_lock(&tp->mutex);
    if (tp->state != TP_PAUSED)
    {
        pthread_mutex_unlock(&tp->mutex);
        return -1; // not paused
    }
    else
    {
        tp->state = TP_RUNNING;
        pthread_cond_broadcast(&tp->unpause_time); // wake up all paused workers
    }
    pthread_mutex_unlock(&tp->mutex);
    return 0;
}

int ThreadPool_pause(ThreadPool_t *tp)
{
    pthread_mutex_lock(&tp->mutex);
    if (tp->state != TP_RUNNING)
    {
        pthread_mutex_unlock(&tp->mutex);
        return -1; // not running
    }
    else
    {
        tp->state = TP_PAUSED;
    }
    pthread_mutex_unlock(&tp->mutex);
    return 0;
}

int ThreadPool_check(ThreadPool_t *tp)
{
    pthread_mutex_lock(&tp->mutex);

    // we will allow waiting on a paused pool
    // if(tp->state != TP_RUNNING)
    // {
    //     pthread_mutex_unlock(&tp->mutex);
    //     return -1; // not running
    // }

    pthread_mutex_lock(&tp->jobs.mutex);
    while (tp->busy_threads > 0 || tp->jobs.size > 0)
    {
        pthread_mutex_unlock(&tp->jobs.mutex);
        pthread_cond_wait(&tp->new_thread_idle, &tp->mutex);
        if (tp->state == TP_EXITING)
        {
            pthread_mutex_unlock(&tp->mutex);
            return -2; // exiting
        }

        // prepare to check for jobs again
        pthread_mutex_lock(&tp->jobs.mutex);
    }
    // unlock order doesn't matter but I'll keep it consistent
    pthread_mutex_unlock(&tp->jobs.mutex);
    pthread_mutex_unlock(&tp->mutex);
    return 0;
}

typedef enum
{
    TP_CLEAN_NONE,
    TP_CLEAN_STRUCT,
    TP_CLEAN_THREADS_ARR,
    TP_CLEAN_JOBS_QUEUE,
    TP_CLEAN_MUTEX,
    TP_CLEAN_UNPAUSE_COND,
    TP_CLEAN_NEW_THREAD_IDLE_COND,
    TP_CLEAN_FULL,
} tp_cleanup_level_t;

static inline void ThreadPool_destroy_partial(ThreadPool_t *tp, tp_cleanup_level_t level)
{
    switch (level)
    {
    case TP_CLEAN_FULL:
    case TP_CLEAN_NEW_THREAD_IDLE_COND:
        pthread_cond_destroy(&tp->new_thread_idle);
        /* fallthrough */
    case TP_CLEAN_UNPAUSE_COND:
        pthread_cond_destroy(&tp->unpause_time);
        /* fallthrough */
    case TP_CLEAN_JOBS_QUEUE:
        ThreadPool_job_queue_destroy(&tp->jobs);
        /* fallthrough */
    case TP_CLEAN_MUTEX:
        pthread_mutex_destroy(&tp->mutex);
        /* fallthrough */
    case TP_CLEAN_THREADS_ARR:
        free(tp->threads);
        /* fallthrough */
    case TP_CLEAN_STRUCT:
        free(tp);
        /* fallthrough */
    case TP_CLEAN_NONE:
        return;
    }
}

ThreadPool_t *ThreadPool_create(unsigned int num)
{
    ThreadPool_t *tp = malloc(sizeof(ThreadPool_t));
    if (!tp)
        return NULL; // handle allocation failure

    tp->num_threads = num;
    tp->threads = malloc(num * sizeof(pthread_t));
    if (!tp->threads)
    {
        ThreadPool_destroy_partial(tp, TP_CLEAN_STRUCT);
        return NULL; // handle allocation failure
    }

    if (ThreadPool_job_queue_init(&tp->jobs, INITIAL_QUEUE_CAPACITY) != 0)
    {
        ThreadPool_destroy_partial(tp, TP_CLEAN_THREADS_ARR);
        return NULL; // handle allocation failure
    }

    if (pthread_mutex_init(&tp->mutex, NULL) != 0)
    {
        ThreadPool_destroy_partial(tp, TP_CLEAN_JOBS_QUEUE);
        return NULL; // handle allocation failure
    }

    if (pthread_cond_init(&tp->unpause_time, NULL) != 0)
    {
        ThreadPool_destroy_partial(tp, TP_CLEAN_MUTEX);
        return NULL; // handle allocation failure
    }

    if (pthread_cond_init(&tp->new_thread_idle, NULL) != 0)
    {
        ThreadPool_destroy_partial(tp, TP_CLEAN_UNPAUSE_COND);
        return NULL; // handle allocation failure
    }

    tp->state = TP_PAUSED;
    tp->busy_threads = 0;

    for (unsigned int i = 0; i < num; i++)
    {
        if (pthread_create(&tp->threads[i], NULL, ThreadPool_worker, (void *)tp))
        {
            // Thread creation failed; join all successfully created threads and clean up

            tp->state = TP_EXITING;

            // wake up workers to exit
            pthread_cond_broadcast(&tp->unpause_time);

            // release all checks because no thread ran yet
            pthread_cond_broadcast(&tp->new_thread_idle);

            while (i > 0)
            {
#ifdef DEBUG
                char is[100];
                snprintf(is, 100, "Threadpool failed to create thread: destroying thread %u", i);
                perror(is);
#endif
                pthread_join(tp->threads[i - 1], NULL);
                i--;
            }
            ThreadPool_destroy_partial(tp, TP_CLEAN_JOBS_QUEUE);
            return NULL; // handle thread creation failure
        }
    }

    return tp;
}

void ThreadPool_destroy(ThreadPool_t *tp)
{
    if (!tp)
        return;

    pthread_mutex_lock(&tp->mutex);
    tp->state = TP_EXITING;
    pthread_mutex_unlock(&tp->mutex);

    // wake up all workers to let them exit
    pthread_cond_broadcast(&tp->unpause_time);

    for (unsigned int i = 0; i < tp->num_threads; i++)
    {
        pthread_join(tp->threads[i], NULL);
    }

    ThreadPool_destroy_partial(tp, TP_CLEAN_FULL);
}
