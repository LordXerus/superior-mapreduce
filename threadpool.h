// You can modify this file however you like.
#ifndef THREADPOOL_H
#define THREADPOOL_H
#include <pthread.h>
#include <stdbool.h>
#include <semaphore.h>

typedef void (*thread_func_t)(void* arg);
typedef enum
{
    TP_RUNNING, // Run jobs whenever possible
    TP_PAUSED,  // Don't run any new jobs, but keep threads alive
    TP_EXITING, // Exit threads when queue is empty; prevent new jobs from being added
} threadpool_state_t;

typedef struct ThreadPool_job_t {
    thread_func_t func;             // function pointer
    void* arg;                      // arguments for that function
    // struct ThreadPool_job_t* next;  // pointer to the next job in the queue
    // add other members if needed
    size_t job_size;
} ThreadPool_job_t;

typedef struct {
    unsigned int size;       // no. jobs in the queue
    ThreadPool_job_t* heap;  // pointer to the first (shortest) job
   
    // add other members if needed
    size_t capacity; // we're using an array heap

    // producer-consumer issue
    sem_t sem_full;        // used by consumers
    sem_t sem_empty_slots; // used by producers

    // mutex for accessing the queue
    pthread_mutex_t mutex;

} ThreadPool_job_queue_t;

typedef struct {
    pthread_t* threads;           // pointer to the array of thread handles
    ThreadPool_job_queue_t jobs;  // queue of jobs waiting for a thread to run
    // add other members if needed
    size_t num_threads;    // number of threads in the pool

    pthread_mutex_t mutex; // mutex for accessing the threadpool
    pthread_cond_t unpause_time; // condition variable to wake paused threads
    pthread_cond_t new_thread_idle; // condition variable for checking idle state

    threadpool_state_t state; // state of the threadpool
    size_t busy_threads;    // number of threads currently working on jobs
} ThreadPool_t;


/**
* C style constructor for creating a new ThreadPool object
* Parameters:
*     num - Number of threads to create
* Return:
*     ThreadPool_t* - Pointer to the newly created ThreadPool object
*/
ThreadPool_t* ThreadPool_create(unsigned int num);

/**
* Stop a ThreadPool from accepting new jobs and destroy it
* Parameters:
*     tp - Pointer to the ThreadPool object to be destroyed
*/
void ThreadPool_destroy(ThreadPool_t* tp);

/**
* Add a job to the ThreadPool's job queue
* Parameters:
*     tp   - Pointer to the ThreadPool object
*     func - Pointer to the function that will be called by the serving thread
*     arg  - Arguments for that function
* Return:
*     true  - On success
*     false - Otherwise
*/
bool ThreadPool_add_job(ThreadPool_t* tp, thread_func_t func, void* arg, size_t job_size);

/**
* Get a job from the job queue of the ThreadPool object
* Parameters:
*     tp - Pointer to the ThreadPool object
* Return:
*     ThreadPool_job_t* - Next job to run
*/
ThreadPool_job_t* ThreadPool_get_job(ThreadPool_t* tp);

/**
* Tell the threadpool to start running jobs
* Parameters:
*     tp - Pointer to the ThreadPool object
* Return:
*     int - 0 on success, non-zero on failure
*/
int ThreadPool_run(ThreadPool_t *tp);

/**
 * Tell the threadpool to cease running new jobs
 * Parameters:
 *    tp - Pointer to the ThreadPool object
 * Return:
 *    int - 0 on success, non-zero on failure
 */
int ThreadPool_pause(ThreadPool_t *tp);

/**
* Ensure that all threads are idle and the job queue is empty before returning
* Parameters:
*     tp - Pointer to the ThreadPool object
* Return:
*     int - 0 on success, non-zero on failure
*/
int ThreadPool_check(ThreadPool_t *tp);

#endif
