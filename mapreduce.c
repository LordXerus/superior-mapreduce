#include "mapreduce.h"
#include "threadpool.h"
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>

typedef struct KeyValue
{
    char *key;
    char *value;
    struct KeyValue *next;
} KeyValue;

typedef struct
{
    KeyValue *head;
    pthread_mutex_t mutex;
    unsigned int size;
    KeyValue *iterator;
    char *current_key;
} Partition;

static Partition *partitions = NULL;
static unsigned int num_partitions = 0;
static Mapper mapper_func = NULL;
static Reducer reducer_func = NULL;

static pthread_mutex_t global_mutex = PTHREAD_MUTEX_INITIALIZER;

typedef struct
{
    char *filename;
} MapArgs;

typedef struct
{
    unsigned int partition_idx;
} ReduceArgs;

unsigned int MR_Partitioner(char *key, unsigned int num_parts)
{
    unsigned long hash = 5381;
    int c;
    while ((c = *key++) != '\0')
        hash = ((hash << 5) + hash) + c;
    return hash % num_parts;
}

void MR_Emit(char *key, char *value)
{
    if (key == NULL || value == NULL)
        return;
    if (key[0] == '\0')
        return;

    unsigned int partition_idx = MR_Partitioner(key, num_partitions);
    Partition *partition = &partitions[partition_idx];

    KeyValue *new_kv = (KeyValue *)malloc(sizeof(KeyValue));
    if (new_kv == NULL)
    {
        return;
    }

    new_kv->key = strdup(key);
    new_kv->value = strdup(value);

    if (new_kv->key == NULL || new_kv->value == NULL)
    {
        free(new_kv->key);
        free(new_kv->value);
        free(new_kv);
        return;
    }

    // Lock
    pthread_mutex_lock(&partition->mutex);

    new_kv->next = NULL;

    // Insert in sorted order
    if (partition->head == NULL || strcmp(new_kv->key, partition->head->key) < 0)
    {
        new_kv->next = partition->head;
        partition->head = new_kv;
    }
    else
    {
        KeyValue *curr = partition->head;
        while (curr->next != NULL && strcmp(curr->next->key, new_kv->key) < 0)
        {
            curr = curr->next;
        }
        new_kv->next = curr->next;
        curr->next = new_kv;
    }

    // Update size
    partition->size += strlen(new_kv->key) + strlen(new_kv->value);

    // Unlock
    pthread_mutex_unlock(&partition->mutex);
}

char *MR_GetNext(char *key, unsigned int partition_idx)
{
    if (key == NULL || partition_idx >= num_partitions)
        return NULL;

    Partition *partition = &partitions[partition_idx];

    // Only one thread accesses each partition during reduce
    if (partition->current_key == NULL || strcmp(partition->current_key, key) != 0)
    {
        partition->current_key = key;
        partition->iterator = partition->head;
        while (partition->iterator != NULL && strcmp(partition->iterator->key, key) != 0)
        {
            partition->iterator = partition->iterator->next;
        }
    }

    // Get next value for current key
    if (partition->iterator != NULL && strcmp(partition->iterator->key, key) == 0)
    {
        char *value = strdup(partition->iterator->value);
        partition->iterator = partition->iterator->next;
        return value;
    }

    return NULL;
}

void map_wrapper(void *arg)
{
    MapArgs *map_args = (MapArgs *)arg;
    mapper_func(map_args->filename);
    free(map_args);
}

void MR_Reduce(void *arg)
{
    ReduceArgs *reduce_args = (ReduceArgs *)arg;
    unsigned int partition_idx = reduce_args->partition_idx;

    Partition *partition = &partitions[partition_idx];

    //
    if (partition->head == NULL)
    {
        free(reduce_args);
        return;
    }

    // Reset iterator
    partition->iterator = partition->head;
    partition->current_key = NULL;

    // Process each key
    KeyValue *curr = partition->head;
    while (curr != NULL)
    {
        char *key = curr->key;

        // Call user's reduce function for this key
        reducer_func(key, partition_idx);

        // Move to next different key
        while (curr != NULL && strcmp(curr->key, key) == 0)
        {
            curr = curr->next;
        }
    }

    free(reduce_args);
}

void MR_Run(unsigned int file_count, char *file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts)
{
    // global mutex lock is needed to lock all global state
    pthread_mutex_lock(&global_mutex);

    // Global State
    mapper_func = mapper;
    reducer_func = reducer;
    num_partitions = num_parts;
    partitions = malloc(num_parts * sizeof(Partition));

    // Initialize Partitions
    for (unsigned int i = 0; i < num_parts; i++)
    {
        partitions[i].head = NULL;
        partitions[i].size = 0;
        partitions[i].iterator = NULL;
        partitions[i].current_key = NULL;
        pthread_mutex_init(&partitions[i].mutex, NULL);
    }

    // Create thread pool
    ThreadPool_t *tp = ThreadPool_create(num_workers);

    // Submit map jobs directly - threadpool will sort by size
    for (unsigned int i = 0; i < file_count; i++)
    {
        MapArgs *args = (MapArgs *)malloc(sizeof(MapArgs));
        args->filename = file_names[i];

        struct stat st;
        off_t file_size = 0;
        if (stat(file_names[i], &st) == 0)
        {
            file_size = st.st_size;
        }

        ThreadPool_add_job(tp, map_wrapper, args, file_size);
    }

    ThreadPool_run(tp);

    // Wait for all map jobs to complete
    ThreadPool_check(tp);

    ThreadPool_pause(tp);

    // Submit reduce jobs directly - threadpool will sort by size
    for (unsigned int i = 0; i < num_parts; i++)
    {
        ReduceArgs *args = (ReduceArgs *)malloc(sizeof(ReduceArgs));
        args->partition_idx = i;
        ThreadPool_add_job(tp, MR_Reduce, args, partitions[i].size);
    }

    ThreadPool_run(tp);

#ifdef DEBUG
    printf("WAIT: Waiting for reduce....\n");
#endif
    // Wait for all reduce jobs to complete
    ThreadPool_check(tp);

#ifdef DEBUG
    printf("MapReduce job completed.\n");
#endif

    // Cleanup
    ThreadPool_destroy(tp);

    for (unsigned int i = 0; i < num_parts; i++)
    {
        KeyValue *curr = partitions[i].head;
        while (curr != NULL)
        {
            KeyValue *temp = curr;
            curr = curr->next;
            free(temp->key);
            free(temp->value);
            free(temp);
        }
        pthread_mutex_destroy(&partitions[i].mutex);
    }

    // destroy global state
    free(partitions);
    pthread_mutex_unlock(&global_mutex);
}
