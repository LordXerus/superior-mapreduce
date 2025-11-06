#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>

#include "mapreduce.h"
#include "threadpool.h"

// Key-value pair node structure
typedef struct KVPair {
    char *key;
    char *val;
    struct KVPair *next;
} KVPair;

// Partition table structure
typedef struct {
    KVPair *list_head;
    KVPair *curr_iter;
    char *iter_key;
    pthread_mutex_t part_lock;
    unsigned int total_bytes;
} PartTable;

// Task argument structures
typedef struct {
    char *file_path;
} MapTaskArg;

typedef struct {
    unsigned int part_id;
} ReduceTaskArg;

// Global MapReduce state
static PartTable *part_tables = NULL;
static unsigned int table_count = 0;
static Mapper map_function = NULL;
static Reducer reduce_function = NULL;
static pthread_mutex_t state_lock = PTHREAD_MUTEX_INITIALIZER;

unsigned int MR_Partitioner(char *key, unsigned int num_parts) {
    unsigned long hash = 5381;
    int c;
    while ((c = *key++) != '\0')
        hash = ((hash << 5) + hash) + c;
    return hash % num_parts;
}

void MR_Reduce(void *arg) {
    ReduceTaskArg *task = (ReduceTaskArg *)arg;
    unsigned int pid = task->part_id;
    PartTable *table = &part_tables[pid];

    if (table->list_head == NULL) {
        free(task);
        return;
    }

    table->curr_iter = table->list_head;
    table->iter_key = NULL;

    KVPair *node = table->list_head;
    while (node != NULL) {
        char *k = node->key;
        reduce_function(k, pid);
        
        while (node != NULL && strcmp(node->key, k) == 0)
            node = node->next;
    }

    free(task);
}

static void execute_map(void *arg) {
    MapTaskArg *task = (MapTaskArg *)arg;
    map_function(task->file_path);
    free(task);
}


char *MR_GetNext(char *key, unsigned int part_id) {
    if (!key || part_id >= table_count) return NULL;

    PartTable *table = &part_tables[part_id];

    if (!table->iter_key || strcmp(table->iter_key, key) != 0) {
        table->iter_key = key;
        table->curr_iter = table->list_head;
        
        while (table->curr_iter && strcmp(table->curr_iter->key, key) != 0)
            table->curr_iter = table->curr_iter->next;
    }

    if (table->curr_iter && strcmp(table->curr_iter->key, key) == 0) {
        char *result = strdup(table->curr_iter->val);
        table->curr_iter = table->curr_iter->next;
        return result;
    }

    return NULL;
}

void MR_Emit(char *key, char *value) {
    if (!key || !value || key[0] == '\0') return;

    unsigned int pid = MR_Partitioner(key, table_count);
    PartTable *table = &part_tables[pid];

    KVPair *node = (KVPair *)malloc(sizeof(KVPair));
    if (!node) return;

    node->key = strdup(key);
    node->val = strdup(value);

    if (!node->key || !node->val) {
        free(node->key);
        free(node->val);
        free(node);
        return;
    }

    pthread_mutex_lock(&table->part_lock);

    node->next = NULL;

    if (!table->list_head || strcmp(node->key, table->list_head->key) < 0) {
        node->next = table->list_head;
        table->list_head = node;
    } else {
        KVPair *curr = table->list_head;
        while (curr->next && strcmp(curr->next->key, node->key) < 0)
            curr = curr->next;
        
        node->next = curr->next;
        curr->next = node;
    }

    table->total_bytes += strlen(node->key) + strlen(node->val);

    pthread_mutex_unlock(&table->part_lock);
}


void MR_Run(unsigned int file_count, char *file_names[],
            Mapper mapper, Reducer reducer,
            unsigned int num_workers, unsigned int num_parts) {
    
    pthread_mutex_lock(&state_lock);

    map_function = mapper;
    reduce_function = reducer;
    table_count = num_parts;
    part_tables = malloc(num_parts * sizeof(PartTable));

    for (unsigned int i = 0; i < num_parts; i++) {
        part_tables[i].list_head = NULL;
        part_tables[i].total_bytes = 0;
        part_tables[i].curr_iter = NULL;
        part_tables[i].iter_key = NULL;
        pthread_mutex_init(&part_tables[i].part_lock, NULL);
    }

    ThreadPool_t *pool = ThreadPool_create(num_workers);

    // Schedule map tasks
    for (unsigned int i = 0; i < file_count; i++) {
        MapTaskArg *task = (MapTaskArg *)malloc(sizeof(MapTaskArg));
        task->file_path = file_names[i];

        struct stat file_stat;
        off_t size = (stat(file_names[i], &file_stat) == 0) ? file_stat.st_size : 0;

        ThreadPool_add_job(pool, execute_map, task, size);
    }

    ThreadPool_run(pool);
    ThreadPool_check(pool);
    ThreadPool_pause(pool);

    // Schedule reduce tasks
    for (unsigned int i = 0; i < num_parts; i++) {
        ReduceTaskArg *task = (ReduceTaskArg *)malloc(sizeof(ReduceTaskArg));
        task->part_id = i;
        ThreadPool_add_job(pool, MR_Reduce, task, part_tables[i].total_bytes);
    }

    ThreadPool_run(pool);
    ThreadPool_check(pool);

    ThreadPool_destroy(pool);

    // Cleanup partitions
    for (unsigned int i = 0; i < num_parts; i++) {
        KVPair *node = part_tables[i].list_head;
        while (node) {
            KVPair *tmp = node;
            node = node->next;
            free(tmp->key);
            free(tmp->val);
            free(tmp);
        }
        pthread_mutex_destroy(&part_tables[i].part_lock);
    }

    free(part_tables);
    pthread_mutex_unlock(&state_lock);
}