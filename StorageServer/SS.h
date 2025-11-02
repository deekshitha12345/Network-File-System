#ifndef SS_H
#define SS_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdbool.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <dirent.h>
#include <netdb.h>
#include <errno.h>

#define BUF_SIZE 4096
#define MAX_PATHS 10
#define MAX_PATH_LEN 200
#define ASYNC_THRESHOLD (100 * 1024)  // 100KB - files larger trigger async write
#define FLUSH_CHUNK_SIZE (64 * 1024)   // 64KB chunks for flushing

// Async write task
typedef struct {
    char client_id[64];      // Client identifier for notification
    char path[MAX_PATH_LEN]; // File path
    char* data;              // Buffer holding data
    size_t size;             // Total size
    size_t written;          // Bytes written so far
    bool completed;          // Write completed?
    bool failed;             // Write failed?
    pthread_mutex_t lock;    // Lock for this task
} AsyncWriteTask;

void init_storage_server(const char* ss_name, const char* nm_ip, int nm_port,
                         int port_nm, int port_client, char paths[][MAX_PATH_LEN], int path_count);
static int create_async_write_task(const char* client_id, const char* path, 
                                    const char* data, size_t size);
#endif
