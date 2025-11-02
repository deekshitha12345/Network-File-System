#ifndef NS_H
#define NS_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdbool.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <errno.h>
#include <time.h>

#define MAX_SS 50
#define MAX_PATHS 20
#define MAX_PATH_LEN 256
#define BUF_SIZE 4096
#define HEARTBEAT_INTERVAL 5  // seconds
#define HEARTBEAT_TIMEOUT 15  // seconds
#define NUM_REPLICAS 2        // Number of backup copies
#define LOG_FILE "nfs_naming_server.log"

typedef struct {
    char name[64];
    char ip[64];
    int port_nm;
    int port_client;
    char paths[MAX_PATHS][MAX_PATH_LEN];
    int path_count;
    
    // Replication and health monitoring
    int replica_ids[NUM_REPLICAS];  // Indices of replica SS
    bool is_alive;
    time_t last_heartbeat;
    bool is_replica;  // True if this SS is a replica for another
    bool is_recovering;  // True if SS is in recovery mode
    time_t recovery_start_time;
} StorageServer;

void start_naming_server(int listen_port);
void stop_naming_server();

// Logging functions
void log_message(const char* level, const char* client_ip, int client_port, const char* format, ...);
void log_request(const char* client_ip, int client_port, const char* request);
void log_response(const char* client_ip, int client_port, const char* response);
void log_ss_event(const char* ss_name, const char* event);

#define ERR_FILE_NOT_FOUND          "ERR|File not found"
#define ERR_FILE_ALREADY_EXISTS     "ERR|File already exists"
#define ERR_INVALID_PATH            "ERR|Invalid path format"
#define ERR_NO_STORAGE_SERVER       "ERR|No storage server available for the path"
#define ERR_STORAGE_SERVER_BUSY     "ERR|Storage server is currently busy"
#define ERR_INSUFFICIENT_PERMISSIONS "ERR|Insufficient permissions to perform this operation"
#define ERR_INVALID_COMMAND         "ERR|Invalid command"
#define ERR_MISSING_PARAMETERS      "ERR|Missing parameters"
#define ERR_SS_FAILED               "ERR|Storage server failed, trying replica"
#define ERR_SS_RECOVERING           "ERR|Storage server is recovering, please wait"

#endif
