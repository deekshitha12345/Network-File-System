// NS.c
#include "NS.h"
#include <stdbool.h>
#include <sys/stat.h>
#include <stdarg.h>

/* Forward declarations */
static bool find_ss_for_path_with_fallback(const char* path, StorageServer* out_ss, bool* is_replica);
static bool is_ss_recovering(const char* ss_name);
static void handle_ss_recovery(const char* name, const char* ip, int port_nm, int port_client);
static bool file_exists(const char* path);

/* Global structures */
static StorageServer ss_list[MAX_SS];
static int ss_count = 0;
static pthread_mutex_t ss_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t log_lock = PTHREAD_MUTEX_INITIALIZER;
static FILE* log_file = NULL;

static void handle_notify_message(int sock) {
    // Implementation of the function
    // For now, just log that the function was called
    write(sock, "Notify message received\n", 25);
    close(sock);
}
/* File existence check */
static bool file_exists(const char* path) {
    struct stat buffer;
    return (stat(path, &buffer) == 0);
}

/* Logging functions */
static void init_logging() {
    log_file = fopen(LOG_FILE, "a");
    if (!log_file) {
        fprintf(stderr, "[NM] Warning: Could not open log file %s\n", LOG_FILE);
        log_file = stderr;
    }
    
    time_t now = time(NULL);
    struct tm* tm_info = localtime(&now);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", tm_info);
    
    pthread_mutex_lock(&log_lock);
    fprintf(log_file, "\n========== NFS Naming Server Started: %s ==========\n", timestamp);
    fflush(log_file);
    pthread_mutex_unlock(&log_lock);
}

void log_message(const char* level, const char* client_ip, int client_port, const char* format, ...) {
    time_t now = time(NULL);
    struct tm* tm_info = localtime(&now);
    char timestamp[64];
    strftime(timestamp, sizeof(timestamp), "%Y-%m-%d %H:%M:%S", tm_info);
    
    pthread_mutex_lock(&log_lock);
    
    if (client_ip && client_port > 0) {
        fprintf(log_file, "[%s] [%s] [%s:%d] ", timestamp, level, client_ip, client_port);
    } else {
        fprintf(log_file, "[%s] [%s] ", timestamp, level);
    }
    
    va_list args;
    va_start(args, format);
    vfprintf(log_file, format, args);
    va_end(args);
    
    fprintf(log_file, "\n");
    fflush(log_file);
    
    pthread_mutex_unlock(&log_lock);
}

void log_request(const char* client_ip, int client_port, const char* request) {
    log_message("REQUEST", client_ip, client_port, "%s", request);
    printf("[NM] [%s:%d] REQUEST: %s\n", client_ip, client_port, request);
}

void log_response(const char* client_ip, int client_port, const char* response) {
    log_message("RESPONSE", client_ip, client_port, "%s", response);
    printf("[NM] [%s:%d] RESPONSE: %s\n", client_ip, client_port, response);
}

void log_ss_event(const char* ss_name, const char* event) {
    log_message("SS_EVENT", NULL, 0, "SS '%s': %s", ss_name, event);
    printf("[NM] SS '%s': %s\n", ss_name, event);
}

/* Utility to get IP from sockaddr */
static void get_peer_ip(struct sockaddr_in* peer, char* ip_buf, int* port) {
    inet_ntop(AF_INET, &peer->sin_addr, ip_buf, INET_ADDRSTRLEN);
    *port = ntohs(peer->sin_port);
}

/* Heartbeat handling */
static void update_heartbeat(const char* ss_name) {
    pthread_mutex_lock(&ss_lock);
    for (int i = 0; i < ss_count; i++) {
        if (strcmp(ss_list[i].name, ss_name) == 0) {
            ss_list[i].last_heartbeat = time(NULL);
            ss_list[i].is_alive = true;
            break;
        }
    }
    pthread_mutex_unlock(&ss_lock);
}

/* Heartbeat checker thread */
static void* heartbeat_monitor(void* arg) {
    (void)arg;
    
    while (1) {
        sleep(HEARTBEAT_INTERVAL);
        
        pthread_mutex_lock(&ss_lock);
        time_t now = time(NULL);
        
        for (int i = 0; i < ss_count; i++) {
            if (ss_list[i].is_alive) {
                if (now - ss_list[i].last_heartbeat > HEARTBEAT_TIMEOUT) {
                    printf("[NM] SS '%s' appears to be down (no heartbeat for %lds)\n", 
                           ss_list[i].name, now - ss_list[i].last_heartbeat);
                    ss_list[i].is_alive = false;
                    
                    // TODO: Notify clients about SS failure
                }
            }
        }
        pthread_mutex_unlock(&ss_lock);
    }
    
    return NULL;
}

/* Find replica servers for a given SS */
static void assign_replicas(int ss_index) {
    pthread_mutex_lock(&ss_lock);
    
    if (ss_count <= 2) {
        printf("[NM] Not enough SS for replication (need at least 3)\n");
        pthread_mutex_unlock(&ss_lock);
        return;
    }
    
    StorageServer* ss = &ss_list[ss_index];
    int replica_count = 0;
    
    for (int i = 0; i < ss_count && replica_count < NUM_REPLICAS; i++) {
        if (i != ss_index && !ss_list[i].is_replica) {
            ss->replica_ids[replica_count++] = i;
            printf("[NM] Assigned SS '%s' as replica %d for SS '%s'\n",
                   ss_list[i].name, replica_count, ss->name);
        }
    }
    
    // If not enough non-replica SS, use any available
    for (int i = 0; i < ss_count && replica_count < NUM_REPLICAS; i++) {
        if (i != ss_index) {
            bool already_assigned = false;
            for (int j = 0; j < replica_count; j++) {
                if (ss->replica_ids[j] == i) {
                    already_assigned = true;
                    break;
                }
            }
            if (!already_assigned) {
                ss->replica_ids[replica_count++] = i;
                printf("[NM] Assigned SS '%s' as replica %d for SS '%s'\n",
                       ss_list[i].name, replica_count, ss->name);
            }
        }
    }
    
    pthread_mutex_unlock(&ss_lock);
}

/* Asynchronously replicate write to backup SS */
static void replicate_write_async(const char* primary_ss_name, const char* operation, 
                                   const char* path, const char* data, size_t data_size) {
    pthread_mutex_lock(&ss_lock);
    
    // Find primary SS
    int primary_idx = -1;
    for (int i = 0; i < ss_count; i++) {
        if (strcmp(ss_list[i].name, primary_ss_name) == 0) {
            primary_idx = i;
            break;
        }
    }
    
    if (primary_idx == -1) {
        pthread_mutex_unlock(&ss_lock);
        return;
    }
    
    StorageServer* primary = &ss_list[primary_idx];
    
    // Replicate to each backup
    for (int i = 0; i < NUM_REPLICAS; i++) {
        int replica_idx = primary->replica_ids[i];
        if (replica_idx < 0 || replica_idx >= ss_count) continue;
        
        StorageServer* replica = &ss_list[replica_idx];
        if (!replica->is_alive) continue;
        
        printf("[NM] Replicating %s to backup SS '%s'\n", operation, replica->name);
        
        // Connect to replica SS
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) continue;
        
        struct sockaddr_in addr = {0};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(replica->port_nm);
        inet_pton(AF_INET, replica->ip, &addr.sin_addr);
        
        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
            close(sock);
            continue;
        }
        
        // Send replication command
        char cmd[BUF_SIZE];
        if (strcmp(operation, "CREATE") == 0) {
            snprintf(cmd, sizeof(cmd), "CMD|REPLICATE_CREATE|%s", path);
        } else if (strcmp(operation, "DELETE") == 0) {
            snprintf(cmd, sizeof(cmd), "CMD|REPLICATE_DELETE|%s", path);
        } else if (strcmp(operation, "WRITE") == 0 && data && data_size > 0) {
            snprintf(cmd, sizeof(cmd), "CMD|REPLICATE_WRITE|%s|%zu\n", path, data_size);
            write(sock, cmd, strlen(cmd));
            write(sock, data, data_size);
            close(sock);
            continue;
        }
        
        write(sock, cmd, strlen(cmd));
        close(sock);
    }
    
    pthread_mutex_unlock(&ss_lock);
}

/* Utility: trim whitespace */
static void trimnl(char* s) {
    char* p = strchr(s, '\n'); if (p) *p = 0;
    p = strchr(s, '\r'); if (p) *p = 0;
}

/* Trie node structure */
typedef struct TrieNode {
    struct TrieNode* children[256]; // Assuming ASCII characters
    StorageServer* ss; // Pointer to the associated Storage Server
} TrieNode;

TrieNode* create_trie_node() {
    TrieNode* node = malloc(sizeof(TrieNode));
    memset(node->children, 0, sizeof(node->children));
    node->ss = NULL;
    return node;
}

void insert_path(TrieNode* root, const char* path, StorageServer* ss) {
    TrieNode* current = root;
    while (*path) {
        if (!current->children[(unsigned char)*path]) {
            current->children[(unsigned char)*path] = create_trie_node();
        }
        current = current->children[(unsigned char)*path];
        path++;
    }
    current->ss = ss; // Associate the Storage Server with the path
}

StorageServer* search_path(TrieNode* root, const char* path) {
    TrieNode* current = root;
    while (*path) {
        if (!current->children[(unsigned char)*path]) {
            return NULL; // Path not found
        }
        current = current->children[(unsigned char)*path];
        path++;
    }
    return current->ss; // Return associated Storage Server
}

// Global Trie root
static TrieNode* trie_root = NULL;

// Initialize Trie
void init_trie() {
    trie_root = create_trie_node();
}

/* Add storage server (from REGISTER message) */
static void add_storage_server(const char* name, const char* ip, int port_nm, int port_client, const char* paths_csv) {
    pthread_mutex_lock(&ss_lock);
    
    // Check if SS already exists (recovery scenario)
    for (int i = 0; i < ss_count; i++) {
        if (strcmp(ss_list[i].name, name) == 0) {
            pthread_mutex_unlock(&ss_lock);
            log_ss_event(name, "Re-registration detected - initiating recovery");
            handle_ss_recovery(name, ip, port_nm, port_client);
            return;
        }
    }
    
    if (ss_count >= MAX_SS) {
        fprintf(stderr, "[NM] SS list full, ignoring %s\n", name);
        log_message("ERROR", NULL, 0, "SS list full, cannot register '%s'", name);
        pthread_mutex_unlock(&ss_lock);
        return;
    }
    
    StorageServer *s = &ss_list[ss_count];
    strncpy(s->name, name, sizeof(s->name)-1);
    strncpy(s->ip, ip, sizeof(s->ip)-1);
    s->port_nm = port_nm;
    s->port_client = port_client;
    s->path_count = 0;
    s->is_alive = true;
    s->last_heartbeat = time(NULL);
    s->is_replica = false;
    s->is_recovering = false;
    
    // Initialize replica IDs to -1
    for (int i = 0; i < NUM_REPLICAS; i++) {
        s->replica_ids[i] = -1;
    }

    if (paths_csv && strlen(paths_csv) > 0) {
        char tmp[4096];
        strncpy(tmp, paths_csv, sizeof(tmp)-1);
        tmp[sizeof(tmp)-1] = 0;
        
        char* tok = strtok(tmp, ",");
        while (tok && s->path_count < MAX_PATHS) {
            while (*tok == ' ') tok++;
            trimnl(tok);
            if (strlen(tok) > 0) {
                strncpy(s->paths[s->path_count++], tok, MAX_PATH_LEN-1);
            }
            tok = strtok(NULL, ",");
        }
    }
    
    int current_ss_index = ss_count;
    ss_count++;
    
    log_ss_event(name, "Registered successfully");
    printf("[NM] Registered SS '%s' at %s:%d (client port %d) with %d paths\n", 
           s->name, s->ip, s->port_nm, s->port_client, s->path_count);
    for (int i = 0; i < s->path_count; i++) {
        printf("     Path %d: %s\n", i+1, s->paths[i]);
    }
    
    // Insert paths into Trie
    for (int i = 0; i < s->path_count; i++) {
        insert_path(trie_root, s->paths[i], &ss_list[current_ss_index]);
    }
    
    pthread_mutex_unlock(&ss_lock);
    
    // Assign replicas if we have enough SS
    if (ss_count > 2) {
        assign_replicas(current_ss_index);
    }
}

/* Least Recently Used (LRU) Cache for Storage Servers */
#define LRU_CACHE_SIZE 10

typedef struct LRUNode {
    StorageServer ss;
    struct LRUNode* prev;
    struct LRUNode* next;
} LRUNode;

static LRUNode* lru_head = NULL;
static LRUNode* lru_tail = NULL;

void lru_add(StorageServer* ss) {
    LRUNode* new_node = malloc(sizeof(LRUNode));
    new_node->ss = *ss;
    new_node->next = NULL;

    if (!lru_head) {
        lru_head = new_node;
        lru_tail = new_node;
        new_node->prev = NULL;
    } else {
        new_node->prev = lru_tail;
        lru_tail->next = new_node;
        lru_tail = new_node;
    }

    // If cache exceeds size, remove the least recently used
    if (lru_tail && lru_tail->next) {
        LRUNode* to_remove = lru_tail->next;
        lru_tail->next = NULL;
        free(to_remove);
    }
}

StorageServer* lru_get(const char* path) {
    // Search in the LRU cache for the Storage Server
    LRUNode* current = lru_head;
    while (current) {
        if (strcmp(current->ss.name, path) == 0) {
            // Move to head (most recently used)
            if (current != lru_head) {
                if (current == lru_tail) {
                    lru_tail = current->prev;
                    lru_tail->next = NULL;
                } else {
                    current->prev->next = current->next;
                    if (current->next) {
                        current->next->prev = current->prev;
                    }
                }
                current->next = lru_head;
                current->prev = NULL;
                lru_head->prev = current;
                lru_head = current;
            }
            return &current->ss;
        }
        current = current->next;
    }
    return NULL; // Not found
}

// Modify find_ss_for_path to use LRU cache
static bool find_ss_for_path(const char* path, StorageServer* out_ss) {
    StorageServer* ss = lru_get(path);
    if (ss) {
        *out_ss = *ss;
        return true;
    }

    ss = search_path(trie_root, path);
    if (ss) {
        lru_add(ss); // Add to LRU cache
        *out_ss = *ss;
        return true;
    }
    return false;
}

/* Handle SS registration */
static void handle_ss_connection(int sock) {
    struct sockaddr_in peer;
    socklen_t peer_len = sizeof(peer);
    getpeername(sock, (struct sockaddr*)&peer, &peer_len);
    
    char peer_ip[INET_ADDRSTRLEN];
    int peer_port;
    get_peer_ip(&peer, peer_ip, &peer_port);
    
    char buf[BUF_SIZE];
    memset(buf, 0, sizeof(buf));
    
    ssize_t r = read(sock, buf, sizeof(buf)-1);
    if (r <= 0) {
        close(sock);
        return;
    }
    buf[r] = 0;
    trimnl(buf);
    
    log_request(peer_ip, peer_port, buf);

    char* save = NULL;
    char* cmd = strtok_r(buf, "|", &save);
    
    if (!cmd) {
        const char* err = "ERR|Invalid command";
        write(sock, err, strlen(err));
        log_response(peer_ip, peer_port, err);
        close(sock);
        return;
    }
    
    if (strcmp(cmd, "HEARTBEAT") == 0) {
        char* ss_name = strtok_r(NULL, "|", &save);
        if (ss_name) {
            update_heartbeat(ss_name);
            write(sock, "OK\n", 3);
            // Don't log every heartbeat to reduce noise
        }
        close(sock);
        return;
    }
    
    if (strcmp(cmd, "NOTIFY") == 0) {
        handle_notify_message(sock);
        return;
    }
    
    if (strcmp(cmd, "REGISTER") == 0) {
        char* name = strtok_r(NULL, "|", &save);
        char* ip = strtok_r(NULL, "|", &save);
        char* port_nm_s = strtok_r(NULL, "|", &save);
        char* port_client_s = strtok_r(NULL, "|", &save);
        char* paths = strtok_r(NULL, "|", &save);
        
        if (!name || !ip || !port_nm_s || !port_client_s) {
            const char* err = "ERR|Missing fields";
            write(sock, err, strlen(err));
            log_response(peer_ip, peer_port, err);
            close(sock);
            return;
        }
        
        int port_nm = atoi(port_nm_s);
        int port_client = atoi(port_client_s);
        
        add_storage_server(name, ip, port_nm, port_client, paths);
        
        const char* ack = "OK|Registered successfully\n";
        write(sock, ack, strlen(ack));
        log_response(peer_ip, peer_port, ack);
        close(sock);
        return;
    }
    
    const char* err = "ERR|Unknown command";
    write(sock, err, strlen(err));
    log_response(peer_ip, peer_port, err);
    close(sock);
}

/* Handle CREATE request from client */
static void handle_create_request(int sock, const char* type, const char* path) {
    StorageServer ss;
    bool is_replica;
    
    char parent[MAX_PATH_LEN];
    strncpy(parent, path, sizeof(parent));
    char* last_slash = strrchr(parent, '/');
    if (last_slash) *last_slash = 0;
    else strcpy(parent, "/");
    
    if (!find_ss_for_path_with_fallback(parent, &ss, &is_replica)) {
        dprintf(sock, ERR_NO_STORAGE_SERVER "\n");
        return;
    }
    
    if (is_replica) {
        dprintf(sock, "ERR|Cannot create on replica (read-only)\n");
        return;
    }
    
    // Connect to primary SS
    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(ss.port_nm);
    inet_pton(AF_INET, ss.ip, &addr.sin_addr);
    
    if (connect(ss_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        dprintf(sock, "ERR|Failed to connect to storage server\n");
        close(ss_sock);
        return;
    }
    
    char cmd[BUF_SIZE];
    snprintf(cmd, sizeof(cmd), "CMD|CREATE|%s|%s", type, path);
    write(ss_sock, cmd, strlen(cmd));
    
    char resp[BUF_SIZE];
    ssize_t r = read(ss_sock, resp, sizeof(resp)-1);
    close(ss_sock);
    
    if (r > 0) {
        resp[r] = 0;
        write(sock, resp, strlen(resp));
        
        // Asynchronously replicate to backups
        if (strncmp(resp, "OK", 2) == 0) {
            replicate_write_async(ss.name, "CREATE", path, NULL, 0);
        }
    } else {
        dprintf(sock, "ERR|No response from storage server\n");
    }
}

/* Handle DELETE request from client */
static void handle_delete_request(int sock, const char* path) {
    StorageServer ss;
    
    if (!find_ss_for_path(path, &ss)) {
        dprintf(sock, "ERR|No storage server found for path: %s\n", path);
        return;
    }
    
    // Connect to SS and send DELETE command
    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(ss.port_nm);
    inet_pton(AF_INET, ss.ip, &addr.sin_addr);
    
    if (connect(ss_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        dprintf(sock, "ERR|Failed to connect to storage server\n");
        close(ss_sock);
        return;
    }
    
    char cmd[BUF_SIZE];
    snprintf(cmd, sizeof(cmd), "CMD|DELETE|%s", path);
    write(ss_sock, cmd, strlen(cmd));
    
    // Read response from SS
    char resp[BUF_SIZE];
    ssize_t r = read(ss_sock, resp, sizeof(resp)-1);
    close(ss_sock);
    
    if (r > 0) {
        resp[r] = 0;
        write(sock, resp, strlen(resp));
    } else {
        dprintf(sock, "ERR|No response from storage server\n");
    }
}

/* Handle COPY request from client */
static void handle_copy_request(int sock, const char* source, const char* dest) {
    StorageServer src_ss, dst_ss;
    
    if (!find_ss_for_path(source, &src_ss)) {
        dprintf(sock, "ERR|Source path not found: %s\n", source);
        return;
    }
    
    // For dest, find by parent path
    char parent[MAX_PATH_LEN];
    strncpy(parent, dest, sizeof(parent));
    char* last_slash = strrchr(parent, '/');
    if (last_slash) *last_slash = 0;
    else strcpy(parent, "/");
    
    if (!find_ss_for_path(parent, &dst_ss)) {
        dprintf(sock, "ERR|Destination path not found: %s\n", dest);
        return;
    }
    
    // Connect to destination SS and send COPY command
    int ss_sock = socket(AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(dst_ss.port_nm);
    inet_pton(AF_INET, dst_ss.ip, &addr.sin_addr);
    
    if (connect(ss_sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        dprintf(sock, "ERR|Failed to connect to destination storage server\n");
        close(ss_sock);
        return;
    }
    
    char cmd[BUF_SIZE];
    snprintf(cmd, sizeof(cmd), "CMD|COPY|%s|%d|%s|%s", 
             src_ss.ip, src_ss.port_client, source, dest);
    write(ss_sock, cmd, strlen(cmd));
    
    // Read response from SS
    char resp[BUF_SIZE];
    ssize_t r = read(ss_sock, resp, sizeof(resp)-1);
    close(ss_sock);
    
    if (r > 0) {
        resp[r] = 0;
        write(sock, resp, strlen(resp));
    } else {
        dprintf(sock, "ERR|No response from storage server\n");
    }
}

/* Handle LIST request from client */
static void handle_list_request(int sock) {
    pthread_mutex_lock(&ss_lock);
    
    dprintf(sock, "OK\n");
    dprintf(sock, "Storage Servers: %d\n\n", ss_count);
    
    for (int i = 0; i < ss_count; i++) {
        dprintf(sock, "SS: %s (%s:%d)\n", ss_list[i].name, ss_list[i].ip, ss_list[i].port_client);
        for (int j = 0; j < ss_list[i].path_count; j++) {
            dprintf(sock, "  - %s\n", ss_list[i].paths[j]);
        }
        dprintf(sock, "\n");
    }
    
    pthread_mutex_unlock(&ss_lock);
}

/* Handle NOTIFY from SS about async write completion */

/* Handle client requests */
static void handle_client_connection(int sock) {
    struct sockaddr_in peer;
    socklen_t peer_len = sizeof(peer);
    getpeername(sock, (struct sockaddr*)&peer, &peer_len);
    
    char peer_ip[INET_ADDRSTRLEN];
    int peer_port;
    get_peer_ip(&peer, peer_ip, &peer_port);
    
    char buf[BUF_SIZE];
    memset(buf, 0, sizeof(buf));
    
    ssize_t r = read(sock, buf, sizeof(buf)-1);
    if (r <= 0) {
        close(sock);
        return;
    }
    buf[r] = 0;
    trimnl(buf);
    
    log_request(peer_ip, peer_port, buf);
    
    char* save = NULL;
    char* cmd = strtok_r(buf, "|", &save);
    
    if (!cmd) {
        dprintf(sock, ERR_INVALID_COMMAND "\n");
        log_response(peer_ip, peer_port, ERR_INVALID_COMMAND);
        close(sock);
        return;
    }
    
    if (strcmp(cmd, "CREATE") == 0) {
        char* type = strtok_r(NULL, "|", &save);
        char* path = strtok_r(NULL, "|", &save);
        if (type && path) {
            if (file_exists(path)) {
                dprintf(sock, ERR_FILE_ALREADY_EXISTS "\n");
                log_response(peer_ip, peer_port, ERR_FILE_ALREADY_EXISTS);
                close(sock);
                return;
            }
            
            // Check if target SS is recovering
            StorageServer ss;
            bool is_replica;
            if (find_ss_for_path_with_fallback(path, &ss, &is_replica)) {
                if (is_ss_recovering(ss.name)) {
                    dprintf(sock, ERR_SS_RECOVERING "\n");
                    log_response(peer_ip, peer_port, ERR_SS_RECOVERING);
                    close(sock);
                    return;
                }
            }
            
            handle_create_request(sock, type, path);
            log_message("INFO", peer_ip, peer_port, "CREATE %s: %s", type, path);
        } else {
            dprintf(sock, ERR_MISSING_PARAMETERS "\n");
            log_response(peer_ip, peer_port, ERR_MISSING_PARAMETERS);
        }
    } else if (strcmp(cmd, "DELETE") == 0) {
        char* path = strtok_r(NULL, "|", &save);
        if (path) {
            if (!file_exists(path)) {
                dprintf(sock, ERR_FILE_NOT_FOUND "\n");
                log_response(peer_ip, peer_port, ERR_FILE_NOT_FOUND);
                close(sock);
                return;
            }
            handle_delete_request(sock, path);
            log_message("INFO", peer_ip, peer_port, "DELETE: %s", path);
        } else {
            dprintf(sock, ERR_MISSING_PARAMETERS "\n");
            log_response(peer_ip, peer_port, ERR_MISSING_PARAMETERS);
        }
    } else if (strcmp(cmd, "COPY") == 0) {
        char* source = strtok_r(NULL, "|", &save);
        char* dest = strtok_r(NULL, "|", &save);
        if (source && dest) {
            if (!file_exists(source)) {
                dprintf(sock, ERR_FILE_NOT_FOUND "\n");
                log_response(peer_ip, peer_port, ERR_FILE_NOT_FOUND);
                close(sock);
                return;
            }
            handle_copy_request(sock, source, dest);
            log_message("INFO", peer_ip, peer_port, "COPY: %s -> %s", source, dest);
        } else {
            dprintf(sock, ERR_MISSING_PARAMETERS "\n");
            log_response(peer_ip, peer_port, ERR_MISSING_PARAMETERS);
        }
    } else if (strcmp(cmd, "LIST") == 0) {
        handle_list_request(sock);
        log_message("INFO", peer_ip, peer_port, "LIST requested");
    } else if (strcmp(cmd, "REQ") == 0) {
        // Handle path resolution requests
        char* operation = strtok_r(NULL, "|", &save);
        char* path = strtok_r(NULL, "|", &save);
        if (operation && path) {
            StorageServer ss;
            bool is_replica;
            if (find_ss_for_path_with_fallback(path, &ss, &is_replica)) {
                if (is_ss_recovering(ss.name) && strcmp(operation, "WRITE") == 0) {
                    dprintf(sock, ERR_SS_RECOVERING "\n");
                    log_response(peer_ip, peer_port, ERR_SS_RECOVERING);
                } else {
                    dprintf(sock, "OK|%s|%d\n", ss.ip, ss.port_client);
                    log_message("INFO", peer_ip, peer_port, "Resolved %s for %s -> %s:%d%s", 
                               operation, path, ss.ip, ss.port_client, 
                               is_replica ? " (replica)" : "");
                }
            } else {
                dprintf(sock, ERR_NO_STORAGE_SERVER "\n");
                log_response(peer_ip, peer_port, ERR_NO_STORAGE_SERVER);
            }
        }
    } else {
        dprintf(sock, ERR_INVALID_COMMAND "\n");
        log_response(peer_ip, peer_port, ERR_INVALID_COMMAND);
    }
    
    close(sock);
}

void handle_client_request(int sock) {
    char buf[BUF_SIZE];
    memset(buf, 0, sizeof(buf));
    
    ssize_t r = read(sock, buf, sizeof(buf)-1);
    if (r <= 0) {
        close(sock);
        return;
    }
    buf[r] = 0;
    
    // Send initial ACK
    write(sock, "ACK|Request received\n", 21);
    
    // Process the request (e.g., REGISTER, WRITE, READ)
    // ...existing request processing code...
}

/* Connection wrapper functions */
static void* ss_connection_wrapper(void* arg) {
    int sock = *((int*)arg);
    free(arg);
    handle_ss_connection(sock);
    return NULL;
}

static void* client_connection_wrapper(void* arg) {
    int sock = *((int*)arg);
    free(arg);
    handle_client_connection(sock);
    return NULL;
}

/* Main listener thread */
static void* listener_thread(void* arg) {
    int port = (intptr_t)arg;
    int srv = socket(AF_INET, SOCK_STREAM, 0);
    if (srv < 0) {
        perror("socket");
        return NULL;
    }
    
    int opt = 1;
    setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    
    if (bind(srv, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(srv);
        return NULL;
    }
    
    if (listen(srv, 20) < 0) {
        perror("listen");
        close(srv);
        return NULL;
    }
    
    printf("[NM] Naming Server listening on port %d\n", port);
    
    while (1) {
        struct sockaddr_in peer;
        socklen_t l = sizeof(peer);
        int c = accept(srv, (struct sockaddr*)&peer, &l);
        if (c < 0) continue;
        
        // Peek to determine message type
        char peek_buf[16];
        ssize_t peek_r = recv(c, peek_buf, sizeof(peek_buf)-1, MSG_PEEK);
        if (peek_r <= 0) {
            close(c);
            continue;
        }
        peek_buf[peek_r] = 0;
        
        int* pc = malloc(sizeof(int));
        *pc = c;
        pthread_t t;
        
        if (strncmp(peek_buf, "REGISTER", 8) == 0) {
            pthread_create(&t, NULL, ss_connection_wrapper, pc);
        } else {
            pthread_create(&t, NULL, client_connection_wrapper, pc);
        }
        pthread_detach(t);
    }
    
    close(srv);
    return NULL;
}

void start_naming_server(int listen_port) {
    // Initialize logging
    init_logging();
    log_message("INFO", NULL, 0, "Naming Server starting on port %d", listen_port);
    
    // Initialize trie
    init_trie();
    
    // Start heartbeat monitor
    pthread_t hb_thread;
    pthread_create(&hb_thread, NULL, heartbeat_monitor, NULL);
    pthread_detach(hb_thread);
    
    // Start listener
    pthread_t t;
    pthread_create(&t, NULL, listener_thread, (void*)(intptr_t)listen_port);
    pthread_detach(t);
    
    log_message("INFO", NULL, 0, "All subsystems initialized successfully");
}

void stop_naming_server() {
    log_message("INFO", NULL, 0, "Naming Server shutting down");
    if (log_file && log_file != stderr) {
        fclose(log_file);
    }
}

// ...update find_ss_for_path...

static bool find_ss_for_path_with_fallback(const char* path, StorageServer* out_ss, bool* is_replica) {
    *is_replica = false;
    
    // Try LRU cache first
    StorageServer* ss = lru_get(path);
    if (ss && ss->is_alive) {
        *out_ss = *ss;
        return true;
    }

    // Try Trie
    ss = search_path(trie_root, path);
    if (ss) {
        // Check if primary is alive
        if (ss->is_alive) {
            lru_add(ss);
            *out_ss = *ss;
            return true;
        }
        
        // Primary is down, try replicas
        printf("[NM] Primary SS '%s' is down, trying replicas\n", ss->name);
        
        pthread_mutex_lock(&ss_lock);
        for (int i = 0; i < NUM_REPLICAS; i++) {
            int replica_idx = ss->replica_ids[i];
            if (replica_idx >= 0 && replica_idx < ss_count) {
                StorageServer* replica = &ss_list[replica_idx];
                if (replica->is_alive) {
                    printf("[NM] Using replica SS '%s'\n", replica->name);
                    *out_ss = *replica;
                    *is_replica = true;
                    pthread_mutex_unlock(&ss_lock);
                    return true;
                }
            }
        }
        pthread_mutex_unlock(&ss_lock);
    }
    
    return false;
}

/* Check if SS is recovering */
static bool is_ss_recovering(const char* ss_name) {
    pthread_mutex_lock(&ss_lock);
    for (int i = 0; i < ss_count; i++) {
        if (strcmp(ss_list[i].name, ss_name) == 0) {
            bool recovering = ss_list[i].is_recovering;
            pthread_mutex_unlock(&ss_lock);
            return recovering;
        }
    }
    pthread_mutex_unlock(&ss_lock);
    return false;
}

/* Trigger SS recovery synchronization */
static void* ss_recovery_sync_thread(void* arg) {
    int ss_index = *(int*)arg;
    free(arg);
    
    pthread_mutex_lock(&ss_lock);
    StorageServer* ss = &ss_list[ss_index];
    
    log_ss_event(ss->name, "Starting recovery synchronization");
    printf("[NM] Starting recovery sync for SS '%s'\n", ss->name);
    
    // Find replicas and sync data back
    for (int i = 0; i < NUM_REPLICAS; i++) {
        int replica_idx = ss->replica_ids[i];
        if (replica_idx < 0 || replica_idx >= ss_count) continue;
        
        StorageServer* replica = &ss_list[replica_idx];
        if (!replica->is_alive) continue;
        
        printf("[NM] Syncing data from replica '%s' back to '%s'\n", 
               replica->name, ss->name);
        
        // Connect to primary SS and trigger sync
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) continue;
        
        struct sockaddr_in addr = {0};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(ss->port_nm);
        inet_pton(AF_INET, ss->ip, &addr.sin_addr);
        
        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
            close(sock);
            continue;
        }
        
        // Send sync command
        char cmd[BUF_SIZE];
        snprintf(cmd, sizeof(cmd), "CMD|SYNC_FROM_REPLICA|%s|%d|%s", 
                 replica->ip, replica->port_client, replica->name);
        write(sock, cmd, strlen(cmd));
        
        char resp[BUF_SIZE];
        ssize_t r = read(sock, resp, sizeof(resp)-1);
        if (r > 0) {
            resp[r] = 0;
            log_ss_event(ss->name, resp);
        }
        close(sock);
        
        // Wait for sync to complete
        sleep(2);
    }
    
    // Mark recovery as complete
    ss->is_recovering = false;
    log_ss_event(ss->name, "Recovery completed");
    printf("[NM] Recovery completed for SS '%s'\n", ss->name);
    
    pthread_mutex_unlock(&ss_lock);
    return NULL;
}

/* Handle SS re-registration (recovery) */
static void handle_ss_recovery(const char* name, const char* ip, int port_nm, int port_client) {
    pthread_mutex_lock(&ss_lock);
    
    // Check if this SS was previously registered
    int existing_idx = -1;
    for (int i = 0; i < ss_count; i++) {
        if (strcmp(ss_list[i].name, name) == 0) {
            existing_idx = i;
            break;
        }
    }
    
    if (existing_idx >= 0) {
        // SS is coming back online
        StorageServer* ss = &ss_list[existing_idx];
        
        log_ss_event(name, "SS reconnected - initiating recovery");
        printf("[NM] SS '%s' reconnected from %s:%d\n", name, ip, port_client);
        
        // Update connection info
        strncpy(ss->ip, ip, sizeof(ss->ip)-1);
        ss->port_nm = port_nm;
        ss->port_client = port_client;
        ss->is_alive = true;
        ss->last_heartbeat = time(NULL);
        ss->is_recovering = true;
        ss->recovery_start_time = time(NULL);
        
        pthread_mutex_unlock(&ss_lock);
        
        // Start recovery sync in background
        int* idx_ptr = malloc(sizeof(int));
        *idx_ptr = existing_idx;
        pthread_t recovery_thread;
        pthread_create(&recovery_thread, NULL, ss_recovery_sync_thread, idx_ptr);
        pthread_detach(recovery_thread);
        
    } else {
        pthread_mutex_unlock(&ss_lock);
    }
}


