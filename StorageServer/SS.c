// SS.c
#include "SS.h"
#include <pthread.h>

// ---------- Global state for async writes ----------
#define MAX_ASYNC_TASKS 50
static AsyncWriteTask async_tasks[MAX_ASYNC_TASKS];
static int async_task_count = 0;
static pthread_mutex_t async_lock = PTHREAD_MUTEX_INITIALIZER;

// Global NM connection info (for notifications)
static char g_nm_ip[64];
static int g_nm_port;
static char g_ss_name[64];

// Mutex for file access
pthread_mutex_t file_access_lock = PTHREAD_MUTEX_INITIALIZER;

// ---------- Utilities ----------
static void get_local_ip(char* ip_buf, size_t bufsz) {
    // Try hostname -I (works on many Linux). Fallback to 127.0.0.1
    FILE* fp = popen("hostname -I 2>/dev/null | awk '{print $1}'", "r");
    if (fp) {
        if (fgets(ip_buf, bufsz, fp)) {
            ip_buf[strcspn(ip_buf, "\n")] = 0;
        } else {
            strncpy(ip_buf, "127.0.0.1", bufsz);
        }
        pclose(fp);
    } else {
        strncpy(ip_buf, "127.0.0.1", bufsz);
    }
}

static int safe_write_all(int fd, const void* buf, size_t len) {
    const char* p = buf;
    size_t rem = len;
    while (rem > 0) {
        ssize_t w = write(fd, p, rem);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        rem -= w; p += w;
    }
    return 0;
}

// Recursively remove directory or file
static int remove_recursive(const char* path) {
    struct stat st;
    if (lstat(path, &st) < 0) return -1;
    if (S_ISDIR(st.st_mode)) {
        DIR* d = opendir(path);
        if (!d) return -1;
        struct dirent* e;
        while ((e = readdir(d)) != NULL) {
            if (strcmp(e->d_name, ".")==0 || strcmp(e->d_name, "..")==0) continue;
            char child[1024];
            snprintf(child, sizeof(child), "%s/%s", path, e->d_name);
            remove_recursive(child);
        }
        closedir(d);
        rmdir(path);
    } else {
        unlink(path);
    }
    return 0;
}

// Ensure parent dirs exist
static int ensure_parent_dirs(const char* path) {
    char tmp[1024];
    strncpy(tmp, path, sizeof(tmp));
    char* p = strrchr(tmp, '/');
    if (!p) return 0;
    *p = '\0';
    if (strlen(tmp)==0) return 0; // root or relative
    // mkdir -p style
    char acc[1024] = "";
    char* tok = strtok(tmp+ (tmp[0]=='/'?1:0), "/");
    if (tmp[0]=='/') strcat(acc, "/");
    while (tok) {
        if (strlen(acc) + strlen(tok) + 2 < sizeof(acc)) {
            if (!(acc[0]=='/' && strlen(acc)==1)) strcat(acc, tok);
            else strcat(acc, tok);
            mkdir(acc, 0755);
            strcat(acc, "/");
        }
        tok = strtok(NULL, "/");
    }
    return 0;
}

// Create listener socket
static int make_listener(int port) {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) {
        perror("socket");
        return -1;
    }

    int opt = 1;
    if (setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt SO_REUSEADDR");
    }
#ifdef SO_REUSEPORT
    if (setsockopt(s, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
        perror("setsockopt SO_REUSEPORT");
    }
#endif

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(s, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(s);
        return -1;
    }

    if (listen(s, 64) < 0) {
        perror("listen");
        close(s);
        return -1;
    }

    return s;
}

// ---------- Registration with NM ----------
static void register_with_nm(const char* ss_name, const char* ss_ip, int port_nm,
                      int port_client, char paths[][MAX_PATH_LEN], int path_count,
                      const char* nm_ip, int nm_port) {

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket");
        return;
    }

    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(nm_port);
    if (inet_pton(AF_INET, nm_ip, &addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid NM IP: %s\n", nm_ip);
        close(sock);
        return;
    }

    if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("connect to NM");
        close(sock);
        return;
    }

    // Build message: REGISTER|name|ip|port_nm|port_client|path1,path2,...
    char buf[BUF_SIZE];
    int offset = snprintf(buf, sizeof(buf), "REGISTER|%s|%s|%d|%d|", 
                         ss_name, ss_ip, port_nm, port_client);
    
    for (int i = 0; i < path_count; i++) {
        if (i > 0) {
            offset += snprintf(buf + offset, sizeof(buf) - offset, ",");
        }
        offset += snprintf(buf + offset, sizeof(buf) - offset, "%s", paths[i]);
    }
    
    printf("[SS] Sending registration: %s\n", buf);
    
    // Send registration
    if (write(sock, buf, strlen(buf)) < 0) {
        perror("write to NM");
        close(sock);
        return;
    }
    
    // Wait for acknowledgment
    char ack[256];
    ssize_t r = read(sock, ack, sizeof(ack)-1);
    if (r > 0) {
        ack[r] = 0;
        printf("[SS] NM response: %s\n", ack);
    }
    
    close(sock);
}

// ---------- NM command handling ----------
typedef struct { int conn; struct sockaddr_in peer; } conn_info_t;

static void handle_nm_command_connection(void* arg) {
    conn_info_t* ci = (conn_info_t*)arg;
    int c = ci->conn;
    free(ci);

    char buf[BUF_SIZE];
    ssize_t r = read(c, buf, sizeof(buf)-1);
    if (r <= 0) { close(c); return; }
    buf[r] = 0;

    // Expected: CMD|CREATE|FILE|/path OR CMD|CREATE|DIR|/path OR CMD|DELETE|/path OR CMD|COPY|src_ip|src_port|src_path|dest_path
    char* save;
    char* tok = strtok_r(buf, "|", &save);
    if (!tok) { close(c); return; }
    if (strcmp(tok, "CMD") != 0) { close(c); return; }

    char* cmd = strtok_r(NULL, "|", &save);
    if (!cmd) { close(c); return; }

    if (strcmp(cmd, "CREATE")==0) {
        char* type = strtok_r(NULL, "|", &save);
        char* path = strtok_r(NULL, "|", &save);
        if (!type || !path) {
            dprintf(c, "ERR|Bad CREATE args\n");
            close(c); return;
        }
        if (strcmp(type, "FILE")==0) {
            ensure_parent_dirs(path);
            int fd = open(path, O_CREAT|O_EXCL|O_WRONLY, 0644);
            if (fd < 0) {
                dprintf(c, "ERR|%s\n", strerror(errno));
            } else {
                close(fd);
                dprintf(c, "OK|File created\n");
            }
        } else {
            // DIR
            if (mkdir(path, 0755) < 0 && errno!=EEXIST) {
                dprintf(c, "ERR|%s\n", strerror(errno));
            } else dprintf(c, "OK|Dir created\n");
        }
    } else if (strcmp(cmd, "DELETE")==0) {
        char* path = strtok_r(NULL, "|", &save);
        if (!path) { dprintf(c, "ERR|Bad DELETE args\n"); close(c); return; }
        if (remove_recursive(path) < 0) dprintf(c, "ERR|%s\n", strerror(errno));
        else dprintf(c, "OK|Deleted\n");
    } else if (strcmp(cmd, "COPY")==0) {
        char* src_ip = strtok_r(NULL, "|", &save);
        char* src_port_s = strtok_r(NULL, "|", &save);
        char* src_path = strtok_r(NULL, "|", &save);
        char* dest_path = strtok_r(NULL, "|", &save);
        if (!src_ip || !src_port_s || !src_path || !dest_path) {
            dprintf(c, "ERR|Bad COPY args\n"); close(c); return;
        }
        int src_port = atoi(src_port_s);

        // Connect to source SS and request READRAW|src_path
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) { dprintf(c, "ERR|socket\n"); close(c); return; }
        struct sockaddr_in saddr;
        saddr.sin_family = AF_INET;
        saddr.sin_port = htons(src_port);
        if (inet_pton(AF_INET, src_ip, &saddr.sin_addr) <= 0) {
            dprintf(c, "ERR|Invalid src ip\n"); close(sock); close(c); return;
        }
        if (connect(sock, (struct sockaddr*)&saddr, sizeof(saddr)) < 0) {
            dprintf(c, "ERR|connect src\n"); close(sock); close(c); return;
        }
        // Request READRAW
        char req[1024];
        snprintf(req, sizeof(req), "READRAW|%s", src_path);
        write(sock, req, strlen(req));

        // Read 8-byte length (network order)
        uint64_t nlen_net;
        ssize_t rr = read(sock, &nlen_net, sizeof(nlen_net));
        if (rr != sizeof(nlen_net)) {
            dprintf(c, "ERR|failed to read len from src\n");
            close(sock); close(c); return;
        }
        uint64_t nlen = ntohl((uint32_t)(nlen_net >> 32)) ;
        // fallback: we transmitted as 64-bit via custom conversion below, easier to read as two uint32s
        // Simpler: we'll treat the 8 bytes as two uint32, high then low:
        uint32_t high = ntohl(((uint32_t*)&nlen_net)[0]);
        uint32_t low  = ntohl(((uint32_t*)&nlen_net)[1]);
        uint64_t total = ((uint64_t)high << 32) | low;

        // Prepare dest parent dirs
        ensure_parent_dirs(dest_path);
        int fd = open(dest_path, O_CREAT|O_TRUNC|O_WRONLY, 0644);
        if (fd < 0) {
            dprintf(c, "ERR|open dest: %s\n", strerror(errno));
            close(sock); close(c); return;
        }
        // Read total bytes and write
        uint64_t remain = total;
        char b[BUF_SIZE];
        while (remain > 0) {
            ssize_t toread = (remain > BUF_SIZE) ? BUF_SIZE : remain;
            ssize_t r2 = read(sock, b, toread);
            if (r2 <= 0) break;
            if (safe_write_all(fd, b, r2) < 0) { break; }
            remain -= r2;
        }
        close(fd);
        close(sock);

        if (remain == 0) dprintf(c, "OK|Copied %lu bytes\n", (unsigned long)total);
        else dprintf(c, "ERR|Incomplete copy\n");
    } else if (strcmp(cmd, "SYNC_FROM_REPLICA") == 0) {
        // CMD|SYNC_FROM_REPLICA|replica_ip|replica_port|replica_name
        char* replica_ip = strtok_r(NULL, "|", &save);
        char* replica_port_str = strtok_r(NULL, "|", &save);
        char* replica_name = strtok_r(NULL, "|", &save);
        
        if (!replica_ip || !replica_port_str || !replica_name) {
            write(c, "ERR|Missing sync parameters\n", 28);
            close(c);
            return;
        }
        
        int replica_port = atoi(replica_port_str);
        
        printf("[SS] Starting data sync from replica '%s' at %s:%d\n", 
               replica_name, replica_ip, replica_port);
        
        // TODO: Implement actual file synchronization logic here
        // This would involve connecting to the replica and copying files
        
        write(c, "OK|Sync initiated\n", 18);
        close(c);
        return;
    } else {
        dprintf(c, "ERR|Unknown CMD\n");
    }

    close(c);
}

// ---------- Client handling ----------
static void handle_client_conn(void* arg) {
    conn_info_t* ci = (conn_info_t*)arg;
    int sock = ci->conn;
    free(ci);

    char buf[BUF_SIZE];
    memset(buf, 0, sizeof(buf));
    
    ssize_t r = read(sock, buf, sizeof(buf)-1);
    if (r <= 0) {
        close(sock);
        return;
    }
    buf[r] = 0;
    
    char* save = NULL;
    char* cmd = strtok_r(buf, "|", &save);
    
    if (!cmd) {
        close(sock);
        return;
    }
    
    if (strcmp(cmd, "READ") == 0) {
        char* path = strtok_r(NULL, "|\r\n", &save);
        if (!path) {
            write(sock, "ERR|Missing path\n", 17);
            close(sock);
            return;
        }
        
        int fd = open(path, O_RDONLY);
        if (fd < 0) {
            dprintf(sock, "ERR|Cannot open file: %s\n", strerror(errno));
            close(sock);
            return;
        }
        
        struct stat st;
        fstat(fd, &st);
        dprintf(sock, "OK\n%ld\n", st.st_size);
        
        char fbuf[BUF_SIZE];
        ssize_t n;
        while ((n = read(fd, fbuf, sizeof(fbuf))) > 0) {
            if (safe_write_all(sock, fbuf, n) < 0) break;
        }
        close(fd);
        close(sock);
        
    } else if (strcmp(cmd, "WRITE") == 0) {
        // Lock for writing
        pthread_mutex_lock(&file_access_lock);
        
        char* mode = strtok_r(NULL, "|", &save);  // SYNC or ASYNC
        char* client_id = strtok_r(NULL, "|", &save);
        char* path = strtok_r(NULL, "|", &save);
        char* size_str = strtok_r(NULL, "|\r\n", &save);
        
        if (!mode || !client_id || !path || !size_str) {
            write(sock, "ERR|Missing write parameters\n", 29);
            close(sock);
            return;
        }
        
        long expected_size = atol(size_str);
        bool is_async = (strcmp(mode, "ASYNC") == 0);
        
        // Determine if we should do async based on size and mode
        bool do_async = is_async && (expected_size >= ASYNC_THRESHOLD);
        
        printf("[SS] WRITE request: mode=%s, size=%ld, will_async=%d\n", 
               mode, expected_size, do_async);
        
        // Calculate header length
        size_t header_len = strlen(cmd) + 1 + strlen(mode) + 1 + 
                           strlen(client_id) + 1 + strlen(path) + 1 + 
                           strlen(size_str) + 1;
        
        // Collect all data first
        char* full_data = malloc(expected_size);
        if (!full_data) {
            dprintf(sock, "ERR|Memory allocation failed\n");
            close(sock);
            return;
        }
        
        long total_read = 0;
        
        // Read initial data from same buffer
        if (r > header_len) {
            size_t initial_len = r - header_len;
            if (initial_len > expected_size) initial_len = expected_size;
            memcpy(full_data, buf + header_len, initial_len);
            total_read = initial_len;
        }
        
        // Read remaining data
        while (total_read < expected_size) {
            size_t to_read = expected_size - total_read;
            if (to_read > BUF_SIZE) to_read = BUF_SIZE;
            
            ssize_t n = read(sock, full_data + total_read, to_read);
            if (n <= 0) break;
            total_read += n;
        }
        
        if (total_read != expected_size) {
            dprintf(sock, "ERR|Incomplete data received\n");
            free(full_data);
            close(sock);
            return;
        }
        
        if (do_async) {
            // Async write - immediate ACK
            if (create_async_write_task(client_id, path, full_data, expected_size) == 0) {
                dprintf(sock, "OK|ASYNC|Accepted %ld bytes for async write\n", expected_size);
                printf("[SS] Accepted async write task for %s\n", path);
            } else {
                dprintf(sock, "ERR|Cannot create async task\n");
            }
            free(full_data); // Task made its own copy
        } else {
            // Sync write - traditional blocking
            if (ensure_parent_dirs(path) < 0) {
                dprintf(sock, "ERR|Cannot create parent directories\n");
                free(full_data);
                close(sock);
                return;
            }
            
            int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd < 0) {
                dprintf(sock, "ERR|Cannot open file: %s\n", strerror(errno));
                free(full_data);
                close(sock);
                return;
            }
            
            if (safe_write_all(fd, full_data, expected_size) < 0) {
                dprintf(sock, "ERR|Write failed\n");
                close(fd);
                free(full_data);
                close(sock);
                return;
            }
            
            close(fd);
            dprintf(sock, "OK|SYNC|Written %ld bytes\n", expected_size);
            printf("[SS] Completed sync write for %s\n", path);
            free(full_data);
        }
        
        // Unlock after writing
        pthread_mutex_unlock(&file_access_lock);
        
        close(sock);
        
    } else if (strcmp(cmd, "STAT") == 0) {
        char* path = strtok_r(NULL, "|\r\n", &save);
        if (!path) {
            write(sock, "ERR|Missing path\n", 17);
            close(sock);
            return;
        }
        
        struct stat st;
        if (stat(path, &st) < 0) {
            dprintf(sock, "ERR|stat failed: %s\n", strerror(errno));
            close(sock);
            return;
        }
        
        dprintf(sock, "OK|%ld|%o\n", st.st_size, st.st_mode & 0777);
        close(sock);
        
    } else if (strcmp(cmd, "STREAM") == 0) {
        char* path = strtok_r(NULL, "|\r\n", &save);
        if (!path) {
            write(sock, "ERR|Missing path\n", 17);
            close(sock);
            return;
        }
        
        int fd = open(path, O_RDONLY);
        if (fd < 0) {
            dprintf(sock, "ERR|Cannot open file: %s\n", strerror(errno));
            close(sock);
            return;
        }
        
        write(sock, "OK\n", 3);
        
        char fbuf[BUF_SIZE];
        ssize_t n;
        while ((n = read(fd, fbuf, sizeof(fbuf))) > 0) {
            if (safe_write_all(sock, fbuf, n) < 0) break;
        }
        close(fd);
        close(sock);
        
    } else {
        write(sock, "ERR|Unknown command\n", 20);
        close(sock);
    }
}

// ---------- Listener threads ----------
typedef struct {
    int listen_port;
} listener_arg_t;

static void* nm_listener_thread(void* arg) {
    int port = ((int)(intptr_t)arg);
    int srv = make_listener(port); if (srv < 0) return NULL;

    printf("[SS] Listening for NM commands on port %d\n", port);
    while (1) {
        struct sockaddr_in peer; socklen_t l = sizeof(peer);
        int c = accept(srv, (struct sockaddr*)&peer, &l);
        if (c < 0) continue;
        conn_info_t* ci = malloc(sizeof(conn_info_t));
        ci->conn = c; ci->peer = peer;
        pthread_t t; pthread_create(&t, NULL, (void*(*)(void*))handle_nm_command_connection, ci);
        pthread_detach(t);
    }
    close(srv);
    return NULL;
}

static void* client_listener_thread(void* arg) {
    int port = ((int)(intptr_t)arg);
    int srv = make_listener(port); if (srv < 0) return NULL;

    printf("[SS] Listening for clients on port %d\n", port);
    while (1) {
        struct sockaddr_in peer; socklen_t l = sizeof(peer);
        int c = accept(srv, (struct sockaddr*)&peer, &l);
        if (c < 0) continue;
        conn_info_t* ci = malloc(sizeof(conn_info_t));
        ci->conn = c; ci->peer = peer;
        pthread_t t; pthread_create(&t, NULL, (void*(*)(void*))handle_client_conn, ci);
        pthread_detach(t);
    }
    close(srv);
    return NULL;
}

// ---------- Async Write Handling ----------

// Notify NM about async write completion
static void notify_nm_write_completion(const char* client_id, const char* path, bool success) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return;
    
    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(g_nm_port);
    if (inet_pton(AF_INET, g_nm_ip, &addr.sin_addr) <= 0) {
        close(sock);
        return;
    }
    
    if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        close(sock);
        return;
    }
    
    // Send: NOTIFY|client_id|path|SUCCESS or NOTIFY|client_id|path|FAILED
    char msg[BUF_SIZE];
    snprintf(msg, sizeof(msg), "NOTIFY|%s|%s|%s|%s", 
             g_ss_name, client_id, path, success ? "SUCCESS" : "FAILED");
    write(sock, msg, strlen(msg));
    close(sock);
    
    printf("[SS] Notified NM about async write %s for %s\n", 
           success ? "completion" : "failure", path);
}

// Background worker that flushes async writes
static void* async_write_worker(void* arg) {
    AsyncWriteTask* task = (AsyncWriteTask*)arg;
    
    printf("[SS] Starting async write for %s (%zu bytes)\n", task->path, task->size);
    
    // Ensure parent dirs
    if (ensure_parent_dirs(task->path) < 0) {
        pthread_mutex_lock(&task->lock);
        task->failed = true;
        task->completed = true;
        pthread_mutex_unlock(&task->lock);
        notify_nm_write_completion(task->client_id, task->path, false);
        free(task->data);
        return NULL;
    }
    
    // Open file
    int fd = open(task->path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        pthread_mutex_lock(&task->lock);
        task->failed = true;
        task->completed = true;
        pthread_mutex_unlock(&task->lock);
        notify_nm_write_completion(task->client_id, task->path, false);
        free(task->data);
        return NULL;
    }
    
    // Write in chunks with simulated delay
    size_t remaining = task->size;
    size_t offset = 0;
    
    while (remaining > 0) {
        size_t chunk = (remaining > FLUSH_CHUNK_SIZE) ? FLUSH_CHUNK_SIZE : remaining;
        
        if (safe_write_all(fd, task->data + offset, chunk) < 0) {
            pthread_mutex_lock(&task->lock);
            task->failed = true;
            task->completed = true;
            pthread_mutex_unlock(&task->lock);
            close(fd);
            notify_nm_write_completion(task->client_id, task->path, false);
            free(task->data);
            return NULL;
        }
        
        offset += chunk;
        remaining -= chunk;
        
        pthread_mutex_lock(&task->lock);
        task->written = offset;
        pthread_mutex_unlock(&task->lock);
        
        // Simulate slow flush (remove in production)
        usleep(10000); // 10ms per chunk
        
        printf("[SS] Async write progress: %zu/%zu bytes (%.1f%%)\n", 
               offset, task->size, (offset * 100.0) / task->size);
    }
    
    close(fd);
    
    pthread_mutex_lock(&task->lock);
    task->completed = true;
    pthread_mutex_unlock(&task->lock);
    
    notify_nm_write_completion(task->client_id, task->path, true);
    printf("[SS] Async write completed for %s\n", task->path);
    
    free(task->data);
    return NULL;
}

// Create async write task
static int create_async_write_task(const char* client_id, const char* path, 
                                    const char* data, size_t size) {
    pthread_mutex_lock(&async_lock);
    
    if (async_task_count >= MAX_ASYNC_TASKS) {
        pthread_mutex_unlock(&async_lock);
        return -1;
    }
    
    AsyncWriteTask* task = &async_tasks[async_task_count++];
    strncpy(task->client_id, client_id, sizeof(task->client_id) - 1);
    strncpy(task->path, path, sizeof(task->path) - 1);
    task->data = malloc(size);
    if (!task->data) {
        async_task_count--;
        pthread_mutex_unlock(&async_lock);
        return -1;
    }
    
    memcpy(task->data, data, size);
    task->size = size;
    task->written = 0;
    task->completed = false;
    task->failed = false;
    pthread_mutex_init(&task->lock, NULL);
    
    pthread_mutex_unlock(&async_lock);
    
    // Start worker thread
    pthread_t worker;
    pthread_create(&worker, NULL, async_write_worker, task);
    pthread_detach(worker);
    
    return 0;
}

// ---------- Heartbeat ----------
static void* heartbeat_thread(void* arg) {
    (void)arg;
    
    while (1) {
        sleep(5); // Send heartbeat every 5 seconds
        
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock < 0) continue;
        
        struct sockaddr_in addr = {0};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(g_nm_port);
        inet_pton(AF_INET, g_nm_ip, &addr.sin_addr);
        
        if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
            close(sock);
            continue;
        }
        
        char msg[BUF_SIZE];
        snprintf(msg, sizeof(msg), "HEARTBEAT|%s", g_ss_name);
        write(sock, msg, strlen(msg));
        
        close(sock);
    }
    
    return NULL;
}

// ---------- Public init ----------
void init_storage_server(const char* ss_name, const char* nm_ip, int nm_port,
                         int port_nm, int port_client, char paths[][MAX_PATH_LEN], int path_count) {
    // Save global NM info for notifications
    strncpy(g_nm_ip, nm_ip, sizeof(g_nm_ip) - 1);
    g_nm_port = nm_port;
    strncpy(g_ss_name, ss_name, sizeof(g_ss_name) - 1);
    
    char ss_ip[64];
    get_local_ip(ss_ip, sizeof(ss_ip));
    printf("[SS] Starting '%s' on IP %s (NM-port:%d, Client-port:%d)\n", ss_name, ss_ip, port_nm, port_client);
    printf("[SS] Accessible paths:\n");
    for (int i=0;i<path_count;i++) printf("  - %s\n", paths[i]);

    // Start listeners
    pthread_t t_nm, t_client;
    pthread_create(&t_nm, NULL, nm_listener_thread, (void*)(intptr_t)port_nm);
    pthread_create(&t_client, NULL, client_listener_thread, (void*)(intptr_t)port_client);

    // Give listeners a second to bind (not necessary but helpful)
    sleep(1);

    // Register with NM (dynamic registration allowed anytime by calling again)
    register_with_nm(ss_name, ss_ip, port_nm, port_client, paths, path_count, nm_ip, nm_port);

    // Start heartbeat thread
    pthread_t hb_thread;
    pthread_create(&hb_thread, NULL, heartbeat_thread, NULL);
    pthread_detach(hb_thread);

    // Keep running (listeners are detached threads)
    printf("[SS] Initialization complete. Running...\n");
    while (1) sleep(60);
}
