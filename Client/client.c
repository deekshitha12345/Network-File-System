#include "client.h"
#include <time.h>

/* Utility: trim newlines */
static void trimnl(char* s) {
    char* p = strchr(s, '\n'); if (p) *p = 0;
    p = strchr(s, '\r'); if (p) *p = 0;
}

/* Connect to a server */
int connect_to(const char* ip, int port) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket");
        return -1;
    }
    
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    
    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0) {
        perror("inet_pton");
        close(sock);
        return -1;
    }
    
    if (connect(sock, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(sock);
        return -1;
    }
    
    return sock;
}

/* Send request to NM and get SS info */
bool resolve_path_via_nm(const char* nm_ip, int nm_port, const char* operation, 
                         const char* path, char* ss_ip, int* ss_port) {
    int nm = connect_to(nm_ip, nm_port);
    if (nm < 0) return false;
    
    // Send: REQ|operation|path
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "REQ|%s|%s", operation, path);
    
    if (write(nm, req, strlen(req)) < 0) {
        perror("write to NM");
        close(nm);
        return false;
    }
    
    // Read response
    char resp[BUF_SIZE];
    ssize_t r = read(nm, resp, sizeof(resp)-1);
    if (r <= 0) {
        fprintf(stderr, "[Client] No response from NM\n");
        close(nm);
        return false;
    }
    resp[r] = 0;
    trimnl(resp);
    close(nm);
    
    // Parse: OK|ip|port or ERR|message
    if (strncmp(resp, "OK|", 3) != 0) {
        fprintf(stderr, "[Client] NM error: %s\n", resp);
        return false;
    }
    
    char* save = NULL;
    strtok_r(resp, "|", &save); // OK
    char* ip = strtok_r(NULL, "|", &save);
    char* port_s = strtok_r(NULL, "|\r\n", &save);
    
    if (!ip || !port_s) {
        fprintf(stderr, "[Client] Invalid NM response format\n");
        return false;
    }
    
    strcpy(ss_ip, ip);
    *ss_port = atoi(port_s);
    return true;
}

/* READ operation */
void client_read(const char* nm_ip, int nm_port, const char* path) {
    char ss_ip[64];
    int ss_port;
    
    printf("[Client] Requesting READ for %s\n", path);
    
    if (!resolve_path_via_nm(nm_ip, nm_port, "READ", path, ss_ip, &ss_port)) {
        fprintf(stderr, "[Client] Failed to resolve path\n");
        return;
    }
    
    printf("[Client] NM returned SS: %s:%d\n", ss_ip, ss_port);
    
    int ss = connect_to(ss_ip, ss_port);
    if (ss < 0) return;
    
    // Send READ request
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "READ|%s", path);
    write(ss, req, strlen(req));
    
    // Read response header
    char header[256];
    ssize_t r = read(ss, header, sizeof(header)-1);
    if (r <= 0) {
        fprintf(stderr, "[Client] No response from SS\n");
        close(ss);
        return;
    }
    header[r] = 0;
    
    if (strncmp(header, "OK", 2) != 0) {
        fprintf(stderr, "[Client] SS error: %s\n", header);
        close(ss);
        return;
    }
    
    // Read file size
    char* saveptr;
    strtok_r(header, "\n", &saveptr);
    char* size_str = strtok_r(NULL, "\n", &saveptr);
    long file_size = size_str ? atol(size_str) : 0;
    
    printf("[Client] File size: %ld bytes\n", file_size);
    printf("[Client] Content:\n");
    printf("─────────────────────────────────────\n");
    
    // Read and display content
    char buf[BUF_SIZE];
    while ((r = read(ss, buf, sizeof(buf))) > 0) {
        fwrite(buf, 1, r, stdout);
    }
    
    printf("\n─────────────────────────────────────\n");
    close(ss);
}

/* WRITE operation with SYNC/ASYNC support */
void client_write(const char* nm_ip, int nm_port, const char* path, const char* local_file, bool sync_mode) {
    char ss_ip[64];
    int ss_port;
    
    printf("[Client] Requesting %s WRITE for %s\n", sync_mode ? "SYNC" : "ASYNC", path);
    
    if (!resolve_path_via_nm(nm_ip, nm_port, "WRITE", path, ss_ip, &ss_port)) {
        fprintf(stderr, "[Client] Failed to resolve path\n");
        return;
    }
    
    printf("[Client] NM returned SS: %s:%d\n", ss_ip, ss_port);
    
    // Open local file
    FILE* fp = fopen(local_file, "rb");
    if (!fp) {
        perror("fopen");
        return;
    }
    
    fseek(fp, 0, SEEK_END);
    long size = ftell(fp);
    fseek(fp, 0, SEEK_SET);
    
    printf("[Client] Local file size: %ld bytes\n", size);
    
    // Generate client ID (use PID + timestamp for uniqueness)
    char client_id[64];
    snprintf(client_id, sizeof(client_id), "client_%d_%ld", getpid(), (long)time(NULL));
    
    int ss = connect_to(ss_ip, ss_port);
    if (ss < 0) {
        fclose(fp);
        return;
    }
    
    // Send WRITE header: WRITE|SYNC/ASYNC|client_id|path|size\n
    char header[BUF_SIZE];
    int n = snprintf(header, sizeof(header), "WRITE|%s|%s|%s|%ld\n", 
                     sync_mode ? "SYNC" : "ASYNC", client_id, path, size);
    
    if (write(ss, header, n) < 0) {
        perror("write header");
        fclose(fp);
        close(ss);
        return;
    }
    
    printf("[Client] Sent header, sending file data...\n");
    
    // Send file data
    char buf[BUF_SIZE];
    size_t bytes_sent = 0;
    size_t k;
    
    while ((k = fread(buf, 1, sizeof(buf), fp)) > 0) {
        ssize_t written = write(ss, buf, k);
        if (written < 0) {
            perror("write to SS");
            break;
        }
        bytes_sent += written;
        
        if (size > 1024 && bytes_sent % 8192 == 0) {
            printf("\r[Client] Progress: %zu/%ld bytes (%.1f%%)", 
                   bytes_sent, size, (bytes_sent * 100.0) / size);
            fflush(stdout);
        }
    }
    
    if (size > 1024) printf("\n");
    fclose(fp);
    
    printf("[Client] Sent %zu bytes, waiting for acknowledgment...\n", bytes_sent);
    
    // Set read timeout
    struct timeval tv;
    tv.tv_sec = 5;
    tv.tv_usec = 0;
    setsockopt(ss, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    
    // Read response from SS
    char resp[256];
    ssize_t r = read(ss, resp, sizeof(resp)-1);
    if (r > 0) {
        resp[r] = 0;
        trimnl(resp);
        printf("[Client] SS response: %s\n", resp);
        
        if (strstr(resp, "ASYNC")) {
            printf("[Client] Write accepted for async processing\n");
            printf("[Client] You will be notified upon completion\n");
            printf("[Client] Client ID: %s\n", client_id);
        }
    } else if (r == 0) {
        printf("[Client] SS closed connection\n");
    } else {
        perror("[Client] read acknowledgment");
    }
    
    close(ss);
}

/* STAT operation */
void client_stat(const char* nm_ip, int nm_port, const char* path) {
    char ss_ip[64];
    int ss_port;
    
    printf("[Client] Requesting STAT for %s\n", path);
    
    if (!resolve_path_via_nm(nm_ip, nm_port, "STAT", path, ss_ip, &ss_port)) {
        fprintf(stderr, "[Client] Failed to resolve path\n");
        return;
    }
    
    printf("[Client] NM returned SS: %s:%d\n", ss_ip, ss_port);
    
    int ss = connect_to(ss_ip, ss_port);
    if (ss < 0) return;
    
    // Send STAT request
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "STAT|%s", path);
    write(ss, req, strlen(req));
    
    // Read response
    char resp[BUF_SIZE];
    ssize_t r = read(ss, resp, sizeof(resp)-1);
    if (r > 0) {
        resp[r] = 0;
        trimnl(resp);
        
        if (strncmp(resp, "OK|", 3) == 0) {
            char* save = NULL;
            strtok_r(resp, "|", &save); // OK
            char* size = strtok_r(NULL, "|", &save);
            char* perms = strtok_r(NULL, "|", &save);
            
            printf("[Client] File info:\n");
            printf("  Size: %s bytes\n", size ? size : "unknown");
            printf("  Permissions: %s\n", perms ? perms : "unknown");
        } else {
            printf("[Client] SS response: %s\n", resp);
        }
    }
    
    close(ss);
}

/* STREAM operation */
void client_stream(const char* nm_ip, int nm_port, const char* path) {
    char ss_ip[64];
    int ss_port;
    
    printf("[Client] Requesting STREAM for %s\n", path);
    
    if (!resolve_path_via_nm(nm_ip, nm_port, "STREAM", path, ss_ip, &ss_port)) {
        fprintf(stderr, "[Client] Failed to resolve path\n");
        return;
    }
    
    printf("[Client] NM returned SS: %s:%d\n", ss_ip, ss_port);
    
    int ss = connect_to(ss_ip, ss_port);
    if (ss < 0) return;
    
    // Send STREAM request
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "STREAM|%s", path);
    write(ss, req, strlen(req));
    
    // Read response header
    char header[256];
    ssize_t r = read(ss, header, sizeof(header)-1);
    if (r <= 0) {
        fprintf(stderr, "[Client] No response from SS\n");
        close(ss);
        return;
    }
    header[r] = 0;
    
    if (strncmp(header, "OK", 2) != 0) {
        fprintf(stderr, "[Client] SS error: %s\n", header);
        close(ss);
        return;
    }
    
    printf("[Client] Streaming audio... (pipe to music player)\n");
    printf("[Client] Example: ./client %s %d stream %s | mpv -\n", nm_ip, nm_port, path);
    
    // Stream data to stdout (can be piped to music player)
    char buf[BUF_SIZE];
    while ((r = read(ss, buf, sizeof(buf))) > 0) {
        fwrite(buf, 1, r, stdout);
    }
    
    close(ss);
}

/* CREATE operation */
void client_create(const char* nm_ip, int nm_port, const char* path, const char* type) {
    int nm = connect_to(nm_ip, nm_port);
    if (nm < 0) return;
    
    printf("[Client] Requesting CREATE %s for %s\n", type, path);
    
    // Send: CREATE|type|path
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "CREATE|%s|%s", type, path);
    
    if (write(nm, req, strlen(req)) < 0) {
        perror("write to NM");
        close(nm);
        return;
    }
    
    // Read response
    char resp[BUF_SIZE];
    ssize_t r = read(nm, resp, sizeof(resp)-1);
    if (r > 0) {
        resp[r] = 0;
        trimnl(resp);
        printf("[Client] NM response: %s\n", resp);
    }
    
    close(nm);
}

/* DELETE operation */
void client_delete(const char* nm_ip, int nm_port, const char* path) {
    int nm = connect_to(nm_ip, nm_port);
    if (nm < 0) return;
    
    printf("[Client] Requesting DELETE for %s\n", path);
    
    // Send: DELETE|path
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "DELETE|%s", path);
    
    if (write(nm, req, strlen(req)) < 0) {
        perror("write to NM");
        close(nm);
        return;
    }
    
    // Read response
    char resp[BUF_SIZE];
    ssize_t r = read(nm, resp, sizeof(resp)-1);
    if (r > 0) {
        resp[r] = 0;
        trimnl(resp);
        printf("[Client] NM response: %s\n", resp);
    }
    
    close(nm);
}

/* COPY operation */
void client_copy(const char* nm_ip, int nm_port, const char* source, const char* dest) {
    int nm = connect_to(nm_ip, nm_port);
    if (nm < 0) return;
    
    printf("[Client] Requesting COPY from %s to %s\n", source, dest);
    
    // Send: COPY|source|dest
    char req[BUF_SIZE];
    snprintf(req, sizeof(req), "COPY|%s|%s", source, dest);
    
    if (write(nm, req, strlen(req)) < 0) {
        perror("write to NM");
        close(nm);
        return;
    }
    
    // Read response
    char resp[BUF_SIZE];
    ssize_t r = read(nm, resp, sizeof(resp)-1);
    if (r > 0) {
        resp[r] = 0;
        trimnl(resp);
        printf("[Client] NM response: %s\n", resp);
    }
    
    close(nm);
}

/* LIST operation */
void client_list(const char* nm_ip, int nm_port) {
    int nm = connect_to(nm_ip, nm_port);
    if (nm < 0) return;
    
    printf("[Client] Requesting LIST of accessible paths\n");
    
    // Send: LIST
    const char* req = "LIST";
    if (write(nm, req, strlen(req)) < 0) {
        perror("write to NM");
        close(nm);
        return;
    }
    
    // Read response
    printf("\n[Client] Accessible paths:\n");
    printf("═════════════════════════════════════\n");
    
    char buf[BUF_SIZE];
    ssize_t r;
    while ((r = read(nm, buf, sizeof(buf))) > 0) {
        fwrite(buf, 1, r, stdout);
    }
    
    printf("═════════════════════════════════════\n");
    close(nm);
}

/* Main function with interactive menu */
int main(int argc, char* argv[]) {
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <NM_IP> <NM_PORT> [command] [args...]\n", argv[0]);
        fprintf(stderr, "\nCommands:\n");
        fprintf(stderr, "  read <path>\n");
        fprintf(stderr, "  write <path> <local_file>\n");
        fprintf(stderr, "  stat <path>\n");
        fprintf(stderr, "  stream <path>  (pipe to: | mpv -)\n");
        fprintf(stderr, "  create <path> <FILE|DIR>\n");
        fprintf(stderr, "  delete <path>\n");
        fprintf(stderr, "  copy <source> <dest>\n");
        fprintf(stderr, "  list\n");
        fprintf(stderr, "\nOr run without command for interactive mode\n");
        return 1;
    }
    
    const char* nm_ip = argv[1];
    int nm_port = atoi(argv[2]);
    
    // Command-line mode
    if (argc >= 4) {
        const char* cmd = argv[3];
        
        if (strcmp(cmd, "read") == 0 && argc >= 5) {
            client_read(nm_ip, nm_port, argv[4]);
        } else if (strcmp(cmd, "write") == 0 && argc >= 6) {
            bool sync = false;
            int path_idx = 4;
            int file_idx = 5;
            
            // Check for --sync flag
            if (argc >= 7 && strcmp(argv[4], "--sync") == 0) {
                sync = true;
                path_idx = 5;
                file_idx = 6;
            }
            
            client_write(nm_ip, nm_port, argv[path_idx], argv[file_idx], sync);
        } else if (strcmp(cmd, "stat") == 0 && argc >= 5) {
            client_stat(nm_ip, nm_port, argv[4]);
        } else if (strcmp(cmd, "stream") == 0 && argc >= 5) {
            client_stream(nm_ip, nm_port, argv[4]);
        } else if (strcmp(cmd, "create") == 0 && argc >= 6) {
            client_create(nm_ip, nm_port, argv[4], argv[5]);
        } else if (strcmp(cmd, "delete") == 0 && argc >= 5) {
            client_delete(nm_ip, nm_port, argv[4]);
        } else if (strcmp(cmd, "copy") == 0 && argc >= 6) {
            client_copy(nm_ip, nm_port, argv[4], argv[5]);
        } else if (strcmp(cmd, "list") == 0) {
            client_list(nm_ip, nm_port);
        } else {
            fprintf(stderr, "Unknown command or missing arguments\n");
            return 1;
        }
        return 0;
    }
    
    // Interactive mode
    printf("=== NFS Client ===\n");
    printf("Connected to NM at %s:%d\n\n", nm_ip, nm_port);
    
    char line[BUF_SIZE];
    while (1) {
        printf("\nCommands: read, write, stat, stream, create, delete, copy, list, quit\n");
        printf("> ");
        fflush(stdout);
        
        if (!fgets(line, sizeof(line), stdin)) break;
        trimnl(line);
        
        if (strlen(line) == 0) continue;
        
        char* cmd = strtok(line, " ");
        if (!cmd) continue;
        
        if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
            break;
        } else if (strcmp(cmd, "read") == 0) {
            char* path = strtok(NULL, " ");
            if (path) client_read(nm_ip, nm_port, path);
            else printf("Usage: read <path>\n");
        } else if (strcmp(cmd, "write") == 0) {
            char* flag_or_path = strtok(NULL, " ");
            char* path = NULL;
            char* file = NULL;
            bool sync = false;
            
            if (flag_or_path && strcmp(flag_or_path, "--sync") == 0) {
                sync = true;
                path = strtok(NULL, " ");
                file = strtok(NULL, " ");
            } else {
                path = flag_or_path;
                file = strtok(NULL, " ");
            }
            
            if (path && file) client_write(nm_ip, nm_port, path, file, sync);
            else printf("Usage: write [--sync] <path> <local_file>\n");
        } else if (strcmp(cmd, "stat") == 0) {
            char* path = strtok(NULL, " ");
            if (path) client_stat(nm_ip, nm_port, path);
            else printf("Usage: stat <path>\n");
        } else if (strcmp(cmd, "stream") == 0) {
            char* path = strtok(NULL, " ");
            if (path) {
                printf("Note: For music, run: ./client %s %d stream %s | mpv -\n", nm_ip, nm_port, path);
                client_stream(nm_ip, nm_port, path);
            } else printf("Usage: stream <path>\n");
        } else if (strcmp(cmd, "create") == 0) {
            char* path = strtok(NULL, " ");
            char* type = strtok(NULL, " ");
            if (path && type) client_create(nm_ip, nm_port, path, type);
            else printf("Usage: create <path> <FILE|DIR>\n");
        } else if (strcmp(cmd, "delete") == 0) {
            char* path = strtok(NULL, " ");
            if (path) client_delete(nm_ip, nm_port, path);
            else printf("Usage: delete <path>\n");
        } else if (strcmp(cmd, "copy") == 0) {
            char* src = strtok(NULL, " ");
            char* dst = strtok(NULL, " ");
            if (src && dst) client_copy(nm_ip, nm_port, src, dst);
            else printf("Usage: copy <source> <dest>\n");
        } else if (strcmp(cmd, "list") == 0) {
            client_list(nm_ip, nm_port);
        } else {
            printf("Unknown command: %s\n", cmd);
        }
    }
    
    printf("\nGoodbye!\n");
    return 0;
}