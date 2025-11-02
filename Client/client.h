#ifndef CLIENT_H
#define CLIENT_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <stdbool.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <errno.h>

#define BUF_SIZE 8192
#define MAX_PATH_LEN 512

// Connect to a server
int connect_to(const char* ip, int port);

// Send request to NM and get SS info
bool resolve_path_via_nm(const char* nm_ip, int nm_port, const char* operation, 
                         const char* path, char* ss_ip, int* ss_port);

// Client operations
void client_read(const char* nm_ip, int nm_port, const char* path);
void client_write(const char* nm_ip, int nm_port, const char* path, const char* local_file, bool sync_mode);
void client_stat(const char* nm_ip, int nm_port, const char* path);
void client_stream(const char* nm_ip, int nm_port, const char* path);
void client_create(const char* nm_ip, int nm_port, const char* path, const char* type);
void client_delete(const char* nm_ip, int nm_port, const char* path);
void client_copy(const char* nm_ip, int nm_port, const char* source, const char* dest);
void client_list(const char* nm_ip, int nm_port);

#endif