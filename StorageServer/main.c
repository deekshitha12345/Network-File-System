// ss_main.c
#include "SS.h"

int main(int argc, char* argv[]) {
    if (argc < 7) {
        printf("Usage: %s <SS_NAME> <NM_IP> <NM_PORT> <PORT_NM> <PORT_CLIENT> <PATH1> [PATH2] ...\n", argv[0]);
        return 1;
    }
    const char* ss_name = argv[1];
    const char* nm_ip = argv[2];
    int nm_port = atoi(argv[3]);
    int port_nm = atoi(argv[4]);
    int port_client = atoi(argv[5]);
    int path_count = argc - 6;
    char paths[MAX_PATHS][MAX_PATH_LEN];
    if (path_count > MAX_PATHS) path_count = MAX_PATHS;
    for (int i=0;i<path_count;i++) strncpy(paths[i], argv[i+6], MAX_PATH_LEN-1);

    init_storage_server(ss_name, nm_ip, nm_port, port_nm, port_client, paths, path_count);
    return 0;
}
