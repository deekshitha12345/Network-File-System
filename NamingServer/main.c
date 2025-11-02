#include "NS.h"
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

int main(int argc, char* argv[]) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        return 1;
    }
    int port = atoi(argv[1]);
    start_naming_server(port);
    printf("[NM] Running. Press Ctrl+C to quit.\n");
    while (1) sleep(60);
    return 0;
}