CC = gcc
CFLAGS = -lpthread

all: naming_server storage_server client

naming_server: NamingServer/NS.c NamingServer/main.c
    $(CC) -o naming_server NamingServer/NS.c NamingServer/main.c $(CFLAGS)

storage_server: StorageServer/SS.c StorageServer/main.c
    $(CC) -o storage_server StorageServer/SS.c StorageServer/main.c $(CFLAGS)

client: Client/client.c
    $(CC) -o client Client/client.c $(CFLAGS)

clean:
    rm -f naming_server storage_server client
