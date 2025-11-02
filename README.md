# Network File System (NFS) Implementation

A distributed Network File System in C with multiple clients, storage servers, replication, async writes, and fault tolerance.

## Features

- Multiple Storage Servers & Concurrent Clients
- File Operations: CREATE, DELETE, READ, WRITE, COPY, STAT
- Async/Sync Writes with `--sync` flag
- Data Replication (2 backup copies)
- Automatic Failover & SS Recovery
- Audio Streaming Support
- Comprehensive Logging with IP/Port tracking

## Quick Start

### 1. Compile
```bash
make
```

Or manually:
```bash
gcc -Wall -o naming_server NamingServer/NS.c NamingServer/main.c -lpthread
gcc -Wall -o storage_server StorageServer/SS.c StorageServer/main.c -lpthread
gcc -Wall -o client Client/client.c -lpthread
```

### 2. Setup
```bash
mkdir -p /tmp/ss1_data /tmp/ss2_data /tmp/ss3_data
```

### 3. Run

**Terminal 1 - Naming Server:**
```bash
./naming_server 5000
```

**Terminal 2-4 - Storage Servers:**
```bash
./storage_server SS1 127.0.0.1 5000 6001 7001 /tmp/ss1_data
./storage_server SS2 127.0.0.1 5000 6002 7002 /tmp/ss2_data
./storage_server SS3 127.0.0.1 5000 6003 7003 /tmp/ss3_data
```

**Terminal 5 - Client:**
```bash
./client 127.0.0.1 5000
```

## Usage

### Interactive Mode
```bash
./client 127.0.0.1 5000

NFS> create /tmp/ss1_data/test.txt FILE
NFS> write /tmp/ss1_data/test.txt myfile.txt
NFS> read /tmp/ss1_data/test.txt
NFS> stat /tmp/ss1_data/test.txt
NFS> list
NFS> exit
```

### Command Line Mode
```bash
# Create file
./client 127.0.0.1 5000 create /tmp/ss1_data/test.txt FILE

# Write async (default for files > 100KB)
./client 127.0.0.1 5000 write /tmp/ss1_data/test.txt myfile.txt

# Write sync (force synchronous)
./client 127.0.0.1 5000 write --sync /tmp/ss1_data/test.txt myfile.txt

# Read file
./client 127.0.0.1 5000 read /tmp/ss1_data/test.txt

# Get info
./client 127.0.0.1 5000 stat /tmp/ss1_data/test.txt

# List all paths
./client 127.0.0.1 5000 list

# Copy
./client 127.0.0.1 5000 copy /tmp/ss1_data/test.txt /tmp/ss2_data/backup.txt

# Delete
./client 127.0.0.1 5000 delete /tmp/ss1_data/test.txt

# Stream audio
./client 127.0.0.1 5000 stream /tmp/ss1_data/song.mp3 | mpv -
```

## Commands

| Command | Description |
|---------|-------------|
| `read <path>` | Read file contents |
| `write [--sync] <path> <local_file>` | Write file (async/sync) |
| `stat <path>` | Get file/directory info |
| `stream <path>` | Stream file to stdout |
| `create <path> <FILE\|DIR>` | Create file or directory |
| `delete <path>` | Delete file or directory |
| `copy <source> <dest>` | Copy file/directory |
| `list` | List all accessible paths |

## Testing Failover

```bash
# Create and write a file
./client 127.0.0.1 5000 create /tmp/ss1_data/test.txt FILE
./client 127.0.0.1 5000 write /tmp/ss1_data/test.txt data.txt

# Kill SS1 (Ctrl+C in Terminal 2)

# Read still works (from replica)
./client 127.0.0.1 5000 read /tmp/ss1_data/test.txt

# Restart SS1 (automatic recovery)
./storage_server SS1 127.0.0.1 5000 6001 7001 /tmp/ss1_data
```

## Architecture

```
Clients (multiple)
    ↓ (port 5000)
Naming Server
    ├─ Path Resolution (Trie + LRU Cache)
    ├─ Replication Manager
    └─ Heartbeat Monitor
    ↓ (ports 6001-6003, 7001-7003)
Storage Servers (SS1, SS2, SS3)
    └─ Primary + 2 Replicas
```

## Configuration

Edit in source files:

```c
// StorageServer/SS.h
#define ASYNC_THRESHOLD (100 * 1024)  // 100KB
#define FLUSH_CHUNK_SIZE (64 * 1024)   // 64KB

// NamingServer/NS.h
#define HEARTBEAT_INTERVAL 5           // seconds
#define HEARTBEAT_TIMEOUT 15           // seconds
#define NUM_REPLICAS 2
```

## Logs

View naming server logs:
```bash
cat nfs_naming_server.log
tail -f nfs_naming_server.log  # Real-time
```

## Error Codes

- `ERR|File not found` - File doesn't exist
- `ERR|File already exists` - CREATE on existing file
- `ERR|No storage server available` - No SS for path
- `ERR|Storage server failed, trying replica` - Failover active
- `ERR|Storage server is recovering` - SS in recovery mode

## Troubleshooting

**Address already in use:**
```bash
pkill -f naming_server
pkill -f storage_server
```

**Cannot connect:**
```bash
# Ensure naming server started first
ps aux | grep naming_server
```

## Shutdown

Press Ctrl+C in each terminal (reverse order: clients → SS → NM)

Or force kill:
```bash
pkill -f naming_server
pkill -f storage_server
```

---

**Storage Server Args:** `./storage_server <name> <nm_ip> <nm_port> <ss_nm_port> <ss_client_port> <path1> [path2...]`

**Client Args:** `./client <nm_ip> <nm_port> [command] [args...]`