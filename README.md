# Raft-KV: Distributed Key-Value Store

A distributed key-value store implementing the Raft consensus algorithm in Go. Built following the [Raft paper](https://raft.github.io/raft.pdf) ("In Search of an Understandable Consensus Algorithm" by Ongaro and Ousterhout).

## Features

- **Raft Consensus**: Leader election, log replication, and safety guarantees
- **Persistent Storage**: Write-Ahead Log (WAL) for durability
- **Simple API**: HTTP interface for key-value operations
- **Fault Tolerant**: Handles network partitions and node failures gracefully
- **Observable**: Metrics and status endpoints

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Client Request                           │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                      HTTP API Layer                             │
│                    (internal/api)                               │
│  - PUT /kv/{key}  - GET /kv/{key}  - DELETE /kv/{key}          │
│  - GET /status    - GET /metrics                                │
└─────────────────────────┬───────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────┐
│                    Raft Consensus Layer                         │
│                    (internal/raft)                              │
│  - Leader Election  - Log Replication  - Commit Index           │
└─────────────┬───────────────────────────────────┬───────────────┘
              │                                   │
              ▼                                   ▼
┌──────────────────────────┐       ┌──────────────────────────────┐
│    Transport Layer       │       │     Persistence Layer        │
│  (internal/transport)    │       │     (internal/wal)           │
│  - HTTP/JSON RPC         │       │  - Write-Ahead Log           │
│  - Peer communication    │       │  - Snapshots                 │
└──────────────────────────┘       └──────────────────────────────┘
              │
              ▼
┌─────────────────────────────────────────────────────────────────┐
│                    State Machine                                │
│                  (internal/store)                               │
│  - In-memory KV store  - Snapshot/Restore                       │
└─────────────────────────────────────────────────────────────────┘
```

## Raft Implementation Details

### States

Each node can be in one of three states:
- **Follower**: Passive, responds to RPCs from leader and candidates
- **Candidate**: Actively seeking election
- **Leader**: Handles all client requests, replicates logs to followers

### Leader Election

1. Followers start election timeout (randomized 150-300ms)
2. On timeout, follower becomes candidate, increments term, votes for self
3. Candidate requests votes from all peers via `RequestVote` RPC
4. Node grants vote if:
   - Candidate's term ≥ current term
   - Haven't voted for another candidate in this term
   - Candidate's log is at least as up-to-date
5. Candidate becomes leader after receiving majority votes

### Log Replication

1. Leader receives client command
2. Appends entry to local log
3. Sends `AppendEntries` RPC to all followers
4. Waits for majority acknowledgment
5. Commits entry (applies to state machine)
6. Responds to client

### Safety Guarantees

Per the Raft paper:
- **Election Safety**: At most one leader per term
- **Leader Append-Only**: Leader never overwrites or deletes log entries
- **Log Matching**: If two logs contain an entry with same index and term, they're identical
- **Leader Completeness**: If an entry is committed, it appears in all future leaders' logs
- **State Machine Safety**: If a server applies a log entry at index, no other server applies a different entry at that index

## Getting Started

### Prerequisites

- Go 1.22+
- Docker and Docker Compose (for cluster deployment)

### Build

```bash
go build -o raft-kv ./cmd/raft-kv
```

### Run Locally (3-node cluster)

Terminal 1:
```bash
./raft-kv --id=node1 --raft-addr=127.0.0.1:7001 --api-addr=127.0.0.1:8001 \
  --peers=node2=127.0.0.1:7002,node3=127.0.0.1:7003 --data-dir=./data
```

Terminal 2:
```bash
./raft-kv --id=node2 --raft-addr=127.0.0.1:7002 --api-addr=127.0.0.1:8002 \
  --peers=node1=127.0.0.1:7001,node3=127.0.0.1:7003 --data-dir=./data
```

Terminal 3:
```bash
./raft-kv --id=node3 --raft-addr=127.0.0.1:7003 --api-addr=127.0.0.1:8003 \
  --peers=node1=127.0.0.1:7001,node2=127.0.0.1:7002 --data-dir=./data
```

### Run with Docker Compose

```bash
docker compose up --build
```

This starts a 3-node cluster:
- Node 1: API at `localhost:8001`, Raft at `localhost:7001`
- Node 2: API at `localhost:8002`, Raft at `localhost:7002`
- Node 3: API at `localhost:8003`, Raft at `localhost:7003`

## API Reference

### Key-Value Operations

**Put a value:**
```bash
curl -X PUT http://localhost:8001/kv/mykey \
  -H "Content-Type: application/json" \
  -d '{"value": "myvalue"}'
```

**Get a value:**
```bash
curl http://localhost:8001/kv/mykey
```

**Delete a key:**
```bash
curl -X DELETE http://localhost:8001/kv/mykey
```

**List all keys:**
```bash
curl http://localhost:8001/kv/
```

### Cluster Status

**Check node status:**
```bash
curl http://localhost:8001/status
```

Response:
```json
{
  "term": 3,
  "is_leader": true,
  "leader": "node1",
  "store_size": 5
}
```

**Get metrics:**
```bash
curl http://localhost:8001/metrics
```

Response:
```json
{
  "elections_started": 1,
  "elections_won": 1,
  "append_entries_sent": 150,
  "log_entries_applied": 10
}
```

## Configuration

| Flag | Description | Default |
|------|-------------|---------|
| `--id` | Unique node identifier | (required) |
| `--raft-addr` | Address for Raft RPC | `127.0.0.1:7000` |
| `--api-addr` | Address for client API | `127.0.0.1:8000` |
| `--data-dir` | Directory for persistent data | `./data` |
| `--peers` | Comma-separated peer list (`id=addr`) | (empty) |
| `--log-level` | Log level (debug/info/warn/error) | `info` |

## Testing

Run all tests:
```bash
go test ./...
```

Run with verbose output:
```bash
go test -v ./...
```

Run specific tests:
```bash
go test -v ./internal/raft -run TestLeaderElection
go test -v ./internal/raft -run TestNetworkPartition
```

Run benchmarks:
```bash
go test -bench=. ./...
```

## Project Structure

```
raft-kv/
├── cmd/
│   └── raft-kv/          # Main entry point
│       └── main.go
├── internal/
│   ├── raft/             # Raft consensus implementation
│   │   ├── raft.go       # Core Raft logic
│   │   ├── types.go      # Data structures
│   │   └── raft_test.go  # Consensus tests
│   ├── wal/              # Write-Ahead Log
│   │   ├── wal.go
│   │   └── wal_test.go
│   ├── store/            # KV state machine
│   │   ├── store.go
│   │   └── store_test.go
│   ├── transport/        # RPC layer
│   │   └── transport.go
│   ├── api/              # HTTP API
│   │   └── api.go
│   └── cluster/          # Cluster management
│       └── cluster.go
├── pkg/
│   └── proto/            # Protocol definitions
│       └── raft.proto
├── Dockerfile
├── docker-compose.yml
├── go.mod
└── README.md
```

## Handling Failures

### Leader Failure

When the leader fails, the remaining nodes detect the absence of heartbeats:
1. Election timeout expires on followers
2. One or more nodes become candidates
3. A new leader is elected (requires majority)
4. Cluster continues operating

Test:
```bash
# With docker compose running, kill the leader
docker stop raft-node1

# Check other nodes elected new leader
curl http://localhost:8002/status
```

### Network Partition

When a network partition occurs:
1. Minority partition: Cannot elect leader, reads-only operations
2. Majority partition: Elects new leader, continues operating

When partition heals:
1. Nodes with stale terms discover new term
2. Stale leaders step down
3. Logs are reconciled (leader's log wins)

### Node Restart

When a node restarts:
1. WAL is replayed to restore state
2. Node starts as follower
3. Leader sends missing log entries via `AppendEntries`
4. Node catches up and rejoins cluster

## Limitations & Future Work

Current limitations:
- Single-segment WAL (could use segmented logs for efficiency)
- No log compaction/snapshotting (log grows unbounded)
- No membership changes via Raft (requires restart)
- No linearizable reads (currently allows stale reads)

Future improvements:
- [ ] Log compaction and snapshots
- [ ] Joint consensus for membership changes
- [ ] Read index / lease-based reads
- [ ] gRPC transport option
- [ ] Prometheus metrics
- [ ] Admin UI

## References

- [Raft Paper](https://raft.github.io/raft.pdf) - The original Raft paper
- [Raft Visualization](https://raft.github.io/) - Interactive Raft visualization
- [Students' Guide to Raft](https://thesquareplanet.com/blog/students-guide-to-raft/) - Implementation tips
- [etcd/raft](https://github.com/etcd-io/raft) - Production Raft implementation

## License

MIT License
