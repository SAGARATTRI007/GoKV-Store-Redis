# gokv

A lightweight, standard-library-only distributed key-value store written in Go with:

- Thread-safe in-memory storage (`internal/store`)
- Lazy and active TTL expiration (`internal/ttl`)
- Write-Ahead Log (WAL) & atomic JSON snapshots (`internal/persistence`)
- Text-based TCP protocol parser and server (`internal/protocol`, `internal/server`)
- Lightweight HTTP/JSON Raft consensus core & FSM (`internal/raft`)
- Server and interactive/one-shot CLI client (`cmd/server`, `cmd/client`)
- Docker and 3-node Docker Compose deployment (`deployments/`)

## Project Structure

```text
gokv/
├── cmd/
│   ├── server/main.go        # Server entrypoint
│   └── client/main.go        # CLI client (one-shot & REPL)
├── internal/
│   ├── server/tcp.go         # TCP listener and command dispatcher
│   ├── protocol/parser.go    # Line-based command parser & response formatters
│   ├── store/store.go        # Thread-safe KV map with per-key TTL
│   ├── persistence/
│   │   ├── wal.go            # Append-only JSON-lines Write-Ahead Log
│   │   └── snapshot.go       # Atomic JSON snapshot writer/loader
│   ├── ttl/expiry.go         # Background expiry sweeper
│   └── raft/
│       ├── node.go           # Leader election, heartbeats & HTTP/JSON RPC
│       └── fsm.go            # State machine applying replicated commands
├── config/
│   ├── config.go             # Config struct and JSON loader
│   └── config.json           # Example server config
├── deployments/
│   ├── Dockerfile            # Multi-stage static Go build
│   └── docker-compose.yml    # 3-node local cluster
├── tests/kv_test.go          # Unit & end-to-end TCP tests
├── go.mod
└── README.md
```

## Quick Start

### Run Locally (Go 1.22+)

Start a single-node server:

```bash
go run ./cmd/server -addr :6379 -data-dir ./data
```

In another terminal, use the client in interactive mode:

```bash
go run ./cmd/client -addr 127.0.0.1:6379
```

Or run one-shot commands:

```bash
go run ./cmd/client -addr 127.0.0.1:6379 SET greeting "hello world" EX 60
go run ./cmd/client -addr 127.0.0.1:6379 GET greeting
go run ./cmd/client -addr 127.0.0.1:6379 KEYS
```

### Run a 3-Node Cluster with Docker Compose

```bash
docker compose -f deployments/docker-compose.yml up --build
```

Exposed TCP ports:
- `gokv-1`: `localhost:6379`
- `gokv-2`: `localhost:6380`
- `gokv-3`: `localhost:6381`

## Protocol Commands

| Command | Example | Description |
| --- | --- | --- |
| `PING [msg]` | `PING` | Health check (`+PONG`) |
| `SET key value [EX seconds]` | `SET foo "bar baz" EX 30` | Set a key with optional TTL |
| `GET key` | `GET foo` | Get a value or `(nil)` |
| `DEL key` | `DEL foo` | Delete a key (`:1` or `:0`) |
| `EXISTS key` | `EXISTS foo` | Check if a live key exists (`:1` or `:0`) |
| `KEYS` | `KEYS` | List all non-expired keys |
| `SNAPSHOT` | `SNAPSHOT` | Save snapshot and truncate WAL |
| `INFO` | `INFO` | Show key count and Raft status |
| `QUIT` | `QUIT` | Close the connection |

## Tests

```bash
go test -v ./tests/...
```
