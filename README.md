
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



## Tests

```bash
go test -v ./tests/...
```
