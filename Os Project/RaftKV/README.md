# RaftKV

RaftKV is a small educational key-value database. It combines a Raft replicated
log with a persistent LSM-style storage engine (WAL, MemTable and SSTables).
Only entries committed by a majority are applied to each node's storage engine.

## Run a local three-node cluster

Use the same `config/nodes.json` on every node. The example uses HTTP ports
8001-8003 and Raft RPC ports 9001-9003. Start each command in its own terminal
from the project root:

```powershell
go run ./cmd/server -id=node1 -port=8001
go run ./cmd/server -id=node2 -port=8002
go run ./cmd/server -id=node3 -port=8003
```

Each node stores its state under `data/<node-id>`. Do not share a node's data
directory with another node. Election and role changes are printed to the
terminal.

## HTTP API

Requests sent to a follower are forwarded to its known leader. Writes return
success only after the Raft entry is committed and applied. Reads and scans
perform a quorum-backed read barrier first.

```powershell
Invoke-RestMethod -Method Put -Uri http://localhost:8001/kv/name `
  -ContentType "application/json" -Body '{"value":"Liyakhath"}'

Invoke-RestMethod -Uri http://localhost:8002/kv/name

Invoke-RestMethod -Method Delete -Uri http://localhost:8003/kv/name

Invoke-RestMethod -Uri http://localhost:8001/scan
Invoke-RestMethod -Uri http://localhost:8001/status
```

Endpoints:

- `PUT /kv/{key}` with `{"value":"..."}` inserts or updates a value.
- `GET /kv/{key}` reads a value.
- `DELETE /kv/{key}` records a tombstone.
- `GET /scan` returns all live key-value pairs.
- `GET /status` returns the local node's role, term, and replication indexes.

If a leader or a majority is unavailable, operations that need consensus return
an error instead of reporting success.

## Docker Compose

```powershell
docker compose up --build
docker compose ps
docker compose logs -f
docker compose down
```

Compose uses `config/nodes.docker.json` for container DNS addresses and a
separate persistent volume for each node. `docker compose down` preserves those
volumes; removing volumes deletes the stored data.

## Development checks

```powershell
gofmt -w .
go vet ./...
go build ./...
go test ./...
go test -race ./...
```

The project is an MVP, not a production database. Snapshots, Raft log
compaction, dynamic membership, authentication, and TLS are not implemented.
