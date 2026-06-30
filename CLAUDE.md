# pow-gossip-go — context for agents/teammates

A learning P2P network in Go: **PoW-gossip of messages** (not a blockchain — no blocks or
chain). A node takes a string, mines a nonce, and floods it to neighbours over TCP; they
verify the PoW, store it in a mempool, and re-flood. Stdlib only.

## Commands

```bash
make build      # bin/node <- ./cmd/node
make test       # all packages
make race       # under the race detector (keep it green)
make lint       # golangci-lint (needs a binary built with the current go toolchain)
make cluster N=8 DIFF=4          # bring up a local cluster
./scripts/cluster.sh 16 4 3 8    # N=16, diff=4, max-out=3, max-in=8
```

Manual multi-node run (`-http` defaults to `port+1000`):

```bash
go run ./cmd/node -port 9001                          # gossip :9001, HTTP :10001
go run ./cmd/node -port 9002 -peers 127.0.0.1:9001    # HTTP :10002
go run ./cmd/node -port 9003 -peers 127.0.0.1:9002 -difficulty 4
curl -X POST localhost:10001/broadcast -d '{"text":"go"}'   # inject at node 1
curl localhost:10003/mempool                                # arrives at node 3 via gossip
```

Full flag list: `-port -http -peers (csv) -difficulty -max-out -max-in -mempool-max -network`.

## Code map

`cmd/node` (entrypoint, flags, signals) → `internal/node` (orchestration, implements
`p2p.Handler`, HTTP) → `internal/{p2p, gossip, mempool, consensus, message}`. The graph is
acyclic; `p2p` does not know `node` (it talks back through `Handler`). See README "Architecture".

## Decisions and behavior

- **Why it is the way it is** (TCP not libp2p, in-memory, degree limits, FIFO eviction,
  rejected alternatives): [`docs/adr.md`](docs/adr.md).
- **Protocol and behavior contract**: [`docs/spec.md`](docs/spec.md).

## Guardrails

- **Stdlib only.** Do not add external dependencies.
- **Scope is fixed** (PO: "no requirement changes"). Do NOT add: a block chain, on-disk
  persistence, message signatures, consensus. This is packaging and correctness of what exists.
- **`make race` must stay green.** Any change to node/transport state goes under the mutex.
- **The package graph is acyclic.** A new dependency on `node` from a lower package goes
  through an interface, not an import.
- **Degree limits:** outbound is hard (atomic reserve), inbound up to a ceiling. Do not
  reintroduce a single total cap — it partitions the network (ADR-5).

## Gotchas

- `golangci-lint` must be built with the same go toolchain (CI pins it:
  `go install .../golangci-lint/v2/cmd/golangci-lint@v2.12.2`), or it fails on a foreign stdlib.
- The demo is localhost; `listen_addr` is advertised as `127.0.0.1:<port>`. A non-localhost
  setup needs a real advertised address (out of scope).
