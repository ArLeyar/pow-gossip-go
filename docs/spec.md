# PoW-Gossip Node — Spec

**Date:** 2026-06-30
**Status:** implemented
**Goal:** a learning P2P network of nodes in Go. A node takes an arbitrary string, mines a
nonce (Proof of Work), and floods it to neighbours over TCP. Neighbours verify the PoW, store
it in a mempool, and re-flood. There are no blocks or chain — this is PoW-validated gossip of
messages.

## Original requirements

What was asked for at the start:

1. **A blockchain base, node code** in Go.
2. **Adding peers** to a node (peers are other nodes).
3. **A broadcast mechanism** so nodes can tell they are on the same network.
4. **A mempool** for messages inside the nodes.
5. **Broadcasting an arbitrary string** between nodes.
6. **A nonce-like counter + Proof of Work**: a node "solves" a message (mines a nonce) and
   sends it to the others.
7. **Verification on receipt**: other nodes verify the PoW.

Added while clarifying requirements:

8. **HTTP REST for broadcast** — inject a message into a node with `curl` and watch it reach
   the others.
9. **Logs** on the nodes — to see a message's path through the network.
10. **Connection degree limits** (`-max-out`/`-max-in`) — so a node holds a fixed number of
    connections while the network still converges.
11. **A convenient cluster launcher** (`scripts/cluster.sh N`) + **e2e tests** of the real
    network path.

## Design decisions

Fixed at the start (answers to the clarifying questions):

| Question | Decision | Why |
|----------|----------|-----|
| Block chain or PoW-gossip? | **PoW-gossip of messages** | The ask (mempool, string broadcast, nonce/PoW per message) is gossip, not a blockchain. No blocks/chain/consensus. |
| Transport between nodes? | **Raw TCP** | Minimal dependencies, gossip visible by hand. Learning goal. |
| Peer discovery? | **Manual list + exchange** | Start with `-peers` addresses, then peer exchange builds the network out. |
| What is it for? | **Learning/demo** | In-memory, no disk or signatures. Run N nodes locally and play. |

**In one sentence:** a P2P network of nodes. A node takes a string, mines a nonce (PoW), and
floods it to neighbours. They verify the hash, store it in a mempool, and re-flood. No blocks,
no chain.

## Scope

**We build:**
- A node with two listeners: TCP (gossip between nodes) + HTTP (control via curl).
- A manual peer list + peer exchange (nodes swap known addresses).
- A message mempool with dedup.
- PoW per message (sha256, difficulty in leading hex zeros).
- A log line per event (a message's path through the network is visible).

**We deliberately do NOT build (demo):** message signatures, on-disk persistence, adjustable
difficulty, blocks/consensus, Sybil/spam/replay protection.

**Assumptions (fixed, not code):** runs on localhost; all nodes share `-difficulty` and
`-network`; nodes start in peer-dependency order. Edge cases beyond that (retries, an
advertised address ≠ localhost, frame limits, cross-dial races, difficulty agreement between
nodes) are out of MVP scope.

## Architecture

One binary, split into packages. The dependency graph is acyclic; `p2p` knows nothing about
orchestration (events flow through the `Handler` interface).

```
pow-gossip-go/
  go.mod  Makefile  README.md  CLAUDE.md  AGENTS.md  .golangci.yml
  docs/         spec.md (this file) + adr.md (decisions)
  scripts/      cluster.sh
  cmd/node/     main.go     entrypoint: flags, validation, signals, graceful shutdown
  internal/
    message/    frames (Frame/Hello/Peers/Message), hashes ID/PoWHash — leaf of the graph
    consensus/  Mine / Verify — Proof of Work
    mempool/    Pool: dedup + FIFO eviction, thread-safe
    p2p/        Transport: connections, handshake, exchange, flooding, limits; Handler interface
    gossip/     Gossiper: dedup + verify + the decide-whether-to-reflood
    node/       Node: orchestration, implements p2p.Handler, HTTP control
```

Graph: `message <- consensus,mempool <- gossip <- node -> p2p` (p2p -> node via `Handler`).

Dependencies: stdlib only (`net`, `net/http`, `crypto/sha256`, `encoding/json`, `bufio`,
`sync`, `context`, `os/signal`, `log`, `flag`).

Lifecycle: `node.Start(ctx)` binds TCP+HTTP (resolving `:0`), starts the accept loop and dials
the peers, and does not block. Cancelling `ctx` (SIGINT/SIGTERM) closes the listener and
connections — graceful shutdown.

## Transport and protocol

Node-to-node is raw TCP. Each frame is one JSON line, `\n`-delimited (`bufio.Scanner`/`Writer`).

```go
type Frame struct {
    Type    string          `json:"type"`    // "hello" | "peers" | "message"
    Payload json.RawMessage `json:"payload"`
}
```

| Type | When | Payload |
|------|------|---------|
| `hello` | on connect (both sides) | `{network_id, listen_addr}` |
| `peers` | reply to a valid hello | `{addrs: []string}` |
| `message` | string broadcast | `Message` (below) |

**hello:** on connect both sides send `hello` with `network_id` (flag, default
`"pow-gossip-go"`) and their public `listen_addr` (the inbound TCP address). A foreign
`network_id` → log `hello rejected` + disconnect. This is how nodes tell they are on the same
network.

**peers (peer exchange):** after a valid hello a node replies with a `peers` frame listing
known TCP addresses. The receiver adds unknown addresses and dials them (if not already
connected). The network builds out: node C, knowing only B, learns about A.

## Message + Proof of Work

```go
type Message struct {
    Text      string `json:"text"`
    Timestamp int64  `json:"timestamp"` // UnixNano, set by the author
    Nonce     uint64 `json:"nonce"`
    Hash      string `json:"hash"`      // sha256hex(text|timestamp|nonce)
}
```

- **ID is not sent on the wire.** It is derived from the message: `id = sha256hex(text|timestamp)`.
  The receiver must recompute it to trust it anyway, so a wire field would be redundant. We
  compute `ID(text, timestamp)` locally and key dedup/mempool by it. There is nothing to forge —
  the ID is not on the wire.
- `Timestamp` is `UnixNano`, not seconds: two identical broadcasts in a row get distinct IDs
  (otherwise the second would be deduped and lost).
- **PoW preimage:** the string `fmt.Sprintf("%s|%d|%d", text, timestamp, nonce)`. Valid if
  `sha256hex(preimage)` starts with `difficulty` zero hex characters (`'0'`).
- **Mine:** increment `nonce` from 0 until the hash matches. Returns `nonce`, `hash`.
- **Verify:** recompute `sha256hex(text|timestamp|nonce)`, check (a) `difficulty` leading
  zeros and (b) equality with `msg.Hash`. Any failure → drop.

difficulty is flag `-difficulty`, default `4` (~instant, ~65536 hashes on average). Raise it
to make mining visible. It is validated at startup to be in `0..8` (cap 8: at diff=8 that is
already ~16^8 hashes; higher means effectively forever, and the nonce would overflow uint64).
Out of range is fatal.

## Gossip: flood + dedup

Node state under `sync.Mutex`:
- `peers map[string]*peer` — active connections keyed by listen_addr.
- `mempool map[string]Message` — keyed by the locally computed id. **Mempool membership is the
  "seen" set**, so a separate `seen` map is unnecessary.

Handling an incoming `message` frame (id = `ID(m.Text, m.Timestamp)`):
1. `mempool[id]` exists → drop (log `dup`). This is the dedup that breaks flood loops.
2. `Verify` fails → drop (log `rejected msg <id> (bad pow)`).
3. Otherwise add to the mempool, **re-broadcast to every peer except the sender**, log
   `relayed <id> to K peers`.

A local broadcast (from HTTP): mine PoW, then the same path — dedup against the mempool,
insert, flood to all peers.

## Connection degree limits

With no limits peer exchange builds a **full mesh** (degree N−1) — it does not scale. Flags
`-max-out` / `-max-in` bound the degree (the Bitcoin model: outbound hard, inbound up to a
ceiling). A node's degree ≤ `max-out + max-in`.

- **`-max-out`** — the outbound dial cap. Reserved **atomically** under the mutex (counter
  `outboundCount`, not `len(peers)`): otherwise a TOCTOU race — N concurrent `connect` calls
  from exchange pass the check before any registers and all dial → full mesh. Reserved in
  `connect`, released in a `handleConn` `defer` (on any exit).
- **`-max-in`** — the inbound cap (`inboundCount`). Extras are refused at registration
  (`inbound rejected`).
- **Connectivity:** bootstrap dials (`-peers`) go first (before exchange) and are outbound, so
  they pass their cap; the receiving side only refuses inbound past `max-in` ≫ 1 → the backbone
  stays intact → the graph stays connected.
- **Partition risk:** limits that are too low + an unlucky topology can sever a component
  (gossip cannot jump the gap). `max-in` must be comfortably above 1. On the localhost demo
  `out=3 in=8` (16 nodes) the network is connected and converges, degree ≤ 11 (measured: max=8,
  avg≈5).

## HTTP control API

A `net/http` listener on flag `-http` (default TCP port + 1000).

| Method | Path | Body / response |
|--------|------|-----------------|
| `POST /broadcast` | `{"text":"..."}` | mines PoW, stores, floods. Returns `{id, hash, nonce}` |
| `GET /mempool` | — | `[]Message` — what arrived |
| `GET /peers` | — | `[]string` of peer addresses |

Demo:
```
go run ./cmd/node -port 9001 -http 10001
go run ./cmd/node -port 9002 -http 10002 -peers 127.0.0.1:9001
go run ./cmd/node -port 9003 -http 10003 -peers 127.0.0.1:9002
curl -X POST localhost:10001/broadcast -d '{"text":"hello"}'
curl localhost:10003/mempool   # message arrived via gossip A->B->C
```

## Concurrency

- One goroutine per peer: reads frames in a loop (`bufio.Scanner`).
- Writes to a peer are under a per-peer mutex (multiple gossip sources write to one socket).
- State is guarded by the mutex that owns it: the transport's peer table and counters under
  `Transport.mu`, the mempool under its own `Pool.mu`. No shared lock across packages.
- HTTP handlers and mining run in their own goroutines and reach the node through those
  mutex-guarded methods.
- Mining in the HTTP handler is synchronous (to return id/nonce in the response); difficulty is
  low, so it does not block for long.
- **Shutdown.** Cancelling the context closes the listener and every registered connection; a
  per-connection watcher closes its socket on `ctx.Done` so the read loop unblocks and the
  goroutine exits. `Node.Wait` blocks until the accept loop and all peer-connection goroutines
  have exited. In-flight dials use `DialContext` and abort on cancel; the HTTP server is closed
  on `ctx.Done` but is not part of `Wait`. So `Wait` guarantees no leaked peer read loops, not a
  full lifecycle join of every goroutine.

## Logs

stdlib `log`, prefix `[:<tcp-port>]`. Events:
- `tcp listening on <addr>` / `http listening on <addr>`
- `peer connected <addr> (out|in)` / `peer disconnected <addr>`
- `hello rejected <addr> net=<id>` / `inbound rejected <addr> (max-in N reached)`
- `dial <addr> failed: <err>`
- `mined msg <id> nonce=<n> (mempool size=N)` (own, from HTTP)
- `relayed msg <id> to K peers` (own broadcast)
- `recv msg <id> from <addr> text="..." | relayed to K peers` (incoming, re-flooded — the full path: sender, text, fan-out)
- `dup msg <id>` / `rejected msg <id> (bad pow)`

The `recv ... from ... | relayed to K peers` line is the message-path trace promised in
requirement #9: each hop logs who it came from, the text, and how many peers it went to next.

## Tests

stdlib `testing`, `go test ./...` (and `-race`).

**Unit** (per package): PoW and tampering with text/ts/nonce/hash, difficulty=0, threshold,
empty text (`consensus`); `ID` distinctness (`message`); dedup and FIFO eviction (`mempool`);
accept/reject/dup and Create (`gossip`); the atomic outbound reserve (`p2p`, `TestOutboundReserve`).

**Integration** (`internal/node`, in-process on `:0`, run under `-race`):
- convergence across a chain — a broadcast reaches everyone multi-hop;
- bounded fanout — 16 nodes, `max-out 3`: reaches everyone, the degree does not grow into a full mesh;
- concurrent broadcast — N nodes at once, each ends with exactly N messages (duplicates over paths deduped), no races;
- peer drop — the middle node leaves, delivery continues over a direct edge.

## Flags

| Flag | Default | Meaning |
|------|---------|---------|
| `-port` | `9000` | gossip TCP port |
| `-http` | `port+1000` | HTTP control port |
| `-peers` | `""` | comma-separated initial peer TCP addresses |
| `-difficulty` | `4` | leading hex zeros in PoW (0..8) |
| `-max-out` | `0` | outbound dial cap; 0 = unbounded |
| `-max-in` | `0` | inbound connection cap; 0 = unbounded |
| `-mempool-max` | `100000` | mempool size cap (FIFO eviction); 0 = unbounded |
| `-network` | `pow-gossip-go` | network_id for hello |
