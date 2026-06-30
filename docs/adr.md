# Architecture Decision Records

Short records: what was decided, why, what was rejected. Behavior and protocol live in
[`spec.md`](spec.md).

## ADR-1. PoW-gossip, not a blockchain

**Decision:** the network spreads messages carrying Proof of Work via gossip flooding. There
is no block chain, no longest-fork rule, no consensus.

**Why:** the ask was a mempool, string broadcast, a nonce/PoW per message. That is gossip,
not a ledger. PoW here is not consensus but a rate-limit / anti-spam: expensive to generate,
instant to verify (sha256 asymmetry).

**Rejected:** blocks + chain. Not required; it adds ordering, forks, reorg — a whole layer
for a task nobody asked for (YAGNI).

## ADR-2. Raw TCP, not libp2p

**Decision:** the transport is `net` over TCP; frames are JSON lines with a `\n` delimiter.

**Why:** the learning goal is to see gossip by hand. Stdlib only, zero external dependencies.
Handshake, peer exchange, and flooding are written explicitly and are readable.

**Rejected:** libp2p (heavy dependency, gossipsub/discovery hidden behind magic — nothing to
learn), gRPC (proto generation, extra weight), HTTP between nodes (HTTP is kept only for the
curl-facing control API).

## ADR-3. In-memory, no persistence

**Decision:** the mempool and peer list live in RAM. A node restart means clean state.

**Why:** a localhost demo whose goal is to watch propagation, not to survive restarts. Disk
would add serialization, versioning, recovery — out of scope.

**Rejected:** BoltDB / a file WAL. Deferred until the "ready to grow" stage.

## ADR-4. Split into packages, dependency inversion in the transport

**Decision:** `cmd/node` + `internal/{message,consensus,mempool,p2p,gossip,node}`. The graph
is acyclic. `p2p` emits incoming events through the `Handler` interface implemented by `node`.

**Why:** originally all the code was one `package main` at the root (a "blob"). Splitting
gives one responsibility per package, isolated testability, and no cycles. `Handler` is the
single interface, and it sits on a real boundary (the transport must not know orchestration),
not as a "SOLID checkbox".

**Rejected:** an interface per component (one implementation = cargo cult); a separate
`internal/gossip`-vs-`node` for its own sake — gossip is kept as a thin dedup/verify
coordinator, and `node` does the relay through the transport.

## ADR-5. Degree limits: outbound hard, inbound up to a ceiling

**Decision:** `-max-out` caps dials via an atomic reserve; `-max-in` refuses inbound past a
ceiling. Degree ≤ `max-out+max-in`.

**Why:** a full mesh (degree N−1) does not scale. The Bitcoin model: your own contribution to
connectivity is bounded (out), others choosing you is allowed up to a limit (in). Bootstrap
dials go first → the backbone stays intact → the network stays connected.

**Rejected:** a single cap on all connections (in+out). In practice it split the network into
components — nodes filled the cap with a clique and refused the bootstrap edge (partition;
gossip cannot jump the gap). Confirmed by an experiment on 8 nodes.

## ADR-6. Atomic outbound-slot reserve

**Decision:** `-max-out` is checked and incremented in one action under the mutex
(`reserveOutboundLocked`), not via `len(peers)`.

**Why:** peer exchange spawns N concurrent `connect` calls. A `len(peers) < max` check before
registration is a TOCTOU race: all N pass at once and dial → full mesh again. An atomic
counter closes the race (confirmed with `-race`).

## ADR-7. FIFO mempool eviction

**Decision:** the mempool is bounded by `-mempool-max` and evicts the oldest entry when full.

**Why:** dedup uses mempool membership as the "seen" set. Without eviction the set grows
unbounded → OOM on a long-lived node.

**Rejected (deferred):** a timestamp TTL and LRU. FIFO is simpler and enough for the demo.
Known tail: an evicted old message can be accepted and re-flooded again — rare with a
reasonable `max`.

## What was NOT built (YAGNI)

Message signatures, on-disk persistence, blocks/chain/reorg, adjustable difficulty,
Sybil/replay protection, dial retries, frame compression. Each is a separate layer for a task
nobody asked for. Add them when moving from a learning demo to a "ready to grow" base.

## Known limits (deliberate, for a trusted-localhost demo)

These are understood and left out; they would matter in production, not in this scope.

- **Head-of-line blocking on a slow peer.** `Transport.Broadcast` writes to each peer
  synchronously in a loop. Each write has a 5s deadline and a failed write closes the connection
  (the peer is then dropped), so a stuck or dead socket can no longer block the relay forever — it
  errors out and is reclaimed. A genuinely slow-but-live peer can still add latency to the peers
  after it in the loop, within that deadline. Production: a per-peer send queue (buffered channel)
  so one slow consumer never blocks others.
- **No heartbeat.** The handshake has a 5s read deadline (a peer that connects but never sends
  `hello` is dropped and its slot freed), but once a peer is established there is no ping/pong, so
  a peer that goes silent mid-session holds its inbound slot until shutdown. Production: periodic
  liveness pings.
- **ID = sha256(text|timestamp).** Two different authors broadcasting the same text in the same
  nanosecond collapse to one ID and one is deduped away. Vanishingly rare with `UnixNano`;
  production would mix in an author/source identifier or a random salt.
- **`Mine` is an unbounded loop** with no context cancellation. Bounded in practice because
  difficulty is validated to `0..8`, which stays fast.
- **Control API has no auth.** Anyone who can reach the HTTP port can broadcast. Acceptable for a
  localhost demo; production would gate it.
- **`Node.Wait` scope.** It joins the accept loop and peer-connection goroutines (no leaked read
  loops). In-flight dials abort via `DialContext`; the HTTP server is closed on `ctx.Done` but is
  not joined by `Wait`. It is a leak guard, not a full lifecycle manager.
