// Package gossip is the spread logic: dedup, PoW verification, and the decide
// whether to re-flood. It does not know the transport; relaying is the caller's job.
package gossip

import (
	"log"

	"github.com/ArLeyar/pow-gossip-go/internal/consensus"
	"github.com/ArLeyar/pow-gossip-go/internal/mempool"
	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

// Gossiper decides a message's fate: dedup, verify PoW, and whether to re-flood.
type Gossiper struct {
	pool       *mempool.Pool
	difficulty int
	log        *log.Logger
}

// New creates a Gossiper over a mempool at the given PoW difficulty.
func New(pool *mempool.Pool, difficulty int, logger *log.Logger) *Gossiper {
	return &Gossiper{pool: pool, difficulty: difficulty, log: logger}
}

// Accept handles an incoming message: dedup, verify, atomic insert.
// It returns true when the message is new and valid, meaning the caller should re-flood it.
func (g *Gossiper) Accept(m message.Message) bool {
	id := m.ID()
	if g.pool.Has(id) {
		g.log.Printf("dup msg %s", short(id))
		return false
	}
	if !consensus.Verify(m, g.difficulty) {
		g.log.Printf("rejected msg %s (bad pow)", short(id))
		return false
	}
	if !g.pool.Add(m) { // atomic dedup: of two racing peers exactly one relays
		g.log.Printf("dup msg %s", short(id))
		return false
	}
	g.log.Printf("accepted msg %s (mempool size=%d)", short(id), g.pool.Len())
	return true
}

// Create mines PoW for a new string and stores it (a local broadcast from HTTP).
func (g *Gossiper) Create(text string, ts int64) message.Message {
	nonce, hash := consensus.Mine(text, ts, g.difficulty)
	m := message.Message{Text: text, Timestamp: ts, Nonce: nonce, Hash: hash}
	g.pool.Add(m)
	g.log.Printf("mined msg %s nonce=%d (mempool size=%d)", short(m.ID()), nonce, g.pool.Len())
	return m
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
