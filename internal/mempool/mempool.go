// Package mempool is a thread-safe message store with dedup and FIFO eviction.
// Membership doubles as the "seen" set that breaks gossip flood loops.
package mempool

import (
	"sync"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

// Pool stores messages by ID, evicting the oldest (FIFO) past its limit.
// Without eviction the set grows unbounded and eventually OOMs a long-lived node.
type Pool struct {
	mu    sync.Mutex
	limit int // 0 = unbounded
	msgs  map[string]message.Message
	order []string // insertion order, for eviction
}

// New creates a pool capped at limit messages (0 = unbounded).
func New(limit int) *Pool {
	return &Pool{limit: limit, msgs: map[string]message.Message{}}
}

// Add atomically inserts a message and reports whether it was new.
// A false return means a duplicate; the caller must not re-flood it.
//
// After FIFO eviction an old message may be accepted and re-flooded again;
// with a reasonable max this tail is rare. A TTL would close it.
func (p *Pool) Add(m message.Message) bool {
	id := m.ID()
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.msgs[id]; ok {
		return false
	}
	p.msgs[id] = m
	p.order = append(p.order, id)
	if p.limit > 0 && len(p.order) > p.limit {
		oldest := p.order[0]
		p.order = p.order[1:]
		delete(p.msgs, oldest)
	}
	return true
}

// Has reports whether a message with the given ID has been seen.
func (p *Pool) Has(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.msgs[id]
	return ok
}

// Snapshot returns a copy of all messages (order not guaranteed).
func (p *Pool) Snapshot() []message.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]message.Message, 0, len(p.msgs))
	for _, m := range p.msgs {
		out = append(out, m)
	}
	return out
}

// Len returns the current message count.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.msgs)
}
