package mempool

import (
	"testing"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

func msg(text string, ts int64) message.Message {
	return message.Message{Text: text, Timestamp: ts}
}

func TestAddDedup(t *testing.T) {
	p := New(0)
	m := msg("a", 1)
	if !p.Add(m) {
		t.Fatal("first Add must report new")
	}
	if p.Add(m) {
		t.Fatal("second Add of same id must report dup")
	}
	if p.Len() != 1 {
		t.Fatalf("len=%d, want 1", p.Len())
	}
}

func TestDistinctTimestampsCoexist(t *testing.T) {
	p := New(0)
	p.Add(msg("same", 1))
	p.Add(msg("same", 2))
	if p.Len() != 2 {
		t.Fatalf("len=%d, want 2 (distinct ts)", p.Len())
	}
}

// FIFO eviction: past max the oldest is dropped, so the set stays bounded.
func TestFIFOEviction(t *testing.T) {
	p := New(2)
	m1, m2, m3 := msg("a", 1), msg("b", 2), msg("c", 3)
	p.Add(m1)
	p.Add(m2)
	p.Add(m3) // evicts m1
	if p.Len() != 2 {
		t.Fatalf("len=%d, want 2 (capped)", p.Len())
	}
	if p.Has(m1.ID()) {
		t.Error("m1 must be evicted (oldest)")
	}
	if !p.Has(m2.ID()) || !p.Has(m3.ID()) {
		t.Error("m2, m3 must remain")
	}
}
