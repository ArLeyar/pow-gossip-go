package gossip

import (
	"io"
	"log"
	"testing"

	"github.com/ArLeyar/pow-gossip-go/internal/consensus"
	"github.com/ArLeyar/pow-gossip-go/internal/mempool"
	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

func newGossiper(diff int) *Gossiper {
	return New(mempool.New(0), diff, log.New(io.Discard, "", 0))
}

func mined(text string, ts int64, diff int) message.Message {
	nonce, hash := consensus.Mine(text, ts, diff)
	return message.Message{Text: text, Timestamp: ts, Nonce: nonce, Hash: hash}
}

func TestAcceptNewThenDup(t *testing.T) {
	const diff = 2
	g := newGossiper(diff)
	m := mined("once", 1, diff)
	if !g.Accept(m) {
		t.Fatal("first Accept of valid msg must be true (relay)")
	}
	if g.Accept(m) {
		t.Fatal("second Accept of same msg must be false (dedup, no relay)")
	}
}

func TestAcceptRejectsBadPoW(t *testing.T) {
	g := newGossiper(2)
	bad := message.Message{Text: "no work", Timestamp: 2, Nonce: 0, Hash: "deadbeef"}
	if g.Accept(bad) {
		t.Fatal("invalid PoW must not be accepted")
	}
}

func TestCreateMinesValid(t *testing.T) {
	const diff = 2
	g := newGossiper(diff)
	m := g.Create("hi", 5)
	if !consensus.Verify(m, diff) {
		t.Fatal("Create must produce a message passing Verify")
	}
}
