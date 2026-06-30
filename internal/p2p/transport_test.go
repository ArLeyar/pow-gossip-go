package p2p

import (
	"io"
	"log"
	"testing"
)

func newTransport(maxOut int) *Transport {
	return New("test", "127.0.0.1:0", maxOut, 0, log.New(io.Discard, "", 0), nil)
}

// Atomic outbound reserve: exactly maxOut succeed, then refuse; maxOut=0 is unbounded.
func TestOutboundReserve(t *testing.T) {
	capped := newTransport(2)
	capped.mu.Lock()
	for i := 1; i <= 2; i++ {
		if !capped.reserveOutboundLocked() {
			capped.mu.Unlock()
			t.Fatalf("reserve %d must succeed at maxOut=2", i)
		}
	}
	if capped.reserveOutboundLocked() {
		capped.mu.Unlock()
		t.Fatal("3rd reserve must fail at maxOut=2")
	}
	capped.mu.Unlock()

	unlimited := newTransport(0)
	unlimited.mu.Lock()
	defer unlimited.mu.Unlock()
	for i := 0; i < 100; i++ {
		if !unlimited.reserveOutboundLocked() {
			t.Fatal("maxOut=0 must never refuse")
		}
	}
}
