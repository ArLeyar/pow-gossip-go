package consensus

import (
	"strings"
	"testing"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

func leadingZeros(h string) int {
	n := 0
	for _, c := range h {
		if c == '0' {
			n++
		} else {
			break
		}
	}
	return n
}

func TestMineProducesValidPoW(t *testing.T) {
	const diff = 3
	nonce, hash := Mine("hello vault", 12345, diff)
	if !strings.HasPrefix(hash, strings.Repeat("0", diff)) {
		t.Fatalf("hash %q lacks %d leading zeros", hash, diff)
	}
	m := message.Message{Text: "hello vault", Timestamp: 12345, Nonce: nonce, Hash: hash}
	if !Verify(m, diff) {
		t.Fatal("Verify rejected a freshly mined message")
	}
}

func TestVerifyRejectsTampering(t *testing.T) {
	const diff = 3
	nonce, hash := Mine("genuine", 999, diff)
	base := message.Message{Text: "genuine", Timestamp: 999, Nonce: nonce, Hash: hash}
	if !Verify(base, diff) {
		t.Fatal("base message should verify")
	}
	cases := map[string]message.Message{
		"tampered text":  {Text: "forged", Timestamp: 999, Nonce: nonce, Hash: hash},
		"tampered ts":    {Text: "genuine", Timestamp: 1000, Nonce: nonce, Hash: hash},
		"tampered nonce": {Text: "genuine", Timestamp: 999, Nonce: nonce + 1, Hash: hash},
		"tampered hash":  {Text: "genuine", Timestamp: 999, Nonce: nonce, Hash: strings.Repeat("0", 64)},
	}
	for name, m := range cases {
		if Verify(m, diff) {
			t.Errorf("%s: Verify accepted invalid message", name)
		}
	}
}

func TestMineDifficultyZero(t *testing.T) {
	nonce, hash := Mine("anything", 1, 0)
	if nonce != 0 {
		t.Errorf("diff=0 should accept first nonce, got %d", nonce)
	}
	if !Verify(message.Message{Text: "anything", Timestamp: 1, Nonce: nonce, Hash: hash}, 0) {
		t.Error("diff=0 message must verify")
	}
}

func TestVerifyHonorsDifficultyParam(t *testing.T) {
	nonce, hash := Mine("threshold", 7, 2)
	m := message.Message{Text: "threshold", Timestamp: 7, Nonce: nonce, Hash: hash}
	z := leadingZeros(hash)
	if !Verify(m, z) {
		t.Fatalf("Verify(Z=%d) should pass for hash %q", z, hash)
	}
	if Verify(m, z+1) {
		t.Fatalf("Verify(Z+1=%d) must fail for hash %q", z+1, hash)
	}
}

func TestMineEmptyText(t *testing.T) {
	const diff = 2
	nonce, hash := Mine("", 42, diff)
	if !Verify(message.Message{Text: "", Timestamp: 42, Nonce: nonce, Hash: hash}, diff) {
		t.Fatal("empty-text message must verify")
	}
}
