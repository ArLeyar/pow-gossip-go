package message

import "testing"

func TestIDDistinctness(t *testing.T) {
	a := Message{Text: "x", Timestamp: 1}.ID()
	if a != (Message{Text: "x", Timestamp: 1}).ID() {
		t.Error("same (text,ts) must give same id")
	}
	if a == (Message{Text: "y", Timestamp: 1}).ID() {
		t.Error("different text must give different id")
	}
	if a == (Message{Text: "x", Timestamp: 2}).ID() {
		t.Error("different ts must give different id")
	}
}

func TestPoWHashDependsOnNonce(t *testing.T) {
	if PoWHash("t", 1, 0) == PoWHash("t", 1, 1) {
		t.Error("hash must change with nonce")
	}
}
