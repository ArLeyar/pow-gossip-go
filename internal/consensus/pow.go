// Package consensus implements the Proof of Work used to rate-limit messages.
// This is not blockchain consensus (there is no chain or longest-fork rule):
// PoW here makes message generation expensive and verification cheap.
package consensus

import (
	"strings"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

// Mine searches for a nonce whose hash starts with difficulty leading hex zeros.
func Mine(text string, ts int64, difficulty int) (nonce uint64, hash string) {
	prefix := strings.Repeat("0", difficulty)
	for {
		hash = message.PoWHash(text, ts, nonce)
		if strings.HasPrefix(hash, prefix) {
			return nonce, hash
		}
		nonce++
	}
}

// Verify checks that the hash recomputes from (text, ts, nonce) and meets difficulty.
func Verify(m message.Message, difficulty int) bool {
	if message.PoWHash(m.Text, m.Timestamp, m.Nonce) != m.Hash {
		return false
	}
	return strings.HasPrefix(m.Hash, strings.Repeat("0", difficulty))
}
