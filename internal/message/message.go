// Package message defines the wire protocol frames and their serialization.
// It is a leaf of the dependency graph: it imports nothing from this module.
package message

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Frame is one protocol unit. Frames are newline-delimited JSON on the wire.
type Frame struct {
	Type    string          `json:"type"` // "hello" | "peers" | "message"
	Payload json.RawMessage `json:"payload"`
}

// Hello is the handshake. NetworkID rejects foreign networks; ListenAddr tells
// the peer where to dial back.
type Hello struct {
	NetworkID  string `json:"network_id"`
	ListenAddr string `json:"listen_addr"`
}

// Peers carries known addresses for peer exchange.
type Peers struct {
	Addrs []string `json:"addrs"`
}

// Message is a gossip message carrying its Proof of Work.
// The ID is not transmitted: it is derived locally from Text and Timestamp.
type Message struct {
	Text      string `json:"text"`
	Timestamp int64  `json:"timestamp"` // UnixNano, set by the author
	Nonce     uint64 `json:"nonce"`     // PoW solution
	Hash      string `json:"hash"`      // PoWHash(Text, Timestamp, Nonce)
}

// ID is the dedup/mempool key, derived from Text and Timestamp (nonce-independent).
func (m Message) ID() string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d", m.Text, m.Timestamp)))
	return hex.EncodeToString(sum[:])
}

// PoWHash is the mined hash; it depends on the nonce.
func PoWHash(text string, ts int64, nonce uint64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%d|%d", text, ts, nonce)))
	return hex.EncodeToString(sum[:])
}

// ShortID truncates an ID to its first 8 hex chars for log lines.
func ShortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

// EncodeFrame serializes a frame of the given type wrapping payload as JSON.
func EncodeFrame(typ string, payload any) ([]byte, error) {
	p, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return json.Marshal(Frame{Type: typ, Payload: p})
}
