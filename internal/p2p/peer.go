package p2p

import (
	"net"
	"sync"
	"time"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

// peer is an active TCP connection to another node. addr is its advertised
// listen address, known after the hello handshake.
type peer struct {
	addr     string
	conn     net.Conn
	outbound bool
	writeMu  sync.Mutex // multiple gossip sources may write to one socket
}

// send writes one frame (JSON + '\n') under the per-peer write lock.
// A write deadline bounds a stuck socket: without it a peer with a full buffer would block the
// relay loop (and the sender's read loop) forever. On a failed/timed-out write the conn is closed,
// which unblocks that peer's read loop so removePeer drops it — no repeated stalls.
func (p *peer) send(typ string, payload any) error {
	b, err := message.EncodeFrame(typ, payload)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_ = p.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := p.conn.Write(append(b, '\n')); err != nil {
		_ = p.conn.Close()
		return err
	}
	return nil
}
