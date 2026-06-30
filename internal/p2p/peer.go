package p2p

import (
	"net"
	"sync"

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
func (p *peer) send(typ string, payload any) error {
	b, err := message.EncodeFrame(typ, payload)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_, err = p.conn.Write(append(b, '\n'))
	return err
}
