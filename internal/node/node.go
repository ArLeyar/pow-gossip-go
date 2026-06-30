// Package node is the orchestration layer: it wires the transport, gossiper, and
// mempool together, implements p2p.Handler, and exposes control operations for HTTP.
package node

import (
	"context"
	"log"
	"time"

	"github.com/ArLeyar/pow-gossip-go/internal/gossip"
	"github.com/ArLeyar/pow-gossip-go/internal/mempool"
	"github.com/ArLeyar/pow-gossip-go/internal/message"
	"github.com/ArLeyar/pow-gossip-go/internal/p2p"
)

// Config holds a node's parameters, populated from CLI flags.
type Config struct {
	NetworkID  string
	ListenAddr string // gossip TCP (may be :0 in tests)
	HTTPAddr   string
	Difficulty int
	MaxOut     int
	MaxIn      int
	MempoolMax int // 0 = unbounded
	Peers      []string
}

// Node ties the transport, gossiper, and mempool into a running node.
type Node struct {
	cfg  Config
	log  *log.Logger
	pool *mempool.Pool
	gsp  *gossip.Gossiper
	tr   *p2p.Transport
}

// New assembles a node from cfg. Call Start to run it.
func New(cfg Config, logger *log.Logger) *Node {
	pool := mempool.New(cfg.MempoolMax)
	n := &Node{
		cfg:  cfg,
		log:  logger,
		pool: pool,
		gsp:  gossip.New(pool, cfg.Difficulty, logger),
	}
	n.tr = p2p.New(cfg.NetworkID, cfg.ListenAddr, cfg.MaxOut, cfg.MaxIn, logger, n)
	return n
}

// Start brings up the gossip listener and HTTP, and dials the initial peers.
// It does not block; cancel ctx to shut down, then call Wait.
func (n *Node) Start(ctx context.Context) error {
	if err := n.tr.Start(ctx, n.cfg.Peers); err != nil {
		return err
	}
	return n.serveHTTP(ctx)
}

// Wait blocks until all transport goroutines have exited (after ctx cancel).
func (n *Node) Wait() { n.tr.Wait() }

// OnMessage dedups and verifies via the gossiper, then re-floods new messages
// to every peer except the sender. Implements p2p.Handler.
func (n *Node) OnMessage(m message.Message, fromAddr string) {
	if n.gsp.Accept(m) {
		k := n.tr.Broadcast(m, fromAddr)
		n.log.Printf("recv msg %s from %s text=%q | relayed to %d peers", short(m.ID()), fromAddr, m.Text, k)
	}
}

// OnPeers dials addresses learned through exchange; the transport dedups and
// applies the outbound cap. Implements p2p.Handler.
func (n *Node) OnPeers(addrs []string) {
	n.tr.Dial(addrs)
}

// Broadcast injects a string at this node: mine PoW, store, flood to all peers.
func (n *Node) Broadcast(text string) message.Message {
	m := n.gsp.Create(text, time.Now().UnixNano())
	k := n.tr.Broadcast(m, "")
	n.log.Printf("relayed msg %s to %d peers", short(m.ID()), k)
	return m
}

// Mempool returns a snapshot of received messages.
func (n *Node) Mempool() []message.Message { return n.pool.Snapshot() }

// Peers returns the addresses of currently connected peers.
func (n *Node) Peers() []string { return n.tr.PeerAddrs() }

// ListenAddr is the resolved gossip TCP address.
func (n *Node) ListenAddr() string { return n.tr.ListenAddr() }

// HTTPAddr is the resolved HTTP control address.
func (n *Node) HTTPAddr() string { return n.cfg.HTTPAddr }

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}
