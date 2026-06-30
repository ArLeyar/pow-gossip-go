// Package p2p is the TCP transport: connections, handshake, peer exchange,
// frame flooding, and degree limits. It knows nothing about orchestration and
// reports incoming events through the Handler interface (dependency inversion).
package p2p

import (
	"bufio"
	"context"
	"encoding/json"
	"log"
	"net"
	"sync"
	"time"

	"github.com/ArLeyar/pow-gossip-go/internal/message"
)

// Handler receives transport events. It is implemented by the orchestrator.
type Handler interface {
	OnMessage(m message.Message, fromAddr string)
	OnPeers(addrs []string)
}

// Transport manages peer connections, the handshake, peer exchange, flooding,
// and degree limits for one node.
type Transport struct {
	networkID  string
	listenAddr string // own address for inbound, advertised in hello
	maxOut     int    // outbound dial cap; 0 = unbounded
	maxIn      int    // inbound cap; 0 = unbounded
	log        *log.Logger
	handler    Handler

	ctx context.Context // set once in Start; closing a conn on ctx.Done bounds every goroutine

	mu            sync.Mutex
	peers         map[string]*peer // keyed by listen address
	outboundCount int
	inboundCount  int
	ln            net.Listener
	wg            sync.WaitGroup // accept loop + per-connection goroutines
}

// New creates a transport. h receives inbound events (messages and exchanged addresses).
func New(networkID, listenAddr string, maxOut, maxIn int, logger *log.Logger, h Handler) *Transport {
	return &Transport{
		networkID:  networkID,
		listenAddr: listenAddr,
		maxOut:     maxOut,
		maxIn:      maxIn,
		log:        logger,
		handler:    h,
		peers:      map[string]*peer{},
	}
}

// Start binds the listener (resolving :0 to a real port), runs the accept loop,
// and dials the initial peers. It does not block; cancel ctx to shut down, then
// call Wait to block until every goroutine has exited.
func (t *Transport) Start(ctx context.Context, dialPeers []string) error {
	ln, err := net.Listen("tcp", t.listenAddr)
	if err != nil {
		return err
	}
	t.mu.Lock()
	t.ctx = ctx
	t.ln = ln
	t.listenAddr = ln.Addr().String() // resolved address (matters for :0), advertised in hello
	t.mu.Unlock()
	t.log.Printf("tcp listening on %s", t.listenAddr)

	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.acceptLoop(ctx, ln)
	}()
	go func() {
		<-ctx.Done()
		_ = ln.Close()
		t.closeAllPeers()
	}()
	for _, a := range dialPeers {
		go t.connect(a)
	}
	return nil
}

// Wait blocks until the accept loop and all connection goroutines have exited
// (after ctx is cancelled). It makes shutdown observable to the caller.
func (t *Transport) Wait() { t.wg.Wait() }

// ListenAddr is the real gossip listener address (after Start, with :0 resolved).
func (t *Transport) ListenAddr() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.listenAddr
}

func (t *Transport) acceptLoop(ctx context.Context, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done(): // graceful shutdown
			default:
				t.log.Printf("accept error: %v", err)
			}
			return
		}
		t.serveConn(conn, false)
	}
}

// serveConn runs handleConn in a tracked goroutine. Returns false (and closes the
// conn) if the transport is already shutting down, so callers can release any
// reservation they made.
func (t *Transport) serveConn(conn net.Conn, outbound bool) bool {
	if t.ctx.Err() != nil {
		_ = conn.Close()
		return false
	}
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.handleConn(conn, outbound)
	}()
	return true
}

func (t *Transport) closeAllPeers() {
	t.mu.Lock()
	conns := make([]net.Conn, 0, len(t.peers))
	for _, p := range t.peers {
		conns = append(conns, p.conn)
	}
	t.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// reserveOutboundLocked atomically claims an outbound slot under t.mu.
// An atomic counter (not len(peers)) avoids a TOCTOU race: peer exchange spawns
// many concurrent connect() calls that would all pass a len check before any
// registers, dialing everyone and collapsing the cap into a full mesh.
func (t *Transport) reserveOutboundLocked() bool {
	if t.maxOut > 0 && t.outboundCount >= t.maxOut {
		return false
	}
	t.outboundCount++
	return true
}

func (t *Transport) releaseOutbound() {
	t.mu.Lock()
	t.outboundCount--
	t.mu.Unlock()
}

func (t *Transport) connect(addr string) {
	if addr == "" || addr == t.listenAddr {
		return
	}
	t.mu.Lock()
	_, exists := t.peers[addr]
	if exists || !t.reserveOutboundLocked() {
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()

	conn, err := (&net.Dialer{}).DialContext(t.ctx, "tcp", addr)
	if err != nil {
		t.releaseOutbound()
		t.log.Printf("dial %s failed: %v", addr, err)
		return
	}
	if !t.serveConn(conn, true) {
		t.releaseOutbound() // shutting down: handleConn won't run, so release here
	}
}

// handleConn runs handshake, registration, peer exchange, then the read loop.
func (t *Transport) handleConn(conn net.Conn, outbound bool) {
	defer func() { _ = conn.Close() }()
	if outbound {
		// Slot reserved in connect; release on any exit (handshake fail, dup, disconnect).
		defer t.releaseOutbound()
	}

	// Close the conn when the transport shuts down; this unblocks the Scan below
	// so the goroutine exits instead of leaking on a silent peer or at shutdown.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-t.ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()

	r, peerAddr, ok := t.handshake(conn)
	if !ok {
		return
	}

	p := &peer{addr: peerAddr, conn: conn, outbound: outbound}
	known, ok := t.registerPeer(p)
	if !ok {
		return
	}
	defer t.removePeer(p)

	_ = p.send("peers", message.Peers{Addrs: known})
	t.readLoop(r, peerAddr)
}

// handshake sends our hello and reads/validates the peer's. It returns a scanner
// positioned for further frames and the peer's advertised listen address.
func (t *Transport) handshake(conn net.Conn) (r *bufio.Scanner, peerAddr string, ok bool) {
	hello := message.Hello{NetworkID: t.networkID, ListenAddr: t.listenAddr}
	b, _ := message.EncodeFrame("hello", hello)
	if _, err := conn.Write(append(b, '\n')); err != nil {
		return nil, "", false
	}

	// Bound the wait for the peer's hello so a silent peer cannot pin this goroutine
	// (and, for an outbound conn, a reserved slot) forever. Cleared after a successful
	// handshake — steady-state gossip peers are legitimately idle between messages.
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))

	r = bufio.NewScanner(conn)
	r.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	if !r.Scan() {
		return nil, "", false
	}
	var f message.Frame
	if err := json.Unmarshal(r.Bytes(), &f); err != nil || f.Type != "hello" {
		t.log.Printf("expected hello, got junk from %s", conn.RemoteAddr())
		return nil, "", false
	}
	var ph message.Hello
	if err := json.Unmarshal(f.Payload, &ph); err != nil {
		return nil, "", false
	}
	if ph.NetworkID != t.networkID {
		t.log.Printf("hello rejected %s net=%s (want %s)", ph.ListenAddr, ph.NetworkID, t.networkID)
		return nil, "", false
	}
	if ph.ListenAddr == "" {
		return nil, "", false // no advertised address: cannot dedup or dial back
	}
	_ = conn.SetReadDeadline(time.Time{}) // clear the deadline for the steady-state read loop
	return r, ph.ListenAddr, true
}

// registerPeer adds a peer, deduping by address and enforcing the inbound cap.
// Inbound is capped (not outbound) because the backbone edge is the peer's own
// outbound dial, which arrives first; a high inbound cap keeps the graph connected.
func (t *Transport) registerPeer(p *peer) (known []string, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, dup := t.peers[p.addr]; dup || p.addr == t.listenAddr {
		return nil, false
	}
	if !p.outbound && t.maxIn > 0 && t.inboundCount >= t.maxIn {
		t.log.Printf("inbound rejected %s (max-in %d reached)", p.addr, t.maxIn)
		return nil, false
	}
	t.peers[p.addr] = p
	if !p.outbound {
		t.inboundCount++
	}
	t.log.Printf("peer connected %s (%s)", p.addr, dir(p.outbound))
	return t.knownAddrsLocked(), true
}

func (t *Transport) removePeer(p *peer) {
	t.mu.Lock()
	if t.peers[p.addr] == p {
		delete(t.peers, p.addr)
		if !p.outbound {
			t.inboundCount--
		}
	}
	t.mu.Unlock()
	t.log.Printf("peer disconnected %s", p.addr)
}

// readLoop reads frames until the connection drops and forwards them to the Handler.
func (t *Transport) readLoop(r *bufio.Scanner, peerAddr string) {
	for r.Scan() {
		var fr message.Frame
		if err := json.Unmarshal(r.Bytes(), &fr); err != nil {
			continue
		}
		switch fr.Type {
		case "peers":
			var pp message.Peers
			if json.Unmarshal(fr.Payload, &pp) == nil {
				t.handler.OnPeers(pp.Addrs)
			}
		case "message":
			var m message.Message
			if json.Unmarshal(fr.Payload, &m) == nil {
				t.handler.OnMessage(m, peerAddr)
			}
		}
	}
}

// Broadcast sends a message to every peer except the sender and returns the
// number of peers it was sent to.
func (t *Transport) Broadcast(m message.Message, except string) int {
	t.mu.Lock()
	targets := make([]*peer, 0, len(t.peers))
	for addr, p := range t.peers {
		if addr != except {
			targets = append(targets, p)
		}
	}
	t.mu.Unlock()
	sent := 0
	for _, p := range targets {
		if err := p.send("message", m); err != nil {
			t.log.Printf("send to %s failed: %v", p.addr, err)
			continue
		}
		sent++
	}
	return sent
}

// Dial initiates outbound connections (also used for peer exchange).
func (t *Transport) Dial(addrs []string) {
	for _, a := range addrs {
		go t.connect(a)
	}
}

// PeerAddrs is a snapshot of active peer addresses.
func (t *Transport) PeerAddrs() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.knownAddrsLocked()
}

func (t *Transport) knownAddrsLocked() []string {
	out := make([]string, 0, len(t.peers))
	for a := range t.peers {
		out = append(out, a)
	}
	return out
}

func dir(outbound bool) string {
	if outbound {
		return "out"
	}
	return "in"
}
