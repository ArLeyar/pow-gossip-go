package node_test

import (
	"context"
	"fmt"
	"io"
	"log"
	"sync"
	"testing"
	"time"

	"github.com/ArLeyar/pow-gossip-go/internal/node"
)

// start brings up an in-process node on ephemeral ports (:0). Start binds the
// listener synchronously, so once it returns the node already accepts connections
// and the next node can safely dial it.
func start(ctx context.Context, t *testing.T, peers []string, maxOut, maxIn int) *node.Node {
	t.Helper()
	n := node.New(node.Config{
		NetworkID:  "test",
		ListenAddr: "127.0.0.1:0",
		HTTPAddr:   "127.0.0.1:0",
		Difficulty: 2,
		MaxOut:     maxOut,
		MaxIn:      maxIn,
		Peers:      peers,
	}, log.New(io.Discard, "", 0))
	if err := n.Start(ctx); err != nil {
		t.Fatalf("start: %v", err)
	}
	return n
}

// chain brings up N nodes in a line: node_i knows node_{i-1}. Peer exchange fills in the rest.
func chain(ctx context.Context, t *testing.T, n, maxOut, maxIn int) []*node.Node {
	t.Helper()
	nodes := make([]*node.Node, 0, n)
	for i := 0; i < n; i++ {
		var peers []string
		if i > 0 {
			peers = []string{nodes[i-1].ListenAddr()}
		}
		nodes = append(nodes, start(ctx, t, peers, maxOut, maxIn))
	}
	return nodes
}

func hasText(n *node.Node, text string) bool {
	for _, m := range n.Mempool() {
		if m.Text == text {
			return true
		}
	}
	return false
}

func poll(t *testing.T, timeout time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timeout (%s) waiting for: %s", timeout, what)
}

func waitAll(t *testing.T, nodes []*node.Node, text string, timeout time.Duration) {
	t.Helper()
	poll(t, timeout, "all nodes see "+text, func() bool {
		for _, n := range nodes {
			if !hasText(n, text) {
				return false
			}
		}
		return true
	})
}

func waitPeers(t *testing.T, n *node.Node, atLeast int, timeout time.Duration) {
	t.Helper()
	poll(t, timeout, fmt.Sprintf("node has >=%d peers", atLeast), func() bool {
		return len(n.Peers()) >= atLeast
	})
}

// A broadcast on one node reaches all others via multi-hop gossip.
// max-out 1 forces a line topology (each node dials only its bootstrap peer, exchange cannot
// add cross edges), so node0 and node4 have no direct edge — delivery proves the relay path,
// not a lucky direct connection.
func TestGossipConvergesAcrossChain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nodes := chain(ctx, t, 5, 1, 0)
	waitPeers(t, nodes[0], 1, 2*time.Second)

	nodes[0].Broadcast("chain-msg")
	waitAll(t, nodes, "chain-msg", 5*time.Second)
}

// With 3 outbound dials out of 16 nodes a message still reaches everyone.
// N=16 makes the cap meaningful: maxOut+maxIn=11 < N-1=15, so a passing degree check proves
// the network is genuinely sparser than a full mesh.
func TestBoundedFanoutConverges(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const N = 16
	nodes := chain(ctx, t, N, 3, 8) // max-out 3, max-in 8
	waitPeers(t, nodes[N-1], 1, 3*time.Second)

	nodes[0].Broadcast("fanout")
	waitAll(t, nodes, "fanout", 5*time.Second)

	for i, n := range nodes {
		d := len(n.Peers())
		if d > 3+8 {
			t.Errorf("node%d degree %d exceeds maxOut+maxIn=11", i, d)
		}
		if d >= N-1 {
			t.Errorf("node%d degree %d is a full mesh; the cap is not limiting", i, d)
		}
	}
}

// Every node broadcasts concurrently; all messages reach all nodes and dedup
// yields exactly N (no duplicates). Run under -race to catch state races.
func TestConcurrentBroadcastNoDuplicates(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const N = 4
	nodes := chain(ctx, t, N, 0, 0)
	waitPeers(t, nodes[0], 1, 2*time.Second)

	var wg sync.WaitGroup
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			nodes[i].Broadcast(fmt.Sprintf("msg-%d", i))
		}(i)
	}
	wg.Wait()

	for i := 0; i < N; i++ {
		waitAll(t, nodes, fmt.Sprintf("msg-%d", i), 5*time.Second)
	}
	// Each node holds exactly N messages: duplicates over multiple paths were deduped.
	for i, n := range nodes {
		if got := len(n.Mempool()); got != N {
			t.Errorf("node%d mempool=%d, want %d (dedup failed)", i, got, N)
		}
	}
}

// The middle node leaves; the network keeps delivering over a direct edge.
func TestSurvivesPeerDrop(t *testing.T) {
	parent, cancelAll := context.WithCancel(context.Background())
	defer cancelAll()

	n0 := start(parent, t, nil, 0, 0)
	ctx1, dropN1 := context.WithCancel(parent)
	n1 := start(ctx1, t, []string{n0.ListenAddr()}, 0, 0)
	n2 := start(parent, t, []string{n1.ListenAddr()}, 0, 0)

	// Wait until exchange connects n0 and n2 directly (an edge bypassing n1).
	poll(t, 3*time.Second, "n0 connected to n2", func() bool {
		for _, a := range n0.Peers() {
			if a == n2.ListenAddr() {
				return true
			}
		}
		return false
	})

	dropN1()
	poll(t, 2*time.Second, "n0 dropped n1", func() bool {
		for _, a := range n0.Peers() {
			if a == n1.ListenAddr() {
				return false
			}
		}
		return true
	})

	n0.Broadcast("after-drop")
	waitAll(t, []*node.Node{n0, n2}, "after-drop", 3*time.Second)
}
