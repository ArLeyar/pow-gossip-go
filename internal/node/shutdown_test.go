package node_test

import (
	"context"
	"testing"
	"time"
)

// Cancelling the context must drain every node: Wait returns promptly, proving no
// connection goroutine is left blocked in Scan. This is the regression guard for the
// ctx-bound shutdown that replaced the goroutine leak.
func TestGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nodes := chain(ctx, t, 4, 0, 0)
	waitPeers(t, nodes[0], 1, 2*time.Second)

	// Real traffic before shutdown so read loops are active on every node.
	nodes[0].Broadcast("pre-shutdown")
	waitAll(t, nodes, "pre-shutdown", 3*time.Second)

	cancel()

	for i, n := range nodes {
		done := make(chan struct{})
		go func() {
			n.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("node%d Wait did not return after ctx cancel (goroutine leak)", i)
		}
	}
}
