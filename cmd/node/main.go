// Command node runs a single node of the PoW-gossip network.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/ArLeyar/pow-gossip-go/internal/node"
)

func main() {
	port := flag.Int("port", 9000, "gossip TCP port")
	httpPort := flag.Int("http", 0, "HTTP control port (0 = port+1000)")
	peersCSV := flag.String("peers", "", "comma-separated initial peer TCP addresses")
	difficulty := flag.Int("difficulty", 4, "leading hex zeros in PoW (0..8)")
	maxOut := flag.Int("max-out", 0, "outbound dial cap; 0 = unbounded")
	maxIn := flag.Int("max-in", 0, "inbound connection cap; 0 = unbounded")
	mempoolMax := flag.Int("mempool-max", 100000, "mempool size cap (FIFO eviction); 0 = unbounded")
	network := flag.String("network", "pow-gossip-go", "network_id; rejects foreign networks")
	flag.Parse()

	if *difficulty < 0 || *difficulty > 8 {
		log.Fatalf("difficulty must be 0..8, got %d", *difficulty)
	}
	if *maxOut < 0 || *maxIn < 0 || *mempoolMax < 0 {
		log.Fatalf("max-out, max-in, mempool-max must be >= 0 (0 = unbounded)")
	}

	hp := *httpPort
	if hp == 0 {
		hp = *port + 1000
	}

	var peers []string
	for _, p := range strings.Split(*peersCSV, ",") {
		if p = strings.TrimSpace(p); p != "" {
			peers = append(peers, p)
		}
	}

	cfg := node.Config{
		NetworkID:  *network,
		ListenAddr: fmt.Sprintf("127.0.0.1:%d", *port),
		HTTPAddr:   fmt.Sprintf("127.0.0.1:%d", hp),
		Difficulty: *difficulty,
		MaxOut:     *maxOut,
		MaxIn:      *maxIn,
		MempoolMax: *mempoolMax,
		Peers:      peers,
	}

	logger := log.New(os.Stdout, fmt.Sprintf("[:%d] ", *port), log.Ltime)

	// SIGINT/SIGTERM cancel the context, closing listeners and connections.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	n := node.New(cfg, logger)
	if err := n.Start(ctx); err != nil {
		logger.Fatalf("start: %v", err)
	}
	<-ctx.Done()
	logger.Printf("shutting down")
	n.Wait() // block until listener and connections are closed
	logger.Printf("stopped")
}
