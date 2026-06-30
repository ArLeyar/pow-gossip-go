package node

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
)

// serveHTTP brings up the control API. It does not block and shuts down gracefully
// when ctx is cancelled.
func (n *Node) serveHTTP(ctx context.Context) error {
	mux := http.NewServeMux()

	// POST /broadcast {"text":"..."} mines PoW, stores, and floods over TCP.
	mux.HandleFunc("/broadcast", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Text string `json:"text"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20) // cap the body at 1 MiB
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Text == "" {
			http.Error(w, "want non-empty {\"text\":\"...\"}", http.StatusBadRequest)
			return
		}
		m := n.Broadcast(body.Text)
		writeJSON(w, map[string]any{"id": m.ID(), "hash": m.Hash, "nonce": m.Nonce})
	})

	mux.HandleFunc("/mempool", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET only", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, n.Mempool())
	})

	mux.HandleFunc("/peers", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "GET only", http.StatusMethodNotAllowed)
			return
		}
		writeJSON(w, n.Peers())
	})

	ln, err := net.Listen("tcp", n.cfg.HTTPAddr)
	if err != nil {
		return err
	}
	n.cfg.HTTPAddr = ln.Addr().String() // resolved address (matters for :0)
	srv := &http.Server{Handler: mux}

	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	go func() {
		n.log.Printf("http listening on %s", n.cfg.HTTPAddr)
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			n.log.Printf("http: %v", err)
		}
	}()
	return nil
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
