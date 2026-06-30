package node_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func statusOf(t *testing.T, method, url, body string) int {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode
}

func getJSONInto(t *testing.T, url string, out any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		t.Fatalf("GET %s -> %d", url, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
}

func TestHTTPControlAPI(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	n := start(ctx, t, nil, 0, 0)
	base := "http://" + n.HTTPAddr()
	poll(t, 2*time.Second, "http ready", func() bool {
		resp, err := http.Get(base + "/peers")
		if err != nil {
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode == 200
	})

	// POST /broadcast returns id/hash/nonce.
	resp, err := http.Post(base+"/broadcast", "application/json", strings.NewReader(`{"text":"hi"}`))
	if err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	if resp.StatusCode != 200 {
		t.Fatalf("broadcast status %d", resp.StatusCode)
	}
	var br struct {
		ID    string `json:"id"`
		Hash  string `json:"hash"`
		Nonce uint64 `json:"nonce"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&br); err != nil {
		t.Fatalf("decode broadcast: %v", err)
	}
	_ = resp.Body.Close()
	if br.ID == "" || !strings.HasPrefix(br.Hash, "00") {
		t.Fatalf("broadcast response = %+v", br)
	}

	// GET /mempool contains the message.
	var mp []struct {
		Text string `json:"text"`
	}
	getJSONInto(t, base+"/mempool", &mp)
	if len(mp) != 1 || mp[0].Text != "hi" {
		t.Fatalf("mempool = %+v, want one {hi}", mp)
	}

	// GET /peers is a JSON array.
	var peers []string
	getJSONInto(t, base+"/peers", &peers)

	// Method and validation errors.
	cases := []struct {
		name, method, path, body string
		want                     int
	}{
		{"empty text", "POST", "/broadcast", `{"text":""}`, 400},
		{"bad json", "POST", "/broadcast", `not json`, 400},
		{"GET broadcast", "GET", "/broadcast", "", 405},
		{"POST mempool", "POST", "/mempool", `{}`, 405},
		{"POST peers", "POST", "/peers", `{}`, 405},
	}
	for _, c := range cases {
		if got := statusOf(t, c.method, base+c.path, c.body); got != c.want {
			t.Errorf("%s: status %d, want %d", c.name, got, c.want)
		}
	}
}
