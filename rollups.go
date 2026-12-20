package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Cache the three checkpoints independently. A stalled safe/finalized
// provider response must never block the sequencer view.
func registerRollups(mux *http.ServeMux) {
	for chain, url := range map[string]string{"arb": "https://arb1.arbitrum.io/rpc", "base": "https://mainnet.base.org"} {
		for tag, ttl := range map[string]time.Duration{"latest": time.Second, "safe": 12 * time.Second, "finalized": 30 * time.Second} {
			var mu sync.Mutex
			var until time.Time
			var body []byte
			var etag string
			mux.HandleFunc("GET /rollup/"+chain+"/"+tag, func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				if time.Now().After(until) {
					b, err := evmBlock(url, tag, false, true)
					until = time.Now().Add(ttl)
					if err != nil || b.Height == 0 || b.Timestamp <= 0 {
						body = nil
						etag = ""
					} else {
						body, _ = json.Marshal(b)
						etag = `"` + b.ID + `"`
					}
				}
				data, id := body, etag
				mu.Unlock()
				if data == nil {
					http.Error(w, "Checkpoint unavailable", 503)
					return
				}
				w.Header().Set("ETag", id)
				w.Header().Set("Cache-Control", "no-cache")
				if r.Header.Get("If-None-Match") == id {
					w.WriteHeader(304)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Write(data)
			})
		}
	}
}
