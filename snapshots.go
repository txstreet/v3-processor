package main

import (
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// A complete per-provider snapshot shared by every viewer. The projections
// are aggregate sizes, never a basis for assigning arbitrary IDs to buses.
func registerLitecoin(mux *http.ServeMux) func() *Snapshot {
	read := cachedSnapshot("", 15*time.Second, func() (*Snapshot, error) { return utxoPool(ltcBase) })
	mux.Handle("GET /pool/ltc", serveSnapshot(read))
	return read
}

func snapshotHandler(source string, ttl time.Duration, fetch func() (*Snapshot, error)) http.HandlerFunc {
	return serveSnapshot(cachedSnapshot(source, ttl, fetch))
}
func cachedSnapshot(source string, ttl time.Duration, fetch func() (*Snapshot, error)) func() *Snapshot {
	var mu sync.Mutex
	var pool *Snapshot
	var last time.Time
	return func() *Snapshot {
		mu.Lock()
		if time.Since(last) >= ttl {
			next, err := fetch()
			last = time.Now()
			pool = nil
			if err == nil {
				next.Source = source
				next.At = last.UnixMilli()
				next.SnapshotAt = next.At
				pool = next
			}
		}
		current := pool
		mu.Unlock()
		return current
	}
}
func serveSnapshot(snapshot func() *Snapshot) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		current := snapshot()
		w.Header().Set("Cache-Control", "no-store")
		if current == nil {
			http.Error(w, "Pending unavailable", 503)
			return
		}
		if r.URL.Query().Get("since") == strconv.FormatInt(current.At, 10) {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(current)
	}
}
