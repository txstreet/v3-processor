package main

import (
	"encoding/json"
	"github.com/gorilla/websocket"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func site(api http.Handler) http.Handler {
	dir := os.Getenv("TXSTREET_WEB_DIR")
	if dir == "" {
		return api
	}
	web := http.NewServeMux()
	web.Handle("GET /relay/", http.StripPrefix("/relay", api))
	web.HandleFunc("GET /v", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/v/eth-btc", 302) })
	files := http.FileServer(http.Dir(dir))
	web.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimSuffix(r.URL.Path, "/")
		fields := strings.Split(path, "/")
		if len(fields) == 4 && (fields[2] == "tx" || fields[2] == "address" || fields[2] == "block") {
			path = "/record"
		}
		if path != "" && !strings.Contains(path, ".") {
			r.URL.Path = path + ".html"
		}
		files.ServeHTTP(w, r)
	})
	return web
}
func (p *processor) serve(mux *http.ServeMux, eth *poolHub) {
	mux.HandleFunc("GET /processor/health", func(w http.ResponseWriter, r *http.Request) {
		results := map[string]any{}
		healthy := true
		for _, chain := range []string{"eth", "btc", "ltc"} {
			var at int64
			var raw []byte
			if err := p.db.QueryRowContext(r.Context(), "SELECT at,values_json FROM samples WHERE chain=? ORDER BY at DESC LIMIT 1", chain).Scan(&at, &raw); err != nil || time.Since(time.UnixMilli(at)) > time.Minute {
				healthy = false
			}
			var metrics map[string]float64
			json.Unmarshal(raw, &metrics)
			_, pool := metrics["pending"]
			_, block := metrics["height"]
			results[chain] = map[string]any{"at": at, "pool": pool, "head": block}
		}
		w.Header().Set("Content-Type", "application/json")
		if !healthy {
			w.WriteHeader(503)
		}
		json.NewEncoder(w).Encode(map[string]any{"profile": "processor/1", "recording": healthy, "chains": results})
	})
	for _, chain := range []string{"eth", "btc", "ltc"} {
		mux.HandleFunc("GET /series/"+chain, func(w http.ResponseWriter, r *http.Request) {
			span := r.URL.Query().Get("range")
			d, ok := map[string]time.Duration{"": 15 * time.Minute, "15m": 15 * time.Minute, "1h": time.Hour, "24h": 24 * time.Hour, "7d": 7 * 24 * time.Hour, "30d": 30 * 24 * time.Hour, "1y": 365 * 24 * time.Hour}[span]
			if !ok {
				http.Error(w, "Unsupported range", 400)
				return
			}
			// Last observation in each bucket, not an invented average.
			step := max(int64(5000), d.Milliseconds()/300)
			rows, e := p.db.QueryContext(r.Context(), "SELECT max(at),values_json FROM samples WHERE chain=? AND at>=? GROUP BY at/? ORDER BY max(at)", chain, time.Now().Add(-d).UnixMilli(), step)
			if e != nil {
				http.Error(w, "History unavailable", 503)
				return
			}
			defer rows.Close()
			type sample struct {
				At     int64           `json:"at"`
				Values json.RawMessage `json:"values"`
			}
			out := []sample{}
			for rows.Next() {
				var v sample
				var raw []byte
				if rows.Scan(&v.At, &raw) != nil {
					http.Error(w, "Bad sample", 500)
					return
				}
				v.Values = raw
				out = append(out, v)
			}
			if rows.Err() != nil {
				http.Error(w, "History unavailable", 503)
				return
			}
			w.Header().Set("Cache-Control", "public, max-age=5")
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(out)
		})
	}
	for chain, hub := range map[string]*poolHub{"btc": eth.btc, "eth": eth} {
		mux.HandleFunc("GET /stream/"+chain, hub.streamClient)
	}
}

// One request in flight per client. A cursor outside the edit buffer gets
// a full snapshot. A slow browser cannot queue an unbounded list of frames.
func (h *poolHub) streamClient(w http.ResponseWriter, r *http.Request) {
	up := websocket.Upgrader{EnableCompression: true, HandshakeTimeout: 5 * time.Second}
	if origin := os.Getenv("TXSTREET_WEB_ORIGIN"); origin != "" {
		up.CheckOrigin = func(r *http.Request) bool { return r.Header.Get("Origin") == origin || r.Header.Get("Origin") == "" }
	}
	conn, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	m := traffic["btc"]
	if h.eth {
		m = traffic["eth"]
	}
	m.Active.Add(1)
	m.Opens.Add(1)
	defer m.Active.Add(-1)
	conn.SetReadLimit(32)
	for {
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, raw, e := conn.ReadMessage()
		if e != nil {
			return
		}
		since, e := strconv.ParseInt(string(raw), 10, 64)
		if e != nil || since < 0 {
			return
		}
		h.Lock()
		b := h.current
		if b == nil || h.eth && !h.canPublishLocked() {
			h.Unlock()
			return
		}
		var packet *Snapshot
		var full *poolResponse
		if b.at != since {
			packet, full = h.deliveryLocked(since)
		}
		h.Unlock()
		conn.SetWriteDeadline(time.Now().Add(12 * time.Second))
		if full != nil {
			frame, err := full.body.frame()
			if err != nil {
				return
			}
			e = conn.WritePreparedMessage(frame)
		} else {
			e = conn.WriteJSON(packet)
		}
		if e != nil {
			return
		}
		m.Frames.Add(1)
		if full != nil {
			m.Snapshots.Add(1)
		}
		if h.eth {
			time.Sleep(400 * time.Millisecond)
		} else {
			time.Sleep(750 * time.Millisecond)
		}
	}
}
