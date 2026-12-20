package main

import (
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type Network struct {
	VSize    *uint64 `json:"vsize,omitempty"`
	At       int64   `json:"at"`
	Pending  uint64  `json:"pending"`
	Queued   uint64  `json:"queued"`
	Rate     float64 `json:"rate"`
	HalfHour float64 `json:"halfHour"`
	Hour     float64 `json:"hour"`
}

func metrics(chain string) (Network, bool) {
	var s Network
	if chain == "eth" {
		var price string
		var stats struct{ Pending, Queued string }
		if rpc("eth_gasPrice", []any{}, &price) != nil || price == "" || rpc("txpool_status", []any{}, &stats) != nil || stats.Pending == "" || stats.Queued == "" {
			return s, false
		}
		s.Rate = float64(num(price)) / 1e9
		s.Pending = num(stats.Pending)
		s.Queued = num(stats.Queued)
	} else {
		var pool struct{ Count, VSize *uint64 }
		var fees struct{ FastestFee, HalfHourFee, HourFee float64 }
		if read(explorerBase(chain)+"/mempool", nil, &pool) != nil || pool.Count == nil || read(explorerBase(chain)+"/v1/fees/recommended", nil, &fees) != nil || fees.FastestFee == 0 {
			return s, false
		}
		s.VSize = pool.VSize
		s.Pending = *pool.Count
		s.Rate = fees.FastestFee
		s.HalfHour = fees.HalfHourFee
		s.Hour = fees.HourFee
	}
	s.At = time.Now().UnixMilli()
	return s, true
}
func registerNetwork(mux *http.ServeMux) map[string]func() (Network, bool) {
	readers := map[string]func() (Network, bool){}
	registerMarket(mux)
	for _, chain := range []string{"eth", "btc", "ltc"} {
		var mu sync.Mutex
		var current Network
		readers[chain] = func() (Network, bool) {
			mu.Lock()
			defer mu.Unlock()
			if time.Since(time.UnixMilli(current.At)) > 30*time.Second {
				next, ok := metrics(chain)
				if !ok {
					return Network{}, false
				}
				current = next
			}
			return current, true
		}
		mux.HandleFunc("GET /stats/"+chain, func(w http.ResponseWriter, r *http.Request) {
			current, ok := readers[chain]()
			if !ok {
				http.Error(w, "No current estimate", 503)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(current)
		})
	}
	mux.HandleFunc("GET /eth/tx/{id}", ethTransaction)
	mux.HandleFunc("GET /{chain}/outspends/{id}", func(w http.ResponseWriter, r *http.Request) {
		chain, id := r.PathValue("chain"), r.PathValue("id")
		if (chain != "btc" && chain != "ltc") || !validHash(id) {
			http.Error(w, "Invalid request", 400)
			return
		}
		var rows []struct {
			Spent *bool   `json:"spent"`
			ID    string  `json:"txid,omitempty"`
			Vin   *uint64 `json:"vin,omitempty"`
		}
		if read(explorerBase(chain)+"/tx/"+id+"/outspends", nil, &rows) != nil || rows == nil {
			http.Error(w, "Spends unavailable", 502)
			return
		}
		for _, r := range rows {
			if r.Spent == nil || (*r.Spent && !validHash(r.ID)) {
				http.Error(w, "Invalid spend", 502)
				return
			}
		}
		lookupJSON(w, rows)
	})
	mux.HandleFunc("GET /{chain}/tx/{id}", func(w http.ResponseWriter, r *http.Request) {
		chain := r.PathValue("chain")
		if chain != "btc" && chain != "ltc" {
			http.NotFound(w, r)
			return
		}
		id := r.PathValue("id")
		if _, err := hex.DecodeString(id); len(id) != 64 || err != nil {
			http.NotFound(w, r)
			return
		}
		type Output struct {
			Script  string `json:"scriptpubkey_type,omitempty"`
			Address string `json:"scriptpubkey_address"`
			Value   uint64 `json:"value"`
		}
		var tx struct {
			Fee      uint64  `json:"fee"`
			Version  *int    `json:"version,omitempty"`
			Locktime *uint64 `json:"locktime,omitempty"`
			Size     *uint64 `json:"size,omitempty"`
			Weight   int     `json:"weight"`
			Status   struct {
				Confirmed bool   `json:"confirmed"`
				Height    uint64 `json:"block_height"`
				Hash      string `json:"block_hash"`
				Time      uint64 `json:"block_time"`
			} `json:"status"`
			ID     string `json:"txid"`
			Inputs []struct {
				Parent   string  `json:"txid,omitempty"`
				N        *uint64 `json:"vout,omitempty"`
				Sequence *uint64 `json:"sequence,omitempty"`
				Coinbase bool    `json:"is_coinbase,omitempty"`
				Previous *Output `json:"prevout"`
			} `json:"vin"`
			Outputs []Output `json:"vout"`
		}
		if err := read(explorerBase(chain)+"/tx/"+id, nil, &tx); err != nil || tx.ID != id {
			http.Error(w, "Detail unavailable", 502)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "private, max-age=10")
		json.NewEncoder(w).Encode(tx)
	})
	return readers
}
