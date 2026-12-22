package main

import (
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// One request for all streets. Keep the cache and failure cooldown independent
// of the fee estimates so a rate limit never blocks chain data.
type quote struct {
	ID      string    `json:"id"`
	Price   float64   `json:"current_price"`
	Cap     float64   `json:"market_cap,omitempty"`
	Volume  float64   `json:"total_volume,omitempty"`
	Supply  float64   `json:"circulating_supply,omitempty"`
	Updated time.Time `json:"last_updated"`
}

func registerMarket(mux *http.ServeMux) {
	var mu sync.Mutex
	var next time.Time
	var cached map[string]quote
	mux.HandleFunc("GET /market", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if time.Now().After(next) {
			next = time.Now().Add(2 * time.Minute)
			var quotes []quote
			if read("https://api.coingecko.com/api/v3/coins/markets?vs_currency=usd&ids=bitcoin,ethereum,litecoin,monero,bitcoin-cash", nil, &quotes) == nil {
				cached = map[string]quote{}
				for _, q := range quotes {
					chain := map[string]string{"bitcoin": "btc", "ethereum": "eth", "litecoin": "ltc", "monero": "xmr", "bitcoin-cash": "bch"}[q.ID]
					if chain != "" && q.Price > 0 && !q.Updated.IsZero() {
						cached[chain] = q
					}
				}
			}
		}
		out := map[string]quote{}
		for chain, q := range cached {
			if age := time.Since(q.Updated); age >= -time.Minute && age < 15*time.Minute {
				out[chain] = q
			}
		}
		mu.Unlock()
		if len(out) == 0 {
			http.Error(w, "Quotes unavailable", 503)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(out)
	})
}
