package main

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Separate, on-demand provider views. Never merge a partial list into the
// primary inventory. Use a shared time bucket because the bare URL is cached for hours.
type cityCoin struct {
	Tx, Chain, Bh string
	S             int
	Spb, Lpb      *float64
	Tot           json.Number
	T             float64
	F             uint64
	E             struct {
		OpReturn bool `json:"op_return"`
	}
}

func cityCoins(chain string) ([]cityCoin, error) {
	var rows []cityCoin
	url := fmt.Sprintf("https://api.txcity.io/static/live/pendingTxs-%s?t=%d", strings.ToUpper(chain), time.Now().Unix()/10)
	if err := read(url, nil, &rows); err != nil {
		return nil, err
	}
	if rows == nil || len(rows) > 10000 {
		return nil, fmt.Errorf("unexpected city inventory")
	}
	ids := map[string]bool{}
	for _, r := range rows {
		if !validHash(r.Tx) || ids[r.Tx] || r.S < 1 || r.S > 32000000 || r.Bh != "" || r.Chain != "" && !strings.EqualFold(r.Chain, chain) {
			return nil, fmt.Errorf("invalid city transaction")
		}
		ids[r.Tx] = true
	}
	return rows, nil
}
func cityInventory(chain string, rows []cityCoin) (*Snapshot, error) {
	n := len(rows)
	s := &Snapshot{Total: n, Detailed: &n}
	for _, r := range rows {
		rate := r.Spb
		if chain == "ltc" {
			rate = r.Lpb
		}
		value, ok := new(big.Rat).SetString(r.Tot.String())
		if !ok || value.Sign() < 0 || rate == nil || *rate < 0 || chain != "bch" && r.S > 1000000 {
			return nil, fmt.Errorf("invalid city amount or rate")
		}
		value.Mul(value, big.NewRat(100000000, 1))
		if !value.IsInt() {
			return nil, fmt.Errorf("invalid city precision")
		}
		t := Tx{ID: r.Tx, Amount: value.Num().String(), Rounded: true, Fee: *rate, VSize: float64(r.S), Size: min(5, 1+r.S/150)}
		if r.T > 1e12 {
			t.Seen = int64(r.T) / 1000
		}
		if r.E.OpReturn && chain != "ltc" {
			t.Activity = "op-return"
		}
		s.Pending = append(s.Pending, t)
		s.IDs = append(s.IDs, t.ID)
	}
	return s, nil
}
func registerCityPools(mux *http.ServeMux, xmr *xmrFeed) {
	for _, chain := range []string{"btc", "bch", "ltc"} {
		pool := cachedSnapshot("txcity", 10*time.Second, func() (*Snapshot, error) {
			rows, err := cityCoins(chain)
			if err != nil {
				return nil, err
			}
			return cityInventory(chain, rows)
		})
		mux.Handle("GET /city/"+chain, serveSnapshot(pool))
	}
	var mu sync.Mutex
	var last time.Time
	var rows []cityCoin
	mux.HandleFunc("GET /city/xmr", func(w http.ResponseWriter, r *http.Request) {
		p := xmr.refresh()
		if p == nil {
			http.Error(w, "Monero unavailable", 503)
			return
		}
		mu.Lock()
		if time.Since(last) >= 10*time.Second {
			rows, _ = cityCoins("xmr")
			last = time.Now()
		}
		list := rows
		mu.Unlock()
		out := *p
		out.Stats = map[string]any{"Pending source": "TxCity"}
		for k, v := range p.Stats {
			if !strings.HasPrefix(k, "Pool ") && !strings.HasPrefix(k, "New pending") && !strings.HasPrefix(k, "Median fee") && k != "Pending source" {
				out.Stats[k] = v
			}
		}
		out.Pending = nil
		if list != nil {
			confirmed := map[string]bool{}
			for _, t := range p.Block.Rows {
				confirmed[t.ID] = true
			}
			out.Pending = []xmrRow{}
			for _, t := range list {
				if confirmed[t.Tx] {
					continue
				}
				if t.F == 0 {
					out.Pending = nil
					break
				}
				out.Pending = append(out.Pending, xmrRow{ID: t.Tx, Size: t.S, Fee: float64(t.F) / 1000 / float64(t.S), Paid: xmrMoney(t.F), Atomic: t.F, Seen: int64(t.T)})
			}
			if out.Pending != nil {
				xmrPoolStats(&out)
			}
		}
		lookupJSON(w, out)
	})
}
