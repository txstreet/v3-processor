package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Bound historical work independently of street polling. Cache only while
// the head is unchanged so a reorg invalidates every cached confirmation.
type xmrRecords struct {
	sync.Mutex
	busy   int
	tip    string
	blocks []*xmrBlock
}

func containsXMR(rows []xmrRow, id string) bool {
	for _, r := range rows {
		if r.ID == id {
			return true
		}
	}
	return false
}
func (b *xmrBlock) matches(kind, id string) bool {
	if kind == "block" {
		return b.ID == id
	}
	return containsXMR(b.Rows, id)
}

func (f *xmrFeed) record(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	kind, id := r.PathValue("kind"), r.PathValue("id")
	if (kind != "tx" && kind != "block") || !xmrID(id) {
		http.Error(w, "Invalid Monero record", 400)
		return
	}
	p := f.refresh()
	if p == nil {
		http.Error(w, "Monero feed unavailable", 503)
		return
	}
	write := func(b *xmrBlock, pending []xmrRow) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(struct {
			Block   *xmrBlock `json:"block"`
			Pending []xmrRow  `json:"pending"`
			Tip     uint64    `json:"tipHeight"`
		}{b, pending, p.Block.Height})
	}
	if p.Block.matches(kind, id) {
		write(&p.Block, nil)
		return
	}
	if kind == "tx" && containsXMR(p.Pending, id) {
		write(&p.Block, p.Pending)
		return
	}

	c := &f.records
	c.Lock()
	if c.tip != p.Block.ID {
		c.tip = p.Block.ID
		c.blocks = nil
	}
	for _, b := range c.blocks {
		if b.matches(kind, id) {
			c.Unlock()
			write(b, nil)
			return
		}
	}
	if c.busy >= 2 {
		c.Unlock()
		http.Error(w, "Retry later", 503)
		return
	}
	c.busy++
	c.Unlock()
	defer func() { c.Lock(); c.busy--; c.Unlock() }()

	f.mu.Lock()
	nodes := append([]xmrNode(nil), f.nodes...)
	first := f.active
	f.mu.Unlock()
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	for i := 0; i < len(nodes) && ctx.Err() == nil; i++ {
		n := nodes[(first+i)%len(nodes)]
		if time.Now().Before(n.retry) {
			continue
		}
		attempt, stop := context.WithTimeout(ctx, 6*time.Second)
		b := n.historical(attempt, &p.Block, kind, id)
		stop()
		if b == nil {
			continue
		}
		c.Lock()
		if c.tip == p.Block.ID && len(b.Rows) <= 1000 {
			if len(c.blocks) >= 16 {
				c.blocks = c.blocks[1:]
			}
			c.blocks = append(c.blocks, b)
		}
		c.Unlock()
		write(b, nil)
		return
	}
	http.Error(w, "Monero record unavailable", 502)
}

func (n xmrNode) historical(ctx context.Context, tip *xmrBlock, kind, id string) *xmrBlock {
	var info xmrInfo
	if n.get(ctx, "get_info", struct{}{}, &info) != nil || info.Status != "OK" || !info.Synchronized || info.Nettype != "mainnet" || info.Tip != tip.ID || info.Height != tip.Height+1 {
		return nil
	}
	hash, height := id, uint64(0)
	if kind == "tx" {
		var result struct {
			Status string
			Txs    []struct {
				ID     string `json:"tx_hash"`
				Pool   bool   `json:"in_pool"`
				Height uint64 `json:"block_height"`
			}
		}
		if n.get(ctx, "get_transactions", map[string]any{"txs_hashes": []string{id}, "prune": true}, &result) != nil || result.Status != "OK" || len(result.Txs) != 1 {
			return nil
		}
		t := result.Txs[0]
		if t.ID != id || t.Pool || t.Height == 0 || t.Height >= tip.Height {
			return nil
		}
		height, hash = t.Height, ""
	}
	// The snapshot adapter requires a capacity. The UI omits the comparison
	// for past blocks because the historical weight limit is not available.
	b, err := n.readBlock(ctx, height, hash, tip.Limit, map[string]xmrRow{})
	if err != nil || b.Height >= tip.Height || (b.Height+1 == tip.Height && b.ID != tip.Parent) || !b.matches(kind, id) {
		return nil
	}
	return b
}
