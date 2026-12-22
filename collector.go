package main

import (
	"encoding/json"
	"log"
	"math"
	"math/big"
	"sort"
	"time"
)

type observedPool map[string]entryKey
type arrivalSample struct {
	at    int64
	count int
}
type collector struct {
	arrivals []arrivalSample
	*processor
	chain    string
	previous observedPool
	head     string
	blocks   []*Block
}

func (p *processor) collector(chain string) (*collector, error) {
	c := &collector{processor: p, chain: chain, previous: observedPool{}}
	rows, err := p.db.Query("SELECT id FROM active WHERE chain=?", chain)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		c.previous[id] = entryKey{}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	err = p.db.QueryRow("SELECT coalesce((SELECT hash FROM heads WHERE chain=?),'')", chain).Scan(&c.head)
	return c, err
}

// Do not restore old membership into the live pool. Compare the first fresh
// inventory against the last committed checkpoint, preserving first_ms.
func (c *collector) record(at int64, b *Block, pool observedPool, stats map[string]float64) error {
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.Prepare("INSERT INTO events(at,chain,kind,id,detail) VALUES(?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	event := func(kind, id, detail string) error { _, e := stmt.Exec(at, c.chain, kind, id, detail); return e }
	var window []arrivalSample
	if pool != nil {
		added := 0
		stats["pending"] = float64(len(pool))
		byNonce := map[entryKey]string{}
		for id, k := range pool {
			if k.sender != "" {
				byNonce[k] = id
			}
			if _, ok := c.previous[id]; ok {
				continue
			}
			if _, err = tx.Exec("INSERT INTO active VALUES(?,?,?)", c.chain, id, at); err != nil {
				return err
			}
			added++
			if err = event("observed", id, ""); err != nil {
				return err
			}
		}
		for _, point := range c.arrivals {
			if point.at >= at-60000 {
				window = append(window, point)
			}
		}
		window = append(window, arrivalSample{at, added})
		if elapsed := at - window[0].at; elapsed >= 5000 {
			count := 0
			for _, point := range window[1:] {
				count += point.count
			}
			stats["arrivals"] = float64(count) * 1000 / float64(elapsed)
		}
		for id, key := range c.previous {
			if _, ok := pool[id]; ok {
				continue
			}
			kind := "absent"
			replacement := byNonce[key]
			if replacement != "" {
				kind = "replaced"
			}
			if _, err = tx.Exec("DELETE FROM active WHERE chain=? AND id=?", c.chain, id); err != nil {
				return err
			}
			if err = event(kind, id, replacement); err != nil {
				return err
			}
		}
	}
	if b != nil && b.ID != c.head {
		if c.head != "" && b.Parent != c.head {
			if err = event("discontinuity", b.ID, c.head); err != nil {
				return err
			}
		}
		// Observed inclusion is tied to a hash, never asserted as finality.
		ids := make([]string, len(b.Rows))
		for i, r := range b.Rows {
			ids[i] = r.ID
		}
		detail, e := json.Marshal(map[string]any{"height": b.Height, "parent": b.Parent, "time": b.Timestamp, "ids": ids})
		if e != nil {
			return e
		}
		if err = event("block", b.ID, string(detail)); err != nil {
			return err
		}
		if _, err = tx.Exec("INSERT OR REPLACE INTO heads VALUES(?,?,?,?)", c.chain, b.ID, b.Height, at); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(stats)
	if err != nil {
		return err
	}
	if _, err = tx.Exec("INSERT INTO samples VALUES(?,?,?)", c.chain, at, string(raw)); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	c.arrivals = window
	if pool != nil {
		c.previous = pool
	}
	if b != nil {
		c.head = b.ID
	}
	return nil
}
func medianValue(v []float64) float64 { sort.Float64s(v); return (v[len(v)/2] + v[(len(v)-1)/2]) / 2 }
func (c *collector) blockStats(b *Block, values map[string]float64) {
	if b == nil {
		return
	}
	if len(c.blocks) == 0 || c.blocks[0].ID != b.ID {
		if len(c.blocks) > 0 && c.blocks[0].ID != b.Parent {
			c.blocks = nil
		}
		c.blocks = append([]*Block{b}, c.blocks...)
		c.blocks = c.blocks[:min(12, len(c.blocks))]
	}
	values["height"] = float64(b.Height)
	values["age"] = math.Max(0, float64(time.Now().Unix()-b.Timestamp))
	values["tx"] = float64(len(b.Rows))
	values["used"] = float64(b.Used)
	values["limit"] = float64(b.Limit)
	if b.Bytes > 0 {
		values["bytes"] = float64(b.Bytes) / 1000
	}
	if b.Limit > 0 {
		values["load"] = 100 * float64(b.Used) / float64(b.Limit)
	}
	rates := make([]float64, 0, len(b.Rows))
	senders := map[string]bool{}
	var receipts, ops, transfers, blobs, auth int
	for _, r := range b.Rows {
		rates = append(rates, r.Fee)
		if r.From != "" {
			senders[r.From] = true
		}
		if r.Used > 0 {
			receipts++
		}
		ops += r.Operations
		transfers += r.Transfers
		blobs += r.Blobs
		auth += r.Authorizations
	}
	if len(rates) > 0 {
		values["median"] = medianValue(rates)
		values["high"] = rates[len(rates)-1]
	}
	if c.chain == "eth" {
		values["base"] = b.BaseFee
		values["senders"] = float64(len(senders))
		values["receipts"] = float64(receipts)
		values["blobs"] = float64(blobs)
		values["authorizations"] = float64(auth)
		if receipts == len(b.Rows) {
			values["operations"] = float64(ops)
			values["transfers"] = float64(transfers)
		}
		if b.Limit > 1 {
			values["target"] = float64(b.Limit / 2)
			base := big.NewInt(int64(math.Round(b.BaseFee * 1e9)))
			target := int64(b.Limit / 2)
			delta := new(big.Int).Mul(base, big.NewInt(int64(b.Used)-target))
			delta.Quo(delta, big.NewInt(target)).Quo(delta, big.NewInt(8))
			if b.Used > uint64(target) && delta.Sign() == 0 {
				delta.SetInt64(1)
			}
			values["next"] = float64(base.Add(base, delta).Int64()) / 1e9
			values["gasDiff"] = 100 * (float64(b.Used)/values["target"] - 1)
		}
	} else {
		if b.Difficulty > 0 {
			values["difficulty"] = b.Difficulty
		}
		period := uint64(210000)
		if c.chain == "ltc" {
			period = 840000
		}
		values["halving"] = float64(period - b.Height%period)
	}
	if b.ConfirmedTPS > 0 {
		values["tps"] = b.ConfirmedTPS
	}
	var sizes, counts, intervals []float64
	var total int
	for i, block := range c.blocks {
		sizes = append(sizes, float64(block.Used))
		counts = append(counts, float64(len(block.Rows)))
		if i > 0 {
			delta := c.blocks[i-1].Timestamp - block.Timestamp
			if delta <= 0 {
				return
			}
			intervals = append(intervals, float64(delta))
			total += len(c.blocks[i-1].Rows)
		}
	}
	values["typical"] = medianValue(counts)
	values["usage"] = medianValue(sizes)
	if len(intervals) > 0 {
		values["interval"] = medianValue(intervals)
		if b.ConfirmedTPS == 0 {
			values["tps"] = float64(total) / float64(b.Timestamp-c.blocks[len(c.blocks)-1].Timestamp)
		}
	}
}

func (h *poolHub) observations() observedPool {
	h.Lock()
	defer h.Unlock()
	if h.current == nil || !h.btcExpiry.IsZero() || h.eth && !h.canPublishLocked() {
		return nil
	}
	ids := make(observedPool, len(h.current.ids))
	for id := range h.current.ids {
		var k entryKey
		if h.eth {
			k = nonceKey(h.current.rows[id])
		}
		ids[id] = k
	}
	return ids
}

func (p *processor) collect(chain string, h *poolHub, ltc func() *Snapshot, head func() (*Block, error), fee func() (Network, bool)) {
	c, err := p.collector(chain)
	if err != nil {
		log.Fatal(err)
	}
	// A slow fee provider must not stall collection.
	estimates := make(chan Network, 1)
	go func() {
		for {
			if n, ok := fee(); ok {
				estimates <- n
			}
			time.Sleep(31 * time.Second)
		}
	}()
	var last Network
	var projectCursor int64
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case last = <-estimates:
		default:
		}
		stats := map[string]float64{}
		if time.Since(time.UnixMilli(last.At)) < 90*time.Second {
			stats["fee"] = last.Rate
			if chain == "eth" {
				stats["queued"] = float64(last.Queued)
			} else {
				if last.VSize != nil {
					stats["vsize"] = float64(*last.VSize) / 1e6
				}
				if last.HalfHour > 0 {
					stats["half"] = last.HalfHour
				}
				if last.Hour > 0 {
					stats["hour"] = last.Hour
				}
			}
		}
		var pool observedPool
		var b *Block
		if chain == "eth" {
			h.Lock()
			if h.freshLocked() {
				b = h.head
			}
			h.Unlock()
			if cursor, e := p.saveProjects(h.projects, projectCursor); e != nil {
				log.Println("project write:", e)
			} else {
				projectCursor = cursor
			}
		} else {
			if current, e := head(); e == nil {
				b = current
			}
		}
		if h != nil {
			if chain == "btc" && b != nil {
				h.confirmBitcoin(b)
			}
			pool = h.observations()
		} else if s := ltc(); s != nil {
			pool = make(observedPool, len(s.IDs))
			for _, id := range s.IDs {
				pool[id] = entryKey{}
			}
		}
		c.blockStats(b, stats)
		if err := c.record(time.Now().UnixMilli(), b, pool, stats); err != nil {
			log.Println(chain, "storage failed:", err)
		} else {
			noteSample(chain, b, pool)
		}
		<-ticker.C
	}
}
