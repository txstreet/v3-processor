package main

import (
	"strings"
	"time"
)

// Shared by all viewers. Keep at most 15 minutes of raw arrival timestamps
// and a rolling window of linked block outcomes. No transaction payloads.
type observationTimes struct{ public, city, puddle int64 }

// Kept off the public comparison endpoint. Shared lag is the average delay
// after the earliest local receipt, including zero for ties and winners.
type timingStat struct {
	Only   int   `json:"only"`
	First  int   `json:"first"`
	Shared int   `json:"shared"`
	Lag    int64 `json:"lagMs"`
}
type timings [3]timingStat

func (out *timings) add(t observationTimes, cutoff int64) {
	times := [3]int64{t.public, t.city, t.puddle}
	earliest, n, winners := cutoff, 0, 0
	for i, at := range times {
		if at <= 0 || at >= cutoff || at < cutoff-evidenceTTL.Milliseconds() {
			times[i] = 0
			continue
		}
		n++
		if at < earliest {
			earliest = at
			winners = 1
		} else if at == earliest {
			winners++
		}
	}
	for i, at := range times {
		if at == 0 {
			continue
		}
		if n == 1 {
			out[i].Only++
			continue
		}
		out[i].Shared++
		out[i].Lag += at - earliest
		if at == earliest && winners == 1 {
			out[i].First++
		}
	}
}
func (c *coverageWindow) timing() map[string]timingStat {
	if c == nil {
		return nil
	}
	var sums timings
	for _, b := range c.blocks {
		for i, v := range b.times {
			sums[i].Only += v.Only
			sums[i].First += v.First
			sums[i].Shared += v.Shared
			sums[i].Lag += v.Lag
		}
	}
	return map[string]timingStat{"PublicNode": sums[0], "TxCity": sums[1], "Puddle": sums[2]}
}

type coverageBlock struct {
	times       timings
	ID          string `json:"-"`
	Total       int    `json:"total"`
	Public      int    `json:"public"`
	City        int    `json:"city"`
	Puddle      int    `json:"puddle"`
	PuddleExtra int    `json:"puddleExtra"`
	Extra       int    `json:"extra"`
}
type coverageReport struct {
	coverageBlock
	Blocks        int   `json:"blocks"`
	PuddleAt      int64 `json:"puddleAt"`
	PuddleEnabled bool  `json:"puddleEnabled"`
	CityEnabled   bool  `json:"cityEnabled"`
	CityAt        int64 `json:"cityAt"`
}
type coverageWindow struct {
	first                      map[string]observationTimes
	started, cityAt, puddleAt  int64
	cityEnabled, puddleEnabled bool
	blocks                     []coverageBlock
}

func (c *coverageWindow) note(id string, at int64, source string) {
	if c == nil {
		return
	}
	if c.first == nil {
		c.first = map[string]observationTimes{}
		c.started = at
	}
	t, known := c.first[id]
	if !known && len(c.first) >= 100000 {
		return
	}
	if source == "puddle" {
		c.puddleAt = at
		if t.puddle == 0 {
			t.puddle = at
		}
	} else if source == "txcity" {
		c.cityAt = at
		if t.city == 0 {
			t.city = at
		}
	} else if t.public == 0 {
		t.public = at
	}
	c.first[id] = t
}
func (c *coverageWindow) block(b *Block) {
	if c == nil || c.first == nil {
		return
	}
	if n := len(c.blocks); n > 0 && c.blocks[n-1].ID != b.Parent {
		c.blocks = nil
	}
	cutoff := b.Timestamp * 1000
	if cutoff < c.started+12000 {
		return
	}
	row := coverageBlock{ID: b.ID, Total: len(b.Rows)}
	for _, tx := range b.Rows {
		t := c.first[tx.ID]
		row.times.add(t, cutoff)
		lower := cutoff - evidenceTTL.Milliseconds()
		pn := t.public > 0 && t.public >= lower && t.public < cutoff
		if pn {
			row.Public++
		}
		city := t.city > 0 && t.city >= lower && t.city < cutoff
		if t.puddle > 0 && t.puddle >= lower && t.puddle < cutoff {
			row.Puddle++
			if !city && !pn {
				row.PuddleExtra++
			}
		}
		if city {
			row.City++
			if !pn {
				row.Extra++
			}
		}
	}
	c.blocks = append(c.blocks, row)
	if len(c.blocks) > 120 {
		c.blocks = c.blocks[1:]
	}
	for id, t := range c.first {
		if max(t.public, t.city, t.puddle) < cutoff-evidenceTTL.Milliseconds() {
			delete(c.first, id)
		}
	}
}
func (c *coverageWindow) report() *coverageReport {
	if c == nil {
		return nil
	}
	r := &coverageReport{Blocks: len(c.blocks), CityAt: c.cityAt, PuddleAt: c.puddleAt, CityEnabled: c.cityEnabled, PuddleEnabled: c.puddleEnabled}
	for _, b := range c.blocks {
		r.Total += b.Total
		r.Public += b.Public
		r.City += b.City
		r.Extra += b.Extra
		r.Puddle += b.Puddle
		r.PuddleExtra += b.PuddleExtra
	}
	return r
}

// A secondary feed cannot delete a full transaction or override a confirmed
// nonce. Only consume spare sender checks on the normal audit schedule.
func (h *poolHub) earlyEvent(e cityEvent, at int64) {
	var tx Tx
	if e.add != nil {
		if t, ok := e.add.decode(); ok && t.Seen >= at/1000-120 && t.Seen <= at/1000+60 {
			tx = t
		}
	}
	h.Lock()
	inv := h.local
	b := h.current
	if tx.ID != "" {
		h.coverage.note(tx.ID, at, "txcity")
	}
	if b != nil && b == inv.pool && h.freshLocked() {
		for _, id := range e.remove {
			id = strings.ToLower(id)
			if inv.early[id].Rounded {
				delete(inv.early, id)
			}
			if b.rows[id].Rounded {
				b.begin()
				b.remove(id)
				delete(inv.observed, id)
			}
		}
		if tx.ID != "" && !b.ids[tx.ID] && inv.early[tx.ID].ID == "" && len(inv.early) < cityLimit {
			tx.Seen = at / 1000
			if _, ok := inv.accounts[tx.From]; ok {
				b.begin()
				inv.observe(tx, at)
			} else {
				inv.early[tx.ID] = tx
			}
		}
	}
	h.Unlock()
	if tx.ID != "" {
		h.arrival(arrival{At: at, ID: tx.ID, Source: "txcity"})
	}
}
func (inv *inventory) mergeEarly(now int64) {
	if inv.pool == nil {
		return
	}
	inv.mergePuddle(now)
	started := false
	for id, tx := range inv.early {
		if inv.pool.ids[id] && (tx.Rounded || !inv.pool.rows[id].Rounded) || tx.Seen < now/1000-120 {
			delete(inv.early, id)
			continue
		}
		if _, ok := inv.accounts[tx.From]; !ok {
			continue
		}
		if !started {
			inv.pool.begin()
			started = true
		}
		inv.observe(tx, tx.Seen*1000)
		delete(inv.early, id)
	}
	for id, tx := range inv.pool.rows {
		if tx.Rounded && tx.Seen < now/1000-120 {
			if !started {
				inv.pool.begin()
				started = true
			}
			inv.pool.remove(id)
			delete(inv.observed, id)
		}
	}
}

const cityRetry = 30 * time.Second
