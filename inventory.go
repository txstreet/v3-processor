package main

import (
	"strings"
	"time"
)

// Absence from one upstream is not proof that a transaction was dropped.
const evidenceTTL = 15 * time.Minute

type accountState struct {
	next    uint64
	checked int64
}

type inventory struct {
	early      map[string]Tx
	puddle     map[entryKey]Tx
	supplement *Snapshot
	pool       *book
	observed   map[string]int64
	accounts   map[string]accountState
	snapshot   map[string]bool
	// New socket and primary snapshot senders wait here until their confirmed nonce is known.
	waiting map[entryKey]Tx
}

func newInventory() *inventory {
	return &inventory{puddle: make(map[entryKey]Tx), early: map[string]Tx{}, observed: make(map[string]int64), accounts: make(map[string]accountState), waiting: make(map[entryKey]Tx)}
}

func nonceKey(tx Tx) entryKey { return entryKey{strings.ToLower(tx.From), tx.Nonce} }

func preferred(tx, old Tx) bool {
	return feeCap(tx) > feeCap(old) || feeCap(tx) == feeCap(old) && tipCap(tx) > tipCap(old)
}

func (inv *inventory) stage(tx Tx, now int64) {
	key := nonceKey(tx)
	if _, ok := inv.accounts[key.sender]; ok {
		inv.observe(tx, now)
		return
	}
	if old, ok := inv.waiting[key]; !ok || preferred(tx, old) {
		tx.Seen = now / 1000
		inv.waiting[key] = tx
	}
}

func (inv *inventory) observe(tx Tx, now int64) {
	b := inv.pool
	key := nonceKey(tx)
	if state, ok := inv.accounts[key.sender]; ok {
		if key.nonce < state.next {
			return
		}
		tx.AccountNonce = &state.next
	}
	if b.ids[tx.ID] {
		if old := b.rows[tx.ID]; old.Rounded && !tx.Rounded {
			if nonceKey(old) != key {
				return
			}
			tx.Seen = old.Seen
			b.put(tx)
		}
		inv.observed[tx.ID] = max(inv.observed[tx.ID], now)
		return
	}
	if prior := b.senders[key]; prior != "" {
		if tx.Rounded && !b.rows[prior].Rounded || (tx.Rounded == b.rows[prior].Rounded && !preferred(tx, b.rows[prior])) {
			return
		}
		delete(inv.observed, prior)
	}
	if tx.Seen == 0 {
		tx.Seen = now / 1000
	}
	inv.observed[tx.ID] = now
	b.put(tx)
}

func feeCap(t Tx) float64 {
	if t.Cap != nil {
		return *t.Cap
	}
	return t.Fee
}
func tipCap(t Tx) float64 {
	if t.Priority != nil {
		return *t.Priority
	}
	return t.Fee
}

func (inv *inventory) refresh(s *Snapshot, now int64) *book {
	return inv.refreshSnapshot(s, now, false)
}

func (inv *inventory) refreshSnapshot(s *Snapshot, now int64, verify bool) *book {
	if inv.pool == nil {
		inv.pool = newBook(true, &Snapshot{}, now)
	}
	b := inv.pool
	b.full = nil
	b.at = max(b.at+1, now)
	b.baseline = now
	b.queued = s.Queued
	cutoff := now - evidenceTTL.Milliseconds()
	inv.snapshot = make(map[string]bool, len(s.Pending))
	for _, tx := range s.Pending {
		inv.snapshot[tx.ID] = true
		if b.ids[tx.ID] {
			inv.observed[tx.ID] = now
		}
	}
	for id, at := range inv.observed {
		if at <= cutoff {
			b.remove(id)
			delete(inv.observed, id)
		}
	}
	for _, tx := range s.Pending {
		if verify {
			inv.stage(tx, now)
		} else {
			inv.observe(tx, now)
		}
	}
	b.floor = b.at
	b.edits = nil
	return b
}

// A consumed nonce invalidates every smaller nonce, even if we missed the
// corresponding blocks. This includes reverted transactions and replacements.
// A delayed account response must never roll back a more recent block.
func (inv *inventory) advance(counts map[string]uint64, now int64) {
	for sender, next := range counts {
		inv.accounts[sender] = accountState{max(next, inv.accounts[sender].next), now}
	}
	b := inv.pool
	if b == nil {
		return
	}
	b.begin()
	b.sweep(inv.accounts, inv.observed)
	for key, tx := range inv.waiting {
		if _, ok := inv.accounts[key.sender]; ok {
			delete(inv.waiting, key)
			inv.observe(tx, now)
		}
	}
}

func (inv *inventory) confirm(block *Block, now int64) {
	counts := map[string]uint64{}
	for _, tx := range block.Rows {
		key := nonceKey(tx)
		counts[key.sender] = max(counts[key.sender], key.nonce+1)
	}
	inv.advance(counts, now)
	// Keep floors for active accounts and late notifications. Unknown senders
	// must pass another RPC check after eviction.
	active := map[string]bool{}
	if inv.pool != nil {
		for key := range inv.pool.senders {
			active[key.sender] = true
		}
	}
	for sender, state := range inv.accounts {
		if !active[sender] && now-state.checked > evidenceTTL.Milliseconds() {
			delete(inv.accounts, sender)
		}
	}
}

func (b *book) sweep(accounts map[string]accountState, observed map[string]int64) {
	changed := false
	for key, id := range b.senders {
		if _, known := accounts[key.sender]; !known {
			continue
		}
		state := accounts[key.sender]
		if key.nonce < state.next {
			if !changed {
				b.begin()
				changed = true
			}
			b.remove(id)
			delete(observed, id)
		} else if tx := b.rows[id]; tx.AccountNonce == nil || *tx.AccountNonce != state.next {
			if !changed {
				b.begin()
				changed = true
			}
			tx.AccountNonce = &state.next
			b.put(tx)
		}
	}
}
