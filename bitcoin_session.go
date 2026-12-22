package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

// Only the socket loop writes the inventory. The HTTP reader never holds the
// hub lock. Record the final state of each ID touched during a download, even
// a removal for an ID we have not seen yet.
type bitcoinChanges map[string]bool

func (changes bitcoinChanges) note(msg btcMessage) {
	if changes == nil || msg.Changes == nil {
		return
	}
	c := msg.Changes
	for _, id := range c.Added {
		changes[id] = true
	}
	for _, id := range c.Removed {
		changes[id] = false
	}
	for _, id := range c.Mined {
		changes[id] = false
	}
}

func (changes bitcoinChanges) reconcile(s *Snapshot) map[string]bool {
	ids := make(map[string]bool, len(s.IDs))
	for _, id := range s.IDs {
		ids[id] = true
	}
	for id, exists := range changes {
		if exists {
			ids[id] = true
		} else {
			delete(ids, id)
		}
	}
	return ids
}

// Projected rows downloaded before the first inventory are provisional.
// Never publish a row unless its ID survived the full membership check.
func (h *poolHub) seedBitcoin(b *book, ids map[string]bool) {
	b.ids = ids
	for id := range b.rows {
		if !ids[id] {
			delete(b.rows, id)
		}
	}
	for id, tx := range h.btcRows {
		if ids[id] {
			if existing, ok := b.rows[id]; !ok || (len(existing.Parents) == 0 && len(tx.Parents) > 0) {
				b.rows[id] = tx
			}
		}
	}
	b.begin()
	b.baseline = b.at
	b.floor = b.at
	b.edits = nil
}

func (h *poolHub) bitcoinBook(s *Snapshot) *book {
	b := newBook(false, s, time.Now().UnixMilli())
	h.seedBitcoin(b, b.ids)
	h.btcRows = b.rows
	return b
}

func (h *poolHub) confirmBitcoin(head *Block) {
	h.Lock()
	defer h.Unlock()
	if h.btcHead != nil && h.btcHead.ID == head.ID {
		return
	}
	h.btcHead = head
	if h.current != nil {
		removeConfirmed(h.current, head)
	}
}
func removeConfirmed(b *book, head *Block) {
	if head == nil {
		return
	}
	changed := false
	for _, tx := range head.Rows {
		if b.ids[tx.ID] {
			if !changed {
				b.begin()
				changed = true
			}
			b.remove(tx.ID)
		}
	}
}

// A disconnected book is display-only. A retry cannot renew its lifetime.
// Send a new cursor so clients with a matching live cursor see stream=false.
func (h *poolHub) pauseBitcoinLocked(now time.Time) {
	h.stream = false
	if h.current != nil && h.btcExpiry.IsZero() {
		h.btcExpiry = time.UnixMilli(h.current.at).Add(45 * time.Second)
		h.current.begin()
	}
	if h.bitcoinExpiredLocked(now) {
		h.current = nil
	}
}
func (h *poolHub) bitcoinExpiredLocked(now time.Time) bool {
	return !h.btcExpiry.IsZero() && !now.Before(h.btcExpiry)
}

// Use part of a long reconnect delay for a fresh membership check. Never
// extend the delay, pretend the snapshot is streaming, or replace a detailed
// street with IDs alone. A cold start needs the socket to price its first rows.
func (h *poolHub) refreshBitcoinSnapshot(ctx context.Context) {
	s, err := h.btcFetch(ctx)
	if err != nil || ctx.Err() != nil {
		return
	}
	h.Lock()
	defer h.Unlock()
	if h.stream {
		return
	}
	b := h.bitcoinBook(s)
	removeConfirmed(b, h.btcHead)
	if len(b.ids) > 0 && len(b.rows) == 0 {
		// None of the previous fees still apply. Invalidate the old
		// display even if the remaining grace period has not expired.
		h.current = nil
		return
	}
	h.btcExpiry = time.Now().Add(45 * time.Second)
	h.publishLocked(b, false)
}

func (h *poolHub) runBitcoin() {
	var nextRefresh time.Time
	delay := time.Second
	for {
		started := time.Now()
		err := h.session()
		h.Lock()
		wasLive := h.stream
		h.pauseBitcoinLocked(time.Now())
		// Release cold-start HTTP waiters even if the first attempt failed.
		h.publishLocked(h.current, false)
		cached := len(h.btcRows) > 0
		idle := h.idleLocked()
		if idle {
			h.ready = nil
			h.current = nil
			h.btcRows = nil
			h.btcExpiry = time.Time{}
		}
		h.Unlock()
		if idle {
			return
		}
		if err != nil {
			fmt.Println("Bitcoin stream reconnect:", err)
		}
		if wasLive && time.Since(started) > time.Minute {
			delay = time.Second
		}
		retryAt := time.Now().Add(delay)
		if cached && delay >= 8*time.Second && time.Now().After(nextRefresh) {
			nextRefresh = time.Now().Add(30 * time.Second)
			ctx, cancel := context.WithDeadline(context.Background(), retryAt)
			h.refreshBitcoinSnapshot(ctx)
			cancel()
		}
		time.Sleep(time.Until(retryAt))
		delay = min(20*time.Second, delay*2)
	}
}

type btcResult struct {
	snapshot *Snapshot
	err      error
}

func (h *poolHub) bitcoinSession(c *websocket.Conn) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan btcResult, 1)
	var changes bitcoinChanges
	startAudit := func() {
		changes = bitcoinChanges{}
		go func() {
			s, err := h.btcFetch(ctx)
			result <- btcResult{s, err}
		}()
	}
	// Subscribe before fetching. Read continuously, including while the
	// initial download and the five-minute audits are in flight.
	startAudit()
	b := newBook(false, &Snapshot{}, 0)
	var last uint64
	page, pages := 0, 8
	started := time.Now()
	lastChange := started
	var nextAudit time.Time
	published, sequenced := false, false
	failures := 0
	for !h.idle() {
		var msg btcMessage
		deadline := time.Now().Add(35 * time.Second)
		if limit := lastChange.Add(45 * time.Second); limit.Before(deadline) {
			deadline = limit
		}
		c.SetReadDeadline(deadline)
		if err := c.ReadJSON(&msg); err != nil {
			return err
		}
		now := time.Now()
		if msg.Changes != nil {
			sequenced = true
			lastChange = now
		}
		if now.Sub(lastChange) > 45*time.Second {
			return errors.New("Bitcoin inventory updates stalled")
		}
		if changes == nil && !now.Before(nextAudit) {
			startAudit()
		}
		changes.note(msg)
		advance := page >= 0 && msg.Projection != nil && msg.Projection.Index == page && msg.Projection.BlockTransactions != nil
		if page >= 0 && len(msg.Blocks) > 0 {
			pages = min(8, len(msg.Blocks))
		}
		if advance {
			page++
		}
		finish := page >= 0 && (page >= pages || now.Sub(started) > 20*time.Second)
		if finish {
			page = -1
		}

		// Apply the current frame before the audit, so an arrival or removal
		// racing the HTTP response wins regardless of scheduling.
		var ids map[string]bool
		select {
		case r := <-result:
			if r.err != nil {
				failures++
				if b.baseline == 0 && failures > 1 {
					return fmt.Errorf("Bitcoin inventory: %w", r.err)
				}
				if b.baseline == 0 {
					nextAudit = now.Add(2 * time.Second)
				} else {
					nextAudit = now.Add(30 * time.Second)
				}
			} else {
				failures = 0
				ids = changes.reconcile(r.snapshot)
				nextAudit = now.Add(5 * time.Minute)
			}
			changes = nil
		default:
		}
		h.Lock()
		err := b.bitcoin(msg, &last)
		if err == nil && ids != nil {
			if b.baseline == 0 {
				h.seedBitcoin(b, ids)
			} else {
				b.auditBitcoin(ids)
			}
			removeConfirmed(b, h.btcHead)
		}
		ready := err == nil && !published && page < 0 && b.baseline != 0 && sequenced
		if ready && ids == nil {
			removeConfirmed(b, h.btcHead)
		}
		if ready && (len(b.rows) > 0 || len(b.ids) == 0) {
			b.edits = nil
			b.floor = b.at
			h.btcRows = b.rows
			h.btcExpiry = time.Time{}
			published = true
			h.publishLocked(b, true)
		}
		h.Unlock()
		if err != nil {
			return err
		}
		if !published && now.Sub(started) > 75*time.Second {
			return errors.New("Bitcoin seed missing transaction details")
		}
		if msg.Changes != nil && h.incoming != nil {
			for _, id := range msg.Changes.Added {
				h.arrival(arrival{At: now.UnixMilli(), ID: id})
			}
		}
		if advance || finish {
			c.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.WriteJSON(map[string]any{"track-mempool-block": page}); err != nil {
				return err
			}
		}
	}
	return nil
}
