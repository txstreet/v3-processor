package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

const nonceBatch = 32

func quantityNonce(raw string) (uint64, error) {
	if !strings.HasPrefix(raw, "0x") {
		return 0, errors.New("missing Ethereum nonce")
	}
	n, err := strconv.ParseUint(raw[2:], 16, 53)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Pin all reads to one canonical hash. A load-balanced "latest" can return
// counts from different heads within one batch. Never treat a missing ID as 0.
func accountCounts(hash string, senders []string) (map[string]uint64, error) {
	return accountCountsAt(publicRPC, hash, senders)
}
func accountCountsAt(endpoint, hash string, senders []string) (map[string]uint64, error) {
	requests := make([]any, len(senders))
	tag := map[string]any{"blockHash": hash, "requireCanonical": true}
	for i, sender := range senders {
		requests[i] = map[string]any{"jsonrpc": "2.0", "id": i + 1, "method": "eth_getTransactionCount", "params": []any{sender, tag}}
	}
	payload, err := json.Marshal(requests)
	if err != nil {
		return nil, err
	}
	var results []struct {
		ID     int
		Result string
		Error  json.RawMessage
	}
	if err = read(endpoint, payload, &results); err != nil {
		return nil, err
	}
	counts := map[string]uint64{}
	for _, reply := range results {
		if reply.ID < 1 || reply.ID > len(senders) || len(reply.Error) > 0 {
			return nil, errors.New("invalid Ethereum nonce reply")
		}
		n, err := quantityNonce(reply.Result)
		if err != nil {
			return nil, err
		}
		counts[senders[reply.ID-1]] = n
	}
	if len(counts) != len(senders) || len(results) != len(senders) {
		return nil, errors.New("incomplete Ethereum nonce batch")
	}
	return counts, nil
}

func (h *poolHub) freshLocked() bool {
	return h.head != nil && time.Since(h.headChecked) < 25*time.Second && time.Since(time.Unix(h.head.Timestamp, 0)) < 60*time.Second
}

// One rate limiter per relay, shared by TxStreet Pool and TxCity.
// The stream and the head reader never wait on this mutex.
func (h *poolHub) verify(inv *inventory, senders []string, audit bool) error {
	for len(senders) > 0 {
		n := min(nonceBatch, len(senders))
		if err := h.verifyBatch(inv, senders[:n], audit); err != nil {
			return err
		}
		senders = senders[n:]
	}
	return nil
}

func (h *poolHub) verifyBatch(inv *inventory, senders []string, audit bool) error {
	h.checkMu.Lock()
	defer h.checkMu.Unlock()
	if delay := time.Until(h.nextBatch); delay > 0 {
		time.Sleep(delay)
	}
	h.Lock()
	if inv != h.local || !h.freshLocked() {
		h.Unlock()
		return errors.New("Ethereum head changed or unavailable")
	}
	hash := h.head.ID
	// A block or another feed may have resolved the sender while we backed off.
	batch := make([]string, 0, len(senders))
	now := time.Now().UnixMilli()
	for _, sender := range senders {
		if state, ok := inv.accounts[sender]; !ok || audit && now-state.checked >= 60000 {
			batch = append(batch, sender)
		}
	}
	h.Unlock()
	if len(batch) == 0 {
		return nil
	}
	h.nextBatch = time.Now().Add(time.Second)
	counts, err := liveRead(publicRPC, func(provider string) (map[string]uint64, error) {
		// Flashbots accepts five reads per batch. Leave the other senders in
		// the inventory for the next audit. The shared lock also covers TxCity.
		if provider == fallbackRPC {
			h.nextBatch = time.Now().Add(5 * time.Second)
			return accountCountsAt(provider, hash, batch[:min(5, len(batch))])
		}
		return accountCounts(hash, batch)
	})
	if err != nil {
		h.nextBatch = time.Now().Add(8 * time.Second)
		h.Lock()
		h.recoverUntil = time.Now().Add(30 * time.Second).UnixMilli()
		h.Unlock()
		return fmt.Errorf("nonce batch: %w", err)
	}
	h.Lock()
	defer h.Unlock()
	if inv != h.local {
		return errors.New("Ethereum chain changed during nonce check")
	}
	h.revision = max(h.revision+1, time.Now().UnixMilli())
	inv.advance(counts, h.revision)
	return nil
}

// Check the longest sender chains first. One canonical read can establish
// the floor of an entire sequence. Ties keep the upstream fee ordering.
// Sort a separate slice because the comparison endpoint shares this snapshot.
func prioritizeSupplement(s *Snapshot) *Snapshot {
	pending := append([]Tx(nil), s.Pending...)
	sizes := make(map[string]int)
	for _, tx := range pending {
		sizes[nonceKey(tx).sender]++
	}
	sort.SliceStable(pending, func(i, j int) bool {
		return sizes[nonceKey(pending[i]).sender] > sizes[nonceKey(pending[j]).sender]
	})
	return &Snapshot{At: s.At, Pending: pending}
}

// Share the normal audit batch. Reserve room for complete snapshot rows
// even when the secondary socket has a continuous stream of compact bids.
func (inv *inventory) extraSenders(senders []string, seen map[string]bool, budget int, now int64) []string {
	limit := min(nonceBatch, len(senders)+budget)
	if len(senders) >= limit {
		return senders
	}
	senders = inv.puddleSenders(senders, seen, min(limit, len(senders)+2))
	if len(senders) >= limit {
		return senders
	}
	if s := inv.supplement; s != nil && now-s.At <= 180000 {
		target := limit
		if limit-len(senders) > 1 && len(inv.early) > 0 {
			target--
		}
		for _, tx := range s.Pending {
			from := nonceKey(tx).sender
			if _, ok := inv.accounts[from]; !ok && !seen[from] {
				senders = append(senders, from)
				seen[from] = true
				if len(senders) >= target {
					break
				}
			}
		}
	}
	for _, tx := range inv.early {
		if len(senders) >= limit {
			break
		}
		if !seen[tx.From] {
			senders = append(senders, tx.From)
			seen[tx.From] = true
		}
	}
	return senders
}

// Keep half of each existing audit for the oldest unchecked accounts.
// Prioritize long queues missing their first nonce with the remaining slots.
// Only a canonical RPC result or a confirmed block can advance the floor.
func (inv *inventory) auditSenders(seen map[string]bool, now int64, budget int) []string {
	var old, gaps []string
	sizes := map[string]int{}
	for k := range inv.pool.senders {
		state, known := inv.accounts[k.sender]
		if !known || seen[k.sender] || now-state.checked < 60000 {
			continue
		}
		if sizes[k.sender] == 0 {
			old = append(old, k.sender)
			if inv.pool.senders[entryKey{k.sender, state.next}] == "" {
				gaps = append(gaps, k.sender)
			}
		}
		sizes[k.sender]++
	}
	older := func(a, b string) bool {
		x, y := inv.accounts[a].checked, inv.accounts[b].checked
		if x == y {
			return a < b
		}
		return x < y
	}
	sort.Slice(old, func(i, j int) bool { return older(old[i], old[j]) })
	sort.Slice(gaps, func(i, j int) bool {
		a, b := gaps[i], gaps[j]
		if sizes[a] == sizes[b] {
			return older(a, b)
		}
		return sizes[a] > sizes[b]
	})
	var chosen []string
	for _, list := range [][]string{gaps[:min(len(gaps), budget/2)], old} {
		for _, sender := range list {
			if len(chosen) >= budget {
				return chosen
			}
			if !seen[sender] {
				chosen = append(chosen, sender)
				seen[sender] = true
			}
		}
	}
	return chosen
}

// Check new arrivals first. Rotate through older senders to catch nonce
// changes that do not require an outgoing transaction (e.g. delegations).
func (h *poolHub) audit(done <-chan struct{}) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var lastAudit time.Time
	for {
		select {
		case <-done:
			return
		case now := <-ticker.C:
			h.Lock()
			inv := h.local
			seen := map[string]bool{}
			recovering := now.UnixMilli() < h.recoverUntil
			budget := nonceBatch
			if recovering {
				budget = 16
			}
			senders := inv.waitingSenders(budget)
			for _, sender := range senders {
				seen[sender] = true
			}
			liveCount := len(senders)
			if now.Sub(lastAudit) >= 10*time.Second && inv.pool != nil && liveCount < nonceBatch && !recovering {
				lastAudit = now
				senders = append(senders, inv.auditSenders(seen, now.UnixMilli(), min(8, nonceBatch-liveCount))...)
			}
			if h.coverage != nil && h.freshLocked() {
				inv.mergeEarly(now.UnixMilli())
			}
			// After a failed batch, the shared eight-second backoff still applies.
			// Ease back in without starving the snapshot for another two minutes.
			spare := 4
			if recovering {
				spare = min(1, max(0, 16-liveCount))
			}
			if len(senders) > 0 || (inv.pool != nil && !h.stream && (inv.supplement != nil || len(inv.early) > 0 || len(inv.puddle) > 0)) {
				senders = inv.extraSenders(senders, seen, spare, now.UnixMilli())
			}
			h.Unlock()
			if len(senders) > 0 {
				if err := h.verify(inv, senders, true); err != nil {
					fmt.Println("Ethereum account check:", err)
				} else {
					h.Lock()
					if inv == h.local && h.freshLocked() {
						inv.mergeVerified(time.Now().UnixMilli())
						if h.coverage != nil {
							inv.mergeEarly(time.Now().UnixMilli())
						}
					}
					h.Unlock()
				}
			}
		}
	}
}

func (h *poolHub) canPublishLocked() bool {
	// An unverified sender lives outside the book. A slow nonce check
	// must not erase every other sender from the street.
	return h.freshLocked()
}

// Rebuild after each batch. A confirmation can resolve a waiting sender
// while a request is in flight. Avoid spending the rate budget on it again.
func (inv *inventory) waitingSenders(budget int) []string {
	oldest := make(map[string]int64)
	live := make(map[string]bool)
	for k, tx := range inv.waiting {
		if !inv.snapshot[tx.ID] {
			live[k.sender] = true
		}
		if at, ok := oldest[k.sender]; !ok || tx.Seen < at {
			oldest[k.sender] = tx.Seen
		}
	}
	senders := make([]string, 0, len(oldest))
	for sender := range oldest {
		senders = append(senders, sender)
	}
	sort.Slice(senders, func(i, j int) bool {
		a, b := senders[i], senders[j]
		if oldest[a] == oldest[b] {
			return a < b
		}
		return oldest[a] < oldest[b]
	})
	// A cold snapshot can contain many batches of old accounts. Fast-track
	// senders with a bid outside it. Leave a quarter for oldest-first work
	// under sustained load, borrowing unused capacity in either direction.
	if len(senders) <= budget || len(live) == 0 || len(live) == len(senders) {
		return senders[:min(len(senders), budget)]
	}
	fast := min(len(live), budget-budget/4)
	chosen := make([]string, fast, budget)
	next := 0
	for _, sender := range senders {
		if live[sender] && next < fast {
			chosen[next] = sender
			next++
		} else if len(chosen) < budget {
			chosen = append(chosen, sender)
		}
		if next == fast && len(chosen) == budget {
			break
		}
	}
	return chosen
}
