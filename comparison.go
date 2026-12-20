package main

import (
	"encoding/json"
	"net/http"
	"time"
)

type comparison struct {
	Coverage       *coverageReport `json:"coverage,omitempty"`
	At             int64           `json:"at"`
	Local          int             `json:"local"`
	PublicAt       int64           `json:"publicAt"`
	Public         int             `json:"public"`
	PublicShared   int             `json:"publicShared"`
	TatumAt        int64           `json:"tatumAt,omitempty"`
	Tatum          int             `json:"tatum"`
	TatumShared    int             `json:"tatumShared"`
	Conflicts      int             `json:"conflicts"`
	Consumed       int             `json:"consumed"`
	Unchecked      int             `json:"unchecked"`
	PuddleChecking int             `json:"puddleChecking"`
	PuddleVerified int             `json:"puddleVerified"`
	Checking       int             `json:"checking"`
}

// Compare by hash. A competing nonce is useful evidence, not another seat.
// The external request and response encoding stay outside the stream lock.
func (h *poolHub) compare(snapshot func() *Snapshot) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		other := snapshot()
		h.Lock()
		b := h.current
		if (!h.stream && !h.puddleLiveLocked()) || b == nil || b != h.local.pool {
			h.Unlock()
			http.Error(w, "Local stream unavailable", 503)
			return
		}
		result := comparison{Coverage: h.coverage.report(), At: time.Now().UnixMilli(), Local: len(b.ids), PublicAt: b.baseline, Public: len(h.local.snapshot)}
		result.Checking = len(h.local.waiting)
		result.PuddleChecking = len(h.local.puddle)
		if h.coverage != nil && h.coverage.puddleEnabled {
			for id := range b.ids {
				if h.coverage.first[id].puddle > 0 {
					result.PuddleVerified++
				}
			}
		}
		for id := range h.local.snapshot {
			if b.ids[id] {
				result.PublicShared++
			}
		}
		if other != nil {
			result.TatumAt = other.At
			result.Tatum = len(other.Pending)
			for _, tx := range other.Pending {
				if b.ids[tx.ID] {
					result.TatumShared++
				} else if b.senders[nonceKey(tx)] != "" {
					result.Conflicts++
				} else if state, ok := h.local.accounts[nonceKey(tx).sender]; !ok {
					result.Unchecked++
				} else if tx.Nonce < state.next {
					result.Consumed++
				}
			}
		}
		h.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
	}
}
