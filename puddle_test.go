package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPuddleDecode(t *testing.T) {
	fields := `{"txid":"` + strings.Repeat("a", 64) + `","from":"` + strings.Repeat("b", 40) + `","to":null,"data":"a9059cbb","nonce":0,"gas_limit":55000,"value":"12345678901234567890",`
	tx, ok := decodePuddle([]byte(fields + `"chain_id":1,"max_fee_per_gas":1000000000,"max_priority_fee_per_gas":20000000}`))
	if !ok || tx.Amount != "12345678901234567890" || tx.Nonce != 0 || tx.Gas != 55000 || *tx.Cap != 1 || *tx.Priority != 0.02 || tx.Selector != "0xa9059cbb" || tx.To != "" {
		t.Fatal(tx)
	}
	tx, ok = decodePuddle([]byte(fields + `"gas_price":"3000000000"}`))
	if !ok || tx.Fee != 3 || tx.Cap != nil {
		t.Fatal(tx)
	}
	for _, tail := range []string{`"chain_id":137,"gas_price":"1"}`, `"max_fee_per_gas":-1}`, `"gas_price":"1.2"}`, `"gas_price":null}`} {
		if _, ok := decodePuddle([]byte(fields + tail)); ok {
			t.Fatal(tail)
		}
	}
}

func TestPuddleSharedInventory(t *testing.T) {
	now := time.Now()
	at := now.UnixMilli()
	inv := newInventory()
	b := inv.refresh(&Snapshot{}, at)
	h := &poolHub{eth: true, local: inv, current: b, head: &Block{Timestamp: now.Unix()}, headChecked: now, coverage: &coverageWindow{puddleEnabled: true}}
	tx := Tx{ID: "id", From: "a", Nonce: 4, Amount: "12", Fee: 3}
	h.puddleEvent(tx, at)
	h.earlyEvent(cityEvent{remove: []string{"id"}}, at)
	if len(inv.puddle) != 1 || len(inv.waiting) > 0 || len(b.ids) > 0 {
		t.Fatal("incorrect quarantine")
	}
	inv.advance(map[string]uint64{"a": 4}, at)
	inv.mergeEarly(at)
	h.puddleEvent(tx, at+1)
	if len(b.rows) != 1 || len(inv.puddle) > 0 || b.rows["id"].Rounded || !h.packetLocked(0).Stream {
		t.Fatal("missing verified row or fallback")
	}
	inv.confirm(&Block{Rows: []Tx{tx}}, at+2)
	h.puddleEvent(tx, at+3)
	if len(b.ids) != 0 {
		t.Fatal("revived mined transaction")
	}
	h.coverage.puddleAt = at - 30000
	if h.puddleLiveLocked() {
		t.Fatal("stale backup")
	}
}

func TestPuddleOverlap(t *testing.T) {
	c := &coverageWindow{}
	c.note("one", 1000, "puddle")
	c.note("one", 20000, "publicnode")
	c.note("two", 15000, "txcity")
	c.note("two", 14000, "puddle")
	c.note("three", 20000, "puddle")
	c.block(&Block{Timestamp: 20, Rows: []Tx{{ID: "one"}, {ID: "two"}, {ID: "three"}}})
	r := c.report()
	if r.Puddle != 2 || r.PuddleExtra != 1 || r.Extra != 1 || r.Public != 0 {
		t.Fatal(r)
	}
}

func TestPuddleDenied(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Puddle-Key") != "fixture" || r.URL.RawQuery != "" {
			t.Error("unexpected authentication")
		}
		w.WriteHeader(403)
	}))
	defer srv.Close()
	_, stop := new(poolHub).puddleSession("ws"+strings.TrimPrefix(srv.URL, "http"), "fixture", nil)
	if !stop {
		t.Fatal("retrying access denial")
	}
}

func TestPuddleIndependentEvidence(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	at := now.UnixMilli()
	inv := newInventory()
	h := &poolHub{eth: true, local: inv, head: &Block{Timestamp: now.Unix()}, headChecked: time.Now()}
	tx := Tx{ID: "puddle", From: "a", Nonce: 7, Fee: 2}
	h.puddleEvent(tx, at)
	h.current = inv.refreshSnapshot(&Snapshot{}, at+1000, true)
	inv.mergeEarly(at + 180000)
	if len(inv.puddle) != 1 || len(h.current.rows) > 0 {
		t.Fatal("lost or leaked during warmup")
	}
	inv.advance(map[string]uint64{"a": 7}, at+181000)
	inv.mergeEarly(at + 181000)
	inv.refreshSnapshot(&Snapshot{}, at+300000, true)
	inv.supplement = &Snapshot{At: at + 301000, Pending: []Tx{{ID: "lower", From: "a", Nonce: 7, Fee: 1}}}
	inv.mergeVerified(at + 301000)
	if !h.current.ids[tx.ID] || len(h.current.ids) != 1 {
		t.Fatal("snapshot displaced puddle")
	}
	cursor := h.current.at
	h.puddleEvent(tx, at+600000)
	if h.current.at != cursor || h.current.rows[tx.ID].Seen != at/1000 {
		t.Fatal("repeat generated a new arrival")
	}
	inv.refreshSnapshot(&Snapshot{}, at+1000000, true)
	if !h.current.ids[tx.ID] {
		t.Fatal("repeat evidence ignored")
	}
	inv.refreshSnapshot(&Snapshot{}, at+1600000, true)
	if h.current.ids[tx.ID] {
		t.Fatal("expired candidate retained")
	}
}

func TestPuddleCheckBudget(t *testing.T) {
	inv := newInventory()
	for i, from := range []string{"old", "chain", "chain", "new"} {
		inv.puddle[entryKey{from, uint64(i)}] = Tx{From: from, Seen: int64(i + 1)}
	}
	inv.supplement = &Snapshot{At: 10000, Pending: []Tx{{From: "snapshot"}}}
	inv.early["compact"] = Tx{From: "city"}
	batch := inv.extraSenders([]string{"primary"}, map[string]bool{"primary": true}, 4, 10000)
	if strings.Join(batch, ",") != "primary,chain,old,snapshot,city" {
		t.Fatal(batch)
	}
	if n := len(inv.extraSenders(nil, map[string]bool{}, 1, 10000)); n != 1 {
		t.Fatal(n)
	}
}
