package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestInventoryReconcile(t *testing.T) {
	now := time.Now().UnixMilli()
	local := newInventory()
	a := Tx{ID: "a", From: "0xA", Fee: 3}
	b := Tx{ID: "b", From: "0xa", Fee: 5}
	c := Tx{ID: "c", From: "0xc", Fee: 2}
	pool := local.refresh(&Snapshot{Pending: []Tx{a}}, now)
	pool.begin()
	local.observe(b, now+500)
	local.observe(c, now+1000)
	local.observe(c, now+8000)
	if pool.rows["c"].Seen != (now+1000)/1000 {
		t.Fatal("duplicate changed first seen")
	}
	cursor := pool.at
	local.refresh(&Snapshot{Pending: []Tx{a}, Queued: 3}, now+60000)
	if !pool.ids["b"] || !pool.ids["c"] || pool.ids["a"] || pool.queued != 3 || pool.packet(cursor, true).Base != 0 {
		t.Fatal("refresh lost observed transactions or reverted a replacement")
	}
	local.confirm(&Block{Rows: []Tx{a}}, now+65000)
	local.refresh(&Snapshot{Pending: []Tx{a, b}}, now+70000)
	if len(pool.ids) != 1 || !pool.ids["c"] {
		t.Fatal("stale snapshot revived confirmed nonce")
	}
	local.refresh(&Snapshot{}, now+evidenceTTL.Milliseconds()+9000)
	if len(pool.ids) != 0 || len(local.observed) != 0 || len(pool.senders) != 0 {
		t.Fatal("stale observation retained")
	}
}

func TestComparisonIsReadOnly(t *testing.T) {
	inv := newInventory()
	a := Tx{ID: "a", From: "a"}
	b := Tx{ID: "b", From: "b"}
	h := &poolHub{eth: true, local: inv, stream: true}
	h.current = inv.refresh(&Snapshot{Pending: []Tx{a}}, 100)
	inv.observe(b, 101)
	external := &Snapshot{At: 102, Pending: []Tx{b, {ID: "other", From: "a"}, {ID: "new", From: "c"}}}
	check := func() comparison {
		w := httptest.NewRecorder()
		h.compare(func() *Snapshot { return external })(w, httptest.NewRequest("GET", "/", nil))
		var c comparison
		if json.Unmarshal(w.Body.Bytes(), &c) != nil {
			t.Fatal(w.Body.String())
		}
		return c
	}
	c := check()
	if c.Local != 2 || c.PublicShared != 1 || c.Public != 1 || c.Tatum != 3 || c.Unchecked != 1 || c.TatumShared != 1 || c.Conflicts != 1 || len(h.current.rows) != 2 || !h.current.ids["a"] {
		t.Fatal(c)
	}
	inv.accounts["c"] = accountState{next: 1}
	if c := check(); c.Unchecked != 0 || c.Consumed != 1 {
		t.Fatal(c)
	}
	external = nil
	if check().TatumAt != 0 {
		t.Fatal("missing provider presented as live")
	}
}

func TestDualSnapshot(t *testing.T) {
	a := Tx{ID: "a", From: "A", Fee: 2}
	b := Tx{ID: "b", From: "B", Fee: 1}
	newer := Tx{ID: "new", From: "a", Fee: 3}
	h := &poolHub{local: newInventory(), ready: make(chan struct{}),
		fetch:      func() (*Snapshot, error) { return &Snapshot{Pending: []Tx{a}, Queued: 9}, nil },
		supplement: func() *Snapshot { return &Snapshot{Pending: []Tx{a, b, newer}, Queued: 1} }}
	pool, err := h.rebase(true)
	if err != nil || !pool.ids["b"] || !pool.ids["new"] || pool.ids["a"] || pool.queued != 9 || len(h.local.snapshot) != 1 || len(pool.packet(0, true).Pending) != 2 {
		t.Fatal("inconsistent merged snapshot")
	}
	h.accept([]*Block{{Rows: []Tx{b}}}, false)
	h.fetch = func() (*Snapshot, error) { return nil, http.ErrServerClosed }
	pool, err = h.rebase(false)
	if err != nil || pool.ids["b"] || !pool.ids["new"] || h.stream {
		t.Fatal("fallback revived a mined nonce")
	}
	h.supplement = func() *Snapshot { return nil }
	if _, err = h.rebase(false); err == nil {
		t.Fatal("outage reported as data")
	}
}
