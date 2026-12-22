package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestAnchoredCounts(t *testing.T) {
	old := client
	t.Cleanup(func() { client = old })
	client = &http.Client{Transport: mockFunc(func(req *http.Request) (*http.Response, error) {
		var batch []struct {
			Method string
			Params []any
		}
		if err := json.NewDecoder(req.Body).Decode(&batch); err != nil {
			t.Fatal(err)
		}
		if len(batch) != 2 || batch[0].Method != "eth_getTransactionCount" || batch[1].Params[0] != "b" {
			t.Fatal(batch)
		}
		tag := batch[0].Params[1].(map[string]any)
		if tag["blockHash"] != "head" || tag["requireCanonical"] != true {
			t.Fatal(tag)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`[{"id":2,"result":"0x10"},{"id":1,"result":"0x0"}]`))}, nil
	})}
	counts, err := accountCounts("head", []string{"a", "b"})
	if err != nil || counts["b"] != 16 || counts["a"] != 0 {
		t.Fatal(counts, err)
	}
}

func TestIncompleteCountsAreNotZeros(t *testing.T) {
	for _, input := range []string{
		`[{"id":1,"result":"0x0"}]`,
		`[{"id":1,"result":"0x2"},{"id":1,"result":"0x1"}]`,
		`[{"id":1,"result":"0x2"},{"id":2,"error":{"code":-1}}]`,
		`[{"id":2,"result":"xyz"},{"id":1,"result":"0x2"}]`,
	} {
		responses(t, input)
		if _, err := accountCounts("head", []string{"a", "b"}); err == nil {
			t.Fatal(input)
		}
	}
}

func TestNonceSweepAndDelayedNotification(t *testing.T) {
	now := time.Now().UnixMilli()
	inv := newInventory()
	b := inv.refresh(&Snapshot{}, now)
	for _, tx := range []Tx{{ID: "old", From: "A", Nonce: 3}, {ID: "competitor", From: "a", Nonce: 7}, {ID: "future", From: "a", Nonce: 9}} {
		inv.stage(tx, now)
	}
	if len(b.ids) > 0 {
		t.Fatal("unchecked pending data published")
	}
	inv.advance(map[string]uint64{"a": 3}, now)
	cur := b.at
	inv.confirm(&Block{Rows: []Tx{{ID: "other", From: "A", Nonce: 7, Execution: "Reverted"}, {ID: "lower", From: "a", Nonce: 4}}}, now+1)
	inv.advance(map[string]uint64{"a": 6}, now+2)
	inv.stage(Tx{ID: "delayed", From: "A", Nonce: 5, Fee: 100}, now+3)
	delta := b.packet(cur, true)
	if len(delta.Removed) != 2 || delta.Total != 1 || len(delta.Pending) != 1 || delta.Pending[0].ID != "future" || *delta.Pending[0].AccountNonce != 8 {
		t.Fatal(delta)
	}
	if len(inv.observed) != 1 || len(inv.waiting) != 0 {
		t.Fatal("leaked state")
	}
	inv.refresh(&Snapshot{Pending: []Tx{{ID: "late", From: "a", Nonce: 7}}}, now+4)
	if b.ids["late"] {
		t.Fatal("stale snapshot revived a consumed nonce")
	}
}

func TestHashLinkedRecoveryAndReset(t *testing.T) {
	first := &Block{ID: "1", Height: 1}
	middle := &Block{ID: "2", Height: 2, Parent: "1", Rows: []Tx{{ID: "tx", From: "a", Nonce: 6}}}
	last := &Block{ID: "3", Height: 3, Parent: "2", Timestamp: time.Now().Unix()}
	h := &poolHub{local: newInventory()}
	h.current = h.local.refresh(&Snapshot{Pending: []Tx{{ID: "replaced", From: "a", Nonce: 6}}}, 1)
	branch, reset, err := linkedHeads(first, last, func(hash string) (*Block, error) {
		if hash != "2" {
			t.Fatal(hash)
		}
		return middle, nil
	})
	if err != nil || reset || len(branch) != 2 || branch[0] != middle {
		t.Fatal(branch, reset, err)
	}
	h.accept(branch, reset)
	if len(h.current.ids) != 0 || h.head != last {
		t.Fatal("missed confirmation")
	}
	if _, _, err = linkedHeads(first, last, func(string) (*Block, error) { return first, nil }); err == nil {
		t.Fatal("wrong parent accepted")
	}
	stale := h.local
	replacement := &Block{ID: "3b", Height: 3, Timestamp: time.Now().Unix()}
	branch, reset, err = linkedHeads(last, replacement, nil)
	if err != nil || !reset {
		t.Fatal("missing fork reset")
	}
	h.accept(branch, reset)
	if h.current != nil || h.local == stale || h.local.accounts["a"].next != 0 {
		t.Fatal("orphan state survived")
	}
	if h.verify(stale, []string{"a"}, false) == nil {
		t.Fatal("stale inventory accepted")
	}
	_, reset, err = linkedHeads(first, &Block{Height: 20}, nil)
	if !reset || err != nil {
		t.Fatal("unbounded history walk")
	}
}

func TestCachedTatumRecheckedAtNewHead(t *testing.T) {
	h := &poolHub{local: newInventory(), readHead: func(headHint) {}}
	h.accept([]*Block{{ID: "1", Timestamp: time.Now().Unix()}}, false)
	s := &Snapshot{At: time.Now().UnixMilli(), SnapshotAt: 1, Total: 2, Pending: []Tx{{ID: "old", From: "a", Nonce: 1}, {ID: "next", From: "a", Nonce: 2}}}
	responses(t, `[{"id":1,"result":"0x1"}]`)
	h.fetch = func() (*Snapshot, error) { return nil, http.ErrServerClosed }
	h.supplement = func() *Snapshot { return s }
	h.ready = make(chan struct{})
	b, err := h.rebase(false)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.ids) != 0 || len(h.local.supplement.Pending) != 2 {
		t.Fatal("fallback published before nonce verification")
	}
	if err := h.verify(h.local, []string{"a"}, false); err != nil {
		t.Fatal(err)
	}
	h.local.mergeVerified(time.Now().UnixMilli())
	first := b.packet(0, false)
	if first == nil || first.Total != 2 || *first.Pending[0].AccountNonce != 1 {
		t.Fatal(first)
	}
	h.accept([]*Block{{ID: "2", Timestamp: time.Now().Unix(), Rows: []Tx{{ID: "other", From: "a", Nonce: 1}}}}, false)
	b, err = h.rebase(false)
	if err != nil {
		t.Fatal(err)
	}
	next := b.packet(0, false)
	if next == nil || next.Total != 1 || next.At <= first.At || next.Pending[0].ID != "next" || *next.Pending[0].AccountNonce != 2 || s.Pending[0].AccountNonce != nil {
		t.Fatal(next)
	}
	h.headChecked = time.Now().Add(-time.Minute)
	if _, err := h.rebase(false); err == nil {
		t.Fatal("snapshot without a fresh head")
	}
}

func TestIncludedRPCObjectsAreNotPending(t *testing.T) {
	responses(t, `{"result":{"pending":{"a":{"0":{"blockHash":"included"},"1":{"blockNumber":"0x10"}}},"queued":{}}}`)
	s, err := ethPool()
	if err != nil || s.Total != 0 {
		t.Fatal(err, s)
	}
}

func TestDelayedSenderDoesNotHideVerifiedBook(t *testing.T) {
	now := time.Now()
	inv := newInventory()
	h := &poolHub{eth: true, local: inv, head: &Block{ID: "parent", Timestamp: now.Unix()}, headChecked: now, stream: true}
	inv.advance(map[string]uint64{"a": 2}, now.UnixMilli())
	h.current = inv.refreshSnapshot(&Snapshot{Pending: []Tx{
		{ID: "ok", From: "a", Nonce: 2}, {ID: "spent", From: "a", Nonce: 1}, {ID: "waiting", From: "B", Nonce: 5},
	}}, now.Add(-time.Minute).UnixMilli(), true)
	p := h.packetLocked(0)
	if !h.canPublishLocked() || p.Checking != 1 || p.Total != 1 || p.Pending[0].ID != "ok" || p.HeadID != "parent" {
		t.Fatal(p)
	}
	h.accept([]*Block{{ID: "child", Timestamp: now.Unix(), Rows: []Tx{{ID: "ok", From: "a", Nonce: 2}, {ID: "previous", From: "b", Nonce: 4}}}}, false)
	next := h.packetLocked(p.At)
	if next.Base != p.At || next.HeadID != "child" || next.Checking != 0 || next.Total != 1 || len(next.Removed) != 1 || next.Removed[0] != "ok" || next.Pending[0].ID != "waiting" {
		t.Fatal(next)
	}
	h.headChecked = now.Add(-time.Minute)
	if h.canPublishLocked() {
		t.Fatal("stale head published")
	}
}

func TestAuditPriority(t *testing.T) {
	inv := newInventory()
	for i := range nonceBatch + 2 {
		inv.stage(Tx{ID: "x", From: string(rune('一' + i))}, int64(1000+i*1000))
	}
	inv.stage(Tx{ID: "y", From: "一", Nonce: 1}, 100000)
	batch := inv.waitingSenders(nonceBatch)
	if len(batch) != nonceBatch || batch[0] != "一" || batch[nonceBatch-1] != string(rune('一'+nonceBatch-1)) {
		t.Fatal(batch)
	}
	snapshot := &Snapshot{At: 1234, Pending: []Tx{
		{ID: "one", From: "one"}, {ID: "first", From: "Long"}, {ID: "second", From: "long", Nonce: 1},
		{ID: "third", From: "third"}, {ID: "fourth", From: "fourth"},
	}}
	inv.supplement = prioritizeSupplement(snapshot)
	inv.early["city"] = Tx{From: "city"}
	senders := inv.extraSenders([]string{"one"}, map[string]bool{"one": true}, 4, 2000)
	if strings.Join(senders, ",") != "one,long,third,fourth,city" || snapshot.Pending[0].ID != "one" {
		t.Fatal(senders)
	}
	if len(inv.extraSenders(batch, map[string]bool{}, 4, 2000)) != nonceBatch {
		t.Fatal("exceeded live budget")
	}
	if len(inv.extraSenders(nil, map[string]bool{}, 1, 200000)) != 1 {
		t.Fatal("early feed starved")
	}
}

func TestAuditPrioritizesLeadingGapsWithinExistingBudget(t *testing.T) {
	inv := newInventory()
	inv.refresh(&Snapshot{}, 1)
	for i, s := range []string{"old", "regular", "short", "long", "live", "fresh"} {
		inv.accounts[s] = accountState{next: 1, checked: int64(i + 1)}
		n := uint64(1)
		if i > 1 {
			n = 2
		}
		for j := 0; j <= i; j++ {
			inv.pool.put(Tx{ID: s + string(rune('a'+j)), From: s, Nonce: n + uint64(j)})
		}
	}
	inv.accounts["fresh"] = accountState{next: 1, checked: 99999}
	seen := map[string]bool{"live": true}
	got := inv.auditSenders(seen, 100000, 2)
	if len(got) != 2 || got[0] != "long" || got[1] != "old" || !seen["long"] || !seen["old"] || seen["short"] {
		t.Fatal(got, seen)
	}
	if inv.accounts["long"].next != 1 {
		t.Fatal("guessed nonce")
	}
}

func TestSnapshotBacklogDoesNotStarveLiveSenders(t *testing.T) {
	inv := newInventory()
	seed := &Snapshot{}
	for i := range 320 {
		s := "seed" + string(rune('一'+i))
		seed.Pending = append(seed.Pending, Tx{ID: s, From: s})
	}
	inv.refreshSnapshot(seed, 1000, true)
	for i := range 8 {
		s := "stream" + string(rune('一'+i))
		inv.stage(Tx{ID: s, From: s}, 2000)
	}
	// A new nonce from a snapshot sender promotes the whole sequence once.
	inv.stage(Tx{ID: "next", From: seed.Pending[319].From, Nonce: 1}, 2000)
	batch := inv.waitingSenders(nonceBatch)
	counts := map[string]uint64{}
	for _, s := range batch {
		counts[s] = 0
	}
	if len(counts) != nonceBatch || len(inv.pool.ids) != 0 {
		t.Fatal(batch)
	}
	inv.advance(counts, 3000)
	if !inv.pool.ids["next"] || len(inv.pool.ids) != nonceBatch+1 {
		t.Fatal("lost sequence")
	}
	for i := range 8 {
		if !inv.pool.ids["stream"+string(rune('一'+i))] {
			t.Fatal("fresh sender stuck behind snapshot")
		}
	}
	for i := range 50 {
		s := "burst" + string(rune('一'+i))
		inv.stage(Tx{ID: s, From: s}, 4000)
	}
	for _, limit := range []int{16, 32} {
		old := 0
		batch := inv.waitingSenders(limit)
		for _, s := range batch {
			if strings.HasPrefix(s, "seed") {
				old++
			}
		}
		if len(batch) != limit || old != limit/4 {
			t.Fatal(batch)
		}
	}
}
