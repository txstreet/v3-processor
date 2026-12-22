package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestPending(t *testing.T) {
	id := "0x" + strings.Repeat("a", 64)
	responses(t, `{"result":{"pending":{"x":{"3":{"hash":"`+id+`","from":"x","nonce":"0x3","value":"0x1","gasPrice":"0x3b9aca00","gas":"0x5208"}}},"queued":{"y":{"5":{},"6":{}}}}}`, `{"result":{"pending":{}}}`)
	s, err := ethPool()
	if err != nil || s.Total != 1 || s.Queued != 2 || s.Pending[0].Fee != 1 || s.Pending[0].Nonce != 3 {
		t.Fatal(err, s)
	}
	if _, err = ethPool(); err == nil {
		t.Fatal("accepted partial snapshot")
	}
}
func TestPoolDelta(t *testing.T) {
	b := newBook(false, &Snapshot{IDs: []string{"a", "b"}}, 10)
	b.begin()
	b.remove("a")
	b.put(Tx{ID: "c"})
	s := b.packet(10, true)
	if s.Base != 10 || s.Total != 2 || len(s.IDs) != 1 || s.IDs[0] != "c" || len(s.Removed) != 1 || s.Removed[0] != "a" {
		t.Fatal(s)
	}
}
func TestSenderReplacementAndConfirmation(t *testing.T) {
	b := newBook(true, &Snapshot{Pending: []Tx{{ID: "a", From: "wallet", Nonce: 4}}}, 12)
	b.begin()
	b.put(Tx{ID: "b", From: "wallet", Nonce: 4})
	update := b.packet(12, true)
	if update.Total != 1 || len(update.Removed) != 1 || update.Removed[0] != "a" || len(update.Pending) != 1 || update.Pending[0].ID != "b" {
		t.Fatal(update)
	}
	h := &poolHub{eth: true, current: b, local: newInventory()}
	h.local.pool = b
	h.accept([]*Block{{Rows: []Tx{{ID: "a", From: "wallet", Nonce: 4}}}}, false)
	if len(b.ids) != 0 || len(b.senders) != 0 {
		t.Fatal("competing nonce still pending")
	}
}
func TestBitcoinNeedsOnlyInventoryForBaseline(t *testing.T) {
	id := strings.Repeat("a", 64)
	responses(t, `["`+id+`"]`)
	s, err := readBitcoinIDs(t.Context(), client)
	if err != nil || s.Total != 1 || s.IDs[0] != id || s.Blocks != nil {
		t.Fatal(s, err)
	}
}

func TestBitcoinReconnectRevalidatesCachedRows(t *testing.T) {
	h := &poolHub{}
	live := h.bitcoinBook(&Snapshot{IDs: []string{"kept", "mined", "gone"}})
	for _, id := range []string{"kept", "mined", "gone"} {
		live.put(Tx{ID: id, VSize: 140, Fee: 12.5})
	}
	live.remove("gone")
	rebased := h.bitcoinBook(&Snapshot{IDs: []string{"kept", "new", "gone"}})
	p := rebased.packet(0, false)
	if p.Stream || p.Total != 3 || len(p.Pending) != 1 || *p.Detailed != 1 || p.Pending[0].ID != "kept" || p.Pending[0].Fee != 12.5 {
		t.Fatal(p)
	}
	if len(rebased.edits) != 0 || len(live.rows) != 2 {
		t.Fatal("rebase was recorded as a new arrival or changed the old inventory")
	}
}

func TestBitcoinProjectionLifecycle(t *testing.T) {
	id := strings.Repeat("b", 64)
	b := newBook(false, &Snapshot{IDs: []string{id}}, 1)
	var last uint64
	send := func(raw string) error {
		var msg btcMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			t.Fatal(err)
		}
		return b.bitcoin(msg, &last)
	}
	if err := send(`{"projected-block-transactions":{"index":0,"sequence":12,"blockTransactions":[["` + id + `",501,125.25,78,4,0,123]]}}`); err != nil {
		t.Fatal(err)
	}
	if b.rows[id].Fee != 4 || b.rows[id].Seen != 123 {
		t.Fatal(b.rows)
	}
	since := b.at
	if err := send(`{"mempool-txids":{"sequence":13},"projected-block-transactions":{"index":0,"sequence":13,"delta":{"removed":["` + id + `"]}}}`); err != nil {
		t.Fatal(err)
	}
	s := b.packet(since, true)
	if s.Total != 1 || len(s.Outside) != 0 || len(b.rows) != 1 || !b.ids[id] || s.Detailed == nil || *s.Detailed != 1 {
		t.Fatal(s)
	}
	if err := send(`{"mempool-txids":{"sequence":14,"mined":["` + id + `"]}}`); err != nil || b.ids[id] {
		t.Fatal("mined ID still pending")
	}
	if err := send(`{"mempool-txids":{"sequence":17}}`); err == nil {
		t.Fatal("gap silently accepted")
	}
}

func TestBitcoinActivity(t *testing.T) {
	for flags, want := range map[uint64]string{0: "", 1 << 14: "taproot", 1 << 24: "op-return", 1<<26 | 1<<14: "inscription"} {
		if bitcoinActivity(flags) != want {
			t.Fatal(flags)
		}
	}
	var packedRow packed
	json.Unmarshal([]byte(`["`+strings.Repeat("a", 64)+`",25,101,1337,0,16384,100]`), &packedRow)
	tx, err := packedRow.transaction()
	if err != nil || tx.Activity != "taproot" || tx.Seen != 100 {
		t.Fatal(err, tx)
	}
}

func TestContinuousFeedIdlePolicy(t *testing.T) {
	h := &poolHub{eth: true}
	if !h.idle() {
		t.Fatal("on-demand hub stayed alive without viewers")
	}
	h.alwaysOn = true
	if h.idle() {
		t.Fatal("continuous feed would disconnect without viewers")
	}
}

func TestLocalBitcoinInventory(t *testing.T) {
	a, z := strings.Repeat("a", 64), strings.Repeat("b", 64)
	b := newBook(false, &Snapshot{IDs: []string{a}}, 1)
	var last uint64
	send := func(raw string) error {
		var msg btcMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			return err
		}
		return b.bitcoin(msg, &last)
	}
	if err := send(`{"projected-block-transactions":{"index":2,"sequence":4,"blockTransactions":[["` + a + `",120,120,500,1],["` + z + `",5,130,20,1]]}}`); err != nil {
		t.Fatal(err)
	}
	if len(b.rows) != 1 || b.ids[z] {
		t.Fatal("bulk details added an unverified transaction")
	}
	if err := send(`{"mempool-txids":{"sequence":5,"added":["` + z + `"]},"mempool-transactions":{"sequence":5,"added":[{"txid":"` + z + `","weight":501,"fee":501,"vin":[{"txid":"` + a + `"},{"txid":"` + a + `"}],"vout":[{"value":25},{"value":7}]}]}}`); err != nil {
		t.Fatal(err)
	}
	tx := b.rows[z]
	if tx.Amount != "32" || tx.Fee != 4 || tx.VSize != 125.25 || len(tx.Parents) != 1 || tx.Parents[0] != a {
		t.Fatal(tx)
	}
	if err := send(`{"mempool-txids":{"sequence":6,"removed":["` + z + `"]}}`); err != nil || b.ids[z] {
		t.Fatal("retained replacement")
	}
}

func TestBitcoinAuditKeepsDelta(t *testing.T) {
	b := newBook(false, &Snapshot{Pending: []Tx{{ID: "kept"}, {ID: "gone"}}}, 1)
	b.auditBitcoin(map[string]bool{"kept": true, "new": true})
	p := b.packet(1, true)
	if p.Base != 1 || p.Total != 2 || len(p.Pending) != 0 || len(p.Removed) != 1 || p.Removed[0] != "gone" || len(p.IDs) != 1 || p.IDs[0] != "new" || *p.Detailed != 1 || b.rows["kept"].ID != "kept" {
		t.Fatal(p)
	}
}
