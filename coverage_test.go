package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestEarlySourceCannotOverrideChainOrExactRows(t *testing.T) {
	now := time.Now()
	inv := newInventory()
	b := inv.refresh(&Snapshot{}, now.UnixMilli())
	h := &poolHub{local: inv, current: b, head: &Block{Timestamp: now.Unix()}, headChecked: now, coverage: &coverageWindow{}}
	id := "0x" + strings.Repeat("a", 64)
	from := "0x" + strings.Repeat("b", 40)
	nonce := uint64(2)
	price := 1e9
	e := cityEvent{add: &cityRow{Tx: id, Fr: from, T: now.UnixMilli(), G: 21000, N: &nonce, An: &nonce, Gp: &price, Tot: json.Number("1")}}
	h.earlyEvent(e, now.UnixMilli())
	if len(b.rows) != 0 || len(inv.early) != 1 || len(inv.waiting) != 0 {
		t.Fatal("unverified sender affected primary")
	}
	inv.advance(map[string]uint64{from: 2}, now.UnixMilli())
	inv.mergeEarly(now.UnixMilli())
	if !b.rows[id].Rounded {
		t.Fatal("missing verified early row")
	}
	at := b.at
	b.begin()
	inv.stage(Tx{ID: id, From: from, Nonce: 2, Amount: "123"}, b.at)
	h.earlyEvent(cityEvent{remove: []string{id}}, now.UnixMilli())
	if b.rows[id].Rounded || b.rows[id].Amount != "123" || len(b.packet(at, true).Pending) != 1 {
		t.Fatal("lost exact data")
	}
	inv.advance(map[string]uint64{from: 3}, b.at)
	h.earlyEvent(e, now.UnixMilli())
	if len(b.ids) > 0 {
		t.Fatal("revived confirmed nonce")
	}
}
func TestStreamCoverage(t *testing.T) {
	c := &coverageWindow{}
	c.note("a", 1000, "txcity")
	c.note("a", 1100, "publicnode")
	c.note("b", 2000, "txcity")
	c.note("b", 20000, "publicnode")
	c.note("c", 19999, "publicnode")
	c.block(&Block{ID: "head", Timestamp: 20, Rows: []Tx{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "unknown"}}})
	v := c.report()
	if v.Public != 2 || v.City != 2 || v.Extra != 1 || v.Total != 4 {
		t.Fatal(v)
	}
	c.block(&Block{ID: "fork", Timestamp: 21})
	if c.report().Total != 0 {
		t.Fatal("kept stale branch")
	}
}
func TestPartialSupplement(t *testing.T) {
	inv := newInventory()
	b := inv.refresh(&Snapshot{}, 1000)
	inv.accounts["a"] = accountState{next: 2}
	inv.supplement = &Snapshot{At: 1000, Pending: []Tx{{ID: "a", From: "a", Nonce: 2}, {ID: "b", From: "b"}, {ID: "mined", From: "a", Nonce: 1}}}
	inv.mergeVerified(1001)
	if len(b.ids) != 1 || !b.ids["a"] || len(inv.supplement.Pending) != 1 {
		t.Fatal("invalid supplemental membership")
	}
	inv.accounts["b"] = accountState{}
	inv.mergeVerified(200000)
	if b.ids["b"] || inv.supplement != nil {
		t.Fatal("accepted expired snapshot")
	}
}

func TestDailyCoverage(t *testing.T) {
	dir := t.TempDir()
	p, e := openProcessor(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer p.db.Close()
	now := time.Now().Truncate(time.Second)
	at := now.Add(-time.Minute).UnixMilli()
	add := func(kind string, detail any) {
		raw, _ := json.Marshal(detail)
		if _, e := p.db.Exec("INSERT INTO events(at,chain,id,kind,detail) VALUES(?,'eth','',?,?)", at+1000, kind, string(raw)); e != nil {
			t.Fatal(e)
		}
	}
	add("block", map[string]any{"time": at / 1000, "ids": []string{"a", "b", "c", "d"}})
	add("arrivals", []arrival{{ID: "d", At: at - 10, Source: "puddle"}, {ID: "a", At: at - 5, Source: "puddle"}, {ID: "a", At: at - 10}, {ID: "b", At: at - 15, Source: "txcity"}, {ID: "b", At: at + 1}, {ID: "c", Source: "txcity", At: at}})
	var out strings.Builder
	if e := coverageHistory(dir+"/processor.sqlite", now, &out); e != nil {
		t.Fatal(e)
	}
	var v map[string]int64
	if json.Unmarshal([]byte(out.String()), &v) != nil || v["additionalTxCityEarly"] != 1 || v["combinedEarly"] != 3 || v["additionalPuddleEarly"] != 1 || v["puddleEarly"] != 2 || v["transactions"] != 4 {
		t.Fatal(out.String())
	}
}

func TestProviderTiming(t *testing.T) {
	var c coverageWindow
	c.note("a", 1000, "publicnode")
	c.note("a", 1020, "txcity")
	c.note("a", 1060, "txcity")
	c.note("b", 1000, "puddle")
	c.note("b", 20000, "txcity")
	c.note("c", 1100, "puddle")
	c.note("c", 1100, "publicnode")
	c.block(&Block{ID: "one", Timestamp: 20, Rows: []Tx{{ID: "a"}, {ID: "b"}, {ID: "c"}}})
	m := c.timing()
	if m["PublicNode"] != (timingStat{First: 1, Shared: 2}) || m["TxCity"] != (timingStat{Shared: 1, Lag: 20}) || m["Puddle"] != (timingStat{Only: 1, Shared: 1}) {
		t.Fatal(m)
	}
	c.block(&Block{ID: "fork", Timestamp: 930, Rows: []Tx{{ID: "a"}}})
	if c.timing()["PublicNode"] != (timingStat{}) || c.report().Public != 0 {
		t.Fatal("expired or orphaned observations counted")
	}
}
