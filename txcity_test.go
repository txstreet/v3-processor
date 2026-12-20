package main

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestTxCityFeed(t *testing.T) {
	now := time.Now()
	id := "0x" + strings.Repeat("a", 64)
	from := "0x" + strings.Repeat("b", 40)
	next := "0x" + strings.Repeat("c", 64)
	event, err := parseCityEvent(`42["tx",{"chain":"ETH","tx":"` + id + `","fr":"` + from + `","n":5,"an":5,"g":21000,"gp":2000000000,"mfpg":3000000000,"mpfpg":500000000,"tot":0.000013,"t":123456}]`)
	if err != nil || event.add == nil {
		t.Fatal(err)
	}
	event.add.T = now.UnixMilli()
	row, ok := event.add.decode()
	if !ok || row.Amount != "13000000000000" || !row.Rounded || row.Fee != 2 || *row.Cap != 3 || *row.Priority != 0.5 {
		t.Fatal(row)
	}
	h := &poolHub{local: newInventory()}
	h.accept([]*Block{{Timestamp: now.Unix()}}, false)
	c := &cityFeed{hub: h}
	p := &cityCandidates{rows: map[entryKey]Tx{}, removed: map[string]int64{}}
	p.seed([]cityRow{*event.add}, now)
	_, batch := c.publish(p)
	if len(batch) != 1 || batch[0] != from || c.book != nil {
		t.Fatal("unverified sender shown")
	}
	h.local.advance(map[string]uint64{from: 5}, now.UnixMilli())
	c.publish(p)
	if !c.book.ids[id] || h.local.pool != nil {
		t.Fatal("TxCity mixed into default feed")
	}
	at := c.book.at
	event.add.Tx = next
	event.remove = []string{id}
	p.apply(event, now.Unix())
	c.publish(p)
	delta := c.book.packet(at, true)
	if len(delta.Removed) != 1 || delta.Removed[0] != id || len(delta.Pending) != 1 || delta.Pending[0].ID != next {
		t.Fatal(delta)
	}
	h.accept([]*Block{{Timestamp: now.Unix(), Rows: []Tx{{From: from, Nonce: 5, ID: id}}}}, false)
	c.publish(p)
	if len(p.rows) != 0 || len(c.book.ids) != 0 {
		t.Fatal("consumed nonce survived")
	}
}

func TestCityStaleSnapshotAndDeletes(t *testing.T) {
	now := time.Now()
	id := "0x" + strings.Repeat("b", 64)
	n := uint64(0)
	price := 1.
	r := cityRow{Tx: id, Fr: "0x" + strings.Repeat("a", 40), T: now.Add(-time.Hour).UnixMilli(), G: 21000, Gp: &price, Tot: json.Number("0"), N: &n, An: &n}
	p := &cityCandidates{rows: map[entryKey]Tx{}, removed: map[string]int64{}}
	p.seed([]cityRow{r}, now)
	if !p.streamOnly || len(p.rows) != 0 {
		t.Fatal("cached rows treated as live")
	}
	r.T = now.UnixMilli()
	p.apply(cityEvent{add: &r}, now.Unix())
	if len(p.rows) != 1 {
		t.Fatal("live event lost")
	}
	deletion, err := parseCityEvent(`42["deleteTxs",["` + id + `"]]`)
	if err != nil {
		t.Fatal(err)
	}
	p.apply(deletion, now.Unix())
	p.seed([]cityRow{r}, now)
	if len(p.rows) != 0 {
		t.Fatal("late snapshot undid deletion")
	}
	r.Bh = "mined"
	if _, ok := r.decode(); ok {
		t.Fatal("confirmed transaction accepted")
	}
}
