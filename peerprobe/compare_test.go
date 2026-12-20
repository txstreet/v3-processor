package main

import (
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/eth/protocols/eth"
)

func journal(t *testing.T) (*sql.DB, func(int64, string, any)) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "processor.sqlite")
	writer, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { writer.Close() })
	if _, err = writer.Exec("CREATE TABLE events(seq INTEGER PRIMARY KEY, at INTEGER, chain TEXT,kind TEXT,id TEXT,detail TEXT)"); err != nil {
		t.Fatal(err)
	}
	reader, err := openJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close() })
	return reader, func(at int64, kind string, v any) {
		t.Helper()
		raw, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = writer.Exec("INSERT INTO events(at,chain,kind,id,detail) VALUES(?,'eth',?,?,?)", at, kind, common.Hash{1}.Hex(), string(raw)); e != nil {
			t.Fatal(e)
		}
	}
}

func TestCompare(t *testing.T) {
	db, add := journal(t)
	ids := []string{}
	for i := byte(1); i <= 5; i++ {
		ids = append(ids, common.Hash{i}.Hex())
	}
	add(999999, "arrivals", []arrival{{ids[0], "", 999995}})
	add(1005000, "block", block{1005, ids})
	add(1030000, "block", block{1030, ids})
	add(1030100, "arrivals", []arrival{
		{ids[1], "txcity", 1020000}, {ids[2], "", 1030000}, {ids[3], "publicnode", 1020456},
		{ids[3], "publicnode", 1021456}, {ids[4], "unknown", 1020000},
	})
	add(1100000, "block", block{1100, ids})
	seen := map[common.Hash]observation{
		{1}: {first: 1001000, body: 1001000}, // already seen before startup
		{2}: {first: 1019000, body: 1020100}, // faster hash, later body
		{3}: {first: 1027000, body: 1029999}, // only peer was early
		{4}: {first: 1020000, body: 1020000}, // peer leads by 456ms
		{5}: {first: 1020100, body: 1030000}, // hash only before cutoff
	}
	c, err := compare(db, seen, 1000000, 1105000)
	if err != nil {
		t.Fatal(err)
	}
	if c.Blocks != 1 || c.Skipped != 2 || c.Total != 5 || c.Baseline != 3 || c.Signed != 4 || c.Hash != 5 || c.Added != 1 || c.Combined != 4 || c.Shared != 3 || c.Faster != 1 || c.Lead == nil || *c.Lead != -100 {
		t.Fatalf("%+v", c)
	}
}

func TestReadOnlyAndFreshHead(t *testing.T) {
	db, add := journal(t)
	n := network{db: db}
	if _, err := db.Exec("DELETE FROM events"); err == nil {
		t.Fatal("journal writable")
	}
	if _, err := n.status(eth.ETH70); err == nil {
		t.Fatal("missing head")
	}
	for _, age := range []time.Duration{time.Hour, 0} {
		now := time.Now().Add(-age)
		add(now.UnixMilli(), "block", map[string]any{"height": 25000000, "time": now.Unix()})
		pkt, err := n.status(eth.ETH70)
		if age > 0 && err == nil {
			t.Fatal("stale head")
		}
		if age == 0 && (err != nil || pkt.LatestBlock != 25000000 || pkt.Genesis != genesis.Hash()) {
			t.Fatal(pkt, err)
		}
	}
}
