package main

import (
	"encoding/json"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestProcessorRestartAndBackup(t *testing.T) {
	dir := t.TempDir()
	check := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	p, e := openProcessor(dir)
	check(e)
	c, e := p.collector("eth")
	check(e)
	at := time.Now().Add(-72 * time.Hour).UnixMilli()
	k := entryKey{"address", 1}
	check(c.record(at, nil, observedPool{"a": k}, map[string]float64{}))
	check(c.record(at+1, nil, observedPool{"b": k}, map[string]float64{}))
	check(c.record(at+2, nil, nil, map[string]float64{}))
	// An unavailable provider cannot empty the last checkpoint.
	check(p.db.Close())
	p, e = openProcessor(dir)
	check(e)
	defer p.db.Close()
	c, e = p.collector("eth")
	check(e)
	if _, ok := c.previous["b"]; !ok || len(c.previous) != 1 {
		t.Fatal(c.previous)
	}
	check(c.record(at+3, &Block{ID: "block", Rows: []Tx{{ID: "b"}}}, observedPool{}, map[string]float64{}))
	var id string
	check(p.db.QueryRow("SELECT detail FROM events WHERE kind='replaced' AND id='a'").Scan(&id))
	if id != "b" {
		t.Fatal(id)
	}
	backup := filepath.Join(dir, "copy.sqlite")
	check(copyVerified(filepath.Join(dir, "processor.sqlite"), backup))
	if copyVerified(backup, filepath.Join(dir, "processor.sqlite")) == nil {
		t.Fatal("overwrote live file")
	}
	restored := t.TempDir()
	check(copyVerified(backup, filepath.Join(restored, "processor.sqlite")))
	replica, e := openProcessor(restored)
	check(e)
	defer replica.db.Close()
	var n int
	check(replica.db.QueryRow("SELECT count(*) FROM events").Scan(&n))
	if n != 5 {
		t.Fatal(n)
	}
	check(p.archive(time.Now()))
	check(p.db.QueryRow("SELECT rows FROM archives").Scan(&n))
	if n != 5 {
		t.Fatal(n)
	}
	check(p.db.QueryRow("SELECT count(*) FROM events").Scan(&n))
	if n != 0 {
		t.Fatal("archive not rotated")
	}
	check(p.compact(time.Now()))
	check(p.daily(time.Now()))
}
func TestProcessorAPI(t *testing.T) {
	p, e := openProcessor(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer p.db.Close()
	c, e := p.collector("btc")
	if e != nil {
		t.Fatal(e)
	}
	if e = c.record(time.Now().UnixMilli(), nil, observedPool{"x": {}}, map[string]float64{}); e != nil {
		t.Fatal(e)
	}
	mux := http.NewServeMux()
	p.serve(mux, &poolHub{btc: &poolHub{current: newBook(false, &Snapshot{IDs: []string{"x"}}, 12)}})
	r := httptest.NewRecorder()
	mux.ServeHTTP(r, httptest.NewRequest("GET", "/series/btc", nil))
	if !strings.Contains(r.Body.String(), `"pending":1`) {
		t.Fatal(r.Body)
	}
	s := httptest.NewServer(mux)
	defer s.Close()
	conn, _, e := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(s.URL, "http")+"/stream/btc", nil)
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	for _, cursor := range []string{"0", "12"} {
		if e = conn.WriteMessage(websocket.TextMessage, []byte(cursor)); e != nil {
			t.Fatal(e)
		}
		var snap *Snapshot
		if e = conn.ReadJSON(&snap); e != nil {
			t.Fatal(e)
		}
		if cursor == "0" && (snap == nil || snap.Total != 1) || cursor == "12" && snap != nil {
			raw, _ := json.Marshal(snap)
			t.Fatal(string(raw))
		}
	}
}

func TestSampleGapsAndArrivalRate(t *testing.T) {
	p, err := openProcessor(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer p.db.Close()
	c, err := p.collector("eth")
	if err != nil {
		t.Fatal(err)
	}
	for i, pool := range []observedPool{{"initial": {}}, {"a": {}, "initial": {}}, nil, {"b": {}}} {
		values := map[string]float64{}
		if err := c.record(int64(i+1)*5000, nil, pool, values); err != nil {
			t.Fatal(err)
		}
		rate, ok := values["arrivals"]
		if ok != (i == 1) || ok && rate != 0.2 {
			t.Fatalf("bad arrival rate at %d: %v", i, values)
		}
	}
	values := map[string]float64{}
	c.blockStats(&Block{Limit: 100, Used: 100, BaseFee: 10}, values)
	if values["next"] != 11.25 {
		t.Fatal(values)
	}
}

func TestCombinedSite(t *testing.T) {
	t.Setenv("TXSTREET_WEB_DIR", t.TempDir())
	handler := site(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(r.URL.Path)) }))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest("GET", "/relay/series/eth", nil))
	if rec.Body.String() != "/series/eth" {
		t.Fatal(rec.Body)
	}
}
