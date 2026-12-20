package main

import (
	"encoding/json"
	"github.com/gorilla/websocket"
	"os"
	"testing"
	"time"
)

// Run against an already collecting processor, without opening a second
// PublicNode subscription or asking for extra sender checks.
func TestLiveCityCoverage(t *testing.T) {
	path := os.Getenv("TXSTREET_COMPARE_DB")
	if path == "" {
		t.Skip("opt-in live comparison")
	}
	db, err := database(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	d := websocket.Dialer{HandshakeTimeout: 8 * time.Second, EnableCompression: true}
	ws, _, err := d.Dial("wss://socket.txcity.io/socket.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	events := make(chan cityEvent, 2048)
	done := make(chan struct{})
	defer close(done)
	go citySocket(ws, events, done)
	start := time.Now().UnixMilli()
	timer := time.NewTimer(90 * time.Second)
	defer timer.Stop()
	city := map[string]int64{}
scan:
	for {
		select {
		case e, ok := <-events:
			if !ok {
				t.Fatal("TxCity closed")
			}
			if e.add != nil {
				if row, ok := e.add.decode(); ok && city[row.ID] == 0 {
					city[row.ID] = time.Now().UnixMilli()
				}
			}
		case <-timer.C:
			break scan
		}
	}
	end := time.Now().UnixMilli()
	time.Sleep(8 * time.Second)
	rows, err := db.Query("SELECT kind,detail FROM events WHERE chain='eth' AND at>=? AND kind IN ('block','arrivals') ORDER BY seq", start-60000)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	pn := map[string]int64{}
	blocks := map[string]int64{}
	for rows.Next() {
		var kind string
		var raw []byte
		if err = rows.Scan(&kind, &raw); err != nil {
			t.Fatal(err)
		}
		if kind == "block" {
			var b struct {
				Time int64
				IDs  []string
			}
			if err = json.Unmarshal(raw, &b); err != nil {
				t.Fatal(err)
			}
			if b.Time*1000 >= start+12000 && b.Time*1000 < end {
				for _, id := range b.IDs {
					blocks[id] = b.Time * 1000
				}
			}
		} else {
			var batch []arrival
			if err = json.Unmarshal(raw, &batch); err != nil {
				t.Fatal(err)
			}
			for _, a := range batch {
				if a.Source != "txcity" && pn[a.ID] == 0 {
					pn[a.ID] = a.At
				}
			}
		}
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	unique, hits, extra := 0, 0, 0
	for id := range city {
		if pn[id] == 0 {
			unique++
		}
	}
	for id, at := range blocks {
		if pn[id] > 0 && pn[id] < at {
			hits++
		} else if city[id] > 0 && city[id] < at {
			extra++
		}
	}
	t.Logf("TxCity %d unique vs PublicNode socket %d; block txs %d PublicNode early %d additional early %d", len(city), unique, len(blocks), hits, extra)
}
