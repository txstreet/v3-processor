package main

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Opt-in observation only. The experimental stream reports cumulative gas.
// Use canonical block order, never frame order, to recover per-tx gas.
func TestLiveReceiptCoverage(t *testing.T) {
	if os.Getenv("CHECK_RECEIPTS") != "1" {
		t.Skip()
	}
	key := puddleKey()
	if key == "" {
		t.Fatal("Puddle key required")
	}
	c, _, e := websocket.DefaultDialer.Dial("wss://puddle.network/receipts", http.Header{"X-Puddle-Key": []string{key}})
	if e != nil {
		t.Fatal("receipts unavailable")
	}
	defer c.Close()
	c.SetReadLimit(2 << 20)
	c.SetReadDeadline(time.Now().Add(80 * time.Second))
	type frame = receiptFrame
	hex := func(s string) string { return "0x" + strings.TrimPrefix(strings.ToLower(s), "0x") }
	batches := map[string]map[string]frame{}
	first := map[string]time.Time{}
	cache := new(receiptCache)
	rejects := 0
	for len(batches) < 4 {
		var f frame
		_, raw, e := c.ReadMessage()
		if e != nil || json.Unmarshal(raw, &f) != nil {
			t.Fatal("incomplete observation")
		}
		if !cache.ingest(raw) {
			rejects++

		}
		k := hex(f.Hash)
		if batches[k] == nil {
			batches[k] = map[string]frame{}
			first[k] = time.Now()
		}
		batches[k][hex(f.ID)] = f
	}
	c.Close()
	if rejects > 0 {
		t.Errorf("rejected %d frames", rejects)
	}
	complete := 0
	for hash, rows := range batches {
		if len(rows) == 1 {
			continue
		}
		b, err := ethereumBlock(hash, true)
		if err != nil {
			t.Log("reference unavailable", err)
			continue
		}
		var cumulative uint64
		match, reference := 0, 0
		for _, r := range b.Rows {
			cumulative += r.Used
			if r.Used == 0 || r.Execution == "" {
				continue
			}
			reference++
			f, ok := rows[r.ID]
			if ok && f.Height == b.Height && f.Status != nil && *f.Status <= 1 && (*f.Status == 1) == (r.Execution == "Success") && f.Gas == cumulative {
				match++
			}
		}
		t.Logf("height %d, block %d, RPC receipts %d, Puddle %d, matching hash/status/cumulative gas %d, first frame %d ms after timestamp", b.Height, len(b.Rows), reference, len(rows), match, first[hash].UnixMilli()-1000*b.Timestamp)
		if match == len(b.Rows) && len(rows) == match && cumulative == b.Used {
			complete++
		}
	}
	if complete == 0 {
		t.Fatal("no fully matched block")
	}
}
