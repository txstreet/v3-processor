package main

import (
	"encoding/json"
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMoneroFeed(t *testing.T) {
	tip := strings.Repeat("a", 64)
	parent := strings.Repeat("b", 64)
	id := strings.Repeat("c", 64)
	var calls, details int
	failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "busy", 429)
	}))
	defer failed.Close()
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := map[string]any{"status": "OK"}
		switch r.URL.Path {
		case "/get_info":
			v["height"] = 10
			v["synchronized"] = true
			v["nettype"] = "mainnet"
			v["block_weight_limit"] = 600000
			v["top_block_hash"] = tip
		case "/json_rpc":
			v["result"] = map[string]any{"status": "OK", "block_header": map[string]any{"height": 9, "prev_hash": parent, "hash": tip, "block_weight": 95, "timestamp": time.Now().Unix()}}
		case "/get_transaction_pool_hashes":
			v["tx_hashes"] = []string{id}
		case "/get_transactions":
			details++
			v["txs"] = []map[string]any{{"tx_hash": id, "in_pool": true, "as_hex": "aabb", "as_json": `{"rct_signatures":{"txnFee":40000}}`}}
		default:
			t.Error("unexpected provider call")
		}
		json.NewEncoder(w).Encode(v)
	}))
	defer node.Close()
	t.Setenv("TXSTREET_XMR_NODES", failed.URL+","+node.URL)
	f := newMonero()
	p := f.refresh()
	if p == nil || len(p.Pending) != 1 || p.Pending[0].Fee != 20 || p.Pending[0].Paid != "0.00000004 XMR" || p.Block.ID != tip {
		t.Fatal(p)
	}
	if f.refresh() != p {
		t.Fatal("concurrent readers should share data")
	}
	f.next = time.Time{}
	second := f.refresh()
	if second == nil || second.Pending[0].Seen != p.Pending[0].Seen {
		t.Fatal("lost first observation")
	}
	failed.Close()
	node.Close()
	if calls != 1 || details != 1 {
		t.Fatal(calls, details)
	}
	f.next = time.Time{}
	if f.refresh() != nil || f.refresh() != nil {
		t.Fatal("failed source replayed stale data")
	}
}
func TestMoneroUpdate(t *testing.T) {
	a, b := xmrRow{ID: "a"}, xmrRow{ID: "b"}
	prev := &xmrPacket{Block: xmrBlock{ID: "one"}, At: 10, Pending: []xmrRow{a}}
	next := &xmrPacket{Block: prev.Block, At: 20, Pending: []xmrRow{b}}
	d := xmrUpdate(prev, next, 10).(xmrDelta)
	if len(d.Added) != 1 || d.Added[0] != b || len(d.Removed) != 1 || d.Removed[0] != "a" {
		t.Fatal(d)
	}
	if xmrUpdate(prev, next, 11) != next {
		t.Fatal("missed cursor")
	}
	next.Block.ID = "two"
	if xmrUpdate(prev, next, 10) != next {
		t.Fatal("new head requires full snapshot")
	}
	next.Block = prev.Block
	next.Pending = nil
	if xmrUpdate(prev, next, 10) != next {
		t.Fatal("pool outage is not a removal")
	}
}
func TestMoneroPrivacy(t *testing.T) {
	extra := make([]int, 44)
	extra[0], extra[33], extra[34], extra[35] = 1, 2, 9, 1
	if xmrPayment(extra) != "Encrypted · 0000000000000000" || xmrPayment(extra[:41]) != "" {
		t.Fatal("payment id")
	}
	if xmrMoney(1) != "0.000000000001 XMR" || xmrMoney(1e12) != "1 XMR" {
		t.Fatal("precision")
	}
}

func TestMoneroPush(t *testing.T) {
	now := time.Now()
	id := strings.Repeat("c", 64)
	a, err := xmrNotices([]byte(xmrTopic + `:[{"id":"` + id + `","blob_size":1535,"weight":1535,"fee":30700000}]`))
	if err != nil {
		t.Fatal(err)
	}
	old := &xmrPacket{Block: xmrBlock{ID: "head"}, Pending: []xmrRow{}, Stats: map[string]any{}, At: now.UnixMilli()}
	f := xmrFeed{last: old, checked: now, changed: make(chan struct{})}
	wake := f.changed
	f.push(a, now)
	select {
	case <-wake:
	default:
		t.Fatal("no socket wakeup")
	}
	got := f.last
	if got.At <= old.At || len(old.Pending) != 0 || len(got.Pending) != 1 || got.Pending[0].Fee != 20 || !got.Pending[0].provisional {
		t.Fatal(got)
	}
	f.push(a, now)
	if f.last != got {
		t.Fatal("duplicate")
	}
	for _, tc := range []struct {
		head  string
		age   int
		count int
	}{{"head", 2, 1}, {"new", 1, 0}, {"head", 11, 0}} {
		p := &xmrPacket{Block: xmrBlock{ID: tc.head}, Pending: []xmrRow{}}
		reconcileXMR(p, got, now.Add(time.Duration(tc.age)*time.Second))
		if len(p.Pending) != tc.count {
			t.Fatal(tc)
		}
	}
	p := &xmrPacket{Block: got.Block, Pending: []xmrRow{{ID: id, Payment: "encrypted"}}}
	reconcileXMR(p, got, now)
	d := xmrUpdate(got, p, got.At).(xmrDelta)
	if len(d.Added) != 1 || len(d.Removed) != 1 || d.Added[0].Seen != now.Unix() || d.Added[0].provisional {
		t.Fatal(d)
	}
}
func TestXmrFrameLimits(t *testing.T) {
	for _, body := range []string{"\x02\xff\xff\xff\xff\xff\xff\xff\xff", "\x01\x01a", "\x00\x02a"} {
		if _, err := xmrFrame(strings.NewReader(body), false); err == nil {
			t.Fatal("invalid frame")
		}
	}
}

// Exercise the same origin checks and socket metrics used on OVH. Advance
// the daemon under test instead of waiting for a real block or outage.
func TestMoneroBrowserRecovery(t *testing.T) {
	const origin = "https://txstreet.com"
	t.Setenv("TXSTREET_WEB_ORIGIN", origin+",https://txstreet-beta.pages.dev")
	t.Setenv("TXSTREET_XMR_ZMQ", "")
	a, b, id := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	var stage atomic.Int32
	daemon := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		height, tip, parent := 9, a, b
		ids := []string{}
		pool := []string{id}
		if stage.Load() > 0 {
			height, tip, parent = 10, b, a
			ids, pool = pool, ids
		}
		v := map[string]any{"status": "OK"}
		switch r.URL.Path {
		case "/get_info":
			v["height"], v["top_block_hash"], v["nettype"], v["synchronized"], v["block_weight_limit"] = height+1, tip, "mainnet", true, 600000
		case "/json_rpc":
			v["result"] = map[string]any{"status": "OK", "tx_hashes": ids, "block_header": map[string]any{"hash": tip, "prev_hash": parent, "height": height, "block_weight": 2000, "timestamp": time.Now().Unix(), "num_txes": len(ids)}}
		case "/get_transaction_pool_hashes":
			if stage.Load() == 2 {
				w.WriteHeader(429)
				return
			}
			v["tx_hashes"] = pool
		case "/get_transactions":
			v["txs"] = []any{map[string]any{"tx_hash": id, "in_pool": height == 9, "block_height": height, "as_hex": "abcd", "as_json": `{"rct_signatures":{"txnFee":40000}}`}}
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		json.NewEncoder(w).Encode(v)
	}))
	defer daemon.Close()
	t.Setenv("TXSTREET_XMR_NODES", daemon.URL)
	f := newMonero()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stream/xmr", f.stream)
	mux.Handle("GET /street/xmr", f)
	server := httptest.NewServer(measured(browserRelay(mux, os.Getenv("TXSTREET_WEB_ORIGIN"))))
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/stream/xmr"
	dial := func(o string) (*websocket.Conn, *http.Response, error) {
		return websocket.DefaultDialer.Dial(url, http.Header{"Origin": {o}})
	}
	if c, r, e := dial("https://invalid.example"); e == nil || r == nil || r.StatusCode != 403 {
		if c != nil {
			c.Close()
		}
		t.Fatal("unexpected origin accepted")
	}
	before := traffic["xmr"].Active.Load()
	c, _, err := dial(origin)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var cursor int64
	for i := 0; i < 4; i++ {
		stage.Store(int32(i))
		f.mu.Lock()
		f.next = time.Time{}
		f.nodes[0].retry = time.Time{}
		f.mu.Unlock()
		if err := c.WriteMessage(websocket.TextMessage, []byte(strconv.FormatInt(cursor, 10))); err != nil {
			t.Fatal(err)
		}
		c.SetReadDeadline(time.Now().Add(2 * time.Second))
		var p xmrPacket
		if err := c.ReadJSON(&p); err != nil {
			t.Fatal(err)
		}
		if p.At <= cursor || traffic["xmr"].Active.Load() != before+1 {
			t.Fatal("cursor or socket accounting")
		}
		cursor = p.At
		if i == 0 {
			if len(p.Pending) != 1 || p.Pending[0].ID != id {
				t.Fatal("missing arrival")
			}
		} else if p.Block.ID != b || len(p.Block.Rows) != 1 || p.Block.Rows[0].ID != id || len(p.Pending) != 0 || (p.Pending == nil) != (i == 2) {
			t.Fatalf("stage %d: %+v", i, p)
		}
	}
	c.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && traffic["xmr"].Active.Load() != before {
		time.Sleep(time.Millisecond)
	}
	if traffic["xmr"].Active.Load() != before {
		t.Fatal("socket leaked")
	}
}

func TestMoneroRecords(t *testing.T) {
	tip, parent, tx, pending := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	var calls atomic.Int32
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		v := map[string]any{"status": "OK"}
		switch r.URL.Path {
		case "/get_info":
			v["nettype"] = "mainnet"
			v["height"] = 11
			v["top_block_hash"] = tip
			v["synchronized"] = true
		case "/get_transactions":
			v["txs"] = []map[string]any{{"tx_hash": tx, "block_height": 9, "as_hex": "aabb", "as_json": `{"rct_signatures":{"txnFee":40000}}`}}
		case "/json_rpc":
			v["result"] = map[string]any{"status": "OK", "tx_hashes": []string{tx}, "block_header": map[string]any{"hash": parent, "prev_hash": strings.Repeat("f", 64), "height": 9, "block_weight": 100, "num_txes": 1, "timestamp": 100000}}
		default:
			t.Error("unexpected path")
		}
		json.NewEncoder(w).Encode(v)
	}))
	defer node.Close()
	f := &xmrFeed{nodes: []xmrNode{{base: node.URL}}, last: &xmrPacket{At: time.Now().UnixMilli(), Block: xmrBlock{ID: tip, Height: 10, Parent: parent, Limit: 600000}, Pending: []xmrRow{{ID: pending}}}, next: time.Now().Add(time.Minute)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /street/xmr/{kind}/{id}", f.record)
	query := func(path string, code int) xmrPacket {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/street/xmr/"+path, nil))
		if w.Code != code {
			t.Fatalf("got %d for %s", w.Code, path)
		}
		var p xmrPacket
		if code == 200 && json.Unmarshal(w.Body.Bytes(), &p) != nil {
			t.Fatal("invalid record")
		}
		return p
	}
	query("address/"+pending, 400)
	query("tx/bad", 400)
	query("block/"+tip, 200)
	if len(query("tx/"+pending, 200).Pending) != 1 || calls.Load() != 0 {
		t.Fatal("unnecessary lookup or missing pending row")
	}
	if p := query("tx/"+tx, 200); p.Block.ID != parent || p.Pending != nil || len(p.Block.Rows) != 1 {
		t.Fatal("wrong confirmed transaction")
	}
	count := calls.Load()
	query("block/"+parent, 200)
	if calls.Load() != count {
		t.Fatal("cache miss")
	}
	query("block/"+tx, 502)
	query("tx/"+parent, 502)
	f.last.Block.ID = strings.Repeat("e", 64)
	query("block/"+parent, 502)
}
