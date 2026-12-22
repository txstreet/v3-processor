package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestBitcoinAuditDuringStream(t *testing.T) {
	a, b, c, d := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64), strings.Repeat("d", 64)
	book := newBook(false, &Snapshot{IDs: []string{a, c}}, 10)
	changes := bitcoinChanges{}
	var last uint64
	for _, raw := range []string{
		fmt.Sprintf(`{"mempool-txids":{"sequence":1,"added":["%s"],"removed":["%s"],"mined":["%s"]}}`, b, a, d),
		fmt.Sprintf(`{"mempool-txids":{"sequence":2,"added":["%s"],"removed":["%s"]}}`, a, c),
	} {
		var msg btcMessage
		if err := json.Unmarshal([]byte(raw), &msg); err != nil {
			t.Fatal(err)
		}
		changes.note(msg)
		if err := book.bitcoin(msg, &last); err != nil {
			t.Fatal(err)
		}
	}
	// HTTP download still shows a removed and a mined ID but neither arrival.
	book.auditBitcoin(changes.reconcile(&Snapshot{IDs: []string{c, d}}))
	if !book.ids[a] || !book.ids[b] || len(book.ids) != 2 {
		t.Fatal(book.ids)
	}
	if packet := book.packet(10, true); packet.Base != 10 || packet.Total != 2 {
		t.Fatal(packet)
	}
}

func TestBitcoinDisconnectExpiry(t *testing.T) {
	now := time.Now()
	h := &poolHub{stream: true, ready: make(chan struct{}), alwaysOn: true}
	close(h.ready)
	b := newBook(false, &Snapshot{Pending: []Tx{{ID: "a"}, {ID: "b"}}}, now.UnixMilli())
	h.current = b
	h.pauseBitcoinLocked(now)
	s := h.packetLocked(now.UnixMilli())
	if s.Stream || s.Base != now.UnixMilli() || *s.Detailed != 2 || h.observations() != nil {
		t.Fatal(s)
	}
	h.confirmBitcoin(&Block{ID: "block", Rows: []Tx{{ID: "a"}}})
	if b.ids["a"] || !b.ids["b"] {
		t.Fatal(b.ids)
	}
	h.pauseBitcoinLocked(now.Add(42 * time.Second))
	if h.bitcoinExpiredLocked(now.Add(44*time.Second)) || !h.bitcoinExpiredLocked(now.Add(46*time.Second)) {
		t.Fatal("expiry changed")
	}
	h.btcExpiry = now.Add(-time.Second)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/pool/btc", nil))
	if w.Code != 503 {
		t.Fatalf("expired snapshot served: %d", w.Code)
	}
}

func TestBitcoinSeedReadsWhileHTTPBlocked(t *testing.T) {
	a, b, c := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	unblock := make(chan struct{})
	h := &poolHub{alwaysOn: true, ready: make(chan struct{}), btcFetch: func(ctx context.Context) (*Snapshot, error) {
		select {
		case <-unblock:
			return &Snapshot{IDs: []string{a, b}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	// Include a projected row outside the inventory. A should be kept, B
	// mined during the download, C absent. No partial seed can be published.
	ws := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := websocket.Upgrader{}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		ws <- c
	}))
	defer server.Close()
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	socket := <-ws
	defer socket.Close()
	done := make(chan error, 1)
	go func() { done <- h.bitcoinSession(client) }()
	send := func(raw string) {
		t.Helper()
		if e := socket.WriteMessage(websocket.TextMessage, []byte(raw)); e != nil {
			t.Fatal(e)
		}
	}
	send(fmt.Sprintf(`{"mempool-blocks":[{}],"projected-block-transactions":{"index":0,"sequence":10,"blockTransactions":[["%s",500,120,2],["%s",500,120,2],["%s",500,120,2]]}}`, a, b, c))
	socket.SetReadDeadline(time.Now().Add(2 * time.Second))
	var sub map[string]int
	if err := socket.ReadJSON(&sub); err != nil || sub["track-mempool-block"] != -1 {
		t.Fatal("socket blocked on HTTP", err, sub)
	}
	select {
	case <-h.ready:
		t.Fatal("unverified projection was published")
	default:
	}
	send(fmt.Sprintf(`{"mempool-txids":{"sequence":11,"mined":["%s"]}}`, b))
	close(unblock)
	seq := 12
	for ; seq < 100; seq++ {
		send(fmt.Sprintf(`{"mempool-txids":{"sequence":%d}}`, seq))
		select {
		case <-h.ready:
			goto published
		case e := <-done:
			t.Fatal(e)
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatal("seed not published")
published:
	h.Lock()
	p := h.packetLocked(0)
	h.Unlock()
	if !p.Stream || p.Total != 1 || len(p.Pending) != 1 || p.Pending[0].ID != a {
		t.Fatal(p)
	}
	send(`{"mempool-txids":{"sequence":101}}`)
	select {
	case e := <-done:
		if e == nil || !strings.Contains(e.Error(), "sequence gap") {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("sequence gap missed")
	}
}

func TestBitcoinSnapshotFallback(t *testing.T) {
	h := &poolHub{ready: make(chan struct{}), btcHead: &Block{ID: "new", Rows: []Tx{{ID: "mined"}}}}
	h.current = h.bitcoinBook(&Snapshot{IDs: []string{"kept", "gone", "mined"}, Pending: []Tx{{ID: "kept", Fee: 2}, {ID: "gone"}, {ID: "mined"}}})
	h.pauseBitcoinLocked(time.Now())
	h.btcFetch = func(context.Context) (*Snapshot, error) {
		return &Snapshot{IDs: []string{"kept", "mined", "fresh"}}, nil
	}
	h.refreshBitcoinSnapshot(t.Context())
	p := h.packetLocked(0)
	if p.Stream || p.Total != 2 || len(p.Pending) != 1 || p.Pending[0].ID != "kept" || p.Pending[0].Fee != 2 || h.observations() != nil {
		t.Fatal(p)
	}
	until := h.btcExpiry
	h.btcFetch = func(context.Context) (*Snapshot, error) { return nil, context.DeadlineExceeded }
	h.refreshBitcoinSnapshot(t.Context())
	if h.btcExpiry != until || h.current == nil {
		t.Fatal("failed refresh changed display or lifetime")
	}
	h.btcFetch = func(context.Context) (*Snapshot, error) { return &Snapshot{IDs: []string{"other"}}, nil }
	h.refreshBitcoinSnapshot(t.Context())
	if h.current != nil {
		t.Fatal("stale rows survived or IDs-only fallback published")
	}
}

func TestBitcoinInvalidFrameIsAtomic(t *testing.T) {
	b := newBook(false, &Snapshot{}, 1)
	var msg btcMessage
	if err := json.Unmarshal([]byte(`{"mempool-txids":{"sequence":2,"added":["`+strings.Repeat("b", 64)+`","invalid"]}}`), &msg); err != nil {
		t.Fatal(err)
	}
	last := uint64(1)
	if b.bitcoin(msg, &last) == nil || last != 1 || b.at != 1 || len(b.ids) != 0 {
		t.Fatal("partial change was visible")
	}
	var partial btcMessage
	if err := json.Unmarshal([]byte(`{"mempool-txids":{"sequence":2,"added":["`+strings.Repeat("b", 64)+`"]},"projected-block-transactions":{"index":0,"blockTransactions":[["bad"]]}}`), &partial); err != nil {
		t.Fatal(err)
	}
	if b.bitcoin(partial, &last) == nil || last != 1 || b.at != 1 || len(b.ids) != 0 {
		t.Fatal("invalid projection changed inventory")
	}
}

func TestBitcoinInventoryValidation(t *testing.T) {
	id := strings.Repeat("a", 64)
	responses(t, `null`, `["missing"]`, `["`+id+`","`+id+`"]`, `["`+id+`"`)
	for range 4 {
		if _, err := readBitcoinIDs(t.Context(), client); err == nil {
			t.Fatal("invalid inventory accepted")
		}
	}
}
