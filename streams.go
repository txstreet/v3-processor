package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// One public socket per active chain, shared by all local viewers. Bind
// subscriptions before reading the initial inventory so changes during the
// download wait in the socket buffer. A disconnected stream requires a rebase.
type poolHub struct {
	receipts       *receiptCache
	recoverUntil   int64
	city           *cityFeed
	coverage       *coverageWindow
	incoming       chan arrival
	btc            *poolHub
	local          *inventory
	readHead       func(headHint)
	wake           chan headHint
	head           *Block
	headChecked    time.Time
	revision       int64
	checkMu        sync.Mutex
	supplementMu   sync.Mutex
	lastSupplement *Snapshot
	nextBatch      time.Time
	projects       *projectIndex
	sync.Mutex
	eth        bool
	alwaysOn   bool
	fetch      func() (*Snapshot, error)
	supplement func() *Snapshot
	lastViewer time.Time
	ready      chan struct{}
	current    *book
	stream     bool
	// Only the session loop accesses this cache. Revalidate membership
	// before carrying transaction details across a snapshot or reconnect.
	btcRows map[string]Tx
}

func (h *poolHub) bitcoinBook(s *Snapshot) *book {
	next := newBook(false, s, time.Now().UnixMilli())
	for id, tx := range h.btcRows {
		if next.ids[id] {
			if _, updated := next.rows[id]; !updated {
				next.rows[id] = tx
			}
		}
	}
	h.btcRows = next.rows
	return next
}

func (h *poolHub) connect() (*websocket.Conn, error) {
	endpoint := "wss://mempool.space/api/v1/ws"
	if h.eth {
		endpoint = "wss://ethereum-rpc.publicnode.com"
		key := strings.TrimSpace(os.Getenv("PUBLICNODE_API_KEY"))
		if key == "" {
			raw, err := os.ReadFile(".env.publicnode.local")
			if err != nil && !os.IsNotExist(err) {
				return nil, errors.New("cannot read local PublicNode key")
			}
			key = strings.TrimSpace(string(raw))
		}
		if key != "" {
			endpoint += "/" + url.PathEscape(key)
		}
	}
	d := websocket.Dialer{HandshakeTimeout: 6 * time.Second, EnableCompression: true}
	c, _, err := d.Dial(endpoint, nil)
	if err != nil && h.eth {
		// Dial errors can contain the full URL, including the private path.
		return nil, errors.New("PublicNode websocket connection failed")
	}
	if err != nil {
		return nil, err
	}
	c.SetReadLimit(16 << 20)
	if !h.eth {
		c.SetReadLimit(48 << 20)
	}
	c.SetWriteDeadline(time.Now().Add(5 * time.Second))
	var sub any = map[string]any{"track-mempool-block": 0, "track-mempool-txids": true, "track-mempool": true}
	if h.eth {
		sub = map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newPendingTransactions", true}, "id": 1}
	} else if err = c.WriteJSON(map[string]any{"action": "want", "data": []string{"mempool-blocks"}}); err != nil {
		c.Close()
		return nil, err
	}
	if err = c.WriteJSON(sub); err != nil {
		c.Close()
		return nil, err
	}
	if h.eth {
		// A head is a wakeup, never proof of inclusion. The HTTP reader
		// validates the numbered block and its parents before advancing.
		if err = c.WriteJSON(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 2}); err != nil {
			c.Close()
			return nil, err
		}
	}
	return c, nil
}
func (h *poolHub) publish(b *book, stream bool) {
	h.Lock()
	defer h.Unlock()
	h.publishLocked(b, stream)
}
func (h *poolHub) publishLocked(b *book, stream bool) {
	h.current = b
	h.stream = stream
	select {
	case <-h.ready:
	default:
		close(h.ready)
	}
}
func (h *poolHub) idleLocked() bool {
	return !h.alwaysOn && time.Since(h.lastViewer) > 35*time.Second
}
func (h *poolHub) idle() bool {
	h.Lock()
	defer h.Unlock()
	return h.idleLocked()
}

// Share the secondary snapshot with the pool comparison. Never wait
// on an RPC while holding the stream mutex. Keep primary snapshot stats separate.
func (h *poolHub) rebase(stream bool) (*book, error) {
	primary, err := h.fetch()
	var other *Snapshot
	if err != nil {
		other = h.supplement()
		if other == nil {
			return nil, err
		}
		primary = &Snapshot{Queued: other.Queued}
	} else if h.readHead == nil {
		other = h.supplement()
	}
	if h.readHead != nil {
		h.readHead(headHint{})
	}
	h.Lock()
	defer h.Unlock()
	if h.readHead != nil && !h.freshLocked() {
		return nil, errors.New("Ethereum head unavailable")
	}
	inv := h.local
	now := time.Now().UnixMilli()
	// Start draining the subscribed socket immediately. Verify snapshot
	// senders on the same audit queue instead of blocking the reader.
	b := inv.refreshSnapshot(primary, now, h.readHead != nil)
	if other != nil {
		if h.readHead == nil {
			for _, tx := range other.Pending {
				inv.observe(tx, now)
			}
		} else {
			inv.supplement = prioritizeSupplement(other)
			inv.mergeVerified(now)
		}
		b.edits = nil
	}
	h.publishLocked(b, stream)
	if other == nil && h.readHead != nil && (h.lastSupplement == nil || time.Since(time.UnixMilli(h.lastSupplement.At)) >= 2*time.Minute) && h.supplementMu.TryLock() {
		go h.mergeSupplement(inv)
	}
	return b, nil
}

// Comparison never makes an upstream call. Optional observations use spare
// slots in the existing account audit, so they cannot stall the live socket.
func (h *poolHub) latestSupplement() *Snapshot {
	h.Lock()
	defer h.Unlock()
	return h.lastSupplement
}
func (h *poolHub) mergeSupplement(inv *inventory) {
	defer h.supplementMu.Unlock()
	s := h.supplement()
	if s == nil {
		return
	}
	s = prioritizeSupplement(s)
	h.Lock()
	defer h.Unlock()
	if inv != h.local || h.current == nil || h.current != inv.pool || !h.freshLocked() {
		return
	}
	inv.supplement = s
	inv.mergeVerified(time.Now().UnixMilli())
}
func (inv *inventory) mergeVerified(now int64) {
	s := inv.supplement
	if s == nil || inv.pool == nil {
		return
	}
	if now-s.At > 180000 {
		inv.supplement = nil
		return
	}
	pending := make([]Tx, 0)
	began := false
	for _, tx := range s.Pending {
		if _, ok := inv.accounts[nonceKey(tx).sender]; !ok {
			pending = append(pending, tx)
			continue
		}
		if !began {
			inv.pool.begin()
			began = true
		}
		inv.observe(tx, s.At)
	}
	if len(pending) == 0 {
		inv.supplement = nil
	} else {
		inv.supplement = &Snapshot{At: s.At, Pending: pending}
	}
}

func (h *poolHub) session() error {
	c, err := h.connect()
	if err != nil {
		return err
	}
	defer c.Close()
	name := "mempool.space"
	if h.eth {
		name = "PublicNode"
	}
	defer connected(name)()
	var last uint64
	var b *book
	var subID, headsID string
	seedIndex := 0
	seedPages := 8
	seeding := !h.eth
	seedDeadline := time.Now().Add(15 * time.Second)
	var nextAudit time.Time

	for !h.idle() {
		if b == nil || (!h.eth && time.Now().After(nextAudit)) {
			if h.eth {
				b, err = h.rebase(subID != "")
				if err != nil {
					return err
				}
			} else {
				s, err := h.fetch()
				nextAudit = time.Now().Add(5 * time.Minute)
				if b == nil {
					if err != nil {
						return err
					}
					b = h.bitcoinBook(s)
				} else if err != nil {
					// The sequenced stream remains authoritative until a gap.
					nextAudit = time.Now().Add(30 * time.Second)
				} else {
					ids := make(map[string]bool, len(s.IDs))
					for _, id := range s.IDs {
						ids[id] = true
					}
					h.Lock()
					b.auditBitcoin(ids)
					h.Unlock()
				}
			}
		}
		c.SetReadDeadline(time.Now().Add(18 * time.Second))
		if h.eth {
			var msg struct {
				ID     int
				Result string
				Params struct {
					Subscription string
					Result       struct {
						transaction
						Number string
					}
				}
			}
			if err := c.ReadJSON(&msg); err != nil {
				return err
			}
			if msg.ID == 2 {
				headsID = msg.Result // The polling fallback remains active if unsupported.
				continue
			}
			if headsID != "" && msg.Params.Subscription == headsID {
				hint := headHint{height: num(msg.Params.Result.Number), id: msg.Params.Result.Hash}
				select {
				case h.wake <- hint:
				default:
				}
				continue
			}
			if msg.Result != "" {
				subID = msg.Result
				continue
			}
			if subID == "" || msg.Params.Subscription != subID {
				return errors.New("missing Ethereum subscription")
			}
			if msg.Params.Result.included() {
				continue
			}
			tx, err := msg.Params.Result.pending()
			if err != nil {
				return err
			}
			h.Lock()
			if h.local.pool != b {
				h.Unlock()
				return errors.New("Ethereum inventory reset")
			}
			if len(h.local.waiting) >= 12000 {
				h.Unlock()
				return errors.New("nonce checks backlogged")
			}
			b.begin()
			h.local.stage(tx, b.at)
			observedAt := time.Now().UnixMilli()
			h.coverage.note(tx.ID, observedAt, "publicnode")
			h.stream = true
			h.Unlock()
			h.arrival(arrival{At: observedAt, ID: tx.ID, From: tx.From, Nonce: tx.Nonce})
		} else {
			var msg btcMessage
			if err := c.ReadJSON(&msg); err != nil {
				return err
			}
			// Fetch each bulk page once on the same socket. After startup,
			// track full arrivals only. The order and membership of these
			// pages have no role in TxStreet's block builder.
			advance := seeding && msg.Projection != nil && msg.Projection.Index == seedIndex && msg.Projection.BlockTransactions != nil
			if seeding && len(msg.Blocks) > 0 {
				seedPages = min(8, len(msg.Blocks))
			}
			h.Lock()
			err := b.bitcoin(msg, &last)
			if advance {
				seedIndex++
			}
			finishSeed := seeding && (seedIndex >= seedPages || time.Now().After(seedDeadline))
			if finishSeed {
				seeding = false
				seedIndex = -1
				// The first client gets an atomic seed, never a sequence of
				// artificial mass boardings. All following polls use deltas.
				b.edits = nil
				b.floor = b.at
			}
			if err != nil {
				h.current = nil
			} else if !seeding {
				h.publishLocked(b, last > 0)
			}
			h.Unlock()
			if err != nil {
				return err
			}
			if msg.Changes != nil && h.incoming != nil {
				at := time.Now().UnixMilli()
				for _, id := range msg.Changes.Added {
					h.arrival(arrival{At: at, ID: id})
				}
			}
			if advance || finishSeed {
				c.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err = c.WriteJSON(map[string]any{"track-mempool-block": seedIndex}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
func (h *poolHub) run() {
	if h.eth && h.readHead != nil {
		done := make(chan struct{})
		defer close(done)
		go h.audit(done)
		go func() {
			supplement := time.NewTicker(15 * time.Second)
			defer supplement.Stop()
			primary := time.NewTicker(5 * time.Minute)
			defer primary.Stop()
			ticker := time.NewTicker(2200 * time.Millisecond)
			defer ticker.Stop()
			h.readHead(headHint{})
			for {
				select {
				case <-done:
					return
				case <-primary.C:
					h.Lock()
					if h.stream && h.current != nil && time.Since(time.UnixMilli(h.current.baseline)) > 4*time.Minute {
						go h.refreshLive(h.local)
					}
					h.Unlock()
				case <-supplement.C:
					h.Lock()
					if h.current != nil && (h.lastSupplement == nil || time.Since(time.UnixMilli(h.lastSupplement.At)) >= 2*time.Minute) && h.supplementMu.TryLock() {
						go h.mergeSupplement(h.local)
					}
					h.Unlock()
				case hint := <-h.wake:
					h.readHead(hint)
				case <-ticker.C:
					h.readHead(headHint{})
				}
			}
		}()
	}
	for {
		err := h.session()
		h.Lock()
		h.stream = false
		backup := h.puddleLiveLocked()
		if !backup {
			h.current = nil
		} else {
			h.current.begin()
		}
		if h.idleLocked() {
			h.ready = nil
			h.btcRows = nil
			h.Unlock()
			return
		}
		h.Unlock()
		if err != nil {
			fmt.Println("stream unavailable, refreshing snapshot:", err)
			if backup {
				// The next subscription already reloads the baseline. Avoid
				// a second heavy txpool_content call during this retry.
				time.Sleep(20 * time.Second)
				continue
			}
			if h.eth {
				if _, e := h.rebase(false); e != nil {
					h.publish(nil, false)
				}
			} else if s, e := h.fetch(); e != nil {
				h.publish(nil, false)
			} else {
				h.publish(h.bitcoinBook(s), false)
			}
			time.Sleep(20 * time.Second)
		}
	}
}
func (h *poolHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.Lock()
	h.lastViewer = time.Now()
	if h.ready == nil {
		h.ready = make(chan struct{})
		go h.run()
	}
	ready := h.ready
	h.Unlock()
	select {
	case <-r.Context().Done():
		return
	case <-ready:
	}
	w.Header().Set("Cache-Control", "no-store")
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	h.Lock()
	b := h.current
	if b == nil || h.eth && h.readHead != nil && !h.canPublishLocked() {
		h.Unlock()
		http.Error(w, "Pending unavailable", 503)
		return
	}
	if since == b.at {
		h.Unlock()
		w.WriteHeader(304)
		return
	}
	s, full := h.deliveryLocked(since)
	h.Unlock()
	w.Header().Add("Vary", "Accept-Encoding")
	if full != nil {
		s = full.sorted()
		if h.eth {
			h.projects.observe(s.Pending, s.At)
		}
		full.body.serve(w, r)
		return
	}
	if h.eth {
		h.projects.observe(s.Pending, s.At)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

// One coherent block/nonce checkpoint across HTTP and WebSocket readers.
func (h *poolHub) packetLocked(since int64) *Snapshot {
	s := h.current.packet(since, h.stream || h.puddleLiveLocked())
	h.annotateLocked(s)
	return s
}

func (h *poolHub) annotateLocked(s *Snapshot) {
	if h.eth {
		s.Source = "publicnode"
		if h.head != nil {
			s.HeadID = h.head.ID
		}
		if h.local != nil {
			s.Checking = len(h.local.waiting)
		}
	}
}

// Only a full inventory can be shared across arbitrary expired cursors.
// Copy maps while locked. Sort and encode the detached slices after unlocking.
// Old generations stay valid for their in-flight readers, never for a new head.
type poolResponse struct {
	meta   Snapshot
	sorted func() *Snapshot
	body   *wireResponse
}

func (h *poolHub) deliveryLocked(since int64) (*Snapshot, *poolResponse) {
	b := h.current
	if since >= b.floor && since < b.at {
		return h.packetLocked(since), nil
	}
	meta := Snapshot{At: b.at, Stream: h.stream || h.puddleLiveLocked(), SnapshotAt: b.baseline, Queued: b.queued}
	h.annotateLocked(&meta)
	if f := b.full; f != nil && f.meta.At == meta.At && f.meta.Stream == meta.Stream &&
		f.meta.HeadID == meta.HeadID && f.meta.Checking == meta.Checking && f.meta.SnapshotAt == meta.SnapshotAt && f.meta.Queued == meta.Queued {
		return nil, f
	}
	s := b.copyPacket(since, meta.Stream)
	h.annotateLocked(s)
	sorted := sync.OnceValue(func() *Snapshot { sortPending(s); return s })
	b.full = &poolResponse{meta: meta, sorted: sorted, body: newWireResponse(func() any { return sorted() })}
	return nil, b.full
}

// Advance a linked sequence atomically. An unrelated branch invalidates
// cached account counts, outstanding RPC reads and the previous delta base.
func (h *poolHub) accept(branch []*Block, reset bool) {
	h.Lock()
	defer h.Unlock()
	if reset {
		h.local = newInventory()
		h.current = nil
		h.stream = false
	}
	for _, block := range branch {
		h.coverage.block(block)
		h.head = block
		h.headChecked = time.Now()
		h.revision = max(h.revision+1, h.headChecked.UnixMilli())
		h.local.confirm(block, h.revision)
	}
}

func registerPools(mux *http.ServeMux) *poolHub {
	eth := &poolHub{eth: true, fetch: ethPool, local: newInventory()}
	tatumSnapshot := cachedSnapshot("tatum", 2*time.Minute, func() (*Snapshot, error) {
		snap, err := ethereumSnapshot(tatumRPC)
		if err == nil {
			eth.projects.observe(snap.Pending, 0)
		}
		return snap, err
	})
	eth.supplement = func() *Snapshot {
		s := tatumSnapshot()
		eth.Lock()
		eth.lastSupplement = s
		eth.Unlock()
		return s
	}
	city := &cityFeed{hub: eth}
	eth.city = city
	mux.HandleFunc("GET /pool/eth/compare", eth.compare(eth.latestSupplement))
	mux.HandleFunc("GET /pool/eth", func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("source") {
		case "", "publicnode":
			eth.ServeHTTP(w, r)
		case "txcity":
			city.ServeHTTP(w, r)
		default:
			http.Error(w, "Unknown pending source", http.StatusBadRequest)
		}
	})
	eth.btc = &poolHub{fetch: btcPool}
	mux.Handle("GET /pool/btc", eth.btc)
	return eth
}

// A slow periodic snapshot must not block the socket reader or force a
// reconnect. Only commit it to the same inventory and an unchanged baseline.
func (h *poolHub) refreshLive(inv *inventory) {
	h.Lock()
	if inv != h.local || h.current == nil || h.current != inv.pool {
		h.Unlock()
		return
	}
	base := h.current.baseline
	h.Unlock()
	snapshot, e := h.fetch()
	if e != nil {
		return
	}
	h.Lock()
	defer h.Unlock()
	if inv != h.local || !h.stream || h.current != inv.pool || h.current.baseline != base || !h.freshLocked() {
		return
	}
	inv.refreshSnapshot(snapshot, time.Now().UnixMilli(), true)
}
