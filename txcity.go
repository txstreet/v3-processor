package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const cityLimit = 3000
const cityURL = "https://api.txcity.io/static/live/pendingTxs-ETH"

// TxStreet v2's compact wire format. tot is ETH rounded by the processor,
// not an exact wei value. Preserve that distinction until a hash lookup.
type cityRow struct {
	Tx, Fr, To, Bh, Chain string
	G                     uint64
	Gp, Mfpg, Mpfpg       *float64
	N, An                 *uint64
	Tot                   json.Number
	T                     int64
	Dh                    []string
}

func (r cityRow) decode() (Tx, bool) {
	id, from, to := strings.ToLower(r.Tx), strings.ToLower(r.Fr), strings.ToLower(r.To)
	if r.Bh != "" || (r.Chain != "" && r.Chain != "ETH") || !strings.HasPrefix(id, "0x") || !validHash(id[2:]) || !addressPattern.MatchString(from) || (to != "" && !addressPattern.MatchString(to)) || r.G < 21000 || r.G > 1<<53-1 || r.N == nil || r.An == nil || *r.N < *r.An || *r.N > 1<<53-1 || r.Gp == nil || *r.Gp < 0 || r.T <= 0 {
		return Tx{}, false
	}
	if r.Mfpg != nil && *r.Mfpg < 0 || r.Mpfpg != nil && *r.Mpfpg < 0 {
		return Tx{}, false
	}
	value, ok := new(big.Rat).SetString(r.Tot.String())
	if !ok || value.Sign() < 0 {
		return Tx{}, false
	}
	value.Mul(value, big.NewRat(1e18, 1))
	if !value.IsInt() {
		return Tx{}, false
	}
	price := func(v *float64) *float64 {
		if v == nil {
			return nil
		}
		g := *v / 1e9
		return &g
	}
	return Tx{ID: id, From: from, To: to, Gas: r.G, Fee: *r.Gp / 1e9, Cap: price(r.Mfpg), Priority: price(r.Mpfpg), Nonce: *r.N, Amount: value.Num().String(), Rounded: true, Size: min(5, 1+int(r.G/40000)), Seen: r.T / 1000}, true
}

// The secondary inventory is deliberately separate. Only confirmed chain
// evidence and the shared RPC budget cross the provider boundary.
type cityFeed struct {
	hub *poolHub
	sync.Mutex
	last       time.Time
	running    bool
	book       *book
	checking   int
	streamOnly bool
	updated    time.Time
	epoch      *inventory
}

func (c *cityFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	c.Lock()
	c.last = time.Now()
	if !c.running {
		c.running = true
		go c.run()
	}
	c.Unlock()
	// Only wait for first synchronization. Stop immediately on client cancellation.
	deadline := time.Now().Add(15 * time.Second)
	var headID string
	for {
		c.hub.Lock()
		c.Lock()
		ready := c.book != nil && c.epoch == c.hub.local && c.hub.freshLocked() && time.Since(c.updated) < 12*time.Second
		if ready {
			// A confirmation can land between a publish tick and a browser poll.
			c.book.sweep(c.epoch.accounts, nil)
			headID = c.hub.head.ID
			c.hub.Unlock()
			break
		}
		c.Unlock()
		c.hub.Unlock()
		if time.Now().After(deadline) {
			http.Error(w, "TxCity synchronizing", 503)
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	if since == c.book.at {
		c.Unlock()
		w.WriteHeader(304)
		return
	}
	s := c.book.packet(since, true)
	s.Source = "txcity"
	s.HeadID = headID
	s.Limit = cityLimit
	s.Checking = c.checking
	s.StreamOnly = c.streamOnly
	c.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

func (c *cityFeed) auto() bool { return c.hub.coverage != nil && c.hub.coverage.cityEnabled }

func (c *cityFeed) run() {
	for {
		err := c.session()
		c.Lock()
		c.book = nil
		if !c.auto() && time.Since(c.last) > 35*time.Second {
			c.running = false
			c.Unlock()
			return
		}
		c.Unlock()
		if err != nil {
			fmt.Println("TxCity:", err)
		}
		time.Sleep(cityRetry)
	}
}

type cityEvent struct {
	add    *cityRow
	remove []string
}

func parseCityEvent(frame string) (cityEvent, error) {
	var data []json.RawMessage
	if !strings.HasPrefix(frame, "42") || json.Unmarshal([]byte(frame[2:]), &data) != nil || len(data) < 2 {
		return cityEvent{}, nil
	}
	var e cityEvent
	var err error
	switch string(data[0]) {
	case `"tx"`:
		err = json.Unmarshal(data[1], &e.add)
		if e.add != nil {
			e.remove = e.add.Dh
		}
	case `"deleteTxs"`:
		err = json.Unmarshal(data[1], &e.remove)
	}
	return e, err
}

// Engine.IO v4, default namespace only. Join before fetching the baseline.
// A broken stream forces a new subscription and a new baseline.
func citySocket(ws *websocket.Conn, events chan<- cityEvent, done <-chan struct{}) {
	defer close(events)
	for {
		ws.SetReadDeadline(time.Now().Add(40 * time.Second))
		_, raw, err := ws.ReadMessage()
		if err != nil || len(raw) == 0 {
			return
		}
		frame := string(raw)
		reply := ""
		switch {
		case strings.HasPrefix(frame, "0{"):
			reply = "40"
		case strings.HasPrefix(frame, "40"):
			reply = `42["join-room","ETH-transactions"]`
		case frame == "2":
			reply = "3"
		case frame == "1" || frame == "41" || strings.HasPrefix(frame, "44"):
			return
		case strings.HasPrefix(frame, "42"):
			event, err := parseCityEvent(frame)
			if err != nil {
				return
			}
			select {
			case events <- event:
			case <-done:
				return
			}
		}
		if reply != "" {
			ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if ws.WriteMessage(websocket.TextMessage, []byte(reply)) != nil {
				return
			}
			if strings.HasPrefix(reply, "42") {
				select {
				case events <- cityEvent{}:
				case <-done:
					return
				}
			}
		}
	}
}

type cityCandidates struct {
	rows       map[entryKey]Tx
	removed    map[string]int64
	baseline   int64
	streamOnly bool
}

func (pool *cityCandidates) apply(e cityEvent, now int64) {
	if len(e.remove) > 0 {
		for _, id := range e.remove {
			pool.removed[strings.ToLower(id)] = now
		}
		for k, t := range pool.rows {
			if pool.removed[t.ID] != 0 {
				delete(pool.rows, k)
			}
		}
	}
	if e.add == nil {
		return
	}
	tx, ok := e.add.decode()
	if !ok || pool.removed[tx.ID] != 0 || tx.Seen > now+60 {
		return
	}
	k := nonceKey(tx)
	if old, ok := pool.rows[k]; !ok || old.ID == tx.ID || preferred(tx, old) {
		pool.rows[k] = tx
	}
}

func (pool *cityCandidates) refresh() {
	var list []cityRow
	if read(cityURL, nil, &list) != nil {
		list = nil
	}
	pool.seed(list, time.Now())
}

func (pool *cityCandidates) seed(list []cityRow, at time.Time) {
	now := at.Unix()
	pool.baseline = at.UnixMilli()
	for id, ts := range pool.removed {
		if now-ts > 300 {
			delete(pool.removed, id)
		}
	}
	for k, t := range pool.rows {
		if t.Seen < now-120 {
			delete(pool.rows, k)
		}
	}
	// The public CDN can cache the v2 file for hours. Never let a stale
	// file replace verified live arrivals or masquerade as a fresh pool.
	var newest int64
	for _, row := range list {
		newest = max(newest, row.T/1000)
	}
	pool.streamOnly = len(list) == 0 || len(list) > cityLimit || newest < now-120 || newest > now+60
	if pool.streamOnly {
		return
	}
	for i := range list {
		pool.apply(cityEvent{add: &list[i]}, now)
	}
}

func (c *cityFeed) session() error {
	d := websocket.Dialer{EnableCompression: true, HandshakeTimeout: 8 * time.Second}
	ws, _, err := d.Dial("wss://socket.txcity.io/socket.io/?EIO=4&transport=websocket", nil)
	if err != nil {
		return err
	}
	defer ws.Close()
	defer connected("TxCity")()
	ws.SetReadLimit(2 << 20)
	events := make(chan cityEvent, 2048)
	done := make(chan struct{})
	defer close(done)
	go citySocket(ws, events, done)
	if _, ok := <-events; !ok {
		return errors.New("join failed")
	}
	pool := cityCandidates{rows: map[entryKey]Tx{}, removed: map[string]int64{}}
	if !c.auto() {
		pool.refresh()
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var checking sync.Mutex
	for {
		select {
		case e, ok := <-events:
			if !ok {
				return errors.New("stream disconnected")
			}
			now := time.Now()
			if c.auto() {
				c.hub.earlyEvent(e, now.UnixMilli())
				c.Lock()
				idle := time.Since(c.last) > 35*time.Second
				c.Unlock()
				if idle {
					continue
				}
			}
			pool.apply(e, now.Unix())
		case <-ticker.C:
			c.Lock()
			idle := time.Since(c.last) > 35*time.Second
			c.Unlock()
			if idle {
				if c.auto() {
					pool.baseline = 0
					continue
				}
				return nil
			}
			if time.Since(time.UnixMilli(pool.baseline)) >= time.Minute {
				pool.refresh()
			}
			c.hub.readHead(headHint{})
			inv, batch := c.publish(&pool)
			if len(batch) > 0 && checking.TryLock() {
				go func() {
					defer checking.Unlock()
					if err := c.hub.verify(inv, batch, false); err != nil {
						fmt.Println("TxCity:", err)
					}
				}()
			}
		}
	}
}

// Rebuild the eligible view from verified accounts, then send only changes.
// New live arrivals get checked first while the 3,000-row list warms up.
func (c *cityFeed) publish(pool *cityCandidates) (*inventory, []string) {
	rows := make([]Tx, 0, len(pool.rows))
	for _, tx := range pool.rows {
		rows = append(rows, tx)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Seen == rows[j].Seen {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Seen > rows[j].Seen
	})
	h := c.hub
	h.Lock()
	defer h.Unlock()
	c.Lock()
	defer c.Unlock()
	inv := h.local
	if !h.freshLocked() {
		c.book = nil
		return inv, nil
	}
	keep := map[string]Tx{}
	wanted := map[string]bool{}
	var batch []string
	c.checking = 0
	for _, tx := range rows {
		state, ok := inv.accounts[tx.From]
		if !ok {
			c.checking++
			if len(batch) < nonceBatch && !wanted[tx.From] {
				batch = append(batch, tx.From)
				wanted[tx.From] = true
			}
			continue
		}
		if tx.Nonce < state.next {
			delete(pool.rows, nonceKey(tx))
			continue
		}
		if len(keep) >= cityLimit {
			continue
		}
		tx.AccountNonce = &state.next
		keep[tx.ID] = tx
	}
	if len(keep) == 0 && (c.checking > 0 || c.book == nil) {
		c.book = nil
		return inv, batch
	}
	c.streamOnly = pool.streamOnly
	c.updated = time.Now()
	if c.book == nil || c.epoch != inv {
		c.epoch = inv
		c.book = newBook(true, &Snapshot{}, c.updated.UnixMilli())
	}
	b := c.book
	b.begin()
	b.baseline = pool.baseline
	for id := range b.rows {
		if _, ok := keep[id]; !ok {
			b.remove(id)
		}
	}
	for id, tx := range keep {
		if old, ok := b.rows[id]; !ok || *old.AccountNonce != *tx.AccountNonce {
			b.put(tx)
		}
	}
	return inv, batch
}
