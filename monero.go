package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// The Monero street uses the same StreetSnapshot contract as native extensions.
// Street polling is aggregate. Explicit historical lookups use public hashes only.
type xmrRow struct {
	provisional bool
	ID          string  `json:"id"`
	Size        int     `json:"size"`
	Fee         float64 `json:"fee"`
	Paid        string  `json:"paid"`
	Seen        int64   `json:"seen,omitempty"`
	Payment     string  `json:"payment,omitempty"`
	Atomic      uint64  `json:"-"`
}
type xmrBlock struct {
	ID        string   `json:"id"`
	Parent    string   `json:"parent"`
	Height    uint64   `json:"height"`
	Timestamp int64    `json:"timestamp"`
	Limit     uint64   `json:"limit"`
	Used      uint64   `json:"used"`
	Rows      []xmrRow `json:"rows"`
}
type xmrPacket struct {
	Block   xmrBlock       `json:"block"`
	Pending []xmrRow       `json:"pending"`
	Stats   map[string]any `json:"stats"`
	At      int64          `json:"at"`
}
type xmrNode struct {
	base  string
	retry time.Time
}
type xmrArrival struct {
	at          int64
	count, size int
}
type xmrFeed struct {
	records           xmrRecords
	viewers           int
	cancel            context.CancelFunc
	changed           chan struct{}
	checked, lastPush time.Time
	arrivals          []xmrArrival
	baseline          int64
	failed            bool
	mu                sync.Mutex
	nodes             []xmrNode
	active            int
	last              *xmrPacket
	next              time.Time
}

func newMonero() *xmrFeed {
	hosts := os.Getenv("TXSTREET_XMR_NODES")
	if hosts == "" {
		hosts = "https://xmr.privacygateway.io,https://xmr.hostingwire.net,https://connect.xmr-node.org,https://node.chaoswg.dev"
	}
	f := &xmrFeed{}
	for _, host := range strings.Split(hosts, ",") {
		if host = strings.TrimRight(strings.TrimSpace(host), "/"); host != "" {
			f.nodes = append(f.nodes, xmrNode{base: host})
		}
	}
	return f
}

var badXMR = errors.New("invalid or incomplete Monero response")

func (n xmrNode) get(ctx context.Context, path string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", n.base+"/"+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "TxStreet/3.0 (+https://txstreet.com)")
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return badXMR
	}
	return json.NewDecoder(io.LimitReader(res.Body, 16<<20)).Decode(out)
}
func xmrID(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil && strings.ToLower(id) == id
}
func xmrMoney(a uint64) string {
	return strings.TrimRight(strings.TrimRight(fmt.Sprintf("%d.%012d", a/1e12, a%1e12), "0"), ".") + " XMR"
}

// Only recognize the conventional public-key + nonce prefix. An encrypted
// payment ID is ciphertext, never a recipient identifier.
func xmrPayment(extra []int) string {
	if len(extra) < 37 || extra[0] != 1 || extra[33] != 2 {
		return ""
	}
	size, kind := extra[34]-1, extra[35]
	if !(size == 8 && kind == 1 || size == 32 && kind == 0) || len(extra) < 36+size {
		return ""
	}
	var b strings.Builder
	if kind == 1 {
		b.WriteString("Encrypted · ")
	}
	for _, v := range extra[36 : 36+size] {
		if v < 0 || v > 255 {
			return ""
		}
		fmt.Fprintf(&b, "%02x", v)
	}
	return b.String()
}
func (n xmrNode) rows(ctx context.Context, ids []string, cache map[string]xmrRow, height uint64) ([]xmrRow, error) {
	if len(ids) > 10000 {
		return nil, badXMR
	}
	missing := []string{}
	seen := map[string]bool{}
	for _, id := range ids {
		if !xmrID(id) || seen[id] {
			return nil, badXMR
		}
		seen[id] = true
		if _, ok := cache[id]; !ok {
			missing = append(missing, id)
		}
	}
	for len(missing) > 0 {
		batch := missing[:min(len(missing), 50)]
		missing = missing[len(batch):]
		var result struct {
			Status string
			Txs    []struct {
				ID     string `json:"tx_hash"`
				Hex    string `json:"as_hex"`
				JSON   string `json:"as_json"`
				Pool   bool   `json:"in_pool"`
				Height uint64 `json:"block_height"`
			}
		}
		if n.get(ctx, "get_transactions", map[string]any{"txs_hashes": batch, "decode_as_json": true, "prune": false}, &result) != nil || result.Status != "OK" || len(result.Txs) != len(batch) {
			return nil, badXMR
		}
		for i, t := range result.Txs {
			if t.ID != batch[i] || t.Pool != (height == 0) || height != 0 && t.Height != height || len(t.Hex) == 0 || len(t.Hex)%2 != 0 {
				return nil, badXMR
			}
			var tx struct {
				Extra []int
				RCT   struct {
					Fee *uint64 `json:"txnFee"`
				} `json:"rct_signatures"`
			}
			if json.Unmarshal([]byte(t.JSON), &tx) != nil || tx.RCT.Fee == nil {
				return nil, badXMR
			}
			fee, size := *tx.RCT.Fee, len(t.Hex)/2
			row := xmrRow{ID: t.ID, Size: size, Fee: float64(fee) / 1000 / float64(size), Paid: xmrMoney(fee), Payment: xmrPayment(tx.Extra), Atomic: fee}
			if t.Pool {
				row.Seen = time.Now().Unix()
			}
			cache[t.ID] = row
		}
	}
	rows := make([]xmrRow, len(ids))
	for i, id := range ids {
		rows[i] = cache[id]
	}
	return rows, nil
}

type xmrInfo struct {
	Status, Nettype            string
	Synchronized               bool
	Height, Difficulty, Target uint64
	Tip                        string `json:"top_block_hash"`
	Limit                      uint64 `json:"block_weight_limit"`
	Median                     uint64 `json:"block_weight_median"`
	DB                         uint64 `json:"database_size"`
	PoolSize                   int    `json:"tx_pool_size"`
}

func (n xmrNode) read(ctx context.Context, old *xmrPacket) (*xmrPacket, error) {
	var info xmrInfo
	if n.get(ctx, "get_info", struct{}{}, &info) != nil || info.Status != "OK" || info.Nettype != "mainnet" || !info.Synchronized || info.Height < 2 || !xmrID(info.Tip) || info.Limit == 0 {
		return nil, badXMR
	}
	cache := map[string]xmrRow{}
	p := &xmrPacket{Stats: map[string]any{"Difficulty": info.Difficulty, "Block weight limit": info.Limit, "Median block weight": info.Median}}
	if info.DB > 0 {
		p.Stats["Node database"] = fmt.Sprintf("%.1f GB", float64(info.DB)/1e9)
	}
	if info.Target > 0 {
		p.Stats["Network hashrate"] = fmt.Sprintf("%.2f GH/s", float64(info.Difficulty)/float64(info.Target)/1e9)
	}
	if old != nil {
		if old.Block.Height > info.Height-1 {
			return nil, badXMR
		}
		if old.Block.ID == info.Tip {
			p.Block = old.Block
			for _, key := range []string{"Confirmed TPS", "Median block interval", "Median block size", "Median transactions per block"} {
				if v, ok := old.Stats[key]; ok {
					p.Stats[key] = v
				}
			}
		}
		for _, t := range old.Pending {
			if !t.provisional {
				cache[t.ID] = t
			}
		}
	}
	if p.Block.ID == "" {
		block, err := n.readBlock(ctx, info.Height-1, info.Tip, info.Limit, cache)
		if err != nil {
			return nil, err
		}
		p.Block = *block
	}
	if p.Block.Height != info.Height-1 {
		return nil, badXMR
	}
	var pool struct {
		Status string
		Hashes []string `json:"tx_hashes"`
	}
	if n.get(ctx, "get_transaction_pool_hashes", struct{}{}, &pool) != nil || pool.Status != "OK" || len(pool.Hashes) == 0 && info.PoolSize > 0 {
		return p, badXMR
	}
	confirmed := map[string]bool{}
	for _, t := range p.Block.Rows {
		confirmed[t.ID] = true
	}
	for _, id := range pool.Hashes {
		if confirmed[id] {
			return p, badXMR
		}
	}
	rows, err := n.rows(ctx, pool.Hashes, cache, 0)
	if err != nil {
		return p, err
	}
	p.Pending = rows
	reconcileXMR(p, old, time.Now())
	if old == nil || p.Block.ID != old.Block.ID {
		n.headerStats(ctx, p)
	}
	xmrPoolStats(p)
	return p, nil
}
func xmrPoolStats(p *xmrPacket) {
	rows := p.Pending
	var total uint64
	size := 0
	fees := make([]uint64, len(rows))
	rates := make([]float64, len(rows))
	for i, t := range rows {
		total += t.Atomic
		size += t.Size
		fees[i] = t.Atomic
		rates[i] = t.Fee
	}
	p.Stats["Pool bytes"] = size
	p.Stats["Pool fees"] = xmrMoney(total)
	if len(fees) > 0 {
		sort.Slice(fees, func(i, j int) bool { return fees[i] < fees[j] })
		sort.Float64s(rates)
		p.Stats["Median fee rate"] = fmt.Sprintf("%.3f nXMR/B", (rates[len(rates)/2]+rates[(len(rates)-1)/2])/2)
		lo, hi := fees[(len(fees)-1)/2], fees[len(fees)/2]
		p.Stats["Median fee"] = xmrMoney(lo + (hi-lo)/2)
	}
}
func (f *xmrFeed) refresh() *xmrPacket {
	f.mu.Lock()
	defer f.mu.Unlock()
	if time.Now().Before(f.next) {
		if !f.failed && f.last != nil && time.Now().UnixMilli()-f.last.At < 12000 {
			return f.last
		}
		return nil
	}
	var best *xmrPacket
	for i := 0; i < len(f.nodes); i++ {
		idx := (f.active + i) % len(f.nodes)
		node := &f.nodes[idx]
		if time.Now().Before(node.retry) {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
		p, err := node.read(ctx, f.last)
		cancel()
		if err == nil && (best == nil || p.Block.Height >= best.Block.Height) {
			best = p
			if idx != f.active {
				f.baseline = 0
			}
			f.active = idx
			break
		}
		node.retry = time.Now().Add(30 * time.Second)
		if p != nil && (best == nil || p.Block.Height > best.Block.Height) {
			best = p
		}
		if i >= 1 {
			f.active = (idx + 1) % len(f.nodes)
			break
		}
	}
	f.next = time.Now().Add(3 * time.Second)
	f.failed = best == nil
	if best != nil {
		f.checked = time.Now()
		best.At = f.checked.UnixMilli()
		if f.last != nil {
			best.At = max(best.At, f.last.At+1)
		}
		if best.Pending != nil {
			best.Stats["Pending source"] = "RPC"
			if f.checked.Sub(f.lastPush) < 60*time.Second {
				best.Stats["Pending source"] = "ZeroMQ + RPC"
			}
		}
		f.observeArrivals(best)
		f.last = best
	} else {
		f.next = time.Now().Add(time.Second)
	}
	return best
}
func (f *xmrFeed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p := f.refresh()
	w.Header().Set("Cache-Control", "no-store")
	if p == nil {
		http.Error(w, "Monero feed unavailable", 503)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(p)
}

// Seed the display from linked headers so the first viewer need not wait for
// two confirmations. A restricted node may decline this optional request.
func (n xmrNode) headerStats(ctx context.Context, p *xmrPacket) {
	if p.Block.Height < 12 {
		return
	}
	var result struct {
		Result struct {
			Headers []struct {
				Hash      string
				Prev      string `json:"prev_hash"`
				Timestamp int64
				Count     int `json:"num_txes"`
				Size      int `json:"block_size"`
			}
		}
	}
	req := map[string]any{"jsonrpc": "2.0", "id": "0", "method": "get_block_headers_range", "params": map[string]any{"start_height": p.Block.Height - 12, "end_height": p.Block.Height}}
	short, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if n.get(short, "json_rpc", req, &result) != nil {
		return
	}
	h := result.Result.Headers
	if len(h) != 13 || h[12].Hash != p.Block.ID || h[12].Timestamp <= h[0].Timestamp {
		return
	}
	var counts, sizes, intervals []int
	total := 0
	for i, r := range h[1:] {
		if r.Prev != h[i].Hash || r.Count < 0 || r.Size <= 0 {
			return
		}
		intervals = append(intervals, int(r.Timestamp-h[i].Timestamp))
		counts = append(counts, r.Count)
		sizes = append(sizes, r.Size)
		total += r.Count
	}
	duration := float64(h[12].Timestamp - h[0].Timestamp)
	sort.Ints(intervals)
	sort.Ints(counts)
	sort.Ints(sizes)
	p.Stats["Confirmed TPS"] = float64(total) / duration
	p.Stats["Median block interval"] = fmt.Sprintf("%.1f s", float64(intervals[5]+intervals[6])/2)
	p.Stats["Median block size"] = fmt.Sprintf("%d B", (sizes[5]+sizes[6])/2)
	p.Stats["Median transactions per block"] = float64(counts[5]+counts[6]) / 2
}

// Public daemons expose snapshots. Between snapshots send only additions and
// removals to the browser. A reconnect or a changed head always gets a full
// packet, so a missed removal cannot survive a reset.
type xmrDelta struct {
	Base    int64          `json:"base"`
	At      int64          `json:"at"`
	Added   []xmrRow       `json:"added"`
	Removed []string       `json:"removed"`
	Stats   map[string]any `json:"stats"`
}

func xmrUpdate(previous, current *xmrPacket, since int64) any {
	if previous == nil || since != previous.At || current.Block.ID != previous.Block.ID || current.Pending == nil || previous.Pending == nil {
		return current
	}
	old := make(map[string]xmrRow, len(previous.Pending))
	for _, r := range previous.Pending {
		old[r.ID] = r
	}
	d := xmrDelta{Base: since, At: current.At, Stats: current.Stats, Added: []xmrRow{}, Removed: []string{}}
	for _, r := range current.Pending {
		if prior, exists := old[r.ID]; !exists || prior.Payment != r.Payment || prior.Atomic != r.Atomic || prior.Size != r.Size {
			if exists {
				d.Removed = append(d.Removed, r.ID)
			}
			d.Added = append(d.Added, r)
		}
		delete(old, r.ID)
	}
	for id := range old {
		d.Removed = append(d.Removed, id)
	}
	return d
}
func (f *xmrFeed) stream(w http.ResponseWriter, r *http.Request) {
	up := websocket.Upgrader{EnableCompression: true, HandshakeTimeout: 5 * time.Second}
	if origin := os.Getenv("TXSTREET_WEB_ORIGIN"); origin != "" {
		up.CheckOrigin = func(r *http.Request) bool { return allowedOrigin(r, origin) }
	}
	conn, err := up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	m := traffic["xmr"]
	m.Active.Add(1)
	m.Opens.Add(1)
	defer m.Active.Add(-1)
	unwatch := f.watch()
	defer unwatch()
	conn.SetReadLimit(32)
	var last *xmrPacket
	for {
		conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return
		}
		since, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || since < 0 {
			return
		}
		if last != nil {
			f.mu.Lock()
			delay := time.Until(f.next)
			same := last == f.last
			if f.changed == nil {
				f.changed = make(chan struct{})
			}
			changed := f.changed
			f.mu.Unlock()
			if same && delay > 0 {
				select {
				case <-changed:
				case <-time.After(delay):
				case <-r.Context().Done():
					return
				}
			}
		}
		current := f.refresh()
		if current == nil {
			return
		}
		conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if conn.WriteJSON(xmrUpdate(last, current, since)) != nil {
			return
		}
		m.Frames.Add(1)
		last = current
	}
}

// Do not count the initial population or a replacement node's inventory
// as fresh arrivals. Report only the interval actually observed.
func (f *xmrFeed) observeArrivals(p *xmrPacket) {
	if p.Pending == nil || f.last == nil || f.last.Pending == nil || p.At-f.last.At > 15000 || f.baseline == 0 {
		f.arrivals = nil
		f.baseline = p.At
		return
	}
	existing := map[string]bool{}
	for _, r := range f.last.Pending {
		existing[r.ID] = true
	}
	sample := xmrArrival{at: p.At}
	for _, r := range p.Pending {
		if !existing[r.ID] {
			sample.count++
			sample.size += r.Size
		}
	}
	f.arrivals = append(f.arrivals, sample)
	for len(f.arrivals) > 0 && f.arrivals[0].at <= p.At-300000 {
		f.baseline = f.arrivals[0].at
		f.arrivals = f.arrivals[1:]
	}
	secs := float64(p.At-f.baseline) / 1000
	if secs < 3 {
		return
	}
	var count, size int
	for _, s := range f.arrivals {
		count += s.count
		size += s.size
	}
	p.Stats["New pending/s"] = float64(count) / secs
	p.Stats["New pending bytes/s"] = float64(size) / secs
	p.Stats["Observed window"] = fmt.Sprintf("%.0f s", secs)
}

func (n xmrNode) readBlock(ctx context.Context, height uint64, hash string, limit uint64, cache map[string]xmrRow) (*xmrBlock, error) {
	params := map[string]any{"height": height}
	if height == 0 {
		params = map[string]any{"hash": hash}
	}
	var response struct {
		Result struct {
			Status string
			Hashes []string `json:"tx_hashes"`
			Header struct {
				Hash      string
				Parent    string `json:"prev_hash"`
				Height    uint64
				Weight    uint64 `json:"block_weight"`
				Count     int    `json:"num_txes"`
				Timestamp int64
				Orphan    bool `json:"orphan_status"`
			} `json:"block_header"`
		}
	}
	if n.get(ctx, "json_rpc", map[string]any{"jsonrpc": "2.0", "id": "0", "method": "get_block", "params": params}, &response) != nil {
		return nil, badXMR
	}
	b := response.Result.Header
	if response.Result.Status != "OK" || !xmrID(b.Hash) || (hash != "" && b.Hash != hash) || !xmrID(b.Parent) || b.Height == 0 || (height != 0 && b.Height != height) || b.Orphan || b.Timestamp <= 0 || b.Weight == 0 || b.Count != len(response.Result.Hashes) {
		return nil, badXMR
	}
	rows, err := n.rows(ctx, response.Result.Hashes, cache, b.Height)
	if err != nil {
		return nil, err
	}
	return &xmrBlock{b.Hash, b.Parent, b.Height, b.Timestamp, limit, b.Weight, rows}, nil
}
