package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

const projectLimit = 512

type candidate struct {
	hits        int
	nft         bool
	last, retry time.Time
	entry       contract
	changed     int64
}

// One bounded discovery queue per relay. Nothing submitted by a client is
// used as an RPC target. All addresses come from the two feeds or a block.
type projectIndex struct {
	sync.Mutex
	known    map[string]contract
	seen     map[string]*candidate
	revision int64
	active   time.Time
	cursor   int64
}

func newProjectIndex() *projectIndex {
	return &projectIndex{known: contracts(nil), seen: make(map[string]*candidate), revision: time.Now().UnixMilli()}
}
func (p *projectIndex) update(c *candidate, entry contract) {
	if c.entry == entry {
		return
	}
	p.revision = max(p.revision+1, time.Now().UnixMilli())
	c.entry = entry
	c.changed = p.revision
}
func (p *projectIndex) observe(rows []Tx, cursor int64) {
	if p == nil || len(rows) == 0 {
		return
	}
	p.Lock()
	defer p.Unlock()
	if cursor > 0 {
		if cursor <= p.cursor {
			return
		}
		p.cursor = cursor
	}
	now := time.Now()
	for _, r := range rows {
		id := strings.ToLower(r.To)
		if !addressPattern.MatchString(id) || p.known[id].Name != "" || ((r.Selector == "" || r.Selector == "empty") && r.hint == "") {
			continue
		}
		c := p.seen[id]
		if c == nil {
			c = &candidate{}
			p.seen[id] = c
		}
		c.hits++
		c.last = now
		switch r.Selector {
		case "0x42842e0e", "0xb88d4fde", "0xf242432a", "0x2eb2c2d6":
			c.nft = true
		}
		// Receiving a call alone does not identify a contract. A matching
		// receipt log gives us an emitter before metadata queries finish.
		if r.hint != "" && (c.entry.Name == "" || c.entry.Category == "contract" && r.hint != "contract") {
			c.nft = c.nft || r.hint == "ERC-721"
			p.update(c, contract{Name: shortContract(id), Category: r.hint, Source: "Receipt log"})
		}
	}
	if len(p.seen) > projectLimit*2 {
		// Prune in one pass over a sorted slice, even on a large snapshot.
		ids := p.sorted()
		for _, id := range ids[projectLimit*2:] {
			delete(p.seen, id)
		}
	}
}
func shortContract(id string) string { return id[:6] + "…" + id[len(id)-4:] }
func (p *projectIndex) sorted() []string {
	ids := make([]string, 0, len(p.seen))
	for id := range p.seen {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := p.seen[ids[i]], p.seen[ids[j]]
		if !a.last.Equal(b.last) {
			return a.last.After(b.last)
		}
		if a.hits != b.hits {
			return a.hits > b.hits
		}
		return ids[i] < ids[j]
	})
	return ids
}
func (p *projectIndex) pick(now time.Time) string {
	p.Lock()
	defer p.Unlock()
	if now.Sub(p.active) > 45*time.Second {
		return ""
	}
	best := ""
	score := -1
	for id, c := range p.seen {
		if p.known[id].Name != "" || now.Before(c.retry) || now.Sub(c.last) > 5*time.Minute {
			continue
		}
		s := min(18, c.hits) + int(12-now.Sub(c.last).Seconds()/5)
		if c.nft {
			s += 25
		}
		if s > score || (s == score && id < best) {
			best = id
			score = s
		}
	}
	if best != "" {
		p.seen[best].retry = now.Add(2 * time.Minute)
	}
	return best
}
func (p *projectIndex) run() {
	for range time.Tick(3500 * time.Millisecond) {
		id := p.pick(time.Now())
		if id == "" {
			continue
		}
		entry, ok := identify(id)
		if !ok {
			continue
		}
		p.Lock()
		if c := p.seen[id]; c != nil {
			c.retry = time.Now().Add(6 * time.Hour)
			if entry.Name != "" {
				if entry.Category == "contract" && c.entry.Category != "" && c.entry.Category != "contract" {
					entry.Category = c.entry.Category
					entry.Source = "Receipt log + contract metadata"
				}
				p.update(c, entry)
			}
		}
		p.Unlock()
	}
}
func (p *projectIndex) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	p.Lock()
	p.active = time.Now()
	revision := p.revision
	w.Header().Set("Cache-Control", "no-store")
	if since == revision {
		p.Unlock()
		w.WriteHeader(304)
		return
	}
	entries := map[string]contract{}
	for _, id := range p.sorted() {
		c := p.seen[id]
		if c.entry.Name == "" || p.known[id].Name != "" {
			continue
		}
		if since == 0 || since > revision || c.changed > since {
			entries[id] = c.entry
		}
		if len(entries) == projectLimit {
			break
		}
	}
	p.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"version": 1, "chainId": 1, "updatedAt": revision, "entries": entries})
}

// Accept ABI strings and legacy bytes32. Control characters and formatting
// marks are unsuitable for project labels, including bidirectional overrides.
func contractText(raw string) string {
	if len(raw) > 514 || !strings.HasPrefix(raw, "0x") {
		return ""
	}
	b, err := hex.DecodeString(raw[2:])
	if err != nil {
		return ""
	}
	if len(b) == 32 {
		b = bytes.TrimRight(b, "\x00")
	} else if len(b) >= 64 && allZero(b[:31]) && b[31] == 32 && allZero(b[32:63]) && int(b[63]) <= len(b)-64 {
		b = b[64 : 64+int(b[63])]
	} else {
		return ""
	}
	if !utf8.Valid(b) || utf8.RuneCount(b) > 64 {
		return ""
	}
	s := strings.TrimSpace(string(b))
	for _, ch := range s {
		if !unicode.IsPrint(ch) {
			return ""
		}
	}
	return s
}
func allZero(b []byte) bool {
	for _, n := range b {
		if n != 0 {
			return false
		}
	}
	return true
}

type probeReply struct {
	ID     int
	Result string
}

func metadata(id string, replies []probeReply) (contract, bool) {
	var values [9]string
	for _, r := range replies {
		if r.ID >= 0 && r.ID < len(values) {
			values[r.ID] = r.Result
		}
	}
	code := values[0]
	if code == "" {
		return contract{}, false
	}
	if code == "0x" || strings.HasPrefix(code, "0xef0100") {
		return contract{}, true
	}
	if !strings.HasPrefix(code, "0x") || len(code) < 4 {
		return contract{}, false
	}
	if _, err := hex.DecodeString(code[2:]); err != nil {
		return contract{}, false
	}
	category := "contract"
	yes := "0x" + strings.Repeat("0", 63) + "1"
	no := "0x" + strings.Repeat("0", 64)
	supports := values[1] == yes && values[2] == no
	switch {
	case supports && values[3] == yes && values[4] == yes:
		category = "ERC-721 + ERC-1155"
	case supports && values[3] == yes:
		category = "ERC-721"
	case supports && values[4] == yes:
		category = "ERC-1155"
	case len(values[7]) == 66 && strings.HasPrefix(values[7], "0x"+strings.Repeat("0", 62)) && len(values[8]) == 66 && contractText(values[6]) != "":
		category = "ERC-20-like"
	}
	name := contractText(values[5])
	if name == "" || category == "ERC-20-like" {
		name = contractText(values[6])
	}
	if name == "" {
		name = shortContract(id)
	}
	return contract{Name: name, Category: category, Source: "On-chain · unverified"}, true
}

// One JSON-RPC batch for one newly seen destination. Reverts on optional
// queries are expected for generic contracts. Never fetch contract-supplied URLs.
func identify(id string) (contract, bool) {
	if !addressPattern.MatchString(id) {
		return contract{}, false
	}
	batch := []map[string]any{{"jsonrpc": "2.0", "id": 0, "method": "eth_getCode", "params": []any{id, "latest"}}}
	for i, data := range []string{"01ffc9a7", "ffffffff", "80ac58cd", "d9b67a26", "06fdde03", "95d89b41", "313ce567", "18160ddd"} {
		if i < 4 {
			data = "01ffc9a7" + data + strings.Repeat("0", 56)
		}
		call := map[string]string{"to": id, "data": "0x" + data, "gas": "0x186a0"}
		batch = append(batch, map[string]any{"jsonrpc": "2.0", "id": i + 1, "method": "eth_call", "params": []any{call, "latest"}})
	}
	payload, _ := json.Marshal(batch)
	var results []probeReply
	if read(publicRPC, payload, &results) != nil {
		return contract{}, false
	}
	return metadata(id, results)
}
