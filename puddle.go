package main

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

const puddleURL = "wss://puddle.network/mempool"

func puddleKey() string {
	if k := strings.TrimSpace(os.Getenv("PUDDLE_API_KEY")); k != "" {
		return k
	}
	raw, err := os.ReadFile(".env.puddle.local")
	if err != nil && !os.IsNotExist(err) {
		log.Print("Cannot read local Puddle key")
	}
	return strings.TrimSpace(string(raw))
}

// The normalized geth feed omits fee, gas and nonce fields. The default
// feed supplies decimal quantities (both quoted and unquoted) and bare hex.
func decodePuddle(raw []byte) (Tx, bool) {
	var r struct {
		TxID, From, To, Data string
		Value, Nonce         json.Number
		Chain                json.Number `json:"chain_id"`
		Gas                  json.Number `json:"gas_limit"`
		Fee                  json.Number `json:"gas_price"`
		Cap                  json.Number `json:"max_fee_per_gas"`
		Tip                  json.Number `json:"max_priority_fee_per_gas"`
	}
	if json.Unmarshal(raw, &r) != nil || r.Chain != "" && r.Chain != "1" || len(r.Value) > 78 {
		return Tx{}, false
	}
	hex := func(v string) string { return "0x" + strings.TrimPrefix(strings.ToLower(v), "0x") }
	quantity := func(v json.Number) string {
		if v == "" {
			return ""
		}
		n, e := strconv.ParseUint(v.String(), 10, 64)
		if e != nil {
			return "invalid"
		}
		return "0x" + strconv.FormatUint(n, 16)
	}
	t := transaction{Hash: hex(r.TxID), From: hex(r.From), Nonce: quantity(r.Nonce), Value: r.Value.String(), Input: hex(r.Data), Gas: quantity(r.Gas), GasPrice: quantity(r.Fee), MaxFeePerGas: quantity(r.Cap), MaxPriorityFeePerGas: quantity(r.Tip)}
	if r.To != "" {
		t.To = hex(r.To)
	}
	if t.GasPrice == "" {
		t.GasPrice = t.MaxFeePerGas
	}
	if t.GasPrice == "invalid" || t.MaxFeePerGas == "invalid" || t.MaxPriorityFeePerGas == "invalid" || strings.Trim(t.Value, "0123456789") != "" {
		return Tx{}, false
	}
	tx, err := t.pending()
	if err != nil || tx.Gas < 21000 || tx.Gas > 1<<53-1 || !addressPattern.MatchString(tx.From) || tx.To != "" && !addressPattern.MatchString(tx.To) {
		return Tx{}, false
	}
	return tx, true
}

// One connection for all viewers. Missing data never triggers per-hash RPCs.
func (h *poolHub) puddleEvent(tx Tx, at int64) {
	h.Lock()
	h.coverage.note(tx.ID, at, "puddle")
	inv := h.local
	key := nonceKey(tx)
	_, known := inv.accounts[key.sender]
	if b := h.current; b != nil && b == inv.pool && h.freshLocked() && known {
		if !b.ids[tx.ID] || b.rows[tx.ID].Rounded {
			b.begin()
		}
		inv.observe(tx, at)
	} else {
		// Preserve exact bodies even during startup or an upstream reconnect.
		// Coalesce replacements without spending a nonce read per hash.
		old, exists := inv.puddle[key]
		if (!exists && len(inv.puddle) < puddleLimit) || (exists && (tx.ID == old.ID || preferred(tx, old))) {
			tx.Seen = at / 1000
			inv.puddle[key] = tx
		}
	}
	h.Unlock()
	h.arrival(arrival{At: at, ID: tx.ID, Source: "puddle"})
}

func (h *poolHub) puddleSession(url, key string, stop <-chan struct{}) (string, bool) {
	d := websocket.Dialer{HandshakeTimeout: 8 * time.Second, EnableCompression: true}
	c, res, err := d.Dial(url, http.Header{"X-Puddle-Key": []string{key}})
	if err != nil {
		if res != nil {
			res.Body.Close()
			switch res.StatusCode {
			case 401, 402, 403:
				return "access denied", true
			case 429:
				return "rate limited", false
			}
		}
		return "unavailable", false
	}
	defer c.Close()
	name := "Puddle"
	if url == puddleReceiptURL {
		name = "Puddle receipts"
	}
	defer connected(name)()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-stop:
			c.Close()
		case <-done:
		}
	}()
	c.SetReadLimit(1 << 20)
	invalid := 0
	for {
		c.SetReadDeadline(time.Now().Add(45 * time.Second))
		_, raw, err := c.ReadMessage()
		if err != nil {
			var e *websocket.CloseError
			if errors.As(err, &e) && e.Code == websocket.ClosePolicyViolation {
				return "access denied", true
			}
			return "disconnected", false
		}
		if url == puddleReceiptURL {
			if h.receipts.ingest(raw) {
				event("Puddle receipts")
				invalid = 0
			} else {
				invalid++
			}
			if invalid >= 20 {
				return "unsupported receipt payload", false
			}
			continue
		}
		tx, ok := decodePuddle(raw)
		if !ok {
			invalid++
			if invalid >= 20 {
				return "unsupported payload", false
			}
			continue
		}
		invalid = 0
		h.puddleEvent(tx, time.Now().UnixMilli())
	}
}

func (h *poolHub) runPuddleFeed(url, key string, stop <-chan struct{}) {
	delay := 15 * time.Second
	for {
		start := time.Now()
		reason, permanent := h.puddleSession(url, key, stop)
		select {
		case <-stop:
			return
		default:
		}
		if permanent {
			log.Print("Puddle access denied. Check the server key and restart.")
			return
		}
		if time.Since(start) > 5*time.Minute {
			delay = 15 * time.Second
		}
		if reason == "rate limited" {
			delay = 5 * time.Minute
		}
		log.Printf("%s %s. Retrying in %s", url, reason, delay)
		select {
		case <-stop:
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, 5*time.Minute)
	}
}

// A second socket can bridge a primary reconnect only with a verified
// baseline and a fresh canonical head. Never treat it as a snapshot.
func (h *poolHub) puddleLiveLocked() bool {
	return h.eth && h.coverage != nil && h.coverage.puddleEnabled && h.current != nil && h.current == h.local.pool && h.freshLocked() && time.Since(time.UnixMilli(h.coverage.puddleAt)) < 15*time.Second && time.Since(time.UnixMilli(h.current.baseline)) < evidenceTTL
}

const puddleLimit = 24000

func (inv *inventory) mergePuddle(now int64) {
	started := false
	for key, tx := range inv.puddle {
		at := tx.Seen * 1000
		if now-at >= evidenceTTL.Milliseconds() {
			delete(inv.puddle, key)
			continue
		}
		if _, ok := inv.accounts[key.sender]; !ok {
			continue
		}
		if !started {
			inv.pool.begin()
			started = true
		}
		inv.observe(tx, at)
		delete(inv.puddle, key)
	}
}

// Choose a sender with multiple waiting nonces first, and reserve another
// slot for the oldest sender so single transactions also make progress.
func (inv *inventory) puddleSenders(senders []string, seen map[string]bool, limit int) []string {
	if len(inv.puddle) == 0 || len(senders) >= limit {
		return senders
	}
	counts := map[string]int{}
	for key := range inv.puddle {
		counts[key.sender]++
	}
	start := len(senders)
	for len(senders) < limit {
		var best string
		var oldest int64
		for k, tx := range inv.puddle {
			from := k.sender
			if seen[from] {
				continue
			}
			if _, ok := inv.accounts[from]; ok {
				continue
			}
			preferCount := len(senders) == start && limit-start > 1
			if best == "" || preferCount && counts[from] > counts[best] || (!preferCount || counts[from] == counts[best]) && (tx.Seen < oldest || tx.Seen == oldest && from < best) {
				best, oldest = from, tx.Seen
			}
		}
		if best == "" {
			break
		}
		seen[best] = true
		senders = append(senders, best)
	}
	return senders
}
