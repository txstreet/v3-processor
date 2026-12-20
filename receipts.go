package main

import (
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"
)

const puddleReceiptURL = "wss://puddle.network/receipts"

type blockReceipt struct {
	TransactionHash, BlockHash, GasUsed, Status, EffectiveGasPrice string
	Logs                                                           []receiptLog
}
type receiptFrame struct {
	ID     string       `json:"txid"`
	Hash   string       `json:"block_hash"`
	Height uint64       `json:"block_number"`
	Gas    uint64       `json:"cumulative_gas"`
	Status *uint64      `json:"status"`
	Logs   []receiptLog `json:"logs"`
}

type receiptBatch struct {
	rows  map[string]receiptFrame
	bytes int
}
type receiptCache struct {
	sync.Mutex
	batches map[string]*receiptBatch
	order   []string
	last    time.Time
}

func receiptHex(s string) string { return "0x" + strings.TrimPrefix(strings.ToLower(s), "0x") }
func (c *receiptCache) ingest(raw []byte) bool {
	var f receiptFrame
	if json.Unmarshal(raw, &f) != nil || f.Height == 0 || f.Status == nil || *f.Status > 1 || f.Logs == nil || f.Gas < 21000 {
		return false
	}
	f.Hash = receiptHex(f.Hash)
	f.ID = receiptHex(f.ID)
	if !validHash(f.Hash[2:]) || !validHash(f.ID[2:]) {
		return false
	}
	for i := range f.Logs {
		l := &f.Logs[i]
		l.Address = receiptHex(l.Address)
		l.Data = receiptHex(l.Data)
		if !addressPattern.MatchString(l.Address) || len(l.Topics) > 4 {
			return false
		}
		if _, err := hex.DecodeString(l.Data[2:]); err != nil {
			return false
		}
		for j, t := range l.Topics {
			l.Topics[j] = receiptHex(t)
			if !validHash(l.Topics[j][2:]) {
				return false
			}
		}
	}
	c.Lock()
	defer c.Unlock()
	if c.batches == nil {
		c.batches = map[string]*receiptBatch{}
	}
	b := c.batches[f.Hash]
	if b == nil {
		if len(c.order) >= 3 {
			delete(c.batches, c.order[0])
			c.order = c.order[1:]
		}
		c.order = append(c.order, f.Hash)
		b = &receiptBatch{rows: map[string]receiptFrame{}}
		c.batches[f.Hash] = b
	}
	if _, exists := b.rows[f.ID]; exists {
		return true
	}
	if b.bytes+len(raw) > 16<<20 || len(b.rows) >= 8192 {
		return false
	}
	b.bytes += len(raw)
	b.rows[f.ID] = f
	c.last = time.Now()
	return true
}
func quantity(n uint64) string { return "0x" + strconv.FormatUint(n, 16) }

// Only the canonical RPC block supplies ordering, membership and effective
// prices. A gap anywhere invalidates the cumulative gas differences.
func (c *receiptCache) match(hash string, height, total uint64, ids []string) []blockReceipt {
	if c == nil {
		return nil
	}
	deadline := time.Now().Add(2200 * time.Millisecond)
	for {
		c.Lock()
		b := c.batches[hash]
		if b != nil && len(b.rows) >= len(ids) {
			defer c.Unlock()
			if len(b.rows) != len(ids) {
				return nil
			}
			out := make([]blockReceipt, len(ids))
			var used, index uint64
			for i, id := range ids {
				f, ok := b.rows[id]
				if !ok || f.Height != height || f.Gas <= used || f.Gas-used < 21000 {
					return nil
				}
				logs := append([]receiptLog(nil), f.Logs...)
				for j := range logs {
					logs[j].Index = quantity(index)
					index++
				}
				out[i] = blockReceipt{BlockHash: hash, TransactionHash: id, GasUsed: quantity(f.Gas - used), Status: quantity(*f.Status), Logs: logs}
				used = f.Gas
			}
			if used != total {
				return nil
			}
			return out
		}
		active := time.Since(c.last) < 30*time.Second
		c.Unlock()
		if !active || time.Now().After(deadline) {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
}
