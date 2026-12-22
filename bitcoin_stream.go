package main

import (
	"encoding/json"
	"errors"
	"math"
	"strconv"
)

// mempool.interfaces.ts TransactionFlags. Prefer a specific data marker over
// a general script type. These describe activity, never wallet ownership.
func bitcoinActivity(flags uint64) string {
	switch {
	case flags&(1<<26) != 0:
		return "inscription"
	case flags&(1<<24) != 0:
		return "op-return"
	case flags&(1<<14) != 0:
		return "taproot"
	}
	return ""
}

type packed []json.RawMessage

func (r packed) transaction() (Tx, error) {
	var id string
	var fee sats
	var value uint64
	var size float64
	if len(r) < 4 || json.Unmarshal(r[0], &id) != nil || !validHash(id) || json.Unmarshal(r[1], &fee) != nil || json.Unmarshal(r[2], &size) != nil || size <= 0 || math.IsInf(size, 0) || json.Unmarshal(r[3], &value) != nil {
		return Tx{}, errors.New("invalid projected row")
	}
	tx := Tx{ID: id, Fee: float64(fee) / size, VSize: size, Size: min(5, 1+int(size/150)), Paid: strconv.FormatUint(uint64(fee), 10), Amount: strconv.FormatUint(value, 10)}
	if len(r) > 5 {
		var flags uint64
		if json.Unmarshal(r[5], &flags) == nil {
			tx.Activity = bitcoinActivity(flags)
		}
	}
	if len(r) > 6 {
		_ = json.Unmarshal(r[6], &tx.Seen)
	}
	return tx, nil
}

type projectionUpdate struct {
	Index             int
	Sequence          uint64
	BlockTransactions []packed
	Delta             *struct {
		Added   []packed
		Removed []string
	}
}

// Keep only the information needed for packing. Input scripts, witnesses
// and addresses never enter the pending inventory.
type btcArrival struct {
	Txid      string
	Fee       sats
	Weight    uint64
	Vsize     float64
	FirstSeen int64
	Flags     uint64
	Vin       []struct{ Txid string }
	Vout      []struct{ Value uint64 }
}
type btcMessage struct {
	Transactions *struct {
		Sequence uint64
		Added    []btcArrival
	} `json:"mempool-transactions"`
	Projection *projectionUpdate `json:"projected-block-transactions"`
	Changes    *struct {
		Sequence              uint64
		Added, Removed, Mined []string
	} `json:"mempool-txids"`
	Blocks []Projection `json:"mempool-blocks"`
}

// Source projections are a convenient bulk download of fee and size data.
// A projection change is never a removal. Only the sequenced inventory and
// the periodic full ID snapshot can retire a pending transaction.
func (b *book) bitcoin(msg btcMessage, last *uint64) error {
	p, c, details := msg.Projection, msg.Changes, msg.Transactions
	if p == nil && c == nil && details == nil {
		return nil
	}
	if c != nil && *last != 0 && c.Sequence != *last+1 {
		return errors.New("bitcoin sequence gap")
	}
	if details != nil && (c == nil || details.Sequence != c.Sequence) {
		return errors.New("unpaired bitcoin details")
	}
	if p != nil && (p.Index < 0 || p.Index >= 8) {
		return errors.New("unexpected projection")
	}
	if p != nil && p.BlockTransactions == nil && c == nil {
		return nil
	}
	// Invalid frames must leave even a disconnected display snapshot intact.
	var projected []Tx
	if p != nil && p.BlockTransactions != nil {
		projected = make([]Tx, 0, len(p.BlockTransactions))
		for _, row := range p.BlockTransactions {
			tx, err := row.transaction()
			if err != nil {
				return err
			}
			projected = append(projected, tx)
		}
	}
	if c != nil {
		for _, id := range c.Added {
			if !validHash(id) {
				return errors.New("invalid added id")
			}
		}
	}
	b.begin()
	if c != nil {
		*last = c.Sequence
		for _, id := range c.Added {
			if !b.ids[id] {
				b.ids[id] = true
				b.mark(id)
			}
		}
		for _, id := range c.Removed {
			b.remove(id)
		}
		for _, id := range c.Mined {
			b.remove(id)
		}
	}
	if details != nil {
		for _, r := range details.Added {
			if !b.ids[r.Txid] {
				continue
			}
			size := r.Vsize
			if r.Weight > 0 {
				size = float64(r.Weight) / 4
			}
			if size <= 0 || size > 1e6 {
				continue
			}
			tx := Tx{ID: r.Txid, Fee: float64(r.Fee) / size, VSize: size, Paid: strconv.FormatUint(uint64(r.Fee), 10), Size: min(5, 1+int(size/150)), Activity: bitcoinActivity(r.Flags), Seen: r.FirstSeen}
			var value uint64
			for _, out := range r.Vout {
				value += out.Value
			}
			tx.Amount = strconv.FormatUint(value, 10)
			parents := make(map[string]bool)
			for _, in := range r.Vin {
				if b.ids[in.Txid] && in.Txid != r.Txid && !parents[in.Txid] {
					parents[in.Txid] = true
					tx.Parents = append(tx.Parents, in.Txid)
				}
			}
			b.put(tx)
		}
	}
	if p != nil && p.BlockTransactions != nil {
		if *last == 0 {
			*last = p.Sequence
		}
		for _, tx := range projected {
			// Before the first inventory, stage rows privately. seedBitcoin
			// filters them before publication. Preserve richer live inputs.
			if _, ok := b.rows[tx.ID]; !ok && (b.ids[tx.ID] || b.baseline == 0) {
				b.put(tx)
			}
		}
	}
	return nil
}
