package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"sort"
	"strings"
)

type Projection struct {
	Count  int     `json:"nTx"`
	VSize  float64 `json:"blockVSize"`
	Median float64 `json:"medianFee"`
}
type Snapshot struct {
	HeadID     string       `json:"headId,omitempty"`
	Detailed   *int         `json:"detailed,omitempty"`
	StreamOnly bool         `json:"streamOnly,omitempty"`
	Limit      int          `json:"coverageLimit,omitempty"`
	Checking   int          `json:"checking,omitempty"`
	Source     string       `json:"source,omitempty"`
	Stream     bool         `json:"stream,omitempty"`
	SnapshotAt int64        `json:"snapshotAt,omitempty"`
	Outside    []string     `json:"outside,omitempty"`
	At         int64        `json:"at"`
	Queued     int          `json:"queued"`
	Pending    []Tx         `json:"pending,omitempty"`
	IDs        []string     `json:"ids,omitempty"`
	Blocks     []Projection `json:"blocks,omitempty"`
	Total      int          `json:"total"`
	Base       int64        `json:"base,omitempty"`
	Removed    []string     `json:"removed,omitempty"`
}

func validHash(id string) bool {
	if len(id) != 64 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

type transaction struct{ BlockHash, BlockNumber, Hash, From, To, Nonce, Gas, GasPrice, Value, MaxFeePerGas, MaxPriorityFeePerGas, Input string }

func gwei(raw string) *float64 {
	if raw == "" {
		return nil
	}
	n := float64(num(raw)) / 1e9
	return &n
}
func (t transaction) included() bool { return t.BlockHash != "" || t.BlockNumber != "" }

func (t transaction) pending() (Tx, error) {
	t.From = strings.ToLower(t.From)
	t.To = strings.ToLower(t.To)
	t.Hash = strings.ToLower(t.Hash)
	nonce, err := quantityNonce(t.Nonce)
	if err != nil {
		return Tx{}, err
	}
	amount, ok := new(big.Int).SetString(t.Value, 0)
	if !ok || !strings.HasPrefix(t.Hash, "0x") || !validHash(t.Hash[2:]) || num(t.Gas) == 0 || t.From == "" || t.GasPrice == "" {
		return Tx{}, errors.New("invalid pending transaction")
	}
	return Tx{ID: t.Hash, Selector: callSelector(t.Input), Cap: gwei(t.MaxFeePerGas), Priority: gwei(t.MaxPriorityFeePerGas), From: t.From, To: t.To, Nonce: nonce, Gas: num(t.Gas), Amount: amount.String(), Fee: float64(num(t.GasPrice)) / 1e9, Size: min(5, 1+int(num(t.Gas)/40000))}, nil
}
func ethPool() (*Snapshot, error) { return ethereumSnapshot(publicRPC) }
func ethereumSnapshot(endpoint string) (*Snapshot, error) {
	var pool struct {
		Pending map[string]map[string]transaction
		Queued  map[string]map[string]json.RawMessage
	}
	if err := rpcAt(endpoint, "txpool_content", []any{}, &pool); err != nil {
		return nil, err
	}
	if pool.Pending == nil || pool.Queued == nil {
		return nil, errors.New("missing pool")
	}
	s := &Snapshot{}
	for _, group := range pool.Queued {
		s.Queued += len(group)
	}
	seen := map[string]bool{}
	for _, group := range pool.Pending {
		for _, t := range group {
			if t.included() {
				continue
			}
			tx, err := t.pending()
			if err != nil || seen[tx.ID] {
				return nil, errors.New("invalid pool entry")
			}
			seen[tx.ID] = true
			s.Pending = append(s.Pending, tx)

		}
	}
	sort.Slice(s.Pending, func(i, j int) bool {
		a, b := s.Pending[i], s.Pending[j]
		if a.Fee != b.Fee {
			return a.Fee > b.Fee
		}
		return a.ID < b.ID
	})
	s.Total = len(s.Pending)
	return s, nil
}
func btcPool() (*Snapshot, error) { return utxoPool(btcBase) }
func utxoPool(base string) (*Snapshot, error) {
	s := &Snapshot{}
	if err := read(base+"/mempool/txids", nil, &s.IDs); err != nil {
		return nil, err
	}
	if s.IDs == nil {
		return nil, errors.New("missing ids")
	}
	seen := make(map[string]bool, len(s.IDs))
	for _, id := range s.IDs {
		if !validHash(id) || seen[id] {
			return nil, errors.New("invalid mempool")
		}
		seen[id] = true
	}
	s.Total = len(s.IDs)
	// Bitcoin uses the ID inventory even if the upstream fee forecast
	// endpoint is unavailable. Litecoin still needs capacity estimates.
	if base == btcBase {
		return s, nil
	}
	if err := read(base+"/v1/fees/mempool-blocks", nil, &s.Blocks); err != nil {
		return nil, err
	}
	if len(s.Blocks) == 0 && s.Total > 0 {
		return nil, errors.New("missing projections")
	}
	return s, nil
}
