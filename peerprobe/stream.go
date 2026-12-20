package main

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// Experimental local NDJSON only. No signatures or replayable serialized bodies.
// Keep the fee caps in wei, since the effective price depends on block base fee.
type candidate struct {
	Kind     string          `json:"kind"`
	At       int64           `json:"atMs"`
	Hash     common.Hash     `json:"id"`
	From     common.Address  `json:"from"`
	To       *common.Address `json:"to"`
	Type     byte            `json:"type"`
	Nonce    uint64          `json:"nonce"`
	Gas      uint64          `json:"gasLimit"`
	Size     uint64          `json:"bytes"`
	Value    string          `json:"valueWei"`
	Cap      string          `json:"feeCapWei"`
	Tip      string          `json:"tipCapWei"`
	Selector string          `json:"selector,omitempty"`
}

// A slow local consumer must not stall the socket reader or change timing.
type stream struct {
	queue   chan candidate
	done    chan error
	dropped atomic.Int64
}

func newStream(w io.Writer) *stream {
	s := &stream{queue: make(chan candidate, 512), done: make(chan error, 1)}
	go func() {
		enc := json.NewEncoder(w)
		for c := range s.queue {
			if err := enc.Encode(c); err != nil {
				s.done <- err
				return
			}
		}
		s.done <- nil
	}()
	return s
}
func (s *stream) emit(tx *types.Transaction, from common.Address, at int64) {
	c := candidate{Kind: "eth.peer.observed", At: at, Hash: tx.Hash(), From: from, To: tx.To(), Type: tx.Type(), Nonce: tx.Nonce(), Gas: tx.Gas(), Size: tx.Size(), Value: tx.Value().String(), Cap: tx.GasFeeCap().String(), Tip: tx.GasTipCap().String()}
	if len(tx.Data()) >= 4 && tx.To() != nil {
		c.Selector = "0x" + hex.EncodeToString(tx.Data()[:4])
	}
	select {
	case s.queue <- c:
	default:
		s.dropped.Add(1)
	}
}
