package main

import (
	"errors"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/eth/protocols/eth"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rlp"
)

const (
	maxHashes = 100000
	maxBody   = 128 << 10
	maxPacket = 2 << 20
)

type observation struct{ first, body, requested int64 }
type observations struct {
	sync.Mutex
	stream                    *stream
	seen                      map[common.Hash]observation
	dropped, bodies, requests int
}
type request struct {
	at  int64
	ids map[common.Hash]bool
}
type session struct {
	obs     *observations
	version uint
	next    uint64
	pending map[uint64]request
}

func (s *session) announce(p eth.NewPooledTransactionHashesPacket71, at int64, w p2p.MsgWriter) error {
	if len(p.Hashes) > 5000 || len(p.Hashes) != len(p.Types) || len(p.Types) != len(p.Sizes) {
		return errors.New("invalid announcements")
	}
	if s.pending == nil {
		s.pending = make(map[uint64]request)
	}
	for id, q := range s.pending {
		if at-q.at >= 5000 {
			delete(s.pending, id)
		}
	}
	var want []common.Hash
	var size uint32
	// Bound both the initial pool download and concurrent work. Record even
	// skipped announcements so the report shows what hash-only coverage hides.
	o := s.obs
	o.Lock()
	for i, h := range p.Hashes {
		if h == (common.Hash{}) {
			continue
		}
		t := o.seen[h]
		if t.first == 0 {
			if len(o.seen) >= maxHashes {
				o.dropped++
				continue
			}
			t.first = at
		} else if at < t.first {
			t.first = at
		}
		if len(s.pending) < 16 && len(want) < 64 && p.Types[i] != types.BlobTxType &&
			p.Sizes[i] > 0 && p.Sizes[i] <= maxBody && size+p.Sizes[i] <= 256<<10 &&
			t.body == 0 && (t.requested == 0 || at-t.requested >= 5000) {
			want = append(want, h)
			t.requested = at
			size += p.Sizes[i]
		}
		o.seen[h] = t
	}
	o.requests += len(want)
	o.Unlock()
	if len(want) == 0 {
		return nil
	}
	s.next++
	q := request{at: at, ids: make(map[common.Hash]bool, len(want))}
	for _, h := range want {
		q.ids[h] = true
	}
	s.pending[s.next] = q
	return p2p.Send(w, eth.GetPooledTransactionsMsg, &eth.GetPooledTransactionsPacket{RequestId: s.next, GetPooledTransactionsRequest: want})
}

var signer = types.LatestSigner(params.MainnetChainConfig)

// Only count a signed mainnet envelope. No nonce, balance or execution
// guarantees, and no payloads or peer identities retained.
func (s *session) accept(list *rlp.RawList[*types.Transaction], allowed map[common.Hash]bool, at int64) error {
	if list.Len() > 5000 || allowed != nil && list.Len() > len(allowed) {
		return errors.New("too many transactions")
	}
	txs, err := list.Items()
	if err != nil {
		return err
	}
	for _, tx := range txs {
		if tx == nil || tx.Type() == types.BlobTxType || tx.Size() > maxBody {
			continue
		}
		h := tx.Hash()
		if allowed != nil {
			if !allowed[h] {
				return errors.New("unexpected transaction")
			}
			delete(allowed, h)
		}
		if tx.Protected() && tx.ChainId().Cmp(params.MainnetChainConfig.ChainID) != 0 {
			continue
		}
		from, err := types.Sender(signer, tx)
		if err != nil {
			continue
		}
		o := s.obs
		o.Lock()
		t := o.seen[h]
		if t.first == 0 && len(o.seen) >= maxHashes {
			o.dropped++
			o.Unlock()
			continue
		}
		if t.first == 0 || at < t.first {
			t.first = at
		}
		firstBody := t.body == 0
		if firstBody {
			o.bodies++
		}
		if t.body == 0 || at < t.body {
			t.body = at
		}
		o.seen[h] = t
		o.Unlock()
		if firstBody && o.stream != nil {
			o.stream.emit(tx, from, at)
		}
	}
	return nil
}

func (s *session) handle(msg p2p.Msg, w p2p.MsgWriter, at int64) error {
	if msg.Size > maxPacket {
		return errors.New("oversized ETH packet")
	}
	switch msg.Code {
	case eth.NewPooledTransactionHashesMsg:
		if msg.Size > 256<<10 {
			return errors.New("oversized announcement")
		}
		var p eth.NewPooledTransactionHashesPacket71
		if err := msg.Decode(&p); err != nil {
			return err
		}
		return s.announce(p, at, w)
	case eth.TransactionsMsg:
		var list rlp.RawList[*types.Transaction]
		if err := msg.Decode(&list); err != nil {
			return err
		}
		return s.accept(&list, nil, at)
	case eth.PooledTransactionsMsg:
		var p eth.PooledTransactionsPacket
		if err := msg.Decode(&p); err != nil {
			return err
		}
		q, ok := s.pending[p.RequestId]
		if !ok {
			return nil
		} // late reply
		delete(s.pending, p.RequestId)
		return s.accept(&p.List, q.ids, at)
	case eth.BlockRangeUpdateMsg:
		return msg.Discard()
	case eth.GetBlockHeadersMsg, eth.GetBlockBodiesMsg, eth.GetPooledTransactionsMsg, eth.GetReceiptsMsg:
		// We store no historical data and never broadcast or serve transactions.
		var req struct {
			ID   uint64
			Rest []rlp.RawValue `rlp:"tail"`
		}
		if msg.Size > 256<<10 {
			return errors.New("oversized request")
		}
		if err := msg.Decode(&req); err != nil {
			return err
		}
		if msg.Code == eth.GetReceiptsMsg && s.version >= eth.ETH70 {
			return p2p.Send(w, eth.ReceiptsMsg, &eth.ReceiptsPacket70{RequestId: req.ID})
		}
		return p2p.Send(w, msg.Code+1, []any{req.ID, []common.Hash{}})
	default:
		return errors.New("unexpected ETH packet")
	}
}
