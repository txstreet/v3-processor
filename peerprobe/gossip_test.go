package main

import (
	"bytes"
	"context"
	"encoding/json"
	"math/big"
	"net"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth/protocols/eth"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rlp"
)

func newSession() *session {
	return &session{version: eth.ETH70, obs: &observations{seen: make(map[common.Hash]observation)}}
}

func packet(t *testing.T, code uint64, v any) p2p.Msg {
	t.Helper()
	data, err := rlp.EncodeToBytes(v)
	if err != nil {
		t.Fatal(err)
	}
	return p2p.Msg{Code: code, Size: uint32(len(data)), Payload: bytes.NewReader(data)}
}

type wire struct{ in, out p2p.Msg }

func (w *wire) ReadMsg() (p2p.Msg, error)  { return w.in, nil }
func (w *wire) WriteMsg(msg p2p.Msg) error { w.out = msg; return nil }

func TestHandshake(t *testing.T) {
	local := eth.StatusPacket{NetworkID: 1, Genesis: params.MainnetGenesisHash, ProtocolVersion: 70, LatestBlockHash: common.HexToHash("0x12")}
	for _, change := range []func(*eth.StatusPacket){nil, func(p *eth.StatusPacket) { p.NetworkID++ }, func(p *eth.StatusPacket) { p.Genesis = common.Hash{} }, func(p *eth.StatusPacket) { p.ForkID.Hash[0]++ }, func(p *eth.StatusPacket) { p.ProtocolVersion++ }} {
		other := local
		if change != nil {
			change(&other)
		}
		err := handshake(&wire{in: packet(t, eth.StatusMsg, other)}, local)
		if (err != nil) != (change != nil) {
			t.Fatalf("wrong handshake decision %v", err)
		}
	}
}

func signed(t *testing.T, chain int64) *types.Transaction {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := types.SignNewTx(key, types.LatestSignerForChainID(big.NewInt(chain)), &types.DynamicFeeTx{
		ChainID: big.NewInt(chain), Nonce: 4, GasFeeCap: big.NewInt(15), GasTipCap: big.NewInt(2), Gas: 54000, To: &common.Address{1}, Value: big.NewInt(11), Data: []byte{1, 2, 3, 4, 5},
	})
	if err != nil {
		t.Fatal(err)
	}
	return tx
}

func TestAnnounceFetchAndBroadcast(t *testing.T) {
	s := newSession()
	var w wire
	var buf bytes.Buffer
	s.obs.stream = newStream(&buf)
	tx := signed(t, 1)
	a := eth.NewPooledTransactionHashesPacket71{Hashes: []common.Hash{tx.Hash(), tx.Hash(), {3}, {4}}, Types: []byte{2, 2, 3, 2}, Sizes: []uint32{120, 120, 128, maxBody + 1}}
	if err := s.handle(packet(t, eth.NewPooledTransactionHashesMsg, a), &w, 100); err != nil {
		t.Fatal(err)
	}
	var req eth.GetPooledTransactionsPacket
	if w.out.Code != eth.GetPooledTransactionsMsg || w.out.Decode(&req) != nil || len(req.GetPooledTransactionsRequest) != 1 || req.GetPooledTransactionsRequest[0] != tx.Hash() {
		t.Fatal("wrong fetch")
	}
	reply := eth.PooledTransactionsRLPPacket{RequestId: req.RequestId}
	raw, err := rlp.EncodeToBytes(tx)
	if err != nil {
		t.Fatal(err)
	}
	reply.PooledTransactionsRLPResponse = []rlp.RawValue{raw}
	if err = s.handle(packet(t, eth.PooledTransactionsMsg, reply), &w, 120); err != nil {
		t.Fatal(err)
	}
	if err = s.handle(packet(t, eth.TransactionsMsg, []*types.Transaction{tx, signed(t, 5), types.NewTx(&types.LegacyTx{})}), &w, 130); err != nil {
		t.Fatal(err)
	}
	close(s.obs.stream.queue)
	if err = <-s.obs.stream.done; err != nil {
		t.Fatal(err)
	}
	var c candidate
	if json.Unmarshal(buf.Bytes(), &c) != nil || c.Hash != tx.Hash() || c.At != 120 || c.Selector != "0x01020304" || c.Cap != "15" || c.Tip != "2" || c.Value != "11" || c.Nonce != 4 {
		t.Fatal("wrong candidate", buf.String())
	}
	if s.obs.bodies != 1 || len(s.obs.seen) != 3 || s.obs.seen[tx.Hash()].first != 100 {
		t.Fatal(s.obs)
	}
}

func TestUntrustedMessages(t *testing.T) {
	s := newSession()
	var w wire
	if s.handle(p2p.Msg{Size: maxPacket + 1}, &w, 1) == nil {
		t.Fatal("large packet")
	}
	if s.announce(eth.NewPooledTransactionHashesPacket71{Sizes: []uint32{1}}, 1, &w) == nil {
		t.Fatal("unaligned announcement")
	}
	var list rlp.RawList[*types.Transaction]
	if err := list.Append(signed(t, 1)); err != nil {
		t.Fatal(err)
	}
	if s.accept(&list, map[common.Hash]bool{{1}: true}, 2) == nil || s.obs.bodies != 0 {
		t.Fatal("accepted unsolicited reply")
	}
	if err := s.handle(packet(t, eth.GetPooledTransactionsMsg, eth.GetPooledTransactionsPacket{RequestId: 11}), &w, 3); err != nil {
		t.Fatal(err)
	}
	var empty eth.PooledTransactionsPacket
	if w.out.Code != eth.PooledTransactionsMsg || w.out.Decode(&empty) != nil || empty.RequestId != 11 || empty.List.Len() != 0 {
		t.Fatal("nonempty response")
	}
}

func TestConcurrentPeers(t *testing.T) {
	s := newSession()
	tx := signed(t, 1)
	var g sync.WaitGroup
	for i := range 6 {
		msg := packet(t, eth.TransactionsMsg, []*types.Transaction{tx})
		g.Go(func() {
			peer := session{obs: s.obs}
			if err := peer.handle(msg, &wire{}, 100+int64(i)); err != nil {
				t.Error(err)
			}
		})
	}
	g.Wait()
	if s.obs.bodies != 1 || s.obs.seen[tx.Hash()].body != 100 {
		t.Fatal("lost earliest receipt")
	}
}

func TestTransferLimit(t *testing.T) {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	n := &network{limit: 4, stop: stop}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := counted{a, n}
	go func() { b.Write([]byte("abcd")) }()
	if _, err := c.Read(make([]byte, 4)); err != nil || ctx.Err() == nil || n.down.Load() != 4 {
		t.Fatal("transfer limit")
	}
}
