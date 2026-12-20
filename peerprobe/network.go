package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/forkid"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth/protocols/eth"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/dnsdisc"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/params"
	"golang.org/x/time/rate"
)

type network struct {
	spare                             *rate.Limiter
	db                                *sql.DB
	obs                               *observations
	stop                              context.CancelFunc
	limit                             int64
	down, up, dials, sessions, active atomic.Int64
	productive, rejected, ended       atomic.Int64
}

type counted struct {
	net.Conn
	n *network
}

func (c *counted) Read(b []byte) (int, error) {
	size, err := c.Conn.Read(b)
	if c.n.down.Add(int64(size))+c.n.up.Load() >= c.n.limit {
		c.n.stop()
	}
	return size, err
}

func (c *counted) Write(b []byte) (int, error) {
	size, err := c.Conn.Write(b)
	if c.n.up.Add(int64(size))+c.n.down.Load() >= c.n.limit {
		c.n.stop()
	}
	return size, err
}

func (n *network) Dial(ctx context.Context, peer *enode.Node) (net.Conn, error) {
	dest, ok := peer.TCPEndpoint()
	ip := dest.Addr().Unmap()
	if !ok || !ip.IsGlobalUnicast() || ip.IsPrivate() || dest.Port() < 1024 {
		return nil, errors.New("need a public peer")
	}
	// Once connected, look for redundancy slowly. Avoid constantly
	// cycling through DNS candidates while useful traffic is flowing.
	if n.active.Load() > 0 {
		if err := n.spare.Wait(ctx); err != nil {
			return nil, err
		}
	}
	n.dials.Add(1)
	d := net.Dialer{Timeout: 5 * time.Second}
	conn, err := d.DialContext(ctx, "tcp", dest.String())
	if err != nil {
		return nil, err
	}
	return &counted{conn, n}, nil
}

var genesis = core.DefaultGenesisBlock().ToBlock()

func (n *network) status(version uint) (eth.StatusPacket, error) {
	var head string
	var height, stamp uint64
	err := n.db.QueryRow("SELECT id,json_extract(detail,'$.height'),json_extract(detail,'$.time') FROM events WHERE chain='eth' AND kind='block' ORDER BY seq DESC LIMIT 1").Scan(&head, &height, &stamp)
	if err != nil {
		return eth.StatusPacket{}, fmt.Errorf("read ETH head (start processor first): %w", err)
	}
	age := time.Since(time.Unix(int64(stamp), 0))
	var hash common.Hash
	if age > 2*time.Minute || age < -12*time.Second || hash.UnmarshalText([]byte(head)) != nil || hash == (common.Hash{}) || height == 0 {
		return eth.StatusPacket{}, errors.New("processor needs a fresh Ethereum head")
	}
	return eth.StatusPacket{
		ProtocolVersion: uint32(version), NetworkID: 1, Genesis: params.MainnetGenesisHash,
		ForkID:        forkid.NewID(params.MainnetChainConfig, genesis, height, stamp),
		EarliestBlock: height, LatestBlock: height, LatestBlockHash: hash,
	}, nil
}

func handshake(rw p2p.MsgReadWriter, local eth.StatusPacket) error {
	if err := p2p.Send(rw, eth.StatusMsg, &local); err != nil {
		return err
	}
	msg, err := rw.ReadMsg()
	if err != nil {
		return err
	}
	var remote eth.StatusPacket
	if msg.Code != eth.StatusMsg || msg.Size > 1024 || msg.Decode(&remote) != nil ||
		remote.ProtocolVersion != local.ProtocolVersion || remote.NetworkID != local.NetworkID ||
		remote.Genesis != local.Genesis || remote.ForkID.Hash != local.ForkID.Hash ||
		remote.LatestBlockHash == (common.Hash{}) || remote.EarliestBlock > remote.LatestBlock {
		return errors.New("incompatible ETH status")
	}
	return nil
}

func (n *network) start(peers int) (*p2p.Server, error) {
	if _, err := n.status(eth.ETH70); err != nil {
		return nil, err
	}
	n.spare = rate.NewLimiter(rate.Every(5*time.Second), 1)
	key, err := crypto.GenerateKey()
	if err != nil {
		return nil, err
	}
	// Only use Geth's signed mainnet DNS tree. No public listeners or port mapping.
	tree := params.KnownDNSNetwork(params.MainnetGenesisHash, "all")
	nodes, err := dnsdisc.NewClient(dnsdisc.Config{RateLimit: 2}).NewIterator(tree)
	if err != nil {
		return nil, err
	}
	srv := &p2p.Server{Config: p2p.Config{
		Name: "TxStreet/PeerProbe/0.1", PrivateKey: key, Dialer: n, MaxPeers: peers, MaxPendingPeers: peers,
		DialRatio: 1, DiscAddr: "127.0.0.1:0",
	}}
	for _, version := range []uint{eth.ETH70, eth.ETH69} {
		srv.Protocols = append(srv.Protocols, p2p.Protocol{Name: "eth", Version: version, Length: 18, DialCandidates: nodes,
			Run: func(peer *p2p.Peer, rw p2p.MsgReadWriter) error {
				local, err := n.status(version)
				if err != nil {
					return err
				}
				timeout := time.AfterFunc(6*time.Second, func() { peer.Disconnect(p2p.DiscReadTimeout) })
				err = handshake(rw, local)
				timeout.Stop()
				if err != nil {
					return err
				}
				n.sessions.Add(1)
				n.active.Add(1)
				defer n.active.Add(-1)
				log.Printf("Ethereum mainnet peer connected (eth/%d)", version)
				s := session{obs: n.obs, version: version}
				productive := false
				idle := time.AfterFunc(30*time.Second, func() { peer.Disconnect(p2p.DiscReadTimeout) })
				defer idle.Stop()
				for {
					msg, err := rw.ReadMsg()
					if err != nil {
						n.ended.Add(1)
						return err
					}
					if err = s.handle(msg, rw, time.Now().UnixMilli()); err != nil {
						n.rejected.Add(1)
						log.Printf("rejected peer packet code=%d size=%d", msg.Code, msg.Size)
						return err
					}
					if msg.Code == eth.TransactionsMsg || msg.Code == eth.NewPooledTransactionHashesMsg {
						idle.Reset(30 * time.Second)
						if !productive {
							n.productive.Add(1)
							productive = true
						}
					}
				}
			}})
	}
	if err = srv.Start(); err != nil {
		nodes.Close()
		return nil, err
	}
	return srv, nil
}
