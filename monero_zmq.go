package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"maps"
	"net"
	"os"
	"strings"
	"time"
)

// Receive only the single-part Monero PUB messages. Use the ZMTP 3.0 NULL
// SUB subset (rfc.zeromq.org/spec/23) to enforce limits before allocation
// and keep the relay portable without a native libzmq dependency.
const xmrTopic = "json-minimal-txpool_add"

func xmrFrame(r io.Reader, command bool) ([]byte, error) {
	var h [9]byte
	if _, err := io.ReadFull(r, h[:2]); err != nil {
		return nil, err
	}
	if h[0] & ^byte(2) != 0 && !command || command && h[0] & ^byte(2) != 4 {
		return nil, badXMR
	}
	n := uint64(h[1])
	if h[0]&2 != 0 {
		if _, err := io.ReadFull(r, h[2:]); err != nil {
			return nil, err
		}
		n = binary.BigEndian.Uint64(h[1:])
	}
	if n == 0 || n > 128<<10 {
		return nil, badXMR
	}
	b := make([]byte, n)
	_, err := io.ReadFull(r, b)
	return b, err
}
func xmrSubscribe(c net.Conn) error {
	var greeting [64]byte
	greeting[0], greeting[8], greeting[9], greeting[10] = 255, 1, 127, 3
	copy(greeting[12:], "NULL")
	if _, err := c.Write(greeting[:]); err != nil {
		return err
	}
	var peer [64]byte
	if _, err := io.ReadFull(c, peer[:]); err != nil {
		return err
	}
	if peer[0] != 255 || peer[10] != 3 || !bytes.Equal(peer[12:32], greeting[12:32]) {
		return badXMR
	}
	ready := "\x05READY\x0bSocket-Type\x00\x00\x00\x03SUB"
	if _, err := c.Write(append([]byte{4, byte(len(ready))}, ready...)); err != nil {
		return err
	}
	msg, err := xmrFrame(c, true)
	if err != nil || !bytes.HasPrefix(msg, []byte("\x05READY")) {
		return badXMR
	}
	_, err = c.Write(append([]byte{0, byte(1 + len(xmrTopic)), 1}, xmrTopic...))
	return err
}

type xmrNotice struct {
	ID   string
	Size int `json:"blob_size"`
	Fee  uint64
}

func xmrNotices(b []byte) ([]xmrNotice, error) {
	data, ok := bytes.CutPrefix(b, []byte(xmrTopic+":"))
	var a []xmrNotice
	if !ok || json.Unmarshal(data, &a) != nil || len(a) == 0 || len(a) > 512 {
		return nil, badXMR
	}
	for _, v := range a {
		if !xmrID(v.ID) || v.Size < 60 || v.Size > 16<<20 || v.Fee == 0 || v.Fee > 1e18 {
			return nil, badXMR
		}
	}
	return a, nil
}
func xmrListen(ctx context.Context, host string, receive func([]xmrNotice)) error {
	c, err := (&net.Dialer{Timeout: 4 * time.Second}).DialContext(ctx, "tcp", host)
	if err != nil {
		return err
	}
	defer c.Close()
	stop := context.AfterFunc(ctx, func() { c.Close() })
	defer stop()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if err = xmrSubscribe(c); err != nil {
		return err
	}
	for {
		c.SetReadDeadline(time.Now().Add(60 * time.Second))
		b, err := xmrFrame(c, false)
		if err != nil {
			return err
		}
		a, err := xmrNotices(b)
		if err != nil {
			return err
		}
		receive(a)
	}
}

// One shared subscription per relay, stopped when the last viewer leaves.
func (f *xmrFeed) watch() func() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.viewers++
	if f.viewers == 1 {
		hosts, custom := os.LookupEnv("TXSTREET_XMR_ZMQ")
		if !custom && os.Getenv("TXSTREET_XMR_NODES") == "" {
			hosts = "node.monerodevs.org:18084,xmr.support:18083,p2pmd.xmrvsbeast.com:18083,node2.monerodevs.org:18084"
		}
		ctx, cancel := context.WithCancel(context.Background())
		f.cancel = cancel
		if hosts != "" {
			go f.subscribe(ctx, strings.Split(hosts, ","))
		}
	}
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.viewers--
		if f.viewers == 0 {
			f.cancel()
			f.lastPush = time.Time{}
		}
	}
}
func (f *xmrFeed) subscribe(ctx context.Context, hosts []string) {
	for i := 0; ctx.Err() == nil; i++ {
		xmrListen(ctx, strings.TrimSpace(strings.TrimPrefix(hosts[i%len(hosts)], "tcp://")), func(a []xmrNotice) {
			f.mu.Lock()
			defer f.mu.Unlock()
			if ctx.Err() == nil {
				f.push(a, time.Now())
			}
		})
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

// Unauthenticated notifications are provisional. Never use them to
// populate the RPC cache or any confirmed block.
func (f *xmrFeed) push(a []xmrNotice, now time.Time) {
	old := f.last
	if old == nil || old.Pending == nil || f.failed || now.Sub(f.checked) > 12*time.Second || len(old.Pending)+len(a) > 10000 {
		return
	}
	f.lastPush = now
	seen := make(map[string]bool, len(old.Pending)+len(old.Block.Rows))
	for _, r := range old.Block.Rows {
		seen[r.ID] = true
	}
	for _, r := range old.Pending {
		seen[r.ID] = true
	}
	p := *old
	p.Pending = old.Pending[:len(old.Pending):len(old.Pending)]
	for _, v := range a {
		if seen[v.ID] {
			continue
		}
		seen[v.ID] = true
		p.Pending = append(p.Pending, xmrRow{ID: v.ID, Size: v.Size, Atomic: v.Fee, Fee: float64(v.Fee) / 1000 / float64(v.Size), Paid: xmrMoney(v.Fee), Seen: now.Unix(), provisional: true})
	}
	if len(p.Pending) == len(old.Pending) {
		return
	}
	p.Stats = maps.Clone(old.Stats)
	p.Stats["Pending source"] = "ZeroMQ + RPC"
	p.At = max(old.At+1, now.UnixMilli())
	xmrPoolStats(&p)
	f.observeArrivals(&p)
	f.last = &p
	if f.changed != nil {
		close(f.changed)
		f.changed = nil
	}
}

// Nodes see broadcasts at slightly different times. Preserve first-seen
// timestamps but retire unmatched notices immediately when the head changes.
func reconcileXMR(p, old *xmrPacket, now time.Time) {
	if old == nil || p.Pending == nil {
		return
	}
	indices := make(map[string]int, len(p.Pending))
	for i, r := range p.Pending {
		indices[r.ID] = i
	}
	for _, r := range old.Pending {
		if !r.provisional {
			continue
		}
		if i, ok := indices[r.ID]; ok {
			p.Pending[i].Seen = r.Seen
		} else if p.Block.ID == old.Block.ID && now.Unix()-r.Seen < 10 && len(p.Pending) < 10000 {
			p.Pending = append(p.Pending, r)
		}
	}
}
