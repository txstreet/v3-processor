package main

import (
	"bufio"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Bounded labels only. Never retain request paths, origins, account IDs or peer addresses.
type counters struct {
	Active, Opens, Bytes, Frames, Snapshots, Requests, HTTPBytes atomic.Int64
}

var traffic = map[string]*counters{"eth": {}, "btc": {}, "ltc": {}, "xmr": {}, "bch": {}, "other": {}}
var started = time.Now()

type upstream struct {
	RetryAt                                                   int64
	Connected                                                 bool
	Disconnects, Events, Last, Calls, Errors, Limited, Millis int64
}
type chainSample struct {
	At, Height, Timestamp, Pending int64
	Receipts                       string
}

var metricLock sync.Mutex
var providers = map[string]*upstream{"Flashbots": {}, "PublicNode": {}, "Puddle": {}, "Puddle receipts": {}, "TxCity": {}, "mempool.space": {}, "Litecoin Space": {}, "Tatum": {}}
var samples = map[string]chainSample{}

func noteSample(chain string, b *Block, pool observedPool) {
	metricLock.Lock()
	defer metricLock.Unlock()
	s := samples[chain]
	s.At = time.Now().Unix()
	s.Pending = -1
	if pool != nil {
		s.Pending = int64(len(pool))
	}
	if b != nil {
		s.Height = int64(b.Height)
		s.Timestamp = b.Timestamp
		s.Receipts = b.ReceiptSource
	}
	samples[chain] = s
}
func connected(name string) func() {
	metricLock.Lock()
	providers[name].Connected = true
	metricLock.Unlock()
	return func() {
		metricLock.Lock()
		defer metricLock.Unlock()
		p := providers[name]
		p.Connected = false
		p.Disconnects++
	}
}
func event(name string) {
	metricLock.Lock()
	defer metricLock.Unlock()
	if p := providers[name]; p != nil {
		p.Events++
		p.Last = time.Now().Unix()
	}
}

type measuredTransport struct{ http.RoundTripper }

func (t measuredTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	at := time.Now()
	res, err := t.RoundTripper.RoundTrip(r)
	name := map[string]string{"rpc.flashbots.net": "Flashbots", "ethereum-rpc.publicnode.com": "PublicNode", "ethereum-mainnet.gateway.tatum.io": "Tatum", "mempool.space": "mempool.space", "litecoinspace.org": "Litecoin Space"}[r.URL.Hostname()]
	if p := providers[name]; p != nil {
		metricLock.Lock()
		p.Calls++
		p.Millis += time.Since(at).Milliseconds()
		if err != nil || res.StatusCode >= 400 {
			p.Errors++
		}
		if res != nil && res.StatusCode == 429 {
			p.Limited++
		}
		metricLock.Unlock()
	}
	return res, err
}

type countedConn struct {
	net.Conn
	count *counters
}

func (c countedConn) Write(b []byte) (int, error) {
	n, e := c.Conn.Write(b)
	c.count.Bytes.Add(int64(n))
	return n, e
}

type countedWriter struct {
	http.ResponseWriter
	count *counters
}

func (w countedWriter) Write(b []byte) (int, error) {
	n, e := w.ResponseWriter.Write(b)
	w.count.HTTPBytes.Add(int64(n))
	return n, e
}
func (w countedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w countedWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, e := http.NewResponseController(w.ResponseWriter).Hijack()
	if e != nil {
		return nil, nil, e
	}
	return countedConn{c, w.count}, rw, nil
}
func measured(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		c := traffic["other"]
		for _, key := range path {
			if p := traffic[key]; p != nil {
				c = p
				break
			}
		}
		c.Requests.Add(1)
		next.ServeHTTP(countedWriter{w, c}, r)
	})
}
func metricsHandler(eth *poolHub, dir string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" || r.Method != "GET" {
			http.NotFound(w, r)
			return
		}
		eth.Lock()
		coverage := eth.coverage.report()
		timing := eth.coverage.timing()
		eth.Unlock()
		stats := map[string]any{}
		for key, p := range traffic {
			stats[key] = map[string]int64{"active": p.Active.Load(), "opens": p.Opens.Load(), "bytes": p.Bytes.Load(), "frames": p.Frames.Load(), "snapshots": p.Snapshots.Load(), "requests": p.Requests.Load(), "httpBytes": p.HTTPBytes.Load()}
		}
		var size, backup int64
		for _, suffix := range []string{"", "-wal", "-shm"} {
			if fi, e := os.Stat(filepath.Join(dir, "processor.sqlite"+suffix)); e == nil {
				size += fi.Size()
			}
		}
		files, _ := filepath.Glob(filepath.Join(dir, "backups", "????-??-??.sqlite"))
		for _, file := range files {
			if fi, e := os.Stat(file); e == nil && fi.Size() > 0 {
				backup = max(backup, fi.ModTime().Unix())
			}
		}
		metricLock.Lock()
		b, _ := json.Marshal(map[string]any{"started": started.UnixMilli(), "coverage": coverage, "timing": timing, "traffic": stats, "providers": providers, "chains": samples, "db": size, "backup": backup})
		metricLock.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Write(b)
	}
}
func serveMetrics(eth *poolHub, dir string) {
	srv := http.Server{Addr: "127.0.0.1:9186", Handler: metricsHandler(eth, dir), ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
	log.Print(srv.ListenAndServe())
}
