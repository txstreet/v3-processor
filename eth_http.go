package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

const fallbackRPC = "https://rpc.flashbots.net"

func publicNodePath() (string, error) {
	key := strings.TrimSpace(os.Getenv("PUBLICNODE_API_KEY"))
	if key == "" {
		raw, err := os.ReadFile(".env.publicnode.local")
		if err != nil && !os.IsNotExist(err) {
			return "", errors.New("cannot read local PublicNode key")
		}
		key = strings.TrimSpace(string(raw))
	}
	if key == "" {
		return "", nil
	}
	return "/" + url.PathEscape(key), nil
}

// Share backoff across head polls, nonce audits and other HTTP consumers.
// Only the live block and nonce readers are allowed to use the backup.
type rpcGate struct {
	mu      sync.Mutex
	until   time.Time
	probing bool
}
type ethHTTP struct {
	keyPath         string
	primary, backup rpcGate
	quotaMu         sync.Mutex
	reads           []time.Time
}

var ethHTTPClient *ethHTTP

func (g *rpcGate) begin() (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.until.IsZero() {
		return false, nil
	}
	if g.probing || time.Now().Before(g.until) {
		return false, errors.New("Ethereum RPC cooling down")
	}
	g.probing = true
	return true, nil
}
func (g *rpcGate) finish(name string, probe bool, status int, delay time.Duration) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if probe {
		g.probing = false
	}
	if delay > 0 {
		until := time.Now().Add(delay)
		if until.After(g.until) {
			if g.until.IsZero() || probe {
				log.Printf("ETH %s HTTP unavailable (status %d), backing off for %s", name, status, delay)
			}
			g.until = until
		}
	} else if probe && time.Now().After(g.until) {
		g.until = time.Time{}
		log.Printf("ETH %s HTTP responding again", name)
	}
	metricLock.Lock()
	providers[name].RetryAt = max(0, g.until.Unix())
	metricLock.Unlock()
}
func rpcDelay(status int, retry string) time.Duration {
	var d time.Duration
	switch {
	case status == 401 || status == 403 || status == 402:
		d = 5 * time.Minute
	case status == 429:
		d = time.Minute
	case status >= 500 || status == 408 || status == 0:
		d = 10 * time.Second
	default:
		return 0
	}
	if seconds, err := strconv.ParseUint(retry, 10, 32); err == nil {
		d = max(d, time.Duration(seconds)*time.Second)
	} else if at, err := http.ParseTime(retry); err == nil {
		d = max(d, time.Until(at))
	}
	return d
}

// Bound all backup traffic to below 600 individual RPC calls per five
// minutes. Nonce batches cannot consume the reserve for canonical heads.
func (c *ethHTTP) reserve(n int, batch bool) bool {
	c.quotaMu.Lock()
	defer c.quotaMu.Unlock()
	now := time.Now()
	for len(c.reads) > 0 && now.Sub(c.reads[0]) >= 5*time.Minute {
		c.reads = c.reads[1:]
	}
	limit := 550
	if batch {
		limit = 500
	}
	if len(c.reads)+n > limit {
		return false
	}
	for range n {
		c.reads = append(c.reads, now)
	}
	return true
}

func (c *ethHTTP) post(endpoint string, payload []byte, result any) error {
	gate, name := &c.primary, "PublicNode"
	if endpoint == fallbackRPC {
		gate, name = &c.backup, "Flashbots"
		batch := len(payload) > 0 && payload[0] == '['
		n := 1
		if batch {
			n = bytes.Count(payload, []byte(`"jsonrpc"`))
		}
		if n < 1 || n > 5 || !c.reserve(n, batch) {
			return errors.New("backup Ethereum RPC budget exhausted")
		}
	} else if endpoint == publicRPC {
		endpoint += c.keyPath
	} else {
		return errors.New("unknown Ethereum RPC")
	}
	probe, err := gate.begin()
	if err != nil {
		return err
	}
	// The path may contain credentials. Never follow redirects or return URL errors.
	hc := http.Client{Transport: client.Transport, Timeout: client.Timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if len(payload) > 0 && (payload[0] == '[' || bytes.Contains(payload, []byte(`"method":"eth_getBlock`)) || bytes.Contains(payload, []byte(`"method":"eth_blockNumber"`))) {
		hc.Timeout = 5 * time.Second
	}
	res, err := hc.Post(endpoint, "application/json", bytes.NewReader(payload))
	if err != nil {
		gate.finish(name, probe, 0, rpcDelay(0, ""))
		return errors.New("Ethereum RPC transport failed")
	}
	defer res.Body.Close()
	status := res.StatusCode
	delay := rpcDelay(status, res.Header.Get("Retry-After"))
	defer func() { gate.finish(name, probe, status, delay) }()
	if status != 200 {
		return fmt.Errorf("upstream HTTP %d", status)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 32<<20)).Decode(result); err != nil {
		delay = 10 * time.Second
		return errors.New("invalid Ethereum RPC response")
	}
	return nil
}

func liveRead[T any](endpoint string, request func(string) (T, error)) (T, error) {
	value, err := request(endpoint)
	if err != nil && endpoint == publicRPC && ethHTTPClient != nil {
		return request(fallbackRPC)
	}
	return value, err
}
