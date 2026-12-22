package main

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func mockETH(t *testing.T, fn mockFunc) {
	old, routes := client, ethHTTPClient
	client = &http.Client{Transport: fn}
	ethHTTPClient = &ethHTTP{keyPath: "/private-test"}
	t.Cleanup(func() { client, ethHTTPClient = old, routes })
}
func ethReply(code int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}, nil
}
func TestETHForbiddenFailover(t *testing.T) {
	primary, backup := 0, 0
	mockETH(t, func(r *http.Request) (*http.Response, error) {
		body, _ := io.ReadAll(r.Body)
		if r.URL.Host == "ethereum-rpc.publicnode.com" {
			if r.URL.Path != "/private-test" {
				t.Fatal("missing credential")
			}
			primary++
			if primary == 1 {
				return ethReply(403, "")
			}
			return ethReply(200, `{"result":"0x10"}`)
		}
		if r.URL.String() != fallbackRPC {
			t.Fatal("unexpected destination")
		}
		backup++
		switch {
		case strings.Contains(string(body), "eth_blockNumber"):
			return ethReply(200, `{"result":"0x10"}`)
		case strings.Contains(string(body), "eth_getBlockByNumber"):
			return ethReply(200, `{"result":{"hash":"B","number":"0x10","gasLimit":"0x12345","transactions":[{"hash":"A","nonce":"0x0","from":"a","value":"0x0","gasPrice":"0x5"}]}}`)
		case strings.Contains(string(body), "eth_getBlockReceipts"):
			return ethReply(200, `{"result":[{"transactionHash":"A","blockHash":"B","gasUsed":"0x5208","effectiveGasPrice":"0x7","status":"0x1"}]}`)
		case strings.Contains(string(body), `"blockHash":"B","requireCanonical":true`):
			return ethReply(200, `[{"id":2,"result":"0x4"},{"id":1,"result":"0x3"}]`)
		}
		t.Fatal("unexpected method or unpinned request")
		return nil, nil
	})
	b, err := ethereum(nil)
	if err != nil || b.ReceiptSource != "flashbots" || b.Rows[0].Used != 21000 {
		t.Fatal(b, err)
	}
	h := &poolHub{local: newInventory(), head: b, headChecked: time.Now()}
	b.Timestamp = time.Now().Unix()
	err = h.verifyBatch(h.local, []string{"a", "b"}, false)
	counts := map[string]uint64{"a": h.local.accounts["a"].next, "b": h.local.accounts["b"].next}
	if err != nil || counts["a"] != 3 || counts["b"] != 4 {
		t.Fatal(counts, err)
	}
	if _, err := ethPool(); err == nil || primary != 1 || backup != 4 {
		t.Fatal("unexpected retries", primary, backup)
	}
	if time.Until(ethHTTPClient.primary.until) < 4*time.Minute {
		t.Fatal("short cooldown")
	}
	ethHTTPClient.primary.until = time.Now().Add(-time.Second)
	b.Timestamp = time.Now().Unix()
	if next, err := ethereum(b); err != nil || next != b || primary != 2 || backup != 4 || !ethHTTPClient.primary.until.IsZero() {
		t.Fatal("did not recover")
	}
}
func TestETHUnavailable(t *testing.T) {
	calls := 0
	mockETH(t, func(r *http.Request) (*http.Response, error) {
		calls++
		if r.URL.String() == fallbackRPC {
			return ethReply(200, `{"result":"0x9"}`)
		}
		return nil, errors.New(r.URL.String())
	})
	var out string
	if err := rpc("eth_gasPrice", nil, &out); err == nil || strings.Contains(err.Error(), "private-test") {
		t.Fatal("transport leaked credential")
	}
	if b, err := ethereum(&Block{Height: 10}); b != nil || err == nil {
		t.Fatal("rolled head backwards")
	}
	if counts, err := accountCountsAt(fallbackRPC, "B", []string{"a"}); counts != nil || err == nil {
		t.Fatal("accepted invalid reply")
	}
	if _, err := ethereum(nil); err == nil || calls != 3 {
		t.Fatal("both gates should be open", calls)
	}
}
func TestETHRetryGate(t *testing.T) {
	if rpcDelay(429, "123") != 123*time.Second {
		t.Fatal("ignored retry-after")
	}
	gate := rpcGate{until: time.Now().Add(-time.Second)}
	if probe, err := gate.begin(); !probe || err != nil {
		t.Fatal("missing recovery probe")
	}
	if _, err := gate.begin(); err == nil {
		t.Fatal("parallel recovery probe")
	}
}

func TestBackupReserve(t *testing.T) {
	c := &ethHTTP{}
	for range 100 {
		if !c.reserve(5, true) {
			t.Fatal("budget too small")
		}
	}
	if c.reserve(1, true) || !c.reserve(1, false) {
		t.Fatal("head reserve")
	}
	for range 49 {
		if !c.reserve(1, false) {
			t.Fatal("reserve too small")
		}
	}
	if c.reserve(1, false) {
		t.Fatal("unbounded traffic")
	}
	c.reads[0] = time.Now().Add(-6 * time.Minute)
	if !c.reserve(1, false) {
		t.Fatal("budget never returned")
	}
}
