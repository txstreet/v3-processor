package main

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

type mockFunc func(*http.Request) (*http.Response, error)

func (f mockFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func responses(t *testing.T, data ...string) {
	old := client
	t.Cleanup(func() { client = old })
	client = &http.Client{Transport: mockFunc(func(r *http.Request) (*http.Response, error) {
		if len(data) == 0 {
			t.Fatalf("unexpected upstream request")
		}
		next := data[0]
		data = data[1:]
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(next))}, nil
	})}
}
func TestETHValueAndReceipt(t *testing.T) {
	responses(t, `{"result":"0x10"}`, `{"result":{"hash":"B","number":"0x10","gasLimit":"0x12345","transactions":[{"hash":"A","nonce":"0x0","from":"a","value":"0xde0b6b3a7640001","gasPrice":"0x5"}]}}`, `{"result":[{"transactionHash":"A","blockHash":"B","gasUsed":"0x5208","effectiveGasPrice":"0x7","status":"0x0"}]}`)
	b, err := ethereum(nil)
	if err != nil || len(b.Rows) != 1 {
		t.Fatal(err)
	}
	tx := b.Rows[0]
	if tx.Amount != "1000000000000000001" || tx.Paid != "147000" || tx.Execution != "Reverted" {
		t.Fatal(tx)
	}
}
func TestIncompleteBitcoin(t *testing.T) {
	responses(t, `[{"id":"0000000000000000000000000000000000000000000000000000000000000000","tx_count":2}]`, `[{"txid":"a","vsize":150}]`)
	if _, err := bitcoin(nil); err == nil {
		t.Fatal("partial membership accepted")
	}
}

func TestFeePrecision(t *testing.T) {
	var v sats
	if v.UnmarshalJSON([]byte("510.00000000000006")) != nil || v != 510 {
		t.Fatal(v)
	}
	if v.UnmarshalJSON([]byte("510.2")) == nil {
		t.Fatal("fractional fee")
	}
}

func TestGasHistoryKeepsOnlyValidLinkedReceipts(t *testing.T) {
	window := []*Block{
		{ID: "c", Parent: "b", Height: 5},
		{ID: "b", Parent: "a", Height: 4, Rows: []Tx{
			{To: "contract", Selector: "method", Gas: 500000, Used: 41500},
			{Gas: 21000, Used: 0},
			{Gas: 27000, Used: 30000},
		}},
		{ID: "a", Parent: "f", Height: 3},
		{ID: "other", Height: 2},
	}
	samples := gasHistory(window)
	if len(samples) != 2 || samples[0].ID != "b" || len(samples[0].Rows) != 1 || samples[0].Rows[0].Used != 41500 || samples[1].Rows == nil {
		t.Fatal(samples)
	}
}

func TestHeaderTPS(t *testing.T) {
	hs := make([]utxoHeader, 14)
	for i := range hs {
		hs[i] = utxoHeader{ID: strings.Repeat(string(rune('a'+i)), 64), Height: uint64(20 - i), Timestamp: int64(300 - i*10), Count: 20}
		if i > 0 {
			hs[i-1].PreviousBlockHash = hs[i].ID
		}
	}
	hs[11].Count = 1000
	if got := headerTPS(hs); got != 2 {
		t.Fatal(got)
	}
	hs[1].Timestamp = 301
	if headerTPS(hs[:2]) != 0 || headerTPS(hs[:3]) != 2 {
		t.Fatal("timestamp inversion")
	}
	hs[1].Timestamp = 290
	hs[1].PreviousBlockHash = "fork"
	hs[1].Count = 50
	if headerTPS(hs) != 2 {
		t.Fatal("crossed fork")
	}
	hs[1].Height--
	if headerTPS(hs) != 0 || headerTPS(hs[:1]) != 0 || headerTPS(nil) != 0 {
		t.Fatal("unlinked")
	}
	stats := map[string]float64{}
	c := collector{chain: "btc"}
	c.blockStats(&Block{ID: "new", ConfirmedTPS: 3.5, Rows: []Tx{{ID: "x"}}}, stats)
	if stats["tps"] != 3.5 {
		t.Fatal(stats)
	}
}
