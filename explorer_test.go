package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRecentEvents(t *testing.T) {
	addr := "0x" + strings.Repeat("a", 40)
	word := "0x" + strings.Repeat("0", 24) + addr[2:]
	id := "0x" + strings.Repeat("b", 64)
	other := "0x" + strings.Repeat("f", 64)
	b := &Block{}
	b.events = append(b.events, observation{id, 42, receiptLog{Topics: []string{operationTopic, word, other, other}}})
	for i := 0; i < 101; i++ {
		b.events = append(b.events, observation{id, 42, receiptLog{Topics: []string{transferTopic, word, other}}})
	}
	got, more := addressEvents([]*Block{b}, addr)
	if !more || len(got) != 100 || got[0].Log.Topics[0] != transferTopic {
		t.Fatal("event filtering or truncation")
	}
}
func TestExplorerHistory(t *testing.T) {
	a := "0x" + strings.Repeat("a", 40)
	id := "0x" + strings.Repeat("c", 64)
	path := "/history/eth/" + a + "/tokens?page=1"
	responses(t, `{"status":"1","result":[{"hash":"`+id+`","from":"`+a+`","tokenSymbol":"EX","unrelated":"ignored"}]}`)
	mux := http.NewServeMux()
	registerHistory(mux, "")
	check := func(url string, code int) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		if w.Code != code || strings.Contains(w.Body.String(), "ignored") || (code == 200 && !strings.Contains(w.Body.String(), id)) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	check(path, 404)
	mux = http.NewServeMux()
	registerHistory(mux, "fixture")
	check(path+"00x", 400)
	check(path, 200)
	check(path, 200)
	check(path+"0", 429)
}
func TestEthAccountCode(t *testing.T) {
	a := "0x" + strings.Repeat("a", 40)
	responses(t, `{"result":"0x1"}`, `{"result":"0x0"}`, `{"result":"0xef0100`+a[2:]+`"}`)
	got := searchRequest("/address/eth/" + a + "?code=1")
	if !strings.Contains(got.Body.String(), `"delegate":"`+a+`"`) {
		t.Fatal(got.Body.String())
	}
}
func TestUTXOSpend(t *testing.T) {
	id := strings.Repeat("a", 64)
	responses(t, `[{"spent":true}]`, `[{"spent":false},{"spent":true,"txid":"`+id+`","vin":0}]`)
	mux := http.NewServeMux()
	registerNetwork(mux)
	for _, status := range []int{502, 200} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/btc/outspends/"+id, nil))
		if w.Code != status {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}

func TestExplorerRoutesTogether(t *testing.T) {
	mux := http.NewServeMux()
	registerNetwork(mux)
	registerSearch(mux)
	registerHistory(mux, "")
	registerLive(mux, &poolHub{})
	a := "1" + strings.Repeat("a", 33)
	id := strings.Repeat("a", 64)
	responses(t, `[{"txid":"`+id+`","vout":0,"value":123,"status":{"confirmed":false}}]`)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/btc/utxos/"+a, nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"value":123`) {
		t.Fatal(w.Code, w.Body.String())
	}
}
