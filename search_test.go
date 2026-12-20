package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func searchRequest(path string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	registerSearch(mux)
	out := httptest.NewRecorder()
	mux.ServeHTTP(out, httptest.NewRequest("GET", path, nil))
	return out
}
func TestSearchRejectsInvalidReferences(t *testing.T) {
	responses(t)
	for _, path := range []string{"/address/eth/1234", "/blocks/ltc/-1", "/blocks/btc/01", "/blocks/eth/4294967296", "/search/eth/" + strings.Repeat("a", 64), "/search/btc/no"} {
		if got := searchRequest(path); got.Code != 400 {
			t.Fatal(path, got.Code)
		}
	}
}
func TestAddressAmountsStayExact(t *testing.T) {
	responses(t, `{"result":"0x10000000000000001"}`, `{"result":"0xf"}`)
	got := searchRequest("/address/eth/0x" + strings.Repeat("1", 40))
	if got.Code != 200 || !strings.Contains(got.Body.String(), `"balance":"18446744073709551617"`) || !strings.Contains(got.Body.String(), `"nonce":15`) {
		t.Fatal(got.Body.String())
	}
}
func TestSearchChecksIdentity(t *testing.T) {
	id := strings.Repeat("a", 64)
	wrong := strings.Repeat("b", 64)
	responses(t, `{"txid":"`+wrong+`"}`, `{"id":"`+id+`"}`, `{"id":"`+wrong+`","height":22,"weight":4000}`, `[{"id":"`+wrong+`","height":22,"weight":4000}]`, `{"result":{"hash":"0x`+id+`","number":"0xb","gasLimit":"0x1234"}}`)
	if kind := identifyHash("btc", id, ""); kind != "block" {
		t.Fatal(kind)
	}
	for _, path := range []string{"/blocks/btc/" + id, "/blocks/ltc/21", "/blocks/eth/12"} {
		if got := searchRequest(path); got.Code != 502 {
			t.Fatal(path, got.Code)
		}
	}
}
func TestLookupUTXORecentActivity(t *testing.T) {
	addr := "L" + strings.Repeat("a", 33)
	id := strings.Repeat("1", 64)
	responses(t, `{"address":"`+addr+`","chain_stats":{"funded_txo_sum":302,"spent_txo_sum":300,"tx_count":4},"mempool_stats":{"tx_count":1}}`, `[{"txid":"`+id+`","fee":123,"status":{"confirmed":true,"block_height":95,"block_time":1700000000,"block_hash":"`+strings.Repeat("c", 64)+`"}},{"txid":"invalid"}]`)
	data, err := addressSummary("ltc", addr)
	if err != nil || data.Balance != "2" || data.Recent == nil || len(*data.Recent) != 1 || (*data.Recent)[0].ID != id || (*data.Recent)[0].Timestamp != 1700000000 || (*data.Recent)[0].Paid != "123" || (*data.Recent)[0].BlockHash != strings.Repeat("c", 64) {
		t.Fatal(err, data)
	}
}

func TestAddressActivityKeepsBlockContext(t *testing.T) {
	tx := Tx{ID: "abc", Selector: "0xa9059cbb", Paid: "12345678901234567890", Execution: "Success"}
	b := &Block{Height: 12, Timestamp: 1234, ID: "def"}
	row := addressActivity(tx, b)
	if row.Timestamp != 1234 || row.BlockHash != "def" || row.Paid != tx.Paid || row.Selector != tx.Selector || row.Height == nil || *row.Height != 12 {
		t.Fatal(row)
	}
	pending := addressActivity(tx, nil)
	if pending.Height != nil || pending.Timestamp != 0 || pending.BlockHash != "" || pending.Paid != "" || pending.Execution != "" || pending.Selector != tx.Selector {
		t.Fatal(pending)
	}
}
