package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLookupEthereum(t *testing.T) {
	id := "0x" + strings.Repeat("a", 64)
	hash := "0x" + strings.Repeat("b", 64)
	tx := `{"result":{"hash":"` + id + `","from":"x","nonce":"0x3","value":"0x1","gasPrice":"0x3b9aca00","gas":"0x5208"`
	block := tx + `,"blockHash":"` + hash + `","blockNumber":"0x12","transactionIndex":"0x0"}}`
	responses(t, block, `{"result":{"transactionHash":"`+id+`","blockHash":"`+hash+`","gasUsed":"0x5208","status":"0x0","effectiveGasPrice":"0x2"}}`, `{"result":{"hash":"`+hash+`","timestamp":"0x32"}}`, tx+`}}`, block, `{"result":{"transactionHash":"other","status":"0x1"}}`, `{"result":null}`)
	d, err := lookupEthereum(id, publicRPC, "PublicNode")
	if err != nil || d == nil || d.Height != 18 || d.Position != 1 || d.Timestamp != 50 || d.Paid != "42000" || d.Execution != "Reverted" {
		t.Fatal(d, err)
	}
	d, err = lookupEthereum(id, publicRPC, "PublicNode")
	if err != nil || d == nil || d.Height != 0 || d.Paid != "" {
		t.Fatal(d, err)
	}
	d, err = lookupEthereum(id, publicRPC, "PublicNode")
	if err != nil || d == nil || d.Execution != "" || d.Paid != "" {
		t.Fatal(d, err)
	}
}
func TestMissingTransaction(t *testing.T) {
	responses(t, `{"result":null}`, `{"result":null}`)
	mux := http.NewServeMux()
	registerNetwork(mux)
	for id, want := range map[string]int{"0xno": 400, "0x" + strings.Repeat("c", 64): 502} {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", "/eth/tx/"+id, nil))
		if w.Code != want {
			t.Fatal(w.Code)
		}
	}
}
