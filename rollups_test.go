package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRollupTags(t *testing.T) {
	responses(t, `{"result":{"hash":"abc","number":"0x14","timestamp":"0x10","gasLimit":"0x10000","transactions":[{"hash":"0x1","from":"a","nonce":"0x0","value":"0x2","gasPrice":"0x3"}]}}`, `{"result":null}`)
	mux := http.NewServeMux()
	registerRollups(mux)
	get := func(path, id string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("GET", "/rollup/"+path, nil)
		r.Header.Set("If-None-Match", id)
		mux.ServeHTTP(w, r)
		return w
	}
	w := get("arb/latest", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"height":20`) || !strings.Contains(w.Body.String(), `"amount":"2"`) {
		t.Fatal(w.Body.String())
	}
	if get("arb/latest", w.Header().Get("ETag")).Code != 304 || get("arb/safe", "").Code != 503 || get("arb/latest", "").Code != 200 || get("base/pending", "").Code != 404 {
		t.Fatal("checkpoint isolation")
	}
}
